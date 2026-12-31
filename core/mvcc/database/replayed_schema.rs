//! What the replay of the logical log knows about the schema.
//!
//! The log stores an index entry as the bytes of its key, and the entry's index gives the
//! order of these keys. So replay needs the [IndexInfo] of each index that a transaction
//! writes, as the index was at that point of the log. It needs no other part of the schema.
//! Replay reads the definition of only the table that has the index, and builds the
//! [Schema] of the database one time, after the last transaction.

use super::{LogicalClock, MVTableId, MvStore, RowVersionAllocator, SQLITE_SCHEMA_MVCC_TABLE_ID};
use crate::dialect::catalog::StateRows;
use crate::dialect::{Catalog, SchemaStateRow};
use crate::mvcc::index_layouts::IndexLayouts;
use crate::mvcc::persistent_storage::logical_log::{IndexOpKind, ParsedOp};
use crate::mvcc::sqlite_schema_row::{state_table_root_pages, SqliteSchemaRow};
use crate::schema::ident::IdentRules;
use crate::schema::Schema;
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::types::{ImmutableRecord, ImmutableRecordRef, IndexInfo};
use crate::util::normalize_ident;
use crate::{Connection, Result};
use rustc_hash::FxHashMap as HashMap;
use std::collections::{BTreeSet, VecDeque};

/// The schema after the transactions of the log that replay has read.
pub(super) struct ReplayedSchema {
    rows: SchemaRows,
    /// The table ids of [`crate::dialect::Catalog::state_tables`].
    state_table_ids: Vec<(MVTableId, &'static str)>,
    /// [Schema::dialect_schema] without the changes of `new_state_rows`.
    dialect_schema: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// The changes of the state tables that `dialect_schema` does not have yet.
    new_state_rows: std::vec::Vec<SchemaStateRow>,
    /// Whether an index in `index_infos` can need `new_state_rows` to compare a key
    /// ([crate::dialect::Catalog::existing_index_needs_state_row]).
    existing_indexes_need_new_rows: bool,
    /// By the root page of the index. An index that is not here can still exist.
    ///
    /// It stays right when a transaction changes a type. The dialect refuses a change that an
    /// existing index cannot compare, and a comparison function that was made before the change
    /// gets the new values, such as an enum label, from [crate::dialect::Catalog::apply_state_rows].
    /// An open database relies on this too.
    index_infos: HashMap<i64, Arc<IndexInfo>>,
    /// Whether a transaction changed the schema.
    changed: bool,
}

/// What one transaction of the log changes in the schema.
pub(super) struct SchemaChange {
    pub(super) changes_schema: bool,
    /// For each delete of a `sqlite_schema` row, in log order: the row before the delete.
    /// None when there is no such row, as after a CREATE TABLE and a DROP TABLE in one
    /// transaction.
    pub(super) deleted_rows: VecDeque<Option<ImmutableRecord>>,
}

impl<Clock: LogicalClock, A: RowVersionAllocator> MvStore<Clock, A> {
    /// The schema before the first transaction of the log. `records` are the rows of
    /// `sqlite_schema` in the database file, and `connection` has the schema of the file.
    pub(super) fn schema_before_replay(
        &self,
        connection: &Arc<Connection>,
        records: HashMap<i64, ImmutableRecord>,
    ) -> Result<ReplayedSchema> {
        let dialect = connection.dialect();
        let file_schema = connection.schema.read().clone();
        let mut schema = ReplayedSchema {
            rows: SchemaRows::new(dialect.ident_rules()),
            state_table_ids: Vec::new(),
            dialect_schema: file_schema.dialect_schema.clone(),
            new_state_rows: Vec::new(),
            existing_indexes_need_new_rows: false,
            index_infos: HashMap::default(),
            changed: false,
        };
        for (rowid, record) in records {
            self.add_schema_row(connection, &mut schema, rowid, record)?;
        }
        self.keep_index_infos(&mut schema, &file_schema)?;
        Ok(schema)
    }

    /// The [IndexInfo] of each index that has a write of kind `op_kind` in `frame`. None for
    /// an index that `schema` does not have.
    pub(super) fn replayed_index_infos(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
        frame: &[ParsedOp],
        op_kind: IndexOpKind,
    ) -> Result<HashMap<MVTableId, Option<Arc<IndexInfo>>>> {
        let mut infos = HashMap::default();
        for (index_id, kind) in frame.iter().filter_map(ParsedOp::index_write) {
            if kind == op_kind && !infos.contains_key(&index_id) {
                let info = self.replayed_index_info(connection, schema, index_id)?;
                infos.insert(index_id, info);
            }
        }
        Ok(infos)
    }

    /// Applies the schema changes of the transaction `frame`.
    #[turso_macros::spec(
        ensures: |out| out.is_err() || schema.index_infos_are_of_existing_indexes(),
    )]
    pub(super) fn replay_schema_change(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
        frame: &[ParsedOp],
    ) -> Result<SchemaChange> {
        let mut change = SchemaChange {
            changes_schema: false,
            deleted_rows: VecDeque::new(),
        };
        for op in frame {
            match op {
                ParsedOp::UpsertTable {
                    rowid,
                    record_bytes,
                    ..
                } if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID => {
                    change.changes_schema = true;
                    let rowid = rowid.row_id.to_int_or_panic();
                    schema.remove_row(rowid)?;
                    let record = crate::with_mv_store_allocation_site!(
                        SchemaRowPayload,
                        ImmutableRecord::from_bin_record(crate::types::value_blob_from_slice(
                            record_bytes
                        )?)
                    );
                    self.add_schema_row(connection, schema, rowid, record)?;
                }
                ParsedOp::DeleteTable { rowid, .. }
                    if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID =>
                {
                    change.changes_schema = true;
                    let row = schema.remove_row(rowid.row_id.to_int_or_panic())?;
                    change.deleted_rows.push_back(row);
                }
                ParsedOp::UpsertTable { .. }
                | ParsedOp::DeleteTable { .. }
                | ParsedOp::UpsertIndex { .. }
                | ParsedOp::DeleteIndex { .. }
                | ParsedOp::UpdateHeader { .. } => {}
            }
        }
        // A transaction can create a state table and write to it, so its writes to state
        // tables come after all of its writes to sqlite_schema.
        change.changes_schema |= schema.add_state_rows(connection.dialect().catalog(), frame)?;
        schema.changed |= change.changes_schema;
        Ok(change)
    }

    /// The schema of the database after the last transaction, or None when no transaction
    /// changed the schema.
    pub(super) fn schema_after_replay(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
        schema_cookie: u32,
        table_valued_functions: &[Arc<crate::vtab::VirtualTable>],
    ) -> Result<Option<Arc<Schema>>> {
        if !schema.changed {
            return Ok(None);
        }
        self.apply_new_state_rows(connection, schema)?;
        self.build_schema_from_rows(
            connection,
            schema.rows.all(),
            StateRows::Applied(schema.dialect_schema.as_ref()),
            schema_cookie,
            table_valued_functions,
        )
        .map(Some)
    }

    fn replayed_index_info(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
        index_id: MVTableId,
    ) -> Result<Option<Arc<IndexInfo>>> {
        let root_page = self
            .current_root_page(&index_id)
            .map_or_else(|| i64::from(index_id), |root_page| root_page as i64);
        let compares_with_dialect = |info: &Arc<IndexInfo>| {
            let mut keys = info.key_info.iter();
            keys.any(|key| matches!(key.collation, CollationSeq::Dialect(_)))
        };
        if schema.existing_indexes_need_new_rows
            && schema
                .index_infos
                .get(&root_page)
                .is_some_and(compares_with_dialect)
        {
            self.apply_new_state_rows(connection, schema)?;
        }
        if !schema.index_infos.contains_key(&root_page) {
            let Some(table) = schema.rows.table_of_index(root_page)? else {
                return Ok(None);
            };
            self.apply_new_state_rows(connection, schema)?;
            let table_schema = self.build_schema_from_rows(
                connection,
                schema.rows.table_and_indexes(&table)?,
                StateRows::Applied(schema.dialect_schema.as_ref()),
                0,
                &[],
            )?;
            self.keep_index_infos(schema, &table_schema)?;
        }
        Ok(schema.index_infos.get(&root_page).cloned())
    }

    fn add_schema_row(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
        rowid: i64,
        record: ImmutableRecord,
    ) -> Result<()> {
        let state_tables = connection.dialect().catalog().state_tables();
        for (table, root_page) in state_table_root_pages(state_tables, [record.get_payload()])? {
            let id = (self.get_table_id_from_root_page(root_page), table);
            if !schema.state_table_ids.contains(&id) {
                schema.state_table_ids.push(id);
            }
        }
        let row = SqliteSchemaRow::from_record_bytes(record.get_payload())?;
        let root_page = self.resolve_root_page(row.root_page);
        let table = schema.rows.insert(rowid, root_page, record)?;
        schema.forget_index_infos(&table);
        Ok(())
    }

    /// Brings [ReplayedSchema::dialect_schema] up to date.
    fn apply_new_state_rows(
        &self,
        connection: &Arc<Connection>,
        schema: &mut ReplayedSchema,
    ) -> Result<()> {
        if schema.new_state_rows.is_empty() {
            return Ok(());
        }
        let mut updated = connection.db.new_schema()?;
        updated.dialect_schema = schema.dialect_schema.take();
        connection
            .dialect()
            .catalog()
            .apply_state_rows(&mut updated, &schema.new_state_rows)?;
        schema.dialect_schema = updated.dialect_schema;
        schema.new_state_rows.clear();
        schema.existing_indexes_need_new_rows = false;
        Ok(())
    }

    /// Keeps the [IndexInfo] of each index of `source`.
    fn keep_index_infos(&self, schema: &mut ReplayedSchema, source: &Schema) -> Result<()> {
        for layout in source.index_key_layouts_in(self.alloc.clone()) {
            let (root_page, info) = layout?;
            schema.index_infos.insert(root_page, Arc::new(info));
        }
        Ok(())
    }
}

impl ReplayedSchema {
    fn remove_row(&mut self, rowid: i64) -> Result<Option<ImmutableRecord>> {
        let Some(table) = self.rows.table_of_row(rowid)? else {
            return Ok(None);
        };
        // Before the row is removed: if it is the row of an index, its root page is needed to
        // find the key order to forget.
        self.forget_index_infos(&table);
        self.rows.remove(rowid)
    }

    /// Adds the writes of `frame` to the state tables. Returns whether there are any.
    fn add_state_rows(&mut self, catalog: &dyn Catalog, frame: &[ParsedOp]) -> Result<bool> {
        if self.state_table_ids.is_empty() {
            return Ok(false);
        }
        let count_before = self.new_state_rows.len();
        for op in frame {
            let (rowid, record) = match op {
                ParsedOp::UpsertTable {
                    rowid,
                    record_bytes,
                    ..
                } => (rowid, Some(record_bytes)),
                ParsedOp::DeleteTable { rowid, .. } => (rowid, None),
                ParsedOp::UpsertIndex { .. }
                | ParsedOp::DeleteIndex { .. }
                | ParsedOp::UpdateHeader { .. } => continue,
            };
            let Some((_, table)) = self
                .state_table_ids
                .iter()
                .find(|(id, _)| *id == rowid.table_id)
            else {
                continue;
            };
            let row = SchemaStateRow {
                table,
                rowid: rowid.row_id.to_int_or_panic(),
                values: record
                    .map(|record| ImmutableRecordRef::from_bin_record(record).get_values_owned())
                    .transpose()?
                    // The dialect API takes a std Vec and the record gives a Vec of
                    // core's allocator. On stable they are the same type.
                    .map(|values| values.into_iter().collect()),
            };
            self.existing_indexes_need_new_rows |=
                catalog.existing_index_needs_state_row(self.dialect_schema.as_deref(), &row);
            self.new_state_rows.push(row);
        }
        Ok(self.new_state_rows.len() > count_before)
    }

    fn forget_index_infos(&mut self, table: &str) {
        for root_page in self.rows.root_pages_of_table(table) {
            self.index_infos.remove(&root_page);
        }
    }

    #[cfg(anodized_panic)]
    fn index_infos_are_of_existing_indexes(&self) -> bool {
        self.index_infos
            .keys()
            .all(|root_page| matches!(self.rows.table_of_index(*root_page), Ok(Some(_))))
    }
}

/// The rows of `sqlite_schema`.
struct SchemaRows {
    ident_rules: &'static dyn IdentRules,
    /// By rowid.
    rows: HashMap<i64, StoredRow>,
    /// The rowids of the rows that have the same `tbl_name`, by that name.
    rowids_by_table: HashMap<String, BTreeSet<i64>>,
    /// The rowid of the row that has a root page, by that root page.
    rowid_by_root_page: HashMap<i64, i64>,
}

struct StoredRow {
    record: ImmutableRecord,
    /// The current root page, see [MvStore::resolve_root_page]. Zero without a B-tree.
    root_page: i64,
}

impl SchemaRows {
    fn new(ident_rules: &'static dyn IdentRules) -> Self {
        Self {
            ident_rules,
            rows: HashMap::default(),
            rowids_by_table: HashMap::default(),
            rowid_by_root_page: HashMap::default(),
        }
    }

    /// Adds a row and returns the name of its table.
    #[turso_macros::spec(requires: !self.rows.contains_key(&rowid))]
    fn insert(&mut self, rowid: i64, root_page: i64, record: ImmutableRecord) -> Result<String> {
        let table = self.table_name(&record)?;
        self.rowids_by_table
            .entry(table.clone())
            .or_default()
            .insert(rowid);
        if root_page != 0 {
            self.rowid_by_root_page.insert(root_page, rowid);
        }
        self.rows.insert(rowid, StoredRow { record, root_page });
        Ok(table)
    }

    fn remove(&mut self, rowid: i64) -> Result<Option<ImmutableRecord>> {
        let Some(row) = self.rows.remove(&rowid) else {
            return Ok(None);
        };
        let table = self.table_name(&row.record)?;
        let rowids = self
            .rowids_by_table
            .get_mut(&table)
            .expect("each row is in the set of its table");
        rowids.remove(&rowid);
        if rowids.is_empty() {
            self.rowids_by_table.remove(&table);
        }
        // A new row can have the root page already: ALTER TABLE deletes the row of a table
        // and inserts it again.
        if self.rowid_by_root_page.get(&row.root_page) == Some(&rowid) {
            self.rowid_by_root_page.remove(&row.root_page);
        }
        Ok(Some(row.record))
    }

    fn all(&self) -> impl Iterator<Item = (i64, &[u8])> {
        self.rows
            .iter()
            .map(|(rowid, row)| (*rowid, row.record.get_payload()))
    }

    fn table_of_row(&self, rowid: i64) -> Result<Option<String>> {
        self.rows
            .get(&rowid)
            .map(|row| self.table_name(&row.record))
            .transpose()
    }

    /// The table of the index that has `root_page`. None when no index has it.
    fn table_of_index(&self, root_page: i64) -> Result<Option<String>> {
        let Some(rowid) = self.rowid_by_root_page.get(&root_page) else {
            return Ok(None);
        };
        let record = &self.rows[rowid].record;
        let row = SqliteSchemaRow::from_record_bytes(record.get_payload())?;
        if row.row_type != "index" {
            return Ok(None);
        }
        self.table_name(record).map(Some)
    }

    /// The rows of `table` and of its indexes, without its triggers.
    fn table_and_indexes(&self, table: &str) -> Result<Vec<(i64, &[u8])>> {
        let mut rows = Vec::new();
        for rowid in self.rowids_of_table(table) {
            let record = self.rows[&rowid].record.get_payload();
            let row = SqliteSchemaRow::from_record_bytes(record)?;
            if row.row_type == "table" || row.row_type == "index" {
                rows.push((rowid, record));
            }
        }
        Ok(rows)
    }

    fn root_pages_of_table<'a>(&'a self, table: &'a str) -> impl Iterator<Item = i64> + 'a {
        self.rowids_of_table(table)
            .map(|rowid| self.rows[&rowid].root_page)
    }

    fn rowids_of_table<'a>(&'a self, table: &'a str) -> impl Iterator<Item = i64> + 'a {
        self.rowids_by_table
            .get(table)
            .into_iter()
            .flatten()
            .copied()
    }

    /// The `tbl_name` of `record`, in the form in which equal names are equal strings.
    fn table_name(&self, record: &ImmutableRecord) -> Result<String> {
        let row = SqliteSchemaRow::from_record_bytes(record.get_payload())?;
        Ok(normalize_ident(self.ident_rules, row.table_name))
    }
}
