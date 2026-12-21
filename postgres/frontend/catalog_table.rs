//! The PostgreSQL catalogs that the frontend serves from a [`CatalogTable`]
//! of `turso_pg_catalog`.
//!
//! Each catalog is a stored table of the frontend with the name and the
//! indexes of the catalog in PostgreSQL. It holds only what statements
//! wrote. The table has an overlay of the same name (see
//! [`OpenOptions::table_overlay`]): a virtual table whose rows are the
//! built-in rows of the binary that runs, which nothing copies into the
//! database file, and the rows of the stored table. The statements of the
//! user read the overlay, and the statements of the engine read and write
//! the stored table.
//!
//! A statement cannot change a built-in row, which is in the binary. To
//! delete one, a statement writes a tombstone: a row of
//! [`TOMBSTONE_TABLE_NAME`] with the oid of the catalog and the key of the
//! built-in row. The overlay does not return a built-in row that has a
//! tombstone. To replace a built-in row, a statement writes a tombstone and
//! then a stored row with the same key. A tombstone is never removed, so a
//! built-in row that a statement deleted stays deleted.
//!
//! The tombstones are not in the stored table of the catalog. The statements
//! of the engine that read that table, and its unique indexes, thus see only
//! rows that exist.
//!
//! A catalog without a unique index on integer columns, such as
//! `pg_depend`, has no key. A statement cannot delete or replace a built-in
//! row of such a catalog, and every query reads all its rows.
//!
//! Only some rows can be written (see [`Catalog::is_writable`]): a row of a
//! pinned object cannot, and neither can a built-in row whose oid is that of
//! another object in another release of PostgreSQL. A tombstone therefore
//! always names the same built-in row, in each version of the binary.
//!
//! [`CATALOG_TABLES`] lists the catalogs. To serve a catalog this way, add
//! its line there.
//!
//! A lookup by the key of a catalog, which is its `oid` or the columns of a
//! unique index of PostgreSQL, reads only the matching rows of each source:
//! the built-in rows are found by binary search, and the stored rows by the
//! index of the table. The cursor reads the stored table with a statement of
//! the engine that runs inside the statement that reads the catalog, on the
//! same connection, so it sees the same transaction.

use std::num::NonZero;
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use turso_core::ast;
use turso_core::dialect::{parse_statement, Dialect};
use turso_core::native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule};
use turso_core::schema::{BTreeTable, Column, Schema};
use turso_core::types::{IOCompletions, IOResultOr, TextInput};
use turso_core::{
    Completion, Connection, IOResult, Insn, LimboError, NamespaceId, Numeric, OpenOptions,
    ProgramBuilder, Result, Statement, StepResult, Value,
};
use turso_ext::{
    ConstraintInfo, ConstraintOp, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode,
};
use turso_pg_catalog::errcodes::ERRCODE_READ_ONLY_SQL_TRANSACTION;
use turso_pg_catalog::{
    is_writable_object, BuiltinRows, CatalogTable, ObjectCatalog, PgAttrdef, PgAuthid, PgClass,
    PgConstraint, PgDefaultAcl, PgDepend, PgDescription, PgEnum, PgEventTrigger,
    PgForeignDataWrapper, PgIndex, PgInitPrivs, PgLargeobjectMetadata, PgNamespace, PgParameterAcl,
    PgPolicy, PgPublication, PgPublicationNamespace, PgPublicationRel, PgSequence, PgStatisticExt,
    PgSubscription, PgTrigger, PgType, PgUserMapping, RowObject, RowSink,
};

use crate::casts::CastType;
use crate::catalog::{PostgresDialect, TypingMode};
use crate::catalog_writer::CatalogWriter;
use crate::error::sqlstate_error;
use crate::schema_init::TableInit;

/// The table of the tombstones of every catalog. A row has the oid of the
/// catalog and the key of the built-in row that a statement deleted. A key
/// with fewer columns than the table has 0 in the other ones.
pub(crate) const TOMBSTONE_TABLE_NAME: &str = "__turso_internal_pg_tombstones";

/// The number of key columns of [`TOMBSTONE_TABLE_NAME`].
const TOMBSTONE_KEY_COLUMNS: usize = 3;

pub(crate) const TABLE_INIT: TableInit = TableInit {
    table: TOMBSTONE_TABLE_NAME,
    statements: &["CREATE TABLE __turso_internal_pg_tombstones (\
         catalog INTEGER NOT NULL, key1 INTEGER NOT NULL, key2 INTEGER NOT NULL, \
         key3 INTEGER NOT NULL, PRIMARY KEY (catalog, key1, key2, key3))"],
};

/// Each catalog that the frontend serves from its built-in rows and its
/// stored table.
static CATALOG_TABLES: LazyLock<[Catalog; 27]> = LazyLock::new(|| {
    [
        // The statements that create, rename and drop a relation, those
        // that change its owner, its privileges or its row-level security,
        // and those that change the columns or the constraints of a table
        // write it, and the load of the schema state reads it.
        Catalog {
            hides_builtin_row: Some(crate::classes::hides_builtin_row),
            hides_stored_row: Some(crate::classes::hides_stored_row),
            ..Catalog::of::<PgClass>()
        },
        // CREATE SCHEMA and DROP SCHEMA write it, and the schema loader
        // reads it.
        Catalog::of::<PgNamespace>(),
        // COMMENT ON and the statements that drop an object with a comment
        // write it.
        Catalog::of::<PgDescription>(),
        // CREATE TYPE ... AS ENUM and DROP TYPE write it.
        Catalog::of::<PgEnum>(),
        Catalog::of::<PgType>(),
        // No statement writes it yet. pg_dump compares the ACL of an object
        // with its row here.
        Catalog::of::<PgInitPrivs>(),
        // CREATE SEQUENCE and the statements that make a serial or identity
        // column write it, and DROP SEQUENCE deletes its row.
        Catalog::of::<PgSequence>(),
        // The statements that create and drop an index write it, and the
        // load of the schema state reads the table of each index.
        Catalog::of::<PgIndex>(),
        // CREATE POLICY, DROP POLICY and the statements that drop a table
        // with policies write it, and the load of the schema state reads it.
        Catalog::of::<PgPolicy>(),
        // The statements that give a column a default and those that drop
        // the column or its table write it, and the load of the schema
        // state reads it.
        Catalog::of::<PgAttrdef>(),
        // The statements that create and drop a table, add a constraint or
        // drop a column write it, and the load of the schema state reads it.
        Catalog::of::<PgConstraint>(),
        // The statements that create and drop a table, an index, a
        // constraint, a column default, a view or an owned sequence write
        // it, and the load of the schema state reads the owner of each
        // sequence.
        Catalog::of::<PgDepend>(),
        // No statement writes it yet. GRANT ... ON PARAMETER, which tursopg
        // does not have, writes it in PostgreSQL.
        // FIXME(pg-search-path): The name alone decides that a relation is
        // this catalog (is_catalog_table_name). A write to a table of the
        // user's with this name, such as public.pg_parameter_acl, is thus
        // refused, and the name without a schema is the catalog also when
        // the search path has public before pg_catalog. A lookup of the name
        // in pg_class, through the schemas of the search path, would
        // replace it.
        // FIXME(pg-catalog): paracl has the type text, because tursopg has
        // no aclitem type. PostgreSQL has aclitem[]. A row of pg_type for
        // aclitem would replace it.
        Catalog::of::<PgParameterAcl>(),
        // No statement writes it yet.
        Catalog::of::<PgPublication>(),
        // No statement writes it yet: CREATE PUBLICATION is not supported.
        // FIXME(pg-catalog): regnamespace and regrole have no registered
        // type, so a value of one is numeric, and a comparison of it with
        // an oid column, such as `pnnspid = 'public'::regnamespace`, finds
        // no operator. Registered types for them, which take the operators
        // of oid through their rows of pg_cast as regclass does, replace
        // this.
        // FIXME(pg-catalog): The hidden column tableoid of the overlay has
        // the type oid but the operator rows do not check it, so core
        // compares it and refuses an integer: `tableoid = 6237` fails. The
        // implicit casts of pg_cast from int4 and int8 to oid, applied to
        // each operand of a comparison, replace this.
        // FIXME(pg-catalog): `pnpubid || 'x'` finds no operator, because
        // `||` has no row for an operand that is not text. The row of
        // pg_operator for anynonarray || text, which casts the operand to
        // text with its output function, replaces this.
        Catalog::of::<PgPublicationNamespace>(),
        // No statement writes it yet: CREATE PUBLICATION is not supported.
        Catalog::of::<PgPublicationRel>(),
        // No statement writes it yet: CREATE SERVER is not supported.
        // FIXME(pg-catalog): regrole, regnamespace and regproc have no
        // registered type, so a value of one is numeric, and a comparison
        // of it with an oid column, such as
        // `srvowner = 'postgres'::regrole`, finds no operator. Registered
        // types for them, which take the operators of oid through their
        // rows of pg_cast as regclass does, replace this.
        // FIXME(pg-catalog): The hidden column tableoid of the overlay has
        // the type oid but the operator rows do not check it, so core
        // compares it and refuses an integer: `tableoid = 1417` fails. The
        // implicit casts of pg_cast from int4 and int8 to oid, applied to
        // each operand of a comparison, replace this.
        // FIXME(pg-catalog): srvacl has the type text, because tursopg has
        // no aclitem type. PostgreSQL has aclitem[]. A UNION of srvacl with
        // an ACL column that a hand-written catalog declares text[], such
        // as pg_language.lanacl, thus finds no common type. A row of
        // pg_type for aclitem would replace it.
        Catalog::of::<turso_pg_catalog::PgForeignServer>(),
        // No statement writes it yet.
        // FIXME(pg-catalog): subskiplsn has the type text, because tursopg
        // has no pg_lsn type. PostgreSQL has pg_lsn. A row of pg_type for
        // pg_lsn would replace it.
        Catalog::of::<PgSubscription>(),
        // No statement writes it yet. ALTER DEFAULT PRIVILEGES is not
        // supported, so the catalog has no rows.
        // FIXME(pg-catalog): regnamespace and regrole have no
        // registered type, so a value of one is numeric, and a comparison
        // of it with an oid column, such as
        // `defaclnamespace = 'public'::regnamespace`, finds no operator. Registered
        // types for them, which take the operators of oid through their
        // rows of pg_cast as regclass does, replace this.
        // FIXME(pg-catalog): The hidden column tableoid of the overlay has
        // the type oid but the operator rows do not check it, so core
        // compares it and refuses an integer: `tableoid = 826` fails. The
        // implicit casts of pg_cast from int4 and int8 to oid, applied to
        // each operand of a comparison, replace this.
        // FIXME(pg-catalog): defaclacl has the type text, because tursopg
        // has no aclitem type. PostgreSQL has aclitem[]. A row of pg_type
        // for aclitem would replace it.
        Catalog::of::<PgDefaultAcl>(),
        // No statement writes it yet: CREATE EVENT TRIGGER is not supported.
        // FIXME(pg-catalog): A comparison of an oid column of this catalog
        // (oid, evtowner, evtfoid) with a value of regrole, regproc or
        // another reg* type that is not regclass or regtype fails with
        // "operator does not exist: oid = numeric", because tursopg gives
        // such a value the type numeric. PostgreSQL casts the value to oid
        // with the implicit cast of pg_cast and compares with oideq. An
        // expression tree that carries the reg* type and a lookup in pg_cast
        // would replace it.
        Catalog::of::<PgEventTrigger>(),
        // No statement writes it yet: CREATE STATISTICS is refused.
        // FIXME(pg-search-path): The name alone decides that a relation is
        // this catalog (is_catalog_table_name). A write to a table of the
        // user's with this name, such as public.pg_statistic_ext, is thus
        // refused. A check of the schema that the statement names, or a
        // lookup of the name in pg_class through the schemas of the search
        // path, would replace it.
        // FIXME(pg-catalog): stxexprs has the type text, because tursopg has
        // no pg_node_tree type. A row of pg_type for pg_node_tree would
        // replace it.
        Catalog::of::<PgStatisticExt>(),
        // No statement writes it yet: CREATE TRIGGER does not write a row.
        // FIXME(pg-catalog): tgqual has the type text, because tursopg has
        // no pg_node_tree type. PostgreSQL has pg_node_tree. A row of
        // pg_type for pg_node_tree would replace it.
        // FIXME(pg-catalog): The hidden column tableoid of the overlay has
        // the type oid but the operator rows do not check it, so core
        // compares it and refuses an integer: `tableoid = 2620` fails. The
        // implicit casts of pg_cast from int4 and int8 to oid, applied to
        // each operand of a comparison, replace this.
        Catalog::of::<PgTrigger>(),
        // No statement writes it yet: CREATE USER MAPPING is not supported.
        // FIXME(pg-search-path): the name alone makes a relation this
        // catalog. PostgreSQL finds a relation through the schema that the
        // statement names, or else through search_path. A write of a user
        // table public.pg_user_mapping is thus refused as a write of the
        // catalog, and the name without a schema is the catalog also when
        // search_path has public before pg_catalog. A lookup of the name
        // in pg_class by the schemas of search_path would replace the
        // list of names of is_catalog_table_name.
        Catalog::of::<PgUserMapping>(),
        // No statement writes it yet. pg_dump reads it to find the
        // functions of a transform.
        Catalog::of::<turso_pg_catalog::PgTransform>(),
        // No statement writes it yet.
        // FIXME(pg-catalog): fdwacl has the type text, because tursopg has
        // no aclitem type. PostgreSQL has aclitem[]. A UNION of fdwacl with
        // an ACL column that a hand-written catalog declares text[], such
        // as pg_language.lanacl, thus finds no common type. A row of
        // pg_type for aclitem would replace it.
        Catalog::of::<PgForeignDataWrapper>(),
        // No statement writes it yet: the frontend has no large objects.
        // FIXME(pg-catalog): lomacl has the type text, because tursopg has
        // no aclitem type. PostgreSQL has aclitem[]. The array operators
        // @>, <@ and && thus refuse lomacl, and its attndims is 0. A row of
        // pg_type for aclitem would replace it.
        Catalog::of::<PgLargeobjectMetadata>(),
        // CREATE ROLE and DROP ROLE write it, and the load of the schema
        // state reads the roles.
        // FIXME(pg-search-path): The name alone decides that a relation is
        // this catalog, as for pg_parameter_acl above.
        Catalog::of::<PgAuthid>(),
    ]
});

/// Registers the virtual table of each catalog of [`CATALOG_TABLES`] as
/// the overlay of its stored table.
pub(crate) fn register_catalog_tables(mut options: OpenOptions) -> OpenOptions {
    for catalog in CATALOG_TABLES.iter() {
        options = options.table_overlay(catalog.name(), CatalogVTab(catalog));
    }
    options
}

/// The columns of the overlay of the catalog `name` of [`CATALOG_TABLES`],
/// without `tableoid`. None for a name that is not one of the catalogs.
pub(crate) fn overlay_columns(name: &str) -> Option<Vec<Column>> {
    let catalog = CATALOG_TABLES
        .iter()
        .find(|catalog| catalog.name() == name)?;
    Some(catalog.table.columns().to_vec())
}

/// The stored table uses int4 for regproc. The generated column types
/// distinguish procedure references from ordinary integers for output.
pub(crate) fn is_type_procedure(table: &str, column: &str) -> bool {
    table == PgType::NAME
        && catalog::<PgType>()
            .table
            .get_column(column)
            .is_some_and(|(index, _)| PgType::COLUMN_TYPES[index] == "regproc")
}

/// Whether `name` is the name of a catalog of [`CATALOG_TABLES`].
pub(crate) fn is_catalog_table(name: &str) -> bool {
    CATALOG_TABLES
        .iter()
        .any(|catalog| name.eq_ignore_ascii_case(catalog.name()))
}

/// The catalog `C` of [`CATALOG_TABLES`]. Fails when the list does not
/// have it, which is a bug of the frontend.
pub(crate) fn catalog<C: CatalogTable>() -> &'static Catalog {
    CATALOG_TABLES
        .iter()
        .find(|catalog| catalog.name() == C::NAME)
        .unwrap_or_else(|| panic!("{} is not in CATALOG_TABLES", C::NAME))
}

/// The statements that create the stored tables of the catalogs that the
/// database of `schema` does not have yet. The frontend runs them when it
/// opens a database, with its other tables, so the first write to a
/// catalog writes a row and does not change the schema.
pub(crate) fn create_missing_catalog_tables(
    schema: &Schema,
) -> impl Iterator<Item = &'static str> + '_ {
    CATALOG_TABLES
        .iter()
        .filter(|catalog| {
            schema
                .get_btree_table(NamespaceId::ROOT, catalog.name())
                .is_none()
        })
        .flat_map(|catalog| catalog.create_sql.iter().map(String::as_str))
}

/// A catalog of [`CATALOG_TABLES`]: what its [`CatalogTable`] says, and the
/// SQL of its stored table.
pub(crate) struct Catalog {
    /// The catalog as core reads its `CREATE TABLE`: its name and its
    /// columns.
    table: BTreeTable,
    /// For each column, how the overlay reads a value of a built-in row.
    readers: Vec<BuiltinReader>,
    /// The oid of the catalog in `pg_class`, the `tableoid` of its rows.
    table_oid: i64,
    rows: &'static dyn BuiltinRows,
    /// The object that a row belongs to. Its columns are key columns.
    object: RowObject,
    /// The indexes of the built-in rows that a statement can delete, in
    /// order. A cursor reads the tombstones only when its filter can return
    /// one of them.
    deletable: Vec<usize>,
    /// The `CREATE TABLE` and `CREATE INDEX` statements of the stored
    /// table, which holds the rows that statements wrote: the columns and
    /// the indexes of the catalog in PostgreSQL.
    create_sql: Vec<String>,
    /// At position `n`, the query that reads the stored rows whose first
    /// `n` key columns are equal to the parameters. Position 0 reads all
    /// rows.
    select_sql: Vec<String>,
    /// Whether a statement does not see a built-in row, for a catalog with
    /// built-in rows of objects that tursopg does not have. The function
    /// gets the schema of the connection and the values of the row.
    hides_builtin_row: Option<fn(&Schema, &[Value]) -> bool>,
    /// Whether a statement does not see a stored row, for a catalog with
    /// stored rows that a statement must not see. The function gets the
    /// schema of the connection and the values of the row.
    hides_stored_row: Option<fn(&Schema, &[Value]) -> bool>,
}

impl Catalog {
    fn of<C: CatalogTable>() -> Self {
        // The dialect reads the SQL as it reads the SQL of the stored
        // table when it loads the schema of a database.
        let table = catalog_dialect()
            .parse_table_sql(C::CREATE_SQL, 0)
            .unwrap_or_else(|error| {
                panic!("the CREATE TABLE of {} is malformed: {error}", C::NAME)
            });
        let columns = column_names(&table);
        assert_eq!(
            C::COLUMN_TYPES.len(),
            columns.len(),
            "{} has a type for each column",
            C::NAME
        );
        let readers = table.columns().iter().map(BuiltinReader::of).collect();
        let key = C::ROWS.key_columns();
        assert!(
            key.len() <= TOMBSTONE_KEY_COLUMNS,
            "a tombstone holds the key of a row of {}",
            C::NAME
        );
        let object = C::OBJECT
            .unwrap_or_else(|| panic!("{} does not say which object a row is of", C::NAME));
        let object_columns = match object.catalog {
            ObjectCatalog::Fixed(_) => vec![object.oid_column],
            ObjectCatalog::Column(column) => vec![object.oid_column, column],
        };
        assert!(
            key.is_empty() || object_columns.iter().all(|column| key.contains(column)),
            "the key of {} has the columns of the object of a row",
            C::NAME
        );
        let create_sql = std::iter::once(table.to_sql_as(C::NAME))
            .chain(C::INDEX_SQL.iter().map(|sql| index_sql(sql, C::NAME)))
            .collect();
        let select_list = columns.join(", ");
        let select_sql = (0..=key.len())
            .map(|prefix| {
                let condition: Vec<String> = key[..prefix]
                    .iter()
                    .enumerate()
                    .map(|(position, &column)| format!("{} = ?{}", columns[column], position + 1))
                    .collect();
                let where_clause = if condition.is_empty() {
                    String::new()
                } else {
                    format!(" WHERE {}", condition.join(" AND "))
                };
                format!("SELECT {select_list}, rowid FROM {}{where_clause}", C::NAME)
            })
            .collect();
        let mut catalog = Self {
            table,
            readers,
            table_oid: i64::from(C::OID),
            rows: C::ROWS,
            object,
            deletable: Vec::new(),
            create_sql,
            select_sql,
            hides_builtin_row: None,
            hides_stored_row: None,
        };
        // A tombstone names a built-in row by its key, so a catalog without
        // a key has none.
        let deletable = if key.is_empty() { 0 } else { C::ROWS.len() };
        catalog.deletable = (0..deletable)
            .filter(|&index| {
                let mut row = Vec::new();
                C::ROWS.row(index, &mut ValueRow(&mut row));
                catalog
                    .key_values(&row)
                    .is_ok_and(|key| catalog.is_writable(&key))
            })
            .collect();
        catalog
    }

    /// The name of the catalog, such as `pg_description`, which is also the
    /// name of its stored table.
    pub(crate) fn name(&self) -> &str {
        self.table.name.as_str()
    }

    /// The number of indexes of the stored table.
    pub(crate) fn index_count(&self) -> usize {
        // The first statement creates the table, and each other one an index.
        self.create_sql.len() - 1
    }

    /// The names of the columns, in order.
    fn columns(&self) -> Vec<&str> {
        column_names(&self.table)
    }

    /// The number of columns.
    fn column_count(&self) -> usize {
        self.table.columns().len()
    }

    /// The positions of the key columns.
    fn key(&self) -> &'static [usize] {
        self.rows.key_columns()
    }

    /// The position of the column with the oid of the object that a row
    /// belongs to.
    pub(crate) fn object_oid_column(&self) -> usize {
        self.object.oid_column
    }

    /// Whether a statement can write the row with the key `key`: insert it,
    /// delete it or replace it. The object that the row belongs to decides,
    /// as [`is_writable_object`] says.
    pub(crate) fn is_writable(&self, key: &[i64]) -> bool {
        assert_eq!(key.len(), self.key().len(), "a key of {}", self.name());
        // The oid in the key column that is the column `column` of a row.
        let oid = |column: usize| {
            let position = self
                .key()
                .iter()
                .position(|key_column| *key_column == column)
                .expect("the columns of the object are key columns");
            u32::try_from(key[position]).ok()
        };
        let catalog = match self.object.catalog {
            ObjectCatalog::Fixed(catalog) => Some(catalog),
            ObjectCatalog::Column(column) => oid(column),
        };
        match (catalog, oid(self.object.oid_column)) {
            (Some(catalog), Some(object)) => is_writable_object(catalog, object),
            // No object has an oid outside the range of an oid.
            _ => false,
        }
    }

    /// The engine statements that insert `row`, one value for each column.
    /// When a built-in row has the key of `row`, the new row replaces it:
    /// the statements also write the tombstone of the built-in row.
    ///
    /// Fails when the row cannot be written, which the caller refuses
    /// before it gets here.
    pub(crate) fn insert_statements(&self, row: &[Value]) -> Result<Vec<String>> {
        assert_eq!(row.len(), self.column_count(), "a row of {}", self.name());
        let key = self.key_values(row)?;
        let mut statements = self.tombstone_statements(&key)?;
        let values: Vec<String> = row
            .iter()
            .map(|value| value.exec_quote().to_string())
            .collect();
        statements.push(format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.name(),
            self.columns().join(", "),
            values.join(", ")
        ));
        Ok(statements)
    }

    /// The engine statements that delete the row whose key columns have the
    /// values `key`, in the order of the key: they delete the stored row,
    /// and write the tombstone of the built-in row with that key.
    ///
    /// Fails when the row cannot be written, which the caller refuses
    /// before it gets here.
    pub(crate) fn delete_statements(&self, key: &[i64]) -> Result<Vec<String>> {
        let mut statements = self.tombstone_statements(key)?;
        let condition: Vec<String> = self
            .key()
            .iter()
            .zip(key)
            .map(|(&column, value)| format!("{} = {value}", self.columns()[column]))
            .collect();
        statements.push(format!(
            "DELETE FROM {} WHERE {}",
            self.name(),
            condition.join(" AND ")
        ));
        Ok(statements)
    }

    /// The engine statement that writes the tombstone of the built-in row
    /// with the key `key`, or nothing when no built-in row has that key.
    /// Fails when a statement cannot write the row with that key.
    fn tombstone_statements(&self, key: &[i64]) -> Result<Vec<String>> {
        let Some(values) = self.tombstone_row(key)? else {
            return Ok(Vec::new());
        };
        let values: Vec<String> = values.iter().map(i64::to_string).collect();
        // The built-in row can have a tombstone already.
        Ok(vec![format!(
            "INSERT INTO {TOMBSTONE_TABLE_NAME} VALUES ({}) ON CONFLICT DO NOTHING",
            values.join(", ")
        )])
    }

    /// Emits the bytecode that writes the tombstone of the built-in row
    /// with the key `key`, for a statement that writes the catalog with
    /// bytecode. The statement fails when the row has a tombstone already,
    /// and when a statement cannot write the row.
    pub(crate) fn emit_tombstone(
        &self,
        program: &mut ProgramBuilder,
        schema: &Schema,
        key: &[i64],
    ) -> Result<()> {
        let values = self.tombstone_row(key)?.ok_or_else(|| {
            LimboError::InternalError(format!(
                "a statement would delete the row {key:?} of {}, which is not a built-in row",
                self.name()
            ))
        })?;
        let writer = CatalogWriter::open_table(program, schema, TOMBSTONE_TABLE_NAME, 1)?
            .ok_or_else(|| {
                sqlstate_error(
                    ERRCODE_READ_ONLY_SQL_TRANSACTION,
                    format!("the database has no {TOMBSTONE_TABLE_NAME} table"),
                    None,
                )
            })?;
        let row = writer.alloc_row(program);
        program.emit_insn(Insn::NewRowid {
            cursor: writer.table_cursor(),
            rowid_reg: row.rowid,
            prev_largest_reg: 0,
        });
        for (position, value) in values.into_iter().enumerate() {
            program.emit_int(value, row.column(position));
        }
        writer.insert(program, &row);
        Ok(())
    }

    /// The values of the columns of the tombstone of the built-in row with
    /// the key `key`, or `None` when no built-in row has that key. Fails
    /// when a statement cannot write the row with that key.
    fn tombstone_row(&self, key: &[i64]) -> Result<Option<Vec<i64>>> {
        if !self.is_writable(key) {
            return Err(LimboError::InternalError(format!(
                "a statement would write the row {key:?} of {}, which cannot be written",
                self.name()
            )));
        }
        if self.rows.key_range(key).is_empty() {
            return Ok(None);
        }
        let mut values = vec![self.table_oid];
        values.extend(key);
        values.resize(1 + TOMBSTONE_KEY_COLUMNS, 0);
        Ok(Some(values))
    }

    /// The query that reads the keys of the tombstones of the catalog.
    pub(crate) fn select_tombstones_sql(&self) -> String {
        format!(
            "SELECT key1, key2, key3 FROM {TOMBSTONE_TABLE_NAME} WHERE catalog = {}",
            self.table_oid
        )
    }

    /// Changes the values of `row`, a built-in row, to the values that the
    /// types of the columns store.
    fn convert_row(&self, connection: &Arc<Connection>, row: &mut [Value]) -> Result<()> {
        for (value, reader) in row.iter_mut().zip(&self.readers) {
            reader.read(connection, value)?;
        }
        Ok(())
    }

    /// The values of the key columns of `row`.
    fn key_values(&self, row: &[Value]) -> Result<Vec<i64>> {
        self.key()
            .iter()
            .map(|&column| {
                row[column].as_int().ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "the key column {} of a row of {} is not an integer",
                        self.columns()[column],
                        self.name()
                    ))
                })
            })
            .collect()
    }
}

/// How the overlay reads a value of a column of a built-in row. A built-in
/// row holds a value as PostgreSQL prints it, and the overlay gives the
/// value that the type of the column stores, as the stored table holds it.
#[derive(Clone, Copy)]
enum BuiltinReader {
    /// The type stores the value as the row holds it.
    AsHeld,
    /// The INPUT of the type reads the text of the value.
    Input(TextInput),
    /// The column is an array of this type. A cast from text to the array
    /// reads the text of the value.
    Array(CastType),
}

impl BuiltinReader {
    fn of(column: &Column) -> Self {
        if column.is_array() {
            let element = crate::catalog::pg_type_oid(&column.ty_str)
                .and_then(crate::catalog::pg_type_name)
                .and_then(CastType::from_name)
                .unwrap_or_else(|| panic!("no cast gives an array of {}", column.ty_str));
            return Self::Array(element);
        }
        match crate::pg_type::input_of_type_that_stores_no_text(&column.ty_str) {
            Some(input) => Self::Input(input),
            None => Self::AsHeld,
        }
    }

    /// Changes `value` of a built-in row to the value that the type stores.
    fn read(self, connection: &Arc<Connection>, value: &mut Value) -> Result<()> {
        let Value::Text(text) = &*value else {
            return Ok(());
        };
        *value = match self {
            Self::AsHeld => return Ok(()),
            Self::Input(input) => input(None, text.as_str())?,
            Self::Array(element) => crate::cast_planning::convert_array(
                connection,
                value,
                CastType::Text,
                element,
                None,
            )?,
        };
        Ok(())
    }
}

/// The statement `sql`, a `CREATE TABLE` or `CREATE INDEX` statement that
/// the generator writes for a catalog.
///
/// FIXME(registered-types): The generator writes the SQL of a catalog in
/// the syntax of the engine, as the engine stores the SQL of an internal
/// table, so the internal dialect of the PostgreSQL dialect parses it.
/// Once each column has its type, the generator writes PostgreSQL syntax.
fn parse_catalog_sql(sql: &str) -> ast::Stmt {
    match parse_statement(catalog_dialect().get_internal_dialect().as_ref(), sql) {
        Ok(Some(ast::Cmd::Stmt(stmt))) => stmt,
        other => panic!("the generated statement {sql:?} does not parse: {other:?}"),
    }
}

/// The dialect that reads the SQL of a catalog.
fn catalog_dialect() -> PostgresDialect {
    PostgresDialect::with_typing(TypingMode::default())
}

/// `sql`, a `CREATE INDEX` statement that the generator writes for the
/// catalog `name`, as the engine writes it. Fails when the statement is
/// not an index on the catalog, which is a bug of the generator.
fn index_sql(sql: &str, name: &str) -> String {
    let stmt = parse_catalog_sql(sql);
    let ast::Stmt::CreateIndex { tbl_name, .. } = &stmt else {
        panic!("an index statement of {name} is not CREATE INDEX: {stmt}");
    };
    assert_eq!(tbl_name.as_str(), name, "an index statement of {name}");
    stmt.to_string()
}

/// The names of the columns of `table`, in order.
fn column_names(table: &BTreeTable) -> Vec<&str> {
    table
        .columns()
        .iter()
        .map(|column| column.name.as_str())
        .collect()
}

/// The virtual table of a catalog of [`CATALOG_TABLES`]. It has the columns
/// of the catalog and the hidden system column `tableoid` after them.
#[derive(Clone, Copy)]
struct CatalogVTab(&'static Catalog);

impl std::fmt::Debug for CatalogVTab {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogVTab")
            .field("name", &self.0.name())
            .finish()
    }
}

impl VirtualTableModule for CatalogVTab {
    type Table = Self;

    /// The `CREATE TABLE` statement of the overlay: the columns of the
    /// stored table and the column `tableoid` after them. The overlay is
    /// STRICT, as the stored table is, so that its columns have the types
    /// that they name.
    fn schema(&self, _args: &[Value]) -> Result<String> {
        let create_sql = self.0.table.to_sql();
        let columns = create_sql
            .strip_suffix(") STRICT")
            .expect("the stored table of a catalog is STRICT");
        Ok(format!("{columns}, tableoid oid HIDDEN) STRICT"))
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(*self)
    }

    fn innocuous(&self) -> bool {
        true
    }
}

impl VirtualTable for CatalogVTab {
    type Cursor = CatalogCursor;

    fn open(&self, conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(CatalogCursor {
            conn,
            catalog: self.0,
            builtin: 0..0,
            deleted: Vec::new(),
            tombstones: None,
            statements: (0..self.0.select_sql.len()).map(|_| None).collect(),
            active: None,
            filter: Filter::Idle,
            current: Current::Done,
            filtered: false,
            builtin_rows: Vec::new(),
            row: Vec::new(),
        })
    }

    /// Uses equalities on the first columns of the key to read only the
    /// rows with these key values. `idx_num` is the number of key columns
    /// with an equality, and the arguments are their values in key order.
    ///
    /// The constraints are not omitted: the cursor can return rows that do
    /// not match, for example when a value is text, and VDBE then compares
    /// each value with SQL rules.
    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> std::result::Result<IndexInfo, ResultCode> {
        let mut constraint_usages = vec![
            ConstraintUsage {
                argv_index: None,
                omit: false,
            };
            constraints.len()
        ];
        let key = self.0.key();
        let mut prefix = 0;
        for &column in key {
            let Some(position) = constraints.iter().position(|constraint| {
                constraint.usable
                    && constraint.op == ConstraintOp::Eq
                    && constraint.column_index as usize == column
            }) else {
                break;
            };
            prefix += 1;
            constraint_usages[position].argv_index = Some(prefix as u32);
        }
        let rows = self.0.rows.len();
        let (estimated_cost, estimated_rows) = if prefix > 0 && prefix == key.len() {
            (1.0, 1)
        } else if prefix > 0 {
            (10.0, 10)
        } else {
            // The stored table adds rows that no estimate knows.
            (rows as f64, u32::try_from(rows).unwrap_or(u32::MAX - 1))
        };
        Ok(IndexInfo {
            idx_num: prefix as i32,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost,
            estimated_rows,
            constraint_usages,
        })
    }
}

/// The step that `filter` of a [`CatalogCursor`] is at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Filter {
    /// No filter is in progress. The next call starts one.
    Idle,
    /// The filter reads the tombstones, which it does before it reads its
    /// first row.
    ReadingTombstones,
    /// The filter reads its first row.
    ReadingFirstRow,
}

/// Where the row of a [`CatalogCursor`] comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Current {
    /// The built-in row with this index in the built-in rows.
    Builtin(usize),
    /// The stored row with this rowid.
    Stored(i64),
    /// After the last row.
    Done,
}

/// The values of a built-in row, as the values of core.
struct ValueRow<'a>(&'a mut Vec<Value>);

impl RowSink for ValueRow<'_> {
    fn null(&mut self) {
        self.0.push(Value::Null);
    }

    fn integer(&mut self, value: i64) {
        self.0.push(Value::from_i64(value));
    }

    fn real(&mut self, value: f64) {
        self.0.push(Value::from_f64(value));
    }

    fn text(&mut self, value: &'static str) {
        self.0.push(Value::from_text(value));
    }

    fn text_owned(&mut self, value: String) {
        self.0.push(Value::from_text(value));
    }
}

/// A cursor over the rows of a catalog: first the matching built-in rows
/// without a tombstone, then the matching stored rows. It reads one row at a
/// time.
struct CatalogCursor {
    conn: Arc<Connection>,
    catalog: &'static Catalog,
    /// The built-in rows of the filter that the cursor did not read yet.
    builtin: Range<usize>,
    /// The indexes of the built-in rows that have a tombstone, when the
    /// filter can return a row that a statement can delete.
    deleted: Vec<usize>,
    /// The statement that reads the tombstones of the catalog. It is
    /// prepared the first time a filter needs it.
    tombstones: Option<Statement>,
    /// The statement that reads the stored table, at the position of its
    /// query in `Catalog::select_sql`. A statement is prepared the first
    /// time a filter needs it, and the next filters reuse it, because a
    /// cursor on the inner side of a join is filtered many times.
    statements: Vec<Option<Statement>>,
    /// The position in `statements` of the statement of the filter, while
    /// the cursor reads the stored rows.
    active: Option<usize>,
    /// The step of `filter` that continues when VDBE calls it again after
    /// it returned IO.
    filter: Filter,
    current: Current,
    /// Whether a filter ran on the cursor.
    filtered: bool,
    /// At the index of a built-in row, its values as the types of the
    /// columns store them, once the cursor read the row. A conversion
    /// parses text, and the cursor of the inner side of a join or of a
    /// correlated subquery reads the same built-in rows for each outer row.
    /// Empty until the cursor is filtered a second time, so that a cursor
    /// that is filtered once keeps no rows.
    builtin_rows: Vec<Option<Vec<Value>>>,
    /// The values of the current row, without `tableoid`, when the row is
    /// not in `builtin_rows`.
    row: Vec<Value>,
}

impl VirtualTableCursor for CatalogCursor {
    fn filter(&mut self, args: &[Value], _idx_str: Option<&str>, idx_num: i32) -> IOResultOr<bool> {
        if self.filter == Filter::Idle {
            if self.filtered && self.builtin_rows.is_empty() {
                self.builtin_rows
                    .resize_with(self.catalog.rows.len(), || None);
            }
            self.filtered = true;
            let key_len = self.catalog.key().len();
            let prefix_len = usize::try_from(idx_num).unwrap_or(usize::MAX);
            if prefix_len > key_len || args.len() != prefix_len {
                return Err(LimboError::InternalError(format!(
                    "{} has no plan {idx_num} with {} arguments",
                    self.catalog.name(),
                    args.len()
                ))
                .into());
            }
            let mut prefix = Vec::with_capacity(prefix_len);
            for arg in args {
                match key_of(arg) {
                    Key::Value(value) => prefix.push(value),
                    Key::NoRow => {
                        self.current = Current::Done;
                        self.row.clear();
                        return Ok(IOResult::Done(false));
                    }
                    // VDBE compares each row with the value.
                    Key::AnyRow => break,
                }
            }
            self.filter = self.start(&prefix)?;
        }
        if self.filter == Filter::ReadingTombstones {
            if let IOResult::IO(completions) = self.read_tombstones()? {
                return Ok(IOResult::IO(completions));
            }
            self.filter = Filter::ReadingFirstRow;
        }
        let result = self.advance();
        if !matches!(result, Ok(IOResult::IO(_))) {
            self.filter = Filter::Idle;
        }
        result
    }

    fn next(&mut self) -> IOResultOr<bool> {
        if self.current == Current::Done {
            return Ok(IOResult::Done(false));
        }
        self.advance()
    }

    /// The rowid of the current row: the index of a built-in row in the
    /// built-in rows plus 1, and minus the rowid of a stored row, so that
    /// no two rows have the same rowid.
    fn rowid(&self) -> i64 {
        match self.current {
            Current::Builtin(index) => index as i64 + 1,
            Current::Stored(rowid) => -rowid,
            Current::Done => 0,
        }
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        let value = match self.current {
            Current::Done => Value::Null,
            // `tableoid` is the column after the columns of the catalog.
            _ if column == self.catalog.column_count() => Value::from_i64(self.catalog.table_oid),
            _ => self.values()[column].clone(),
        };
        Ok(IOResult::Done(value))
    }
}

impl CatalogCursor {
    /// The values of the current row, without `tableoid`.
    fn values(&self) -> &[Value] {
        match self.current {
            Current::Builtin(index) if !self.builtin_rows.is_empty() => self.builtin_rows[index]
                .as_deref()
                .expect("advance converts a built-in row before it makes the row current"),
            Current::Builtin(_) | Current::Stored(_) => &self.row,
            Current::Done => unreachable!("{} has no current row", self.catalog.name()),
        }
    }

    /// Starts a filter that reads the rows whose key starts with `prefix`.
    /// Returns the first step of the filter.
    fn start(&mut self, prefix: &[i64]) -> Result<Filter> {
        self.builtin = self.catalog.rows.key_range(prefix);
        self.active = None;
        self.deleted.clear();
        // Most filters return no built-in row that a statement can delete,
        // and those do not read the tombstones. A database that the
        // frontend never opened writable has no table, and no tombstones.
        let reads_tombstones = self
            .catalog
            .deletable
            .iter()
            .any(|index| self.builtin.contains(index))
            && self
                .conn
                .current_schema()
                .get_btree_table(NamespaceId::ROOT, TOMBSTONE_TABLE_NAME)
                .is_some();
        if reads_tombstones {
            match &mut self.tombstones {
                Some(statement) => statement.reset()?,
                None => {
                    let sql = self.catalog.select_tombstones_sql();
                    self.tombstones = Some(self.conn.prepare_internal(&sql)?);
                }
            }
        }
        // Core reads the overlay only while the stored table exists, so
        // the statement finds it.
        let slot = &mut self.statements[prefix.len()];
        let statement = match slot {
            Some(statement) => {
                statement.reset()?;
                statement
            }
            None => slot.insert(
                self.conn
                    .prepare_internal(&self.catalog.select_sql[prefix.len()])?,
            ),
        };
        for (position, value) in prefix.iter().enumerate() {
            let index = NonZero::new(position + 1).expect("a parameter index is at least 1");
            statement.bind_at(index, Value::from_i64(*value))?;
        }
        self.active = Some(prefix.len());
        Ok(if reads_tombstones {
            Filter::ReadingTombstones
        } else {
            Filter::ReadingFirstRow
        })
    }

    /// Reads the tombstones of the catalog, and records the built-in rows
    /// that have one. Calling it again after it returned I/O continues the
    /// read.
    fn read_tombstones(&mut self) -> IOResultOr<()> {
        let statement = self
            .tombstones
            .as_mut()
            .expect("the statement of the tombstones is prepared");
        let key_len = self.catalog.key().len();
        loop {
            match statement.step()? {
                StepResult::Row => {
                    let row = statement.row().expect("a step that returns a row has one");
                    let key = row
                        .get_values()
                        .take(key_len)
                        .map(Value::as_int)
                        .collect::<Option<Vec<i64>>>()
                        .ok_or_else(|| {
                            LimboError::Corrupt(format!(
                                "a tombstone of {} has a key that is not an integer",
                                self.catalog.name()
                            ))
                        })?;
                    self.deleted.extend(self.catalog.rows.key_range(&key));
                }
                StepResult::Done => return Ok(IOResult::Done(())),
                waiting => return Ok(IOResult::IO(completions_of(statement, waiting)?)),
            }
        }
    }

    /// Moves to the next row: the next built-in row without a tombstone,
    /// and after the last one the next stored row. Calling it again after
    /// it returned I/O continues the read of the stored row.
    fn advance(&mut self) -> IOResultOr<bool> {
        let deleted = &self.deleted;
        while let Some(index) = self.builtin.find(|index| !deleted.contains(index)) {
            if self.builtin_rows.is_empty() {
                self.row.clear();
                self.catalog.rows.row(index, &mut ValueRow(&mut self.row));
                self.catalog.convert_row(&self.conn, &mut self.row)?;
            } else if self.builtin_rows[index].is_none() {
                let mut row = Vec::with_capacity(self.catalog.column_count());
                self.catalog.rows.row(index, &mut ValueRow(&mut row));
                self.catalog.convert_row(&self.conn, &mut row)?;
                self.builtin_rows[index] = Some(row);
            }
            self.current = Current::Builtin(index);
            let hidden = self
                .catalog
                .hides_builtin_row
                .is_some_and(|hides| hides(&self.conn.current_schema(), self.values()));
            if !hidden {
                return Ok(IOResult::Done(true));
            }
        }
        let Some(position) = self.active else {
            self.current = Current::Done;
            self.row.clear();
            return Ok(IOResult::Done(false));
        };
        let statement = self.statements[position]
            .as_mut()
            .expect("the statement of the filter is prepared");
        loop {
            match statement.step()? {
                StepResult::Row => {
                    let row = statement.row().expect("a step that returns a row has one");
                    let mut values: Vec<Value> = row.get_values().cloned().collect();
                    let rowid = values
                        .pop()
                        .and_then(|rowid| rowid.as_int())
                        .ok_or_else(|| {
                            LimboError::Corrupt(format!(
                                "a row of {} has no integer rowid",
                                self.catalog.name()
                            ))
                        })?;
                    let hidden = self
                        .catalog
                        .hides_stored_row
                        .is_some_and(|hides| hides(&self.conn.current_schema(), &values));
                    if hidden {
                        continue;
                    }
                    self.row = values;
                    self.current = Current::Stored(rowid);
                    return Ok(IOResult::Done(true));
                }
                StepResult::Done => {
                    self.active = None;
                    self.current = Current::Done;
                    self.row.clear();
                    return Ok(IOResult::Done(false));
                }
                waiting => return Ok(IOResult::IO(completions_of(statement, waiting)?)),
            }
        }
    }
}

/// What the cursor waits for after a step of `statement` that returned
/// `result`, which is not a row and not the end.
fn completions_of(statement: &mut Statement, result: StepResult) -> Result<IOCompletions> {
    match result {
        StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => Ok(statement
            .take_io_completions()
            .unwrap_or_else(|| IOCompletions(Completion::new_yield()))),
        StepResult::Interrupt => Err(LimboError::Interrupt),
        StepResult::Busy => Err(LimboError::Busy),
        StepResult::Row | StepResult::Done => {
            unreachable!("the caller handles a row and the end")
        }
    }
}

/// What the argument of a lookup asks for.
enum Key {
    /// The rows whose key column has this value.
    Value(i64),
    /// No row: no integer is equal to the value.
    NoRow,
    /// Any row. VDBE compares each row with the value.
    AnyRow,
}

/// The integer that `value` can be equal to. A key column is an integer,
/// which is equal only to an integer, or to a real with the same value. A
/// text or blob value can be equal after the comparison converts it, so the
/// cursor then reads all rows from this column on and VDBE decides.
fn key_of(value: &Value) -> Key {
    match value {
        Value::Null => Key::NoRow,
        Value::Numeric(Numeric::Integer(integer)) => Key::Value(*integer),
        Value::Numeric(Numeric::Float(real)) => {
            let real = f64::from(*real);
            // -2^63 and 2^63 are exact as f64. Every real in this range
            // that has no fraction is an i64.
            if real.fract() == 0.0
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&real)
            {
                Key::Value(real as i64)
            } else {
                Key::NoRow
            }
        }
        Value::Text(_) | Value::Blob(_) => Key::AnyRow,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_pg_catalog::PgCollation;

    fn connection() -> crate::PgConnection {
        let (io, db) = crate::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        drop(io);
        crate::PgConnection::connect(&db).unwrap()
    }

    #[test]
    fn the_stored_table_has_the_name_the_columns_and_the_indexes_of_the_catalog() {
        let description = Catalog::of::<PgDescription>();
        assert_eq!(description.name(), "pg_description");
        assert_eq!(
            description.create_sql,
            [
                "CREATE TABLE pg_description (objoid oid NOT NULL, \
                 classoid oid NOT NULL, objsubid int4 NOT NULL, \
                 description text NOT NULL) STRICT",
                "CREATE UNIQUE INDEX pg_description_o_c_o_index \
                 ON pg_description (objoid, classoid, objsubid)",
            ]
        );
        assert_eq!(
            description.select_sql[2],
            "SELECT objoid, classoid, objsubid, description, rowid \
             FROM pg_description WHERE objoid = ?1 AND classoid = ?2"
        );
        // A catalog whose key is its oid has the oid as its PRIMARY KEY and
        // no index on it. An int4 PRIMARY KEY is the rowid, which the types
        // of PostgreSQL decide, so pg_collation has the rowid as its oid.
        // pg_collation is not on the list, but its stored table would have
        // this SQL.
        let collation = Catalog::of::<PgCollation>();
        assert!(collation.table.get_rowid_alias_column().is_some());
        assert!(
            collation.create_sql[0].starts_with("CREATE TABLE pg_collation (oid oid PRIMARY KEY,")
        );
        assert!(!collation
            .create_sql
            .iter()
            .any(|sql| sql.contains("pg_collation_oid_index")));
        assert_eq!(
            collation.select_sql[1],
            format!(
                "SELECT {}, rowid FROM pg_collation WHERE oid = ?1",
                collation.columns().join(", ")
            )
        );
    }

    /// The overlay declares the types of the stored table.
    #[test]
    fn the_overlay_declares_the_types_of_the_columns() {
        let overlay_sql = |catalog| CatalogVTab(catalog).schema(&[]).unwrap();
        assert_eq!(
            overlay_sql(catalog::<PgEnum>()),
            "CREATE TABLE pg_enum (oid oid PRIMARY KEY, enumtypid oid NOT NULL, \
             enumsortorder float4 NOT NULL, enumlabel name NOT NULL, \
             tableoid oid HIDDEN) STRICT"
        );
        assert_eq!(
            overlay_sql(catalog::<PgInitPrivs>()),
            "CREATE TABLE pg_init_privs (objoid oid NOT NULL, classoid oid NOT NULL, \
             objsubid int4 NOT NULL, privtype \"char\" NOT NULL, initprivs text NOT NULL, \
             tableoid oid HIDDEN) STRICT"
        );
        let types: Vec<String> = overlay_columns("pg_namespace")
            .unwrap()
            .iter()
            .map(|column| column.ty_str.clone())
            .collect();
        assert_eq!(types, ["oid", "name", "oid", "text"]);
        assert!(overlay_columns("pg_type").is_some());
    }

    /// The overlay gives a `"char"` and a vector as the type stores it,
    /// and leaves a value of a type that stores text as it is.
    #[test]
    fn the_overlay_gives_the_values_that_its_types_store() {
        // pg_init_privs: objoid, classoid, objsubid, privtype, initprivs.
        let mut row = vec![
            Value::from_i64(1259),
            Value::from_i64(1259),
            Value::from_i64(0),
            Value::from_text("i"),
            Value::from_text("{postgres=r/postgres}"),
        ];
        let connection = connection();
        catalog::<PgInitPrivs>()
            .convert_row(connection.inner(), &mut row)
            .unwrap();
        assert_eq!(row[3], Value::from_i64(i64::from(b'i')));
        assert_eq!(row[4], Value::from_text("{postgres=r/postgres}"));

        // pg_index: indkey is an int2vector.
        let index = catalog::<PgIndex>();
        let indkey = index.columns().iter().position(|c| *c == "indkey").unwrap();
        let mut row = vec![Value::Null; index.column_count()];
        row[indkey] = Value::from_text("1 3");
        index.convert_row(connection.inner(), &mut row).unwrap();
        assert_eq!(row[indkey], crate::pg_type::int2vector_value(&[1, 3]));
    }

    /// The overlay gives an array of a built-in row as core stores it,
    /// with each element as the type of the elements stores it.
    #[test]
    fn the_overlay_gives_the_arrays_that_core_stores() {
        let elements = |value: &Value| match value {
            Value::Blob(blob) => turso_core::ArrayValue::decode(blob).unwrap().elements,
            other => panic!("{other:?} is not a stored array"),
        };
        let connection = connection();
        let proc = Catalog::of::<turso_pg_catalog::PgProc>();
        let column = |name| proc.columns().iter().position(|c| *c == name).unwrap();
        let mut converted = 0;
        for index in 0..proc.rows.len() {
            let mut row = Vec::new();
            proc.rows.row(index, &mut ValueRow(&mut row));
            proc.convert_row(connection.inner(), &mut row).unwrap();
            for name in [
                "proallargtypes",
                "protrftypes",
                "proargmodes",
                "proargnames",
            ] {
                let value = &row[column(name)];
                assert!(matches!(value, Value::Null | Value::Blob(_)), "{name}");
            }
            let modes = &row[column("proargmodes")];
            if *modes == Value::Null {
                continue;
            }
            converted += 1;
            if let types @ Value::Blob(_) = &row[column("proallargtypes")] {
                assert_eq!(elements(types).len(), elements(modes).len());
                assert!(elements(types).iter().all(|oid| oid.as_int().is_some()));
            }
            let mode = |byte: u8| Value::from_i64(i64::from(byte));
            assert!(elements(modes)
                .iter()
                .all(|m| [b'i', b'o', b'b', b'v', b't'].map(mode).contains(m)));
            if let names @ Value::Blob(_) = &row[column("proargnames")] {
                assert!(elements(names)
                    .iter()
                    .all(|name| matches!(name, Value::Text(_))));
            }
        }
        assert!(converted > 100, "{converted} rows have argument modes");
    }

    #[test]
    fn write_statements_insert_and_delete_a_stored_row() {
        let description = Catalog::of::<PgDescription>();
        let row = [
            Value::from_i64(16384),
            Value::from_i64(1259),
            Value::from_i64(0),
            Value::from_text("it's mine"),
        ];
        assert_eq!(
            description.insert_statements(&row).unwrap(),
            ["INSERT INTO pg_description \
              (objoid, classoid, objsubid, description) VALUES (16384, 1259, 0, 'it''s mine')"]
        );
        assert_eq!(
            description.delete_statements(&[16384, 1259, 0]).unwrap(),
            ["DELETE FROM pg_description \
              WHERE objoid = 16384 AND classoid = 1259 AND objsubid = 0"]
        );
    }

    /// The comment of `public` is a built-in row that a statement can
    /// write, so a delete and an insert with its key write its tombstone.
    #[test]
    fn a_write_with_the_key_of_a_builtin_row_writes_its_tombstone() {
        let description = Catalog::of::<PgDescription>();
        let tombstone = "INSERT INTO __turso_internal_pg_tombstones \
                         VALUES (2609, 2200, 2615, 0) ON CONFLICT DO NOTHING";
        assert_eq!(
            description.delete_statements(&[2200, 2615, 0]).unwrap(),
            [
                tombstone,
                "DELETE FROM pg_description \
                 WHERE objoid = 2200 AND classoid = 2615 AND objsubid = 0"
            ]
        );
        let row = [
            Value::from_i64(2200),
            Value::from_i64(2615),
            Value::from_i64(0),
            Value::from_text("mine"),
        ];
        assert_eq!(
            description.insert_statements(&row).unwrap(),
            [
                tombstone,
                "INSERT INTO pg_description \
                 (objoid, classoid, objsubid, description) VALUES (2200, 2615, 0, 'mine')"
            ]
        );
        // The comment of public is the only built-in comment that a
        // statement can delete.
        assert_eq!(description.deletable.len(), 1);
    }

    /// A statement writes no row of a pinned object, and no row of an
    /// object whose oid another release of PostgreSQL gives to another
    /// object. A write of one is a bug of the frontend.
    #[test]
    fn a_row_that_cannot_be_written_is_refused() {
        let description = Catalog::of::<PgDescription>();
        for (objoid, classoid, object) in [
            (11, 2615, "the schema pg_catalog, which is pinned"),
            (16, 1247, "the type bool, which is pinned"),
            (
                13293,
                2615,
                "information_schema, with the oid of one release",
            ),
            // No comment of this function is built in.
            (11000, 1255, "an oid that genbki.pl gives"),
            (-1, 2615, "no oid"),
        ] {
            let key = [objoid, classoid, 0];
            assert!(!description.is_writable(&key), "{object}");
            assert!(description.delete_statements(&key).is_err(), "{object}");
            let row = [
                Value::from_i64(objoid),
                Value::from_i64(classoid),
                Value::from_i64(0),
                Value::from_text("mine"),
            ];
            assert!(description.insert_statements(&row).is_err(), "{object}");
        }
        assert!(description.is_writable(&[2200, 2615, 0]));
        assert!(description.is_writable(&[16384, 1259, 2]));
    }

    /// A built-in object has an oid below `FirstNormalObjectId`, so a
    /// comment on an object that a user creates never has the key of a
    /// built-in comment.
    #[test]
    fn each_builtin_comment_names_a_builtin_object() {
        for row in &turso_pg_catalog::PG_DESCRIPTION {
            assert!(
                i64::from(row.objoid) < crate::classes::FIRST_NORMAL_OBJECT_ID,
                "{row:?}"
            );
        }
    }
}
