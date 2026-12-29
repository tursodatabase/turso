use crate::ast::{Expr, TableInternalId};

use crate::{schema::BTreeTable, vdbe::affinity::Affinity, LimboError, Result};

use super::{
    catalog::CatalogContext,
    collate::{column_collation, expr_collation, sort_key_collation, CollationSeq, TextCollation},
    emitter::Resolver,
    plan::TableReferences,
};

pub(crate) trait ExprProperties<
    SourceId: Copy = TableInternalId,
    SubqueryId: Copy = TableInternalId,
>
{
    fn column_affinity(&self, source: SourceId, column: usize) -> Option<Affinity>;
    fn column_collation(&self, source: SourceId, column: usize) -> Result<Option<TextCollation>>;
    /// Whether the column is never NULL in this query. An outer join can make
    /// a NOT NULL column NULL.
    fn column_is_nonnull(&self, source: SourceId, column: usize) -> bool;
    /// Whether the rowid is never NULL in this query. An outer join can make
    /// the rowid NULL.
    fn rowid_is_nonnull(&self, source: SourceId) -> bool;
    fn register_affinity(&self, register: usize) -> Option<Affinity>;
    fn register_collation(&self, register: usize) -> Option<TextCollation>;
    /// The affinity of result column `column` of a subquery.
    fn subquery_affinity(&self, query: SubqueryId, column: usize) -> Option<Affinity>;
}

#[derive(Clone, Copy)]
pub(crate) struct ExprContext<'a, 'schema> {
    tables: TableMetadata<'a>,
    resolver: &'a Resolver<'schema>,
    /// Set for an expression stored in the schema: its columns are those of
    /// this table, in place of a statement's tables.
    schema_table: Option<&'a BTreeTable>,
}

impl<'a, 'schema> ExprContext<'a, 'schema> {
    pub(crate) fn new(
        tables: Option<&'a TableReferences>,
        resolver: &'a Resolver<'schema>,
    ) -> Self {
        Self {
            tables: TableMetadata::new(tables),
            resolver,
            schema_table: None,
        }
    }

    /// The context of an expression stored in the schema, such as a generated
    /// column or an index expression of `table`, whose columns are bound to
    /// [crate::ast::TableInternalId::SELF_TABLE].
    pub(super) fn over_schema_table(
        table: &'a BTreeTable,
        resolver: &'a Resolver<'schema>,
    ) -> Self {
        Self {
            tables: TableMetadata::new(None),
            resolver,
            schema_table: Some(table),
        }
    }

    pub(crate) fn expr_collation(&self, expr: &Expr) -> Result<CollationSeq> {
        expr_collation(expr, self)
    }

    /// [Self::expr_collation] for a sort key.
    pub(super) fn sort_key_collation(&self, expr: &Expr) -> Result<CollationSeq> {
        sort_key_collation(expr, self)
    }

    /// The dialect type of the bound expression `expr`, or None without a typer.
    pub(super) fn dialect_type(&self, expr: &Expr) -> Result<Option<crate::ast::ValueType>> {
        // A schema expression reads the columns of its own table.
        if let Some(schema_table) = self.schema_table {
            return Ok(self.resolver.typing.schema_value_type(
                expr,
                self.tables.tables,
                schema_table,
            ));
        }
        self.resolver
            .typing
            .bound_value_type(expr, self.tables.tables, || self.resolver.self_table())
    }

    pub(super) fn catalog(&self) -> &'a CatalogContext<'schema> {
        &self.resolver.catalog
    }

    pub(super) fn resolver(&self) -> &'a Resolver<'schema> {
        self.resolver
    }

    /// Runs `f` on the B-tree table whose columns the references with `id` read. None when
    /// `id` names no B-tree table.
    pub(super) fn with_btree_table<T>(
        &self,
        id: TableInternalId,
        f: impl FnOnce(&BTreeTable) -> T,
    ) -> Option<T> {
        if let Some(table) = self.schema_table {
            return id.is_self_table().then(|| f(table));
        }
        if let Some((_, crate::schema::Table::BTree(table))) = self
            .tables
            .tables
            .and_then(|tables| tables.find_table_by_internal_id(id))
        {
            return Some(f(table));
        }
        if id.is_self_table() {
            return self.resolver.self_table().map(|table| f(&table));
        }
        None
    }
}

impl ExprProperties for ExprContext<'_, '_> {
    fn column_affinity(&self, source: TableInternalId, column: usize) -> Option<Affinity> {
        if source.is_self_table() {
            if let Some(affinity) = self.resolver.self_table_affinity(column) {
                return Some(affinity);
            }
        }
        self.tables.column_affinity(source, column)
    }

    fn column_collation(
        &self,
        source: TableInternalId,
        column: usize,
    ) -> Result<Option<TextCollation>> {
        if source.is_self_table() {
            let table = self.resolver.self_table().ok_or_else(|| {
                LimboError::InternalError("no table for a self-table column".into())
            })?;
            let column = table
                .columns()
                .get(column)
                .ok_or_else(|| LimboError::UndefinedColumn("column not found".to_string()))?;
            return Ok(column_collation(column));
        }
        // A column that a register holds has the collation of the register.
        // SQLite reads an upsert's `excluded.x` from a register with no
        // collation (resolve.c lookupName, EXCLUDED_TABLE_NUMBER).
        let column_expr = Expr::Column {
            database: None,
            table: source,
            column,
            is_rowid_alias: false,
        };
        if let Some(register) = self.resolver.resolve_cached_expr_reg(&column_expr) {
            if let Some(register_column) = self.resolver.register_columns.get(&register) {
                return Ok(register_column.collation);
            }
        }
        self.tables.column_collation(source, column)
    }

    fn column_is_nonnull(&self, source: TableInternalId, column: usize) -> bool {
        self.tables.column_is_nonnull(source, column)
    }

    fn rowid_is_nonnull(&self, source: TableInternalId) -> bool {
        self.tables.rowid_is_nonnull(source)
    }

    fn register_affinity(&self, register: usize) -> Option<Affinity> {
        self.resolver
            .register_columns
            .get(&register)
            .map(|column| column.affinity)
    }

    fn register_collation(&self, register: usize) -> Option<TextCollation> {
        self.resolver
            .register_columns
            .get(&register)
            .and_then(|column| column.collation)
    }

    fn subquery_affinity(&self, query: TableInternalId, column: usize) -> Option<Affinity> {
        self.resolver
            .subqueries
            .row_value(query)?
            .get(column)
            .copied()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct TableMetadata<'a> {
    tables: Option<&'a TableReferences>,
}

impl<'a> TableMetadata<'a> {
    pub(crate) fn new(tables: Option<&'a TableReferences>) -> Self {
        Self { tables }
    }
}

impl ExprProperties for TableMetadata<'_> {
    fn column_affinity(&self, source: TableInternalId, column: usize) -> Option<Affinity> {
        let (_, table) = self.tables?.find_table_by_internal_id(source)?;
        table.get_column_at(column).map(|column| column.affinity())
    }

    fn column_collation(
        &self,
        source: TableInternalId,
        column: usize,
    ) -> Result<Option<TextCollation>> {
        if source.is_self_table() {
            return Err(LimboError::InternalError(
                "no table for a self-table column".into(),
            ));
        }
        if self
            .tables
            .is_some_and(|tables| tables.provided_by_index_method(source, column))
        {
            return Ok(None);
        }
        let (_, table) = self
            .tables
            .and_then(|tables| tables.find_table_by_internal_id(source))
            .ok_or_else(|| LimboError::UndefinedTable("table not found".to_string()))?;
        let column = table
            .get_column_at(column)
            .ok_or_else(|| LimboError::UndefinedColumn("column not found".to_string()))?;
        Ok(column_collation(column))
    }

    fn column_is_nonnull(&self, source: TableInternalId, column: usize) -> bool {
        // A null-extended row has a NULL rowid and NULL in every column.
        if !self.rowid_is_nonnull(source) {
            return false;
        }
        let (_, table) = self
            .tables
            .and_then(|tables| tables.find_table_by_internal_id(source))
            .expect("table not found");
        let column = &table.columns()[column];
        // Only INTEGER PRIMARY KEY (rowid alias) is implicitly NOT NULL.
        // Other PRIMARY KEY types (e.g., TEXT PRIMARY KEY) can contain NULL.
        column.is_rowid_alias() || column.notnull()
    }

    fn rowid_is_nonnull(&self, source: TableInternalId) -> bool {
        // SQLite marks columns from the nullable side of an outer join as
        // nullable, even when the table schema says NOT NULL. A correlated
        // outer reference carries the nullability from its own scope.
        !self
            .tables
            .is_some_and(|tables| tables.outer_join_may_null_extend(source))
    }

    fn register_affinity(&self, _register: usize) -> Option<Affinity> {
        None
    }

    fn register_collation(&self, _register: usize) -> Option<TextCollation> {
        None
    }

    fn subquery_affinity(&self, query: TableInternalId, _column: usize) -> Option<Affinity> {
        self.tables?.scalar_subquery_affinity(query)
    }
}
