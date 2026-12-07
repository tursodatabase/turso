use turso_ast as ast;

use crate::catalog::Catalog;

/// Names the `pg_type` row of a type that a statement writes.
pub trait TypeNames {
    fn type_oid(&self, type_name: &ast::Type) -> Option<i64>;
}

/// Reads the type names that the PostgreSQL translator writes into the Turso AST.
pub struct TranslatedTypeNames<'a> {
    catalog: &'a dyn Catalog,
}

impl<'a> TranslatedTypeNames<'a> {
    pub fn new(catalog: &'a dyn Catalog) -> Self {
        TranslatedTypeNames { catalog }
    }
}

impl TypeNames for TranslatedTypeNames<'_> {
    fn type_oid(&self, type_name: &ast::Type) -> Option<i64> {
        // FIXME(pg-catalog): undoes `map_pg_type` of the translator, which renames int2, int8
        // and bool to the names of the engine types. A translator that keeps the written name
        // would replace this.
        let name = match type_name.name.as_str() {
            "smallint" => "int2",
            "bigint" => "int8",
            "boolean" => "bool",
            other => other,
        };
        self.catalog.pg_type_oid(name)
    }
}
