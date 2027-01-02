//! The catalog rows that the typer reads: the built-in PostgreSQL 18 rows, plus the
//! schemas, functions and types that users created. Users cannot create operators,
//! casts or opclasses, so those are always built-in.

use std::borrow::Cow;
use std::sync::Arc;

use crate::typing::{Builtins, Catalog, Oid, ProcRow, TypeRow};
use turso_pg_catalog::PG_PUBLIC_NAMESPACE;
use turso_pg_parser::translator::FunctionVolatility;

use crate::classes::ClassCatalog;
use crate::function_catalog::{Function, FunctionCatalog};
use crate::namespace::acl::{role_has_privilege_in, NamespaceAcls, UsageCheck};
use crate::namespace::{namespace_of_oid, namespace_oid};
use crate::roles::RoleCatalog;
use crate::sql_functions::SqlFunction;
use crate::user_types::TypeCatalog;

pub(crate) const SQL_LANGUAGE_OID: Oid = 14;

/// The oid of the language `plpgsql` in `pg_language`. initdb gives the language its oid, so
/// the oid differs between installations of PostgreSQL. tursopg has the oid of its catalog
/// snapshot.
pub(crate) fn plpgsql_language_oid() -> Oid {
    turso_pg_catalog::PG_LANGUAGE
        .iter()
        .find(|language| language.lanname == "plpgsql")
        .expect("the catalog snapshot has the language plpgsql")
        .oid
}

/// The catalog rows of one schema version.
#[derive(Debug, Clone, Default)]
pub(crate) struct PgCatalog {
    /// None when there is no database. Then only the built-in schemas exist.
    namespaces: Option<Arc<[(Oid, String)]>>,
    functions: Arc<FunctionCatalog>,
    types: Arc<TypeCatalog>,
    classes: Arc<ClassCatalog>,
    roles: Arc<RoleCatalog>,
    /// Schema privileges, for USAGE checks. None when there is no database.
    namespace_acls: Option<Arc<NamespaceAcls>>,
}

impl PgCatalog {
    pub(crate) fn new(
        namespaces: Arc<[(Oid, String)]>,
        functions: Arc<FunctionCatalog>,
        types: Arc<TypeCatalog>,
        classes: Arc<ClassCatalog>,
        roles: Arc<RoleCatalog>,
        namespace_acls: Arc<NamespaceAcls>,
    ) -> Self {
        Self {
            namespaces: Some(namespaces),
            functions,
            types,
            classes,
            roles,
            namespace_acls: Some(namespace_acls),
        }
    }

    /// Whether `usage` has USAGE on `namespace`.
    pub(crate) fn has_namespace_usage(&self, usage: &UsageCheck, namespace: Oid) -> bool {
        let Some(role) = usage.role() else {
            return true;
        };
        role_has_privilege_in(
            &self.roles,
            self.namespace_acls.as_deref(),
            namespace_of_oid(namespace),
            role,
            turso_core::ast::Privilege::Usage,
        )
    }

    pub(crate) fn user_types(&self) -> &TypeCatalog {
        &self.types
    }

    pub(crate) fn classes(&self) -> &ClassCatalog {
        &self.classes
    }

    pub(crate) fn roles(&self) -> &RoleCatalog {
        &self.roles
    }

    pub(crate) fn sql_function(&self, oid: Oid) -> Option<&Arc<SqlFunction>> {
        self.functions.by_oid(oid)?.as_sql()
    }

    pub(crate) fn function(&self, oid: Oid) -> Option<&Function> {
        self.functions.by_oid(oid)
    }
}

pub(crate) fn pg_namespace_oid(namespace: turso_core::NamespaceId) -> Oid {
    Oid::try_from(namespace_oid(namespace)).expect("the oid of a schema is an oid")
}

/// The `pg_proc` row of `function`, in the form that the typer reads.
fn function_proc_row(function: &Function) -> ProcRow {
    match function {
        Function::Sql(function) => user_proc_row(function),
        Function::Native(function) => function.row.clone(),
    }
}

/// The `pg_proc` row of a function that CREATE FUNCTION made, in the form that the
/// typer reads. `pg_proc` shows the same values.
pub(crate) fn user_proc_row(function: &SqlFunction) -> ProcRow {
    let definition = &function.definition;
    let parameter_names = &definition.parameter_names;
    // PostgreSQL stores no names when no parameter has one, and an empty name for a
    // parameter without one when another parameter has a name.
    let proargnames = parameter_names.iter().any(Option::is_some).then(|| {
        parameter_names
            .iter()
            .map(|name| Cow::Owned(name.clone().unwrap_or_default()))
            .collect()
    });
    ProcRow {
        oid: Oid::try_from(function.oid).expect("the oid of a function is an oid"),
        proname: Cow::Owned(function.name.clone()),
        pronamespace: pg_namespace_oid(function.namespace),
        provariadic: 0,
        prokind: 'f',
        proleakproof: definition.hints.leakproof,
        proisstrict: definition.hints.strict,
        proretset: false,
        provolatile: match definition.volatility {
            FunctionVolatility::Immutable => 'i',
            FunctionVolatility::Stable => 's',
            FunctionVolatility::Volatile => 'v',
        },
        pronargdefaults: 0,
        prorettype: definition.return_type,
        proargtypes: Cow::Owned(definition.argument_types.clone()),
        proallargtypes: None,
        // FIXME(pg-sql-functions): user functions have no OUT parameters yet.
        proargmodes: None,
        proargnames,
        proargdefaults: None,
    }
}

#[turso_macros::delegate(to = Builtins)]
impl Catalog for PgCatalog {
    fn reltype_of_stored_table(&self, table: &turso_core::ast::StoredTable) -> Option<Oid> {
        // The catalogs of the frontend are those of the main database.
        if table.database != turso_core::MAIN_DB_ID {
            return None;
        }
        let namespace = turso_core::NamespaceId::new(table.namespace);
        let class = self.classes.get_by_name(namespace, &table.name)?;
        let relation = Oid::try_from(class.oid).expect("the oid of a relation is an oid");
        Some(self.types.row_type_of(relation)?.oid)
    }

    fn relation_is_composite_type(&self, relid: Oid) -> bool {
        self.types.is_composite_relation(relid)
    }

    fn namespace_by_name(&self, name: &str) -> Option<Oid> {
        let Some(namespaces) = &self.namespaces else {
            return Builtins.namespace_by_name(name);
        };
        if let Some((oid, _)) = namespaces.iter().find(|(_, stored)| stored == name) {
            return Some(*oid);
        }
        // DROP SCHEMA can remove the built-in `public`. The database stores it while it exists.
        Builtins
            .namespace_by_name(name)
            .filter(|oid| *oid != PG_PUBLIC_NAMESPACE)
    }

    fn namespace_name(&self, oid: Oid) -> Option<Cow<'static, str>> {
        let Some(namespaces) = &self.namespaces else {
            return Builtins.namespace_name(oid);
        };
        if let Some((_, name)) = namespaces.iter().find(|(stored, _)| *stored == oid) {
            return Some(Cow::Owned(name.clone()));
        }
        if oid == PG_PUBLIC_NAMESPACE {
            return None;
        }
        Builtins.namespace_name(oid)
    }

    fn type_by_oid(&self, oid: Oid) -> Option<TypeRow> {
        match self.types.by_oid(oid) {
            Some(stored) => Some(crate::typing::type_row(stored)),
            None => Builtins.type_by_oid(oid),
        }
    }

    fn type_by_name(&self, name: &str, namespace: Oid) -> Option<Oid> {
        match self.types.by_name(namespace, name) {
            Some(stored) => Some(stored.oid),
            None => Builtins.type_by_name(name, namespace),
        }
    }

    fn proc_by_oid(&self, oid: Oid) -> Option<ProcRow> {
        match self.functions.by_oid(oid) {
            Some(function) => Some(function_proc_row(function)),
            None => Builtins.proc_by_oid(oid),
        }
    }

    fn procs_by_name(&self, name: &str) -> Vec<ProcRow> {
        let mut rows = Builtins.procs_by_name(name);
        rows.extend(
            self.functions
                .iter()
                .filter(|function| function.name() == name)
                .map(function_proc_row),
        );
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_catalog_of_no_database_has_the_built_in_schemas() {
        let catalog = PgCatalog::default();
        assert_eq!(catalog.namespace_by_name("public"), Some(2200));
        assert_eq!(catalog.namespace_by_name("pg_catalog"), Some(11));
        assert_eq!(catalog.namespace_name(11).as_deref(), Some("pg_catalog"));
        assert_eq!(catalog.namespace_by_name("no_such_schema"), None);
    }

    #[test]
    fn the_other_searches_give_the_built_in_rows() {
        let catalog = PgCatalog::default();
        let int4 = catalog.type_by_oid(23).expect("int4 is a built-in type");
        assert_eq!(int4.typname, "int4");
        assert_eq!(
            catalog.operators_by_name("+").len(),
            Builtins.operators_by_name("+").len()
        );
        assert!(catalog.cast(23, 20).is_some());
        assert_eq!(catalog.proc_by_oid(1242).expect("boolin").proname, "boolin");
    }
}
