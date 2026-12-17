//! The catalog rows that the typer reads.
//!
//! [PgCatalog] has the built-in rows of the PostgreSQL 18 catalogs
//! ([crate::typing::Builtins]) and, over them, the rows of the objects
//! that statements created: the schemas, the functions and the types of
//! users. A statement cannot create an operator, a cast or an operator
//! class, so every other search gives the built-in rows.

use std::borrow::Cow;
use std::sync::Arc;

use crate::typing::{Builtins, Catalog, Oid, ProcRow, TypeRow};
use turso_core::schema::RelationKind;
use turso_pg_catalog::PG_PUBLIC_NAMESPACE;
use turso_pg_parser::translator::FunctionVolatility;

use crate::classes::ClassCatalog;
use crate::function_catalog::FunctionCatalog;
use crate::namespace::acl::{role_has_privilege_in, NamespaceAcls, UsageCheck};
use crate::namespace::{namespace_of_oid, namespace_oid};
use crate::roles::RoleCatalog;
use crate::sql_functions::SqlFunction;
use crate::user_types::TypeCatalog;

/// pg_language row `sql`.
pub(crate) const SQL_LANGUAGE_OID: Oid = 14;

/// The catalog rows of one schema version of a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct PgCatalog {
    /// The schemas that the database stores, with their oids. None for the
    /// catalog of no database, which has the built-in schemas.
    namespaces: Option<Arc<[(Oid, String)]>>,
    /// The functions of users.
    functions: Arc<FunctionCatalog>,
    /// The types of users.
    types: Arc<TypeCatalog>,
    /// The relations, for the lookups of the ports ([crate::catalog_session]).
    classes: Arc<ClassCatalog>,
    /// The roles, for the lookups of the ports and the checks of USAGE.
    roles: Arc<RoleCatalog>,
    /// The privileges on the schemas, for the checks of USAGE. None for the
    /// catalog of no database, which has no roles.
    namespace_acls: Option<Arc<NamespaceAcls>>,
}

impl PgCatalog {
    /// The catalog of the schemas `namespaces`, the functions `functions`,
    /// the types `types`, the relations `classes`, the roles `roles` and the
    /// privileges on the schemas `namespace_acls` that a database stores.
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

    /// Whether the lookups of `usage` may use the schema `namespace`
    /// (`object_aclcheck` with ACL_USAGE).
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

    /// The types of users.
    pub(crate) fn user_types(&self) -> &TypeCatalog {
        &self.types
    }

    pub(crate) fn classes(&self) -> &ClassCatalog {
        &self.classes
    }

    pub(crate) fn roles(&self) -> &RoleCatalog {
        &self.roles
    }

    /// The function of a user with the pg_proc oid `oid`.
    pub(crate) fn sql_function(&self, oid: Oid) -> Option<&Arc<SqlFunction>> {
        self.functions.by_oid(oid)
    }
}

/// The oid of the pg_namespace row of `namespace`.
pub(crate) fn pg_namespace_oid(namespace: turso_core::NamespaceId) -> Oid {
    Oid::try_from(namespace_oid(namespace)).expect("the oid of a schema is an oid")
}

/// The pg_proc row of the function `function` of a user.
fn user_proc_row(function: &SqlFunction) -> ProcRow {
    let definition = &function.definition;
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
        // FIXME(pg-sql-functions): a function of a user has no OUT
        // parameters and no names of its arguments in pg_proc yet.
        proargmodes: None,
        proargnames: None,
        proargdefaults: None,
    }
}

#[turso_macros::delegate(to = Builtins)]
impl Catalog for PgCatalog {
    fn namespace_by_name(&self, name: &str) -> Option<Oid> {
        let Some(namespaces) = &self.namespaces else {
            return Builtins.namespace_by_name(name);
        };
        if let Some((oid, _)) = namespaces.iter().find(|(_, stored)| stored == name) {
            return Some(*oid);
        }
        // `public` is a built-in row that DROP SCHEMA can remove. The
        // database stores it while it exists.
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
            Some(stored) => Some(stored.type_row()),
            None => Builtins.type_by_oid(oid),
        }
    }

    fn type_by_name(&self, name: &str, namespace: Oid) -> Option<Oid> {
        match self.types.by_name(namespace, name) {
            Some(stored) => Some(stored.oid),
            None => Builtins.type_by_name(name, namespace),
        }
    }

    fn relation_lacks_row_type(&self, name: &str, namespace: Oid) -> bool {
        // PostgreSQL 18 gives a row type to each relation but an index and a
        // sequence.
        self.classes
            .get_by_relname(namespace_of_oid(namespace), name)
            .is_some_and(|class| {
                !matches!(class.relkind, RelationKind::Index | RelationKind::Sequence)
            })
    }

    fn proc_by_oid(&self, oid: Oid) -> Option<ProcRow> {
        match self.functions.by_oid(oid) {
            Some(function) => Some(user_proc_row(function)),
            None => Builtins.proc_by_oid(oid),
        }
    }

    fn procs_by_name(&self, name: &str) -> Vec<ProcRow> {
        let mut rows = Builtins.procs_by_name(name);
        rows.extend(
            self.functions
                .iter()
                .filter(|function| function.name == name)
                .map(|function| user_proc_row(function)),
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
