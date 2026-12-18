//! The catalog lookups that the ports of regclass, regtype, regproc and their
//! relatives ask of their [Session].
//!
//! [CatalogSession] answers them from one schema version ([PgCatalog]) and one
//! search_path: the session's, or the statement's for a constant like `'t'::regclass`.

use std::sync::Arc;

use crate::functions::error::{
    ereport, SoftResult, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_SCHEMA_NAME, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_TABLE,
};
use crate::functions::session::{FuncCandidate, RangeVar, Session};
use crate::functions::FixedSession;
use crate::typing::{Catalog, Oid, SearchPath, TypeRow, Typer};
use turso_core::{ast, Result};
use turso_pg_catalog::PG_CATALOG_NAMESPACE;
use turso_pg_parser::{parse_type_name, TypeNameError};

use crate::catalog::{
    catalog_name_by_oid, catalog_oid_by_name, role_name_by_oid, role_oid_by_name,
};
use crate::environment::{engine_error, PgEnvironment};
use crate::error::sql_parse_error;
use crate::namespace::acl::UsageCheck;
use crate::namespace::namespace_of_oid;
use crate::type_catalog::{pg_namespace_oid, PgCatalog};

const INVALID_OID: Oid = 0;

/// [Session] catalog lookups over a [PgCatalog] and a search_path. Settings and
/// clock are those of a new session ([FixedSession]).
pub(crate) struct CatalogSession {
    settings: FixedSession,
    catalog: PgCatalog,
    /// Typer with the lookups' search_path. Used only for type modifiers.
    typer: Typer,
    /// None when the caller does not know the current database.
    database: Option<String>,
    /// Whose USAGE a qualified name needs.
    usage: UsageCheck,
}

impl CatalogSession {
    pub(crate) fn new(
        catalog: PgCatalog,
        path: SearchPath,
        database: Option<String>,
        usage: UsageCheck,
    ) -> Self {
        let environment = PgEnvironment::of_new_session_checking(catalog.clone(), usage.clone());
        Self {
            settings: FixedSession::default(),
            typer: Typer::new(Arc::new(catalog.clone()), Arc::new(environment), path),
            catalog,
            database,
            usage,
        }
    }

    /// A statement's typer. It reads constants such as `'t'::regclass` with a
    /// [CatalogSession] on the same search_path.
    // FIXME(pg-typer-contract): the statement does not know its database, so a
    // constant that names one (`'db.s.t'::regclass`) is refused.
    pub(crate) fn statement_typer(
        catalog: &PgCatalog,
        path: SearchPath,
        usage_role: &turso_core::UsageRole,
    ) -> Typer {
        let usage = UsageCheck::Statement(usage_role.clone());
        let session = CatalogSession::new(catalog.clone(), path.clone(), None, usage.clone());
        let environment = PgEnvironment::new(catalog.clone(), Arc::new(session), usage);
        Typer::new(Arc::new(catalog.clone()), Arc::new(environment), path)
    }

    fn path(&self) -> &SearchPath {
        self.typer.search_path()
    }

    /// Fails unless `catalog` is the current database. `names` is for the message.
    fn check_database(&self, catalog: &str, names: &str) -> Result<()> {
        match &self.database {
            Some(database) if database == catalog => Ok(()),
            Some(_) => Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("cross-database references are not implemented: {names}"),
            )),
            None => Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("a name with a database is not supported in a constant: {names}"),
            )),
        }
    }

    /// Port of `LookupExplicitNamespace`. Checks USAGE. With `missing_ok`, None
    /// when no schema has the name.
    fn explicit_namespace(&self, nspname: &str, missing_ok: bool) -> Result<Option<Oid>> {
        let oid = match self.catalog.namespace_by_name(nspname) {
            Some(oid) => oid,
            None if missing_ok => return Ok(None),
            None => {
                return Err(ereport(
                    ERRCODE_INVALID_SCHEMA_NAME,
                    format!("schema \"{nspname}\" does not exist"),
                ))
            }
        };
        if !self.catalog.has_namespace_usage(&self.usage, oid) {
            return Err(ereport(
                ERRCODE_INSUFFICIENT_PRIVILEGE,
                format!("permission denied for schema {nspname}"),
            ));
        }
        Ok(Some(oid))
    }

    fn get_relname_relid(&self, relname: &str, namespace: Oid) -> Option<Oid> {
        let class = self
            .catalog
            .classes()
            .get_by_relname(namespace_of_oid(namespace), relname);
        let oid = match class {
            Some(class) => class.oid,
            // A catalog that pg_class does not list keeps its PostgreSQL oid.
            None if namespace == PG_CATALOG_NAMESPACE => catalog_oid_by_name(relname)?,
            None => return None,
        };
        Some(Oid::try_from(oid).expect("the oid of a relation is an oid"))
    }

    fn relname_get_relid(&self, relname: &str) -> Oid {
        self.path()
            .schemas()
            .iter()
            .find_map(|namespace| self.get_relname_relid(relname, *namespace))
            .unwrap_or(INVALID_OID)
    }

    fn relation(&self, relid: Oid) -> Option<(String, Oid)> {
        match self.catalog.classes().get_by_oid(i64::from(relid)) {
            Some(class) => Some((class.relname.clone(), pg_namespace_oid(class.relnamespace))),
            None => catalog_name_by_oid(i64::from(relid))
                .map(|name| (name.to_string(), PG_CATALOG_NAMESPACE)),
        }
    }

    fn deconstruct_qualified_name<'a>(
        &self,
        names: &'a [String],
    ) -> Result<(Option<&'a str>, &'a str)> {
        match names {
            [name] => Ok((None, name)),
            [schema, name] => Ok((Some(schema), name)),
            [catalog, schema, name] => {
                self.check_database(catalog, &names.join("."))?;
                Ok((Some(schema), name))
            }
            _ => Err(ereport(
                ERRCODE_SYNTAX_ERROR,
                format!(
                    "improper qualified name (too many dotted names): {}",
                    names.join(".")
                ),
            )),
        }
    }
}

#[turso_macros::delegate(to = self.settings)]
impl Session for CatalogSession {
    fn enum_type(&self, type_oid: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type(&self.typer, self.catalog.user_types(), type_oid)
    }

    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type_of_label(&self.typer, self.catalog.user_types(), label)
    }

    fn parse_type_string(&self, str: &str, soft: bool) -> Result<SoftResult<(Oid, i32)>> {
        let written = match parse_type_name(str) {
            Ok(written) => written,
            Err(TypeNameError::Invalid(error)) if soft => return Ok(Err(sql_parse_error(error))),
            Err(TypeNameError::Invalid(error) | TypeNameError::Hard(error)) => {
                return Err(sql_parse_error(error))
            }
        };
        if let Some(catalog) = &written.catalog {
            let schema = written
                .schema
                .as_deref()
                .expect("a database comes with a schema");
            self.check_database(catalog, &format!("{catalog}.{schema}.{}", written.name))?;
        }
        let modifier = |modifier: &i64| {
            Box::new(ast::Expr::Literal(ast::Literal::Numeric(
                modifier.to_string(),
            )))
        };
        let size = match written.modifiers.as_slice() {
            [] => None,
            [first] => Some(ast::TypeSize::MaxSize(modifier(first))),
            [first, second] => Some(ast::TypeSize::TypeSize(modifier(first), modifier(second))),
            // FIXME(pg-type-name): typenameTypeMod passes any number of modifiers.
            // `ast::Type` holds two.
            _ => {
                return Err(ereport(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("a type name with more than two modifiers is not supported: \"{str}\""),
                ))
            }
        };
        let type_name = ast::Type {
            name: written.name.clone(),
            size,
            array_dimensions: written.array_dimensions,
            namespace: written.schema,
        };
        let found = self
            .typer
            .parse_type_string_lookup(&type_name, soft)
            .map_err(engine_error)?;
        Ok(found.map_err(engine_error))
    }

    fn range_var_get_relid(&self, relation: &RangeVar, missing_ok: bool) -> Result<Oid> {
        if let Some(catalog) = &relation.catalogname {
            let schema = relation
                .schemaname
                .as_deref()
                .expect("a database comes with a schema");
            // RangeVarGetRelidExtended quotes the name in its message.
            self.check_database(
                catalog,
                &format!("\"{catalog}.{schema}.{}\"", relation.relname),
            )?;
        }
        let relid = match &relation.schemaname {
            Some(schema) => match self.explicit_namespace(schema, missing_ok)? {
                Some(namespace) => self
                    .get_relname_relid(&relation.relname, namespace)
                    .unwrap_or(INVALID_OID),
                None => INVALID_OID,
            },
            None => self.relname_get_relid(&relation.relname),
        };
        if relid == INVALID_OID && !missing_ok {
            let written = match &relation.schemaname {
                Some(schema) => format!("{schema}.{}", relation.relname),
                None => relation.relname.clone(),
            };
            return Err(ereport(
                ERRCODE_UNDEFINED_TABLE,
                format!("relation \"{written}\" does not exist"),
            ));
        }
        Ok(relid)
    }

    fn get_rel_name(&self, relid: Oid) -> Result<Option<String>> {
        Ok(self.relation(relid).map(|(name, _)| name))
    }

    fn get_rel_namespace(&self, relid: Oid) -> Result<Oid> {
        Ok(self
            .relation(relid)
            .map_or(INVALID_OID, |(_, namespace)| namespace))
    }

    fn get_rel_relkind(&self, relid: Oid) -> Result<Option<char>> {
        let kind = match self.catalog.classes().get_by_oid(i64::from(relid)) {
            Some(class) => Some(class.relkind),
            None => crate::catalog::BUILTIN_CATALOGS
                .iter()
                .find(|&&(oid, _, _, _)| oid == i64::from(relid))
                .map(|&(_, _, kind, _)| kind),
        };
        Ok(kind.map(|kind| {
            let letter = crate::classes::relkind_letter(kind);
            letter.chars().next().expect("a relkind is one letter")
        }))
    }

    /// Always false: partitions are refused.
    fn get_rel_relispartition(&self, relid: Oid) -> Result<bool> {
        self.get_rel_relkind(relid)?
            .ok_or_else(|| cache_lookup_failed("relation", relid))?;
        Ok(false)
    }

    /// Always `p`: temporary and unlogged relations are refused.
    fn get_rel_persistence(&self, relid: Oid) -> Result<char> {
        self.get_rel_relkind(relid)?
            .ok_or_else(|| cache_lookup_failed("relation", relid))?;
        Ok('p')
    }

    /// Always false: CREATE STATISTICS is refused.
    fn statistics_object_exists(&self, _statextid: Oid) -> Result<bool> {
        Ok(false)
    }

    /// Always false: CREATE TRIGGER is refused, and foreign keys use no triggers.
    fn trigger_exists(&self, _trigid: Oid) -> Result<bool> {
        Ok(false)
    }

    fn relation_is_visible(&self, relid: Oid) -> Result<bool> {
        let (relname, namespace) = self
            .relation(relid)
            .ok_or_else(|| cache_lookup_failed("relation", relid))?;
        if !self.path().schemas().contains(&namespace) {
            return Ok(false);
        }
        Ok(self.relname_get_relid(&relname) == relid)
    }

    fn get_namespace_name(&self, nspid: Oid) -> Result<Option<String>> {
        Ok(self
            .catalog
            .namespace_name(nspid)
            .map(|name| name.into_owned()))
    }

    fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>> {
        Ok(self.catalog.type_by_oid(typid))
    }

    fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        self.typer.type_is_visible(typid).map_err(engine_error)
    }

    fn domain_check_constraints(&self, domain: Oid) -> Result<Vec<String>> {
        Ok(crate::user_types::domain_check_constraints(
            self.catalog.user_types(),
            domain,
        ))
    }

    fn funcname_get_candidates(
        &self,
        names: &[String],
        nargs: i32,
        missing_ok: bool,
    ) -> Result<Vec<FuncCandidate>> {
        let (schema, name) = self.deconstruct_qualified_name(names)?;
        let nargs = match nargs {
            -1 => None,
            nargs => Some(usize::try_from(nargs).expect("a number of arguments is -1 or more")),
        };
        let candidates = self
            .typer
            .funcname_get_candidates(schema, name, nargs, missing_ok)
            .map_err(engine_error)?;
        Ok(candidates
            .into_iter()
            .map(|(oid, args)| FuncCandidate { oid, args })
            .collect())
    }

    fn function_is_visible(&self, funcid: Oid) -> Result<bool> {
        let procform = self
            .catalog
            .proc_by_oid(funcid)
            .ok_or_else(|| cache_lookup_failed("function", funcid))?;
        if !self.path().schemas().contains(&procform.pronamespace) {
            return Ok(false);
        }
        let candidates = self
            .typer
            .funcname_get_candidates(
                None,
                &procform.proname,
                Some(procform.proargtypes.len()),
                false,
            )
            .map_err(engine_error)?;
        Ok(candidates
            .iter()
            .find(|(_, args)| args[..] == procform.proargtypes[..])
            .is_some_and(|(oid, _)| *oid == funcid))
    }

    fn get_func_name(&self, funcid: Oid) -> Result<Option<String>> {
        Ok(self
            .catalog
            .proc_by_oid(funcid)
            .map(|procform| procform.proname.into_owned()))
    }

    fn get_func_namespace(&self, funcid: Oid) -> Result<Oid> {
        Ok(self
            .catalog
            .proc_by_oid(funcid)
            .map_or(INVALID_OID, |procform| procform.pronamespace))
    }

    fn get_func_signature(&self, funcid: Oid) -> Result<(Oid, Vec<Oid>)> {
        let procform = self
            .catalog
            .proc_by_oid(funcid)
            .ok_or_else(|| cache_lookup_failed("function", funcid))?;
        Ok((procform.prorettype, procform.proargtypes.into_owned()))
    }

    fn proc_description(&self, funcid: Oid) -> Result<Option<crate::functions::ProcDescription>> {
        let Some(row) = self.catalog.proc_by_oid(funcid) else {
            return Ok(None);
        };
        let mut description =
            crate::functions::ProcDescription::of_row(&row, self.catalog.aggregate(funcid));
        // FIXME(pg-sql-functions): a user function's pg_proc row has no argument
        // names, so they come from the definition.
        if let Some(function) = self.catalog.sql_function(funcid) {
            let parameters = &function.definition.parameters;
            if parameters.iter().any(|parameter| parameter.name.is_some()) {
                description.argnames = Some(
                    parameters
                        .iter()
                        .map(|parameter| parameter.name.clone().unwrap_or_default())
                        .collect(),
                );
            }
        }
        Ok(Some(description))
    }

    fn get_namespace_oid(&self, nspname: &str, missing_ok: bool) -> Result<Oid> {
        Ok(self
            .explicit_namespace(nspname, missing_ok)?
            .unwrap_or(INVALID_OID))
    }

    fn get_role_oid(&self, rolname: &str, missing_ok: bool) -> Result<Oid> {
        // FIXME(pg-predefined-roles): only pg_database_owner of PostgreSQL's predefined
        // roles exists. An ACL that names another one fails with 42704. Adding the rows
        // also needs privilege checks that know these roles.
        match role_oid_by_name(self.catalog.roles(), rolname) {
            Some(oid) => Ok(Oid::try_from(oid).expect("the oid of a role is an oid")),
            None if missing_ok => Ok(INVALID_OID),
            None => Err(ereport(
                ERRCODE_UNDEFINED_OBJECT,
                format!("role \"{rolname}\" does not exist"),
            )),
        }
    }

    fn get_user_name_from_id(&self, roleid: Oid) -> Result<Option<String>> {
        Ok(role_name_by_oid(self.catalog.roles(), i64::from(roleid)))
    }
}

/// PostgreSQL's "cache lookup failed" error, for an oid that a user passed or
/// that another transaction dropped.
fn cache_lookup_failed(what: &str, oid: Oid) -> turso_core::LimboError {
    ereport(
        ERRCODE_INTERNAL_ERROR,
        format!("cache lookup failed for {what} {oid}"),
    )
}
