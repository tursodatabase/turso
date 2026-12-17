//! The lookups in the catalog that a port asks of its session
//! ([Session::parse_type_string], [Session::range_var_get_relid] and the
//! others): the functions of `namespace.c`, `lsyscache.c` and
//! `parse_type.c` that regclass, regtype, regproc and their relatives call.
//!
//! [CatalogSession] answers them from the catalog rows of one schema
//! version ([PgCatalog]) and one search path. The session of a connection
//! ([crate::runtime::ConnectionSession]) gives it the search path of the
//! session ([crate::typer::session_search_path]). The typer of a statement
//! gives it the search path of the statement, for a constant such as
//! `'t'::regclass`, which PostgreSQL reads while it types the statement.
//! A name is found by the searches of the typer (types and functions) and
//! by [CatalogSession::relname_get_relid] (relations).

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

/// `InvalidOid`.
const INVALID_OID: Oid = 0;

/// The catalog lookups of [Session] over the rows of a [PgCatalog] and a
/// search path. Its settings and its clock are those of a new session
/// ([FixedSession]): the session of a connection writes its own.
pub(crate) struct CatalogSession {
    settings: FixedSession,
    catalog: PgCatalog,
    /// The typer of `catalog` with the search path of the lookups. Its
    /// environment reads type modifiers only, which read no catalog.
    typer: Typer,
    /// The name of the current database, None when the caller does not
    /// know it.
    database: Option<String>,
    /// Whose USAGE a name with a schema needs.
    usage: UsageCheck,
}

impl CatalogSession {
    /// The lookups of the rows of `catalog` through the search path
    /// `path`, in the database `database`. A name with a schema needs the
    /// USAGE of `usage`.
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

    /// The typer of a statement: a typer of the rows of `catalog` with the
    /// search path `path`, whose environment reads a constant with the
    /// lookups of a [CatalogSession] through the same path. A name with a
    /// schema needs the USAGE of the role that the engine gives the
    /// statement in `usage_role`.
    // FIXME(pg-typer-contract): a statement does not know the name of its
    // database, so a constant that names a database (`'db.s.t'::regclass`)
    // is refused. A typer that gets the database of the statement replaces
    // the None here.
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

    /// The check of `DeconstructQualifiedName` for a name with the database
    /// `catalog`: it must be the current database. `names` is the whole
    /// name, for the message.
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

    /// The schema `nspname`: `LookupExplicitNamespace` (and
    /// `get_namespace_oid`), which the role of the lookups must have USAGE
    /// on. With `missing_ok`, None when no schema has the name.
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

    /// The relation `relname` of the schema `namespace`
    /// (`get_relname_relid`), or None.
    fn get_relname_relid(&self, relname: &str, namespace: Oid) -> Option<Oid> {
        let class = self
            .catalog
            .classes()
            .get_by_relname(namespace_of_oid(namespace), relname);
        let oid = match class {
            Some(class) => class.oid,
            // A catalog that pg_class does not list has its oid of
            // PostgreSQL.
            None if namespace == PG_CATALOG_NAMESPACE => catalog_oid_by_name(relname)?,
            None => return None,
        };
        Some(Oid::try_from(oid).expect("the oid of a relation is an oid"))
    }

    /// `RelnameGetRelid`: the first relation `relname` of the search path,
    /// or `InvalidOid`.
    fn relname_get_relid(&self, relname: &str) -> Oid {
        self.path()
            .schemas()
            .iter()
            .find_map(|namespace| self.get_relname_relid(relname, *namespace))
            .unwrap_or(INVALID_OID)
    }

    /// The name and the schema of the relation `relid`, or None.
    fn relation(&self, relid: Oid) -> Option<(String, Oid)> {
        match self.catalog.classes().get_by_oid(i64::from(relid)) {
            Some(class) => Some((class.relname.clone(), pg_namespace_oid(class.relnamespace))),
            None => catalog_name_by_oid(i64::from(relid))
                .map(|name| (name.to_string(), PG_CATALOG_NAMESPACE)),
        }
    }

    /// The schema and the name of a list of one, two or three names
    /// (`DeconstructQualifiedName`).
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
            // FIXME(pg-type-name): typenameTypeMod passes any number of
            // modifiers to the typmodin function. `ast::Type` holds two.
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

    /// The kind of a relation of the schema, or of a catalog, as pg_class
    /// gives it.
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

    /// Each row of pg_class has relispartition false: the translator
    /// refuses `PARTITION OF` and `PARTITION BY`, so no relation is a
    /// partition.
    fn get_rel_relispartition(&self, relid: Oid) -> Result<bool> {
        self.get_rel_relkind(relid)?
            .ok_or_else(|| cache_lookup_failed("relation", relid))?;
        Ok(false)
    }

    /// Each row of pg_class has relpersistence `p`: the translator refuses
    /// a temporary and an unlogged relation, and each catalog of
    /// PostgreSQL is permanent.
    fn get_rel_persistence(&self, relid: Oid) -> Result<char> {
        self.get_rel_relkind(relid)?
            .ok_or_else(|| cache_lookup_failed("relation", relid))?;
        Ok('p')
    }

    /// pg_statistic_ext has no rows: the translator refuses CREATE
    /// STATISTICS.
    fn statistics_object_exists(&self, _statextid: Oid) -> Result<bool> {
        Ok(false)
    }

    /// pg_trigger has no rows: the translator refuses CREATE TRIGGER, and
    /// tursopg checks a foreign key with no trigger.
    fn trigger_exists(&self, _trigid: Oid) -> Result<bool> {
        Ok(false)
    }

    /// `RelationIsVisible`: the relation is in a schema of the search path,
    /// and no relation of the same name in an earlier schema hides it.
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

    /// `FunctionIsVisible`: the function is in a schema of the search path,
    /// and no function with the same name and arguments in an earlier
    /// schema hides it.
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
        // FIXME(pg-sql-functions): the pg_proc row of a function of a user
        // has no names of its arguments for the typer (user_proc_row), so
        // they come from the definition. A row that has them replaces this.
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
        // FIXME(pg-predefined-roles): PostgreSQL's pg_authid has 16
        // predefined roles as rows of the catalog data (oids 3373 to 6392,
        // for example pg_monitor and pg_read_all_stats). Of these, tursopg
        // finds only pg_database_owner, next to the bootstrap superuser and
        // the roles that CREATE ROLE stored. So an access control list that
        // names another predefined role, such as the proacl
        // `pg_read_all_stats=X/postgres` of pg_ls_waldir in pg_proc, fails
        // here with 42704. Adding
        // the rows is not enough: membership of a predefined role gives
        // privileges (pg_read_all_data reads every table, pg_write_all_data
        // writes it, pg_maintain maintains it), which the privilege checks
        // do not implement. The rows of PG_AUTHID of turso_pg_catalog, with
        // privilege checks that know these roles, replace this lookup.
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

/// PostgreSQL's `elog(ERROR, "cache lookup failed for ...")` for an oid
/// that no row of the catalog `what` has: an oid that a user passes, or
/// an object that another transaction dropped.
fn cache_lookup_failed(what: &str, oid: Oid) -> turso_core::LimboError {
    ereport(
        ERRCODE_INTERNAL_ERROR,
        format!("cache lookup failed for {what} {oid}"),
    )
}
