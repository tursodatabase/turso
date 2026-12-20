// Translated from PostgreSQL 18.4, src/backend/catalog/namespace.c. See licenses/postgres-license.md.

//! Port of namespace.c: looks up the pg_proc, pg_operator, pg_type and pg_collation rows of a
//! name, with or without a schema.

use turso_pg_catalog::{errcodes, PG_CATALOG_NAMESPACE};

use crate::functions::error::Report;
use crate::functions::INVALID_OID;
use crate::typing::catalog::{Catalog, Oid};
use crate::typing::env::Environment;
use crate::typing::oids::{oid_is_valid, DATABASE_ENCODING, DATABASE_ENCODING_NAME};
use turso_core::Result;

/// The schemas to search for an unqualified name, in order (`activeSearchPath`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SearchPath(Vec<Oid>);

impl SearchPath {
    /// Builds the path from the `search_path` setting. Puts pg_catalog first when the
    /// setting does not name it, as PostgreSQL does. Example: with `search_path = app`,
    /// `lower('A')` calls `pg_catalog.lower` even when `app.lower(text)` exists.
    pub(super) fn new(schemas: &[Oid]) -> Self {
        let mut path = Vec::with_capacity(schemas.len() + 1);
        if !schemas.contains(&PG_CATALOG_NAMESPACE) {
            path.push(PG_CATALOG_NAMESPACE);
        }
        path.extend_from_slice(schemas);
        Self(path)
    }

    pub(super) fn schemas(&self) -> &[Oid] {
        &self.0
    }

    fn position(&self, namespace: Oid) -> Option<usize> {
        self.0.iter().position(|schema| *schema == namespace)
    }
}

/// A name as written, with its schema if it has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct QualifiedName<'a> {
    pub(super) schema: Option<&'a str>,
    pub(super) name: &'a str,
}

impl<'a> QualifiedName<'a> {
    pub(super) fn unqualified(name: &'a str) -> Self {
        Self { schema: None, name }
    }
}

impl std::fmt::Display for QualifiedName<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.schema {
            Some(schema) => write!(f, "{schema}.{}", self.name),
            None => f.write_str(self.name),
        }
    }
}

/// A pg_proc or pg_operator row that a name can resolve to (`_FuncCandidateList`).
/// The AST has no named arguments, so there is no `argnumbers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Candidate {
    /// The schema's position in the search path.
    pathpos: usize,
    /// 0 for an ambiguous match.
    pub(super) oid: Oid,
    nominalnargs: usize,
    /// How many variadic arguments the call expands, or 0.
    pub(super) nvargs: usize,
    pub(super) ndargs: usize,
    /// The argument types, with the variadic argument expanded.
    pub(super) args: Vec<Oid>,
}

/// Port of `LookupExplicitNamespace` with `missing_ok` false.
/// The lookup's role must have USAGE on the schema.
pub(super) fn lookup_explicit_namespace(
    catalog: &dyn Catalog,
    env: &dyn Environment,
    name: &str,
) -> Result<Oid> {
    let namespace_id = catalog.namespace_by_name(name).ok_or_else(|| {
        Report::new(
            errcodes::ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{name}\" does not exist"),
        )
    })?;
    if !env.has_namespace_usage(namespace_id) {
        return Err(Report::new(
            errcodes::ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for schema {name}"),
        )
        .into());
    }
    Ok(namespace_id)
}

/// Port of `FuncnameGetCandidates` with no argument names and `missing_ok` false.
/// `nargs` None means any number of arguments.
#[expect(clippy::too_many_arguments)]
pub(super) fn funcname_get_candidates(
    catalog: &dyn Catalog,
    env: &dyn Environment,
    path: &SearchPath,
    name: QualifiedName<'_>,
    nargs: Option<usize>,
    expand_variadic: bool,
    expand_defaults: bool,
    include_out_arguments: bool,
) -> Result<Vec<Candidate>> {
    assert!(
        nargs.is_some() || !(expand_variadic || expand_defaults),
        "an expansion needs the number of arguments"
    );
    let mut result: Vec<Candidate> = Vec::new();
    let mut any_special = false;
    let namespace_id = match name.schema {
        Some(schema) => lookup_explicit_namespace(catalog, env, schema)?,
        None => INVALID_OID,
    };

    for procform in catalog.procs_by_name(name.name) {
        let mut proargtypes: &[Oid] = &procform.proargtypes;
        let mut pathpos = 0;
        if oid_is_valid(namespace_id) {
            if procform.pronamespace != namespace_id {
                continue;
            }
        } else {
            match path.position(procform.pronamespace) {
                Some(position) => pathpos = position,
                None => continue,
            }
        }

        if include_out_arguments {
            if let Some(all) = &procform.proallargtypes {
                proargtypes = all;
            }
        }
        let pronargs = proargtypes.len();

        let va_elem_type;
        let variadic;
        match nargs {
            Some(nargs) if pronargs <= nargs && expand_variadic => {
                va_elem_type = procform.provariadic;
                variadic = oid_is_valid(va_elem_type);
                any_special |= variadic;
            }
            _ => {
                va_elem_type = INVALID_OID;
                variadic = false;
            }
        }
        let use_defaults = match nargs {
            Some(nargs) if pronargs > nargs && expand_defaults => {
                if nargs + procform.pronargdefaults < pronargs {
                    continue;
                }
                any_special = true;
                true
            }
            _ => false,
        };
        if let Some(nargs) = nargs {
            if pronargs != nargs && !variadic && !use_defaults {
                continue;
            }
        }

        let effective_nargs = pronargs.max(nargs.unwrap_or(0));
        let mut args = proargtypes.to_vec();
        args.resize(effective_nargs, INVALID_OID);
        let nvargs = if variadic {
            for arg in &mut args[pronargs - 1..] {
                *arg = va_elem_type;
            }
            effective_nargs - pronargs + 1
        } else {
            0
        };
        let ndargs = if use_defaults {
            pronargs - nargs.unwrap_or(0)
        } else {
            0
        };
        let new_result = Candidate {
            pathpos,
            oid: procform.oid,
            nominalnargs: pronargs,
            nvargs,
            ndargs,
            args,
        };

        // An earlier schema hides a function with the same arguments in a later schema.
        // Catalog rows come in no fixed order, so compare every candidate.
        if !result.is_empty() && (any_special || !oid_is_valid(namespace_id)) {
            let cmp_nargs = new_result.args.len() - new_result.ndargs;
            let previous = result.iter().position(|previous| {
                cmp_nargs == previous.args.len() - previous.ndargs
                    && new_result.args[..cmp_nargs] == previous.args[..cmp_nargs]
            });
            if let Some(previous) = previous {
                let previous_result = &mut result[previous];
                // Prefer the earlier schema, then the non-variadic one. Two candidates that
                // become equal through default arguments are ambiguous.
                let preference = if pathpos != previous_result.pathpos {
                    pathpos.cmp(&previous_result.pathpos)
                } else if variadic && previous_result.nvargs == 0 {
                    std::cmp::Ordering::Greater
                } else if !variadic && previous_result.nvargs > 0 {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                };
                match preference {
                    std::cmp::Ordering::Greater => continue,
                    std::cmp::Ordering::Less => {
                        result.remove(previous);
                    }
                    std::cmp::Ordering::Equal => {
                        previous_result.oid = INVALID_OID;
                        continue;
                    }
                }
            }
        }
        result.push(new_result);
    }
    Ok(result)
}

impl crate::typing::typer::TyperState {
    /// `FuncnameGetCandidates` for a qualified or unqualified name. `nargs` None matches any
    /// count. With `missing_ok`, a missing schema returns no candidates.
    pub(super) fn funcname_get_candidates(
        &self,
        schema: Option<&str>,
        name: &str,
        nargs: Option<usize>,
        missing_ok: bool,
    ) -> Result<Vec<(Oid, Vec<Oid>)>> {
        if let Some(schema) = schema {
            if missing_ok && self.catalog.namespace_by_name(schema).is_none() {
                return Ok(Vec::new());
            }
        }
        let name = QualifiedName { schema, name };
        let candidates = funcname_get_candidates(
            &*self.catalog,
            &*self.env,
            &self.path,
            name,
            nargs,
            false,
            false,
            false,
        )?;
        Ok(candidates
            .into_iter()
            .map(|candidate| {
                // Only a VARIADIC or default expansion makes two candidates the same.
                assert!(oid_is_valid(candidate.oid), "an ambiguous candidate");
                (candidate.oid, candidate.args)
            })
            .collect())
    }

    /// The candidates of a call with `nargs` arguments, in the form that func_get_detail uses.
    /// Each is the argument types for the call, and whether it expands VARIADIC.
    pub(super) fn call_candidates(
        &self,
        schema: &str,
        name: &str,
        nargs: usize,
    ) -> Result<Vec<(Vec<Oid>, bool)>> {
        let name = QualifiedName {
            schema: Some(schema),
            name,
        };
        let candidates = funcname_get_candidates(
            &*self.catalog,
            &*self.env,
            &self.path,
            name,
            Some(nargs),
            true,
            true,
            false,
        )?;
        Ok(candidates
            .into_iter()
            .map(|candidate| (candidate.args, candidate.nvargs > 0))
            .collect())
    }

    pub(super) fn search_path(&self) -> &SearchPath {
        &self.path
    }
}

/// Port of `OpernameGetOprid`. `oprleft` is 0 for a prefix operator.
pub(super) fn opername_get_oprid(
    catalog: &dyn Catalog,
    path: &SearchPath,
    name: QualifiedName<'_>,
    oprleft: Oid,
    oprright: Oid,
) -> Oid {
    let rows = catalog.operators_by_name(name.name);
    let mut exact = rows
        .iter()
        .filter(|row| row.oprleft == oprleft && row.oprright == oprright);
    if let Some(schema) = name.schema {
        return match catalog.namespace_by_name(schema) {
            Some(namespace_id) => exact
                .find(|row| row.oprnamespace == namespace_id)
                .map_or(INVALID_OID, |row| row.oid),
            None => INVALID_OID,
        };
    }
    let exact: Vec<_> = exact.by_ref().collect();
    for namespace_id in path.schemas() {
        if let Some(row) = exact.iter().find(|row| row.oprnamespace == *namespace_id) {
            return row.oid;
        }
    }
    INVALID_OID
}

/// Port of `OpernameGetCandidates`. `oprkind` is `b` for infix and `l` for prefix.
pub(super) fn opername_get_candidates(
    catalog: &dyn Catalog,
    env: &dyn Environment,
    path: &SearchPath,
    name: QualifiedName<'_>,
    oprkind: char,
) -> Result<Vec<Candidate>> {
    let mut result: Vec<Candidate> = Vec::new();
    let namespace_id = match name.schema {
        Some(schema) => lookup_explicit_namespace(catalog, env, schema)?,
        None => INVALID_OID,
    };
    for operform in catalog.operators_by_name(name.name) {
        if operform.oprkind != oprkind {
            continue;
        }
        let mut pathpos = 0;
        if oid_is_valid(namespace_id) {
            if operform.oprnamespace != namespace_id {
                continue;
            }
        } else {
            match path.position(operform.oprnamespace) {
                Some(position) => pathpos = position,
                None => continue,
            }
            // An earlier schema hides an operator with the same operand types.
            let previous = result.iter_mut().find(|previous| {
                operform.oprleft == previous.args[0] && operform.oprright == previous.args[1]
            });
            if let Some(previous) = previous {
                assert_ne!(
                    pathpos, previous.pathpos,
                    "one schema has one operator per name and operand types"
                );
                if pathpos < previous.pathpos {
                    previous.pathpos = pathpos;
                    previous.oid = operform.oid;
                }
                continue;
            }
        }
        result.push(Candidate {
            pathpos,
            oid: operform.oid,
            nominalnargs: 2,
            nvargs: 0,
            ndargs: 0,
            args: vec![operform.oprleft, operform.oprright],
        });
    }
    Ok(result)
}

/// Port of `TypenameGetTypid`.
pub(super) fn typename_get_typid(
    catalog: &dyn Catalog,
    path: &SearchPath,
    typname: &str,
) -> Result<Oid> {
    for namespace_id in path.schemas() {
        if let Some(typoid) = type_of_namespace(catalog, typname, *namespace_id)? {
            return Ok(typoid);
        }
    }
    Ok(INVALID_OID)
}

/// The type `typname` in schema `namespace`, or None.
pub(super) fn type_of_namespace(
    catalog: &dyn Catalog,
    typname: &str,
    namespace: Oid,
) -> Result<Option<Oid>> {
    if let Some(typoid) = catalog.type_by_name(typname, namespace) {
        return Ok(Some(typoid));
    }
    // FIXME(pg-rowtype): PostgreSQL makes a row type for each table and view, so a table
    // name is also a type name. Turso has none. Row types in pg_type replace this refusal.
    let array_of = typname.strip_prefix('_');
    if catalog.relation_lacks_row_type(typname, namespace)
        || array_of.is_some_and(|relname| catalog.relation_lacks_row_type(relname, namespace))
    {
        return Err(Report::unsupported(format!(
            "the row type of the relation \"{typname}\" is not supported"
        ))
        .into());
    }
    Ok(None)
}

/// Port of `TypeIsVisible`.
pub(super) fn type_is_visible(
    catalog: &dyn Catalog,
    path: &SearchPath,
    typid: Oid,
) -> Result<bool> {
    let typform = catalog
        .type_by_oid(typid)
        .ok_or_else(|| Report::internal(format!("cache lookup failed for type {typid}")))?;
    for namespace_id in path.schemas() {
        if *namespace_id == typform.typnamespace {
            return Ok(true);
        }
        if catalog
            .type_by_name(&typform.typname, *namespace_id)
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(false)
}

/// Port of `get_collation_oid` with `missing_ok` false.
pub(super) fn get_collation_oid(
    catalog: &dyn Catalog,
    env: &dyn Environment,
    path: &SearchPath,
    name: QualifiedName<'_>,
) -> Result<Oid> {
    match name.schema {
        Some(schema) => {
            let namespace_id = lookup_explicit_namespace(catalog, env, schema)?;
            let colloid = lookup_collation(catalog, name.name, namespace_id);
            if oid_is_valid(colloid) {
                return Ok(colloid);
            }
        }
        None => {
            for namespace_id in path.schemas() {
                let colloid = lookup_collation(catalog, name.name, *namespace_id);
                if oid_is_valid(colloid) {
                    return Ok(colloid);
                }
            }
        }
    }
    Err(Report::new(
        errcodes::ERRCODE_UNDEFINED_OBJECT,
        format!("collation \"{name}\" for encoding \"{DATABASE_ENCODING_NAME}\" does not exist"),
    )
    .into())
}

/// Port of `lookup_collation`. ICU collations work, because every Turso database is UTF8.
pub(super) fn lookup_collation(catalog: &dyn Catalog, collname: &str, collnamespace: Oid) -> Oid {
    if let Some(row) = catalog.collation_by_name(collname, DATABASE_ENCODING, collnamespace) {
        return row.oid;
    }
    catalog
        .collation_by_name(collname, -1, collnamespace)
        .map_or(INVALID_OID, |row| row.oid)
}

/// Port of `get_collation_name`, for an error message.
pub(super) fn get_collation_name(catalog: &dyn Catalog, colloid: Oid) -> String {
    match catalog.collation_by_oid(colloid) {
        Some(row) => row.collname.into_owned(),
        None => String::from("(null)"),
    }
}
