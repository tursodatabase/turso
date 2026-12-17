// Translated from PostgreSQL 18.4, src/backend/catalog/namespace.c. See licenses/postgres-license.md.

//! The searches of `namespace.c`: a name, with or without a schema, to the
//! catalog rows that the search path makes visible.

use turso_pg_catalog::errcodes;

use crate::typing::catalog::{Catalog, Oid};
use crate::typing::env::Environment;
use crate::typing::error::{Error, Result};
use crate::typing::oids::{
    oid_is_valid, DATABASE_ENCODING, DATABASE_ENCODING_NAME, INVALID_OID, PG_CATALOG_NAMESPACE,
};

/// The schemas that an unqualified name is searched in, in order
/// (`activeSearchPath`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SearchPath(Vec<Oid>);

impl SearchPath {
    /// The search path for the schemas of the `search_path` setting. As
    /// `recomputeNamespacePath` does, it puts pg_catalog first when the
    /// setting does not name it.
    pub(crate) fn new(schemas: &[Oid]) -> Self {
        let mut path = Vec::with_capacity(schemas.len() + 1);
        if !schemas.contains(&PG_CATALOG_NAMESPACE) {
            path.push(PG_CATALOG_NAMESPACE);
        }
        path.extend_from_slice(schemas);
        Self(path)
    }

    pub(crate) fn schemas(&self) -> &[Oid] {
        &self.0
    }

    /// The position of `namespace` in the path.
    fn position(&self, namespace: Oid) -> Option<usize> {
        self.0.iter().position(|schema| *schema == namespace)
    }
}

/// A name as written, with its schema when it has one (the `List` of names
/// that the grammar gives, without a catalog name).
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
    /// `NameListToString`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.schema {
            Some(schema) => write!(f, "{schema}.{}", self.name),
            None => f.write_str(self.name),
        }
    }
}

/// One function or operator that a name can be (`struct _FuncCandidateList`).
/// Named arguments are not in the AST, so `argnumbers` is left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Candidate {
    /// The position of the schema in the search path.
    pathpos: usize,
    /// The oid of the row, or 0 for an ambiguous match.
    pub(super) oid: Oid,
    /// The number of arguments of the row.
    nominalnargs: usize,
    /// The number of variadic arguments that the call expands, or 0.
    pub(super) nvargs: usize,
    /// The number of defaulted arguments.
    pub(super) ndargs: usize,
    /// The argument types, with the variadic argument expanded. Its length is
    /// `nargs` of PostgreSQL.
    pub(super) args: Vec<Oid>,
}

/// `LookupExplicitNamespace` with `missing_ok` false: the schema `name`,
/// which the role of the lookup must have USAGE on.
pub(super) fn lookup_explicit_namespace(
    catalog: &dyn Catalog,
    env: &dyn Environment,
    name: &str,
) -> Result<Oid> {
    let namespace_id = catalog.namespace_by_name(name).ok_or_else(|| {
        Error::new(
            errcodes::ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{name}\" does not exist"),
        )
    })?;
    if !env.has_namespace_usage(namespace_id) {
        // aclcheck_error with OBJECT_SCHEMA.
        return Err(Error::new(
            errcodes::ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for schema {name}"),
        ));
    }
    Ok(namespace_id)
}

/// `FuncnameGetCandidates` with no argument names and `missing_ok` false:
/// the functions that `name` can be for a call of `nargs` arguments.
/// `nargs` None is every function of the name (-1 in PostgreSQL).
// The arguments of FuncnameGetCandidates, with the catalog and the
// environment that PostgreSQL reads as global state.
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
    assert!(nargs.is_some() || !(expand_variadic || expand_defaults));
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

        // A function of an earlier schema hides one with the same arguments
        // in a later schema. The catalog rows come in no promised order, so
        // every candidate is compared, as PostgreSQL does for an unordered
        // list.
        if !result.is_empty() && (any_special || !oid_is_valid(namespace_id)) {
            let cmp_nargs = new_result.args.len() - new_result.ndargs;
            let previous = result.iter().position(|previous| {
                cmp_nargs == previous.args.len() - previous.ndargs
                    && new_result.args[..cmp_nargs] == previous.args[..cmp_nargs]
            });
            if let Some(previous) = previous {
                let previous_result = &mut result[previous];
                // The preferred one is: the earlier in the search path, then
                // the one that is not variadic. Two that defaults make equal
                // are ambiguous.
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

impl crate::typing::typer::Typer {
    /// `FuncnameGetCandidates(names, nargs, NIL, false, false, false,
    /// missing_ok)` for a name with or without the schema `schema`: the oid
    /// and the argument types of each function that the name finds. With
    /// `nargs` None every number of arguments matches. With `missing_ok`, a
    /// schema that does not exist gives no candidate.
    pub(crate) fn funcname_get_candidates(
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
                // Only an expansion of VARIADIC or of defaults makes two
                // candidates the same.
                assert!(oid_is_valid(candidate.oid), "an ambiguous candidate");
                (candidate.oid, candidate.args)
            })
            .collect())
    }

    /// The candidates of a call of the function `name` of the schema
    /// `schema` with `nargs` arguments and no argument names, as
    /// func_get_detail asks for them: `FuncnameGetCandidates(names, nargs,
    /// NIL, true, true, false, false)`. Each candidate is the types of its
    /// arguments for the call, and whether the call expands its VARIADIC
    /// parameter.
    pub(crate) fn call_candidates(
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

    /// The schemas of the search path of this typer, in order.
    pub(crate) fn search_path(&self) -> &SearchPath {
        &self.path
    }
}

/// `OpernameGetOprid`: the operator with exactly these operand types, or 0.
/// `oprleft` is 0 for a prefix operator.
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

/// `OpernameGetCandidates` with `missing_schema_ok` false: the operators of
/// kind `oprkind` (`b` infix, `l` prefix) that `name` can be.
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
            // An operator of an earlier schema hides one with the same
            // operand types in a later schema.
            let previous = result.iter_mut().find(|previous| {
                operform.oprleft == previous.args[0] && operform.oprright == previous.args[1]
            });
            if let Some(previous) = previous {
                assert_ne!(pathpos, previous.pathpos);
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

/// `TypenameGetTypid`: the type that the unqualified `typname` names, or 0.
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

/// The type `typname` of schema `namespace` (TYPENAMENSP), or None.
pub(super) fn type_of_namespace(
    catalog: &dyn Catalog,
    typname: &str,
    namespace: Oid,
) -> Result<Option<Oid>> {
    if let Some(typoid) = catalog.type_by_name(typname, namespace) {
        return Ok(Some(typoid));
    }
    // FIXME(pg-rowtype): PostgreSQL makes a pg_type row for the row type of
    // each table and view (heap_create_with_catalog), so the name of a
    // relation is also the name of a type of its schema. tursopg has no row
    // types of relations. Rows of pg_type for them, and composite values,
    // would replace this refusal. The array type of a row type has the name
    // of the relation after an underscore (makeArrayTypeName).
    let array_of = typname.strip_prefix('_');
    if catalog.relation_lacks_row_type(typname, namespace)
        || array_of.is_some_and(|relname| catalog.relation_lacks_row_type(relname, namespace))
    {
        return Err(Error::unsupported(format!(
            "the row type of the relation \"{typname}\" is not supported"
        )));
    }
    Ok(None)
}

/// `TypeIsVisible`: whether the unqualified name of type `typid` finds it.
pub(super) fn type_is_visible(
    catalog: &dyn Catalog,
    path: &SearchPath,
    typid: Oid,
) -> Result<bool> {
    let typform = catalog
        .type_by_oid(typid)
        .ok_or_else(|| Error::internal(format!("cache lookup failed for type {typid}")))?;
    for namespace_id in path.schemas() {
        if *namespace_id == typform.typnamespace {
            return Ok(true);
        }
        // A type of the same name in an earlier schema hides it.
        if catalog
            .type_by_name(&typform.typname, *namespace_id)
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(false)
}

/// `get_collation_oid` with `missing_ok` false.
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
    Err(Error::new(
        errcodes::ERRCODE_UNDEFINED_OBJECT,
        format!("collation \"{name}\" for encoding \"{DATABASE_ENCODING_NAME}\" does not exist"),
    ))
}

/// `lookup_collation`: the collation `collname` of schema `collnamespace`
/// that the database encoding can use, or 0. A collation of the ICU provider
/// works with UTF8, which is the encoding of every Turso database.
pub(super) fn lookup_collation(catalog: &dyn Catalog, collname: &str, collnamespace: Oid) -> Oid {
    if let Some(row) = catalog.collation_by_name(collname, DATABASE_ENCODING, collnamespace) {
        return row.oid;
    }
    catalog
        .collation_by_name(collname, -1, collnamespace)
        .map_or(INVALID_OID, |row| row.oid)
}

/// `get_collation_name`, for an error message. PostgreSQL passes a NULL to
/// the message for a collation that does not exist; that is a state that the
/// typer does not produce.
pub(super) fn get_collation_name(catalog: &dyn Catalog, colloid: Oid) -> String {
    match catalog.collation_by_oid(colloid) {
        Some(row) => row.collname.into_owned(),
        None => String::from("(null)"),
    }
}
