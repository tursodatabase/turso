//! A catalog of objects for the tests of ports that look up an object by
//! its name or its oid: [FixedCatalog], and the session that finds its
//! objects, [FixedCatalogSession].

use std::collections::HashMap;

use crate::typing::{Builtins, Catalog, TypeRow};
use turso_core::Result;
use turso_pg_catalog::{Oid, FIRST_NORMAL_OBJECT_ID, PG_CATALOG_NAMESPACE};

use super::{CatalogLookup, FixedSession, FuncCandidate, RangeVar, SessionState};
use crate::functions::call::INVALID_OID;
use crate::functions::error::{ereport, SoftResult, ERRCODE_UNDEFINED_OBJECT};
use crate::functions::lsyscache::TypeLookup;

impl FixedSession {
    /// Gives the session the objects of `catalog`, for a test of a port
    /// that looks up an object by its name or its oid.
    pub(in crate::functions) fn with_catalog(self, catalog: FixedCatalog) -> FixedCatalogSession {
        FixedCatalogSession {
            session: self,
            catalog,
        }
    }
}

/// A [FixedSession] that finds the objects of a [FixedCatalog].
pub(crate) struct FixedCatalogSession {
    session: FixedSession,
    catalog: FixedCatalog,
}

/// The objects that a [FixedCatalogSession] finds. A test adds the
/// objects that its calls look up.
#[derive(Debug, Clone, Default)]
pub(crate) struct FixedCatalog {
    /// The result of [Session::parse_type_string] for each text.
    types: HashMap<String, (Oid, i32)>,
    /// The pg_type rows of types of a user, and whether the search path
    /// finds each by its name alone.
    type_rows: Vec<(TypeRow, bool)>,
    relations: Vec<FixedRelation>,
    /// The oid and the name of each schema.
    namespaces: Vec<(Oid, String)>,
    functions: Vec<FixedFunction>,
    /// The oid and the name of each role.
    roles: Vec<(Oid, String)>,
    /// The domain and the name of each CHECK constraint of a domain.
    domain_checks: Vec<(Oid, String)>,
}

#[derive(Debug, Clone)]
struct FixedFunction {
    oid: Oid,
    namespace: Oid,
    name: String,
    rettype: Oid,
    args: Vec<Oid>,
    visible: bool,
}

#[derive(Debug, Clone)]
struct FixedRelation {
    oid: Oid,
    namespace: Oid,
    name: String,
    visible: bool,
}

impl FixedCatalog {
    /// Makes the text `str` name the type `typid` with the type modifier
    /// `typmod`. The test session does not parse a type name: it finds
    /// only the texts that a test adds.
    pub(in crate::functions) fn type_name(mut self, str: &str, typid: Oid, typmod: i32) -> Self {
        self.types.insert(str.to_string(), (typid, typmod));
        self
    }

    /// Adds the pg_type row `row` of a type of a user. `visible` says
    /// whether the search path finds it by its name alone.
    pub(in crate::functions) fn pg_type(mut self, row: TypeRow, visible: bool) -> Self {
        assert!(
            row.oid >= FIRST_NORMAL_OBJECT_ID,
            "the test catalog adds types of users only"
        );
        self.type_rows.push((row, visible));
        self
    }

    /// Adds the CHECK constraint `name` to the domain `domain`.
    pub(in crate::functions) fn domain_check(mut self, domain: Oid, name: &str) -> Self {
        self.domain_checks.push((domain, name.to_string()));
        self
    }

    /// Adds the schema `name` with the oid `oid`.
    pub(in crate::functions) fn namespace(mut self, oid: Oid, name: &str) -> Self {
        self.namespaces.push((oid, name.to_string()));
        self
    }

    /// Adds the relation `name` with the oid `oid` in the schema
    /// `namespace`. `visible` says whether the search path finds it by its
    /// name alone.
    pub(in crate::functions) fn relation(
        mut self,
        oid: Oid,
        namespace: Oid,
        name: &str,
        visible: bool,
    ) -> Self {
        self.relations.push(FixedRelation {
            oid,
            namespace,
            name: name.to_string(),
            visible,
        });
        self
    }

    /// Adds the function `name(args)` with the oid `oid` in the schema
    /// `namespace`. `visible` says whether the search path finds it by its
    /// name and its arguments alone.
    pub(in crate::functions) fn function(
        mut self,
        oid: Oid,
        namespace: Oid,
        name: &str,
        rettype: Oid,
        args: &[Oid],
        visible: bool,
    ) -> Self {
        self.functions.push(FixedFunction {
            oid,
            namespace,
            name: name.to_string(),
            rettype,
            args: args.to_vec(),
            visible,
        });
        self
    }

    /// Adds the role `name` with the oid `oid`.
    pub(in crate::functions) fn role(mut self, oid: Oid, name: &str) -> Self {
        self.roles.push((oid, name.to_string()));
        self
    }

    fn function_row(&self, funcid: Oid) -> Option<&FixedFunction> {
        self.functions
            .iter()
            .find(|function| function.oid == funcid)
    }

    fn namespace_oid(&self, nspname: &str) -> Option<Oid> {
        self.namespaces
            .iter()
            .find(|(_, name)| name == nspname)
            .map(|(oid, _)| *oid)
    }

    fn relation_row(&self, relid: Oid) -> Option<&FixedRelation> {
        self.relations.iter().find(|relation| relation.oid == relid)
    }
}

impl TypeLookup for FixedCatalogSession {
    fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>> {
        if typid < FIRST_NORMAL_OBJECT_ID {
            return Ok(Builtins.type_by_oid(typid));
        }
        Ok(self
            .catalog
            .type_rows
            .iter()
            .find(|(row, _)| row.oid == typid)
            .map(|(row, _)| row.clone()))
    }

    /// A built-in type is visible when it is in pg_catalog: the search path
    /// of a new session starts with pg_catalog, and no type of a user of
    /// the test catalog comes before it.
    fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        if typid < FIRST_NORMAL_OBJECT_ID {
            let row = Builtins.type_by_oid(typid).expect("the type exists");
            return Ok(row.typnamespace == PG_CATALOG_NAMESPACE);
        }
        Ok(self
            .catalog
            .type_rows
            .iter()
            .find(|(row, _)| row.oid == typid)
            .expect("the type exists")
            .1)
    }

    fn get_namespace_name(&self, nspid: Oid) -> Result<Option<String>> {
        Ok(self
            .catalog
            .namespaces
            .iter()
            .find(|(oid, _)| *oid == nspid)
            .map(|(_, name)| name.clone()))
    }
}

#[turso_macros::delegate(to = self.session)]
impl SessionState for FixedCatalogSession {}

#[turso_macros::delegate(to = self.session)]
impl CatalogLookup for FixedCatalogSession {
    fn domain_check_constraints(&self, domain: Oid) -> Result<Vec<String>> {
        let mut names: Vec<String> = self
            .catalog
            .domain_checks
            .iter()
            .filter(|(of, _)| *of == domain)
            .map(|(_, name)| name.clone())
            .collect();
        names.sort();
        Ok(names)
    }

    fn parse_type_string(&self, str: &str, soft: bool) -> Result<SoftResult<(Oid, i32)>> {
        let found = self.catalog.types.get(str).copied().ok_or_else(|| {
            ereport(
                ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{str}\" does not exist"),
            )
        });
        match found {
            Err(error) if !soft => Err(error),
            found => Ok(found),
        }
    }

    fn range_var_get_relid(&self, relation: &RangeVar, missing_ok: bool) -> Result<Oid> {
        let catalog = &self.catalog;
        assert!(
            relation.catalogname.is_none(),
            "the test session has no database name"
        );
        let found = catalog.relations.iter().find(|row| {
            row.name == relation.relname
                && match &relation.schemaname {
                    Some(schema) => catalog
                        .namespaces
                        .iter()
                        .any(|(oid, name)| *oid == row.namespace && name == schema),
                    None => row.visible,
                }
        });
        match found {
            Some(row) => Ok(row.oid),
            None if missing_ok => Ok(INVALID_OID),
            None => panic!("the test session raises no error for a missing relation"),
        }
    }

    fn get_rel_name(&self, relid: Oid) -> Result<Option<String>> {
        Ok(self.catalog.relation_row(relid).map(|row| row.name.clone()))
    }

    fn get_rel_namespace(&self, relid: Oid) -> Result<Oid> {
        Ok(self
            .catalog
            .relation_row(relid)
            .map_or(INVALID_OID, |row| row.namespace))
    }

    /// Each relation of the test catalog is a table.
    fn get_rel_relkind(&self, relid: Oid) -> Result<Option<char>> {
        Ok(self.catalog.relation_row(relid).map(|_| 'r'))
    }

    /// No relation of the test catalog is a partition.
    fn get_rel_relispartition(&self, relid: Oid) -> Result<bool> {
        self.catalog
            .relation_row(relid)
            .expect("the relation exists");
        Ok(false)
    }

    /// Each relation of the test catalog is permanent.
    fn get_rel_persistence(&self, relid: Oid) -> Result<char> {
        self.catalog
            .relation_row(relid)
            .expect("the relation exists");
        Ok('p')
    }

    fn relation_is_visible(&self, relid: Oid) -> Result<bool> {
        Ok(self
            .catalog
            .relation_row(relid)
            .expect("the relation exists")
            .visible)
    }

    fn funcname_get_candidates(
        &self,
        names: &[String],
        nargs: i32,
        missing_ok: bool,
    ) -> Result<Vec<FuncCandidate>> {
        let catalog = &self.catalog;
        let (schema, name) = match names {
            [name] => (None, name),
            [schema, name] => (Some(schema), name),
            _ => panic!("the test session takes one or two names"),
        };
        let namespace = match schema {
            Some(schema) => match catalog.namespace_oid(schema) {
                Some(oid) => Some(oid),
                None if missing_ok => return Ok(Vec::new()),
                None => panic!("the test session raises no error for a missing schema"),
            },
            None => None,
        };
        Ok(catalog
            .functions
            .iter()
            .filter(|row| {
                row.name == *name
                    && (nargs == -1 || row.args.len() == nargs as usize)
                    && match namespace {
                        Some(namespace) => row.namespace == namespace,
                        None => row.visible,
                    }
            })
            .map(|row| FuncCandidate {
                oid: row.oid,
                args: row.args.clone(),
            })
            .collect())
    }

    fn function_is_visible(&self, funcid: Oid) -> Result<bool> {
        Ok(self
            .catalog
            .function_row(funcid)
            .expect("the function exists")
            .visible)
    }

    fn get_func_name(&self, funcid: Oid) -> Result<Option<String>> {
        Ok(self
            .catalog
            .function_row(funcid)
            .map(|row| row.name.clone()))
    }

    fn get_func_namespace(&self, funcid: Oid) -> Result<Oid> {
        Ok(self
            .catalog
            .function_row(funcid)
            .map_or(INVALID_OID, |row| row.namespace))
    }

    fn get_func_signature(&self, funcid: Oid) -> Result<(Oid, Vec<Oid>)> {
        let row = self
            .catalog
            .function_row(funcid)
            .expect("the function exists");
        Ok((row.rettype, row.args.clone()))
    }

    fn get_namespace_oid(&self, nspname: &str, missing_ok: bool) -> Result<Oid> {
        match self.catalog.namespace_oid(nspname) {
            Some(oid) => Ok(oid),
            None if missing_ok => Ok(INVALID_OID),
            None => panic!("the test session raises no error for a missing schema"),
        }
    }

    fn get_role_oid(&self, rolname: &str, missing_ok: bool) -> Result<Oid> {
        let found = self.catalog.roles.iter().find(|(_, name)| name == rolname);
        match found {
            Some((oid, _)) => Ok(*oid),
            None if missing_ok => Ok(INVALID_OID),
            None => panic!("the test session raises no error for a missing role"),
        }
    }

    fn get_user_name_from_id(&self, roleid: Oid) -> Result<Option<String>> {
        Ok(self
            .catalog
            .roles
            .iter()
            .find(|(oid, _)| *oid == roleid)
            .map(|(_, name)| name.clone()))
    }
}
