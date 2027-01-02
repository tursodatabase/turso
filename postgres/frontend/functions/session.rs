//! What a port can read of the session that runs it: PostgreSQL's settings
//! (GUC variables), the clock of the transaction and the catalog.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::typing::{AggregateRow, Builtins, Catalog, ProcRow, TypeRow};
use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{Oid, FIRST_NORMAL_OBJECT_ID, PG_CATALOG_NAMESPACE};
use turso_pg_tz::FoundZone;

use crate::functions::error::{ereport, SoftResult, ERRCODE_FEATURE_NOT_SUPPORTED};
use crate::functions::lsyscache::TypeLookup;
use crate::functions::pseudorandomfuncs::BackendPrng;

#[cfg(test)]
mod fixed_catalog;
#[cfg(test)]
pub(crate) use fixed_catalog::{FixedCatalog, FixedCatalogSession};

/// The session of a call: its settings and clock, and the lookups in the
/// catalog that its search path and its role decide.
pub(crate) trait Session: SessionState + CatalogLookup {}

impl<T: SessionState + CatalogLookup + ?Sized> Session for T {}

/// The settings and the clock of a session.
///
/// A timestamp here is a `TimestampTz` of PostgreSQL: microseconds since
/// 2000-01-01 00:00:00 UTC.
#[turso_macros::delegatable(module = crate::functions::session)]
pub(crate) trait SessionState {
    /// The value of the setting `name`, as `SHOW` gives it: PostgreSQL's
    /// `GetConfigOption`. The name is in lowercase. None when the session
    /// has no setting with the name.
    fn setting(&self, name: &str) -> Option<String>;

    /// The zone of the `TimeZone` setting: PostgreSQL's `session_timezone`.
    fn time_zone(&self) -> Arc<FoundZone>;

    /// `GetCurrentTransactionStartTimestamp`: the result of `now()`.
    fn transaction_timestamp(&self) -> i64;

    /// `GetCurrentStatementStartTimestamp`.
    fn statement_timestamp(&self) -> i64;

    /// `GetCurrentTimestamp`: the time of the clock at the call.
    fn clock_timestamp(&self) -> i64;

    /// The generator of `random()`, which `setseed` seeds.
    fn backend_prng(&self) -> &Mutex<BackendPrng>;

    /// The part of `domain_check_input` of `domains.c` that evaluates the CHECK constraints: fails
    /// with 23514 when `value` violates a constraint of `domain` or of a domain that it is based
    /// on. A session with no connection fails with 0A000, because it cannot evaluate an expression.
    fn check_domain_value(&self, domain: Oid, value: &Value) -> Result<()>;
}

/// The lookups in the catalog that a port makes: by oid, or by a name that
/// the search path finds.
#[turso_macros::delegatable(module = crate::functions::session)]
pub(crate) trait CatalogLookup: TypeLookup {
    /// `parseTypeString` of `parse_type.c`: the type and the type modifier
    /// that the text `str` names. The text is read as the SQL grammar reads
    /// a type name (`int`, `character varying(4)`, `pg_catalog.int4[]`,
    /// `"MyType"`), and a name without a schema is found through the search
    /// path.
    ///
    /// `soft` says whether the caller gives an `ErrorSaveContext`. When it
    /// does, the errors that PostgreSQL saves there are the inner `Err`:
    /// "invalid type name" for a text of only whitespace or with `SETOF`,
    /// "type ... does not exist" (a schema that does not exist then counts
    /// as a type that does not exist), and "type ... is only a shell". The
    /// outer `Err` is an error that PostgreSQL always raises, such as a
    /// syntax error of the parser or a type modifier that the type refuses.
    /// When `soft` is false, every error is the outer `Err`.
    fn parse_type_string(&self, str: &str, soft: bool) -> Result<SoftResult<(Oid, i32)>>;

    /// `RangeVarGetRelid(relation, NoLock, missing_ok)` of `namespace.c`:
    /// the oid of the relation that `relation` names. A name without a
    /// schema is found through the search path. With `missing_ok`, the
    /// result is `InvalidOid` when the relation or its schema does not
    /// exist. A catalog name that is not the name of the current database
    /// is the error "cross-database references are not implemented" (SQLSTATE
    /// 0A000), with or without `missing_ok`.
    fn range_var_get_relid(&self, relation: &RangeVar, missing_ok: bool) -> Result<Oid>;

    /// `get_rel_name` of `lsyscache.c`: the name of the relation with the
    /// oid `relid`, or None when no relation has the oid.
    fn get_rel_name(&self, relid: Oid) -> Result<Option<String>>;

    /// `get_rel_namespace` of `lsyscache.c`: the schema of the relation with
    /// the oid `relid`, or `InvalidOid` when no relation has the oid.
    fn get_rel_namespace(&self, relid: Oid) -> Result<Oid>;

    /// `get_rel_relkind` of `lsyscache.c` after `SearchSysCacheExists1`:
    /// `pg_class.relkind` of the relation with the oid `relid`, or None when
    /// no relation has the oid.
    fn get_rel_relkind(&self, relid: Oid) -> Result<Option<char>>;

    /// `get_rel_relispartition` of `lsyscache.c`: `pg_class.relispartition`
    /// of the relation with the oid `relid`. The relation exists.
    fn get_rel_relispartition(&self, relid: Oid) -> Result<bool>;

    /// `get_rel_persistence` of `lsyscache.c`: `pg_class.relpersistence`
    /// of the relation with the oid `relid`. The relation exists.
    fn get_rel_persistence(&self, relid: Oid) -> Result<char>;

    /// `get_attname(relid, attnum, true)` of `lsyscache.c`: the name of the
    /// column with the number `attnum` of the relation with the oid `relid`,
    /// or None when the relation has no such column.
    fn get_attname(&self, relid: Oid, attnum: i16) -> Result<Option<String>>;

    /// The text of the WHEN condition `tgqual` of a trigger on the relation
    /// with the oid `relid`, as `get_rule_expr` prints it in the deparse
    /// context of `pg_get_triggerdef_worker`.
    fn deparse_trigger_qual(
        &self,
        relid: Oid,
        tgqual: &crate::node_tree::NodeTree,
        pretty: bool,
    ) -> Result<String>;

    /// `SearchSysCacheExists1(STATEXTOID, statextid)`: whether pg_statistic_ext
    /// has a row with the oid `statextid`.
    fn statistics_object_exists(&self, statextid: Oid) -> Result<bool>;

    /// The row of pg_trigger with the oid `trigid`, as the scan of
    /// `TriggerOidIndexId` in `pg_get_triggerdef_worker` finds it, or None
    /// when no trigger has the oid.
    fn trigger(&self, trigid: Oid) -> Result<Option<TriggerRow>>;

    /// `RelationIsVisible` of `namespace.c`: whether the name of the
    /// relation `relid` without its schema finds this relation through the
    /// search path. The relation exists.
    fn relation_is_visible(&self, relid: Oid) -> Result<bool>;

    /// `FuncnameGetCandidates(names, nargs, NIL, false, false, false,
    /// missing_ok)` of `namespace.c`: the functions that the name `names`
    /// (one, two or three names) finds, with no expansion of VARIADIC or of
    /// default arguments. With `nargs` -1 every number of arguments
    /// matches. A name without a schema finds the functions of the search
    /// path, where a function of an earlier schema hides one with the same
    /// arguments in a later schema. With `missing_ok`, a schema that does
    /// not exist gives no candidate. More than three names, or a catalog
    /// name that is not the current database, is an error.
    fn funcname_get_candidates(
        &self,
        names: &[String],
        nargs: i32,
        missing_ok: bool,
    ) -> Result<Vec<FuncCandidate>>;

    /// `FunctionIsVisible` of `namespace.c`: whether the name of the
    /// function `funcid` without its schema, with its argument types, finds
    /// this function through the search path. The function exists.
    fn function_is_visible(&self, funcid: Oid) -> Result<bool>;

    /// `generate_function_name(funcid, 0, NIL, NULL, false, NULL, false)` of
    /// `ruleutils.c`: the name of the function `funcid` for a call without
    /// arguments, with its schema when such a call without the schema does
    /// not find this function. The function exists.
    fn generate_function_name(&self, funcid: Oid) -> Result<String>;

    /// `get_func_name` of `lsyscache.c`: the name of the function `funcid`,
    /// or None when no function has the oid.
    fn get_func_name(&self, funcid: Oid) -> Result<Option<String>>;

    /// `get_func_namespace` of `lsyscache.c`: the schema of the function
    /// `funcid`, or `InvalidOid` when no function has the oid.
    fn get_func_namespace(&self, funcid: Oid) -> Result<Oid>;

    /// `get_func_signature` of `lsyscache.c`: the result type and the
    /// argument types (`proargtypes`) of the function `funcid`, which
    /// exists.
    fn get_func_signature(&self, funcid: Oid) -> Result<(Oid, Vec<Oid>)>;

    /// `SearchSysCache1(PROCOID)`: the columns of the pg_proc row of the
    /// function `funcid` that the printing functions of `ruleutils.c` read,
    /// or None when no function has the oid.
    fn proc_description(&self, funcid: Oid) -> Result<Option<ProcDescription>>;

    /// `get_namespace_oid` of `namespace.c`: the oid of the schema
    /// `nspname`. With `missing_ok`, `InvalidOid` when no schema has the
    /// name; without it, the error `schema "..." does not exist`.
    fn get_namespace_oid(&self, nspname: &str, missing_ok: bool) -> Result<Oid>;

    /// `get_role_oid` of `acl.c`: the oid of the role `rolname`. With
    /// `missing_ok`, `InvalidOid` when no role has the name; without it,
    /// the error `role "..." does not exist`.
    fn get_role_oid(&self, rolname: &str, missing_ok: bool) -> Result<Oid>;

    /// `GetUserNameFromId(roleid, true)` of `miscinit.c`: the name of the
    /// role `roleid`, or None when no role has the oid.
    fn get_user_name_from_id(&self, roleid: Oid) -> Result<Option<String>>;

    /// Whether the domain `domain` itself, not a domain that it is based on, has a CHECK
    /// constraint: a row of pg_constraint with `contypid` = `domain` and `contype` = `c`, as
    /// `load_domaintype_info` of `typcache.c` reads them. The domain exists.
    fn domain_has_check(&self, domain: Oid) -> Result<bool>;

    /// The enum with the pg_type oid `type_oid` and its rows of pg_enum, as
    /// `lookup_type_cache` with `TYPECACHE_ENUM` reads them. None when no
    /// enum has the oid.
    fn enum_type(&self, type_oid: Oid) -> Option<Arc<EnumType>>;

    /// The enum whose pg_enum rows have the row with the oid `label`
    /// (`SearchSysCache1(ENUMOID)` and the enum of the row). None when no
    /// row has the oid.
    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<EnumType>>;

    /// The columns of the relation `relid` in the order of `attnum`: the
    /// rows of pg_attribute with `attnum` > 0, as the tuple descriptor of
    /// `relation_open(relid)` has them. The functions of
    /// [crate::functions::lsyscache] ask the session only for the oid of a
    /// relation that a user created: a built-in oid names the same rows in
    /// every database. A relation that does not exist is the error of
    /// `relation_open`.
    fn relation_attributes(&self, relid: Oid) -> Result<Vec<Attribute>>;

    /// `lookup_rowtype_tupdesc_internal` of `typcache.c` for the type
    /// `record`: the columns of the anonymous row type that
    /// `assign_record_type_typmod` gave the type modifier `typmod` in this
    /// session. None when it gave no row type that modifier.
    fn record_type_attributes(&self, typmod: i32) -> Option<Arc<[Attribute]>>;
}

/// A column of a relation: the columns of its row of pg_attribute that the
/// ports read ([CatalogLookup::relation_attributes]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Attribute {
    pub(crate) attname: String,
    pub(crate) atttypid: Oid,
    pub(crate) attcollation: Oid,
    pub(crate) atttypmod: i32,
    pub(crate) attisdropped: bool,
}

/// The columns of a row of pg_trigger that `pg_get_triggerdef_worker`
/// reads. tursopg stores no trigger with `tgconstraint` or transition
/// tables, so the row has none of these columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TriggerRow {
    pub(crate) tgname: String,
    pub(crate) tgrelid: Oid,
    pub(crate) tgfoid: Oid,
    pub(crate) tgtype: i16,
    /// The numbers of the columns of `UPDATE OF`.
    pub(crate) tgattr: Vec<i16>,
    /// The arguments in `tgargs`, without the 0 byte after each one.
    pub(crate) tgargs: Vec<String>,
    /// The WHEN condition.
    pub(crate) tgqual: Option<crate::node_tree::NodeTree>,
}

/// A function that [Session::funcname_get_candidates] finds: a part of
/// PostgreSQL's `FuncCandidateList`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FuncCandidate {
    /// The oid of the function.
    pub(crate) oid: Oid,
    /// The types of its arguments.
    pub(crate) args: Vec<Oid>,
}

/// A relation name as SQL writes it: PostgreSQL's `RangeVar` node, of
/// which only the names matter here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeVar {
    /// The name of the database, or None.
    pub(crate) catalogname: Option<String>,
    /// The name of the schema, or None.
    pub(crate) schemaname: Option<String>,
    pub(crate) relname: String,
}

/// An enum: its pg_type row and its pg_enum rows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EnumType {
    /// The oid of the pg_type row.
    pub(crate) oid: Oid,
    /// The name of the type as `format_type_be` gives it.
    pub(crate) name: String,
    /// The rows of pg_enum of the type, in the order of `enumsortorder`.
    pub(crate) labels: Vec<EnumLabel>,
}

/// A row of pg_enum.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EnumLabel {
    pub(crate) oid: Oid,
    pub(crate) sort_order: f32,
    pub(crate) label: String,
}

impl EnumType {
    /// The row of the label with the oid `oid`.
    pub(super) fn label_by_oid(&self, oid: Oid) -> Option<&EnumLabel> {
        self.labels.iter().find(|label| label.oid == oid)
    }
}

/// A session with fixed settings and a fixed clock, for a test of a port
/// and for a call that has no session.
///
/// The settings that it starts with are those of a new PostgreSQL database
/// whose time zone is UTC.
///
/// It has no catalog of a database: a lookup in the catalog fails with
/// SQLSTATE 0A000, because an answer such as "the type does not exist"
/// would be wrong. A test that needs objects of a catalog gives it a
/// `FixedCatalog` (`with_catalog`).
pub(crate) struct FixedSession {
    settings: HashMap<String, String>,
    time_zone: Arc<FoundZone>,
    enums: Vec<Arc<EnumType>>,
    prng: Mutex<BackendPrng>,
    /// The three timestamps of [Session].
    pub(super) now: i64,
}

impl FixedSession {
    /// Sets the setting `name`. `TimeZone` must name a zone that exists.
    #[cfg(test)]
    pub(super) fn set(mut self, name: &str, value: &str) -> Self {
        let name = name.to_ascii_lowercase();
        if name == "timezone" {
            let zone =
                turso_pg_tz::lookup(value).unwrap_or_else(|| panic!("{value} is not a time zone"));
            self.time_zone = Arc::new(zone);
        }
        self.settings.insert(name, value.to_string());
        self
    }

    /// Adds the enum `enum_type`.
    #[cfg(test)]
    pub(super) fn with_enum(mut self, enum_type: EnumType) -> Self {
        self.enums.push(Arc::new(enum_type));
        self
    }
}

/// The columns of a pg_proc row that the printing functions of
/// `ruleutils.c` read ([Session::proc_description]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcDescription {
    pub(super) prokind: char,
    pub(super) proretset: bool,
    pub(super) prorettype: Oid,
    /// The number of input arguments: `pronargs`.
    pub(super) pronargs: usize,
    /// The types of all arguments, as `get_func_arg_info` gives them:
    /// `proallargtypes`, or `proargtypes` when that is NULL.
    pub(super) argtypes: Vec<Oid>,
    /// `proargnames`: the name of each argument of `argtypes`, the empty
    /// name for an argument with no name. None when no argument has a name.
    pub(super) argnames: Option<Vec<String>>,
    /// `proargmodes`: the mode of each argument of `argtypes`. None when
    /// every argument is IN.
    pub(super) argmodes: Option<Vec<char>>,
    /// The defaults of the last input arguments (`proargdefaults`), one
    /// text for each.
    // FIXME(pg-catalog): PostgreSQL stores each default as the expression
    // tree of a constant coerced to the type of its argument. The catalog
    // has the default as `system_functions.sql` writes it, a literal
    // constant. A catalog that holds the trees replaces this text.
    pub(super) argdefaults: Vec<String>,
    /// `aggkind` and `aggnumdirectargs` of the pg_aggregate row of an
    /// aggregate, None for a function that is not an aggregate.
    pub(super) aggregate: Option<(char, i16)>,
}

impl ProcDescription {
    /// The description of the pg_proc row `row`, with the pg_aggregate row
    /// `aggregate` of an aggregate.
    pub(crate) fn of_row(row: &ProcRow, aggregate: Option<AggregateRow>) -> Self {
        let argtypes = row
            .proallargtypes
            .as_deref()
            .unwrap_or(&row.proargtypes)
            .to_vec();
        let argdefaults = row
            .proargdefaults
            .as_deref()
            .map_or_else(Vec::new, split_constant_list);
        assert_eq!(
            argdefaults.len(),
            row.pronargdefaults,
            "proargdefaults has one constant for each default"
        );
        Self {
            prokind: row.prokind,
            proretset: row.proretset,
            prorettype: row.prorettype,
            pronargs: row.proargtypes.len(),
            argtypes,
            argnames: row
                .proargnames
                .as_deref()
                .map(|names| names.iter().map(|name| name.to_string()).collect()),
            argmodes: row.proargmodes.as_deref().map(<[char]>::to_vec),
            argdefaults,
            aggregate: aggregate.map(|row| (row.aggkind, row.aggnumdirectargs)),
        }
    }
}

/// The constants of `text`, literal constants with `, ` between two of
/// them. A constant in quotes can hold `, `.
pub(crate) fn split_constant_list(text: &str) -> Vec<String> {
    let mut constants = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    for ch in text.chars() {
        match ch {
            '\'' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                constants.push(std::mem::take(&mut current).trim().to_string());
                continue;
            }
            _ => {}
        }
        current.push(ch);
    }
    constants.push(current.trim().to_string());
    constants
}

impl Default for FixedSession {
    fn default() -> Self {
        let settings = [
            ("array_nulls", "on"),
            ("bytea_output", "hex"),
            ("datestyle", "ISO, MDY"),
            ("extra_float_digits", "1"),
            ("intervalstyle", "postgres"),
            ("lc_monetary", "C"),
            ("lc_numeric", "C"),
            ("lc_time", "C"),
            ("quote_all_identifiers", "off"),
            ("standard_conforming_strings", "on"),
            ("timezone", "Etc/UTC"),
        ];
        Self {
            settings: settings
                .into_iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            time_zone: Arc::new(turso_pg_tz::lookup("Etc/UTC").expect("UTC is a zone")),
            enums: Vec::new(),
            prng: Mutex::default(),
            now: 0,
        }
    }
}

impl TypeLookup for FixedSession {
    fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>> {
        if typid < FIRST_NORMAL_OBJECT_ID {
            return Ok(Builtins.type_by_oid(typid));
        }
        Err(no_catalog())
    }

    fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        if typid < FIRST_NORMAL_OBJECT_ID {
            let row = Builtins.type_by_oid(typid).expect("the type exists");
            return Ok(row.typnamespace == PG_CATALOG_NAMESPACE);
        }
        Err(no_catalog())
    }

    fn get_namespace_name(&self, _nspid: Oid) -> Result<Option<String>> {
        Err(no_catalog())
    }
}

impl SessionState for FixedSession {
    fn setting(&self, name: &str) -> Option<String> {
        self.settings.get(name).cloned()
    }

    fn time_zone(&self) -> Arc<FoundZone> {
        self.time_zone.clone()
    }

    fn transaction_timestamp(&self) -> i64 {
        self.now
    }

    fn statement_timestamp(&self) -> i64 {
        self.now
    }

    fn clock_timestamp(&self) -> i64 {
        self.now
    }

    fn backend_prng(&self) -> &Mutex<BackendPrng> {
        &self.prng
    }

    // FIXME(pg-stored-text): PostgreSQL folds `DEFAULT '{1}'::pos[]` to an array constant at CREATE
    // TABLE and stores the expression tree. tursopg stores the SQL text and type-checks it again at
    // each schema load, where no connection can evaluate the CHECK of `pos`. So it rejects such a
    // constant in a stored definition. A stored expression tree with the folded constant would
    // remove this restriction.
    fn check_domain_value(&self, _domain: Oid, _value: &Value) -> Result<()> {
        Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a value of a domain with a CHECK constraint is not supported in a constant of a stored definition",
        ))
    }
}

impl CatalogLookup for FixedSession {
    fn enum_type(&self, type_oid: Oid) -> Option<Arc<EnumType>> {
        self.enums
            .iter()
            .find(|enum_type| enum_type.oid == type_oid)
            .cloned()
    }

    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<EnumType>> {
        self.enums
            .iter()
            .find(|enum_type| enum_type.label_by_oid(label).is_some())
            .cloned()
    }

    fn domain_has_check(&self, _domain: Oid) -> Result<bool> {
        Err(no_catalog())
    }

    fn parse_type_string(&self, _str: &str, _soft: bool) -> Result<SoftResult<(Oid, i32)>> {
        Err(no_catalog())
    }

    fn range_var_get_relid(&self, _relation: &RangeVar, _missing_ok: bool) -> Result<Oid> {
        Err(no_catalog())
    }

    fn get_rel_name(&self, _relid: Oid) -> Result<Option<String>> {
        Err(no_catalog())
    }

    fn get_rel_namespace(&self, _relid: Oid) -> Result<Oid> {
        Err(no_catalog())
    }

    fn get_rel_relkind(&self, _relid: Oid) -> Result<Option<char>> {
        Err(no_catalog())
    }

    fn get_rel_relispartition(&self, _relid: Oid) -> Result<bool> {
        Err(no_catalog())
    }

    fn get_rel_persistence(&self, _relid: Oid) -> Result<char> {
        Err(no_catalog())
    }

    fn get_attname(&self, _relid: Oid, _attnum: i16) -> Result<Option<String>> {
        Err(no_catalog())
    }

    fn deparse_trigger_qual(
        &self,
        _relid: Oid,
        _tgqual: &crate::node_tree::NodeTree,
        _pretty: bool,
    ) -> Result<String> {
        Err(no_catalog())
    }

    /// The session has no statistics objects.
    fn statistics_object_exists(&self, _statextid: Oid) -> Result<bool> {
        Ok(false)
    }

    /// The session has no triggers.
    fn trigger(&self, _trigid: Oid) -> Result<Option<TriggerRow>> {
        Ok(None)
    }

    fn relation_is_visible(&self, _relid: Oid) -> Result<bool> {
        Err(no_catalog())
    }

    fn funcname_get_candidates(
        &self,
        _names: &[String],
        _nargs: i32,
        _missing_ok: bool,
    ) -> Result<Vec<FuncCandidate>> {
        Err(no_catalog())
    }

    fn function_is_visible(&self, _funcid: Oid) -> Result<bool> {
        Err(no_catalog())
    }

    fn generate_function_name(&self, _funcid: Oid) -> Result<String> {
        Err(no_catalog())
    }

    fn get_func_name(&self, _funcid: Oid) -> Result<Option<String>> {
        Err(no_catalog())
    }

    fn get_func_namespace(&self, _funcid: Oid) -> Result<Oid> {
        Err(no_catalog())
    }

    fn get_func_signature(&self, _funcid: Oid) -> Result<(Oid, Vec<Oid>)> {
        Err(no_catalog())
    }

    /// The built-in functions only.
    fn proc_description(&self, funcid: Oid) -> Result<Option<ProcDescription>> {
        Ok(Builtins
            .proc_by_oid(funcid)
            .map(|row| ProcDescription::of_row(&row, Builtins.aggregate(funcid))))
    }

    fn get_namespace_oid(&self, _nspname: &str, _missing_ok: bool) -> Result<Oid> {
        Err(no_catalog())
    }

    fn get_role_oid(&self, _rolname: &str, _missing_ok: bool) -> Result<Oid> {
        Err(no_catalog())
    }

    fn get_user_name_from_id(&self, _roleid: Oid) -> Result<Option<String>> {
        Err(no_catalog())
    }

    fn relation_attributes(&self, _relid: Oid) -> Result<Vec<Attribute>> {
        Err(no_catalog())
    }

    fn record_type_attributes(&self, _typmod: i32) -> Option<Arc<[Attribute]>> {
        None
    }
}

/// The error of a lookup in the catalog of a [FixedSession]: SQLSTATE
/// 0A000, because an answer such as "the type does not exist" would be
/// wrong.
fn no_catalog() -> LimboError {
    ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "a lookup in the catalog is not supported without the session of a connection",
    )
}
