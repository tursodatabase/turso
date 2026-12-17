//! The catalog reads of the typer.
//!
//! Each method of [Catalog] is one search of a PostgreSQL system cache
//! (`syscache.c`): a row by its key, or the rows with one name. The typer
//! reads the catalog only through this trait, so that rows which a statement
//! created (functions first, types later) can be served by an implementation
//! that puts them over the built-in rows.
//!
//! The searches of `namespace.c`, which choose among the rows by the search
//! path, are in [crate::typing::namespace]. They are written once, over this trait.

use std::borrow::Cow;

/// The identifier of a catalog row.
pub(crate) type Oid = u32;

/// The system-cache searches that the typer makes. The dialect of the
/// engine holds the typer and is shared between threads, so a catalog is
/// too.
#[turso_macros::delegatable(module = crate::typing::catalog)]
pub(crate) trait Catalog: Send + Sync {
    /// The oid of the schema `name` (NAMESPACENAME).
    fn namespace_by_name(&self, name: &str) -> Option<Oid>;

    /// The name of the schema `oid` (NAMESPACEOID).
    fn namespace_name(&self, oid: Oid) -> Option<Cow<'static, str>>;

    /// The pg_type row `oid` (TYPEOID).
    fn type_by_oid(&self, oid: Oid) -> Option<TypeRow>;

    /// The oid of the pg_type row `name` of schema `namespace`
    /// (TYPENAMENSP).
    fn type_by_name(&self, name: &str, namespace: Oid) -> Option<Oid>;

    /// Whether schema `namespace` has a relation `name` whose row type
    /// PostgreSQL has as the pg_type row `name` of that schema, but this
    /// catalog does not (a table or a view of a user).
    fn relation_lacks_row_type(&self, name: &str, namespace: Oid) -> bool;

    /// The pg_proc row `oid` (PROCOID).
    fn proc_by_oid(&self, oid: Oid) -> Option<ProcRow>;

    /// The pg_proc rows named `name` in every schema (the list search of
    /// PROCNAMEARGSNSP).
    fn procs_by_name(&self, name: &str) -> Vec<ProcRow>;

    /// The pg_operator row `oid` (OPEROID).
    fn operator_by_oid(&self, oid: Oid) -> Option<OperatorRow>;

    /// The pg_operator rows named `name` in every schema (the list search of
    /// OPERNAMENSP).
    fn operators_by_name(&self, name: &str) -> Vec<OperatorRow>;

    /// The pg_cast row from `source` to `target` (CASTSOURCETARGET).
    fn cast(&self, source: Oid, target: Oid) -> Option<CastRow>;

    /// The pg_aggregate row of the function `function` (AGGFNOID).
    fn aggregate(&self, function: Oid) -> Option<AggregateRow>;

    /// The pg_opclass rows of access method `method`, in the order of the
    /// index on (opcmethod, opcname, opcnamespace).
    fn opclasses_of_method(&self, method: Oid) -> Vec<OpclassRow>;

    /// The pg_opclass row `oid` (CLAOID).
    fn opclass_by_oid(&self, oid: Oid) -> Option<OpclassRow>;

    /// The pg_amop row of `family` for these operand types and this strategy
    /// (AMOPSTRATEGY).
    fn amop_by_strategy(
        &self,
        family: Oid,
        left: Oid,
        right: Oid,
        strategy: i16,
    ) -> Option<AmopRow>;

    /// The pg_amop row of `operator` with `purpose` in `family` (AMOPOPID).
    fn amop_by_operator(&self, operator: Oid, purpose: char, family: Oid) -> Option<AmopRow>;

    /// The pg_amop rows of `operator` in every family (the list search of
    /// AMOPOPID).
    fn amops_of_operator(&self, operator: Oid) -> Vec<AmopRow>;

    /// The support function `number` of `family` for these operand types
    /// (pg_amproc.amproc by AMPROCNUM).
    fn amproc(&self, family: Oid, left: Oid, right: Oid, number: i16) -> Option<Oid>;

    /// The pg_range row of the range type `range` (RANGETYPE).
    fn range_by_type(&self, range: Oid) -> Option<RangeRow>;

    /// The pg_range row of the range type whose multirange type is
    /// `multirange` (RANGEMULTIRANGE).
    fn range_by_multirange(&self, multirange: Oid) -> Option<RangeRow>;

    /// The pg_collation row `oid` (COLLOID).
    fn collation_by_oid(&self, oid: Oid) -> Option<CollationRow>;

    /// The pg_collation row `name` of schema `namespace` for `encoding`,
    /// where -1 is the row for every encoding (COLLNAMEENCNSP).
    fn collation_by_name(&self, name: &str, encoding: i32, namespace: Oid) -> Option<CollationRow>;
}

/// The pg_type columns that the typer reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TypeRow {
    pub(crate) oid: Oid,
    pub(crate) typname: Cow<'static, str>,
    pub(crate) typnamespace: Oid,
    pub(crate) typlen: i16,
    pub(crate) typbyval: bool,
    pub(crate) typtype: char,
    pub(crate) typcategory: char,
    pub(crate) typispreferred: bool,
    pub(crate) typisdefined: bool,
    pub(crate) typdelim: char,
    pub(crate) typrelid: Oid,
    pub(crate) typsubscript: Oid,
    pub(crate) typelem: Oid,
    pub(crate) typarray: Oid,
    pub(crate) typinput: Oid,
    pub(crate) typoutput: Oid,
    pub(crate) typreceive: Oid,
    pub(crate) typsend: Oid,
    pub(crate) typmodin: Oid,
    pub(crate) typmodout: Oid,
    pub(crate) typstorage: char,
    pub(crate) typalign: char,
    pub(crate) typnotnull: bool,
    pub(crate) typbasetype: Oid,
    pub(crate) typtypmod: i32,
    pub(crate) typcollation: Oid,
}

/// The pg_proc columns that the typer reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcRow {
    pub(crate) oid: Oid,
    pub(crate) proname: Cow<'static, str>,
    pub(crate) pronamespace: Oid,
    pub(crate) provariadic: Oid,
    pub(crate) prokind: char,
    pub(crate) proleakproof: bool,
    pub(crate) proisstrict: bool,
    pub(crate) proretset: bool,
    pub(crate) provolatile: char,
    pub(crate) pronargdefaults: usize,
    pub(crate) prorettype: Oid,
    /// The types of the input arguments. `pronargs` is its length.
    pub(crate) proargtypes: Cow<'static, [Oid]>,
    pub(crate) proallargtypes: Option<Cow<'static, [Oid]>>,
    /// The mode of each argument of `proallargtypes`: `i` IN, `o` OUT, `b`
    /// INOUT, `v` VARIADIC, `t` TABLE. None when all are IN.
    pub(crate) proargmodes: Option<Cow<'static, [char]>>,
    /// The name of each argument of `proallargtypes`, or of `proargtypes`
    /// when that is None. An argument with no name has the empty name.
    pub(crate) proargnames: Option<Cow<'static, [&'static str]>>,
    /// The default expressions of the last `pronargdefaults` arguments, as
    /// SQL text with a comma between two of them (the form of
    /// `pg_get_expr(proargdefaults, 0)`).
    pub(crate) proargdefaults: Option<Cow<'static, str>>,
}

/// The pg_operator columns that the typer reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OperatorRow {
    pub(super) oid: Oid,
    pub(super) oprname: Cow<'static, str>,
    pub(super) oprnamespace: Oid,
    pub(super) oprkind: char,
    pub(super) oprcanhash: bool,
    pub(super) oprleft: Oid,
    pub(super) oprright: Oid,
    pub(super) oprresult: Oid,
    pub(super) oprcom: Oid,
    pub(super) oprnegate: Oid,
    pub(crate) oprcode: Oid,
}

/// A pg_cast row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CastRow {
    pub(super) oid: Oid,
    pub(crate) castfunc: Oid,
    /// `i` implicit, `a` assignment, `e` explicit.
    pub(super) castcontext: char,
    /// `f` function, `i` input and output functions, `b` binary-coercible.
    pub(crate) castmethod: char,
}

/// The pg_aggregate columns that the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AggregateRow {
    pub(super) aggfnoid: Oid,
    pub(crate) aggkind: char,
    pub(crate) aggnumdirectargs: i16,
    pub(super) aggtransfn: Oid,
    pub(super) aggfinalfn: Oid,
    pub(super) aggtranstype: Oid,
}

/// The pg_opclass columns that the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OpclassRow {
    pub(super) oid: Oid,
    pub(super) opcmethod: Oid,
    pub(super) opcfamily: Oid,
    pub(super) opcintype: Oid,
    pub(super) opcdefault: bool,
}

/// A pg_amop row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AmopRow {
    pub(super) amopfamily: Oid,
    pub(super) amoplefttype: Oid,
    pub(super) amoprighttype: Oid,
    pub(super) amopstrategy: i16,
    pub(super) amoppurpose: char,
    pub(super) amopopr: Oid,
    pub(super) amopmethod: Oid,
}

/// The pg_range columns that the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RangeRow {
    pub(super) rngtypid: Oid,
    pub(super) rngsubtype: Oid,
    pub(super) rngmultitypid: Oid,
}

/// The pg_collation columns that the typer reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CollationRow {
    pub(super) oid: Oid,
    pub(super) collname: Cow<'static, str>,
    pub(super) collnamespace: Oid,
    pub(super) collprovider: char,
    pub(super) collencoding: i32,
}
