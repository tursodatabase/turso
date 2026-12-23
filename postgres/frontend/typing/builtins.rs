//! [Catalog] over the built-in rows of the PostgreSQL 18 catalogs.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::LazyLock;

use turso_pg_catalog::{
    PgAggregate, PgAmop, PgCast, PgCollation, PgNamespace, PgOpclass, PgOperator, PgProc, PgRange,
    PgType, PG_AMOP, PG_AMPROC, PG_CAST, PG_COLLATION, PG_NAMESPACE, PG_OPERATOR, PG_PROC, PG_TYPE,
};

use crate::typing::catalog::{
    AggregateRow, AmopRow, CastRow, Catalog, CollationRow, Oid, OpclassRow, OperatorRow, ProcRow,
    RangeRow, TypeRow,
};

/// The built-in rows of the PostgreSQL 18 catalogs.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Builtins;

impl Catalog for Builtins {
    // The engine stores no built-in relation as a table of its own.
    fn reltype_of_stored_table(&self, _table: &turso_ast::StoredTable) -> Option<Oid> {
        None
    }

    fn namespace_by_name(&self, name: &str) -> Option<Oid> {
        PG_NAMESPACE
            .iter()
            .find(|row| row.nspname == name)
            .map(|row| row.oid)
    }

    fn namespace_name(&self, oid: Oid) -> Option<Cow<'static, str>> {
        PgNamespace::by_oid(oid).map(|row| Cow::Borrowed(row.nspname))
    }

    fn type_by_oid(&self, oid: Oid) -> Option<TypeRow> {
        PgType::by_oid(oid).map(type_row)
    }

    fn type_by_name(&self, name: &str, namespace: Oid) -> Option<Oid> {
        INDEXES.types_by_name.get(&(name, namespace)).copied()
    }

    fn proc_by_oid(&self, oid: Oid) -> Option<ProcRow> {
        PgProc::by_oid(oid).map(proc_row)
    }

    fn procs_by_name(&self, name: &str) -> Vec<ProcRow> {
        match INDEXES.procs_by_name.get(name) {
            Some(rows) => rows.iter().map(|row| proc_row(row)).collect(),
            None => Vec::new(),
        }
    }

    fn operator_by_oid(&self, oid: Oid) -> Option<OperatorRow> {
        PgOperator::by_oid(oid).map(operator_row)
    }

    fn operators_by_name(&self, name: &str) -> Vec<OperatorRow> {
        match INDEXES.operators_by_name.get(name) {
            Some(rows) => rows.iter().map(|row| operator_row(row)).collect(),
            None => Vec::new(),
        }
    }

    fn cast(&self, source: Oid, target: Oid) -> Option<CastRow> {
        INDEXES.casts.get(&(source, target)).map(|row| CastRow {
            oid: row.oid,
            castfunc: row.castfunc,
            castcontext: row.castcontext,
            castmethod: row.castmethod,
        })
    }

    fn aggregate(&self, function: Oid) -> Option<AggregateRow> {
        PgAggregate::by_aggfnoid(function).map(|row| AggregateRow {
            aggfnoid: row.aggfnoid,
            aggkind: row.aggkind,
            aggnumdirectargs: row.aggnumdirectargs,
            aggtransfn: row.aggtransfn,
            aggfinalfn: row.aggfinalfn,
            aggtranstype: row.aggtranstype,
        })
    }

    fn opclass_by_oid(&self, oid: Oid) -> Option<OpclassRow> {
        PgOpclass::by_oid(oid).map(opclass_row)
    }

    fn amop_by_strategy(
        &self,
        family: Oid,
        left: Oid,
        right: Oid,
        strategy: i16,
    ) -> Option<AmopRow> {
        INDEXES
            .amops_by_strategy
            .get(&(family, left, right, strategy))
            .map(|row| amop_row(row))
    }

    fn amop_by_operator(&self, operator: Oid, purpose: char, family: Oid) -> Option<AmopRow> {
        INDEXES
            .amops_by_operator
            .get(&operator)?
            .iter()
            .find(|row| row.amoppurpose == purpose && row.amopfamily == family)
            .map(|row| amop_row(row))
    }

    fn amops_of_operator(&self, operator: Oid) -> Vec<AmopRow> {
        match INDEXES.amops_by_operator.get(&operator) {
            Some(rows) => rows.iter().map(|row| amop_row(row)).collect(),
            None => Vec::new(),
        }
    }

    fn amproc(&self, family: Oid, left: Oid, right: Oid, number: i16) -> Option<Oid> {
        INDEXES.amprocs.get(&(family, left, right, number)).copied()
    }

    fn amprocs_of_left_type(&self, family: Oid, left: Oid, number: i16) -> Vec<(Oid, Oid)> {
        PG_AMPROC
            .iter()
            .filter(|row| {
                row.amprocfamily == family && row.amproclefttype == left && row.amprocnum == number
            })
            .map(|row| (row.amprocrighttype, row.amproc))
            .collect()
    }

    fn range_by_type(&self, range: Oid) -> Option<RangeRow> {
        PgRange::by_rngtypid(range).map(range_row)
    }

    fn collation_by_oid(&self, oid: Oid) -> Option<CollationRow> {
        PgCollation::by_oid(oid).map(collation_row)
    }

    fn collation_by_name(&self, name: &str, encoding: i32, namespace: Oid) -> Option<CollationRow> {
        INDEXES
            .collations_by_name
            .get(&(name, encoding, namespace))
            .map(|row| collation_row(row))
    }
}

/// The typer's row of the pg_type row `row`, which is a built-in row or a row
/// that a statement stored.
pub(crate) fn type_row<S: Clone + Into<Cow<'static, str>>>(row: &PgType<S>) -> TypeRow {
    TypeRow {
        oid: row.oid,
        typname: row.typname.clone().into(),
        typnamespace: row.typnamespace,
        typlen: row.typlen,
        typbyval: row.typbyval,
        typtype: row.typtype,
        typcategory: row.typcategory,
        typispreferred: row.typispreferred,
        typisdefined: row.typisdefined,
        typdelim: row.typdelim,
        typrelid: row.typrelid,
        typsubscript: row.typsubscript,
        typelem: row.typelem,
        typarray: row.typarray,
        typinput: row.typinput,
        typoutput: row.typoutput,
        typreceive: row.typreceive,
        typsend: row.typsend,
        typmodin: row.typmodin,
        typmodout: row.typmodout,
        typstorage: row.typstorage,
        typalign: row.typalign,
        typnotnull: row.typnotnull,
        typbasetype: row.typbasetype,
        typtypmod: row.typtypmod,
        typcollation: row.typcollation,
    }
}

fn proc_row(row: &'static PgProc) -> ProcRow {
    let default_count =
        usize::try_from(row.pronargdefaults).expect("a count in pg_proc is not negative");
    ProcRow {
        oid: row.oid,
        proname: Cow::Borrowed(row.proname),
        pronamespace: row.pronamespace,
        provariadic: row.provariadic,
        prokind: row.prokind,
        proleakproof: row.proleakproof,
        proisstrict: row.proisstrict,
        proretset: row.proretset,
        provolatile: row.provolatile,
        pronargdefaults: default_count,
        prorettype: row.prorettype,
        proargtypes: Cow::Borrowed(row.proargtypes),
        proallargtypes: row.proallargtypes.map(Cow::Borrowed),
        proargmodes: row.proargmodes.map(Cow::Borrowed),
        proargnames: row
            .proargnames
            .map(|names| names.iter().copied().map(Cow::Borrowed).collect()),
        proargdefaults: row.proargdefaults.map(Cow::Borrowed),
    }
}

fn operator_row(row: &'static PgOperator) -> OperatorRow {
    OperatorRow {
        oid: row.oid,
        oprname: Cow::Borrowed(row.oprname),
        oprnamespace: row.oprnamespace,
        oprkind: row.oprkind,
        oprcanhash: row.oprcanhash,
        oprleft: row.oprleft,
        oprright: row.oprright,
        oprresult: row.oprresult,
        oprcom: row.oprcom,
        oprnegate: row.oprnegate,
        oprcode: row.oprcode,
    }
}

fn opclass_row(row: &'static PgOpclass) -> OpclassRow {
    OpclassRow {
        oid: row.oid,
        opcmethod: row.opcmethod,
        opcfamily: row.opcfamily,
        opcintype: row.opcintype,
        opcdefault: row.opcdefault,
    }
}

fn amop_row(row: &'static PgAmop) -> AmopRow {
    AmopRow {
        amopfamily: row.amopfamily,
        amoplefttype: row.amoplefttype,
        amoprighttype: row.amoprighttype,
        amopstrategy: row.amopstrategy,
        amoppurpose: row.amoppurpose,
        amopopr: row.amopopr,
        amopmethod: row.amopmethod,
    }
}

fn range_row(row: &'static PgRange) -> RangeRow {
    RangeRow {
        rngtypid: row.rngtypid,
        rngsubtype: row.rngsubtype,
        rngmultitypid: row.rngmultitypid,
    }
}

fn collation_row(row: &'static PgCollation) -> CollationRow {
    CollationRow {
        oid: row.oid,
        collname: Cow::Borrowed(row.collname),
        collnamespace: row.collnamespace,
        collprovider: row.collprovider,
        collencoding: row.collencoding,
    }
}

/// The built-in rows by the keys of PostgreSQL's system caches.
struct Indexes {
    types_by_name: HashMap<(&'static str, Oid), Oid>,
    procs_by_name: HashMap<&'static str, Vec<&'static PgProc>>,
    operators_by_name: HashMap<&'static str, Vec<&'static PgOperator>>,
    casts: HashMap<(Oid, Oid), &'static PgCast>,
    amops_by_strategy: HashMap<(Oid, Oid, Oid, i16), &'static PgAmop>,
    amops_by_operator: HashMap<Oid, Vec<&'static PgAmop>>,
    amprocs: HashMap<(Oid, Oid, Oid, i16), Oid>,
    collations_by_name: HashMap<(&'static str, i32, Oid), &'static PgCollation>,
}

static INDEXES: LazyLock<Indexes> = LazyLock::new(|| {
    let mut procs_by_name: HashMap<&'static str, Vec<&'static PgProc>> = HashMap::new();
    for row in &PG_PROC {
        procs_by_name.entry(row.proname).or_default().push(row);
    }
    let mut operators_by_name: HashMap<&'static str, Vec<&'static PgOperator>> = HashMap::new();
    for row in &PG_OPERATOR {
        operators_by_name.entry(row.oprname).or_default().push(row);
    }
    let mut amops_by_operator: HashMap<Oid, Vec<&'static PgAmop>> = HashMap::new();
    for row in &PG_AMOP {
        amops_by_operator.entry(row.amopopr).or_default().push(row);
    }
    Indexes {
        types_by_name: PG_TYPE
            .iter()
            .map(|row| ((row.typname, row.typnamespace), row.oid))
            .collect(),
        procs_by_name,
        operators_by_name,
        casts: PG_CAST
            .iter()
            .map(|row| ((row.castsource, row.casttarget), row))
            .collect(),
        amops_by_strategy: PG_AMOP
            .iter()
            .map(|row| {
                (
                    (
                        row.amopfamily,
                        row.amoplefttype,
                        row.amoprighttype,
                        row.amopstrategy,
                    ),
                    row,
                )
            })
            .collect(),
        amops_by_operator,
        amprocs: PG_AMPROC
            .iter()
            .map(|row| {
                (
                    (
                        row.amprocfamily,
                        row.amproclefttype,
                        row.amprocrighttype,
                        row.amprocnum,
                    ),
                    row.amproc,
                )
            })
            .collect(),
        collations_by_name: PG_COLLATION
            .iter()
            .map(|row| ((row.collname, row.collencoding, row.collnamespace), row))
            .collect(),
    }
});
