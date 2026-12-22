use turso_pg_catalog::{PgOperator, PgProc, PgType, PG_OPERATOR, PG_PROC, PG_TYPE};

use super::generator::Overload;
pub(super) fn oid(name: &str) -> i64 {
    i64::from(pg_type_named(name).oid)
}
pub(super) fn array(element: i64) -> i64 {
    pg_type(element).map_or(0, |row| i64::from(row.typarray))
}
pub(super) fn element(array: i64) -> i64 {
    pg_type(array).map_or(0, |row| i64::from(row.typelem))
}
pub(super) fn collatable(oid: i64) -> bool {
    pg_type(oid).is_some_and(|row| row.typcollation != 0)
}
pub(super) fn aggregate(oid: u32) -> Option<(char, usize)> {
    turso_pg_catalog::PgAggregate::by_aggfnoid(oid)
        .map(|a| (a.aggkind, a.aggnumdirectargs as usize))
}
pub(super) fn overloads() -> Vec<Overload> {
    let mut overloads = Vec::new();
    for row in PG_PROC.iter().filter(|row| is_candidate(row)) {
        overloads.push(Overload {
            oid: row.oid,
            name: row.proname.into(),
            args: row.proargtypes.iter().map(|&t| i64::from(t)).collect(),
            result: i64::from(row.prorettype),
            operator: false,
            variadic: row.provariadic != 0,
            kind: row.prokind,
        });
    }
    for row in PG_OPERATOR.iter().filter(|row| operator_is_candidate(row)) {
        let args = [row.oprleft, row.oprright]
            .into_iter()
            .filter(|&t| t != 0)
            .map(i64::from)
            .collect();
        overloads.push(Overload {
            oid: 0,
            name: row.oprname.into(),
            args,
            result: i64::from(row.oprresult),
            operator: true,
            variadic: false,
            kind: 'f',
        });
    }
    overloads
}
const SIDE_EFFECTS: &[&str] = &[
    "nextval",
    "setval",
    "currval",
    "set_config",
    "lo_import",
    "lo_export",
    "lo_unlink",
    "lo_create",
    "lo_creat",
    "lowrite",
    "lo_put",
    "lo_truncate",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "random_normal",
    "gen_random_uuid",
    "uuidv7",
];

fn is_candidate(row: &PgProc) -> bool {
    row.pronamespace == 11
        && matches!(row.prokind, 'f' | 'a' | 'w')
        && row.provolatile != 'v'
        && !SIDE_EFFECTS.contains(&row.proname)
        && row.pronargs <= 4
}

fn operator_is_candidate(row: &PgOperator) -> bool {
    row.oprnamespace == 11
        && PG_PROC
            .iter()
            .any(|p| p.oid == row.oprcode && p.provolatile != 'v')
}

fn pg_type(oid: i64) -> Option<&'static PgType> {
    PgType::by_oid(u32::try_from(oid).ok()?)
}

fn pg_type_named(name: &str) -> &'static PgType {
    PG_TYPE
        .iter()
        .find(|row| row.typname == name)
        .expect("a built-in type")
}
