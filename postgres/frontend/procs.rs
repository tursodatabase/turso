//! The functions of PostgreSQL's `pg_proc` that the frontend has.
//!
//! A function works in one of two ways. The resolver chooses the row of
//! `pg_proc` of each call, and the frontend runs the function named by the
//! `prosrc` of that row (`RESOLVED_SOURCES`). This is how every function
//! must work. The other way is a function that is found by its name, and
//! whose arguments are cast by rules of `function_choice.rs` that guess what
//! PostgreSQL would choose (`LEGACY_FUNCTIONS`). These functions are waiting
//! to be moved to the first way, and no function is added to them.
//!
//! To add a function, add its rows of `pg_proc` to `PROCS`, implement the
//! `prosrc` of each row, and add each to `RESOLVED_SOURCES`.

use std::collections::HashMap;
use std::sync::LazyLock;

/// A row of `pg_proc`. A type is the `oid` of its `pg_type` row.
pub(crate) struct Proc {
    pub oid: i64,
    pub name: &'static str,
    pub kind: &'static str,
    pub leakproof: bool,
    pub strict: bool,
    pub returns_set: bool,
    pub volatility: &'static str,
    pub parallel: &'static str,
    pub cost: f64,
    pub rows: f64,
    pub variadic_type: i64,
    pub arg_types: &'static [i64],
    pub result: i64,
    pub source: &'static str,
}

macro_rules! procs {
    ($((
        $oid:literal, $name:literal, $kind:literal, $leakproof:literal, $strict:literal,
        $returns_set:literal, $volatility:literal, $parallel:literal, $cost:literal,
        $rows:literal, $variadic_type:literal, $arg_types:expr, $result:literal,
        $source:literal
    ),)*) => {
        &[$(Proc {
            oid: $oid,
            name: $name,
            kind: $kind,
            leakproof: $leakproof,
            strict: $strict,
            returns_set: $returns_set,
            volatility: $volatility,
            parallel: $parallel,
            cost: $cost,
            rows: $rows,
            variadic_type: $variadic_type,
            arg_types: $arg_types,
            result: $result,
            source: $source,
        }),*]
    };
}

/// The rows as PostgreSQL 18 has them: oid, proname, prokind, proleakproof,
/// proisstrict, proretset, provolatile, proparallel, procost, prorows,
/// provariadic, proargtypes and prorettype.
#[rustfmt::skip]
pub(crate) const PROCS: &[Proc] = procs![
    (377, "cash_cmp", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 23, "cash_cmp"),
    (384, "array_to_string", "f", false, false, false, "s", "s", 1.0, 0.0, 0, &[2277, 25, 25], 25, "array_to_text_null"),
    (395, "array_to_string", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[2277, 25], 25, "array_to_text"),
    (598, "abbrev", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 25, "inet_abbrev"),
    (599, "abbrev", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[650], 25, "cidr_abbrev"),
    (605, "set_masklen", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 23], 869, "inet_set_masklen"),
    (635, "set_masklen", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[650, 23], 650, "cidr_set_masklen"),
    (683, "network", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 650, "network_network"),
    (696, "netmask", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 869, "network_netmask"),
    (668, "bpchar", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1042, 23, 16], 1042, "bpchar"),
    (669, "varchar", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1043, 23, 16], 1043, "varchar"),
    (697, "masklen", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 23, "network_masklen"),
    (698, "broadcast", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 869, "network_broadcast"),
    (699, "host", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 25, "network_host"),
    (711, "family", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 23, "network_family"),
    (730, "text", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 25, "network_show"),
    (846, "cash_mul_flt4", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 700], 790, "cash_mul_flt4"),
    (847, "cash_div_flt4", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 700], 790, "cash_div_flt4"),
    (848, "flt4_mul_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[700, 790], 790, "flt4_mul_cash"),
    (862, "int4_mul_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[23, 790], 790, "int4_mul_cash"),
    (863, "int2_mul_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[21, 790], 790, "int2_mul_cash"),
    (864, "cash_mul_int4", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 23], 790, "cash_mul_int4"),
    (865, "cash_div_int4", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 23], 790, "cash_div_int4"),
    (866, "cash_mul_int2", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 21], 790, "cash_mul_int2"),
    (867, "cash_div_int2", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 21], 790, "cash_div_int2"),
    (870, "lower", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25], 25, "lower"),
    (871, "upper", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25], 25, "upper"),
    (877, "substr", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 23, 23], 25, "text_substr"),
    (883, "substr", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 23], 25, "text_substr_no_len"),
    (888, "cash_eq", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_eq"),
    (889, "cash_ne", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_ne"),
    (890, "cash_lt", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_lt"),
    (891, "cash_le", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_le"),
    (892, "cash_gt", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_gt"),
    (893, "cash_ge", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 16, "cash_ge"),
    (894, "cash_pl", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 790, "cash_pl"),
    (895, "cash_mi", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 790, "cash_mi"),
    (896, "cash_mul_flt8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 701], 790, "cash_mul_flt8"),
    (897, "cash_div_flt8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 701], 790, "cash_div_flt8"),
    (898, "cashlarger", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 790, "cashlarger"),
    (899, "cashsmaller", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 790, "cashsmaller"),
    (919, "flt8_mul_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[701, 790], 790, "flt8_mul_cash"),
    (927, "network_sub", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "network_sub"),
    (928, "network_subeq", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "network_subeq"),
    (929, "network_sup", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "network_sup"),
    (930, "network_supeq", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "network_supeq"),
    (1026, "timezone", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1184], 1114, "timestamptz_izone"),
    (935, "cash_words", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790], 25, "cash_words"),
    (1081, "format_type", "f", false, false, false, "s", "s", 1.0, 0.0, 0, &[26, 23], 25, "format_type"),
    (1158, "to_timestamp", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[701], 1184, "float8_timestamptz"),
    (1159, "timezone", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1184], 1114, "timestamptz_zone"),
    (1168, "interval_um", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186], 1186, "interval_um"),
    (1169, "interval_pl", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1186], 1186, "interval_pl"),
    (1170, "interval_mi", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1186], 1186, "interval_mi"),
    (1171, "date_part", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 1184], 701, "timestamptz_part"),
    (1172, "date_part", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1186], 701, "interval_part"),
    (1188, "timestamptz_mi", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1184, 1184], 1186, "timestamptz_mi"),
    (1189, "timestamptz_pl_interval", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1184, 1186], 1184, "timestamptz_pl_interval"),
    (1190, "timestamptz_mi_interval", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1184, 1186], 1184, "timestamptz_mi_interval"),
    (1217, "date_trunc", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 1184], 1184, "timestamptz_trunc"),
    (1218, "date_trunc", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1186], 1186, "interval_trunc"),
    (1273, "date_part", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1266], 701, "timetz_part"),
    (1282, "quote_ident", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25], 25, "quote_ident"),
    (1284, "date_trunc", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1184, 25], 1184, "timestamptz_trunc_zone"),
    (1299, "now", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[], 1184, "now"),
    (1317, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25], 23, "textlen"),
    (1318, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1042], 23, "bpcharlen"),
    (1326, "interval_div", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 701], 1186, "interval_div"),
    (1362, "hostmask", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 869, "network_hostmask"),
    (1373, "isfinite", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1082], 16, "date_finite"),
    (1384, "date_part", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1082], 701, "date_part_date"),
    (1385, "date_part", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1083], 701, "time_part"),
    (1387, "pg_get_constraintdef", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26], 25, "pg_get_constraintdef"),
    (1389, "isfinite", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1184], 16, "timestamp_finite"),
    (1390, "isfinite", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186], 16, "interval_finite"),
    (1394, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[700], 700, "float4abs"),
    (1395, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "float8abs"),
    (1396, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[20], 20, "int8abs"),
    (1397, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[23], 23, "int4abs"),
    (1398, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[21], 21, "int2abs"),
    (1530, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[601], 701, "lseg_length"),
    (1531, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[602], 701, "path_length"),
    (1598, "random", "f", false, true, false, "v", "r", 1.0, 0.0, 0, &[], 701, "drandom"),
    (1618, "interval_mul", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 701], 1186, "interval_mul"),
    (1624, "mul_d_interval", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[701, 1186], 1186, "mul_d_interval"),
    (1643, "pg_get_indexdef", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26], 25, "pg_get_indexdef"),
    (1681, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1560], 23, "bitlength"),
    (1703, "numeric", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1700, 23], 1700, "numeric"),
    (1705, "abs", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "numeric_abs"),
    (1713, "length", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[17, 19], 23, "length_in_encoding"),
    (1715, "cidr", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 650, "inet_to_cidr"),
    (1740, "numeric", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[23], 1700, "int4_numeric"),
    (1742, "numeric", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[700], 1700, "float4_numeric"),
    (1743, "numeric", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[701], 1700, "float8_numeric"),
    (1768, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1186, 25], 25, "interval_to_char"),
    (1770, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1184, 25], 25, "timestamptz_to_char"),
    (1772, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1700, 25], 25, "numeric_to_char"),
    (1773, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[23, 25], 25, "int4_to_char"),
    (1774, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[20, 25], 25, "int8_to_char"),
    (1775, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[700, 25], 25, "float4_to_char"),
    (1776, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[701, 25], 25, "float8_to_char"),
    (1778, "to_timestamp", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 25], 1184, "to_timestamp"),
    (1781, "numeric", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[20], 1700, "int8_numeric"),
    (1782, "numeric", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[21], 1700, "int2_numeric"),
    (2005, "bytealike", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17, 17], 16, "bytealike"),
    (2006, "byteanlike", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17, 17], 16, "byteanlike"),
    (2010, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17], 23, "byteaoctetlen"),
    (2011, "byteacat", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17, 17], 17, "byteacat"),
    (2020, "date_trunc", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1114], 1114, "timestamp_trunc"),
    (2021, "date_part", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1114], 701, "timestamp_part"),
    (2031, "timestamp_mi", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1114, 1114], 1186, "timestamp_mi"),
    (2032, "timestamp_pl_interval", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1114, 1186], 1114, "timestamp_pl_interval"),
    (2033, "timestamp_mi_interval", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1114, 1186], 1114, "timestamp_mi_interval"),
    (2037, "timezone", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 1266], 1266, "timetz_zone"),
    (2038, "timezone", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1266], 1266, "timetz_izone"),
    (2048, "isfinite", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1114], 16, "timestamp_finite"),
    (2049, "to_char", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1114, 25], 25, "timestamp_to_char"),
    (2069, "timezone", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1114], 1184, "timestamp_zone"),
    (2070, "timezone", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1114], 1184, "timestamp_izone"),
    (2071, "date_pl_interval", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1082, 1186], 1114, "date_pl_interval"),
    (2072, "date_mi_interval", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1082, 1186], 1114, "date_mi_interval"),
    (2085, "substr", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17, 23, 23], 17, "bytea_substr"),
    (2086, "substr", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17, 23], 17, "bytea_substr_no_len"),
    (2100, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[20], 1700, "aggregate_dummy"),
    (2101, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[23], 1700, "aggregate_dummy"),
    (2102, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[21], 1700, "aggregate_dummy"),
    (2103, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "aggregate_dummy"),
    (2104, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[700], 701, "aggregate_dummy"),
    (2105, "avg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "aggregate_dummy"),
    (2107, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[20], 1700, "aggregate_dummy"),
    (2108, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[23], 20, "aggregate_dummy"),
    (2109, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[21], 20, "aggregate_dummy"),
    (2110, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[700], 700, "aggregate_dummy"),
    (2111, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "aggregate_dummy"),
    (2112, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[790], 790, "aggregate_dummy"),
    (2114, "sum", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "aggregate_dummy"),
    (2115, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[20], 20, "aggregate_dummy"),
    (2116, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[23], 23, "aggregate_dummy"),
    (2117, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[21], 21, "aggregate_dummy"),
    (2118, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[26], 26, "aggregate_dummy"),
    (2119, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[700], 700, "aggregate_dummy"),
    (2120, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "aggregate_dummy"),
    (2122, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1082], 1082, "aggregate_dummy"),
    (2125, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[790], 790, "aggregate_dummy"),
    (2126, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1114], 1114, "aggregate_dummy"),
    (2127, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1184], 1184, "aggregate_dummy"),
    (2129, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[25], 25, "aggregate_dummy"),
    (2130, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "aggregate_dummy"),
    (2131, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[20], 20, "aggregate_dummy"),
    (2132, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[23], 23, "aggregate_dummy"),
    (2133, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[21], 21, "aggregate_dummy"),
    (2134, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[26], 26, "aggregate_dummy"),
    (2135, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[700], 700, "aggregate_dummy"),
    (2136, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "aggregate_dummy"),
    (2138, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1082], 1082, "aggregate_dummy"),
    (2141, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[790], 790, "aggregate_dummy"),
    (2142, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1114], 1114, "aggregate_dummy"),
    (2143, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1184], 1184, "aggregate_dummy"),
    (2145, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[25], 25, "aggregate_dummy"),
    (2146, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "aggregate_dummy"),
    (2147, "count", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[2276], 20, "aggregate_dummy"),
    (2154, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[20], 1700, "aggregate_dummy"),
    (2155, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[23], 1700, "aggregate_dummy"),
    (2156, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[21], 1700, "aggregate_dummy"),
    (2157, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[700], 701, "aggregate_dummy"),
    (2158, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[701], 701, "aggregate_dummy"),
    (2159, "stddev", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[1700], 1700, "aggregate_dummy"),
    (2268, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[19, 25, 25], 16, "has_schema_privilege_name_name"),
    (2269, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[19, 26, 25], 16, "has_schema_privilege_name_id"),
    (2270, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26, 25, 25], 16, "has_schema_privilege_id_name"),
    (2271, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26, 26, 25], 16, "has_schema_privilege_id_id"),
    (2272, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 25], 16, "has_schema_privilege_name"),
    (2273, "has_schema_privilege", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26, 25], 16, "has_schema_privilege_id"),
    (2493, "cash_send", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790], 17, "cash_send"),
    (2507, "pg_get_indexdef", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26, 23, 16], 25, "pg_get_indexdef_ext"),
    (2508, "pg_get_constraintdef", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[26, 16], 25, "pg_get_constraintdef_ext"),
    (2546, "interval_pl_date", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1082], 1114, "interval_pl_date"),
    (2548, "interval_pl_timestamp", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[1186, 1114], 1114, "interval_pl_timestamp"),
    (2549, "interval_pl_timestamptz", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1186, 1184], 1184, "interval_pl_timestamptz"),
    (2627, "inetnot", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869], 869, "inetnot"),
    (2628, "inetand", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 869, "inetand"),
    (2629, "inetor", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 869, "inetor"),
    (2630, "inetpl", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 20], 869, "inetpl"),
    (2631, "int8pl_inet", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[20, 869], 869, ""),
    (2632, "inetmi_int8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 20], 869, "inetmi_int8"),
    (2633, "inetmi", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 20, "inetmi"),
    (2803, "count", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[], 20, "aggregate_dummy"),
    (3058, "concat", "f", false, false, false, "s", "s", 1.0, 0.0, 2276, &[2276], 25, "text_concat"),
    (3059, "concat_ws", "f", false, false, false, "s", "s", 1.0, 0.0, 2276, &[25, 2276], 25, "text_concat_ws"),
    (3179, "cardinality", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[2277], 23, "array_cardinality"),
    (3344, "cash_mul_int8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 20], 790, "cash_mul_int8"),
    (3345, "cash_div_int8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 20], 790, "cash_div_int8"),
    (3399, "int8_mul_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[20, 790], 790, "int8_mul_cash"),
    (3449, "numeric", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[3802], 1700, "jsonb_numeric"),
    (3425, "pg_partition_ancestors", "f", false, true, true, "v", "s", 1.0, 10.0, 0, &[2205], 2205, "pg_partition_ancestors"),
    (3461, "make_timestamp", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[23, 23, 23, 23, 23, 701], 1114, "make_timestamp"),
    (3462, "make_timestamptz", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[23, 23, 23, 23, 23, 701], 1184, "make_timestamptz"),
    (3463, "make_timestamptz", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[23, 23, 23, 23, 23, 701, 25], 1184, "make_timestamptz_at_timezone"),
    (3538, "string_agg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[25, 25], 25, "aggregate_dummy"),
    (3539, "format", "f", false, false, false, "s", "s", 1.0, 0.0, 2276, &[25, 2276], 25, "text_format"),
    (3540, "format", "f", false, false, false, "s", "s", 1.0, 0.0, 0, &[25], 25, "text_format_nv"),
    (3545, "string_agg", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[17, 17], 17, "aggregate_dummy"),
    (3551, "network_overlap", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "network_overlap"),
    (3711, "length", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[3614], 23, "tsvector_length"),
    (3810, "pg_is_in_recovery", "f", false, true, false, "v", "s", 1.0, 0.0, 0, &[], 16, "pg_is_in_recovery"),
    (3811, "money", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[23], 790, "int4_cash"),
    (3812, "money", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[20], 790, "int8_cash"),
    (3822, "cash_div_cash", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[790, 790], 701, "cash_div_cash"),
    (3823, "numeric", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[790], 1700, "cash_numeric"),
    (3824, "money", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1700], 790, "numeric_cash"),
    (3848, "lower", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[3831], 2283, "range_lower"),
    (3849, "upper", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[3831], 2283, "range_upper"),
    (4063, "inet_merge", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 650, "inet_merge"),
    (4071, "inet_same_family", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[869, 869], 16, "inet_same_family"),
    (4235, "lower", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[4537], 2283, "multirange_lower"),
    (4236, "upper", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[4537], 2283, "multirange_upper"),
    (6199, "extract", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1082], 1700, "extract_date"),
    (6200, "extract", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1083], 1700, "extract_time"),
    (6201, "extract", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1266], 1700, "extract_timetz"),
    (6202, "extract", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1114], 1700, "extract_timestamp"),
    (6203, "extract", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[25, 1184], 1700, "extract_timestamptz"),
    (6204, "extract", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[25, 1186], 1700, "extract_interval"),
    (6334, "timezone", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1184], 1114, "timestamptz_at_local"),
    (6335, "timezone", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1114], 1184, "timestamp_at_local"),
    (6336, "timezone", "f", false, true, false, "s", "s", 1.0, 0.0, 0, &[1266], 1266, "timetz_at_local"),
    (6367, "bytea", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[21], 17, "int2_bytea"),
    (6368, "bytea", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[23], 17, "int4_bytea"),
    (6369, "bytea", "f", true, true, false, "i", "s", 1.0, 0.0, 0, &[20], 17, "int8_bytea"),
    (6370, "int2", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17], 21, "bytea_int2"),
    (6371, "int4", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17], 23, "bytea_int4"),
    (6372, "int8", "f", false, true, false, "i", "s", 1.0, 0.0, 0, &[17], 20, "bytea_int8"),
    (6395, "max", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[17], 17, "aggregate_dummy"),
    (6396, "min", "a", false, false, false, "i", "s", 1.0, 0.0, 0, &[17], 17, "aggregate_dummy"),
];

/// The `prosrc` of the functions that the frontend implements itself, where
/// the SQLite function of the same name differs from PostgreSQL's. The
/// others run the SQLite functions of core.
const NATIVE_SOURCES: &[&str] = &[
    "drandom",
    "text_concat",
    "text_concat_ws",
    "text_format",
    "text_format_nv",
    "array_to_text",
    "array_to_text_null",
];

/// The `prosrc` of the functions that the frontend implements under that
/// name, and that the resolver chooses the row of.
const RESOLVED_SOURCES: &[&str] = &[
    "timestamp_trunc",
    "timestamptz_trunc",
    "timestamptz_trunc_zone",
    "interval_trunc",
    "timestamptz_at_local",
    "timestamp_at_local",
    "timetz_at_local",
    "timestamp_zone",
    "timestamptz_zone",
    "timestamp_izone",
    "timestamptz_izone",
    "timetz_zone",
    "timetz_izone",
    "date_finite",
    "timestamp_finite",
    "interval_finite",
    "make_timestamp",
    "make_timestamptz",
    "make_timestamptz_at_timezone",
    "timestamptz_part",
    "interval_part",
    "timetz_part",
    "date_part_date",
    "time_part",
    "timestamp_part",
    "extract_date",
    "extract_time",
    "extract_timetz",
    "extract_timestamp",
    "extract_timestamptz",
    "extract_interval",
    "interval_um",
    "interval_pl",
    "interval_mi",
    "timestamptz_mi",
    "timestamptz_pl_interval",
    "timestamptz_mi_interval",
    "interval_div",
    "interval_mul",
    "mul_d_interval",
    "timestamp_mi",
    "timestamp_pl_interval",
    "timestamp_mi_interval",
    "date_pl_interval",
    "date_mi_interval",
    "interval_pl_date",
    "interval_pl_timestamp",
    "interval_pl_timestamptz",
    "float8_timestamptz",
    "to_timestamp",
    "interval_to_char",
    "timestamptz_to_char",
    "numeric_to_char",
    "int4_to_char",
    "int8_to_char",
    "float4_to_char",
    "float8_to_char",
    "timestamp_to_char",
    "has_schema_privilege_name_name",
    "has_schema_privilege_name_id",
    "has_schema_privilege_id_name",
    "has_schema_privilege_id_id",
    "has_schema_privilege_name",
    "has_schema_privilege_id",
    "pg_get_indexdef",
    "pg_get_indexdef_ext",
    "int4_numeric",
    "float4_numeric",
    "float8_numeric",
    "int8_numeric",
    "int2_numeric",
    "jsonb_numeric",
    "numeric",
];

/// FIXME(pg-proc-only): Do not use this list. A function must not run by its
/// name: it runs the function of the `prosrc` of a row of `pg_proc`.
/// The functions that are found by their name and not by a row of `pg_proc`.
/// Registering a function that is not in this list, and is not resolved, fails.
/// Do not add a function: resolve it. Remove a function when it is resolved.
pub(crate) const LEGACY_FUNCTIONS: &[&str] = &[
    "acldefault",
    "age",
    "array_to_json",
    "array_to_string",
    "booleq",
    "boolne",
    "bpchar",
    "byteacat",
    "bytealike",
    "byteanlike",
    "cidr_abbrev",
    "cidr_set_masklen",
    "clock_timestamp",
    "concat",
    "concat_ws",
    "current_database",
    "current_schema",
    "current_schemas",
    "current_setting",
    "current_user",
    "format",
    "format_type",
    "gen_random_uuid",
    "inet_abbrev",
    "inet_merge",
    "inet_same_family",
    "inet_set_masklen",
    "inet_to_cidr",
    "inetand",
    "inetmi",
    "inetmi_int8",
    "inetnot",
    "inetor",
    "inetpl",
    "int8_out_of_range",
    "int8pl_inet",
    "json_strip_nulls",
    "jsonb_contains",
    "jsonb_delete",
    "jsonb_exists",
    "jsonb_exists_all",
    "jsonb_exists_any",
    "jsonb_extract_path",
    "jsonb_extract_path_op",
    "jsonb_extract_path_text",
    "jsonb_extract_path_text_op",
    "jsonb_field",
    "jsonb_field_text",
    "like_escape",
    "network_broadcast",
    "network_family",
    "network_host",
    "network_hostmask",
    "network_masklen",
    "network_netmask",
    "network_network",
    "network_overlap",
    "network_show",
    "network_sub",
    "network_subeq",
    "network_sup",
    "network_supeq",
    "now",
    "pg_backend_pid",
    "pg_cast",
    "pg_encoding_to_char",
    "pg_function_is_visible",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_function_arguments",
    "pg_get_function_result",
    "pg_get_statisticsobjdef_columns",
    "pg_get_triggerdef",
    "pg_get_userbyid",
    "pg_input_is_valid",
    "pg_is_in_recovery",
    "pg_limit_value",
    "pg_lock_access_share",
    "pg_relation_is_publishable",
    "pg_table_is_visible",
    "pg_type_is_visible",
    "quote_ident",
    "quote_literal",
    "random",
    "row_to_json",
    "session_user",
    "set_config",
    "similar_to_escape",
    "statement_timestamp",
    "textlike",
    "to_json",
    "to_jsonb",
    "transaction_timestamp",
    "varchar",
    "version",
    "~~*",
];

/// Whether a function of this name may be registered: it is resolved, or it is
/// one of the legacy functions.
pub(crate) fn may_register(name: &str) -> bool {
    RESOLVED_SOURCES.contains(&name) || is_resolved(name) || LEGACY_FUNCTIONS.contains(&name)
}

/// The `prosrc` of the resolved rows that the frontend does not implement.
pub(crate) const UNIMPLEMENTED_SOURCES: &[&str] = &[
    "timestamptz_at_local",
    "timestamp_at_local",
    "timetz_at_local",
    "timestamp_izone",
    "timestamptz_izone",
    "timetz_zone",
    "timetz_izone",
    "make_timestamptz_at_timezone",
    "time_part",
    "timetz_part",
    "extract_time",
    "extract_timetz",
    "to_timestamp",
];

/// The rows of `PROCS` by each key that the frontend looks them up by.
struct ProcIndex {
    by_oid: HashMap<i64, &'static Proc>,
    by_name: HashMap<&'static str, Vec<&'static Proc>>,
    by_source: HashMap<&'static str, Vec<&'static Proc>>,
}

static INDEX: LazyLock<ProcIndex> = LazyLock::new(|| {
    let mut index = ProcIndex {
        by_oid: HashMap::new(),
        by_name: HashMap::new(),
        by_source: HashMap::new(),
    };
    for proc in PROCS {
        let earlier = index.by_oid.insert(proc.oid, proc);
        assert!(earlier.is_none(), "two rows have the oid {}", proc.oid);
        index.by_name.entry(proc.name).or_default().push(proc);
        index.by_source.entry(proc.source).or_default().push(proc);
    }
    index
});

/// The row of `PROCS` with the `oid`.
pub(crate) fn proc_with_oid(oid: i64) -> Option<&'static Proc> {
    INDEX.by_oid.get(&oid).copied()
}

/// The rows of `PROCS` with the `proname` `name`, in the order of `PROCS`.
pub(crate) fn procs_named(name: &str) -> &'static [&'static Proc] {
    INDEX.by_name.get(name).map_or(&[], Vec::as_slice)
}

/// The rows of `PROCS` with the `prosrc` `source`, in the order of `PROCS`.
pub(crate) fn procs_with_source(source: &str) -> &'static [&'static Proc] {
    INDEX.by_source.get(source).map_or(&[], Vec::as_slice)
}

/// Whether `name` is the `prosrc` of a row of `PROCS` and not the `proname` of
/// any row of `pg_proc`, so that PostgreSQL has no function of that name.
pub(crate) fn is_internal_name(name: &str) -> bool {
    static NAMES: LazyLock<std::collections::HashSet<&'static str>> = LazyLock::new(|| {
        turso_pg_catalog::PG_PROC
            .iter()
            .map(|row| row.proname)
            .collect()
    });
    !procs_with_source(name).is_empty() && !NAMES.contains(name)
}

/// Whether every row of `PROCS` named `name` has one of `RESOLVED_SOURCES`.
pub(crate) fn is_resolved(name: &str) -> bool {
    let rows = procs_named(name);
    !rows.is_empty()
        && rows.iter().all(|proc| {
            RESOLVED_SOURCES.contains(&proc.source)
                || crate::proc_functions::proc_function(proc.source).is_some()
        })
}

/// Whether the function `name` has a row in `PROCS` whose implementation is a
/// native function of the frontend.
pub(crate) fn is_native(name: &str) -> bool {
    procs_named(&name.to_ascii_lowercase())
        .iter()
        .any(|proc| NATIVE_SOURCES.contains(&proc.source))
}

pub(crate) const PG_CATALOG: turso_pg_catalog::Oid = turso_pg_catalog::PG_CATALOG_NAMESPACE;

/// Whether PostgreSQL has a built-in function `name` and declares each
/// function of that name STABLE or IMMUTABLE (pg_proc.provolatile), like
/// `now()` and `current_setting()`: two calls with the same arguments in one
/// statement return the same value. `random()` and `clock_timestamp()` are
/// VOLATILE.
// FIXME(pg-catalog): PostgreSQL's func_volatile reads the row of the one
// function that the call names, by its oid. The engine knows only the name
// here, so every function of the name has to be stable. The oid of the
// function in the call would replace the search by name.
pub(crate) fn is_stable(name: &str) -> bool {
    let mut functions = turso_pg_catalog::PG_PROC
        .iter()
        .filter(|function| function.pronamespace == PG_CATALOG && function.proname == name)
        .peekable();
    functions.peek().is_some() && functions.all(|function| function.provolatile != 'v')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rows_that_return_a_set_are_the_set_returning_functions_that_tursopg_runs() {
        use turso_pg_parser::table_functions::table_function;
        for proc in PROCS {
            assert_eq!(
                proc.returns_set,
                table_function(proc.source).is_some(),
                "{} returns a set, or has a table function, and not both",
                proc.source
            );
        }
        for row in turso_pg_catalog::PG_PROC
            .iter()
            .filter(|row| row.proretset && table_function(row.prosrc).is_some())
        {
            assert!(
                proc_with_oid(i64::from(row.oid)).is_some(),
                "PROCS has no row for {} with oid {}",
                row.proname,
                row.oid
            );
        }
    }

    #[test]
    fn every_native_source_is_the_source_of_a_row() {
        for source in NATIVE_SOURCES {
            assert!(
                PROCS.iter().any(|proc| proc.source == *source),
                "no row has the source {source}"
            );
        }
    }

    #[test]
    fn a_resolved_function_has_every_row_that_pg_proc_has() {
        for source in RESOLVED_SOURCES {
            let name = PROCS
                .iter()
                .find(|proc| proc.source == *source)
                .expect("a resolved source is the source of a row")
                .name;
            for row in turso_pg_catalog::PG_PROC
                .iter()
                .filter(|row| row.proname == name && row.prokind == 'f')
            {
                assert!(
                    PROCS.iter().any(|proc| proc.oid == i64::from(row.oid)),
                    "PROCS has no row for {name} with oid {}",
                    row.oid
                );
            }
        }
    }

    #[test]
    fn the_source_of_a_resolved_function_is_an_internal_name_or_its_own_name() {
        for source in RESOLVED_SOURCES {
            let row = PROCS
                .iter()
                .find(|proc| proc.source == *source)
                .expect("a resolved source is the source of a row");
            assert!(
                is_internal_name(source) || row.name == *source,
                "{source} is the name of another function in pg_proc"
            );
        }
        assert!(!is_internal_name("isfinite"));
    }

    #[test]
    fn every_resolved_source_is_the_source_of_a_row() {
        for source in RESOLVED_SOURCES {
            assert!(
                PROCS.iter().any(|proc| proc.source == *source),
                "no row has the source {source}"
            );
        }
    }

    #[test]
    fn the_rows_of_a_name_are_all_native_or_none_is() {
        for proc in PROCS {
            assert_eq!(
                is_native(proc.name),
                NATIVE_SOURCES.contains(&proc.source),
                "{} has rows that differ",
                proc.name
            );
        }
    }

    #[test]
    fn a_legacy_function_is_not_resolved() {
        for name in LEGACY_FUNCTIONS {
            assert!(
                !is_resolved(name) && !RESOLVED_SOURCES.contains(name),
                "{name} is resolved: remove it from LEGACY_FUNCTIONS"
            );
        }
    }

    #[test]
    fn the_legacy_functions_are_sorted_and_listed_once() {
        assert!(LEGACY_FUNCTIONS.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn only_resolved_and_legacy_functions_may_be_registered() {
        assert!(may_register("make_timestamp"));
        assert!(may_register("quote_ident"));
        assert!(!may_register("a_function_that_is_new"));
    }
}
