//! Tests of the column statistics. The expected lists and histograms of the
//! tables `d1` to `d6` are the output of ANALYZE of PostgreSQL (the master
//! branch at commit 195e8e4, with the default statistics target of 100) for
//! the same rows. Each table has fewer rows than the sample of PostgreSQL,
//! so that sample has each row, as the scan of this module.
//!
//! ```sql
//! create table d1 as select (array[1,1,1,1,2,2,2,3,3,4])[(i % 10) + 1]
//!     + (case when i % 100 = 99 then 1 else 0 end) as v from generate_series(1, 5000) as g(i);
//! create table d2 as select case when i % 20 = 0 then null
//!     else floor(150 * power(((i::bigint * 7919) % 1000) / 1000.0, 2))::int end as v
//!     from generate_series(1, 20000) as g(i);
//! create table d3 as select i * 3 as v from generate_series(1, 10000) as g(i);
//! create table d4 as select ('k' || lpad(((i::bigint * i) % 2500)::text, 4, '0')) collate "C" as v
//!     from generate_series(1, 12000) as g(i);
//! create table d5 as select case when i % 50 = 0 then repeat('w', 1100) || i::text
//!     when i % 7 = 0 then null else ('s' || (i % 13)::text) end collate "C" as v
//!     from generate_series(1, 3000) as g(i);
//! create table d6 as select case when i % 3 = 0 then i % 20
//!     else ((i::bigint * 37) % 3000)::int + 100 end as v from generate_series(1, 15000) as g(i);
//! analyze;
//! select most_common_vals, most_common_freqs, histogram_bounds from pg_stats;
//! ```

use super::*;
use crate::Numeric;

const D1_MCV: &str = "{1,2,3,4,5}";
const D1_FREQS: &str = "{0.4,0.3,0.2,0.09,0.01}";
const D2_MCV: &str = "\
    {0,1,2,3,4,5,6,9,7,8,12,10,11,14,13,16,15,17,18,19,20,22,23,24,25,27,32,21,26,28,29,30,\
    33,36,39,41,31,34,35,37,38,42,44,45,46,48,49,52,55,58,62,40,43,47,50,51,53,54,56,59,60,\
    63,64,66,67,68,71,72,74,76,79,81,83,85,88,57,61,65,69,70,73,75,77,78,80,84,87,89,90,91,\
    92,93,94,95,96,97,98,99,101,102}";
const D2_FREQS: &str = "\
    {0.077,0.033,0.024,0.021,0.018,0.017,0.016,0.014,0.013,0.013,0.012,0.011,0.011,0.011,\
    0.01,0.01,0.009,0.009,0.009,0.009,0.009,0.009,0.008,0.008,0.008,0.008,0.008,0.007,0.007,\
    0.007,0.007,0.007,0.007,0.007,0.007,0.007,0.006,0.006,0.006,0.006,0.006,0.006,0.006,\
    0.006,0.006,0.006,0.006,0.006,0.006,0.006,0.006,0.005,0.005,0.005,0.005,0.005,0.005,\
    0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,0.005,\
    0.005,0.005,0.005,0.005,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,\
    0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,0.004,\
    0.004}";
const D2_HIST: &str = "\
    {82,86,100,103,104,105,106,107,108,108,109,110,111,112,113,114,115,116,117,118,119,120,\
    121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,139,140,141,142,143,\
    144,145,146,147,148,149}";
const D3_HIST: &str = "\
    {3,300,600,900,1200,1500,1800,2100,2400,2700,3000,3300,3600,3900,4200,4500,4800,5100,\
    5400,5700,6000,6300,6600,6900,7200,7500,7800,8100,8400,8700,9000,9300,9600,9900,10200,\
    10500,10800,11100,11400,11700,12000,12300,12600,12900,13200,13500,13800,14100,14400,\
    14700,15000,15300,15600,15900,16200,16500,16800,17100,17400,17700,18000,18300,18600,\
    18900,19200,19500,19800,20100,20400,20700,21000,21300,21600,21900,22200,22500,22800,\
    23100,23400,23700,24000,24300,24600,24900,25200,25500,25800,26100,26400,26700,27000,\
    27300,27600,27900,28200,28500,28800,29100,29400,29700,30000}";
const D4_MCV: &str = "\
    {k0000,k0625,k0025,k0100,k0225,k0400,k0525,k0600,k0725,k0900,k1025,k1100,k1225,k1400,\
    k1525,k1600,k1725,k1900,k2025,k2100,k2225,k2400,k0061,k0104,k0124,k0156,k0181,k0216,\
    k0229,k0241,k0249,k0304,k0336,k0356,k0429,k0464,k0509,k0521,k0524,k0564,k0596,k0616,\
    k0629,k0641,k0661,k0669,k0689,k0744,k0769,k0809,k0821,k0824,k0829,k0844,k0869,k0881,\
    k0896,k0936,k0949,k1001,k1029,k1036,k1041,k1056,k1101,k1109,k1121,k1201,k1224,k1256,\
    k1261,k1264,k1284,k1301,k1364,k1401,k1409,k1441,k1489,k1516,k1581,k1584,k1589,k1636,\
    k1649,k1676,k1696,k1709,k1776,k1781,k1861,k1876,k1884,k1916,k1921,k1924,k1944,k1956,\
    k1961,k1969}";
const D4_FREQS: &str = "\
    {0.02,0.02,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,\
    0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.008,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,0.0016666667,\
    0.0016666667,0.0016666667,0.0016666667}";
const D4_HIST: &str = "\
    {k0001,k0021,k0041,k0064,k0084,k0116,k0141,k0164,k0189,k0221,k0256,k0276,k0296,k0324,\
    k0349,k0376,k0396,k0416,k0444,k0469,k0489,k0516,k0549,k0576,k0601,k0624,k0664,k0696,\
    k0716,k0736,k0761,k0789,k0816,k0856,k0884,k0916,k0941,k0964,k0984,k1016,k1049,k1076,\
    k1096,k1129,k1156,k1176,k1196,k1221,k1249,k1289,k1316,k1336,k1361,k1384,k1416,k1436,\
    k1461,k1484,k1509,k1536,k1556,k1596,k1616,k1641,k1664,k1701,k1724,k1744,k1764,k1796,\
    k1821,k1841,k1864,k1896,k1936,k1976,k1996,k2016,k2036,k2056,k2081,k2101,k2121,k2141,\
    k2161,k2184,k2204,k2224,k2244,k2264,k2289,k2309,k2329,k2349,k2369,k2389,k2416,k2436,\
    k2456,k2476,k2496}";
const D5_MCV: &str = "{s6,s8,s0,s10,s2,s4,s5,s7,s9,s1,s11,s12,s3}";
const D5_FREQS: &str = "\
    {0.065,0.065,0.064666666,0.064666666,0.064666666,0.064666666,0.064666666,0.064666666,\
    0.064666666,0.064333335,0.064333335,0.064333335,0.064333335}";
const D6_MCV: &str = "\
    {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,101,102,104,105,107,108,110,111,113,\
    114,116,117,119,120,122,123,125,126,128,129,131,132,134,135,137,138,140,141,143,144,146,\
    147,149,150,152,153,155,156,158,159,161,162,164,165,167,168,170,171,173,174,176,177,179,\
    180,182,183,185,186,188,189,191,192,194,195,197,198,200,201,203,204,206,207,209,210,212,\
    213,215,216,218,219}";
const D6_FREQS: &str = "\
    {0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,\
    0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,\
    0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.016666668,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,0.00033333333,\
    0.00033333333}";
const D6_HIST: &str = "\
    {221,249,278,306,335,363,393,422,450,479,507,537,566,594,623,651,681,710,738,767,795,\
    825,854,882,911,939,969,998,1026,1055,1083,1113,1142,1170,1199,1227,1257,1286,1314,1343,\
    1371,1401,1430,1458,1487,1515,1545,1574,1602,1631,1659,1689,1718,1746,1775,1803,1833,\
    1862,1890,1919,1947,1977,2006,2034,2063,2091,2121,2150,2178,2207,2235,2265,2294,2322,\
    2351,2379,2409,2438,2466,2495,2523,2553,2582,2610,2639,2667,2697,2726,2754,2783,2811,\
    2841,2870,2898,2927,2955,2985,3014,3042,3071,3099}";

pub(super) const INTEGER: ColumnSpec = ColumnSpec {
    collation: TextCollation::Binary,
    affinity: Affinity::Integer,
};
pub(super) const TEXT: ColumnSpec = ColumnSpec {
    collation: TextCollation::Binary,
    affinity: Affinity::Text,
};

fn integer(value: i64) -> Value {
    Value::from_i64(value)
}

fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}

/// The statistics of a table with one column.
pub(super) fn stats_of(spec: ColumnSpec, values: impl IntoIterator<Item = Value>) -> ColumnStats {
    let mut scan = TableScan::new(&[spec]);
    for value in values {
        scan.push_row(&[value]).unwrap();
    }
    scan.finish().unwrap().unwrap().remove(0)
}

/// The items of an array of PostgreSQL in its text form.
fn items(array: &str) -> Vec<&str> {
    let inner = array.strip_prefix('{').unwrap().strip_suffix('}').unwrap();
    if inner.is_empty() {
        Vec::new()
    } else {
        inner.split(',').collect()
    }
}

fn shown(value: &Value) -> String {
    match value {
        Value::Numeric(Numeric::Integer(integer)) => integer.to_string(),
        Value::Text(text) => text.as_str().to_string(),
        other => panic!("no such value in these tests: {other:?}"),
    }
}

/// Compare the list and the histogram of `stats` with the output of
/// PostgreSQL. `freqs` has the part of the rows of each common value as a
/// 4-byte float, so the comparison is on the count that it gives.
fn assert_same_as_postgresql(stats: &ColumnStats, values: &str, freqs: &str, bounds: &str) {
    let most_common: Vec<String> = stats
        .most_common
        .iter()
        .map(|(value, _)| shown(value))
        .collect();
    assert_eq!(most_common, items(values));
    let counts: Vec<u64> = stats.most_common.iter().map(|(_, count)| *count).collect();
    let expected_counts: Vec<u64> = items(freqs)
        .iter()
        .map(|part| (part.parse::<f64>().unwrap() * stats.rows as f64).round() as u64)
        .collect();
    assert_eq!(counts, expected_counts);
    for position in 0..stats.most_common.len() {
        let part = stats.most_common_part(position);
        let expected = items(freqs)[position].parse::<f64>().unwrap();
        assert!((part - expected).abs() < 1e-6, "{part} {expected}");
    }
    let histogram: Vec<String> = stats.histogram.iter().map(shown).collect();
    assert_eq!(histogram, items(bounds));
    // The stored value gives the same statistics again.
    assert_eq!(
        ColumnStats::decode(&stats.encode().unwrap()).as_ref(),
        Some(stats)
    );
}

pub(super) fn d1() -> impl Iterator<Item = Value> {
    (1..=5000i64).map(|i| {
        integer([1, 1, 1, 1, 2, 2, 2, 3, 3, 4][(i % 10) as usize] + i64::from(i % 100 == 99))
    })
}

pub(super) fn d2() -> impl Iterator<Item = Value> {
    (1..=20000i64).map(|i| {
        if i % 20 == 0 {
            Value::Null
        } else {
            let h = (i * 7919) % 1000;
            integer(150 * h * h / 1_000_000)
        }
    })
}

pub(super) fn d3() -> impl Iterator<Item = Value> {
    (1..=10000i64).map(|i| integer(i * 3))
}

pub(super) fn d4() -> impl Iterator<Item = Value> {
    (1..=12000i64).map(|i| text(format!("k{:04}", (i * i) % 2500)))
}

pub(super) fn d5() -> impl Iterator<Item = Value> {
    (1..=3000i64).map(|i| {
        if i % 50 == 0 {
            text(format!("{}{i}", "w".repeat(1100)))
        } else if i % 7 == 0 {
            Value::Null
        } else {
            text(format!("s{}", i % 13))
        }
    })
}

pub(super) fn d6() -> impl Iterator<Item = Value> {
    (1..=15000i64).map(|i| {
        integer(if i % 3 == 0 {
            i % 20
        } else {
            (i * 37) % 3000 + 100
        })
    })
}

#[test]
fn few_values_are_all_in_the_list() {
    let stats = stats_of(INTEGER, d1());
    assert_same_as_postgresql(&stats, D1_MCV, D1_FREQS, "{}");
    assert_eq!(
        (stats.rows, stats.nulls, stats.wide, stats.distinct),
        (5000, 0, 0, 5)
    );
    assert!(stats.full_scan && stats.exact_distinct);
    assert_eq!(stats.min_max, Some((integer(1), integer(5))));
}

#[test]
fn list_has_the_100_most_common_values_and_the_histogram_has_the_others() {
    let stats = stats_of(INTEGER, d2());
    assert_same_as_postgresql(&stats, D2_MCV, D2_FREQS, D2_HIST);
    assert_eq!(
        (stats.rows, stats.nulls, stats.distinct),
        (20000, 1000, 150)
    );
    // The counts are in the values that are not NULL.
    assert_eq!(stats.most_common_base, 19000);
    assert_eq!(stats.min_max, Some((integer(0), integer(149))));
}

#[test]
fn unique_column_has_no_list_and_a_histogram_of_100_buckets() {
    let stats = stats_of(INTEGER, d3());
    assert_same_as_postgresql(&stats, "{}", "{}", D3_HIST);
    // More than EXACT_DISTINCT_VALUES values, and the sample has each row.
    assert!(stats.exact_distinct);
    assert_eq!(stats.distinct, 10000);
    assert_eq!(stats.histogram.len(), HISTOGRAM_BUCKETS + 1);
}

#[test]
fn text_values_have_the_order_of_the_collation() {
    let stats = stats_of(TEXT, d4());
    assert_same_as_postgresql(&stats, D4_MCV, D4_FREQS, D4_HIST);
    assert_eq!(stats.distinct, 522);
}

#[test]
fn wide_value_is_one_different_value_and_is_not_kept() {
    let stats = stats_of(TEXT, d5());
    assert_same_as_postgresql(&stats, D5_MCV, D5_FREQS, "{}");
    // PostgreSQL has n_distinct = 73 for this table: 13 values and 60 wide
    // values.
    assert_eq!((stats.nulls, stats.wide, stats.distinct), (420, 60, 73));
    assert_eq!(stats.min_max, Some((text("s0"), text("s9"))));
}

#[test]
fn column_with_many_values_gets_its_list_from_the_sample() {
    let stats = stats_of(INTEGER, d6());
    assert_same_as_postgresql(&stats, D6_MCV, D6_FREQS, D6_HIST);
    // The sample has each row of this table, so it has each value.
    assert!(stats.exact_distinct);
    assert_eq!(stats.distinct, 2020);
}

type McvListCase = (&'static [u64], u64, f64, u64, f64, usize);

/// The results of analyze_mcv_list() of PostgreSQL for 60 lists of counts. A
/// C program with the function from src/backend/commands/analyze.c (the
/// master branch at commit 195e8e4) gave them. Each case has the counts of the
/// list, the number of different values of the table, the part of the rows
/// with NULL, the rows of the sample, the rows of the table, and the result:
/// the number of values that stay in the list.
#[rustfmt::skip]
const MCV_LIST_CASES: &[McvListCase] = &[
    (&[7500, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 150001, 0.0, 30000, 200000.0, 1),
    (&[11, 10, 9, 9, 8, 8, 7, 7, 7, 7], 10329, 0.0, 30000, 6001215.0, 2),
    (&[27, 26, 26, 25, 25, 24], 1500, 0.25, 30000, 40000.0, 6),
    (&[15000, 15000], 2, 0.0, 30000, 1000000.0, 0),
    (&[3000, 3000, 3000, 3000, 3000, 3000, 3000, 3000, 3000, 3000], 10, 0.0, 30000, 1000000.0, 0),
    (&[2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 900000, 0.0, 30000, 1000000.0, 0),
    (&[600, 300, 150, 75, 37, 18, 9, 4, 2], 5000, 0.1, 30000, 3000000.0, 6),
    (&[29999], 2, 0.0, 30000, 30001.0, 1),
    (&[5, 4, 3, 2], 100, 0.9, 30000, 500000.0, 0),
    (&[100], 1, 0.0, 30000, 60000.0, 0),
    (&[9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6], 10100, 0.0, 3000, 30000.0, 100),
    (&[9, 2], 1000002, 0.5, 30000, 3000000.0, 1),
    (&[5, 4, 4, 4, 4, 3, 3, 2, 2, 2], 11, 0.0, 300, 30000.0, 0),
    (&[60, 59], 1000002, 0.0, 300, 3000.0, 2),
    (&[90, 43, 15, 14, 6, 4, 4, 4, 3, 2], 10010, 0.0, 300, 600.0, 9),
    (&[12, 10, 8, 7, 7, 6, 6, 4, 3, 3], 10, 0.0, 3000, 30000.0, 0),
    (&[7, 2, 2], 8, 0.0, 300, 3000.0, 0),
    (&[10, 10, 8, 8, 5], 105, 0.05, 300, 30000.0, 2),
    (&[1591, 1590, 1588], 3, 0.0, 30000, 300000000.0, 0),
    (&[38, 37, 37], 1000003, 0.05, 300, 30000.0, 3),
    (&[900], 1000001, 0.0, 3000, 30000.0, 1),
    (&[234, 234, 234, 234, 233, 233, 232, 232, 231, 231], 1000010, 0.0, 30000, 45000.0, 10),
    (&[12, 12, 11, 11, 10, 10, 10, 10, 10, 10, 9, 9, 9, 9, 9, 8, 8, 7, 7, 7, 6, 6, 5, 4, 3, 3, 2, 2, 2, 2], 10030, 0.0, 300, 3000000.0, 23),
    (&[7003, 7003], 3, 0.0, 30000, 3000000.0, 0),
    (&[299, 298, 298, 297, 296], 105, 0.0, 3000, 30000000.0, 5),
    (&[85, 28, 19, 15, 15, 11, 11, 7, 6, 6, 4, 4, 4, 3, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 31, 0.05, 300, 3000000.0, 5),
    (&[106, 106, 106, 106, 106, 106, 106, 106, 106, 105, 105, 105, 105, 105, 105, 105, 105, 105, 104, 104, 104, 104, 104, 104, 103, 103, 103, 103, 103, 103], 35, 0.0, 30000, 45000.0, 0),
    (&[387, 386, 386], 1000003, 0.05, 3000, 30000.0, 3),
    (&[569, 569], 1000002, 0.0, 3000, 6000.0, 2),
    (&[12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 11, 11, 11, 11, 11, 11, 11, 11, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 9, 9, 9, 9, 9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 5, 5, 5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 1000100, 0.5, 30000, 300000000.0, 76),
    (&[450, 167, 134, 125, 97, 84, 81, 66, 47, 43, 27, 24, 22, 20, 18, 18, 12, 10, 10, 8, 6, 5, 5, 4, 3, 2, 2, 2, 2, 2], 31, 0.5, 3000, 30000.0, 16),
    (&[12, 12, 12, 11, 11, 11, 11, 11, 11, 10, 10, 10, 10, 9, 9, 9, 9, 8, 8, 8, 8, 7, 6, 6, 6, 6, 5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 3, 2, 2, 2], 41, 0.0, 300, 450.0, 13),
    (&[3, 3], 3, 0.5, 3000, 300000.0, 0),
    (&[90], 10001, 0.0, 300, 600.0, 1),
    (&[269], 2, 0.05, 3000, 30000000.0, 0),
    (&[8550, 3494, 2470, 1522, 1113, 962, 728, 605, 549, 534, 516, 412, 370, 245, 236, 235, 234, 222, 192, 166, 130, 129, 79, 72, 61, 41, 32, 22, 17, 12], 130, 0.05, 30000, 45000.0, 25),
    (&[12, 12, 11, 11, 11, 10, 10, 10, 8, 8, 7, 6, 6, 6, 5, 4, 3, 3, 2, 2], 21, 0.5, 300, 600.0, 0),
    (&[8550, 3382, 2008, 1836, 1173, 925, 795, 682, 656, 621], 11, 0.05, 30000, 3000000.0, 3),
    (&[450, 146, 78, 69, 63, 61, 54, 43, 36, 27, 26, 26, 23, 22, 14, 9, 8, 7, 7, 5, 5, 5, 4, 4, 3, 2, 2, 2, 2, 2], 1000030, 0.5, 3000, 30000000.0, 22),
    (&[136], 101, 0.0, 300, 30000.0, 1),
    (&[90, 33, 19, 14, 11], 10, 0.0, 300, 450.0, 2),
    (&[12, 12, 12, 11, 11, 11, 11, 11, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7, 7, 7, 7, 7, 6, 6, 6, 6, 6, 6, 6, 5, 5, 5, 5, 5, 5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2], 10100, 0.05, 3000, 4500.0, 91),
    (&[9000], 2, 0.0, 30000, 300000000.0, 0),
    (&[8550, 2158, 2044, 1883, 1488], 10, 0.05, 30000, 60000.0, 1),
    (&[45, 17, 14, 6, 5, 4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 40, 0.5, 300, 600.0, 4),
    (&[900, 274, 236, 192, 134, 114, 113, 108, 87, 85, 61, 57, 42, 34, 32, 29, 29, 28, 23, 22, 19, 19, 12, 7, 6, 5, 4, 3, 2, 2], 30, 0.0, 3000, 300000.0, 12),
    (&[10, 7, 7, 7, 7], 5, 0.0, 300, 30000.0, 0),
    (&[10, 5, 4], 103, 0.0, 300, 450.0, 1),
    (&[12, 12, 12, 12, 12, 12, 11, 11, 11, 10, 10, 9, 9, 9, 8, 8, 7, 7, 6, 5, 5, 4, 4, 4, 4, 4, 3, 2, 2, 2], 30, 0.05, 300, 600.0, 0),
    (&[4729], 1, 0.05, 30000, 60000.0, 0),
    (&[9000, 4279, 1498, 1311, 1204, 1168, 1129, 836, 475, 330], 10, 0.0, 30000, 300000.0, 2),
    (&[12, 11, 11, 10, 9, 9, 7, 3, 2, 2], 10010, 0.05, 300, 3000.0, 7),
    (&[9, 9, 4], 10003, 0.0, 300, 3000000.0, 2),
    (&[5522, 5521], 7, 0.0, 30000, 45000.0, 2),
    (&[390], 1, 0.05, 3000, 300000.0, 0),
    (&[5], 6, 0.5, 3000, 4500.0, 0),
    (&[347, 346], 2, 0.0, 3000, 300000.0, 0),
    (&[8248], 1000001, 0.05, 30000, 300000000.0, 1),
    (&[5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2], 188, 0.0, 300, 600.0, 17),
    (&[9000, 4619, 3575, 1742, 737, 489, 404, 404, 388, 382, 355, 344, 339, 339, 326, 306, 280, 264, 258, 257, 241, 231, 227, 221, 218, 215, 215, 202, 199, 185, 164, 161, 160, 149, 148, 146, 144, 143, 136, 133, 108, 108, 105, 99, 80, 73, 59, 57, 55, 53, 53, 51, 49, 48, 44, 38, 36, 34, 33, 33, 29, 29, 28, 27, 24, 21, 21, 20, 17, 15, 14, 12, 12, 12, 7, 7, 6, 6, 6, 6, 5, 5, 3, 3, 2], 1000085, 0.0, 30000, 300000.0, 82),
];

#[test]
fn list_of_a_sample_has_the_length_that_postgresql_gives() {
    for (counts, distinct, null_part, sample_rows, total_rows, expected) in MCV_LIST_CASES {
        let input = SampleNumbers {
            sample_rows: *sample_rows,
            wide: 0,
            base: *sample_rows,
            total_rows: *total_rows,
            null_part: *null_part,
            distinct: *distinct,
            exact_distinct: false,
        };
        assert_eq!(analyze_mcv_list(counts, &input), *expected, "{counts:?}");
    }
}

#[test]
fn random_numbers_are_those_of_postgresql() {
    // `select setseed(0.5); select random(), random(), random();` with
    // extra_float_digits = 3. setseed() gives this seed to pg_prng_seed()
    // (pg_prng_fseed() in pg_prng.c).
    let seed = (((1u64 << 52) - 1) as f64 * 0.5) as i64 as u64;
    let mut random = RandomNumbers::new(seed);
    assert_eq!(
        [random.fraction(), random.fraction(), random.fraction()],
        [0.9851677175347999, 0.825301858027981, 0.12974610012450416]
    );
}

#[test]
fn sketch_estimates_the_number_of_different_values() {
    for count in [10u64, 1_000, 30_000, 1_000_000] {
        let mut sketch = HyperLogLog::new();
        for value in 0..count {
            let mut hasher = RapidHasher::new(SKETCH_HASH_SEED);
            hasher.write_u64(value);
            // Each value two times: a repeated value changes nothing.
            sketch.add(hasher.finish());
            sketch.add(hasher.finish());
        }
        let error = (sketch.estimate() - count as f64).abs() / count as f64;
        // Three times the standard error of 1.6%.
        assert!(error < 0.05, "{count}: {}", sketch.estimate());
    }
}

#[test]
fn sample_has_each_row_with_the_same_probability() {
    // 100 rows of 100,000. The sum of 100 row numbers of a uniform sample
    // has the mean 5,000,000 and the standard deviation 288,675.
    let mut scan = TableScan::with_sample(&[INTEGER], 100, SAMPLE_BYTES);
    for row in 0..100_000i64 {
        scan.push_row(&[integer(row)]).unwrap();
    }
    let rows: Vec<i64> = scan
        .sample
        .iter()
        .map(|row| match &row[0] {
            SampleValue::Value(Value::Numeric(Numeric::Integer(row))) => *row,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(rows.len(), 100);
    let different: std::collections::HashSet<i64> = rows.iter().copied().collect();
    assert_eq!(different.len(), 100);
    let sum: i64 = rows.iter().sum();
    assert!((sum - 5_000_000).abs() < 3 * 288_675, "{sum}");
    // Each tenth of the table has rows in the sample.
    for tenth in 0..10 {
        assert!(rows.iter().any(|row| row / 10_000 == tenth), "{tenth}");
    }
}

#[test]
fn common_value_of_a_sample_is_in_the_list_only_if_it_is_significantly_common() {
    // 200,000 rows: the value 7 in each fourth row, and a different value in
    // each other row. The sample of 30,000 rows has the value 7 about 7,500
    // times, and some of the other values two times.
    let values = (0..200_000i64).map(|row| integer(if row % 4 == 0 { 7 } else { 1_000 + row }));
    let stats = stats_of(INTEGER, values);
    assert_eq!(stats.most_common.len(), 1);
    assert_eq!(stats.most_common[0].0, integer(7));
    assert!(
        (stats.most_common_part(0) - 0.25).abs() < 0.01,
        "{}",
        stats.most_common_part(0)
    );
    assert_eq!(stats.most_common_base, SAMPLE_ROWS as u64);
    assert_eq!(stats.histogram.len(), HISTOGRAM_BUCKETS + 1);
    assert_eq!(stats.min_max, Some((integer(7), integer(1_000 + 199_999))));
    // 150,001 different values, and the sketch has a standard error of 1.6%.
    assert!(!stats.exact_distinct);
    assert!(
        (stats.distinct as f64 - 150_001.0).abs() < 7_500.0,
        "{}",
        stats.distinct
    );
    assert_eq!(ColumnStats::decode(&stats.encode().unwrap()), Some(stats));
}

#[test]
fn sample_gets_smaller_when_its_values_have_too_many_bytes() {
    // Each row has a value of 1,000 bytes, and the sample can have 100,000
    // bytes.
    let mut scan = TableScan::with_sample(&[TEXT], 1_000, 100_000);
    for row in 0..5_000 {
        scan.push_row(&[text(format!("{row:0>1000}"))]).unwrap();
    }
    assert!(scan.sample_bytes <= 100_000);
    assert!(
        (30..=100).contains(&scan.sample.len()),
        "{}",
        scan.sample.len()
    );
    assert_eq!(scan.sample.len(), scan.sample_capacity);
    // The rows of the sample come from each part of the table.
    let rows: Vec<usize> = scan
        .sample
        .iter()
        .map(|row| match &row[0] {
            SampleValue::Value(Value::Text(text)) => text.as_str().parse().unwrap(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(
        rows.iter().any(|row| *row < 1_000) && rows.iter().any(|row| *row >= 4_000),
        "{rows:?}"
    );
    let stats = scan.finish().unwrap().unwrap().remove(0);
    assert_eq!(stats.rows, 5_000);
    // The number of different values does not come from the sample.
    assert!(!stats.exact_distinct);
    assert!(
        (stats.distinct as f64 - 5_000.0).abs() < 250.0,
        "{}",
        stats.distinct
    );
}

#[test]
fn values_that_the_collation_calls_equal_are_one_value() {
    let nocase = ColumnSpec {
        collation: TextCollation::NoCase,
        affinity: Affinity::Text,
    };
    let stats = stats_of(
        nocase,
        [text("a"), text("A"), text("b"), text("B"), text("b")],
    );
    assert_eq!(stats.distinct, 2);
    assert_eq!(stats.most_common, [(text("b"), 3), (text("a"), 2)]);

    let rtrim = ColumnSpec {
        collation: TextCollation::Rtrim,
        affinity: Affinity::Text,
    };
    let stats = stats_of(rtrim, [text("a"), text("a  "), text("a "), text(" a")]);
    assert_eq!(stats.distinct, 2);
    assert_eq!(stats.most_common, [(text("a"), 3)]);

    // An integer and a real number with the same value are one value, and a
    // number is not the text of its digits.
    let numeric = ColumnSpec {
        collation: TextCollation::Binary,
        affinity: Affinity::Numeric,
    };
    let stats = stats_of(
        numeric,
        [integer(1), Value::from_f64(1.0), text("1"), integer(2)],
    );
    assert_eq!(stats.distinct, 3);
    assert_eq!(stats.most_common, [(integer(1), 2)]);
}

#[test]
fn column_with_only_null_values_and_table_with_no_rows() {
    let stats = stats_of(INTEGER, [Value::Null, Value::Null]);
    assert_eq!((stats.rows, stats.nulls, stats.distinct), (2, 2, 0));
    assert!(stats.most_common.is_empty() && stats.histogram.is_empty() && stats.min_max.is_none());
    assert_eq!(ColumnStats::decode(&stats.encode().unwrap()), Some(stats));

    assert!(TableScan::new(&[INTEGER]).finish().unwrap().is_none());
}

#[test]
fn each_column_of_a_table_has_its_statistics() {
    let mut scan = TableScan::new(&[INTEGER, TEXT]);
    for row in 0..10i64 {
        scan.push_row(&[integer(row % 2), text(format!("t{row}"))])
            .unwrap();
    }
    let stats = scan.finish().unwrap().unwrap();
    assert_eq!(stats.len(), 2);
    assert_eq!(stats[0].most_common, [(integer(0), 5), (integer(1), 5)]);
    assert_eq!((stats[1].distinct, stats[1].histogram.len()), (10, 10));
    assert_eq!(stats[1].affinity, Affinity::Text);
}

#[test]
fn reader_refuses_a_value_that_is_not_possible() {
    let stats = stats_of(INTEGER, d2());
    let bytes = stats.encode().unwrap();
    assert!(ColumnStats::decode(&bytes).is_some());
    // Each shorter value, and a value with more bytes.
    for length in 0..bytes.len() {
        assert!(ColumnStats::decode(&bytes[..length]).is_none(), "{length}");
    }
    let mut longer = bytes.clone();
    longer.push(0);
    assert!(ColumnStats::decode(&longer).is_none());

    let refused = |change: fn(&mut ColumnStats)| {
        let mut changed = stats.clone();
        change(&mut changed);
        ColumnStats::decode(&changed.encode().unwrap()).is_none()
    };
    // More NULL values than rows.
    assert!(refused(|stats| stats.nulls = stats.rows + 1));
    // More different values than values.
    assert!(refused(|stats| stats.distinct = stats.rows));
    // The counts of the list add up to more than its base.
    assert!(refused(|stats| stats.most_common_base = 10));
    assert!(refused(|stats| stats.most_common[0].1 = 1_000_000));
    // A count that is larger than the count before it.
    assert!(refused(|stats| stats.most_common.swap(0, 1)));
    // A histogram that is not in ascending order.
    assert!(refused(|stats| stats.histogram.swap(0, 1)));
    // A histogram with one bound.
    assert!(refused(|stats| stats.histogram.truncate(1)));
    // A value that is not between the smallest and the largest value.
    assert!(refused(
        |stats| stats.min_max = Some((integer(1), integer(149)))
    ));
    assert!(refused(
        |stats| stats.min_max = Some((integer(149), integer(0)))
    ));
    // No smallest and largest value for a column that has values.
    assert!(refused(|stats| stats.min_max = None));
    // A NULL in the list.
    assert!(refused(|stats| stats.most_common[0].0 = Value::Null));

    // An unknown flag, an unknown collation and an unknown affinity. The
    // flags are the first number of the value, the collation is the sixth
    // number and the affinity is the seventh. Each of them is one byte here,
    // after the numbers of rows (20000: 3 bytes), of NULL values (1000: 2
    // bytes), of wide values (1 byte) and of different values (150: 2 bytes).
    for (position, byte) in [(0, 4), (9, 3), (10, b'Z')] {
        let mut changed = bytes.clone();
        changed[position] = byte;
        assert!(ColumnStats::decode(&changed).is_none(), "{position}");
    }
}

/// A scan of a table `t` with the columns `id` and `name`, after `rows`.
fn scan_with_rows(rows: impl IntoIterator<Item = [Value; 2]>) -> ColumnStatsScan {
    let mut scan = ColumnStatsScan::new(&ColumnStatsScanSpec {
        table: "t".to_string(),
        columns: vec![("id".to_string(), INTEGER), ("name".to_string(), TEXT)],
    });
    for row in rows {
        scan.push_row(&row).unwrap();
    }
    scan
}

/// The row sample that `scan` stores, as the reader reads it.
fn row_sample_of(mut scan: ColumnStatsScan) -> Option<RowSample> {
    let (table, bytes) = scan.stored_row_sample().unwrap()?;
    assert_eq!(table, "t");
    Some(RowSample::decode(bytes).expect("the reader reads the value that the scan stores"))
}

#[test]
fn small_table_gets_a_row_sample_with_each_row() {
    let rows = [
        [integer(1), text("open")],
        [integer(2), Value::Null],
        [Value::Null, text("")],
    ];
    let sample = row_sample_of(scan_with_rows(rows.clone())).unwrap();
    assert_eq!(sample.rows(), rows.clone().map(Vec::from));
    assert!(sample.has_each_row());
    assert_eq!(sample.table_rows(), 3);
    assert_eq!(
        sample.columns,
        [("id".to_string(), INTEGER), ("name".to_string(), TEXT)]
    );
    // The scan also makes the statistics of the columns.
    let mut scan = scan_with_rows(rows);
    assert!(scan.stored_value(0).unwrap().is_some());
    assert!(scan.stored_row_sample().unwrap().is_some());

    // The largest table whose sample has each row, and a table with no row.
    let numbered = |count: i64| (0..count).map(|row| [integer(row), text(format!("n{row}"))]);
    let largest = row_sample_of(scan_with_rows(numbered(ROW_SAMPLE_ROWS as i64))).unwrap();
    assert!(largest.has_each_row());
    assert_eq!(largest.rows().len(), ROW_SAMPLE_ROWS);
    assert!(row_sample_of(scan_with_rows(numbered(0))).is_none());
}

#[test]
fn large_table_gets_a_sample_of_a_part_of_its_rows() {
    for table_rows in [ROW_SAMPLE_ROWS as i64 + 1, 20_000, 100_000] {
        let rows = (0..table_rows).map(|row| [integer(row), text(format!("n{row}"))]);
        let sample = row_sample_of(scan_with_rows(rows)).unwrap();
        assert!(!sample.has_each_row());
        assert_eq!(sample.table_rows(), table_rows as u64);
        assert_eq!(sample.rows().len(), ROW_SAMPLE_ROWS);
        // Each row of the sample is a different row of the table.
        let mut ids = Vec::new();
        for row in sample.rows() {
            let Value::Numeric(Numeric::Integer(id)) = row[0] else {
                panic!("the first column has the number of the row: {row:?}");
            };
            assert_eq!(row[1], text(format!("n{id}")));
            ids.push(id);
        }
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), ROW_SAMPLE_ROWS);
        // The rows come from each part of the table: each tenth of the table
        // has about 100 rows of the sample. The standard deviation of that
        // count is 9.5, and the random numbers do not change between runs.
        if table_rows >= 20_000 {
            for tenth in 0..10 {
                let (low, high) = (tenth * table_rows / 10, (tenth + 1) * table_rows / 10);
                let count = ids.iter().filter(|id| (low..high).contains(*id)).count();
                assert!((60..=140).contains(&count), "{table_rows} {tenth}: {count}");
            }
        }
    }
}

#[test]
fn row_sample_has_no_value_of_more_than_the_wide_limit() {
    let wide = "w".repeat(WIDE_VALUE_BYTES + 1);
    let not_wide = "w".repeat(WIDE_VALUE_BYTES);
    let sample = row_sample_of(scan_with_rows([
        [integer(1), text("a")],
        [integer(2), text(wide)],
        [integer(3), text(not_wide.clone())],
    ]))
    .unwrap();
    // The sample has the row, and it has NULL for the wide value.
    assert_eq!(sample.rows()[1], [integer(2), Value::Null]);
    assert_eq!(sample.rows()[2], [integer(3), text(not_wide)]);
    assert_eq!(sample.rows_without_value(0), &[] as &[u32]);
    assert_eq!(sample.rows_without_value(1), &[1]);
}

#[test]
fn table_with_too_many_bytes_gets_no_row_sample() {
    // Two texts of 1,024 bytes in each of 1,000 rows are about 2 MiB.
    let mut scan = ColumnStatsScan::new(&ColumnStatsScanSpec {
        table: "t".to_string(),
        columns: vec![("a".to_string(), TEXT), ("b".to_string(), TEXT)],
    });
    let value = "v".repeat(WIDE_VALUE_BYTES);
    for _ in 0..ROW_SAMPLE_ROWS {
        scan.push_row(&[text(value.clone()), text(value.clone())])
            .unwrap();
    }
    assert!(scan.stored_row_sample().unwrap().is_none());
    // The statistics of the columns do not depend on the row sample.
    assert!(scan.stored_value(1).unwrap().is_some());
}

#[test]
fn reader_refuses_a_row_sample_that_is_not_possible() {
    let wide = "w".repeat(WIDE_VALUE_BYTES + 1);
    let mut scan = scan_with_rows([
        [integer(1), text("a")],
        [integer(2), Value::Null],
        [integer(3), text(wide)],
        [integer(4), text("d")],
    ]);
    let (_, bytes) = scan.stored_row_sample().unwrap().unwrap();
    let bytes = bytes.to_vec();
    let sample = RowSample::decode(&bytes).unwrap();
    assert_eq!(sample.rows_without_value(1), &[2]);
    // Each shorter value, and a value with more bytes.
    for length in 0..bytes.len() {
        assert!(RowSample::decode(&bytes[..length]).is_none(), "{length}");
    }
    let mut longer = bytes;
    longer.push(0);
    assert!(RowSample::decode(&longer).is_none());

    let refused = |change: fn(&mut RowSample)| {
        let mut changed = sample.clone();
        change(&mut changed);
        RowSample::decode(&changed.encode().unwrap()).is_none()
    };
    assert!(!refused(|_| {}));
    // A row with fewer values than columns, and with more.
    assert!(refused(|sample| {
        sample.rows[1].pop();
    }));
    assert!(refused(|sample| sample.rows[0].push(integer(3))));
    // No column, no row, and more rows than a sample has.
    assert!(refused(|sample| {
        sample.columns.clear();
        sample.rows.iter_mut().for_each(Vec::clear);
        sample.wide.clear();
    }));
    assert!(refused(|sample| {
        sample.rows.clear();
        sample.wide.iter_mut().for_each(Vec::clear);
    }));
    assert!(refused(|sample| {
        let row = sample.rows[0].clone();
        sample.rows.resize(ROW_SAMPLE_ROWS + 1, row);
        sample.table_rows = ROW_SAMPLE_ROWS as u64 + 1;
    }));
    // More rows than the table has.
    assert!(refused(|sample| sample.table_rows = 3));
    // A column with no name, and a wide value.
    assert!(refused(|sample| sample.columns[0].0.clear()));
    assert!(refused(|sample| {
        sample.rows[0][1] = text("w".repeat(WIDE_VALUE_BYTES + 1));
    }));
    // A row without a value: a row that the sample does not have, a value
    // that is not NULL, and positions that do not ascend.
    assert!(refused(|sample| sample.wide[1] = vec![4]));
    assert!(refused(|sample| sample.wide[1] = vec![0]));
    assert!(refused(|sample| sample.wide[1] = vec![2, 1]));
    assert!(refused(|sample| sample.wide[1] = vec![2, 2]));
    // A table with more rows than its sample is possible.
    assert!(!refused(|sample| sample.table_rows = 5_000));
}
