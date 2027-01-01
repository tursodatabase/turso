//! Tests of the selectivity rules against PostgreSQL. The expected numbers
//! are the row estimates that `EXPLAIN SELECT * FROM <table> WHERE <condition>`
//! of PostgreSQL (the master branch at commit 195e8e4) prints for the tables
//! `d1` to `d6` of the tests of the statistics, after ANALYZE.

use super::*;
use crate::column_stats::tests::{d1, d2, d3, d4, d5, d6, stats_of, INTEGER, TEXT};

/// The constant of a condition.
#[derive(Clone, Copy, Debug)]
enum Arg {
    None,
    Int(i64),
    Text(&'static str),
    List(&'static [Arg]),
}
use Arg::{Int, List, None as NoArg, Text};

impl Arg {
    fn value(self) -> Value {
        match self {
            Int(value) => Value::from_i64(value),
            Text(value) => Value::build_text(value.to_string()),
            NoArg | List(_) => panic!("no single value: {self:?}"),
        }
    }
}

/// The estimate of PostgreSQL for each condition: the table, the kind of the
/// condition on its column `v`, the constant, and the rows of EXPLAIN.
#[rustfmt::skip]
const POSTGRESQL_ESTIMATES: &[(&str, &str, Arg, u64)] = &[
    ("d1", "eq", Int(1), 2000),
    ("d1", "ne", Int(1), 3000),
    ("d1", "eq", Int(4), 450),
    ("d1", "ne", Int(4), 4550),
    ("d1", "eq", Int(5), 50),
    ("d1", "ne", Int(5), 4950),
    ("d1", "eq", Int(6), 1),
    ("d1", "ne", Int(6), 5000),
    ("d1", "eq", Int(0), 1),
    ("d1", "ne", Int(0), 5000),
    ("d1", "lt", Int(0), 1),
    ("d1", "le", Int(0), 1),
    ("d1", "gt", Int(0), 5000),
    ("d1", "ge", Int(0), 5000),
    ("d1", "lt", Int(1), 1),
    ("d1", "le", Int(1), 2000),
    ("d1", "gt", Int(1), 3000),
    ("d1", "ge", Int(1), 5000),
    ("d1", "lt", Int(3), 3500),
    ("d1", "le", Int(3), 4500),
    ("d1", "gt", Int(3), 500),
    ("d1", "ge", Int(3), 1500),
    ("d1", "lt", Int(5), 4950),
    ("d1", "le", Int(5), 5000),
    ("d1", "gt", Int(5), 1),
    ("d1", "ge", Int(5), 50),
    ("d1", "lt", Int(6), 5000),
    ("d1", "le", Int(6), 5000),
    ("d1", "gt", Int(6), 1),
    ("d1", "ge", Int(6), 1),
    ("d1", "isnull", NoArg, 1),
    ("d1", "notnull", NoArg, 5000),
    ("d1", "in", List(&[Int(1), Int(2)]), 3500),
    ("d1", "in", List(&[Int(4), Int(5), Int(9)]), 500),
    ("d1", "notin", List(&[Int(1), Int(2)]), 1500),
    ("d1", "notin", List(&[Int(5), Int(9)]), 4950),
    ("d2", "eq", Int(0), 1540),
    ("d2", "ne", Int(0), 17460),
    ("d2", "eq", Int(3), 420),
    ("d2", "ne", Int(3), 18580),
    ("d2", "eq", Int(57), 80),
    ("d2", "ne", Int(57), 18920),
    ("d2", "eq", Int(82), 69),
    ("d2", "ne", Int(82), 18931),
    ("d2", "eq", Int(100), 69),
    ("d2", "ne", Int(100), 18931),
    ("d2", "eq", Int(103), 69),
    ("d2", "ne", Int(103), 18931),
    ("d2", "eq", Int(120), 69),
    ("d2", "ne", Int(120), 18931),
    ("d2", "eq", Int(149), 69),
    ("d2", "ne", Int(149), 18931),
    ("d2", "eq", Int(150), 69),
    ("d2", "ne", Int(150), 18931),
    ("d2", "eq", Int(200), 69),
    ("d2", "ne", Int(200), 18931),
    ("d2", "eq", Int(-5), 69),
    ("d2", "ne", Int(-5), 18931),
    ("d2", "lt", Int(-5), 1),
    ("d2", "le", Int(-5), 1),
    ("d2", "gt", Int(-5), 18999),
    ("d2", "ge", Int(-5), 18999),
    ("d2", "lt", Int(0), 1),
    ("d2", "le", Int(0), 1541),
    ("d2", "gt", Int(0), 17459),
    ("d2", "ge", Int(0), 18999),
    ("d2", "lt", Int(10), 4921),
    ("d2", "le", Int(10), 5141),
    ("d2", "gt", Int(10), 13859),
    ("d2", "ge", Int(10), 14079),
    ("d2", "lt", Int(57), 11721),
    ("d2", "le", Int(57), 11801),
    ("d2", "gt", Int(57), 7199),
    ("d2", "ge", Int(57), 7279),
    ("d2", "lt", Int(82), 14061),
    ("d2", "le", Int(82), 14129),
    ("d2", "gt", Int(82), 4871),
    ("d2", "ge", Int(82), 4939),
    ("d2", "lt", Int(86), 14341),
    ("d2", "le", Int(86), 14410),
    ("d2", "gt", Int(86), 4590),
    ("d2", "ge", Int(86), 4659),
    ("d2", "lt", Int(99), 15387),
    ("d2", "le", Int(99), 15535),
    ("d2", "gt", Int(99), 3465),
    ("d2", "ge", Int(99), 3613),
    ("d2", "lt", Int(100), 15472),
    ("d2", "le", Int(100), 15540),
    ("d2", "gt", Int(100), 3460),
    ("d2", "ge", Int(100), 3528),
    ("d2", "lt", Int(105), 15842),
    ("d2", "le", Int(105), 15911),
    ("d2", "gt", Int(105), 3089),
    ("d2", "ge", Int(105), 3158),
    ("d2", "lt", Int(108), 16053),
    ("d2", "le", Int(108), 16192),
    ("d2", "gt", Int(108), 2808),
    ("d2", "ge", Int(108), 2947),
    ("d2", "lt", Int(120), 16965),
    ("d2", "le", Int(120), 17034),
    ("d2", "gt", Int(120), 1966),
    ("d2", "ge", Int(120), 2035),
    ("d2", "lt", Int(133), 17878),
    ("d2", "le", Int(133), 17947),
    ("d2", "gt", Int(133), 1053),
    ("d2", "ge", Int(133), 1122),
    ("d2", "lt", Int(149), 18931),
    ("d2", "le", Int(149), 18999),
    ("d2", "gt", Int(149), 1),
    ("d2", "ge", Int(149), 69),
    ("d2", "lt", Int(150), 18999),
    ("d2", "le", Int(150), 18999),
    ("d2", "gt", Int(150), 1),
    ("d2", "ge", Int(150), 1),
    ("d2", "lt", Int(200), 18999),
    ("d2", "le", Int(200), 18999),
    ("d2", "gt", Int(200), 1),
    ("d2", "ge", Int(200), 1),
    ("d2", "isnull", NoArg, 1000),
    ("d2", "notnull", NoArg, 19000),
    ("d2", "in", List(&[Int(0), Int(1), Int(2)]), 2680),
    ("d2", "in", List(&[Int(82), Int(86), Int(100)]), 206),
    ("d2", "in", List(&[Int(0), Int(120), Int(500)]), 1678),
    ("d2", "notin", List(&[Int(0), Int(1), Int(2)]), 14320),
    ("d2", "notin", List(&[Int(82), Int(86)]), 17862),
    ("d3", "eq", Int(3), 1),
    ("d3", "ne", Int(3), 9999),
    ("d3", "eq", Int(300), 1),
    ("d3", "ne", Int(300), 9999),
    ("d3", "eq", Int(301), 1),
    ("d3", "ne", Int(301), 9999),
    ("d3", "eq", Int(15000), 1),
    ("d3", "ne", Int(15000), 9999),
    ("d3", "eq", Int(29999), 1),
    ("d3", "ne", Int(29999), 9999),
    ("d3", "eq", Int(30000), 1),
    ("d3", "ne", Int(30000), 9999),
    ("d3", "eq", Int(40000), 1),
    ("d3", "ne", Int(40000), 9999),
    ("d3", "eq", Int(1), 1),
    ("d3", "ne", Int(1), 9999),
    ("d3", "lt", Int(1), 1),
    ("d3", "le", Int(1), 1),
    ("d3", "gt", Int(1), 9999),
    ("d3", "ge", Int(1), 9999),
    ("d3", "lt", Int(3), 1),
    ("d3", "le", Int(3), 1),
    ("d3", "gt", Int(3), 9999),
    ("d3", "ge", Int(3), 9999),
    ("d3", "lt", Int(4), 1),
    ("d3", "le", Int(4), 1),
    ("d3", "gt", Int(4), 9999),
    ("d3", "ge", Int(4), 9999),
    ("d3", "lt", Int(150), 49),
    ("d3", "le", Int(150), 50),
    ("d3", "gt", Int(150), 9950),
    ("d3", "ge", Int(150), 9951),
    ("d3", "lt", Int(300), 99),
    ("d3", "le", Int(300), 100),
    ("d3", "gt", Int(300), 9900),
    ("d3", "ge", Int(300), 9901),
    ("d3", "lt", Int(301), 99),
    ("d3", "le", Int(301), 100),
    ("d3", "gt", Int(301), 9900),
    ("d3", "ge", Int(301), 9901),
    ("d3", "lt", Int(450), 149),
    ("d3", "le", Int(450), 150),
    ("d3", "gt", Int(450), 9850),
    ("d3", "ge", Int(450), 9851),
    ("d3", "lt", Int(7777), 2591),
    ("d3", "le", Int(7777), 2592),
    ("d3", "gt", Int(7777), 7408),
    ("d3", "ge", Int(7777), 7409),
    ("d3", "lt", Int(15000), 4999),
    ("d3", "le", Int(15000), 5000),
    ("d3", "gt", Int(15000), 5000),
    ("d3", "ge", Int(15000), 5001),
    ("d3", "lt", Int(29700), 9899),
    ("d3", "le", Int(29700), 9900),
    ("d3", "gt", Int(29700), 100),
    ("d3", "ge", Int(29700), 101),
    ("d3", "lt", Int(29999), 9999),
    ("d3", "le", Int(29999), 9999),
    ("d3", "gt", Int(29999), 1),
    ("d3", "ge", Int(29999), 1),
    ("d3", "lt", Int(30000), 9999),
    ("d3", "le", Int(30000), 9999),
    ("d3", "gt", Int(30000), 1),
    ("d3", "ge", Int(30000), 1),
    ("d3", "lt", Int(40000), 9999),
    ("d3", "le", Int(40000), 9999),
    ("d3", "gt", Int(40000), 1),
    ("d3", "ge", Int(40000), 1),
    ("d3", "in", List(&[Int(3), Int(6), Int(9)]), 3),
    ("d3", "notin", List(&[Int(3), Int(6), Int(9)]), 9997),
    ("d4", "eq", Text("k0000"), 240),
    ("d4", "ne", Text("k0000"), 11760),
    ("d4", "eq", Text("k0001"), 19),
    ("d4", "ne", Text("k0001"), 11981),
    ("d4", "eq", Text("k0100"), 96),
    ("d4", "ne", Text("k0100"), 11904),
    ("d4", "eq", Text("k1234"), 19),
    ("d4", "ne", Text("k1234"), 11981),
    ("d4", "eq", Text("k2499"), 19),
    ("d4", "ne", Text("k2499"), 11981),
    ("d4", "eq", Text("zzz"), 19),
    ("d4", "ne", Text("zzz"), 11981),
    ("d4", "eq", Text("a"), 19),
    ("d4", "ne", Text("a"), 11981),
    ("d4", "lt", Text("a"), 1),
    ("d4", "le", Text("a"), 1),
    ("d4", "gt", Text("a"), 11999),
    ("d4", "ge", Text("a"), 11999),
    ("d4", "lt", Text("k0000"), 1),
    ("d4", "le", Text("k0000"), 241),
    ("d4", "gt", Text("k0000"), 11759),
    ("d4", "ge", Text("k0000"), 11999),
    ("d4", "lt", Text("k0500"), 2572),
    ("d4", "le", Text("k0500"), 2591),
    ("d4", "gt", Text("k0500"), 9409),
    ("d4", "ge", Text("k0500"), 9428),
    ("d4", "lt", Text("k1234"), 6275),
    ("d4", "le", Text("k1234"), 6294),
    ("d4", "gt", Text("k1234"), 5706),
    ("d4", "ge", Text("k1234"), 5725),
    ("d4", "lt", Text("k2000"), 9748),
    ("d4", "le", Text("k2000"), 9767),
    ("d4", "gt", Text("k2000"), 2233),
    ("d4", "ge", Text("k2000"), 2252),
    ("d4", "lt", Text("k2499"), 11999),
    ("d4", "le", Text("k2499"), 11999),
    ("d4", "gt", Text("k2499"), 1),
    ("d4", "ge", Text("k2499"), 1),
    ("d4", "lt", Text("zzz"), 11999),
    ("d4", "le", Text("zzz"), 11999),
    ("d4", "gt", Text("zzz"), 1),
    ("d4", "ge", Text("zzz"), 1),
    ("d5", "eq", Text("s0"), 194),
    ("d5", "ne", Text("s0"), 2386),
    ("d5", "eq", Text("s6"), 195),
    ("d5", "ne", Text("s6"), 2385),
    ("d5", "eq", Text("s12"), 193),
    ("d5", "ne", Text("s12"), 2387),
    ("d5", "eq", Text("s99"), 1),
    ("d5", "ne", Text("s99"), 2579),
    ("d5", "lt", Text("s0"), 30),
    ("d5", "le", Text("s0"), 224),
    ("d5", "gt", Text("s0"), 2356),
    ("d5", "ge", Text("s0"), 2550),
    ("d5", "lt", Text("s5"), 1578),
    ("d5", "le", Text("s5"), 1772),
    ("d5", "gt", Text("s5"), 808),
    ("d5", "ge", Text("s5"), 1002),
    ("d5", "lt", Text("t"), 2550),
    ("d5", "le", Text("t"), 2550),
    ("d5", "gt", Text("t"), 30),
    ("d5", "ge", Text("t"), 30),
    ("d5", "isnull", NoArg, 420),
    ("d5", "notnull", NoArg, 2580),
    ("d6", "eq", Int(0), 250),
    ("d6", "ne", Int(0), 14750),
    ("d6", "eq", Int(19), 250),
    ("d6", "ne", Int(19), 14750),
    ("d6", "eq", Int(101), 5),
    ("d6", "ne", Int(101), 14995),
    ("d6", "eq", Int(102), 5),
    ("d6", "ne", Int(102), 14995),
    ("d6", "eq", Int(103), 5),
    ("d6", "ne", Int(103), 14995),
    ("d6", "eq", Int(500), 5),
    ("d6", "ne", Int(500), 14995),
    ("d6", "eq", Int(3099), 5),
    ("d6", "ne", Int(3099), 14995),
    ("d6", "eq", Int(5000), 5),
    ("d6", "ne", Int(5000), 14995),
    ("d6", "lt", Int(0), 1),
    ("d6", "le", Int(0), 251),
    ("d6", "gt", Int(0), 14749),
    ("d6", "ge", Int(0), 14999),
    ("d6", "lt", Int(10), 2501),
    ("d6", "le", Int(10), 2751),
    ("d6", "gt", Int(10), 12249),
    ("d6", "ge", Int(10), 12499),
    ("d6", "lt", Int(19), 4751),
    ("d6", "le", Int(19), 5001),
    ("d6", "gt", Int(19), 9999),
    ("d6", "ge", Int(19), 10249),
    ("d6", "lt", Int(20), 5001),
    ("d6", "le", Int(20), 5001),
    ("d6", "gt", Int(20), 9999),
    ("d6", "ge", Int(20), 9999),
    ("d6", "lt", Int(101), 5001),
    ("d6", "le", Int(101), 5006),
    ("d6", "gt", Int(101), 9994),
    ("d6", "ge", Int(101), 9999),
    ("d6", "lt", Int(250), 5494),
    ("d6", "le", Int(250), 5499),
    ("d6", "gt", Int(250), 9501),
    ("d6", "ge", Int(250), 9506),
    ("d6", "lt", Int(1000), 7994),
    ("d6", "le", Int(1000), 7999),
    ("d6", "gt", Int(1000), 7001),
    ("d6", "ge", Int(1000), 7006),
    ("d6", "lt", Int(2000), 11327),
    ("d6", "le", Int(2000), 11332),
    ("d6", "gt", Int(2000), 3668),
    ("d6", "ge", Int(2000), 3673),
    ("d6", "lt", Int(3099), 14995),
    ("d6", "le", Int(3099), 14999),
    ("d6", "gt", Int(3099), 1),
    ("d6", "ge", Int(3099), 5),
    ("d6", "lt", Int(5000), 14999),
    ("d6", "le", Int(5000), 14999),
    ("d6", "gt", Int(5000), 1),
    ("d6", "ge", Int(5000), 1),
    ("d6", "in", List(&[Int(0), Int(1), Int(500)]), 505),
    ("d6", "notin", List(&[Int(0), Int(1), Int(500)]), 14495),
];

/// The statistics of the column `v` of each table.
fn tables() -> Vec<(&'static str, ColumnStats)> {
    vec![
        ("d1", stats_of(INTEGER, d1())),
        ("d2", stats_of(INTEGER, d2())),
        ("d3", stats_of(INTEGER, d3())),
        ("d4", stats_of(TEXT, d4())),
        ("d5", stats_of(TEXT, d5())),
        ("d6", stats_of(INTEGER, d6())),
    ]
}

#[test]
fn estimates_are_those_of_postgresql() {
    let tables = tables();
    let mut differences = Vec::new();
    for (table, kind, arg, expected) in POSTGRESQL_ESTIMATES {
        let stats = &tables.iter().find(|(name, _)| name == table).unwrap().1;
        let rows = stats.rows as f64;
        let selectivity = match *kind {
            "eq" => stats.equal_selectivity(&arg.value(), false, rows),
            "ne" => stats.equal_selectivity(&arg.value(), true, rows),
            "lt" => stats.comparison_selectivity(Inequality::Less, &arg.value(), rows),
            "le" => stats.comparison_selectivity(Inequality::LessOrEqual, &arg.value(), rows),
            "gt" => stats.comparison_selectivity(Inequality::Greater, &arg.value(), rows),
            "ge" => stats.comparison_selectivity(Inequality::GreaterOrEqual, &arg.value(), rows),
            "isnull" => stats.null_selectivity(false),
            "notnull" => stats.null_selectivity(true),
            "in" | "notin" => {
                let List(values) = arg else { panic!("{arg:?}") };
                let equal = values
                    .iter()
                    .map(|value| stats.equal_selectivity(&value.value(), false, rows));
                stats.in_list_selectivity(equal, false, *kind == "notin")
            }
            other => panic!("{other}"),
        };
        let estimate = clamp_row_est(selectivity * rows) as u64;
        // PostgreSQL stores the frequency of a common value as a 4-byte
        // float, so a product can be 1 row away.
        let mut tolerance = 1;
        // A text in a bucket of the histogram: PostgreSQL converts the text
        // to a number, and this module takes the middle of the bucket. The
        // difference is at most the rows of one bucket.
        if *table == "d4" && matches!(*kind, "lt" | "le" | "gt" | "ge") {
            let in_histogram = (1.0 - stats.null_part() - stats.common_part()) * rows;
            tolerance += (in_histogram / (stats.histogram.len() - 1) as f64).ceil() as u64;
        }
        // NOT IN: PostgreSQL removes the part of the rows with NULL one time
        // for each constant. See in_list_selectivity().
        if *kind == "notin" && stats.nulls > 0 {
            let List(values) = arg else { panic!("{arg:?}") };
            tolerance += (values.len() as u64 - 1) * stats.nulls;
        }
        if estimate.abs_diff(*expected) > tolerance {
            differences.push(format!(
                "{table} {kind} {arg:?}: {estimate}, PostgreSQL {expected}"
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

/// The estimate of PostgreSQL for `v <low operator> <low> AND v <high
/// operator> <high>`: the table, the two bounds, and the rows of EXPLAIN.
#[rustfmt::skip]
const POSTGRESQL_PAIR_ESTIMATES: &[(&str, &str, i64, &str, i64, u64)] = &[
    ("d1", ">", 0, "<", 2, 2000),
    ("d1", ">", 0, "<=", 2, 3500),
    ("d1", ">=", 0, "<", 2, 2000),
    ("d1", ">=", 0, "<=", 2, 3500),
    ("d1", ">", 1, "<", 5, 2950),
    ("d1", ">", 1, "<=", 5, 3000),
    ("d1", ">=", 1, "<", 5, 4950),
    ("d1", ">=", 1, "<=", 5, 5000),
    ("d1", ">", 2, "<", 4, 1000),
    ("d1", ">", 2, "<=", 4, 1450),
    ("d1", ">=", 2, "<", 4, 2500),
    ("d1", ">=", 2, "<=", 4, 2950),
    ("d1", ">", 3, "<", 3, 25),
    ("d1", ">", 3, "<=", 3, 1),
    ("d1", ">=", 3, "<", 3, 1),
    ("d1", ">=", 3, "<=", 3, 1000),
    ("d1", ">", 6, "<", 9, 1),
    ("d1", ">", 6, "<=", 9, 1),
    ("d1", ">=", 6, "<", 9, 1),
    ("d1", ">=", 6, "<=", 9, 1),
    ("d1", ">", 4, "<", 2, 25),
    ("d1", ">", 4, "<=", 2, 25),
    ("d1", ">=", 4, "<", 2, 25),
    ("d1", ">=", 4, "<=", 2, 25),
    ("d2", ">", 0, "<", 10, 3380),
    ("d2", ">", 0, "<=", 10, 3600),
    ("d2", ">=", 0, "<", 10, 4920),
    ("d2", ">=", 0, "<=", 10, 5140),
    ("d2", ">", 10, "<", 57, 6580),
    ("d2", ">", 10, "<=", 57, 6660),
    ("d2", ">=", 10, "<", 57, 6800),
    ("d2", ">=", 10, "<=", 57, 6880),
    ("d2", ">", 57, "<", 82, 2260),
    ("d2", ">", 57, "<=", 82, 2328),
    ("d2", ">=", 57, "<", 82, 2340),
    ("d2", ">=", 57, "<=", 82, 2408),
    ("d2", ">", 82, "<", 86, 213),
    ("d2", ">", 82, "<=", 86, 281),
    ("d2", ">=", 82, "<", 86, 281),
    ("d2", ">=", 82, "<=", 86, 350),
    ("d2", ">", 86, "<", 120, 2555),
    ("d2", ">", 86, "<=", 120, 2624),
    ("d2", ">=", 86, "<", 120, 2624),
    ("d2", ">=", 86, "<=", 120, 2693),
    ("d2", ">", 100, "<", 149, 3391),
    ("d2", ">", 100, "<=", 149, 3459),
    ("d2", ">=", 100, "<", 149, 3460),
    ("d2", ">=", 100, "<=", 149, 3528),
    ("d2", ">", 105, "<", 108, 142),
    ("d2", ">", 105, "<=", 108, 281),
    ("d2", ">=", 105, "<", 108, 211),
    ("d2", ">=", 105, "<=", 108, 350),
    ("d2", ">", 133, "<", 200, 1052),
    ("d2", ">", 133, "<=", 200, 1052),
    ("d2", ">=", 133, "<", 200, 1121),
    ("d2", ">=", 133, "<=", 200, 1121),
    ("d2", ">", -5, "<", 500, 18999),
    ("d2", ">", -5, "<=", 500, 18999),
    ("d2", ">=", -5, "<", 500, 18999),
    ("d2", ">=", -5, "<=", 500, 18999),
    ("d2", ">", 120, "<", 120, 1),
    ("d2", ">", 120, "<=", 120, 1),
    ("d2", ">=", 120, "<", 120, 1),
    ("d2", ">=", 120, "<=", 120, 69),
    ("d2", ">", 140, "<", 90, 100),
    ("d2", ">", 140, "<=", 90, 100),
    ("d2", ">=", 140, "<", 90, 100),
    ("d2", ">=", 140, "<=", 90, 100),
    ("d3", ">", 3, "<", 300, 98),
    ("d3", ">", 3, "<=", 300, 99),
    ("d3", ">=", 3, "<", 300, 98),
    ("d3", ">=", 3, "<=", 300, 99),
    ("d3", ">", 150, "<", 450, 99),
    ("d3", ">", 150, "<=", 450, 100),
    ("d3", ">=", 150, "<", 450, 100),
    ("d3", ">=", 150, "<=", 450, 101),
    ("d3", ">", 301, "<", 302, 1),
    ("d3", ">", 301, "<=", 302, 1),
    ("d3", ">=", 301, "<", 302, 1),
    ("d3", ">=", 301, "<=", 302, 1),
    ("d3", ">", 7777, "<", 15000, 2407),
    ("d3", ">", 7777, "<=", 15000, 2408),
    ("d3", ">=", 7777, "<", 15000, 2408),
    ("d3", ">=", 7777, "<=", 15000, 2409),
    ("d3", ">", 29700, "<", 40000, 99),
    ("d3", ">", 29700, "<=", 40000, 99),
    ("d3", ">=", 29700, "<", 40000, 100),
    ("d3", ">=", 29700, "<=", 40000, 100),
    ("d3", ">", 1, "<", 40000, 9998),
    ("d3", ">", 1, "<=", 40000, 9998),
    ("d3", ">=", 1, "<", 40000, 9998),
    ("d3", ">=", 1, "<=", 40000, 9998),
    ("d3", ">", 15000, "<", 15000, 1),
    ("d3", ">", 15000, "<=", 15000, 1),
    ("d3", ">=", 15000, "<", 15000, 1),
    ("d3", ">=", 15000, "<=", 15000, 1),
    ("d3", ">", 20000, "<", 10000, 50),
    ("d3", ">", 20000, "<=", 10000, 50),
    ("d3", ">=", 20000, "<", 10000, 50),
    ("d3", ">=", 20000, "<=", 10000, 50),
    ("d6", ">", 0, "<", 19, 4500),
    ("d6", ">", 0, "<=", 19, 4750),
    ("d6", ">=", 0, "<", 19, 4750),
    ("d6", ">=", 0, "<=", 19, 5000),
    ("d6", ">", 10, "<", 101, 2250),
    ("d6", ">", 10, "<=", 101, 2255),
    ("d6", ">=", 10, "<", 101, 2500),
    ("d6", ">=", 10, "<=", 101, 2505),
    ("d6", ">", 102, "<", 250, 483),
    ("d6", ">", 102, "<=", 250, 488),
    ("d6", ">=", 102, "<", 250, 488),
    ("d6", ">=", 102, "<=", 250, 493),
    ("d6", ">", 250, "<", 1000, 2495),
    ("d6", ">", 250, "<=", 1000, 2500),
    ("d6", ">=", 250, "<", 1000, 2500),
    ("d6", ">=", 250, "<=", 1000, 2505),
    ("d6", ">", 1000, "<", 2000, 3328),
    ("d6", ">", 1000, "<=", 2000, 3333),
    ("d6", ">=", 1000, "<", 2000, 3333),
    ("d6", ">=", 1000, "<=", 2000, 3338),
    ("d6", ">", 2000, "<", 5000, 3667),
    ("d6", ">", 2000, "<=", 5000, 3667),
    ("d6", ">=", 2000, "<", 5000, 3672),
    ("d6", ">=", 2000, "<=", 5000, 3672),
    ("d6", ">", 500, "<", 500, 1),
    ("d6", ">", 500, "<=", 500, 1),
    ("d6", ">=", 500, "<", 500, 1),
    ("d6", ">=", 500, "<=", 500, 5),
];

#[test]
fn estimates_of_two_bounds_are_those_of_postgresql() {
    let tables = tables();
    let mut differences = Vec::new();
    for (table, low_operator, low, high_operator, high, expected) in POSTGRESQL_PAIR_ESTIMATES {
        let stats = &tables.iter().find(|(name, _)| name == table).unwrap().1;
        let rows = stats.rows as f64;
        let low_operator = match *low_operator {
            ">" => Inequality::Greater,
            ">=" => Inequality::GreaterOrEqual,
            other => panic!("{other}"),
        };
        let high_operator = match *high_operator {
            "<" => Inequality::Less,
            "<=" => Inequality::LessOrEqual,
            other => panic!("{other}"),
        };
        let low_part = stats.comparison_selectivity(low_operator, &Value::from_i64(*low), rows);
        let high_part = stats.comparison_selectivity(high_operator, &Value::from_i64(*high), rows);
        let selectivity = stats.range_pair_selectivity(low_part, high_part);
        let estimate = clamp_row_est(selectivity * rows) as u64;
        // PostgreSQL stores the frequency of a common value as a 4-byte
        // float, so a sum can be 1 row away.
        if estimate.abs_diff(*expected) > 1 {
            differences.push(format!(
                "{table} {low_operator:?} {low} {high_operator:?} {high}: {estimate}, PostgreSQL {expected}"
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

/// The estimate of PostgreSQL for `v LIKE <pattern>`, or for NOT LIKE: the
/// table, the pattern, NOT, and the rows of EXPLAIN.
#[rustfmt::skip]
const POSTGRESQL_LIKE_ESTIMATES: &[(&str, &str, bool, u64)] = &[
    ("d4", "k0%", false, 5074),
    ("d4", "k0%", true, 6926),
    ("d4", "k00%", false, 681),
    ("d4", "k00%", true, 11319),
    ("d4", "k1%", false, 4674),
    ("d4", "k1%", true, 7326),
    ("d4", "%5", false, 1201),
    ("d4", "%5", true, 10799),
    ("d4", "%00%", false, 1661),
    ("d4", "%00%", true, 10339),
    ("d4", "k_2__", false, 1463),
    ("d4", "k_2__", true, 10537),
    ("d4", "k0000", false, 240),
    ("d4", "k0000", true, 11760),
    ("d4", "zzz%", false, 1),
    ("d4", "zzz%", true, 11999),
    ("d4", "%", false, 11999),
    ("d4", "%", true, 1),
    ("d4", "k24%", false, 421),
    ("d4", "k24%", true, 11579),
    ("d4", "K0%", false, 1),
    ("d4", "K0%", true, 11999),
    ("d4", "k1234", false, 19),
    ("d4", "k1234", true, 11981),
    ("d4", "_____", false, 11999),
    ("d4", "_____", true, 1),
    ("d4", "k%9", false, 1781),
    ("d4", "k%9", true, 10219),
    ("d5", "s1%", false, 773),
    ("d5", "s1%", true, 1807),
    ("d5", "s%", false, 2520),
    ("d5", "s%", true, 60),
    ("d5", "%2", false, 399),
    ("d5", "%2", true, 2181),
    ("d5", "s12", false, 193),
    ("d5", "s12", true, 2387),
    ("d5", "t%", false, 1),
    ("d5", "t%", true, 2580),
    ("d5", "s_", false, 1940),
    ("d5", "s_", true, 640),
];

/// LIKE of PostgreSQL: `%` is each text, `_` is one character, and the case
/// of a letter counts.
fn postgresql_like(pattern: &[u8], text: &[u8]) -> bool {
    match pattern.split_first() {
        None => text.is_empty(),
        Some((b'%', rest)) => (0..=text.len()).any(|skip| postgresql_like(rest, &text[skip..])),
        Some((b'_', rest)) => !text.is_empty() && postgresql_like(rest, &text[1..]),
        Some((byte, rest)) => text.first() == Some(byte) && postgresql_like(rest, &text[1..]),
    }
}

#[test]
fn estimates_of_like_are_those_of_postgresql() {
    // The estimate for the rows that are not in the list of common values,
    // for a column with a histogram of fewer than 10 bounds.
    const WITHOUT_HISTOGRAM: f64 = 0.25;
    let tables = tables();
    let mut differences = Vec::new();
    for (table, pattern, negate, expected) in POSTGRESQL_LIKE_ESTIMATES {
        let stats = &tables.iter().find(|(name, _)| name == table).unwrap().1;
        let rows = stats.rows as f64;
        let selectivity = if pattern.contains(['%', '_']) {
            let matches = |value: &Value| match value {
                Value::Text(text) => postgresql_like(pattern.as_bytes(), text.as_str().as_bytes()),
                _ => false,
            };
            stats.pattern_selectivity(matches, *negate, WITHOUT_HISTOGRAM)
        } else {
            // "Pattern specifies an exact match, so estimate as for '='"
            let value = Value::build_text(pattern.to_string());
            stats.equal_selectivity(&value, *negate, rows)
        };
        let estimate = clamp_row_est(selectivity * rows) as u64;
        // PostgreSQL stores the frequency of a common value as a 4-byte
        // float, so a sum can be 1 row away.
        let mut tolerance = 1;
        // A histogram of fewer than 10 bounds: PostgreSQL estimates the
        // rows that are not in the list from the text of the pattern, and
        // pattern_selectivity() has a fixed number for them.
        if stats.histogram.len() < 10 {
            let not_listed = (1.0 - stats.null_part() - stats.common_part()) * rows;
            tolerance += not_listed.ceil() as u64;
        }
        if estimate.abs_diff(*expected) > tolerance {
            differences.push(format!(
                "{table} LIKE {pattern:?} NOT {negate}: {estimate}, PostgreSQL {expected}"
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

/// The estimate of PostgreSQL for `v = $1`, or for `v <> $1`, in a plan
/// that does not know the value of the parameter
/// (`plan_cache_mode = force_generic_plan`): the table, `<>`, and the rows
/// of EXPLAIN.
#[rustfmt::skip]
const POSTGRESQL_UNKNOWN_VALUE_ESTIMATES: &[(&str, bool, u64)] = &[
    ("d1", false, 1000),
    ("d1", true, 4000),
    ("d2", false, 127),
    ("d2", true, 18873),
    ("d3", false, 1),
    ("d3", true, 9999),
    ("d4", false, 23),
    ("d4", true, 11977),
    ("d5", false, 35),
    ("d5", true, 2545),
    ("d6", false, 7),
    ("d6", true, 14993),
];

#[test]
fn estimates_of_an_unknown_value_are_those_of_postgresql() {
    let tables = tables();
    for (table, negate, expected) in POSTGRESQL_UNKNOWN_VALUE_ESTIMATES {
        let stats = &tables.iter().find(|(name, _)| name == table).unwrap().1;
        let rows = stats.rows as f64;
        let selectivity = stats.equal_unknown_selectivity(*negate, rows);
        let estimate = clamp_row_est(selectivity * rows) as u64;
        // PostgreSQL stores the part of the rows with NULL as a 4-byte
        // float, so a product can be 1 row away.
        assert!(
            estimate.abs_diff(*expected) <= 1,
            "{table} <> {negate}: {estimate}, PostgreSQL {expected}"
        );
    }
}

/// The estimate of PostgreSQL for `a JOIN b ON a.v = b.v`: the two tables
/// and the rows of EXPLAIN. `d1`, `d2` and `d6` have a list of the most
/// common values, and `d3` has none. `d4` and `d5` are texts.
#[rustfmt::skip]
const POSTGRESQL_JOIN_ESTIMATES: &[(&str, &str, u64)] = &[
    ("d1", "d1", 7455000),
    ("d1", "d2", 2639000),
    ("d1", "d3", 5000),
    ("d1", "d6", 1250000),
    ("d2", "d2", 5409472),
    ("d2", "d3", 19000),
    ("d2", "d6", 1795300),
    ("d3", "d3", 10000),
    ("d3", "d6", 15000),
    ("d6", "d6", 1300000),
    ("d4", "d4", 483899),
    ("d4", "d5", 49391),
    ("d5", "d5", 488558),
];

#[test]
fn estimates_of_a_join_are_those_of_postgresql() {
    let tables = tables();
    let stats_of = |table: &str| &tables.iter().find(|(name, _)| *name == table).unwrap().1;
    for (left, right, expected) in POSTGRESQL_JOIN_ESTIMATES {
        let (left_stats, right_stats) = (stats_of(left), stats_of(right));
        let (left_rows, right_rows) = (left_stats.rows as f64, right_stats.rows as f64);
        for (selectivity, order) in [
            (
                left_stats.join_selectivity(left_rows, right_stats, right_rows),
                "",
            ),
            // The estimate does not depend on the order of the two tables.
            (
                right_stats.join_selectivity(right_rows, left_stats, left_rows),
                " in the other order",
            ),
        ] {
            let estimate = clamp_row_est(left_rows * right_rows * selectivity);
            // PostgreSQL stores each frequency as a 4-byte float, so the
            // sums of products of frequencies differ in the seventh digit.
            assert!(
                (estimate - *expected as f64).abs() <= (*expected as f64 * 1e-6).max(1.0),
                "{left} JOIN {right}{order}: {estimate}, PostgreSQL {expected}"
            );
        }
    }
}

/// One table of a GROUP BY: the numbers of different values of its grouped
/// columns, its rows, and its rows after the filters.
type GroupedTable = (&'static [f64], f64, f64);

/// The estimate of PostgreSQL for the rows of an aggregate node: the
/// statement, the tables with a grouped column, the number of grouped
/// expressions with a truth value, the rows that the aggregate reads, and its
/// rows in EXPLAIN. The tables `g1` (20,000 rows) and `g2` (6,000 rows) are
/// in the notes of the statistics work. The numbers of values are those of
/// `pg_stats`, and the rows after the filters are those of the scan nodes.
#[rustfmt::skip]
const POSTGRESQL_GROUP_ESTIMATES: &[(&str, &[GroupedTable], i32, f64, f64)] = &[
    ("g1 GROUP BY a", &[(&[7.0], 20000.0, 20000.0)], 0, 20000.0, 7.0),
    ("g1 GROUP BY b", &[(&[300.0], 20000.0, 20000.0)], 0, 20000.0, 300.0),
    ("g1 GROUP BY c", &[(&[5000.0], 20000.0, 20000.0)], 0, 20000.0, 5000.0),
    ("g1 GROUP BY d", &[(&[90.0], 20000.0, 20000.0)], 0, 20000.0, 90.0),
    ("g1 GROUP BY id", &[(&[20000.0], 20000.0, 20000.0)], 0, 20000.0, 20000.0),
    ("g1 GROUP BY a, b", &[(&[7.0, 300.0], 20000.0, 20000.0)], 0, 20000.0, 2000.0),
    ("g1 GROUP BY b, c", &[(&[300.0, 5000.0], 20000.0, 20000.0)], 0, 20000.0, 5000.0),
    ("g1 GROUP BY a, b, c", &[(&[7.0, 300.0, 5000.0], 20000.0, 20000.0)], 0, 20000.0, 5000.0),
    ("g1 GROUP BY a, d", &[(&[7.0, 90.0], 20000.0, 20000.0)], 0, 20000.0, 630.0),
    ("g1 WHERE id <= 2000 GROUP BY c", &[(&[5000.0], 20000.0, 2000.0)], 0, 2000.0, 1720.0),
    ("g1 WHERE id <= 200 GROUP BY c", &[(&[5000.0], 20000.0, 200.0)], 0, 200.0, 197.0),
    ("g1 WHERE id <= 100 GROUP BY b", &[(&[300.0], 20000.0, 100.0)], 0, 100.0, 85.0),
    ("g1 WHERE id <= 5000 GROUP BY b, c", &[(&[300.0, 5000.0], 20000.0, 5000.0)], 0, 5000.0, 3418.0),
    ("g1 WHERE id <= 50 GROUP BY a, b", &[(&[7.0, 300.0], 20000.0, 50.0)], 0, 50.0, 49.0),
    ("g1 WHERE id <= 19000 GROUP BY c", &[(&[5000.0], 20000.0, 19000.0)], 0, 19000.0, 5000.0),
    ("g1 GROUP BY b, b + 1", &[(&[300.0], 20000.0, 20000.0)], 0, 20000.0, 300.0),
    ("g1 GROUP BY b + c", &[(&[300.0, 5000.0], 20000.0, 20000.0)], 0, 20000.0, 5000.0),
    ("g1 GROUP BY a > 3", &[], 1, 20000.0, 2.0),
    ("g1 GROUP BY a > 3, b", &[(&[300.0], 20000.0, 20000.0)], 1, 20000.0, 600.0),
    ("g1 GROUP BY a > 3, b < 5", &[], 2, 20000.0, 4.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a GROUP BY g1.b, g2.e", &[(&[300.0], 20000.0, 20000.0), (&[1200.0], 6000.0, 6000.0)], 0, 2400000.0, 360000.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a WHERE g2.id <= 600 GROUP BY g1.a, g2.e", &[(&[7.0], 20000.0, 20000.0), (&[1200.0], 6000.0, 600.0)], 0, 240000.0, 3437.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a GROUP BY g1.c, g2.e, g2.g1_a", &[(&[5000.0], 20000.0, 20000.0), (&[1200.0, 50.0], 6000.0, 6000.0)], 0, 2400000.0, 2400000.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a GROUP BY g1.a, g2.e", &[(&[7.0], 20000.0, 20000.0), (&[1200.0], 6000.0, 6000.0)], 0, 2400000.0, 8400.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a GROUP BY g1.d, g2.e", &[(&[90.0], 20000.0, 20000.0), (&[1200.0], 6000.0, 6000.0)], 0, 2400000.0, 108000.0),
    ("g1 JOIN g2 ON g2.g1_a = g1.a WHERE g1.id <= 4000 AND g2.id <= 3000 GROUP BY g1.d, g2.e", &[(&[90.0], 20000.0, 4000.0), (&[1200.0], 6000.0, 3000.0)], 0, 240000.0, 104580.0),
];

#[test]
fn estimates_of_groups_are_those_of_postgresql() {
    for (statement, tables, boolean_expressions, input_rows, expected) in POSTGRESQL_GROUP_ESTIMATES
    {
        let groups_of_tables = tables.iter().map(|(distinct, table_rows, rows)| {
            groups_of_table(distinct.iter().copied(), *table_rows, *rows)
        });
        let estimate = groups_of_query(groups_of_tables, *boolean_expressions, *input_rows);
        assert_eq!(estimate, *expected, "{statement}");
    }
}
