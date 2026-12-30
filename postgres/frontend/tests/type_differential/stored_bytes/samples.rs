//! The values that the test stores: fixed edge cases, random values, arrays of them, and results of
//! operators.

use super::super::generator::Lcg;
use super::server::ColumnType;

/// An expression to store in a column.
pub(super) struct Sample {
    pub(super) sql: String,
    /// Whether both programs can refuse the value: an operator can fail, and a value can be too
    /// large for a type modifier. Another value that both refuse is a mistake in this file.
    pub(super) can_fail: bool,
}

/// The samples of a type, or None for a type that has no edge cases here.
pub(super) fn samples_of(
    column: &ColumnType,
    r: &mut Lcg,
    random_values: usize,
) -> Option<Vec<Sample>> {
    let base = column.base.as_str();
    let mut texts: Vec<String> = edge_cases(base)?
        .iter()
        .map(|text| text.to_string())
        .collect();
    texts.extend(large_text(base));
    texts.extend((0..random_values).filter_map(|_| random_text(base, r)));
    let mut operators = operators(base);
    if column.is_array {
        texts = arrays_of(&texts, column.typdelim, r, random_values);
        operators = ARRAY_OPERATORS;
    }

    let mut samples = Vec::new();
    let mut add = |sql: String, can_fail: bool| {
        samples.push(Sample {
            sql,
            can_fail: can_fail || column.has_modifier,
        });
    };
    add("NULL".to_string(), false);
    for text in &texts {
        let value = format!("{}::{}", quoted(text), column.name);
        if !operators.is_empty() {
            let operator = r.pick(operators);
            add(operator.replace('$', &format!("({value})")), true);
        }
        add(value, false);
    }
    if column.name == "jsonb" {
        for value in LONG_JSONB {
            add(value.to_string(), false);
        }
    }
    if column.is_array && matches!(base, "float4" | "float8") {
        // The minus operator sets the sign bit of the NaN.
        add(format!("ARRAY[-('NaN'::{base}), 0.1::{base}, NULL]"), false);
        add(format!("ARRAY[-('NaN'::{base})]"), false);
    }
    Some(samples)
}

/// Each 32nd JEntry of a container has an offset in place of a length. These containers have more
/// children than that, of each kind.
const LONG_JSONB: &[&str] = &[
    "(SELECT jsonb_agg(i) FROM generate_series(1, 32) i)",
    "(SELECT jsonb_agg(i) FROM generate_series(1, 33) i)",
    "(SELECT jsonb_agg(repeat('x', i % 7)) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_agg(CASE i % 4 WHEN 0 THEN to_jsonb(i) WHEN 1 THEN '[1.5]' WHEN 2 THEN '\"ab\"'
                       ELSE 'null' END) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_object_agg('k' || i, i) FROM generate_series(1, 70) i)",
];

/// Texts of arrays whose elements have the texts `elements`.
fn arrays_of(elements: &[String], delimiter: char, r: &mut Lcg, count: usize) -> Vec<String> {
    let array = |elements: Vec<String>| format!("{{{}}}", elements.join(&delimiter.to_string()));
    let random_element = |r: &mut Lcg| {
        if r.one_in(5) {
            "NULL".to_string()
        } else {
            array_element(r.pick::<String>(elements))
        }
    };
    let mut arrays = vec!["{}".to_string(), "{NULL}".to_string()];
    // Each edge case is an element of some array.
    for pair in elements.chunks(2) {
        arrays.push(array(pair.iter().map(|text| array_element(text)).collect()));
    }
    // An array that PostgreSQL stores in the TOAST table.
    let many = (0..3000).map(|i| array_element(&elements[i % 2]));
    arrays.push(array(many.collect()));
    // Arrays with few elements that are not NULL, on both sides of a word of the null bitmap.
    for length in [63, 64, 65, 129, 700] {
        let sparse = (0..length).map(|i| {
            if i % 9 == 0 || i + 1 == length {
                random_element(r)
            } else {
                "NULL".to_string()
            }
        });
        arrays.push(array(sparse.collect()));
    }
    for _ in 0..count {
        // Nine elements need a second byte of the null bitmap.
        let most = if r.one_in(10) { 300 } else { 10 };
        let length = 1 + r.below(most);
        let row = |r: &mut Lcg| array((0..length).map(|_| random_element(r)).collect());
        arrays.push(match r.below(4) {
            // Two dimensions.
            0 => array((0..1 + r.below(3)).map(|_| row(r)).collect()),
            // A lower bound that is not 1.
            1 => {
                let lower = r.below(9) as i32 - 4;
                let upper = lower + length as i32 - 1;
                format!("[{lower}:{upper}]={}", row(r))
            }
            _ => row(r),
        });
    }
    arrays
}

/// The text of an array element that is not NULL.
fn array_element(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Expressions that make an array from the array `$`.
const ARRAY_OPERATORS: &[&str] = &[
    "$ || $",
    "$[1:2]",
    "$[2:]",
    "array_append($[:3], NULL)",
    "array_append($, $[1])",
    "array_prepend($[2], $)",
    "array_remove($[1:8], NULL)",
    "array_replace($, NULL, NULL)",
    "array_reverse($)",
    "trim_array($, 0)",
    "(SELECT array_agg(e) FROM unnest($) e)",
    "ARRAY[$, $]",
];

/// Expressions that make a value of the type `typname` from the value `$` of it.
fn operators(typname: &str) -> &'static [&'static str] {
    match typname {
        "numeric" => &[
            "$ + 1",
            "$ - $",
            "$ * $",
            "- $",
            "abs($)",
            "$ / 7",
            "round($, 2)",
            "trunc($, -2)",
            "$ % 10",
            "trim_scale($)",
            "sign($)",
            "sqrt(abs($))",
            "$ * 1e200",
            "$ * 1e-200",
        ],
        "int2" | "int4" | "int8" => &["- $", "abs($)", "$ / 3"],
        "float4" | "float8" => &["- $", "$ / 3", "$ * $", "abs($)"],
        "text" => &["$ || $", "upper($)", "left($, -1)", "repeat($, 3)"],
        "bytea" => &["$ || $", "substr($, 2)"],
        "varbit" => &["$ || $", "~ $", "$ << 3", "substring($ from 2)"],
        "path" => &["$ + point '(1,2)'", "popen($)", "pclose($)"],
        // polygon(5, circle($)) depends on the sine of the C library, whose last bit differs.
        "polygon" => &["polygon(box($))"],
        "interval" => &["- $", "$ + $", "justify_interval($)", "$ / 7"],
        "timestamptz" | "timestamp" => &["$ + interval '1 mon'"],
        "jsonb" => &[
            "$ || $",
            "jsonb_build_array($, $)",
            "jsonb_build_object('k', $, 'long key', 1)",
            "jsonb_strip_nulls($)",
            "to_jsonb($::text)",
            "$ #- '{a}'",
        ],
        _ => &[],
    }
}

/// Texts of values at the limits of the stored form of the type, or None for a type that the test
/// does not know.
fn edge_cases(typname: &str) -> Option<&'static [&'static str]> {
    Some(match typname {
        "bool" => &["t", "f"],
        "char" => &["A", "", "\\001", "\\377", " "],
        // Two values that follow each other are an array. An integer in an array has the smallest
        // width that holds the largest and the smallest element.
        "int2" => &[
            "127", "-128", "127", "128", "-128", "-129", "32767", "-32768",
        ],
        "int4" => &[
            "127",
            "-128",
            "127",
            "128",
            "-128",
            "-129",
            "32767",
            "-32768",
            "32767",
            "32768",
            "-32768",
            "-32769",
            "2147483647",
            "-2147483648",
        ],
        "int8" => &[
            "127",
            "-128",
            "127",
            "128",
            "-128",
            "-129",
            "32767",
            "-32768",
            "32767",
            "32768",
            "-32768",
            "-32769",
            "2147483647",
            "-2147483648",
            "2147483647",
            "2147483648",
            "-2147483648",
            "-2147483649",
            "9223372036854775807",
            "-9223372036854775808",
        ],
        "oid" | "xid" | "cid" => &["0", "1", "2147483648", "4294967295"],
        "xid8" => &["0", "9223372036854775808", "18446744073709551615"],
        "tid" => &["(0,0)", "(0,1)", "(65537,2)", "(4294967295,65535)"],
        "pg_lsn" => &["0/0", "1/2", "FFFFFFFF/FFFFFFFF"],
        "regproc" => &["-", "now", "1"],
        "regprocedure" => &["-", "abs(integer)", "1"],
        "regclass" => &["-", "pg_class", "4294967295"],
        "regtype" => &["-", "integer", "text[]"],
        "regrole" => &["-", "10"],
        "regnamespace" => &["-", "pg_catalog"],
        "float4" => &[
            "0",
            "-0",
            "1.5",
            "0.1",
            "NaN",
            "Infinity",
            "-Infinity",
            "3.4028235e38",
            "1e-45",
        ],
        "float8" => &[
            "0",
            "-0",
            "3",
            "0.1",
            "NaN",
            "Infinity",
            "-Infinity",
            "1.7976931348623157e308",
            "5e-324",
        ],
        // The short header holds a display scale to 63 and a weight from -64 to 63.
        "numeric" => &[
            "0",
            "0.00",
            "-0",
            "1",
            "-1",
            "9999",
            "10000",
            "10000.0000",
            "1.50",
            "0.0001",
            "0.00001",
            "NaN",
            "Infinity",
            "-Infinity",
            "1e255",
            "1e256",
            "-1e256",
            "1e300",
            "1e-252",
            "1e-256",
            "1e-260",
            "1e-63",
            "1e-64",
            "-1e-63",
            "0e-63",
            "0e-64",
            "5e-300",
            "123456789012345678901234567890.123456789",
        ],
        "money" => &["0", "12.34", "-0.01", "92233720368547758.07"],
        "text" | "varchar" | "refcursor" => {
            &["", " ", "a", "h\u{e9}", "NULL", "a\"b\\c'd", "日本語"]
        }
        "bpchar" => &["", " ", "ab  ", "h\u{e9}"],
        "name" => &[
            "",
            "a",
            "h\u{e9}",
            "a_name_of_sixty_three_bytes_____________________________________",
            "a_name_that_is_longer_than_sixty_three_bytes_is_cut_at_the_limit_of_it",
        ],
        "bytea" => &["", "\\x00", "\\x0102ff", "abc"],
        "json" => &["null", "{\"a\": 1, \"a\":2}", " [1 , 2] "],
        "jsonb" => &[
            "null",
            "true",
            "false",
            "\"\"",
            "\"a\"",
            "0",
            "-0.0",
            "1.50",
            "1e300",
            "1e-100",
            "[]",
            "{}",
            "[[]]",
            "[{}]",
            "{\"a\": []}",
            "{\"b\": 1, \"a\": 2, \"b\": 3}",
            "[1, \"b\", null, true]",
            "[\"a\", 1.5, \"bc\", 2, \"def\", 3, \"\", 4]",
            "{\"aa\": 1, \"b\": \"x\", \"\": null, \"ccc\": {\"d\": [1, 2.5]}}",
            "{\"\\u00e9\": \"\\n\\\"\"}",
        ],
        "date" => &[
            "2000-01-01",
            "4713-11-24 BC",
            "5874897-12-31",
            "infinity",
            "-infinity",
        ],
        "time" => &["00:00", "24:00", "23:59:59.999999"],
        "timetz" => &[
            "00:00+00",
            "24:00-15:59",
            "12:30:00.5+05:45",
            "00:00:01+15:59:59",
        ],
        "timestamp" | "timestamptz" => &[
            "2000-01-01 00:00",
            "1999-12-31 23:59:59.999999",
            "infinity",
            "-infinity",
            "4713-11-25 00:00 BC",
            "294276-12-30 12:00",
        ],
        "interval" => &[
            "0",
            "1 mon 2 days 00:00:01",
            "-1 mon +2 days -00:00:00.000001",
            "infinity",
            "-infinity",
            "178000000 years",
        ],
        "uuid" => &[
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ],
        "inet" => &[
            "10.0.0.1/8",
            "0.0.0.0/0",
            "255.255.255.255",
            "::1",
            "fe80::1/10",
            "::/0",
        ],
        "cidr" => &[
            "10.0.0.0/8",
            "0.0.0.0/0",
            "255.255.255.255",
            "::1/128",
            "fe80::/10",
        ],
        "macaddr" => &[
            "00:00:00:00:00:00",
            "08:00:2b:01:02:03",
            "ff:ff:ff:ff:ff:ff",
        ],
        "macaddr8" => &["00:00:00:00:00:00:00:00", "08:00:2b:01:02:03:04:05"],
        "bit" => &["0", "1", "10110", "10110111", "101101110"],
        "varbit" => &[
            "",
            "0",
            "1",
            "10110111",
            "101101110",
            "1011011101101101110110110111011011",
        ],
        "point" => &["(1,2)", "(-0,0)", "(NaN,Infinity)", "(1e300,5e-324)"],
        "line" => &["{1,2,3}", "{0,-1,0.5}", "[(1,2),(3,4)]", "{1,0,NaN}"],
        "lseg" => &["[(1,2),(3,4)]", "[(0,0),(0,0)]"],
        "box" => &["(1,2),(3,4)", "(3,4),(1,2)", "(1,4),(3,2)"],
        "path" => &[
            "[(1,2),(3,4)]",
            "((1,2),(3,4))",
            "[(1,2)]",
            "((1,2),(3,4),(5,0))",
        ],
        "polygon" => &[
            "((1,2))",
            "((1,2),(3,4),(5,0))",
            "((-1,-2),(3,4),(5,-9),(0,0))",
        ],
        "circle" => &["<(1,2),3>", "<(0,0),0>"],
        "int2vector" => &["", "1", "1 2", "-32768 0 32767"],
        "oidvector" => &["", "1", "1 2", "4294967295 0 3"],
        "aclitem" => &[
            "=r/postgres",
            "postgres=arwdDxtm/postgres",
            "postgres=r*w/postgres",
        ],
        "mood" => &["sad", "ok", "happy"],
        _ => return None,
    })
}

/// The text of a value that PostgreSQL stores in the TOAST table, for a type that has such values.
fn large_text(typname: &str) -> Option<String> {
    let join = |count: usize, separator: &str, item: &dyn Fn(usize) -> String| {
        (0..count).map(item).collect::<Vec<_>>().join(separator)
    };
    Some(match typname {
        "text" | "varchar" | "bpchar" | "refcursor" => join(3000, " ", &|i| (i * 7).to_string()),
        "bytea" => format!("\\x{}", "00ff10".repeat(5000)),
        "json" => format!("[{}]", join(3000, ",", &|i| i.to_string())),
        "jsonb" => {
            let pair = |i| format!("\"key {i}\": [{i}, \"{i}\", {{\"a\": {i}.50}}]");
            format!("{{{}}}", join(1000, ",", &pair))
        }
        "varbit" => "1011000".repeat(20_000),
        "path" | "polygon" => format!("({})", join(1000, ",", &|i| format!("({i},{})", i * i))),
        "numeric" => format!("{0}.{0}", "1234567890".repeat(1600)),
        _ => return None,
    })
}

/// The text of a random value, or None for a type whose edge cases are enough.
fn random_text(typname: &str, r: &mut Lcg) -> Option<String> {
    // Integers of each size.
    let bits = |r: &mut Lcg| random_u64(r) >> r.below(64);
    let sign = |r: &mut Lcg| if r.one_in(2) { "-" } else { "" };
    let float = |r: &mut Lcg| match r.below(3) {
        0 => format!("{}", r.below(2000) as f64 / 8.0 - 100.0),
        1 => format!("{:e}", (r.below(1 << 31) as f64 - 1e9) / 3.0),
        _ => format!("{}", r.below(100)),
    };
    let points = |r: &mut Lcg, count: usize| {
        let points: Vec<String> = (0..count)
            .map(|_| format!("({},{})", float(r), float(r)))
            .collect();
        points.join(",")
    };
    let time = |r: &mut Lcg| {
        let (h, m, s) = (r.below(24), r.below(60), r.below(60));
        format!("{h:02}:{m:02}:{s:02}.{:06}", r.below(1_000_000))
    };
    let date = |r: &mut Lcg| {
        let latest = if r.one_in(3) { 9999 } else { 2100 };
        let year = 1 + r.below(latest);
        format!("{year:04}-{:02}-{:02}", 1 + r.below(12), 1 + r.below(28))
    };
    let hex_bytes = |r: &mut Lcg, count: usize| -> String {
        (0..count)
            .map(|_| format!("{:02x}", r.below(256)))
            .collect()
    };
    Some(match typname {
        "int2" => (bits(r) as i16).to_string(),
        "int4" => (bits(r) as i32).to_string(),
        "int8" => (bits(r) as i64).to_string(),
        "oid" | "xid" | "cid" => (bits(r) as u32).to_string(),
        "xid8" => bits(r).to_string(),
        "tid" => format!("({},{})", bits(r) as u32, bits(r) as u16),
        "pg_lsn" => format!("{:X}/{:X}", bits(r) as u32, bits(r) as u32),
        // Each exponent has the same chance. The limits are the bits of infinity.
        "float4" => {
            let float = f32::from_bits(r.below(0x7f80_0000) as u32);
            format!("{}{float:e}", sign(r))
        }
        "float8" => {
            let float = f64::from_bits(random_u64(r) % 0x7ff0_0000_0000_0000);
            format!("{}{float:e}", sign(r))
        }
        "numeric" => random_numeric(r),
        "money" => format!("{}.{:02}", bits(r) as i32, r.below(100)),
        "text" | "varchar" | "bpchar" | "refcursor" | "name" => random_string(r),
        "bytea" => {
            let count = r.below(200);
            format!("\\x{}", hex_bytes(r, count))
        }
        "json" | "jsonb" => random_json(r, 3),
        "date" => date(r),
        "time" => time(r),
        "timetz" => format!(
            "{}{:+03}:{:02}",
            time(r),
            r.below(31) as i32 - 15,
            r.below(60)
        ),
        "timestamp" => format!("{} {}", date(r), time(r)),
        "timestamptz" => format!("{} {}{:+03}", date(r), time(r), r.below(25) as i32 - 12),
        "interval" => format!(
            "{} months {} days {} seconds {} microseconds",
            r.below(5000) as i32 - 2500,
            r.below(5000) as i32 - 2500,
            bits(r) as i32,
            r.below(1_000_000)
        ),
        "uuid" => hex_bytes(r, 16),
        "macaddr" => hex_bytes(r, 6),
        "macaddr8" => hex_bytes(r, 8),
        "inet" if r.one_in(2) => {
            let address = bits(r) as u32;
            format!("{}/{}", std::net::Ipv4Addr::from(address), r.below(33))
        }
        "inet" => {
            let address = u128::from(bits(r)) << 64 | u128::from(bits(r));
            format!("{}/{}", std::net::Ipv6Addr::from(address), r.below(129))
        }
        "cidr" => {
            let length = r.below(33) as u32;
            let mask = u32::MAX.checked_shl(32 - length).unwrap_or(0);
            format!(
                "{}/{length}",
                std::net::Ipv4Addr::from(bits(r) as u32 & mask)
            )
        }
        "bit" | "varbit" => (0..1 + r.below(70)).map(|_| *r.pick(&['0', '1'])).collect(),
        "point" => points(r, 1),
        "lseg" => format!("[{}]", points(r, 2)),
        "box" => points(r, 2),
        "path" | "polygon" => {
            let count = 1 + r.below(6);
            let open = typname == "path" && r.one_in(2);
            let points = points(r, count);
            if open {
                format!("[{points}]")
            } else {
                format!("({points})")
            }
        }
        "circle" => format!("<{},{}>", points(r, 1), r.below(100)),
        "line" => format!("{{{},{},{}}}", float(r), 1 + r.below(9), float(r)),
        "int2vector" | "oidvector" => {
            let numbers: Vec<String> = (0..r.below(12))
                .map(|_| r.below(32768).to_string())
                .collect();
            numbers.join(" ")
        }
        _ => return None,
    })
}

/// 64 random bits. A number of [Lcg] has 31.
fn random_u64(r: &mut Lcg) -> u64 {
    let mut bits = || r.below(1 << 31) as u64;
    bits() << 33 ^ bits() << 16 ^ bits()
}

fn random_numeric(r: &mut Lcg) -> String {
    let digits = |r: &mut Lcg, most: usize| -> String {
        // Zeros make groups of four digits that the stored form leaves out.
        let zeros = r.one_in(3);
        (0..r.below(most + 1))
            .map(|_| {
                if zeros && !r.one_in(8) {
                    '0'
                } else {
                    *r.pick(&['0', '1', '5', '9'])
                }
            })
            .collect()
    };
    let sign = if r.one_in(2) { "-" } else { "" };
    let (whole, fraction) = (digits(r, 40), digits(r, 70));
    let exponent = match r.below(3) {
        0 => format!("e{}", r.below(600) as i32 - 300),
        _ => String::new(),
    };
    format!("{sign}0{whole}.{fraction}0{exponent}")
}

fn random_string(r: &mut Lcg) -> String {
    let characters = [
        'a',
        'Z',
        '0',
        ' ',
        '\'',
        '"',
        '\\',
        ',',
        '{',
        '\u{e9}',
        '\u{65e5}',
        '\u{1f600}',
    ];
    let most = if r.one_in(4) { 200 } else { 12 };
    (0..r.below(most)).map(|_| *r.pick(&characters)).collect()
}

fn random_json(r: &mut Lcg, depth: usize) -> String {
    let string = |r: &mut Lcg| serde_json::Value::from(random_string(r)).to_string();
    match r.below(if depth == 0 { 4 } else { 7 }) {
        0 => r.pick(&["null", "true", "false"]).to_string(),
        1 => json_number(&random_numeric(r)),
        2 | 3 => string(r),
        4 => {
            let items: Vec<String> = (0..random_count(r))
                .map(|_| random_json(r, depth - 1))
                .collect();
            format!("[{}]", items.join(","))
        }
        _ => {
            let pairs: Vec<String> = (0..random_count(r))
                .map(|_| format!("{}:{}", string(r), random_json(r, depth - 1)))
                .collect();
            format!("{{{}}}", pairs.join(","))
        }
    }
}

/// The number of children of a `jsonb` container. Each 32nd child has an offset in its `JEntry`, and
/// the others have a length.
fn random_count(r: &mut Lcg) -> usize {
    let most = if r.one_in(10) { 80 } else { 6 };
    r.below(most)
}

/// `numeric` without the zeros before its first digit, which JSON does not allow.
fn json_number(numeric: &str) -> String {
    let (sign, digits) = match numeric.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", numeric),
    };
    let digits = digits.trim_start_matches('0');
    let zero = if digits.starts_with(|c: char| c.is_ascii_digit()) {
        ""
    } else {
        "0"
    };
    format!("{sign}{zero}{digits}")
}

/// A string constant of SQL.
pub(super) fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}
