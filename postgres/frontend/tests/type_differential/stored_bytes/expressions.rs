//! Expressions that make values with a function, an operator or a constructor, and not with the input
//! function of the type.

/// Expressions that make an array from the array `$`.
pub(super) const ARRAY_OPERATORS: &[&str] = &[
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
pub(super) fn operators(typname: &str) -> &'static [&'static str] {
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

/// Expressions that make a value of the type `typname`, or an array of it, without a text of that
/// type. The casts of pg_cast are not here: the test makes them from the edge cases.
pub(super) fn constructors(typname: &str, is_array: bool) -> &'static [&'static str] {
    if is_array {
        return array_constructors(typname);
    }
    match typname {
        "numeric" => &[
            "(SELECT sum(i) FROM generate_series(1::int8, 10) i)",
            "(SELECT avg(i) FROM generate_series(1, 4) i)",
            "extract(epoch FROM interval '1.5 s')",
            "to_number('-12,345.67', 'S99G999D99')",
            "power(2::numeric, 100)",
            "factorial(30)",
        ],
        "bytea" => &[
            "decode('AAEC', 'base64')",
            "convert_to('h\u{e9}', 'UTF8')",
            "sha256('abc')",
            "set_byte('\\x0102'::bytea, 0, 255)",
            "overlay('\\x010203'::bytea PLACING '\\xff'::bytea FROM 2)",
            "int4send(1)",
        ],
        "bit" => &[
            "B'10110111011' << 3",
            "B'10110111011' >> 3",
            "~ B'10110111011'",
            "B'10110111011' & B'01110111010'",
            "B'10110111011' | B'01110111010'",
            "B'10110111011' # B'01110111010'",
            "set_bit(B'10110111011', 1, 1)",
        ],
        "varbit" => &["overlay(B'10110111011' PLACING B'000' FROM 2)"],
        "point" => &[
            "point(1, 2)",
            "center(box '(1,2),(3,5)')",
            "lseg '[(0,0),(2,2)]' # lseg '[(0,2),(2,0)]'",
            "point '(1,2)' + point '(3,4)'",
            "point '(5,5)' ## lseg '[(0,0),(2,0)]'",
        ],
        "lseg" => &[
            "lseg(point '(1,2)', point '(3,4)')",
            "diagonal(box '(1,2),(3,5)')",
        ],
        "line" => &["line(point '(1,2)', point '(3,5)')"],
        "box" => &[
            "box(point '(1,5)', point '(3,2)')",
            "box '(0,0),(2,2)' # box '(1,1),(3,3)'",
            "bound_box(box '(0,0),(1,1)', box '(3,3),(4,4)')",
            "box '(0,0),(2,2)' + point '(1,1)'",
        ],
        "circle" => &[
            "circle(point '(1,2)', 3)",
            "circle '<(1,2),3>' + point '(1,1)'",
        ],
        "path" => &["path '[(1,2),(3,4)]' + path '[(5,6)]'"],
        "inet" => &[
            "inet '10.0.0.1/8' + 5",
            "inet '::1' + 5",
            "set_masklen(inet '10.0.0.1/8', 16)",
            "broadcast(inet '10.0.0.1/8')",
            "netmask(inet '10.0.0.1/8')",
            "hostmask(inet 'fe80::1/10')",
            "~ inet '10.0.0.1'",
            "inet '10.0.0.1' | inet '0.0.0.6'",
        ],
        "cidr" => &[
            "network(inet '10.0.0.1/8')",
            "set_masklen(cidr '10.0.0.0/8', 4)",
            "inet_merge(inet '10.0.0.1', inet '10.1.0.1')",
        ],
        "macaddr" => &[
            "trunc(macaddr '08:00:2b:01:02:03')",
            "~ macaddr '08:00:2b:01:02:03'",
        ],
        "macaddr8" => &[
            "trunc(macaddr8 '08:00:2b:01:02:03:04:05')",
            "macaddr8_set7bit('08:00:2b:01:02:03:04:05')",
        ],
        "date" => &[
            "make_date(-44, 3, 15)",
            "date '2000-01-01' + 31",
            "to_date('2024-060', 'YYYY-DDD')",
        ],
        "time" => &["make_time(1, 2, 3.5)", "time '23:00' + interval '2 h'"],
        "timetz" => &[
            "timetz '23:00+02' + interval '2 h'",
            "timezone(interval '-3 h', timetz '23:00+02')",
        ],
        "timestamp" => &[
            "make_timestamp(1999, 12, 31, 23, 59, 59.5)",
            "date '2000-01-01' + time '01:02'",
            "date_trunc('month', timestamp '2024-05-06 07:08')",
            "timestamptz '2000-01-01 00:00+02' AT TIME ZONE 'UTC'",
        ],
        "timestamptz" => &[
            "to_timestamp(1.5)",
            "timestamp '2000-01-01' AT TIME ZONE '+02'",
        ],
        "interval" => &[
            "make_interval(1, 2, 3, 4, 5, 6, 7.5)",
            "age(timestamp '2024-05-06', timestamp '2020-07-08')",
            "timestamp '2024-05-06' - timestamp '2020-07-08'",
            "(SELECT sum(i * interval '1 mon 1 s') FROM generate_series(1, 3) i)",
        ],
        "money" => &[
            "money '1.50' * 3",
            "money '1.00' / 3",
            "money '1.50' - money '2'",
        ],
        "bpchar" => &["substring('abc  '::bpchar FROM 2)::bpchar"],
        "name" => &["(SELECT typname FROM pg_type WHERE oid = 16)"],
        "json" => &[
            "json_build_object('a', 1.50)",
            "array_to_json(ARRAY[1, 2])",
            "to_json(1.50)",
        ],
        "jsonb" => &[
            "to_jsonb(1.50)",
            "to_jsonb(ARRAY[1.5, NULL])",
            "jsonb_object('{a,1,b,2}')",
            "jsonb_set('{\"a\": [1, 2]}', '{a,0}', '1.50')",
            "jsonb_insert('{\"a\": [1, 2]}', '{a,1}', '\"x\"')",
            "'[1, \"b\", 2.5]'::jsonb - 1",
            "'{\"a\": {\"b\": 1.5}}'::jsonb -> 'a'",
            // Each 32nd JEntry of a container has an offset in place of a length. These containers
            // have more children than that, of each kind.
    "(SELECT jsonb_agg(i) FROM generate_series(1, 32) i)",
    "(SELECT jsonb_agg(i) FROM generate_series(1, 33) i)",
    "(SELECT jsonb_agg(repeat('x', i % 7)) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_agg(CASE i % 4 WHEN 0 THEN to_jsonb(i) WHEN 1 THEN '[1.5]' WHEN 2 THEN '\"ab\"'
                       ELSE 'null' END) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_object_agg('k' || i, i) FROM generate_series(1, 70) i)",
        ],
        "aclitem" => &["makeaclitem(10, 10, 'SELECT', true)"],
        "oidvector" => &["(SELECT proargtypes FROM pg_proc WHERE oid = 'int4pl'::regproc)"],
        _ => &[],
    }
}

fn array_constructors(typname: &str) -> &'static [&'static str] {
    match typname {
        "int4" => &[
            "array_fill(7, ARRAY[2, 3], ARRAY[0, -1])",
            "array_fill(NULL::int4, ARRAY[9])",
            "array_positions(ARRAY['a', 'b', 'a'], 'a')",
            "(SELECT array_agg(i) FROM generate_series(1, 300) i)",
            "(SELECT array_agg(ARRAY[i, NULL]) FROM generate_series(1, 9) i)",
            "ARRAY[1.6, 300]::int4[]",
        ],
        "int2" => &["'1 2 3'::int2vector::int2[]", "ARRAY[1, 300]::int2[]"],
        "oid" => &["'1 2 3'::oidvector::oid[]"],
        "text" => &[
            "string_to_array('a,b,,c', ',', '')",
            "regexp_split_to_array('a b  c', ' +')",
            "ARRAY[1, NULL, 300]::text[]",
        ],
        "numeric" => &["ARRAY[1, NULL, 10000]::numeric[]", "ARRAY[1.5, 2]"],
        // The minus operator sets the sign bit of the NaN.
        "float4" => &[
            "ARRAY[0.1, 1.5]::float8[]::float4[]",
            "ARRAY[-('NaN'::float4), 0.1::float4, NULL]",
            "ARRAY[-('NaN'::float4)]",
        ],
        "float8" => &[
            "ARRAY[0.1, 1.5]::float4[]::float8[]",
            "ARRAY[1, 2]::float8[]",
            "ARRAY[-('NaN'::float8), 0.1::float8, NULL]",
            "ARRAY[-('NaN'::float8)]",
        ],
        "aclitem" => &["acldefault('r', 10)"],
        _ => &[],
    }
}
