//! The results of the functions of `json.c` and `jsonb.c` that read arrays,
//! dates and timestamps, on PostgreSQL 18.7. The tests of `json.rs` compare
//! the ports with them.
//!
//! A script made this file from queries on the reference server. Each
//! result is `Ok` with the value, where None is NULL, or `Err` with the
//! SQLSTATE, the message, the DETAIL and the HINT of the error.

use turso_pg_catalog::Oid;

use crate::functions::jsonfuncs::test_values::Expected;

/// For each element type and text of an array: `to_json(array)::text`,
/// `array_to_json(array, true)::text` and `to_jsonb(array)::text`.
pub(super) const ARRAYS: &[(Oid, &str, [Expected; 3])] = &[
    (23, "{1,2,NULL,-3}", [Ok(Some("[1,2,null,-3]")), Ok(Some("[1,\n 2,\n null,\n -3]")), Ok(Some("[1, 2, null, -3]"))]),
    (23, "{}", [Ok(Some("[]")), Ok(Some("[]")), Ok(Some("[]"))]),
    (23, "{{1,2},{3,NULL}}", [Ok(Some("[[1,2],[3,null]]")), Ok(Some("[[1,2],\n [3,null]]")), Ok(Some("[[1, 2], [3, null]]"))]),
    (23, "{{{1,2},{3,4}},{{5,6},{7,8}}}", [Ok(Some("[[[1,2],[3,4]],[[5,6],[7,8]]]")), Ok(Some("[[[1,2],[3,4]],\n [[5,6],[7,8]]]")), Ok(Some("[[[1, 2], [3, 4]], [[5, 6], [7, 8]]]"))]),
    (23, "[5:6]={7,8}", [Ok(Some("[7,8]")), Ok(Some("[7,\n 8]")), Ok(Some("[7, 8]"))]),
    (23, "{NULL}", [Ok(Some("[null]")), Ok(Some("[null]")), Ok(Some("[null]"))]),
    (21, "{1,32767}", [Ok(Some("[1,32767]")), Ok(Some("[1,\n 32767]")), Ok(Some("[1, 32767]"))]),
    (20, "{9223372036854775807}", [Ok(Some("[9223372036854775807]")), Ok(Some("[9223372036854775807]")), Ok(Some("[9223372036854775807]"))]),
    (25, "{a,\"b c\",NULL,\"\",\"x\\\"y\",\"t\tn\",é}", [Ok(Some("[\"a\",\"b c\",null,\"\",\"x\\\"y\",\"t\\tn\",\"é\"]")), Ok(Some("[\"a\",\n \"b c\",\n null,\n \"\",\n \"x\\\"y\",\n \"t\\tn\",\n \"é\"]")), Ok(Some("[\"a\", \"b c\", null, \"\", \"x\\\"y\", \"t\\tn\", \"é\"]"))]),
    (25, "{{a},{b}}", [Ok(Some("[[\"a\"],[\"b\"]]")), Ok(Some("[[\"a\"],\n [\"b\"]]")), Ok(Some("[[\"a\"], [\"b\"]]"))]),
    (16, "{t,f,NULL}", [Ok(Some("[true,false,null]")), Ok(Some("[true,\n false,\n null]")), Ok(Some("[true, false, null]"))]),
    (1700, "{1.50,NaN,-Infinity,0.00001,1e30}", [Ok(Some("[1.50,\"NaN\",\"-Infinity\",0.00001,1000000000000000000000000000000]")), Ok(Some("[1.50,\n \"NaN\",\n \"-Infinity\",\n 0.00001,\n 1000000000000000000000000000000]")), Ok(Some("[1.50, \"NaN\", \"-Infinity\", 0.00001, 1000000000000000000000000000000]"))]),
    (701, "{1.5,NaN,-Infinity,1e300,-0}", [Ok(Some("[1.5,\"NaN\",\"-Infinity\",1e+300,-0]")), Ok(Some("[1.5,\n \"NaN\",\n \"-Infinity\",\n 1e+300,\n -0]")), Ok(Some("[1.5, \"NaN\", \"-Infinity\", 1000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000, 0]"))]),
    (700, "{1.1,Infinity}", [Ok(Some("[1.1,\"Infinity\"]")), Ok(Some("[1.1,\n \"Infinity\"]")), Ok(Some("[1.1, \"Infinity\"]"))]),
    (114, "{\"{\\\"b\\\": 1, \\\"a\\\":[1 , 2]}\",null,\"\\\"s\\\"\",\"null\"}", [Ok(Some("[{\"b\": 1, \"a\":[1 , 2]},null,\"s\",null]")), Ok(Some("[{\"b\": 1, \"a\":[1 , 2]},\n null,\n \"s\",\n null]")), Ok(Some("[{\"a\": [1, 2], \"b\": 1}, null, \"s\", null]"))]),
    (3802, "{\"{\\\"b\\\": 1, \\\"a\\\":[1 , 2]}\",null,\"\\\"s\\\"\",\"null\",\"[]\",\"{}\"}", [Ok(Some("[{\"a\": [1, 2], \"b\": 1},null,\"s\",null,[],{}]")), Ok(Some("[{\"a\": [1, 2], \"b\": 1},\n null,\n \"s\",\n null,\n [],\n {}]")), Ok(Some("[{\"a\": [1, 2], \"b\": 1}, null, \"s\", null, [], {}]"))]),
    (3802, "{{\"[1,[2]]\",\"3\"},{\"{\\\"k\\\":{}}\",\"true\"}}", [Ok(Some("[[[1, [2]],3],[{\"k\": {}},true]]")), Ok(Some("[[[1, [2]],3],\n [{\"k\": {}},true]]")), Ok(Some("[[[1, [2]], 3], [{\"k\": {}}, true]]"))]),
    (1082, "{2024-02-29,0044-03-15 BC,infinity,NULL}", [Ok(Some("[\"2024-02-29\",\"0044-03-15 BC\",\"infinity\",null]")), Ok(Some("[\"2024-02-29\",\n \"0044-03-15 BC\",\n \"infinity\",\n null]")), Ok(Some("[\"2024-02-29\", \"0044-03-15 BC\", \"infinity\", null]"))]),
    (1114, "{2024-02-29 13:14:15.123456,-infinity}", [Ok(Some("[\"2024-02-29T13:14:15.123456\",\"-infinity\"]")), Ok(Some("[\"2024-02-29T13:14:15.123456\",\n \"-infinity\"]")), Ok(Some("[\"2024-02-29T13:14:15.123456\", \"-infinity\"]"))]),
    (1184, "{2024-07-01 12:00:00+00,2024-01-01 00:00:00.5+00}", [Ok(Some("[\"2024-07-01T08:00:00-04:00\",\"2023-12-31T19:00:00.5-05:00\"]")), Ok(Some("[\"2024-07-01T08:00:00-04:00\",\n \"2023-12-31T19:00:00.5-05:00\"]")), Ok(Some("[\"2024-07-01T08:00:00-04:00\", \"2023-12-31T19:00:00.5-05:00\"]"))]),
    (1083, "{12:34:56.7}", [Ok(Some("[\"12:34:56.7\"]")), Ok(Some("[\"12:34:56.7\"]")), Ok(Some("[\"12:34:56.7\"]"))]),
    (1266, "{12:34:56+02}", [Ok(Some("[\"12:34:56+02\"]")), Ok(Some("[\"12:34:56+02\"]")), Ok(Some("[\"12:34:56+02\"]"))]),
    (1186, "{1 day 02:03:04,1 mon}", [Ok(Some("[\"1 day 02:03:04\",\"1 mon\"]")), Ok(Some("[\"1 day 02:03:04\",\n \"1 mon\"]")), Ok(Some("[\"1 day 02:03:04\", \"1 mon\"]"))]),
    (17, "{\"\\\\xdead\"}", [Ok(Some("[\"\\\\xdead\"]")), Ok(Some("[\"\\\\xdead\"]")), Ok(Some("[\"\\\\xdead\"]"))]),
    (1043, "{ab,c}", [Ok(Some("[\"ab\",\"c\"]")), Ok(Some("[\"ab\",\n \"c\"]")), Ok(Some("[\"ab\", \"c\"]"))]),
    (1042, "{\"a  \",b}", [Ok(Some("[\"a  \",\"b\"]")), Ok(Some("[\"a  \",\n \"b\"]")), Ok(Some("[\"a  \", \"b\"]"))]),
    (19, "{abc}", [Ok(Some("[\"abc\"]")), Ok(Some("[\"abc\"]")), Ok(Some("[\"abc\"]"))]),
    (18, "{x}", [Ok(Some("[\"x\"]")), Ok(Some("[\"x\"]")), Ok(Some("[\"x\"]"))]),
    (26, "{1,2}", [Ok(Some("[\"1\",\"2\"]")), Ok(Some("[\"1\",\n \"2\"]")), Ok(Some("[\"1\", \"2\"]"))]),
    (2950, "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", [Ok(Some("[\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\"]")), Ok(Some("[\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\"]")), Ok(Some("[\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\"]"))]),
    (869, "{10.0.0.1/8}", [Ok(Some("[\"10.0.0.1/8\"]")), Ok(Some("[\"10.0.0.1/8\"]")), Ok(Some("[\"10.0.0.1/8\"]"))]),
    (30, "{\"1 2\",3}", [Ok(Some("[[\"1\",\"2\"],[\"3\"]]")), Ok(Some("[[\"1\",\"2\"],\n [\"3\"]]")), Ok(Some("[[\"1\", \"2\"], [\"3\"]]"))]),
    (22, "{\"1 2\"}", [Ok(Some("[[1,2]]")), Ok(Some("[[1,2]]")), Ok(Some("[[1, 2]]"))]),
    (1560, "{1,0}", [Ok(Some("[\"1\",\"0\"]")), Ok(Some("[\"1\",\n \"0\"]")), Ok(Some("[\"1\", \"0\"]"))]),
    (600, "{\"(1,2)\"}", [Ok(Some("[\"(1,2)\"]")), Ok(Some("[\"(1,2)\"]")), Ok(Some("[\"(1,2)\"]"))]),
];

/// For each type, text of a value, `TimeZone` and `DateStyle`: the texts
/// of `to_json(value)`, of `to_jsonb(value)` and of
/// `jsonb_build_object(value, 1)`.
pub(super) const DATETIMES: &[(Oid, &str, &str, &str, [Expected; 3])] = &[
    (
        1082,
        "2014-05-28",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("{\"2014-05-28\": 1}")),
        ],
    ),
    (
        1082,
        "2014-05-28",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("{\"2014-05-28\": 1}")),
        ],
    ),
    (
        1082,
        "2014-05-28",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("{\"2014-05-28\": 1}")),
        ],
    ),
    (
        1082,
        "2014-05-28",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("\"2014-05-28\"")),
            Ok(Some("{\"2014-05-28\": 1}")),
        ],
    ),
    (
        1082,
        "0001-01-01",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("{\"0001-01-01\": 1}")),
        ],
    ),
    (
        1082,
        "0001-01-01",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("{\"0001-01-01\": 1}")),
        ],
    ),
    (
        1082,
        "0001-01-01",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("{\"0001-01-01\": 1}")),
        ],
    ),
    (
        1082,
        "0001-01-01",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("\"0001-01-01\"")),
            Ok(Some("{\"0001-01-01\": 1}")),
        ],
    ),
    (
        1082,
        "0002-12-31 BC",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("{\"0002-12-31 BC\": 1}")),
        ],
    ),
    (
        1082,
        "0002-12-31 BC",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("{\"0002-12-31 BC\": 1}")),
        ],
    ),
    (
        1082,
        "0002-12-31 BC",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("{\"0002-12-31 BC\": 1}")),
        ],
    ),
    (
        1082,
        "0002-12-31 BC",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("\"0002-12-31 BC\"")),
            Ok(Some("{\"0002-12-31 BC\": 1}")),
        ],
    ),
    (
        1082,
        "4714-11-24 BC",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("{\"4714-11-24 BC\": 1}")),
        ],
    ),
    (
        1082,
        "4714-11-24 BC",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("{\"4714-11-24 BC\": 1}")),
        ],
    ),
    (
        1082,
        "4714-11-24 BC",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("{\"4714-11-24 BC\": 1}")),
        ],
    ),
    (
        1082,
        "4714-11-24 BC",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("\"4714-11-24 BC\"")),
            Ok(Some("{\"4714-11-24 BC\": 1}")),
        ],
    ),
    (
        1082,
        "5874897-12-31",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("{\"5874897-12-31\": 1}")),
        ],
    ),
    (
        1082,
        "5874897-12-31",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("{\"5874897-12-31\": 1}")),
        ],
    ),
    (
        1082,
        "5874897-12-31",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("{\"5874897-12-31\": 1}")),
        ],
    ),
    (
        1082,
        "5874897-12-31",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("\"5874897-12-31\"")),
            Ok(Some("{\"5874897-12-31\": 1}")),
        ],
    ),
    (
        1082,
        "infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1082,
        "infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1082,
        "infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1082,
        "infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1082,
        "-infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1082,
        "-infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1082,
        "-infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1082,
        "-infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28T12:22:35.614298",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("{\"2014-05-28T12:22:35.614298\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28T12:22:35.614298",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("{\"2014-05-28T12:22:35.614298\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28T12:22:35.614298",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("{\"2014-05-28T12:22:35.614298\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28T12:22:35.614298",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("\"2014-05-28T12:22:35.614298\"")),
            Ok(Some("{\"2014-05-28T12:22:35.614298\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28 12:22:35",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("{\"2014-05-28T12:22:35\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28 12:22:35",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("{\"2014-05-28T12:22:35\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28 12:22:35",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("{\"2014-05-28T12:22:35\": 1}")),
        ],
    ),
    (
        1114,
        "2014-05-28 12:22:35",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("\"2014-05-28T12:22:35\"")),
            Ok(Some("{\"2014-05-28T12:22:35\": 1}")),
        ],
    ),
    (
        1114,
        "0044-03-15 01:02:03.5 BC",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("{\"0044-03-15T01:02:03.5 BC\": 1}")),
        ],
    ),
    (
        1114,
        "0044-03-15 01:02:03.5 BC",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("{\"0044-03-15T01:02:03.5 BC\": 1}")),
        ],
    ),
    (
        1114,
        "0044-03-15 01:02:03.5 BC",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("{\"0044-03-15T01:02:03.5 BC\": 1}")),
        ],
    ),
    (
        1114,
        "0044-03-15 01:02:03.5 BC",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("\"0044-03-15T01:02:03.5 BC\"")),
            Ok(Some("{\"0044-03-15T01:02:03.5 BC\": 1}")),
        ],
    ),
    (
        1114,
        "294276-12-31 23:59:59.999999",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("{\"294276-12-31T23:59:59.999999\": 1}")),
        ],
    ),
    (
        1114,
        "294276-12-31 23:59:59.999999",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("{\"294276-12-31T23:59:59.999999\": 1}")),
        ],
    ),
    (
        1114,
        "294276-12-31 23:59:59.999999",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("{\"294276-12-31T23:59:59.999999\": 1}")),
        ],
    ),
    (
        1114,
        "294276-12-31 23:59:59.999999",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("\"294276-12-31T23:59:59.999999\"")),
            Ok(Some("{\"294276-12-31T23:59:59.999999\": 1}")),
        ],
    ),
    (
        1114,
        "infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1114,
        "infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1114,
        "infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1114,
        "infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1114,
        "-infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1114,
        "-infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1114,
        "-infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1114,
        "-infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1184,
        "2014-05-28T12:22:35.614298-04",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"2014-05-28T16:22:35.614298+00:00\"")),
            Ok(Some("\"2014-05-28T16:22:35.614298+00:00\"")),
            Ok(Some("{\"2014-05-28T16:22:35.614298+00:00\": 1}")),
        ],
    ),
    (
        1184,
        "2014-05-28T12:22:35.614298-04",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"2014-05-28T12:22:35.614298-04:00\"")),
            Ok(Some("\"2014-05-28T12:22:35.614298-04:00\"")),
            Ok(Some("{\"2014-05-28T12:22:35.614298-04:00\": 1}")),
        ],
    ),
    (
        1184,
        "2014-05-28T12:22:35.614298-04",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"2014-05-28T21:52:35.614298+05:30\"")),
            Ok(Some("\"2014-05-28T21:52:35.614298+05:30\"")),
            Ok(Some("{\"2014-05-28T21:52:35.614298+05:30\": 1}")),
        ],
    ),
    (
        1184,
        "2014-05-28T12:22:35.614298-04",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"2014-05-28T11:52:35.614298-04:30\"")),
            Ok(Some("\"2014-05-28T11:52:35.614298-04:30\"")),
            Ok(Some("{\"2014-05-28T11:52:35.614298-04:30\": 1}")),
        ],
    ),
    (
        1184,
        "2014-12-28 12:22:35.1+00",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"2014-12-28T12:22:35.1+00:00\"")),
            Ok(Some("\"2014-12-28T12:22:35.1+00:00\"")),
            Ok(Some("{\"2014-12-28T12:22:35.1+00:00\": 1}")),
        ],
    ),
    (
        1184,
        "2014-12-28 12:22:35.1+00",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"2014-12-28T07:22:35.1-05:00\"")),
            Ok(Some("\"2014-12-28T07:22:35.1-05:00\"")),
            Ok(Some("{\"2014-12-28T07:22:35.1-05:00\": 1}")),
        ],
    ),
    (
        1184,
        "2014-12-28 12:22:35.1+00",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"2014-12-28T17:52:35.1+05:30\"")),
            Ok(Some("\"2014-12-28T17:52:35.1+05:30\"")),
            Ok(Some("{\"2014-12-28T17:52:35.1+05:30\": 1}")),
        ],
    ),
    (
        1184,
        "2014-12-28 12:22:35.1+00",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"2014-12-28T07:52:35.1-04:30\"")),
            Ok(Some("\"2014-12-28T07:52:35.1-04:30\"")),
            Ok(Some("{\"2014-12-28T07:52:35.1-04:30\": 1}")),
        ],
    ),
    (
        1184,
        "1800-01-01 00:00:00+00",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"1800-01-01T00:00:00+00:00\"")),
            Ok(Some("\"1800-01-01T00:00:00+00:00\"")),
            Ok(Some("{\"1800-01-01T00:00:00+00:00\": 1}")),
        ],
    ),
    (
        1184,
        "1800-01-01 00:00:00+00",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"1799-12-31T19:03:58-04:56:02\"")),
            Ok(Some("\"1799-12-31T19:03:58-04:56:02\"")),
            Ok(Some("{\"1799-12-31T19:03:58-04:56:02\": 1}")),
        ],
    ),
    (
        1184,
        "1800-01-01 00:00:00+00",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"1800-01-01T05:53:28+05:53:28\"")),
            Ok(Some("\"1800-01-01T05:53:28+05:53:28\"")),
            Ok(Some("{\"1800-01-01T05:53:28+05:53:28\": 1}")),
        ],
    ),
    (
        1184,
        "1800-01-01 00:00:00+00",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"1799-12-31T19:32:16-04:27:44\"")),
            Ok(Some("\"1799-12-31T19:32:16-04:27:44\"")),
            Ok(Some("{\"1799-12-31T19:32:16-04:27:44\": 1}")),
        ],
    ),
    (
        1184,
        "0044-03-15 01:02:03 BC +00",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"0044-03-15T01:02:03+00:00 BC\"")),
            Ok(Some("\"0044-03-15T01:02:03+00:00 BC\"")),
            Ok(Some("{\"0044-03-15T01:02:03+00:00 BC\": 1}")),
        ],
    ),
    (
        1184,
        "0044-03-15 01:02:03 BC +00",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"0044-03-14T20:06:01-04:56:02 BC\"")),
            Ok(Some("\"0044-03-14T20:06:01-04:56:02 BC\"")),
            Ok(Some("{\"0044-03-14T20:06:01-04:56:02 BC\": 1}")),
        ],
    ),
    (
        1184,
        "0044-03-15 01:02:03 BC +00",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"0044-03-15T06:55:31+05:53:28 BC\"")),
            Ok(Some("\"0044-03-15T06:55:31+05:53:28 BC\"")),
            Ok(Some("{\"0044-03-15T06:55:31+05:53:28 BC\": 1}")),
        ],
    ),
    (
        1184,
        "0044-03-15 01:02:03 BC +00",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"0044-03-14T20:34:19-04:27:44 BC\"")),
            Ok(Some("\"0044-03-14T20:34:19-04:27:44 BC\"")),
            Ok(Some("{\"0044-03-14T20:34:19-04:27:44 BC\": 1}")),
        ],
    ),
    (
        1184,
        "infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1184,
        "infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1184,
        "infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1184,
        "infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"infinity\"")),
            Ok(Some("\"infinity\"")),
            Ok(Some("{\"infinity\": 1}")),
        ],
    ),
    (
        1184,
        "-infinity",
        "Etc/UTC",
        "ISO, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1184,
        "-infinity",
        "America/New_York",
        "Postgres, DMY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1184,
        "-infinity",
        "Asia/Kolkata",
        "German, YMD",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
    (
        1184,
        "-infinity",
        "America/Caracas",
        "SQL, MDY",
        [
            Ok(Some("\"-infinity\"")),
            Ok(Some("\"-infinity\"")),
            Ok(Some("{\"-infinity\": 1}")),
        ],
    ),
];

/// For each text of a `text[]`: the texts of `json_object(array)` and of
/// `jsonb_object(array)`.
pub(super) const OBJECTS: &[(&str, [Expected; 2])] = &[
    ("{}", [Ok(Some("{}")), Ok(Some("{}"))]),
    (
        "{a,1,b,2,3,NULL,\"d e f\",\"a b c\"}",
        [
            Ok(Some(
                "{\"a\" : \"1\", \"b\" : \"2\", \"3\" : null, \"d e f\" : \"a b c\"}",
            )),
            Ok(Some(
                "{\"3\": null, \"a\": \"1\", \"b\": \"2\", \"d e f\": \"a b c\"}",
            )),
        ],
    ),
    (
        "{{a,1},{b,2},{3,NULL},{\"d e f\",\"a b c\"}}",
        [
            Ok(Some(
                "{\"a\" : \"1\", \"b\" : \"2\", \"3\" : null, \"d e f\" : \"a b c\"}",
            )),
            Ok(Some(
                "{\"3\": null, \"a\": \"1\", \"b\": \"2\", \"d e f\": \"a b c\"}",
            )),
        ],
    ),
    (
        "{a,b,c}",
        [
            Err(("2202E", "array must have even number of elements", "", "")),
            Err(("2202E", "array must have even number of elements", "", "")),
        ],
    ),
    (
        "{{a},{b}}",
        [
            Err(("2202E", "array must have two columns", "", "")),
            Err(("2202E", "array must have two columns", "", "")),
        ],
    ),
    (
        "{{a,b,c},{b,c,d}}",
        [
            Err(("2202E", "array must have two columns", "", "")),
            Err(("2202E", "array must have two columns", "", "")),
        ],
    ),
    (
        "{{{a,b},{c,d}},{{b,c},{d,e}}}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{{{a,b}}}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{a,1,NULL,2}",
        [
            Err(("22004", "null value not allowed for object key", "", "")),
            Err(("22004", "null value not allowed for object key", "", "")),
        ],
    ),
    (
        "{{a,1},{NULL,2}}",
        [
            Err(("22004", "null value not allowed for object key", "", "")),
            Err(("22004", "null value not allowed for object key", "", "")),
        ],
    ),
    (
        "{a,1,a,2}",
        [
            Ok(Some("{\"a\" : \"1\", \"a\" : \"2\"}")),
            Ok(Some("{\"a\": \"2\"}")),
        ],
    ),
    (
        "{\"\",1}",
        [Ok(Some("{\"\" : \"1\"}")), Ok(Some("{\"\": \"1\"}"))],
    ),
    (
        "[3:4]={k,v}",
        [Ok(Some("{\"k\" : \"v\"}")), Ok(Some("{\"k\": \"v\"}"))],
    ),
    (
        "{\"q\\\"k\",\"v\\\\w\"}",
        [
            Ok(Some("{\"q\\\"k\" : \"v\\\\w\"}")),
            Ok(Some("{\"q\\\"k\": \"v\\\\w\"}")),
        ],
    ),
    (
        "{NULL}",
        [
            Err(("2202E", "array must have even number of elements", "", "")),
            Err(("2202E", "array must have even number of elements", "", "")),
        ],
    ),
];

/// For the texts of two `text[]`: the texts of `json_object(k, v)` and of
/// `jsonb_object(k, v)`.
pub(super) const OBJECTS_OF_TWO_ARRAYS: &[(&str, &str, [Expected; 2])] = &[
    (
        "{a,b,c,\"d e f\"}",
        "{1,2,3,\"a b c\"}",
        [
            Ok(Some(
                "{\"a\" : \"1\", \"b\" : \"2\", \"c\" : \"3\", \"d e f\" : \"a b c\"}",
            )),
            Ok(Some(
                "{\"a\": \"1\", \"b\": \"2\", \"c\": \"3\", \"d e f\": \"a b c\"}",
            )),
        ],
    ),
    (
        "{a,b,\"\",\"d e f\"}",
        "{1,2,3,\"a b c\"}",
        [
            Ok(Some(
                "{\"a\" : \"1\", \"b\" : \"2\", \"\" : \"3\", \"d e f\" : \"a b c\"}",
            )),
            Ok(Some(
                "{\"\": \"3\", \"a\": \"1\", \"b\": \"2\", \"d e f\": \"a b c\"}",
            )),
        ],
    ),
    (
        "{a,b}",
        "{1,NULL}",
        [
            Ok(Some("{\"a\" : \"1\", \"b\" : null}")),
            Ok(Some("{\"a\": \"1\", \"b\": null}")),
        ],
    ),
    ("{}", "{}", [Ok(Some("{}")), Ok(Some("{}"))]),
    (
        "{a,b,NULL,\"d e f\"}",
        "{1,2,3,\"a b c\"}",
        [
            Err(("22004", "null value not allowed for object key", "", "")),
            Err(("22004", "null value not allowed for object key", "", "")),
        ],
    ),
    (
        "{{a,1},{b,2}}",
        "{{a,1},{b,2}}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{a}",
        "{}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{}",
        "{a}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{{a}}",
        "{b}",
        [
            Err(("2202E", "wrong number of array subscripts", "", "")),
            Err(("2202E", "wrong number of array subscripts", "", "")),
        ],
    ),
    (
        "{a,b,c}",
        "{1,2}",
        [
            Err(("2202E", "mismatched array dimensions", "", "")),
            Err(("2202E", "mismatched array dimensions", "", "")),
        ],
    ),
    (
        "{a,b}",
        "{1,2,3}",
        [
            Err(("2202E", "mismatched array dimensions", "", "")),
            Err(("2202E", "mismatched array dimensions", "", "")),
        ],
    ),
    (
        "{a,a}",
        "{1,2}",
        [
            Ok(Some("{\"a\" : \"1\", \"a\" : \"2\"}")),
            Ok(Some("{\"a\": \"2\"}")),
        ],
    ),
    (
        "[2:3]={a,b}",
        "{1,2}",
        [
            Ok(Some("{\"a\" : \"1\", \"b\" : \"2\"}")),
            Ok(Some("{\"a\": \"1\", \"b\": \"2\"}")),
        ],
    ),
];

/// For an element type and the text of an array: the texts of
/// `json_build_array(VARIADIC array)`, `json_build_object(VARIADIC array)`
/// and the same functions of `jsonb`.
pub(super) const VARIADIC: &[(Oid, &str, [Expected; 4])] = &[
    (25, "{a,b,c,NULL}", [Ok(Some("[\"a\", \"b\", \"c\", null]")), Ok(Some("{\"a\" : \"b\", \"c\" : null}")), Ok(Some("[\"a\", \"b\", \"c\", null]")), Ok(Some("{\"a\": \"b\", \"c\": null}"))]),
    (25, "{a,b,c}", [Ok(Some("[\"a\", \"b\", \"c\"]")), Err(("22023", "argument list must have even number of elements", "", "The arguments of json_build_object() must consist of alternating keys and values.")), Ok(Some("[\"a\", \"b\", \"c\"]")), Err(("22023", "argument list must have even number of elements", "", "The arguments of jsonb_build_object() must consist of alternating keys and values."))]),
    (25, "{}", [Ok(Some("[]")), Ok(Some("{}")), Ok(Some("[]")), Ok(Some("{}"))]),
    (25, "{a,1,NULL,2}", [Ok(Some("[\"a\", \"1\", null, \"2\"]")), Err(("22004", "null value not allowed for object key", "", "")), Ok(Some("[\"a\", \"1\", null, \"2\"]")), Err(("22023", "argument 3: key must not be null", "", ""))]),
    (23, "{1,2,3,4}", [Ok(Some("[1, 2, 3, 4]")), Ok(Some("{\"1\" : 2, \"3\" : 4}")), Ok(Some("[1, 2, 3, 4]")), Ok(Some("{\"1\": 2, \"3\": 4}"))]),
    (23, "{{1,2},{3,4}}", [Ok(Some("[1, 2, 3, 4]")), Ok(Some("{\"1\" : 2, \"3\" : 4}")), Ok(Some("[1, 2, 3, 4]")), Ok(Some("{\"1\": 2, \"3\": 4}"))]),
    (23, "{{1,4},{2,5},{3,6}}", [Ok(Some("[1, 4, 2, 5, 3, 6]")), Ok(Some("{\"1\" : 4, \"2\" : 5, \"3\" : 6}")), Ok(Some("[1, 4, 2, 5, 3, 6]")), Ok(Some("{\"1\": 4, \"2\": 5, \"3\": 6}"))]),
    (3802, "{\"1\",\"{\\\"a\\\":2}\"}", [Ok(Some("[1, {\"a\": 2}]")), Err(("22023", "key value must be scalar, not array, composite, or json", "", "")), Ok(Some("[1, {\"a\": 2}]")), Err(("22023", "key value must be scalar, not array, composite, or json", "", ""))]),
    (16, "{t,f}", [Ok(Some("[true, false]")), Ok(Some("{\"true\" : false}")), Ok(Some("[true, false]")), Ok(Some("{\"true\": false}"))]),
    (1082, "{2020-01-02,2020-01-03}", [Ok(Some("[\"2020-01-02\", \"2020-01-03\"]")), Ok(Some("{\"2020-01-02\" : \"2020-01-03\"}")), Ok(Some("[\"2020-01-02\", \"2020-01-03\"]")), Ok(Some("{\"2020-01-02\": \"2020-01-03\"}"))]),
];
