#!/usr/bin/env python3
"""Writes the .sqltest files of this directory: calls of each ported function.

Usage (PSQL is a psql command for a PostgreSQL 18 server, without -c or -f):

    python3 postgres/conformance/pg-sqltests/ports/generate.py -- \\
        docker exec -i <container> psql -X -U postgres

    postgres/conformance/with-postgres.sh sh -c \\
        'python3 postgres/conformance/pg-sqltests/ports/generate.py -- psql "$PG_DSN"'

The PostgreSQL frontend has a Rust port of each C function of PostgreSQL that
it runs (postgres/frontend/functions). The script reads the names of the
ports from the `ports![..]` list of each module that functions/mod.rs
registers, finds the pg_proc rows that run each port, and makes calls of each
row with a small fixed set of values for each argument type: ordinary values,
boundary values and NULL. It runs each call on the server and writes the
answer of PostgreSQL as the expected result.
A call that PostgreSQL answers with an error becomes a test that expects the
error's SQLSTATE.

The script writes one file for each module of ports. It does not write the
calls that the runner cannot express, and the rows that it cannot call or
whose result is not fixed. `--report FILE` writes a list of the pg_proc rows
that got no test, with the reason. `--one-call-per-test DIR` writes the files
to DIR with one call in each test, for a measurement.

The script makes no change to the server: it runs the calls in one
transaction, which it rolls back.
Use a database that has no objects of its own. An enum type that a user made
changes which calls the script writes.
"""

import argparse
import os
import re
import subprocess
from collections import OrderedDict

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.normpath(os.path.join(HERE, "..", "..", "..", ".."))
FUNCTIONS = os.path.join(ROOT, "postgres", "frontend", "functions")

# The calls of a row, at most: the call with ordinary values, the changes of
# one argument, the NULL calls and the pairs of boundary values.
MAX_CHANGES = 9
MAX_PAIRS = 2
SET_ROW_LIMIT = 20

SETTINGS = [
    "SET TimeZone = 'UTC';",
    "SET DateStyle = 'ISO, MDY';",
    "SET IntervalStyle = 'postgres';",
    "SET extra_float_digits = 1;",
    "SET bytea_output = 'hex';",
    "SET lc_monetary = 'C';",
    "SET lc_numeric = 'C';",
    "SET lc_time = 'C';",
]

# Objects that some tests need. The key is the name of the setup.
OBJECTS = OrderedDict(
    mood=["CREATE TYPE ports_mood AS ENUM ('sad', 'ok', 'happy');"],
    posint=["CREATE DOMAIN ports_posint AS integer CHECK (VALUE > 0);"],
)

# The result types of the calls whose results the tests compare with fewer
# digits. The value of a function of these types can come from the math
# library of the platform (sin, cbrt, lgamma, hypot and others), and the
# last digit of that value is not the same on each platform, also for
# PostgreSQL. So the test compares the text of the result with fewer
# digits: in each number, the digits after the first 13 digits and points
# are removed (FEWER_DIGITS). (tursopg has only extra_float_digits 1, so a
# lower setting cannot do this.) The digits are cut, not rounded: a rounding
# to 15 digits still gives two texts when the two values are on the two
# sides of a half, and the cut leaves a margin of several digits. A cast
# keeps all digits, because it does not use the math library.
FEWER_DIGITS = "regexp_replace(({})::text, '([0-9.]{{13}})[0-9]+', '\\1', 'g')"
FEWER_DIGITS_TYPES = {"real", "double precision", "point", "lseg", "box", "path", "polygon",
                      "line", "circle"}

# Calls that tursopg refuses with SQLSTATE 0A000 because a part of
# PostgreSQL is not ported. Each one is a gap test: the expected result is
# the answer of PostgreSQL, and the answer of tursopg is the refusal. Only a
# refusal with 0A000 goes in this table. The columns: the name of the
# function, a regular expression that the SQL of the call matches, the
# label of the gap and the reason.
KNOWN_GAPS = [
    ("convert", r"^SELECT convert\('abc'::bytea, 'UTF8'::name COLLATE \"C\", 'LATIN1'::name\);$",
     "function:convert",
     "the conversions between encodings other than UTF8 are not ported"),
    ("convert_from", r"LATIN1", "function:convert_from",
     "the conversions between encodings other than UTF8 are not ported"),
    ("convert_to", r"LATIN1", "function:convert_to",
     "the conversions between encodings other than UTF8 are not ported"),
    ("bpchar", r"\(''::\"char\"\)", "function:bpchar",
     "a character value here is a text, which cannot hold the byte 0 that PostgreSQL makes"),
]

# ---------------------------------------------------------------------------
# Values. Each type has ordinary values and boundary values. A value is the
# text of a literal, which the script writes as 'text'::type.

V = OrderedDict()


def values(type_name, ordinary, boundary=()):
    V[type_name] = (list(ordinary), list(boundary))


values("boolean", ["true", "false"])
values("smallint", ["1", "42"], ["0", "-7", "32767", "-32768"])
values("integer", ["1", "42"], ["0", "-7", "2147483647", "-2147483648"])
values("bigint", ["1", "42"], ["0", "-7", "9223372036854775807", "-9223372036854775808"])
values("real", ["1.5", "-2.25"],
       ["0", "-0", "NaN", "Infinity", "-Infinity", "3.4028235e+38", "1e-45"])
values("double precision", ["1.5", "-2.25"],
       ["0", "-0", "NaN", "Infinity", "-Infinity", "1.7976931348623157e+308", "5e-324"])
values("numeric", ["1.5", "-12.345"],
       ["0", "NaN", "Infinity", "-Infinity", "123456789012345678901234567890.123456789",
        "0.000000001", "-0.5"])
values("money", ["12.34", "-5.5"], ["0", "92233720368547758.07", "-92233720368547758.08"])
values("text", ["abc", "Hello World"],
       ["", "héllo wörld", "日本語", " padded ", "a'b", "abcdefghijklmnopqrstuvwxyz0123456789"])
values("character varying", ["abc", "Hello World"], ["", "héllo wörld", "日本語"])
values("character", ["abc", "ab  "], ["", "héllo"])
values("name", ["abc", "pg_class"], ["", "héllo", "a" * 70])
values('"char"', ["a", "Z"], ["", "~"])
values("bytea", ["\\x0102ff", "abc"], ["\\x", "\\x00ff00"])
values("cstring", ["abc", "12"], [""])
values("date", ["2024-02-29", "1999-12-31"],
       ["2000-01-01", "infinity", "-infinity", "4713-01-01 BC", "5874897-12-31"])
values("time without time zone", ["12:34:56.789", "00:00:00"], ["24:00:00", "23:59:59.999999"])
values("time with time zone", ["12:34:56.789+02", "00:00:00-05"],
       ["24:00:00+15:59", "00:00:00-15:59"])
values("timestamp without time zone", ["2024-02-29 12:34:56.789", "1999-12-31 23:59:59"],
       ["2000-01-01 00:00:00", "infinity", "-infinity", "4713-01-01 00:00:00 BC",
        "294276-12-31 23:59:59.999999"])
values("timestamp with time zone", ["2024-02-29 12:34:56.789+00", "1999-12-31 23:59:59-08"],
       ["2000-01-01 00:00:00+00", "infinity", "-infinity", "4713-01-01 00:00:00+00 BC",
        "294276-12-31 23:59:59.999999+00"])
values("interval", ["1 day 02:03:04.5", "-1 years 2 mons"],
       ["0", "infinity", "-infinity", "178000000 years", "-2147483648 days",
        "1 mon -1 days", "2562047788:00:54.775807"])
values("oid", ["1", "1259"], ["0", "4294967295"])
values("xid", ["1", "100"], ["0", "4294967295"])
values("xid8", ["1", "100"], ["0", "18446744073709551615"])
values("cid", ["1", "100"], ["0", "4294967295"])
values("tid", ["(0,1)", "(42,7)"], ["(0,0)", "(4294967295,65535)"])
values("uuid", ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "123e4567-e89b-12d3-a456-426614174000"],
       ["00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff",
        "01890a5d-ac96-774b-bcce-b302099a8057"])
values("inet", ["192.168.1.5/24", "2001:db8::1/64"],
       ["0.0.0.0/0", "255.255.255.255", "::/0", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
        "10.0.0.1"])
values("cidr", ["192.168.1.0/24", "2001:db8::/32"], ["0.0.0.0/0", "::/0", "255.255.255.255/32"])
values("macaddr", ["08:00:2b:01:02:03", "01:23:45:67:89:ab"],
       ["00:00:00:00:00:00", "ff:ff:ff:ff:ff:ff"])
values("macaddr8", ["08:00:2b:01:02:03:04:05", "01:23:45:67:89:ab:cd:ef"],
       ["00:00:00:00:00:00:00:00", "ff:ff:ff:ff:ff:ff:ff:ff"])
values("pg_lsn", ["16/B374D848", "0/1"], ["0/0", "FFFFFFFF/FFFFFFFF"])
values("bit", ["1010", "0110"], ["0000", "1111"])
values("bit varying", ["1010", "011"], ["", "1"])
values("point", ["(1,2)", "(-3.5,0.25)"], ["(0,0)", "(NaN,Infinity)", "(1e+300,-1e+300)"])
values("lseg", ["[(0,0),(1,1)]", "[(1,2),(3,0)]"], ["[(0,0),(0,0)]", "[(0,0),(1e+300,1e+300)]"])
values("box", ["(1,1),(0,0)", "(3,4),(-1,2)"],
       ["(0,0),(0,0)", "(Infinity,Infinity),(-Infinity,-Infinity)"])
values("path", ["[(0,0),(1,1),(2,0)]", "((0,0),(1,1),(2,0))"], ["((0,0))", "[(0,0),(1e+300,0)]"])
values("polygon", ["((0,0),(1,1),(2,0))", "((0,0),(0,2),(2,2),(2,0))"],
       ["((0,0))", "((1,1),(1,1))"])
values("line", ["{1,-1,0}", "{0,1,-2}"], ["{1,0,0}", "{1e+300,1,0}"])
values("circle", ["<(0,0),1>", "<(1,2),0.5>"], ["<(0,0),0>", "<(1e+300,1e+300),1e+300>"])
values("jsonb", ['{"a": 1, "b": [1, 2]}', '[1, "x", null]'],
       ["{}", "[]", "null", '"héllo"', "1.5e+100", '{"a": {"b": {"c": true}}}'])
values("json", ['{"a": 1, "b": [1, 2]}', '[1, "x", null]'],
       ["{}", "[]", "null", '"héllo"', "1.5e+100", ' {"a" : 1 , "a": 2} '])
values("regclass", ["pg_class", "pg_type"], ["-"])
values("regtype", ["integer", "text"], ["-", '"char"'])
values("regproc", ["int4pl", "now"], ["-"])
values("regprocedure", ["int4pl(integer,integer)", "now()"], ["-"])
values("regrole", ["pg_monitor", "pg_read_all_data"], ["-"])
values("regnamespace", ["pg_catalog", "public"], ["-"])
values("oidvector", ["1 2 3", "23"], [""])
values("int2vector", ["1 2", "3"], [""])
values("aclitem", ["pg_monitor=r/pg_read_all_data", "=arwdDxtm/pg_monitor"])
values("ports_mood", ["sad", "happy"], ["ok"])
values("int4range", ["[1,5)", "(,10]"], ["empty", "(,)"])
values("int4multirange", ["{[1,3),[5,7)}", "{}"], ["{(,)}"])
values("integer[]", ["{1,2,3}", "{42}"],
       ["{}", "{NULL,1}", "[0:1]={7,8}", "{-2147483648,2147483647}"])
values("smallint[]", ["{1,2,3}", "{42}"], ["{}", "{NULL,1}"])
values("bigint[]", ["{0,0}", "{2,10}"], ["{}", "{NULL,1}", "{9223372036854775807,1}"])
values("double precision[]", ["{0,0,0}", "{3,6,14}"], ["{}", "{1,2}", "{NaN,0,0}"])
values("real[]", ["{1.5,2}", "{0}"], ["{}"])
values("numeric[]", ["{1.5,2}", "{0}"], ["{}"])
values("text[]", ["{a,b,c}", '{"hello world"}'], ["{}", '{NULL,""}', "{héllo,日本}"])
values("character varying[]", ["{a,b,c}"], ["{}"])
values("name[]", ["{a,b}"], ["{}"])
values("oid[]", ["{1,1259}"], ["{}"])
values("aclitem[]", ["{pg_monitor=r/pg_read_all_data}", "{}"])
values("boolean[]", ["{t,f}"], ["{}"])
values("date[]", ["{2024-02-29}"], ["{}"])
values("ports_mood[]", ["{sad,happy}"], ["{}"])

# How the script writes the type in a literal, where it is not the name.
TYPE_SQL = {"bit": "bit(4)", "cstring": None}

# The values of "any" and of the polymorphic types: each call uses one of
# these types for all the polymorphic arguments.
POLY_ELEMENTS = ["integer", "text"]
RANGE_ELEMENTS = {"integer": ("int4range", "int4multirange")}

# Arguments whose ordinary values are not the values of their type: the
# key is the name of the function, the value maps argument numbers to
# values. The boundary values of the type stay.
ARGUMENTS = {
    "date_part": {0: ["year", "epoch", "dow", "microseconds"]},
    "extract": {0: ["year", "epoch", "dow", "microseconds"]},
    "date_trunc": {0: ["month", "hour", "week"], 2: ["America/New_York", "UTC"]},
    "date_add": {2: ["Europe/Helsinki", "UTC"]},
    "date_subtract": {2: ["Europe/Helsinki", "UTC"]},
    "timezone": {0: ["UTC", "America/New_York", "+05", "EST"]},
    "make_timestamptz": {6: ["UTC", "Europe/Helsinki"]},
    "to_char": {1: ["YYYY-MM-DD HH24:MI:SS.US", "FM999G999D99", "9.99EEEE", "Day DD Mon",
                    "S9999", "RN"]},
    "to_date": {0: ["2024-02-29", "05 Mar 2021"], 1: ["YYYY-MM-DD", "DD Mon YYYY"]},
    "to_timestamp": {0: ["2024-02-29 12:34:56", "05 Mar 2021"],
                     1: ["YYYY-MM-DD HH24:MI:SS", "DD Mon YYYY"]},
    "to_number": {0: ["1,234.5", "-12"], 1: ["9G999D9", "S99"]},
    "format": {0: ["%s|%I|%L", "%1$s %1$s", "%-5s|%5s"]},
    "regexp_count": {1: ["b.", "[[:alpha:]]+"], 3: ["i", "g"]},
    "regexp_instr": {1: ["b.", "(l)(o)"], 5: ["i"]},
    "regexp_like": {1: ["^a", "L+"], 2: ["i", "x"]},
    "regexp_match": {1: ["(b)(c)?", "l+"], 2: ["i"]},
    "regexp_matches": {1: ["(b)(c)?", "l"], 2: ["g", "gi"]},
    "regexp_replace": {1: ["b.", "l"], 2: ["X\\&Y", "[\\1]"], 3: ["g", "gi"], 5: ["g"]},
    "regexp_split_to_array": {1: ["\\s*", "l"], 2: ["i"]},
    "regexp_split_to_table": {1: ["\\s*", "l"], 2: ["i"]},
    "regexp_substr": {1: ["b.", "l+"], 4: ["i"]},
    "textregexeq": {1: ["^a", "l+"]}, "textregexne": {1: ["^a", "l+"]},
    "texticregexeq": {1: ["^A", "L+"]}, "texticregexne": {1: ["^A", "L+"]},
    "nameregexeq": {1: ["^a", "l+"]}, "nameregexne": {1: ["^a", "l+"]},
    "nameicregexeq": {1: ["^A", "L+"]}, "nameicregexne": {1: ["^A", "L+"]},
    "bpcharregexeq": {1: ["^a", "l+"]}, "bpcharregexne": {1: ["^a", "l+"]},
    "bpcharicregexeq": {1: ["^A", "L+"]}, "bpcharicregexne": {1: ["^A", "L+"]},
    "like": {1: ["a%", "_b%", "%\\%%"]}, "notlike": {1: ["a%", "_b%"]},
    "textlike": {1: ["a%", "_b%"]}, "textnlike": {1: ["a%", "_b%"]},
    "texticlike": {1: ["A%", "_B%"]}, "texticnlike": {1: ["A%", "_B%"]},
    "namelike": {1: ["a%", "_b%"]}, "namenlike": {1: ["a%", "_b%"]},
    "nameiclike": {1: ["A%", "_B%"]}, "nameicnlike": {1: ["A%", "_B%"]},
    "bpcharlike": {1: ["a%", "_b%"]}, "bpcharnlike": {1: ["a%", "_b%"]},
    "bpchariclike": {1: ["A%", "_B%"]}, "bpcharicnlike": {1: ["A%", "_B%"]},
    "like_escape": {0: ["a#%b", "a\\_b"], 1: ["#", ""]},
    "similar_escape": {0: ["a%b|c", "(ab)*"], 1: ["#"]},
    "similar_to_escape": {0: ["a%b|c", "(ab)*"], 1: ["#"]},
    "encode": {1: ["hex", "base64", "escape", "base64url"]},
    "decode": {0: ["616263", "YWJj"], 1: ["hex", "base64", "escape"]},
    "convert": {1: ["UTF8", "LATIN1"], 2: ["LATIN1", "UTF8"]},
    "convert_from": {1: ["UTF8", "LATIN1"]},
    "convert_to": {1: ["UTF8", "LATIN1"]},
    "length": {1: ["UTF8", "LATIN1"]},
    "pg_char_to_encoding": {0: ["UTF8", "latin1", "SQL_ASCII"]},
    "to_ascii": {1: ["LATIN1", "WIN1250"]},
    "normalize": {1: ["NFC", "NFKD"]},
    "is_normalized": {1: ["NFC", "NFKD"]},
    "split_part": {1: [" ", "b"]},
    "string_to_array": {1: [",", "b", ""], 2: ["c", ""]},
    "string_to_table": {1: [",", "b", ""], 2: ["c", ""]},
    "array_to_string": {1: [",", ""], 2: ["*"]},
    "replace": {1: ["b", "l"], 2: ["XY", ""]},
    "translate": {1: ["abl", "o"], 2: ["xy", ""]},
    "btrim": {1: ["ac", "l"]}, "ltrim": {1: ["ac", "l"]}, "rtrim": {1: ["ac", "l"]},
    "repeat": {1: ["3", "0"]},
    "lpad": {1: ["5", "2"], 2: ["xy"]}, "rpad": {1: ["5", "2"], 2: ["xy"]},
    "left": {1: ["2", "-1"]}, "right": {1: ["2", "-1"]},
    "pg_size_bytes": {0: ["1 kB", "10 MB", "-5 GB", "1.5 TB"]},
    "pg_input_is_valid": {0: ["42", "x"], 1: ["integer", "date", "numeric(3,1)"]},
    "pg_input_error_info": {0: ["42", "x"], 1: ["integer", "date", "numeric(3,1)"]},
    "to_regclass": {0: ["pg_class", "nope"]},
    "to_regnamespace": {0: ["pg_catalog", "nope"]},
    "to_regproc": {0: ["int4pl", "nope"]},
    "to_regprocedure": {0: ["int4pl(int4,int4)", "nope()"]},
    "to_regrole": {0: ["pg_monitor", "nope"]},
    "to_regtype": {0: ["integer", "varchar(5)", "nope"]},
    "to_regtypemod": {0: ["varchar(5)", "numeric(10,2)", "integer"]},
    "regclass": {0: ["pg_class", "nope"]},
    "makeaclitem": {2: ["SELECT", "SELECT, UPDATE"]},
    "acldefault": {0: ["r", "f", "n"], 1: ["10"]},
    "unistr": {0: ["d\\0061t\\+000061", "\\u00e9"]},
    "json_object_field": {1: ["a", "b"]}, "json_object_field_text": {1: ["a", "b"]},
    "jsonb_object_field": {1: ["a", "b"]}, "jsonb_object_field_text": {1: ["a", "b"]},
    "jsonb_exists": {1: ["a", "x"]},
    "jsonb_delete": {1: ["a", "x"]},
    "json_extract_path": {1: ["a", "b"], 2: ["0", "1"]},
    "json_extract_path_text": {1: ["a", "b"], 2: ["0", "1"]},
    "jsonb_extract_path": {1: ["a", "b"], 2: ["0", "1"]},
    "jsonb_extract_path_text": {1: ["a", "b"], 2: ["0", "1"]},
    "jsonb_set_lax": {1: ["{a}", "{b,0}"], 4: ["use_json_null", "delete_key", "raise_exception"]},
    "pg_options_to_table": {0: ["{a=1,b=2}", "{x}"]},
    "array_fill": {1: ["{2}", "{2,1}"]},
    "get_bit": {1: ["0", "7"]}, "get_byte": {1: ["0", "2"]},
    "set_bit": {1: ["0", "7"], 2: ["0", "1"]}, "set_byte": {1: ["0", "2"], 2: ["0", "255"]},
    "pg_function_is_visible": {0: ["177", "1259"]},
    "pg_type_is_visible": {0: ["23", "1259"]},
    "pg_get_function_arguments": {0: ["177", "2081", "6251"]},
    "pg_get_function_result": {0: ["177", "2081", "3425"]},
    "pg_get_function_identity_arguments": {0: ["177", "2081", "6251"]},
    "macaddr(macaddr8)": {0: ["08:00:2b:ff:fe:01:02:03", "01:23:45:ff:fe:67:89:ab"]},
    "bool(jsonb)": {0: ["true", "false"]},
    "int2(jsonb)": {0: ["12", "1.5", "-32768"]},
    "int4(jsonb)": {0: ["12", "1.5", "-2147483648"]},
    "int8(jsonb)": {0: ["12", "1.5", "9223372036854775807"]},
    "float4(jsonb)": {0: ["12", "1.5", "1e+38"]},
    "float8(jsonb)": {0: ["12", "1.5", "1e+308"]},
    "numeric(jsonb)": {0: ["12", "1.5", "-0.000001"]},
}

# The state of the aggregates of two float8 arguments (corr, covar_*,
# regr_*): N, Sx, Sxx, Sy, Syy and Sxy.
for _name in ["float8_regr_accum", "float8_regr_combine", "float8_regr_sxx", "float8_regr_syy",
              "float8_regr_sxy", "float8_regr_avgx", "float8_regr_avgy", "float8_regr_r2",
              "float8_regr_slope", "float8_regr_intercept", "float8_covar_pop",
              "float8_covar_samp", "float8_corr"]:
    ARGUMENTS[_name] = {0: ["{3,6,2,9,8,4}", "{0,0,0,0,0,0}", "{1,2,0,3,0,0}"]}
    if _name == "float8_regr_combine":
        ARGUMENTS[_name][1] = ["{2,3,0.5,4,2,1}"]

# array_agg of arrays accepts only arrays of one length, so its ordinary rows have that.
ARGUMENTS["array_agg(integer[])"] = {0: ["{1,2,3}", "{4,5,6}"]}
ARGUMENTS["array_agg(text[])"] = {0: ["{a,b,c}", "{d,e,f}"]}
# A time with time zone has no date, so timezone() uses the UTC offset of the
# zone on the day of the call. Tokyo has no daylight saving time.
ARGUMENTS["timezone(text, time with time zone)"] = {0: ["UTC", "Asia/Tokyo", "+05", "EST"]}
# The ordinary text values are not elements of the ordinary text[] values, so the functions
# that search an array get an element that is in it.
for _name in ["array_position(text[], text)", "array_position(text[], text, integer)",
              "array_positions(text[], text)", "array_remove(text[], text)",
              "array_replace(text[], text, text)"]:
    ARGUMENTS[_name] = {1: ["b", "abc"]}

# Arguments that get only the given values and no boundary values: a large
# count would make PostgreSQL write a large result.
NO_BOUNDARIES = {
    "repeat": {1}, "lpad": {1}, "rpad": {1}, "array_fill": {1},
}

# Set-returning functions get these argument lists in place of the values of
# their types, because most values of the types make a set of billions of
# rows. The key is the prosrc name.
SET_CALLS = {
    "generate_series_int4": ["'1'::integer, '5'::integer", "'5'::integer, '1'::integer",
                             "'2147483646'::integer, '2147483647'::integer",
                             "'-2147483648'::integer, '-2147483647'::integer",
                             "NULL::integer, '1'::integer"],
    "generate_series_step_int4": ["'1'::integer, '10'::integer, '3'::integer",
                                  "'10'::integer, '1'::integer, '-4'::integer",
                                  "'1'::integer, '10'::integer, '0'::integer",
                                  "'2147483640'::integer, '2147483647'::integer, '5'::integer",
                                  "'1'::integer, '10'::integer, NULL::integer"],
    "generate_series_int8": ["'1'::bigint, '5'::bigint",
                             "'9223372036854775806'::bigint, '9223372036854775807'::bigint",
                             "'5'::bigint, '1'::bigint"],
    "generate_series_step_int8": ["'1'::bigint, '10'::bigint, '3'::bigint",
                                  "'1'::bigint, '10'::bigint, '0'::bigint",
                                  "'9223372036854775800'::bigint, '9223372036854775807'::bigint, '5'::bigint"],
    "generate_series_numeric": ["'1.5'::numeric, '4'::numeric", "'1'::numeric, 'NaN'::numeric",
                                "'1'::numeric, 'Infinity'::numeric"],
    "generate_series_step_numeric": ["'1'::numeric, '2'::numeric, '0.25'::numeric",
                                     "'1'::numeric, '2'::numeric, '0'::numeric",
                                     "'2'::numeric, '1'::numeric, '-0.5'::numeric",
                                     "'1'::numeric, '2'::numeric, 'NaN'::numeric"],
    "generate_series_timestamp": [
        "'2024-02-28 00:00'::timestamp, '2024-03-02 00:00'::timestamp, '1 day'::interval",
        "'2024-01-31'::timestamp, '2024-06-30'::timestamp, '1 mon'::interval",
        "'2024-01-01'::timestamp, '2024-01-02'::timestamp, '0'::interval",
        "'2024-01-01'::timestamp, 'infinity'::timestamp, 'infinity'::interval"],
    "generate_series_timestamptz": [
        "'2024-03-30 00:00+00'::timestamptz, '2024-04-02 00:00+00'::timestamptz, '1 day'::interval",
        "'2024-01-01'::timestamptz, '2024-01-01 03:00'::timestamptz, '-1 hour'::interval"],
    "generate_series_timestamptz_at_zone": [
        "'2024-03-30 00:00+00'::timestamptz, '2024-04-02 00:00+00'::timestamptz, "
        "'1 day'::interval, 'Europe/Helsinki'::text",
        "'2024-10-26 00:00+00'::timestamptz, '2024-10-29 00:00+00'::timestamptz, "
        "'1 day'::interval, 'America/New_York'::text"],
    "generate_subscripts": ["'{1,2,3}'::integer[], '1'::integer, 'true'::boolean",
                            "'[0:1]={7,8}'::integer[], '1'::integer, 'false'::boolean",
                            "'{1,2}'::integer[], '2'::integer, 'false'::boolean"],
    "generate_subscripts_nodir": ["'{1,2,3}'::integer[], '1'::integer",
                                  "'{}'::integer[], '1'::integer",
                                  "'[-2:-1]={7,8}'::integer[], '1'::integer"],
    "json_to_record": ["'{\"a\": 1, \"b\": \"x\"}'::json", "'{\"a\": \"z\"}'::json",
                       "'{}'::json", "'[1]'::json"],
    "jsonb_to_record": ["'{\"a\": 1, \"b\": \"x\"}'::jsonb", "'{\"a\": \"z\"}'::jsonb",
                        "'{}'::jsonb", "'[1]'::jsonb"],
    "json_to_recordset": ["'[{\"a\": 1, \"b\": \"x\"}, {\"a\": 2}]'::json", "'[]'::json",
                          "'{\"a\": 1}'::json"],
    "jsonb_to_recordset": ["'[{\"a\": 1, \"b\": \"x\"}, {\"a\": 2}]'::jsonb", "'[]'::jsonb",
                           "'{\"a\": 1}'::jsonb"],
}

# The column definition list that a call in FROM needs.
COLUMN_DEFINITIONS = {
    "json_to_record": " AS x(a integer, b text)",
    "jsonb_to_record": " AS x(a integer, b text)",
    "json_to_recordset": " AS x(a integer, b text)",
    "jsonb_to_recordset": " AS x(a integer, b text)",
}

# Rows that the script does not call, by name, with the reason.
NOT_FIXED = {}


def not_fixed(reason, *names):
    for name in names:
        NOT_FIXED[name] = reason


not_fixed("depends on the oids that CREATE TYPE gives the labels of an enum", "hashenum",
          "hashenumextended")
not_fixed("reads the clock", "now", "transaction_timestamp", "statement_timestamp",
          "clock_timestamp", "timeofday", "pg_postmaster_start_time", "pg_conf_load_time")
not_fixed("reads the session", "current_schema", "current_schemas", "current_user",
          "session_user", "current_database", "current_setting", "pg_backend_pid",
          "inet_client_addr", "inet_client_port", "inet_server_addr", "inet_server_port",
          "pg_my_temp_schema", "pg_is_other_temp_schema", "pg_trigger_depth",
          "pg_current_xact_id", "pg_current_snapshot", "txid_current", "txid_current_snapshot",
          "pg_client_encoding", "pg_listening_channels", "pg_notification_queue_usage",
          "pg_jit_available", "pg_backup_start_time", "pg_is_in_recovery",
          "pg_get_wal_replay_pause_state", "pg_current_wal_lsn", "pg_current_wal_insert_lsn",
          "pg_current_wal_flush_lsn", "pg_last_wal_receive_lsn", "pg_last_wal_replay_lsn",
          "pg_last_xact_replay_timestamp", "xid_age", "mxid_age", "pg_xact_status",
          "txid_status", "pg_safe_snapshot_blocking_pids", "pg_blocking_pids",
          "pg_isolation_test_session_is_blocked", "pg_get_userbyid")
not_fixed("reads the roles of the server", "pg_has_role", "has_any_column_privilege",
          "has_column_privilege", "has_database_privilege", "has_foreign_data_wrapper_privilege",
          "has_function_privilege", "has_language_privilege", "has_parameter_privilege",
          "has_schema_privilege", "has_sequence_privilege", "has_server_privilege",
          "has_table_privilege", "has_tablespace_privilege", "has_type_privilege",
          "has_largeobject_privilege", "row_security_active")
not_fixed("reads the server's files, settings or build", "version", "icu_unicode_version", "pg_timezone_names",
          "pg_timezone_abbrevs", "pg_timezone_abbrevs_zone", "pg_timezone_abbrevs_abbrevs",
          "pg_tablespace_location", "pg_relation_filepath", "pg_relation_filenode",
          "pg_filenode_relation", "pg_database_size", "pg_tablespace_size",
          "pg_relation_size", "pg_table_size", "pg_indexes_size", "pg_total_relation_size",
          "pg_control_system", "pg_control_checkpoint", "pg_control_recovery",
          "pg_control_init", "getdatabaseencoding", "pg_get_keywords", "pg_settings_get_flags",
          "pg_get_catalog_foreign_keys", "pg_get_wal_resource_managers",
          "pg_available_wal_summaries", "pg_numa_available", "pg_get_loaded_modules")


# ---------------------------------------------------------------------------
# The ports.


def read_ports():
    """{prosrc: (module, kind)} of the lists that functions/mod.rs registers."""
    with open(os.path.join(FUNCTIONS, "mod.rs")) as f:
        registry = f.read()
    found = re.search(r"const FAMILIES: &\[&\[\w+\]\] = &\[(.*?)\];", registry, re.S)
    assert found, "FAMILIES"
    ports = {}
    for path in re.findall(r"[\w:]+", found.group(1)):
        # The functions of backend_functions read the connection, so their results are not
        # fixed. Their module is not in functions/.
        if path == "crate::backend_functions::PORTS":
            continue
        module, const = path.split("::")
        assert const == "PORTS", path
        with open(os.path.join(FUNCTIONS, module + ".rs")) as f:
            source = f.read()
        listed = re.search(r"const PORTS: &\[\w+\] =\s*ports!\[(.*?)\];", source, re.S)
        assert listed, module
        body = re.sub(r"//[^\n]*", "", listed.group(1))
        assert "#" not in body, module
        # `ports![a, b; set: c; row: d]`: the scalar ports, then the set ports, then the row
        # ports.
        scalar, _, rest = body.partition("; set:")
        if not rest:
            scalar, _, row = body.partition("; row:")
            of_set = ""
        else:
            of_set, _, row = rest.partition("; row:")
        for kind, names in [("scalar", scalar), ("set", of_set), ("row", row)]:
            assert ";" not in names, (module, kind)
            for symbol in re.findall(r"\w+", names):
                assert symbol not in ports, symbol
                ports[symbol] = (module, kind)
    return ports


# ---------------------------------------------------------------------------
# The server.


class Server:
    def __init__(self, psql):
        self.psql = psql

    def run(self, script):
        done = subprocess.run(self.psql + ["-X", "-q", "-At", "-v", "ON_ERROR_STOP=0", "-f", "-"],
                              input=script.encode(), capture_output=True)
        stderr = done.stderr.decode(errors="replace")
        if done.returncode != 0:
            raise SystemExit("psql failed:\n" + stderr[-4000:])
        # A result that is not UTF-8 keeps its bytes as surrogates, and the
        # script leaves out its call.
        return done.stdout.decode(errors="surrogateescape"), stderr

    def rows(self, query):
        """The rows of a query, each a list of str or None."""
        out, err = self.run("\\set ON_ERROR_STOP 1\nCOPY (" + query + ") TO STDOUT;\n")
        if err.strip():
            raise SystemExit("query failed:\n" + err)
        return [copy_row(line) for line in out.split("\n")[:-1]]


def copy_row(line):
    """The values of a row of COPY's text format."""
    result = []
    for field in line.split("\t"):
        if field == "\\N":
            result.append(None)
            continue
        out = []
        i = 0
        while i < len(field):
            c = field[i]
            if c == "\\":
                n = field[i + 1]
                out.append({"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f", "v": "\v",
                            "\\": "\\"}[n])
                i += 2
            else:
                out.append(c)
                i += 1
        result.append("".join(out))
    return result


def run_calls(server, statements):
    """{statement: ("rows", rows) or ("error", sqlstate)} of each statement.

    psql prints the rows unaligned, with control characters between the
    fields and the rows and for NULL, and a line with the SQLSTATE after
    each statement. (COPY does not do: psql does not set SQLSTATE for an
    error that comes after the first row of COPY.)"""
    lines = [
        "\\set ON_ERROR_ROLLBACK on",
        "\\pset fieldsep '\\037'",
        "\\pset recordsep '\\036'",
        "\\pset null '\\035'",
        "BEGIN;",
        "CREATE SCHEMA ports_generate;",
        "SET LOCAL search_path = ports_generate;",
        "SET LOCAL statement_timeout = '20s';",
    ]
    lines += [s.replace("SET ", "SET LOCAL ", 1) for s in SETTINGS]
    for setup in OBJECTS.values():
        lines += setup
    for i, statement in enumerate(statements):
        assert "\n" not in statement
        lines.append("\\echo '\\034call " + str(i) + "'")
        lines.append(statement)
        lines.append("\\echo '\\034state' :SQLSTATE")
    lines.append("ROLLBACK;")
    out, _ = server.run("\n".join(lines) + "\n")
    parts = out.split("\x1c")[1:]
    assert len(parts) == 2 * len(statements), (len(parts), len(statements))
    results = {}
    for i, statement in enumerate(statements):
        head, _, data = parts[2 * i].partition("\n")
        assert head == "call " + str(i), head
        state = parts[2 * i + 1].strip().split(" ")[1]
        if state != "00000":
            results[statement] = ("error", state)
            continue
        rows = []
        if data:
            assert data.endswith("\n")
            for record in data[:-1].split("\x1e"):
                rows.append([None if v == "\x1d" else v for v in record.split("\x1f")])
        if any("\x1d" in v or "\x1e" in v or "\x1f" in v for row in rows for v in row if v):
            results[statement] = ("unreadable", None)
        else:
            results[statement] = ("rows", rows)
    return results


# ---------------------------------------------------------------------------
# The calls.


def quote_literal(text):
    return "'" + text.replace("'", "''") + "'"


class Catalog:
    def __init__(self, server, ports):
        symbols = ",".join(quote_literal(s) for s in sorted(ports))
        self.procs = []
        for row in server.rows(
            "SELECT p.oid, p.proname, p.prosrc, p.prokind, p.proretset, p.provolatile, "
            "p.proisstrict, p.provariadic, array_to_string(p.proargtypes::oid[], ' '), "
            "p.prorettype "
            "FROM pg_proc p WHERE p.prolang = 12 AND p.prosrc IN (" + symbols + ") ORDER BY p.oid"
        ):
            self.procs.append({
                "oid": int(row[0]), "name": row[1], "prosrc": row[2], "kind": row[3],
                "retset": row[4] == "t", "volatile": row[5], "strict": row[6] == "t",
                "variadic": int(row[7]), "args": [int(a) for a in row[8].split()],
                "rettype": int(row[9]),
            })
        self.by_oid = {p["oid"]: p for p in self.procs}
        self.types = {}
        for row in server.rows(
            "SELECT t.oid, format_type(t.oid, NULL), t.typtype, t.typelem, "
            "t.typcollation <> 0, t.typinput::oid, t.typoutput::oid, t.typreceive::oid, "
            "t.typsend::oid, t.typmodin::oid, t.typmodout::oid, t.typanalyze::oid "
            "FROM pg_type t"
        ):
            self.types[int(row[0])] = {
                "name": row[1], "typtype": row[2], "elem": int(row[3]),
                "collatable": row[4] == "t", "input": int(row[5]), "output": int(row[6]),
                "receive": int(row[7]), "send": int(row[8]), "modin": int(row[9]),
                "modout": int(row[10]), "analyze": int(row[11]),
            }
        self.type_by_name = {t["name"]: oid for oid, t in self.types.items()}
        self.aggregates = []
        for row in server.rows(
            "SELECT a.aggfnoid::oid, p.proname, a.aggkind, a.aggnumdirectargs, "
            "array_to_string(p.proargtypes::oid[], ' '), p.provariadic, a.aggtransfn::oid, "
            "a.aggfinalfn::oid, a.aggcombinefn::oid, a.aggserialfn::oid, a.aggdeserialfn::oid, "
            "a.aggmtransfn::oid, a.aggminvtransfn::oid, a.aggmfinalfn::oid, p.prorettype "
            "FROM pg_aggregate a JOIN pg_proc p ON p.oid = a.aggfnoid ORDER BY 1"
        ):
            self.aggregates.append({
                "oid": int(row[0]), "name": row[1], "kind": row[2], "direct": int(row[3]),
                "args": [int(a) for a in row[4].split()], "variadic": int(row[5]),
                "transfn": int(row[6]), "finalfn": int(row[7]), "combinefn": int(row[8]),
                "serialfn": int(row[9]), "deserialfn": int(row[10]), "mtransfn": int(row[11]),
                "minvtransfn": int(row[12]), "mfinalfn": int(row[13]), "rettype": int(row[14]),
            })
        # Support function 1 of a btree operator family: the comparison
        # function of the family.
        self.btree_comparisons = {int(row[0]) for row in server.rows(
            "SELECT p.amproc::oid FROM pg_amproc p JOIN pg_opfamily f ON f.oid = p.amprocfamily "
            "JOIN pg_am a ON a.oid = f.opfmethod WHERE a.amname = 'btree' AND p.amprocnum = 1")}
        self.casts = {int(row[0]) for row in server.rows(
            "SELECT castfunc::oid FROM pg_cast WHERE castfunc <> 0")}
        # The arguments that are type modifiers: the second argument of a
        # length coercion function, the third argument of an input
        # function, and the argument of a typmodout function.
        self.typmod_arguments = {}
        for row in server.rows(
            "SELECT castfunc::oid, 1 FROM pg_cast WHERE castsource = casttarget AND castfunc <> 0 "
            "UNION SELECT t.typinput::oid, 2 FROM pg_type t JOIN pg_proc p ON p.oid = t.typinput "
            "WHERE p.pronargs = 3 "
            "UNION SELECT typmodout::oid, 0 FROM pg_type WHERE typmodout <> 0"
        ):
            self.typmod_arguments.setdefault(int(row[0]), set()).add(int(row[1]))
        self.keywords = {row[0] for row in server.rows(
            "SELECT word FROM pg_get_keywords() WHERE catcode IN ('R', 'C')")}
        self.estimators = {int(row[0]) for row in server.rows(
            "SELECT oprrest::oid FROM pg_operator UNION SELECT oprjoin::oid FROM pg_operator "
            "UNION SELECT prosupport::oid FROM pg_proc")}

    def type_name(self, oid):
        return self.types[oid]["name"]


def function_name(catalog, name):
    if re.fullmatch(r"[a-z_][a-z0-9_]*", name) and name not in catalog.keywords:
        return name
    return '"' + name.replace('"', '""') + '"'


def literal(type_name, value):
    """The SQL text of a value of a type."""
    if value is None:
        cast = TYPE_SQL.get(type_name, type_name)
        return "NULL" if cast is None else "NULL::" + cast
    cast = TYPE_SQL.get(type_name, type_name)
    if cast is None:
        return quote_literal(value)
    return quote_literal(value) + "::" + cast


POLY = {"anyelement", "anycompatible", "anynonarray", "anycompatiblenonarray"}
POLY_ARRAY = {"anyarray", "anycompatiblearray"}
POLY_RANGE = {"anyrange", "anycompatiblerange"}
POLY_MULTIRANGE = {"anymultirange", "anycompatiblemultirange"}


def signatures(catalog, arg_oids, variadic):  # noqa: C901
    """The lists of concrete argument types to call the function with, or a
    str that says why there is none."""
    names = [catalog.type_name(a) for a in arg_oids]
    if variadic:
        last = names[-1]
        if last == '"any"':
            names = names[:-1] + ['"any"', '"any"']
        elif last.endswith("[]"):
            names = names[:-1] + [last[:-2], last[:-2]]
        elif last in POLY_ARRAY:
            names = names[:-1] + ["anyelement", "anyelement"]
    if "anyenum" in names:
        elements = ["ports_mood"]
    elif any(n in POLY_RANGE or n in POLY_MULTIRANGE for n in names):
        elements = list(RANGE_ELEMENTS)
    elif any(n in POLY or n in POLY_ARRAY or n == '"any"' for n in names):
        elements = POLY_ELEMENTS
    else:
        elements = [None]
    result = []
    for element in elements:
        concrete = []
        for n in names:
            if n in POLY or n == "anyenum" or n == '"any"':
                n = element
            elif n in POLY_ARRAY:
                n = element + "[]"
            elif n in POLY_RANGE:
                n = RANGE_ELEMENTS[element][0]
            elif n in POLY_MULTIRANGE:
                n = RANGE_ELEMENTS[element][1]
            if n not in V:
                return "no values of the argument type " + n
            concrete.append(n)
        result.append(concrete)
    return result


# The first changes of a type modifier argument. C code often subtracts
# VARHDRSZ from a type modifier, which overflows for the smallest int4.
TYPMOD_BOUNDARIES = ["-2147483648", "2147483647"]


def argument_values(proc_name, types, typmod_args=()):
    """(ordinary, boundary) lists of each argument. A type modifier
    argument (an index in typmod_args) gets TYPMOD_BOUNDARIES as its first
    changes, so that a small budget of calls also has them."""
    out = []
    special = ARGUMENTS.get(proc_name + "(" + ", ".join(types) + ")")
    if special is None:
        # The values for a name fit only the arguments of a type that
        # can have them: rows of the same name can have other types there.
        special = {i: v for i, v in ARGUMENTS.get(proc_name, {}).items()
                   if i < len(types) and fits(v, types[i])}
    for i, t in enumerate(types):
        ordinary, boundary = V[t]
        if i in special:
            ordinary = special[i]
        if i in typmod_args:
            rest = [v for v in ordinary[1:] + boundary if v not in TYPMOD_BOUNDARIES]
            ordinary, boundary = ordinary[:1], TYPMOD_BOUNDARIES + rest
        if i in NO_BOUNDARIES.get(proc_name, ()):
            boundary = []
        out.append((ordinary, boundary))
    return out


NUMBER_TYPES = {"smallint", "integer", "bigint", "numeric", "oid", "real", "double precision"}


TEXT_TYPES = {"text", "name", "character varying", "character", '"char"', "cstring", "json",
              "jsonb", "bytea"}


def fits(values, type_name):
    """Whether the values can be of the type: numbers for a number type,
    and text for a type of text, of arrays or of JSON."""
    if type_name in NUMBER_TYPES:
        return all(re.fullmatch(r"-?[0-9.]+", v) for v in values)
    return type_name in TEXT_TYPES or type_name.endswith("[]")


def argument_lists(catalog, proc_name, types, strict, budget, typmod_args=()):  # noqa: C901
    """Lists of argument SQL texts: the ordinary call, the changes of one
    argument at a time, NULLs and pairs of boundary values."""
    vals = argument_values(proc_name, types, typmod_args)
    base = [o[0] for o, _ in vals]
    lists = [list(base)]
    changes = [o[1:] + b for o, b in vals]
    added = 0
    for k in range(max((len(c) for c in changes), default=0)):
        for i, change in enumerate(changes):
            if k < len(change) and added < budget:
                lists.append(base[:i] + [change[k]] + base[i + 1:])
                added += 1
    if types:
        null_args = range(len(types)) if not strict else [0]
        for i in list(null_args)[:2]:
            lists.append(base[:i] + [None] + base[i + 1:])
    if len(types) >= 2:
        for j in range(MAX_PAIRS):
            if all(len(b) > j for _, b in vals):
                lists.append([b[j] for _, b in vals])
    seen = set()
    result = []
    for args in lists:
        texts = []
        collated = False
        for t, v in zip(types, args):
            text = literal(t, v)
            if not collated and is_collatable(catalog, t):
                text += ' COLLATE "C"'
                collated = True
            texts.append(text)
        key = ", ".join(texts)
        if key not in seen:
            seen.add(key)
            result.append(key)
    return result


def is_collatable(catalog, type_name):
    oid = catalog.type_by_name.get(type_name)
    if oid is None:
        return False
    t = catalog.types[oid]
    if t["collatable"]:
        return True
    return t["elem"] != 0 and catalog.types[t["elem"]]["collatable"] and t["typtype"] == "b"


UNCALLABLE = {"internal", "cstring[]", "trigger", "event_trigger", "fdw_handler",
              "index_am_handler", "language_handler", "table_am_handler", "tsm_handler",
              "pg_node_tree", "pg_ddl_command", "unknown", "void", "record"}


class Call:
    """One call: a statement whose answer the tests expect."""

    def __init__(self, select, source="", scalar=True):
        self.select = select
        self.source = source
        self.scalar = scalar

    def sql(self):
        return "SELECT " + self.select + self.source + ";"


class Group:
    """The calls of one pg_proc row, aggregate or type, in one test file."""

    def __init__(self, module, name, setups, function=None):
        self.module = module
        self.name = name
        self.setups = setups
        self.function = function
        self.calls = []

    def use_fewer_digits(self):
        for call in self.calls:
            if call.scalar:
                call.select = FEWER_DIGITS.format(call.select)


def direct_groups(catalog, ports, covered, uncovered):  # noqa: C901
    groups = []
    for proc in catalog.procs:
        module, kind = ports[proc["prosrc"]]
        reason = None
        if proc["kind"] == "w":
            reason = "window function (out of scope)"
        elif proc["kind"] != "f":
            reason = "prokind " + proc["kind"]
        elif proc["volatile"] == "v":
            reason = "volatile"
        elif proc["name"] in NOT_FIXED or proc["prosrc"] in NOT_FIXED:
            reason = NOT_FIXED.get(proc["name"]) or NOT_FIXED[proc["prosrc"]]
        elif proc["oid"] in pseudo_io(catalog):
            reason = "input, output or send function of a pseudo-type"
        elif proc["oid"] in {t["receive"] for t in catalog.types.values()}:
            reason = "type receive function (takes internal; no SQL form)"
        elif proc["oid"] in {t["analyze"] for t in catalog.types.values()}:
            reason = "typanalyze function (takes internal; no SQL form)"
        elif proc["oid"] in catalog.estimators:
            reason = "planner support or selectivity function (internal arguments)"
        if reason is None:
            arg_names = [catalog.type_name(a) for a in proc["args"]]
            bad = [n for n in arg_names if n in UNCALLABLE]
            if catalog.type_name(proc["rettype"]) in UNCALLABLE - {"void", "record"}:
                bad.append("returns " + catalog.type_name(proc["rettype"]))
            if bad:
                reason = "argument or result type " + ", ".join(sorted(set(bad)))
        if reason is None and "cstring" in [catalog.type_name(a) for a in proc["args"]]:
            reason = "takes cstring: input function of a type that has no sample values"
        if reason is None and proc["oid"] in IO_OUTPUTS(catalog):
            reason = "output function of a type that has no sample values"
        if reason is None:
            sigs = signatures(catalog, proc["args"], proc["variadic"])
            if isinstance(sigs, str):
                reason = sigs
        if reason is not None:
            uncovered.setdefault(proc["oid"], reason)
            continue
        setups = ["settings"]
        if any("ports_mood" in t for sig in sigs for t in sig):
            setups.append("mood")
        group = Group(module, proc["name"] + "-" + str(proc["oid"]), setups, proc["name"])
        name = function_name(catalog, proc["name"])
        set_like = proc["retset"] or kind == "row" or catalog.type_name(proc["rettype"]) == "record"
        if proc["prosrc"] in SET_CALLS:
            arg_lists = SET_CALLS[proc["prosrc"]]
        else:
            budget = max(2, MAX_CHANGES // len(sigs))
            arg_lists = []
            for sig in sigs:
                arg_lists += argument_lists(catalog, proc["name"], sig, proc["strict"], budget,
                                            catalog.typmod_arguments.get(proc["oid"], ()))
        for args in arg_lists:
            if set_like:
                suffix = COLUMN_DEFINITIONS.get(proc["name"], "")
                limit = " LIMIT " + str(SET_ROW_LIMIT) if proc["retset"] else ""
                group.calls.append(Call("*", " FROM " + name + "(" + args + ")" + suffix + limit,
                                        scalar=False))
            elif proc["oid"] in catalog.btree_comparisons:
                # PostgreSQL promises only the sign of the result of a btree
                # comparison function. The size of the number comes from
                # memcmp of the C library, and is not the same on each
                # platform.
                group.calls.append(Call("sign(" + name + "(" + args + "))"))
            else:
                group.calls.append(Call(name + "(" + args + ")"))
        if (catalog.type_name(proc["rettype"]) in FEWER_DIGITS_TYPES
                and proc["oid"] not in catalog.casts):
            group.use_fewer_digits()
        covered.add(proc["oid"])
        groups.append(group)
    return groups


_IO_OUTPUTS = None


def pseudo_io(catalog):
    return {fn for t in catalog.types.values() if t["typtype"] == "p"
            for fn in (t["input"], t["output"], t["send"], t["receive"])}


def IO_OUTPUTS(catalog):
    global _IO_OUTPUTS
    if _IO_OUTPUTS is None:
        _IO_OUTPUTS = {t["output"] for t in catalog.types.values()}
    return _IO_OUTPUTS


# Text that no type accepts as input, and the type modifiers of the types
# that have them.
BAD_INPUTS = ["", "x!"]
TYPMODS = {
    "character": ["character(2)", "character(10)"],
    "character varying": ["character varying(2)", "character varying(10)"],
    "numeric": ["numeric(5,2)", "numeric(3)", "numeric(2,-1)"],
    "time without time zone": ["time(0) without time zone", "time(2) without time zone"],
    "time with time zone": ["time(0) with time zone", "time(2) with time zone"],
    "timestamp without time zone": ["timestamp(0) without time zone",
                                    "timestamp(3) without time zone"],
    "timestamp with time zone": ["timestamp(0) with time zone", "timestamp(3) with time zone"],
    "interval": ["interval year to month", "interval minute to second(1)", "interval(2)"],
    "bit": ["bit(3)", "bit(5)"],
    "bit varying": ["bit varying(3)", "bit varying(5)"],
}
BAD_TYPMODS = {"character": "character(0)", "character varying": "character varying(0)",
               "numeric": "numeric(1001)", "time without time zone": "time(7) without time zone",
               "bit": "bit(0)", "bit varying": "bit varying(0)"}


def io_groups(catalog, ports, covered, uncovered, server):  # noqa: C901
    """Casts from text and output of each type whose input or output
    function is a port."""
    groups = []
    typmod_queries = []
    for oid, t in sorted(catalog.types.items()):
        input_port = catalog.by_oid.get(t["input"])
        output_port = catalog.by_oid.get(t["output"])
        if input_port is None and output_port is None:
            continue
        name = t["name"]
        sample_name = name
        if t["typtype"] == "d" or t["typtype"] == "p":
            continue
        if t["typtype"] == "e":
            sample_name = "ports_mood"
        elif t["elem"] != 0 and name.endswith("[]") and name not in V:
            continue
        if sample_name not in V:
            continue
        port = input_port or output_port
        module = ports[port["prosrc"]][0]
        setups = ["settings"] + (["mood"] if "ports_mood" in sample_name else [])
        group = Group(module, "cast-" + re.sub(r"[^a-z0-9]+", "-", sample_name).strip("-"), setups)
        cast = sample_name if sample_name != "bit" else "bit(4)"
        ordinary, boundary = V[sample_name]
        texts = ordinary + boundary
        texts.append("  " + texts[0] + "  ")
        for v in texts + BAD_INPUTS:
            group.calls.append(Call(quote_literal(v) + "::" + cast))
        group.calls.append(Call("NULL::" + cast))
        for typmod in TYPMODS.get(name, []):
            group.calls.append(Call(quote_literal(texts[0]) + "::" + typmod))
            typmod_queries.append(typmod)
        if name in BAD_TYPMODS:
            group.calls.append(Call(quote_literal(texts[0]) + "::" + BAD_TYPMODS[name]))
        # A cast cannot give a type modifier outside the range of the
        # typmodin function, so the input function gets these directly.
        if input_port is not None and 2 in catalog.typmod_arguments.get(t["input"], ()):
            for typmod in TYPMOD_BOUNDARIES:
                group.calls.append(Call(
                    function_name(catalog, input_port["name"]) + "(" + quote_literal(texts[0])
                    + "::cstring, " + str(oid) + ", " + literal("integer", typmod) + ")"))
        if name == "character varying" or name == "character":
            group.calls.append(Call(quote_literal("abcdef") + "::" + name + "(3)"))
            group.calls.append(Call(quote_literal("abc   ") + "::" + name + "(3)"))
        groups.append(group)
        for fn in (t["input"], t["output"], t["modin"], t["modout"]):
            if fn in catalog.by_oid:
                covered.add(fn)
    # The output of the type modifiers, through format_type.
    if typmod_queries:
        rows = server.rows("SELECT x, to_regtype(x)::oid, to_regtypemod(x) FROM unnest(ARRAY["
                           + ", ".join(quote_literal(q) for q in typmod_queries) + "]) x")
        for text, type_oid, typmod in rows:
            t = catalog.types[int(type_oid)]
            port = catalog.by_oid.get(t["modout"])
            if port is None:
                continue
            group = next((g for g in groups if g.name == "typmod-" + str(type_oid)), None)
            if group is None:
                group = Group(ports[port["prosrc"]][0], "typmod-" + str(type_oid), ["settings"])
                groups.append(group)
            group.calls.append(Call("format_type(" + type_oid + ", " + typmod + ")"))
    # The input of domains and enums, with the types of the setups.
    for proc in catalog.procs:
        if proc["prosrc"] == "domain_in":
            group = Group(ports["domain_in"][0], "cast-domain", ["settings", "posint"])
            for v in ["5", "-1", "x", ""]:
                group.calls.append(Call(quote_literal(v) + "::ports_posint"))
            group.calls.append(Call("NULL::ports_posint"))
            groups.append(group)
            covered.add(proc["oid"])
        if proc["prosrc"] in ("enum_in", "enum_out"):
            if not any(g.name == "cast-enum" for g in groups):
                group = Group(ports["enum_in"][0], "cast-enum", ["settings", "mood"])
                for v in ["sad", "happy", "nope", "", " sad"]:
                    group.calls.append(Call(quote_literal(v) + "::ports_mood"))
                group.calls.append(Call("NULL::ports_mood"))
                groups.append(group)
            covered.add(proc["oid"])
    return groups


def aggregate_groups(catalog, ports, covered, uncovered):  # noqa: C901
    groups = []
    for agg in catalog.aggregates:
        roles = {"transfn": agg["transfn"], "finalfn": agg["finalfn"]}
        ported = [fn for fn in roles.values() if fn in catalog.by_oid]
        for role in ("combinefn", "serialfn", "deserialfn"):
            if agg[role] in catalog.by_oid:
                uncovered.setdefault(agg[role], "used only by parallel aggregation")
        for role in ("mtransfn", "minvtransfn", "mfinalfn"):
            if agg[role] in catalog.by_oid:
                uncovered.setdefault(agg[role], "moving aggregate of a window frame (out of scope)")
        if not ported:
            continue
        port = catalog.by_oid[ported[0]]
        module = ports[port["prosrc"]][0]
        if agg["kind"] != "n":
            for fn in ported:
                uncovered.setdefault(fn, "ordered-set aggregate")
            continue
        sigs = signatures(catalog, agg["args"], agg["variadic"]) if agg["args"] else [[]]
        if isinstance(sigs, str):
            for fn in ported:
                uncovered.setdefault(fn, "aggregate " + agg["name"] + ": " + sigs)
            continue
        setups = ["settings"] + (["mood"] if any("ports_mood" in t for s in sigs for t in s) else [])
        group = Group(module, "agg-" + agg["name"] + "-" + str(agg["oid"]), setups, agg["name"])
        name = function_name(catalog, agg["name"])
        for sig in sigs:
            if not sig:
                group.calls.append(Call(name + "(*)", " FROM (VALUES (1), (2)) v(x)"))
                group.calls.append(Call(name + "(*)", " FROM (VALUES (1)) v(x) WHERE false"))
                continue
            columns = ["c" + str(i) for i in range(len(sig))]
            args = []
            collated = False
            for c, t in zip(columns, sig):
                if not collated and is_collatable(catalog, t):
                    args.append(c + ' COLLATE "C"')
                    collated = True
                else:
                    args.append(c)
            vals = argument_values(agg["name"], sig)
            ordinary = [o for o, _ in vals]
            boundary = [b for _, b in vals]

            def rows_of(per_column):
                n = max(len(col) for col in per_column)
                rows = []
                for r in range(n):
                    rows.append("(" + ", ".join(
                        literal(t, col[r] if r < len(col) else col[0])
                        for t, col in zip(sig, per_column)) + ")")
                return rows

            datasets = [
                rows_of([o[:2] + o[:1] for o in ordinary]),
                rows_of([[o[0], None] for o in ordinary]),
                rows_of([[None] for _ in ordinary]),
            ]
            if all(boundary):
                datasets.append(rows_of([o[:1] + b for o, b in zip(ordinary, boundary)]))
            source = " FROM (VALUES {rows}) v(" + ", ".join(columns) + ")"
            select = name + "(" + ", ".join(args) + ")"
            if agg["name"] == "array_agg" and sig[0].endswith("[]"):
                # The result is an array of arrays. Its text has `{{`, which a block of a
                # .sqltest file cannot hold, so the test reads its dimensions and elements.
                select = "array_dims({0}), array_to_string({0}, ',')".format(select)
            for rows in datasets:
                group.calls.append(Call(select, source.format(rows=", ".join(rows))))
            group.calls.append(Call(name + "(" + ", ".join(args) + ")",
                                    source.format(rows=", ".join(datasets[0][:1])) + " WHERE false"))
        if catalog.type_name(agg["rettype"]) in FEWER_DIGITS_TYPES:
            group.use_fewer_digits()
        groups.append(group)
        for fn in ported:
            covered.add(fn)
    return groups


# ---------------------------------------------------------------------------
# The test files.


def block_text(text):
    """Text that a block of a .sqltest file gives back as `text`, or None."""
    if "{{" in text:
        return None
    depth = 0
    for c in text:
        depth += {"{": 1, "}": -1}.get(c, 0)
        if depth < 0:
            break
    if depth == 0 and "\\" not in text:
        return text
    escaped = text.replace("\\", "\\\\").replace("{", "\\{").replace("}", "\\}")
    return escaped


NO_ROWS = "\x00no rows"


def expectation(rows):
    """The lines of an expect block for rows, and whether it must be raw."""
    if not rows:
        return NO_ROWS, False
    lines = ["|".join("" if v is None else v for v in row) for row in rows]
    text = "\n".join(lines)
    raw = any(line != line.strip() for line in text.split("\n")) or text.strip() != text
    if rows and text == "":
        raw = False
    return text, raw


def call_statement(call, answer):
    """The statement and expected rows of a call that succeeds: a NULL or
    empty result gets an IS NULL test, because the runner prints NULL as an
    empty string."""
    rows = answer[1]
    if call.scalar and len(rows) == 1 and len(rows[0]) == 1:
        value = rows[0][0]
        if value is None:
            return "SELECT (" + call.select + ") IS NULL" + call.source + ";", [["t"]]
        if value == "":
            return ("SELECT " + call.select + ", (" + call.select + ") IS NULL" + call.source
                    + ";", [["", "f"]])
    return call.sql(), rows


def is_utf8(text):
    try:
        text.encode()
        return True
    except UnicodeEncodeError:
        return False


def test_name(text):
    return re.sub(r"[^A-Za-z0-9_-]+", "-", text).strip("-")


def render(groups, answers, one_call_per_test, skipped):  # noqa: C901
    """{module: text of the file}."""
    files = OrderedDict()
    for group in groups:
        body = files.setdefault(group.module, [])
        success = []
        errors = []
        gaps = []
        for call in group.calls:
            kind, value = answers[call.sql()]
            if kind == "unreadable":
                skipped.append((group.name, call.sql(), "the result has control characters"))
                continue
            if kind == "error":
                if value == "57014":
                    skipped.append((group.name, call.sql(), "timed out"))
                    continue
                sql = block_text(call.sql())
                if sql is None:
                    skipped.append((group.name, call.sql(), "{{ in the SQL"))
                    continue
                errors.append((sql, value))
                continue
            if any(not is_utf8(v) for row in value for v in row if v is not None):
                skipped.append((group.name, call.sql(), "the result is not UTF-8"))
                continue
            statement, rows = call_statement(call, (kind, value))
            sql = block_text(statement)
            text, raw = expectation(rows)
            expected = text if text == NO_ROWS else block_text(text)
            if sql is None or expected is None:
                skipped.append((group.name, call.sql(), "{{ in the SQL or the result"))
                continue
            if "\n" in sql:
                skipped.append((group.name, call.sql(), "line break in the SQL"))
                continue
            gap = known_gap(group.function, call.sql())
            if gap is not None:
                gaps.append((sql, expected, raw, gap))
                continue
            success.append((sql, expected, raw))
        base = test_name(group.name)
        setups = "".join("@setup " + s + "\n" for s in group.setups)
        if one_call_per_test:
            for k, (sql, expected, raw) in enumerate(success):
                body.append(success_test(setups, base + "-" + str(k), [(sql, expected, raw)]))
        else:
            # Calls whose expected block must be raw get their own test.
            plain = [s for s in success if not s[2]]
            raws = [s for s in success if s[2]]
            if plain:
                body.append(success_test(setups, base, plain))
            for k, s in enumerate(raws):
                body.append(success_test(setups, base + "-raw-" + str(k), [s]))
        for k, (sql, state) in enumerate(errors):
            body.append(setups + "test " + base + "-error-" + str(k) + " {\n    " + sql
                        + "\n}\n@sqlstate " + state + "\nexpect error {\n}\n")
        for k, (sql, expected, raw, (label, reason)) in enumerate(gaps):
            test = success_test(setups, base + "-gap-" + str(k), [(sql, expected, raw)])
            body.append("# " + reason + '.\n@compat-gap "' + label + '"\n' + test
                        + "@sqlstate 0A000\nexpect @tursopg error {}\n")
    return files


def known_gap(function, sql):
    """(label, reason) of the row of KNOWN_GAPS that the call matches, or None."""
    for name, pattern, label, reason in KNOWN_GAPS:
        if function == name and re.search(pattern, sql):
            return label, reason
    return None


def success_test(setups, name, statements):
    sql = "\n".join("    " + s for s, _, _ in statements)
    if len(statements) == 1 and statements[0][2]:
        return (setups + "test " + name + " {\n" + sql + "\n}\nexpect raw {\n"
                + statements[0][1] + "\n}\n")
    expected = "\n".join(
        "\n".join("    " + line for line in e.split("\n")) for _, e, _ in statements
        if e != NO_ROWS)
    return setups + "test " + name + " {\n" + sql + "\n}\nexpect {\n" + expected + "\n}\n"


HEADER = """# Generated by generate.py in this directory. Do not edit this file by hand:
# change generate.py and run it again (see its documentation).
#
# Calls of the PostgreSQL functions whose ports are in
# postgres/frontend/functions/{module}.rs, with ordinary values, boundary
# values and NULL. The expected results are the answers of PostgreSQL 18.

@database :memory:

setup settings {{
{settings}
}}
"""


def write_files(files, directory):
    os.makedirs(directory, exist_ok=True)
    for name in os.listdir(directory):
        if name.endswith(".sqltest"):
            os.remove(os.path.join(directory, name))
    for module, tests in sorted(files.items()):
        text = HEADER.format(module=module, settings="\n".join("    " + s for s in SETTINGS))
        used = {line[len("@setup "):] for t in tests for line in t.split("\n")
                if line.startswith("@setup ")}
        for name, statements in OBJECTS.items():
            if name in used:
                text += "\nsetup " + name + " {\n" + "\n".join("    " + s for s in statements) + "\n}\n"
        text += "\n" + "\n".join(tests)
        with open(os.path.join(directory, module + ".sqltest"), "w") as f:
            f.write(text)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--report", help="write the rows that got no test to this file")
    parser.add_argument("--one-call-per-test", metavar="DIR",
                        help="write the files to DIR with one call in each test")
    parser.add_argument("psql", nargs="+", help="the psql command")
    args = parser.parse_args()
    server = Server(args.psql)
    version = server.rows("SELECT current_setting('server_version_num')")[0][0]
    if not version.startswith("18"):
        raise SystemExit("the server must be PostgreSQL 18, not " + version)
    ports = read_ports()
    catalog = Catalog(server, ports)
    covered = set()
    uncovered = {}
    groups = io_groups(catalog, ports, covered, uncovered, server)
    groups += aggregate_groups(catalog, ports, covered, uncovered)
    groups += direct_groups(catalog, ports, covered, uncovered)
    statements = sorted({c.sql() for g in groups for c in g.calls})
    answers = run_calls(server, statements)
    skipped = []
    files = render(groups, answers, args.one_call_per_test is not None, skipped)
    write_files(files, args.one_call_per_test or HERE)
    if args.report:
        with open(args.report, "w") as f:
            for oid, reason in sorted(uncovered.items()):
                if oid in covered:
                    continue
                p = catalog.by_oid[oid]
                f.write("\t".join([ports[p["prosrc"]][0], p["prosrc"], str(oid), p["name"] + "("
                                   + ", ".join(catalog.type_name(a) for a in p["args"]) + ")",
                                   reason]) + "\n")
            for oid, p in sorted(catalog.by_oid.items()):
                if oid not in covered and oid not in uncovered:
                    f.write("\t".join([ports[p["prosrc"]][0], p["prosrc"], str(oid), p["name"],
                                       "no test"]) + "\n")
            for name, sql, reason in skipped:
                f.write("\t".join(["skipped call", name, sql, reason]) + "\n")


if __name__ == "__main__":
    main()
