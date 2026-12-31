"""Writes the tests of expressions that mix two types: types/mixed-*.sqltest.

Each test puts a value of one type and a value of another type into one
construct, such as CASE, UNION or IN, and selects the result and its
pg_typeof, or gets the error. Each pair of types is tested in both orders,
because PostgreSQL's rules for a common type look at the order of the inputs.
The values show which common type PostgreSQL picked: for example 0.1 as a
numeric with 22 digits and 0.1 as a float8 are equal only as float8.

Run it from the root of the repository:
python3 -I postgres/conformance/pg-sqltests/generators/mixed_types.py
"""

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from sqltest_matrix import Case, write_file  # noqa: E402

OUT = pathlib.Path(__file__).resolve().parents[1] / "types"
SCRIPT = "postgres/conformance/pg-sqltests/generators/mixed_types.py"

# The objects that a value needs, by the name of its type.
OBJECTS = {
    "dint": "CREATE DOMAIN dint AS int4 CHECK (VALUE > 0)",
    "dtext": "CREATE DOMAIN dtext AS text CHECK (VALUE <> '')",
    "mood": "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
}

# The column type of each type name, for the tests that compare two columns.
COLUMN_TYPES = {
    "int2": "int2",
    "int4": "int4",
    "int8": "int8",
    "numeric": "numeric",
    "float4": "float4",
    "float8": "float8",
    "text": "text",
    "varchar": "varchar(5)",
    "char": "char(3)",
    "char5": "char(5)",
    "bool": "bool",
    "date": "date",
    "timestamp": "timestamp",
    "timestamptz": "timestamptz",
    "oid": "oid",
    "dint": "dint",
    "dtext": "dtext",
    "mood": "mood",
}

# The pg_type.typname of each type name, for the labels of gap tests.
TYPNAMES = dict(COLUMN_TYPES, varchar="varchar", char="bpchar", char5="bpchar", unknown="unknown", null="unknown")

# Each pair: the name and a value of the first type, then of the second type.
# The values are close, so that the answer shows the type that they were
# compared or converted in.
PAIRS = [
    ("int2", "7::int2", "int4", "7"),
    ("int2", "32767::int2", "int8", "3000000000::int8"),
    ("int4", "2147483647", "int8", "2147483648::int8"),
    ("int4", "1", "numeric", "1.0"),
    ("int8", "9007199254740993::int8", "numeric", "9007199254740992.0"),
    ("int8", "9007199254740993::int8", "float8", "9007199254740992::float8"),
    ("int4", "16777217", "float4", "16777216::float4"),
    ("numeric", "0.1000000000000000000001", "float8", "0.1::float8"),
    ("numeric", "0.1000000000000000000001", "float4", "0.1::float4"),
    ("float4", "0.1::float4", "float8", "0.1::float8"),
    ("text", "'ab'::text", "varchar", "'ab'::varchar(5)"),
    ("text", "'ab '::text", "char", "'ab'::char(3)"),
    ("varchar", "'ab '::varchar(5)", "char", "'ab'::char(3)"),
    ("char", "'ab'::char(3)", "char5", "'ab'::char(5)"),
    ("char", "'ab'::char(3)", "unknown", "'ab '"),
    ("text", "'ab'::text", "unknown", "'ab'"),
    ("varchar", "'ab'::varchar(2)", "unknown", "'abc'"),
    ("unknown", "'ab'", "unknown", "'cd'"),
    ("int4", "1", "unknown", "'01'"),
    ("numeric", "1.50", "unknown", "'1.5'"),
    ("float8", "0.1::float8", "unknown", "'0.1000000000000000000001'"),
    ("bool", "true", "unknown", "'yes'"),
    ("date", "'2024-01-02'::date", "unknown", "'2024-01-02'"),
    ("timestamptz", "'2024-01-02 03:04:05+00'::timestamptz", "unknown", "'2024-01-02 05:04:05+02'"),
    ("int4", "1", "null", "NULL"),
    ("char", "'ab'::char(3)", "null", "NULL"),
    ("unknown", "'ab'", "null", "NULL"),
    ("null", "NULL", "null", "NULL"),
    ("date", "'2024-01-02'::date", "timestamp", "'2024-01-02 00:00'::timestamp"),
    ("date", "'2024-01-02'::date", "timestamptz", "'2024-01-02 00:00+00'::timestamptz"),
    ("timestamp", "'2024-01-02 00:00'::timestamp", "timestamptz", "'2024-01-02 00:00+00'::timestamptz"),
    ("oid", "4294967295::oid", "int4", "-1"),
    ("oid", "4294967295::oid", "int8", "4294967295::int8"),
    ("dint", "1::dint", "int4", "0"),
    ("dint", "1::dint", "int8", "3000000000::int8"),
    ("dint", "1::dint", "numeric", "1.5"),
    ("dint", "1::dint", "dint", "2::dint"),
    ("dint", "1::dint", "unknown", "'0'"),
    ("dtext", "'ab'::dtext", "text", "''::text"),
    ("dtext", "'ab'::dtext", "varchar", "'ab'::varchar(5)"),
    ("dtext", "'ab'::dtext", "unknown", "''"),
    ("mood", "'ok'::mood", "unknown", "'happy'"),
    ("mood", "'ok'::mood", "text", "'ok'::text"),
    ("mood", "'ok'::mood", "mood", "'sad'::mood"),
    ("int4", "1", "text", "'1'::text"),
    ("bool", "true", "int4", "1"),
]

# The pairs of the constructs that do not run on every pair.
CORE = {
    ("int4", "int8"),
    ("int8", "numeric"),
    ("numeric", "float8"),
    ("float4", "float8"),
    ("text", "char"),
    ("varchar", "char"),
    ("char", "unknown"),
    ("int4", "unknown"),
    ("dint", "unknown"),
    ("dint", "int4"),
    ("mood", "unknown"),
    ("date", "timestamptz"),
    ("oid", "int4"),
    ("int4", "text"),
}


def ordered_pairs(only_core=False):
    """Each pair in both orders, and a pair of one type once."""
    for left, left_value, right, right_value in PAIRS:
        if only_core and (left, right) not in CORE:
            continue
        yield left, left_value, right, right_value
        if left != right:
            yield right, right_value, left, left_value


def objects(*values):
    """The statements that create the domains and enums that the values use."""
    text = " ".join(values)
    return [sql for name, sql in OBJECTS.items() if f"::{name}" in text]


def case(construct, label, left, right, statements, a, b):
    return Case(f"{construct}-{left}-{right}", objects(a, b) + statements, label)


def case_construct(left, a, right, b):
    expr = f"CASE WHEN f THEN {a} ELSE {b} END"
    sql = f"SELECT {expr}, pg_typeof({expr}) FROM (VALUES (true), (false)) v(f)"
    return case("case", "syntax:case", left, right, [sql], a, b)


def function_construct(name):
    def make(left, a, right, b):
        expr = f"{name.upper()}({a}, {b})"
        return case(name, f"syntax:{name}", left, right, [f"SELECT {expr}, pg_typeof({expr})"], a, b)

    return make


def array_construct(left, a, right, b):
    expr = f"ARRAY[{a}, {b}]"
    return case("array", "syntax:array", left, right, [f"SELECT {expr}, pg_typeof({expr})"], a, b)


def values_construct(left, a, right, b):
    sql = f"SELECT x, pg_typeof(x) FROM (VALUES ({a}), ({b})) v(x)"
    return case("values", "syntax:values", left, right, [sql], a, b)


def in_list(left, a, right, b):
    sql = f"SELECT {a} IN ({b}, {b}), {a} NOT IN ({b}, {b})"
    return case("in-list", "syntax:in-list", left, right, [sql], a, b)


def in_subquery_item(left, a, right, b):
    sql = f"SELECT {a} IN ((SELECT {b}), {b}), {a} IN ((SELECT {b}))"
    return case("in-subquery-item", "syntax:in-subquery", left, right, [sql], a, b)


def set_operation(name, operator):
    def make(left, a, right, b):
        sql = f"SELECT x, pg_typeof(x) FROM (SELECT {a} AS x {operator} SELECT {b}) s ORDER BY 1"
        return case(name, "syntax:set-operation", left, right, [sql], a, b)

    return make


def three_inputs(left, a, right, b):
    sql = f"SELECT x, pg_typeof(x) FROM (SELECT {a} AS x UNION ALL SELECT {b} UNION SELECT {a}) s ORDER BY 1"
    return case("union-of-three", "syntax:set-operation", left, right, [sql], a, b)


def parenthesized_inputs(left, a, right, b):
    inner = f"(SELECT {a} AS x ORDER BY 1 LIMIT 1) UNION ALL (SELECT {b} ORDER BY 1 LIMIT 1)"
    sql = f"SELECT x, pg_typeof(x) FROM ({inner}) s ORDER BY 1"
    return case("union-with-limit", "syntax:set-operation", left, right, [sql], a, b)


def comparison(left, a, right, b):
    if "unknown" in (left, right) or "null" in (left, right):
        return None
    table = f"CREATE TABLE t (a {COLUMN_TYPES[left]}, b {COLUMN_TYPES[right]})"
    statements = [table, f"INSERT INTO t VALUES ({a}, {b})", "SELECT a = b, a < b, a <> b FROM t"]
    label = f"operator:{TYPNAMES[left]} = {TYPNAMES[right]}"
    return case("compare-columns", label, left, right, statements, a, b)


def from_columns(name, label, template):
    """A construct on two columns of a table t, or on the value itself where its type has no column.

    In `template`, {a} and {b} are the two inputs.
    """

    def make(left, a, right, b):
        columns, values = [], []
        inputs = {}
        for key, type_name, value in (("a", left, a), ("b", right, b)):
            if type_name in COLUMN_TYPES:
                columns.append(f"{key} {COLUMN_TYPES[type_name]}")
                values.append(value)
                inputs[key] = key
            else:
                inputs[key] = value
        if not columns:
            return None
        statements = [
            f"CREATE TABLE t ({', '.join(columns)})",
            f"INSERT INTO t VALUES ({', '.join(values)})",
            template.format(**inputs),
        ]
        return case(name, label, left, right, statements, a, b)

    return make


COLUMN_CONSTRUCTS = [
    (
        "columns-case",
        "syntax:case",
        "SELECT CASE WHEN f THEN {a} ELSE {b} END, pg_typeof(CASE WHEN f THEN {a} ELSE {b} END) "
        "FROM t, (VALUES (true), (false)) v(f)",
    ),
    ("columns-coalesce", "syntax:coalesce", "SELECT COALESCE({a}, {b}), pg_typeof(COALESCE({a}, {b})) FROM t"),
    ("columns-greatest", "syntax:greatest", "SELECT GREATEST({a}, {b}), pg_typeof(GREATEST({a}, {b})) FROM t"),
    ("columns-nullif", "syntax:nullif", "SELECT NULLIF({a}, {b}), pg_typeof(NULLIF({a}, {b})) FROM t"),
    ("columns-array", "syntax:array", "SELECT ARRAY[{a}, {b}], pg_typeof(ARRAY[{a}, {b}]) FROM t"),
    ("columns-in-list", "syntax:in-list", "SELECT {a} IN ({b}, {b}), {a} NOT IN ({b}, {b}) FROM t"),
    (
        "columns-union",
        "syntax:set-operation",
        "SELECT x, pg_typeof(x) FROM (SELECT {a} AS x FROM t UNION SELECT {b} FROM t) s ORDER BY 1",
    ),
    (
        "columns-values",
        "syntax:values",
        "SELECT x, pg_typeof(x) FROM t, LATERAL (VALUES ({a}), ({b})) v(x) ORDER BY 1",
    ),
]


def column_construct(name):
    for construct, label, template in COLUMN_CONSTRUCTS:
        if construct == name:
            return from_columns(construct, label, template)
    raise KeyError(name)


FILES = [
    (
        "mixed-case-and-coalesce.sqltest",
        "CASE and COALESCE of a value of one type and a value of another type.",
        [(case_construct, False), (function_construct("coalesce"), True)],
    ),
    (
        "mixed-greatest-least-nullif.sqltest",
        "GREATEST, LEAST and NULLIF of a value of one type and a value of another type.",
        [
            (function_construct("greatest"), True),
            (function_construct("least"), True),
            (function_construct("nullif"), False),
        ],
    ),
    (
        "mixed-in.sqltest",
        "IN with a list of items, and IN with a subquery as an item, of two types.",
        [(in_list, False), (in_subquery_item, True)],
    ),
    (
        "mixed-union.sqltest",
        "UNION and UNION ALL of a value of one type and a value of another type.",
        [(set_operation("union", "UNION"), False), (set_operation("union-all", "UNION ALL"), True)],
    ),
    (
        "mixed-set-operations.sqltest",
        "INTERSECT, EXCEPT, a UNION of three inputs, and inputs in parentheses with\n"
        "ORDER BY and LIMIT, of a value of one type and a value of another type.",
        [
            (set_operation("intersect", "INTERSECT"), True),
            (set_operation("except", "EXCEPT"), True),
            (three_inputs, True),
            (parenthesized_inputs, True),
        ],
    ),
    (
        "mixed-array-and-values.sqltest",
        "ARRAY[...] and a VALUES list of a value of one type and a value of another type.",
        [(array_construct, True), (values_construct, True)],
    ),
    (
        "mixed-columns-case.sqltest",
        "CASE, COALESCE and GREATEST of a column of one type and a column of another\n"
        "type. An untyped string literal or NULL stays a literal, because it has no\n"
        "column type.",
        [
            (column_construct("columns-case"), False),
            (column_construct("columns-coalesce"), True),
            (column_construct("columns-greatest"), True),
        ],
    ),
    (
        "mixed-columns-in-nullif-array.sqltest",
        "IN with a list of items, NULLIF and ARRAY[...] of a column of one type and a\n"
        "column of another type. An untyped string literal or NULL stays a literal,\n"
        "because it has no column type.",
        [
            (column_construct("columns-in-list"), False),
            (column_construct("columns-nullif"), True),
            (column_construct("columns-array"), True),
        ],
    ),
    (
        "mixed-columns-union-and-values.sqltest",
        "UNION and a VALUES list of a column of one type and a column of another type.\n"
        "An untyped string literal or NULL stays a literal, because it has no column\n"
        "type.",
        [(column_construct("columns-union"), False), (column_construct("columns-values"), True)],
    ),
    (
        "mixed-column-comparisons.sqltest",
        "The comparison operators between a column of one type and a column of another type.",
        [(comparison, False)],
    ),
]

HEADER = f"""Generated by {SCRIPT}. Do not edit by hand.

{{summary}}
Each pair of types is tested in both orders. The values are close, so that
the answer shows the type that PostgreSQL compared or converted them in. The
expected answers come from PostgreSQL 18.7.
"""


def main():
    log = []
    selected = sys.argv[1:]
    for name, summary, constructs in FILES:
        if selected and name not in selected:
            continue
        cases = []
        for make, only_core in constructs:
            for pair in ordered_pairs(only_core):
                made = make(*pair)
                if made:
                    cases.append(made)
        print(f"{name}: {len(cases)} cases", file=sys.stderr)
        write_file(OUT / name, HEADER.format(summary=summary), cases, log)
    print(json.dumps(log, indent=1))


if __name__ == "__main__":
    main()
