"""Writes the tests of DDL on objects that stored expressions use: ddl-on-*.sqltest.

A stored expression is a column default, a CHECK constraint, a generated
column, an index expression, the predicate of a partial index, the body of an
SQL function or the CHECK constraint of a domain. Each test makes one stored
expression that uses a column, a table, a function, a sequence or a type, and
then runs one DDL statement on that object. When PostgreSQL refuses the DDL,
the test ends with the error. Otherwise it selects the definition that
PostgreSQL prints for the stored expression, and runs a statement that makes
the expression run. A second test, named `...-then-<what>`, runs a statement
that can fail because of the expression, such as an INSERT that a CHECK
refuses.

The definition of an SQL function is its prosrc, not pg_get_functiondef,
because tursopg does not have pg_get_functiondef and the tests are about the
DDL.

Run it from the root of the repository:
python3 -I postgres/conformance/pg-sqltests/generators/ddl_dependents.py
"""

import dataclasses
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from sqltest_matrix import Case, postgres_answer, write_file  # noqa: E402

OUT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = "postgres/conformance/pg-sqltests/generators/ddl_dependents.py"


def defaults(table):
    return (
        "SELECT a.attname, pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d "
        "JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
        f"WHERE d.adrelid = '{table}'::regclass ORDER BY a.attnum"
    )


def checks(table):
    return (
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
        f"WHERE conrelid = '{table}'::regclass AND contype = 'c' ORDER BY conname"
    )


def indexes(table):
    return f"SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid = '{table}'::regclass ORDER BY 1"


def columns(table):
    return (
        "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
        f"WHERE attrelid = '{table}'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
    )


def function_source(*names):
    listed = ", ".join(f"'{name}'" for name in names)
    return (
        f"SELECT proname, prosrc FROM pg_proc WHERE proname IN ({listed}) "
        "AND pronamespace = current_schema()::regnamespace ORDER BY proname"
    )


def domain_checks(domain):
    return (
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
        f"WHERE contypid = '{domain}'::regtype ORDER BY conname"
    )


@dataclasses.dataclass
class Fixture:
    """A stored expression that uses an object.

    `show`, `use` and `then` get the names of the objects after the DDL, in a
    dict: t is the table, a the column, f the function, s the sequence, e the
    enum, d the domain and v the enum value. A name is None when the DDL
    dropped the object. `use` returns statements that run the expression,
    and `then` returns statements that can fail because of it.
    """

    name: str
    setup: list
    show: object
    use: object = None
    then: object = None
    then_name: str = "insert"
    label: str = None
    comment: str = ""


@dataclasses.dataclass
class Ddl:
    """A DDL statement, and how it changes the names of the objects."""

    name: str
    sql: str
    label: str
    renames: dict = dataclasses.field(default_factory=dict)


NAMES = {"t": "t", "a": "a", "f": "f", "s": "s", "e": "e", "d": "d", "v": None, "new": None}


def make_cases(fixture, ddl):
    """The cases of one fixture and one DDL statement."""
    names = dict(NAMES, **ddl.renames)
    statements = list(fixture.setup) + [ddl.sql.format(**names)]
    name = f"{ddl.name}-{fixture.name}"
    label = fixture.label or ddl.label
    probe = Case(name, statements, label)
    if postgres_answer(probe).is_error():
        return [Case(name, statements, label, fixture.comment)]
    main = statements + [fixture.show(names)] + (fixture.use(names) if fixture.use else [])
    cases = [Case(name, main, label, fixture.comment)]
    if fixture.then:
        cases.append(Case(f"{name}-then-{fixture.then_name}", statements + fixture.then(names), label))
    return cases


def insert(table, column_values, other_values):
    """An INSERT that leaves out the columns that the DDL dropped."""
    pairs = [(c, v) for c, v in column_values + other_values if c]
    names = ", ".join(c for c, _ in pairs)
    values = ", ".join(v for _, v in pairs)
    return f"INSERT INTO {table} ({names}) VALUES ({values})"


# Area: a column that a stored expression uses.

COLUMN_FIXTURES = [
    Fixture(
        "check",
        ["CREATE TABLE t (a int CHECK (a > 0), b int)"],
        lambda n: checks(n["t"]),
        lambda n: [insert("t", [(n["a"], "1")], [("b", "1")]), "SELECT * FROM t"],
        lambda n: [insert("t", [(n["a"], "0")], [("b", "1")]), "SELECT * FROM t"],
    ),
    Fixture(
        "table-check",
        ["CREATE TABLE t (a int, b int, CHECK (a < b))"],
        lambda n: checks(n["t"]),
        lambda n: [insert("t", [(n["a"], "1")], [("b", "2")]), "SELECT * FROM t"],
        lambda n: [insert("t", [(n["a"], "2")], [("b", "1")]), "SELECT * FROM t"],
    ),
    Fixture(
        "generated-column",
        ["CREATE TABLE t (a int, b int, g int GENERATED ALWAYS AS (a * 2) STORED)"],
        lambda n: defaults(n["t"]),
        lambda n: [insert("t", [(n["a"], "3")], [("b", "1")]), "SELECT * FROM t"],
    ),
    Fixture(
        "virtual-generated-column",
        ["CREATE TABLE t (a int, b int, g int GENERATED ALWAYS AS (a * 2) VIRTUAL)"],
        lambda n: defaults(n["t"]),
        lambda n: [insert("t", [(n["a"], "3")], [("b", "1")]), "SELECT * FROM t"],
        label="syntax:virtual-generated-column",
    ),
    Fixture(
        "index-expression",
        ["CREATE TABLE t (a int, b int)", "CREATE INDEX ti ON t ((a + 1))"],
        lambda n: indexes(n["t"]),
        lambda n: [insert("t", [(n["a"], "3")], [("b", "1")]), "SELECT * FROM t"],
    ),
    Fixture(
        "partial-index",
        ["CREATE TABLE t (a int, b int)", "CREATE UNIQUE INDEX ti ON t (b) WHERE a > 0"],
        lambda n: indexes(n["t"]),
        lambda n: [
            insert("t", [(n["a"], "1")], [("b", "5")]),
            insert("t", [(n["a"], "-1")], [("b", "5")]),
            "SELECT count(*) FROM t",
        ],
        lambda n: [
            insert("t", [(n["a"], "1")], [("b", "5")]),
            insert("t", [(n["a"], "2")], [("b", "5")]),
            "SELECT count(*) FROM t",
        ],
    ),
    Fixture(
        "function-body",
        ["CREATE TABLE t (a int, b int)", "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql AS 'SELECT sum(a) FROM t'"],
        lambda n: function_source("f"),
        lambda n: [insert("t", [(n["a"], "4")], [("b", "1")]), "SELECT count(*) FROM t"],
        lambda n: [insert("t", [(n["a"], "4")], [("b", "1")]), "SELECT f(), 1"],
        then_name="call",
    ),
    Fixture(
        "begin-atomic-function-body",
        [
            "CREATE TABLE t (a int, b int)",
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql BEGIN ATOMIC SELECT sum(a) FROM t; END",
        ],
        lambda n: function_source("f"),
        then=lambda n: [insert("t", [(n["a"], "4")], [("b", "1")]), "SELECT f(), 1"],
        then_name="call",
        label="syntax:create-function",
    ),
]

COLUMN_DDLS = [
    Ddl("rename-column-used-by", "ALTER TABLE t RENAME COLUMN a TO c", "syntax:alter-table", {"a": "c"}),
    Ddl("drop-column-used-by", "ALTER TABLE t DROP COLUMN a", "syntax:alter-table", {"a": None}),
    Ddl("drop-column-cascade-used-by", "ALTER TABLE t DROP COLUMN a CASCADE", "syntax:alter-table", {"a": None}),
    Ddl("alter-column-to-bigint-used-by", "ALTER TABLE t ALTER COLUMN a TYPE bigint", "syntax:alter-table"),
    Ddl("alter-column-to-text-used-by", "ALTER TABLE t ALTER COLUMN a TYPE text", "syntax:alter-table"),
]


def column_cases():
    cases = []
    for fixture in COLUMN_FIXTURES:
        for ddl in COLUMN_DDLS:
            if fixture.name.startswith(("virtual", "begin-atomic")) and ddl.name.startswith("alter-column-to-bigint"):
                continue
            cases += make_cases(fixture, ddl)
    return cases


# Area: a table that a stored expression uses.

TABLE_FIXTURES = [
    Fixture(
        "check",
        ["CREATE TABLE t (a int CHECK (a > 0), b int)"],
        lambda n: checks(n["t"]),
        lambda n: [f"INSERT INTO {n['t']} VALUES (1, 1)", f"SELECT * FROM {n['t']}"],
        lambda n: [f"INSERT INTO {n['t']} VALUES (0, 1)", f"SELECT * FROM {n['t']}"],
    ),
    Fixture(
        "generated-column",
        ["CREATE TABLE t (a int, g int GENERATED ALWAYS AS (a * 2) STORED)"],
        lambda n: defaults(n["t"]),
        lambda n: [f"INSERT INTO {n['t']} (a) VALUES (3)", f"SELECT * FROM {n['t']}"],
    ),
    Fixture(
        "index-expression",
        ["CREATE TABLE t (a int, b int)", "CREATE INDEX ti ON t ((a + 1))"],
        lambda n: indexes(n["t"]),
        lambda n: [f"INSERT INTO {n['t']} VALUES (3, 1)", f"SELECT b FROM {n['t']} WHERE a + 1 = 4"],
    ),
    Fixture(
        "partial-index",
        ["CREATE TABLE t (a int, b int)", "CREATE UNIQUE INDEX ti ON t (b) WHERE a > 0"],
        lambda n: indexes(n["t"]),
        then=lambda n: [f"INSERT INTO {n['t']} VALUES (1, 5)", f"INSERT INTO {n['t']} VALUES (2, 5)"],
    ),
    Fixture(
        "serial-column",
        ["CREATE TABLE t (a serial, b int)"],
        lambda n: defaults(n["t"]),
        lambda n: [f"INSERT INTO {n['t']} (b) VALUES (7)", f"SELECT * FROM {n['t']}"],
    ),
    Fixture(
        "function-body",
        [
            "CREATE TABLE t (a int, b int)",
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM t'",
        ],
        lambda n: function_source("f"),
        then=lambda n: ["SELECT f(), 1"],
        then_name="call",
    ),
    Fixture(
        "begin-atomic-function-body",
        [
            "CREATE TABLE t (a int, b int)",
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql BEGIN ATOMIC SELECT count(*) FROM t; END",
        ],
        lambda n: function_source("f"),
        then=lambda n: ["SELECT f(), 1"],
        then_name="call",
        label="syntax:create-function",
    ),
]


def dropped_relations():
    return (
        "SELECT relname FROM pg_class WHERE relname IN ('t', 'ti', 't_a_seq') "
        "AND relnamespace = current_schema()::regnamespace ORDER BY 1"
    )


TABLE_DDLS = [
    Ddl("rename-table-used-by", "ALTER TABLE t RENAME TO t2", "syntax:alter-table", {"t": "t2"}),
]


def table_cases():
    cases = []
    for fixture in TABLE_FIXTURES:
        cases += make_cases(fixture, TABLE_DDLS[0])
    for fixture in TABLE_FIXTURES:
        if fixture.name not in ("serial-column", "function-body", "begin-atomic-function-body"):
            continue
        dropped = dataclasses.replace(fixture, show=lambda n: dropped_relations(), use=None)
        if fixture.name == "serial-column":
            dropped.show = lambda n: (
                "SELECT count(*) FROM pg_class "
                "WHERE relname = 't_a_seq' AND relnamespace = current_schema()::regnamespace"
            )
        cases += make_cases(dropped, Ddl("drop-table-used-by", "DROP TABLE t", "syntax:drop-table"))
        if fixture.name == "begin-atomic-function-body":
            dropped.show = lambda n: function_source("f")
            cases += make_cases(dropped, Ddl("drop-table-cascade-used-by", "DROP TABLE t CASCADE", "syntax:drop-table"))
    return cases + drop_index_cases()


def drop_index_cases():
    fixtures = [
        Fixture(
            "expression-index",
            ["CREATE TABLE t (a int, b int)", "CREATE INDEX ti ON t ((a + 1))"],
            lambda n: indexes("t"),
            lambda n: ["INSERT INTO t VALUES (3, 1)", "SELECT b FROM t WHERE a + 1 = 4"],
        ),
        Fixture(
            "partial-unique-index",
            ["CREATE TABLE t (a int, b int)", "CREATE UNIQUE INDEX ti ON t (b) WHERE a > 0"],
            lambda n: indexes("t"),
            lambda n: ["INSERT INTO t VALUES (1, 5)", "INSERT INTO t VALUES (2, 5)", "SELECT count(*) FROM t"],
        ),
        Fixture(
            "index-of-a-unique-constraint",
            ["CREATE TABLE t (a int, CONSTRAINT ti UNIQUE (a))"],
            lambda n: indexes("t"),
        ),
        Fixture(
            "index-of-a-foreign-key",
            ["CREATE TABLE p (id int)", "CREATE UNIQUE INDEX ti ON p (id)", "CREATE TABLE c (x int REFERENCES p (id))"],
            lambda n: "SELECT conname, contype FROM pg_constraint WHERE conrelid = 'c'::regclass ORDER BY 1",
            lambda n: ["INSERT INTO c VALUES (9)", "SELECT * FROM c"],
        ),
    ]
    cases = []
    for fixture in fixtures:
        cases += make_cases(fixture, Ddl("drop-index", "DROP INDEX ti", "syntax:drop-index"))
        cases += make_cases(fixture, Ddl("drop-index-cascade", "DROP INDEX ti CASCADE", "syntax:drop-index"))
    return cases


# Area: a function that a stored expression uses.

FUNCTION_SETUP = "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x + 1'"

FUNCTION_FIXTURES = [
    Fixture(
        "default",
        [FUNCTION_SETUP, "CREATE TABLE t (a int DEFAULT f(1), b int)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (b) VALUES (1)", "SELECT * FROM t"],
    ),
    Fixture(
        "check",
        [FUNCTION_SETUP, "CREATE TABLE t (a int CHECK (f(a) > 0), b int)"],
        lambda n: checks("t"),
        lambda n: ["INSERT INTO t VALUES (5, 1)", "SELECT * FROM t"],
        lambda n: ["INSERT INTO t VALUES (1, 1)", "SELECT * FROM t"],
    ),
    Fixture(
        "table-check",
        [FUNCTION_SETUP, "CREATE TABLE t (a int, b int, CHECK (f(a) < b))"],
        lambda n: checks("t"),
        lambda n: ["INSERT INTO t VALUES (1, 5)", "SELECT * FROM t"],
        lambda n: ["INSERT INTO t VALUES (1, 1)", "SELECT * FROM t"],
    ),
    Fixture(
        "generated-column",
        [FUNCTION_SETUP, "CREATE TABLE t (a int, g int GENERATED ALWAYS AS (f(a)) STORED)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (a) VALUES (3)", "SELECT * FROM t"],
    ),
    Fixture(
        "index-expression",
        [FUNCTION_SETUP, "CREATE TABLE t (a int, b int)", "CREATE INDEX ti ON t ((f(a)))"],
        lambda n: indexes("t"),
        lambda n: ["INSERT INTO t VALUES (3, 1)", "SELECT count(*) FROM t"],
    ),
    Fixture(
        "partial-index",
        [FUNCTION_SETUP, "CREATE TABLE t (a int, b int)", "CREATE UNIQUE INDEX ti ON t (b) WHERE f(a) > 0"],
        lambda n: indexes("t"),
        then=lambda n: ["INSERT INTO t VALUES (1, 5)", "INSERT INTO t VALUES (1, 5)", "SELECT count(*) FROM t"],
    ),
    Fixture(
        "function-body",
        [FUNCTION_SETUP, "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql AS 'SELECT f(x) * 10'"],
        lambda n: function_source("f", "f2", "g"),
        then=lambda n: ["SELECT g(1), 1"],
        then_name="call",
    ),
    Fixture(
        "begin-atomic-function-body",
        [FUNCTION_SETUP, "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT f(x) * 10; END"],
        lambda n: function_source("f", "f2", "g"),
        then=lambda n: ["SELECT g(1), 1"],
        then_name="call",
        label="syntax:create-function",
    ),
    Fixture(
        "domain-check",
        [FUNCTION_SETUP, "CREATE DOMAIN d AS int CHECK (f(VALUE) > 0)"],
        lambda n: domain_checks("d"),
        lambda n: ["SELECT 5::d, 1"],
        lambda n: ["SELECT 1::d, 1"],
        then_name="cast",
    ),
]

REPLACEMENT = "CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x - 1'"

FUNCTION_DDLS = [
    Ddl("drop-function-used-by", "DROP FUNCTION f(int)", "syntax:drop-function", {"f": None}),
    Ddl("drop-function-cascade-used-by", "DROP FUNCTION f(int) CASCADE", "syntax:drop-function", {"f": None}),
    Ddl("replace-function-used-by", REPLACEMENT, "syntax:create-function"),
    Ddl("rename-function-used-by", "ALTER FUNCTION f(int) RENAME TO f2", "syntax:alter-function", {"f": "f2"}),
]


def function_cases():
    cases = [case for fixture in FUNCTION_FIXTURES for ddl in FUNCTION_DDLS for case in make_cases(fixture, ddl)]
    # PostgreSQL keeps the predicate of an index with the body of an
    # immutable SQL function in it, so a new body changes the predicate only
    # in a new session. Its documentation says that the result is undefined.
    cases = [case for case in cases if case.name != "replace-function-used-by-partial-index-then-insert"]
    return cases + replace_with_rows_cases()


def replace_with_rows_cases():
    """A new body of a function when the table already has rows.

    PostgreSQL keeps the index entries of the rows, and a DELETE does not
    compute their keys again. The last case shows that a function that no
    index uses can still get a new body.
    """
    rows = "INSERT INTO t VALUES (1, 10), (2, 20)"
    label = "syntax:create-function"
    return [
        Case(
            "replace-function-used-by-index-expression-with-rows",
            [FUNCTION_SETUP, "CREATE TABLE t (a int, b int)", "CREATE INDEX ti ON t ((f(a)))", rows, REPLACEMENT]
            + ["DELETE FROM t", "SELECT count(*) FROM t"],
            label,
        ),
        Case(
            "replace-function-used-by-partial-index-with-rows",
            [FUNCTION_SETUP, "CREATE TABLE t (a int, b int)", "CREATE UNIQUE INDEX ti ON t (b) WHERE f(a) > 0"]
            + [rows, REPLACEMENT, "DELETE FROM t", "INSERT INTO t VALUES (5, 10)", "SELECT * FROM t"],
            label,
        ),
        Case(
            "replace-function-used-by-function-used-by-index-with-rows",
            [
                "CREATE SCHEMA s",
                "CREATE FUNCTION s.f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x + 1'",
                "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT s.f(x) * 10'",
                "CREATE TABLE t (a int, b int)",
                "CREATE INDEX ti ON t ((g(a)))",
                rows,
                "CREATE OR REPLACE FUNCTION s.f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x - 1'",
                "DELETE FROM t",
                "SELECT count(*) FROM t",
            ],
            label,
        ),
        Case(
            "replace-function-not-used-by-index-with-rows",
            [
                FUNCTION_SETUP,
                "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT f(x) * 10'",
                "CREATE TABLE t (a int CHECK (f(a) > 0), b int)",
                "CREATE INDEX ti ON t (b)",
                rows,
                REPLACEMENT,
                "DELETE FROM t WHERE a = 1",
                "INSERT INTO t VALUES (5, 10)",
                "SELECT a, b, g(a) FROM t ORDER BY a",
            ],
            label,
        ),
    ]


# Area: a sequence that a stored expression uses.

SEQUENCE_FIXTURES = [
    Fixture(
        "default",
        ["CREATE SEQUENCE s", "CREATE TABLE t (a bigint DEFAULT nextval('s'), b int)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (b) VALUES (1)", "INSERT INTO t (b) VALUES (2)", "SELECT * FROM t ORDER BY b"],
    ),
    Fixture(
        "function-body",
        ["CREATE SEQUENCE s", "CREATE FUNCTION g() RETURNS bigint LANGUAGE sql AS 'SELECT nextval(''s'')'"],
        lambda n: function_source("g"),
        then=lambda n: ["SELECT g(), g()"],
        then_name="call",
    ),
]

SEQUENCE_DDLS = [
    Ddl("drop-sequence-used-by", "DROP SEQUENCE s", "syntax:drop-sequence"),
    Ddl("drop-sequence-cascade-used-by", "DROP SEQUENCE s CASCADE", "syntax:drop-sequence"),
    Ddl("rename-sequence-used-by", "ALTER SEQUENCE s RENAME TO s2", "syntax:alter-sequence"),
    Ddl("rename-sequence-with-alter-table-used-by", "ALTER TABLE s RENAME TO s2", "syntax:alter-table"),
]

SERIAL = Fixture(
    "serial-column",
    ["CREATE TABLE t (a serial, b int)"],
    lambda n: defaults("t"),
    lambda n: ["INSERT INTO t (b) VALUES (1)", "SELECT * FROM t"],
)

SERIAL_DDLS = [
    Ddl("drop-sequence-of", "DROP SEQUENCE t_a_seq", "syntax:drop-sequence"),
    Ddl("drop-sequence-cascade-of", "DROP SEQUENCE t_a_seq CASCADE", "syntax:drop-sequence"),
    Ddl("rename-sequence-of", "ALTER SEQUENCE t_a_seq RENAME TO s2", "syntax:alter-sequence"),
]


def sequence_cases():
    cases = [case for fixture in SEQUENCE_FIXTURES for ddl in SEQUENCE_DDLS for case in make_cases(fixture, ddl)]
    return cases + [case for ddl in SERIAL_DDLS for case in make_cases(SERIAL, ddl)]


# Area: an enum or a domain that a stored expression uses.

ENUM_SETUP = "CREATE TYPE e AS ENUM ('a', 'b', 'c')"

ENUM_FIXTURES = [
    (
        "a",
        Fixture(
            "column-type-and-default",
            [ENUM_SETUP, "CREATE TABLE t (c e DEFAULT 'a', n int)"],
            lambda n: defaults("t"),
            lambda n: ["INSERT INTO t (n) VALUES (1)"]
            + new_rows(n, "({new}, 2)")
            + ["SELECT * FROM t ORDER BY n", columns("t")],
        ),
    ),
    (
        "b",
        Fixture(
            "check",
            [ENUM_SETUP, "CREATE TABLE t (c e CHECK (c <> 'b'), n int)"],
            lambda n: checks("t"),
            lambda n: ["INSERT INTO t VALUES ('a', 1)"] + new_rows(n, "({new}, 2)") + ["SELECT * FROM t ORDER BY n"],
            lambda n: [f"INSERT INTO t VALUES ('{n['v'] or 'b'}', 1)", "SELECT * FROM t"],
        ),
    ),
    (
        "a",
        Fixture(
            "generated-column",
            [ENUM_SETUP, "CREATE TABLE t (c e, g bool GENERATED ALWAYS AS (c = 'a') STORED)"],
            lambda n: defaults("t"),
            lambda n: ["INSERT INTO t (c) VALUES ('a'), ('b')"]
            + new_rows(n, "({new})", "t (c)")
            + ["SELECT * FROM t ORDER BY c"],
        ),
    ),
    (
        "b",
        Fixture(
            "index-expression",
            [ENUM_SETUP, "CREATE TABLE t (c e, n int)", "CREATE INDEX ti ON t ((c < 'b'))"],
            lambda n: indexes("t"),
            lambda n: ["INSERT INTO t VALUES ('a', 1), ('c', 2)"]
            + new_rows(n, "({new}, 3)")
            + ["SELECT n FROM t WHERE c < 'c' ORDER BY n"],
        ),
    ),
    (
        "a",
        Fixture(
            "partial-index",
            [ENUM_SETUP, "CREATE TABLE t (c e, n int)", "CREATE UNIQUE INDEX ti ON t (n) WHERE c = 'a'"],
            lambda n: indexes("t"),
            lambda n: new_rows(n, "({new}, 5), ({new}, 5)") + ["SELECT count(*) FROM t"],
            lambda n: [f"INSERT INTO t VALUES ('{n['v'] or 'a'}', 5), ('{n['v'] or 'a'}', 5)"],
        ),
    ),
    (
        "b",
        Fixture(
            "function-body",
            [ENUM_SETUP, "CREATE FUNCTION g() RETURNS e LANGUAGE sql AS 'SELECT ''b''::e'"],
            lambda n: function_source("g"),
            then=lambda n: ["SELECT g(), 1"],
            then_name="call",
        ),
    ),
    (
        "c",
        Fixture(
            "domain-check",
            [ENUM_SETUP, "CREATE DOMAIN de AS e CHECK (VALUE <> 'c')"],
            lambda n: domain_checks("de"),
            lambda n: [f"SELECT 'a'::de, '{n['new'] or 'b'}'::de"],
            lambda n: [f"SELECT '{n['v'] or 'c'}'::de, 1"],
            then_name="cast",
        ),
    ),
]


def new_rows(names, values, target="t"):
    """An INSERT of the rows in `values` when the DDL added the enum value {new}."""
    if not names["new"]:
        return []
    return [f"INSERT INTO {target} VALUES " + values.format(new=f"'{names['new']}'")]


def enum_ddls(value):
    renamed = value * 2
    return [
        Ddl("drop-type-cascade-of-enum-used-by", "DROP TYPE e CASCADE", "syntax:drop-type"),
        Ddl("add-enum-value-used-by", "ALTER TYPE e ADD VALUE 'z'", "syntax:alter-type", {"new": "z"}),
        Ddl(
            "add-enum-value-before-used-by",
            f"ALTER TYPE e ADD VALUE 'a0' BEFORE '{value}'",
            "syntax:alter-type",
            {"new": "a0"},
        ),
        Ddl("rename-enum-used-by", "ALTER TYPE e RENAME TO e2", "syntax:alter-type", {"e": "e2"}),
        Ddl(
            "rename-enum-value-used-by",
            f"ALTER TYPE e RENAME VALUE '{value}' TO '{renamed}'",
            "syntax:alter-type",
            {"v": renamed},
        ),
    ]


DOMAIN_SETUP = "CREATE DOMAIN d AS int CHECK (VALUE > 0)"

DOMAIN_FIXTURES = [
    Fixture(
        "column-type-and-default",
        [DOMAIN_SETUP, "CREATE TABLE t (c d DEFAULT 1, n int)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (n) VALUES (1)", "SELECT * FROM t", columns("t")],
        lambda n: ["INSERT INTO t VALUES (0, 1)", "SELECT * FROM t"],
    ),
    Fixture(
        "default",
        [DOMAIN_SETUP, "CREATE TABLE t (a int DEFAULT 1::d, n int)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (n) VALUES (1)", "SELECT * FROM t"],
    ),
    Fixture(
        "table-check",
        [DOMAIN_SETUP, "CREATE TABLE t (a int, CHECK (a::d IS NOT NULL))"],
        lambda n: checks("t"),
        lambda n: ["INSERT INTO t VALUES (1)", "SELECT * FROM t"],
        lambda n: ["INSERT INTO t VALUES (0)", "SELECT * FROM t"],
    ),
    Fixture(
        "generated-column",
        [DOMAIN_SETUP, "CREATE TABLE t (a int, g int GENERATED ALWAYS AS (a::d) STORED)"],
        lambda n: defaults("t"),
        lambda n: ["INSERT INTO t (a) VALUES (3)", "SELECT * FROM t"],
        lambda n: ["INSERT INTO t (a) VALUES (0)", "SELECT * FROM t"],
    ),
    Fixture(
        "function-body",
        [DOMAIN_SETUP, "CREATE FUNCTION g(x int) RETURNS d LANGUAGE sql AS 'SELECT x'"],
        lambda n: function_source("g"),
        then=lambda n: ["SELECT g(0), 1"],
        then_name="call",
    ),
]

DOMAIN_DDLS = [
    Ddl("drop-domain-used-by", "DROP DOMAIN d", "syntax:drop-domain"),
    Ddl("drop-domain-cascade-used-by", "DROP DOMAIN d CASCADE", "syntax:drop-domain"),
    Ddl("rename-domain-used-by", "ALTER DOMAIN d RENAME TO d2", "syntax:alter-domain", {"d": "d2"}),
]


def type_cases():
    cases = []
    for value, fixture in ENUM_FIXTURES:
        ddls = enum_ddls(value)
        if fixture.name in ("column-type-and-default", "function-body"):
            # drop-type-dependents.sqltest has DROP TYPE without CASCADE for
            # the other stored expressions.
            ddls.insert(0, Ddl("drop-type-of-enum-used-by", "DROP TYPE e", "syntax:drop-type"))
        for ddl in ddls:
            cases += make_cases(fixture, ddl)
    for fixture in DOMAIN_FIXTURES:
        for ddl in DOMAIN_DDLS:
            cases += make_cases(fixture, ddl)
    return cases


FILES = [
    ("ddl-on-columns-used-by-stored-expressions.sqltest", "a column of the table", column_cases),
    ("ddl-on-tables-and-indexes-used-by-stored-expressions.sqltest", "a table or an index", table_cases),
    ("ddl-on-functions-used-by-stored-expressions.sqltest", "a function", function_cases),
    ("ddl-on-sequences-used-by-stored-expressions.sqltest", "a sequence", sequence_cases),
    ("ddl-on-types-used-by-stored-expressions.sqltest", "an enum or a domain", type_cases),
]

HEADER = f"""Generated by {SCRIPT}. Do not edit by hand.

DDL on {{what}} that a stored expression uses: a default, a CHECK
constraint, a generated column, an index, the body of an SQL function or the
CHECK constraint of a domain. When PostgreSQL refuses the DDL, the test ends
with the error. Otherwise the test selects the definition that PostgreSQL
prints after the DDL and runs the expression. A test named ...-then-<what>
runs a statement that can fail because of the expression. The expected answers
come from PostgreSQL 18.7.
"""


def main():
    log = []
    selected = sys.argv[1:]
    for name, what, make in FILES:
        if selected and name not in selected:
            continue
        cases = make()
        print(f"{name}: {len(cases)} cases", file=sys.stderr)
        write_file(OUT / name, HEADER.format(what=what), cases, log)
    print(json.dumps(log, indent=1))


if __name__ == "__main__":
    main()
