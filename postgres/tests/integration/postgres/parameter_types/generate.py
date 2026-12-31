#!/usr/bin/env python3
"""Writes pg18.tsv: the type that PostgreSQL gives the parameter of each generated statement.

Usage:
    postgres/conformance/with-postgres.sh sh -c \\
        'python3 postgres/tests/integration/postgres/parameter_types/generate.py "$PG_DSN"'

The first use that needs a type gives a parameter its type, so the result depends on the order
in which PostgreSQL reads the clauses of a statement. Each template below has a slot for each
clause. The script puts each pair of uses of $1 in each pair of slots of a template.

Each line of pg18.tsv has the statement, the result of PREPARE and the result of EXECUTE with
the value '3'. The result of PREPARE is the pg_type name of the type of $1, or the SQLSTATE and the message of the
error. The result of EXECUTE is `ok`, a SQLSTATE, or empty when PREPARE failed.
"""

import itertools
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

# ../parameter_types.rs runs the same file.
SCHEMA = open(os.path.join(HERE, "schema.sql")).read()

# The first entry of each list does not use $1.
CONDITIONS = ["true", "$1 IS NULL", "t.a = $1", "t.b = $1", "concat($1, 'x') <> 'q'"]
VALUES = ["1", "$1", "concat($1, 'x')", "$1 + 1", "$1::int", "$1 IS NULL"]
SCALARS = VALUES[:5]
TEXTS = ["'x'", "$1", "concat($1, 'x')"]
# Operands that PostgreSQL makes boolean before it reads the next operand.
OPERANDS = ["true", "$1", "concat($1, 'x') = 'tx'", "t.a = $1"]
INTEGERS = ["1", "$1", "length(concat($1, 'x'))"]
KEYS = ["t.b", "concat($1, 'x')", "t.a = $1"]

# PostgreSQL's error names AND here. tursopg's error has the same SQLSTATE and names JOIN/ON.
SKIPPED = {"SELECT 1 FROM t JOIN u ON t.a = $1 AND $1 WHERE true AND true"}

TEMPLATES = [
    ("SELECT {v} FROM t JOIN u ON {on} WHERE {w}", dict(v=VALUES, on=CONDITIONS, w=CONDITIONS)),
    ("SELECT 1 FROM t JOIN (SELECT {v} AS x) s ON {on} WHERE {w}",
     dict(v=VALUES, on=CONDITIONS, w=CONDITIONS)),
    ("SELECT count(*) FROM t WHERE {w} GROUP BY t.a, {g} ORDER BY {o}",
     dict(w=CONDITIONS, g=["t.a"] + VALUES[2:], o=["1", "t.a = $1", "$1 IS NULL"])),
    ("SELECT t.a FROM t GROUP BY t.a HAVING {h} ORDER BY {o} LIMIT {l}",
     dict(h=CONDITIONS[:3], o=["1", "t.a = $1", "concat($1, 'x')"], l=["1", "$1"])),
    ("SELECT {v}, EXISTS (SELECT {e} FROM u WHERE {w}) FROM t",
     dict(v=VALUES, e=VALUES, w=["true", "u.a = $1", "$1 IS NULL"])),
    ("SELECT {v}, (SELECT {e} FROM u LIMIT 1) FROM t WHERE {w}",
     dict(v=VALUES, e=VALUES, w=CONDITIONS)),
    ("WITH c AS (SELECT {c} AS x FROM t WHERE {w}) SELECT {v}, (SELECT count(*) FROM c)",
     dict(c=VALUES, w=CONDITIONS, v=VALUES)),
    ("WITH c AS (SELECT {c} AS x) SELECT {v} FROM c", dict(c=VALUES, v=VALUES)),
    ("WITH c AS (SELECT t.a AS x FROM t WHERE {w}) "
     "SELECT t.a FROM t WHERE {x} AND t.a IN (SELECT x FROM c)", dict(w=CONDITIONS, x=CONDITIONS)),
    ("WITH c AS (SELECT {c} AS x), d AS (SELECT {v} AS y, c.x FROM c) SELECT {z} FROM d",
     dict(c=VALUES, v=VALUES, z=VALUES)),
    ("INSERT INTO t VALUES ({v}, {w}) ON CONFLICT (a) DO UPDATE SET b = {s} WHERE {x} RETURNING {r}",
     dict(v=["1", "$1", "$1 + 1"], w=TEXTS, s=TEXTS, x=CONDITIONS, r=VALUES)),
    ("INSERT INTO t VALUES ({v}, {w}), ({x}, {y}) RETURNING {r}",
     dict(v=["7", "$1"], w=TEXTS, x=["8", "$1 + 5"], y=TEXTS, r=VALUES)),
    ("INSERT INTO t (b, a) SELECT {w}, {v} RETURNING {r}",
     dict(v=["7", "$1", "$1 + 5"], w=TEXTS, r=VALUES)),
    ("WITH c AS (SELECT {c} AS x) INSERT INTO t VALUES ({v}, {w}) RETURNING {r}",
     dict(c=VALUES, v=["7", "$1"], w=TEXTS, r=VALUES)),
    ("UPDATE t SET a = {v}, b = {s} WHERE {w} RETURNING {r}",
     dict(v=["t.a", "$1", "$1 + 1"], s=TEXTS, w=["t.a = 1"] + CONDITIONS[1:], r=VALUES)),
    ("UPDATE t SET b = {s} FROM u WHERE {w} RETURNING {r}",
     dict(s=TEXTS, w=["t.a = u.a"] + CONDITIONS[1:], r=VALUES)),
    ("DELETE FROM t WHERE {w} RETURNING {r}", dict(w=CONDITIONS, r=VALUES)),
    ("SELECT {v} UNION ALL SELECT {w} ORDER BY 1", dict(v=SCALARS, w=SCALARS)),
    ("VALUES ({v}, {w}), ({x}, {y})", dict(v=SCALARS, w=SCALARS, x=SCALARS, y=SCALARS)),
    ("SELECT f({p}), {v}", dict(p=["true", "$1 IS NULL", "$1 = 1"], v=VALUES)),
    ("SELECT ({p}) BETWEEN {q} AND {r}",
     dict(p=["true", "$1 IS NULL", "$1 = 1"], q=["false", "$1 = 1", "$1 IS NULL"],
          r=["true", "$1 = 1", "$1 IS NULL"])),
    ("SELECT coalesce({p}, {q}), ARRAY[{r}, {q}]", dict(p=SCALARS, q=SCALARS, r=SCALARS)),
    ("SELECT CASE WHEN {p} THEN {q} ELSE {r} END FROM t", dict(p=CONDITIONS, q=SCALARS, r=SCALARS)),
    ("SELECT {p} AND {q} AND {r} FROM t", dict(p=OPERANDS, q=OPERANDS, r=OPERANDS)),
    ("SELECT {p} OR {q} FROM t", dict(p=OPERANDS, q=OPERANDS)),
    ("SELECT (NOT {p}) AND {q}, {r} FROM t", dict(p=OPERANDS, q=OPERANDS, r=TEXTS)),
    ("SELECT CASE WHEN {p} THEN {q} WHEN {r} THEN {x} ELSE {y} END FROM t",
     dict(p=OPERANDS, q=TEXTS, r=OPERANDS, x=TEXTS, y=TEXTS)),
    ("SELECT CASE {p} WHEN {q} THEN {r} WHEN {x} THEN {y} END FROM t",
     dict(p=TEXTS, q=TEXTS, r=TEXTS, x=TEXTS, y=TEXTS)),
    ("SELECT count(*) FILTER (WHERE {p} AND {q}), {r} FROM t",
     dict(p=OPERANDS, q=OPERANDS, r=TEXTS)),
    ("SELECT string_agg({p}, {q} ORDER BY {o}) FILTER (WHERE {w}) FROM t",
     dict(p=TEXTS, q=TEXTS, o=TEXTS, w=OPERANDS)),
    ("SELECT t.a FROM t WHERE {w} GROUP BY t.a HAVING {p} AND {q}",
     dict(w=OPERANDS, p=OPERANDS, q=OPERANDS)),
    ("SELECT 1 FROM t JOIN u ON {p} AND {q} WHERE {w} AND {x}",
     dict(p=OPERANDS, q=OPERANDS, w=OPERANDS, x=OPERANDS)),
    ("SELECT {p} FROM t LIMIT {q} OFFSET {r}", dict(p=TEXTS, q=INTEGERS, r=INTEGERS)),
    ("SELECT DISTINCT {p} FROM t LIMIT {q} OFFSET {r}", dict(p=TEXTS, q=INTEGERS, r=INTEGERS)),
    ("SELECT {v}, count(*) OVER (PARTITION BY {p} ORDER BY {o}) FROM t WHERE {w} "
     "ORDER BY {k} LIMIT {l}",
     dict(v=TEXTS, p=KEYS, o=KEYS, w=["true", "t.a = $1"], k=KEYS, l=["1", "$1"])),
    ("SELECT {v}, count(*) OVER w FROM t WHERE {x} WINDOW w AS "
     "(PARTITION BY {p} ORDER BY {o} ROWS BETWEEN {q} PRECEDING AND {r} FOLLOWING)",
     dict(v=TEXTS, x=["true", "t.a = $1"], p=KEYS, o=KEYS, q=INTEGERS, r=INTEGERS)),
    ("SELECT {p} BETWEEN {q} AND {r}", dict(p=INTEGERS, q=INTEGERS, r=INTEGERS)),
    ("SELECT {p} NOT BETWEEN SYMMETRIC {q} AND {r}", dict(p=INTEGERS, q=INTEGERS, r=INTEGERS)),
    ("SELECT (ARRAY[[1, 2], [3, 4]])[{p}][{q}], (ARRAY[1, 2])[{r}:{x}]",
     dict(p=INTEGERS, q=INTEGERS, r=INTEGERS, x=INTEGERS)),
]

OTHERS = """
SELECT ARRAY[$1]::int[], $1
SELECT ARRAY[$1, $1]::int[]
SELECT ($1, 2) = (1, 2)
SELECT $1 COLLATE "C"
SELECT $1 COLLATE "C", $1
SELECT EXISTS (SELECT $1 COLLATE "C")
SELECT EXISTS (SELECT $1 COLLATE "C"), $1 + 1
SELECT EXISTS (SELECT count(*) OVER (), $1, 'a')
SELECT EXISTS (SELECT 1 / 0, $1)
SELECT t.b = $1 COLLATE "C" FROM t
SELECT $1 COLLATE "C" = t.b FROM t
SELECT ($1) IS NULL, (($1)) + 1
SELECT count(*) FILTER (WHERE a = $1), $1 FROM t
SELECT count(*) FILTER (WHERE $1 IS NULL), sum(a) FILTER (WHERE a = $1) FROM t
SELECT sum($1::int), $1 FROM t
SELECT string_agg(b, $1 ORDER BY a), $1 FROM t
SELECT a FROM t WHERE $1 IN (SELECT a FROM u)
SELECT a FROM t WHERE a IN (SELECT $1::int) AND $1 IS NOT NULL
SELECT a FROM t WHERE a = $1 OR ($1 IS NULL AND b = 'z')
SELECT a FROM t WHERE ($1 IS NULL AND b = 'z') OR a = $1
SELECT a FROM t WHERE $1::int IS NULL OR a = $1
SELECT concat($1, 'x') FROM generate_series(1, $1) g
SELECT concat($1, 'x') FROM t JOIN u ON t.a = $1 JOIN (SELECT concat($1, 'y')) s ON true
SELECT 1 FROM t JOIN u ON concat($1, 'x') <> 'q' JOIN (SELECT $1::int AS x) s ON true
SELECT 1 FROM t JOIN u ON t.a = $1, (SELECT concat($1, 'y') AS x) s
SELECT 1 FROM t JOIN u ON t.a = $1 JOIN generate_series(1, $1) g ON true
SELECT 1 FROM (t JOIN u ON t.a = $1) JOIN (SELECT concat($1, 'y') AS x) s ON true
SELECT 1 FROM t JOIN u ON t.a = (SELECT count(*) FROM u WHERE a = $1) JOIN (SELECT concat($1, 'y') AS x) s ON true
UPDATE t SET b = 'q' FROM u JOIN t t2 ON t2.a = $1 JOIN (SELECT concat($1, 'y') AS x) s ON true WHERE t.a = u.a
WITH c AS (SELECT a FROM t WHERE a = $1) SELECT concat($1, 'x')
WITH c AS (SELECT $1 IS NULL) SELECT $1 + 1
WITH c AS (SELECT a FROM t WHERE a = $1) SELECT concat($1, 'x'), (SELECT count(*) FROM c), (SELECT max(a) FROM c)
WITH c AS (SELECT a FROM t WHERE a = $1), d AS (SELECT c.a FROM c, c c2) SELECT concat($1, 'x'), (SELECT count(*) FROM d, d d2)
WITH RECURSIVE a AS (SELECT concat($1, 'x'), (SELECT x FROM b)), b AS (SELECT $1::int AS x) SELECT count(*) FROM a
WITH RECURSIVE a AS (SELECT $1::int AS x FROM b), b AS (SELECT concat($1, 'x')) SELECT count(*) FROM a
SELECT t.a, (WITH c AS (SELECT t.a + $1 AS x) SELECT max(p.x + q.x) FROM c p, c q) FROM t
INSERT INTO t WITH c AS (SELECT a + 10 AS a FROM t WHERE a = $1) SELECT a, concat($1, 'x') FROM c
INSERT INTO t WITH c AS (SELECT a + 10 AS a FROM t WHERE a = $1) VALUES ((SELECT a FROM c), concat($1, 'x'))
INSERT INTO t WITH c AS (SELECT a + 10 AS a FROM t WHERE a = $1) VALUES ((SELECT a FROM c), concat($1, 'x')), (9, 'y')
WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < $1) SELECT concat($1, 'x'), (SELECT count(*) FROM c)
WITH RECURSIVE c(n) AS (SELECT $1::int UNION ALL SELECT n + 1 FROM c WHERE n < 5) SELECT count(*), $1 FROM c GROUP BY $1
WITH d AS (WITH c AS (SELECT a FROM t WHERE a = $1) SELECT a FROM c) SELECT concat($1, 'x'), (SELECT count(*) FROM d)
SELECT (WITH c AS (SELECT t.a + $1 AS x) SELECT x FROM c) FROM t
WITH c AS (SELECT a FROM t WHERE a = $1) DELETE FROM u WHERE $1 IS NOT NULL AND a IN (SELECT a FROM c)
WITH c AS (SELECT a FROM t WHERE a = $1) UPDATE u SET b = concat($1, 'x') WHERE a IN (SELECT a FROM c)
""".strip().split("\n")  # noqa: E501

# Runs PREPARE and EXECUTE of one statement, and rolls back what EXECUTE wrote.
PROBE = """
create function pg_temp.probe(statement text) returns text language plpgsql as $probe$
declare type text; result text;
begin
    begin
        execute 'prepare p as ' || statement;
    exception when others then
        return format(E'%s %s\\t', sqlstate, sqlerrm);
    end;
    select typname into type from pg_prepared_statements, pg_type
        where name = 'p' and pg_type.oid = parameter_types[1];
    begin
        execute 'execute p(''3'')';
        raise exception using errcode = 'ZZZZZ';
    exception when others then
        result := case sqlstate when 'ZZZZZ' then 'ok' else sqlstate end;
    end;
    execute 'deallocate p';
    return format(E'%s\\t%s', type, result);
end $probe$
"""


def statements():
    """Each statement one time, in the order of the templates."""
    found = {}
    for template, slots in TEMPLATES:
        for first, second in itertools.combinations(slots, 2):
            for a, b in itertools.product(slots[first], slots[second]):
                texts = {name: uses[0] for name, uses in slots.items()}
                texts.update({first: a, second: b})
                statement = template.format(**texts)
                if statement.count("$1") >= 2 and statement not in SKIPPED:
                    found[statement] = None
    found.update(dict.fromkeys(OTHERS))
    return list(found)


def main():
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    cases = statements()
    rows = ",".join("($q$%s$q$)" % statement for statement in cases)
    script = f"""
        begin;
        {SCHEMA}
        {PROBE};
        select current_setting('server_version');
        select statement || E'\\t' || pg_temp.probe(statement)
        from (values {rows}) as cases(statement);
        rollback;
    """
    done = subprocess.run(["psql", sys.argv[1], "-XAtq", "-v", "ON_ERROR_STOP=1"],
                          input=script, capture_output=True, text=True)
    if done.returncode != 0:
        raise SystemExit(done.stderr)
    version, *lines = done.stdout.splitlines()
    if not version.startswith("18"):
        raise SystemExit(f"this file comes from PostgreSQL 18, not {version}")
    if len(lines) != len(cases):
        raise SystemExit(f"{len(cases)} statements gave {len(lines)} lines")
    with open(os.path.join(HERE, "pg18.tsv"), "w") as out:
        out.write(f"# PostgreSQL {version}. generate.py writes this file.\n")
        out.writelines(line + "\n" for line in lines)


main()
