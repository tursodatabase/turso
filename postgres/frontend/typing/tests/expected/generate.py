#!/usr/bin/env python3
"""Writes pg18.tsv: what PostgreSQL 18 makes of each case of ../typer.rs.

Usage:
    postgres/conformance/with-postgres.sh \
        sh -c 'python3 postgres/frontend/typing/tests/expected/generate.py "$PG_DSN"'

The script reads the cases from the calls `t.<kind>("SQL", ...)` in
../typer.rs, runs each one on the server with psql, and writes one line for
each case: the kind, the SQL text and the result. The result is the tree that
parse analysis made, in the form that the test prints its typed tree in, or
the error of PostgreSQL.

The server must be PostgreSQL 18. The script refuses another version.
"""

import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

TABLE = """
create table t (
    i2 int2, i4 int4, i8 int8, n numeric, n2 numeric(10,2), f4 float4,
    f8 float8, t text, vc varchar(5), bc bpchar(5), b bool, d date,
    ts timestamp, tz timestamptz, iv interval, ia int4[], ta text[],
    tc text collate "C", tp text collate "POSIX", nm name, o oid, j jsonb,
    by bytea, tm time, u uuid, vcu varchar)
"""


def psql(dsn, *statements):
    """Runs the statements in one session and returns (stdout, stderr)."""
    command = ["psql", dsn, "-XAtq", "-v", "VERBOSITY=verbose", "-v", "ON_ERROR_STOP=1"]
    for statement in statements:
        command += ["-c", statement]
    done = subprocess.run(command, capture_output=True, text=True)
    return done.stdout, done.stderr


def error_of(stderr):
    """`ERROR code: message | DETAIL: .. | HINT: ..` from psql's output."""
    code = message = None
    detail = hint = None
    for line in stderr.splitlines():
        found = re.match(r"ERROR:  ([0-9A-Z]{5}): (.*)$", line)
        if found:
            code, message = found.group(1), found.group(2)
        elif line.startswith("DETAIL:  "):
            detail = line[len("DETAIL:  "):]
        elif line.startswith("HINT:  "):
            hint = line[len("HINT:  "):]
    if code is None:
        raise SystemExit("psql failed without an error of the server:\n" + stderr)
    text = f"ERROR {code}: {message}"
    if detail is not None:
        text += f" | DETAIL: {detail}"
    if hint is not None:
        text += f" | HINT: {hint}"
    return text


class Reader:
    """Reads the text that nodeToString writes."""

    def __init__(self, text):
        self.tokens = re.findall(r"\{|\}|\(|\)|\[|\]|\"(?:[^\"\\]|\\.)*\"|(?:\\.|[^\s{}()\[\]\\])+", text)
        self.at = 0

    def peek(self):
        return self.tokens[self.at]

    def take(self):
        token = self.tokens[self.at]
        self.at += 1
        return token

    def value(self):
        token = self.take()
        if token == "{":
            node = {"": self.take()}
            while self.peek() != "}":
                field = self.take()
                assert field.startswith(":"), (field, self.tokens[self.at - 8 : self.at + 3])
                node[field[1:]] = self.field_value()
            self.take()
            return node
        if token == "(":
            items = []
            while self.peek() != ")":
                items.append(self.value())
            self.take()
            return items
        if token == "[":
            items = []
            while self.peek() != "]":
                items.append(self.take())
            self.take()
            return ("bytes", items)
        if token == "<>":
            return None
        return token

    def field_value(self):
        """The value of a field: one value, or a length and its bytes."""
        first = self.value()
        if isinstance(first, str) and self.peek() == "[":
            return self.value()
        return first


INT_TYPES = {"16": 1, "21": 2, "23": 4, "20": 8}
TEXT_TYPES = {"25", "705"}
SQL_VALUE = [
    "CurrentDate", "CurrentTime", "CurrentTime", "CurrentTimestamp", "CurrentTimestamp",
    "LocalTime", "LocalTime", "LocalTimestamp", "LocalTimestamp", "CurrentRole",
    "CurrentUser", "User", "SessionUser", "CurrentCatalog", "CurrentSchema",
]
BOOL_TEST = ["IsTrue", "IsNotTrue", "IsFalse", "IsNotFalse", "IsUnknown", "IsNotUnknown"]


def const_value(node):
    if node["constisnull"] == "true":
        return "null"
    kind, items = node["constvalue"]
    data = bytes(int(item) & 0xFF for item in items)
    consttype = node["consttype"]
    if consttype in INT_TYPES:
        return str(int.from_bytes(data[: INT_TYPES[consttype]], "little", signed=True))
    if consttype == "25":
        # A value with a four-byte length word.
        return '"' + data[4:].decode() + '"'
    if consttype == "705":
        # A C string.
        return '"' + data.rstrip(b"\0").decode() + '"'
    return "_"


def flatten(boolop, args):
    """The arguments of nested ANDs or ORs as one list."""
    flat = []
    for arg in args:
        if arg[""] == "BOOLEXPR" and arg["boolop"] == boolop and boolop != "not":
            flat.extend(flatten(boolop, arg["args"]))
        else:
            flat.append(arg)
    return flat


def render_list(nodes):
    return "".join(" " + render(node) for node in nodes)


def render(node):  # noqa: C901
    tag = node[""]
    if tag == "VAR":
        return f"(var {node['varattno']})"
    if tag == "CONST":
        return f"(const {node['consttype']} {node['consttypmod']} {node['constcollid']} {const_value(node)})"
    if tag == "PARAM" and node["paramkind"] == "2":
        # The value of a column of the subquery of a SubLink.
        return f"(casetest {node['paramtype']} {node['paramtypmod']} {node['paramcollid']})"
    if tag == "SUBLINK":
        return f"(sublink {render(node['testexpr'])})"
    if tag == "PARAM":
        return f"(param {node['paramid']} {node['paramtype']} {node['paramtypmod']} {node['paramcollid']})"
    if tag == "FUNCEXPR":
        return (
            f"(func {node['funcid']} {node['funcresulttype']} {node['funccollid']} "
            f"{node['inputcollid']}{render_list(node['args'] or [])})"
        )
    if tag == "OPEXPR":
        return (
            f"(op {node['opno']} {node['opfuncid']} {node['opresulttype']} {node['opcollid']} "
            f"{node['inputcollid']}{render_list(node['args'])})"
        )
    if tag == "DISTINCTEXPR":
        return f"(distinct {node['opno']} {node['opfuncid']} {node['inputcollid']}{render_list(node['args'])})"
    if tag == "NULLIFEXPR":
        return (
            f"(nullif {node['opno']} {node['opfuncid']} {node['opresulttype']} {node['opcollid']} "
            f"{node['inputcollid']}{render_list(node['args'])})"
        )
    if tag == "SCALARARRAYOPEXPR":
        quantifier = "any" if node["useOr"] == "true" else "all"
        return (
            f"(saop {node['opno']} {node['opfuncid']} {quantifier} {node['inputcollid']}"
            f"{render_list(node['args'])})"
        )
    if tag == "BOOLEXPR":
        boolop = node["boolop"]
        return f"({boolop}{render_list(flatten(boolop, node['args']))})"
    if tag == "RELABELTYPE":
        return (
            f"(relabel {node['resulttype']} {node['resulttypmod']} {node['resultcollid']} "
            f"{render(node['arg'])})"
        )
    if tag == "COERCEVIAIO":
        return f"(viaio {node['resulttype']} {node['resultcollid']} {render(node['arg'])})"
    if tag == "ARRAYCOERCEEXPR":
        return (
            f"(arraycoerce {node['resulttype']} {node['resulttypmod']} {node['resultcollid']} "
            f"{render(node['arg'])} {render(node['elemexpr'])})"
        )
    if tag == "COLLATEEXPR":
        return f"(collate {node['collOid']} {render(node['arg'])})"
    if tag == "CASEEXPR":
        arg = render(node["arg"]) if node["arg"] else "-"
        whens = "".join(
            f" (when {render(when['expr'])} {render(when['result'])})" for when in node["args"]
        )
        return (
            f"(case {node['casetype']} {node['casecollid']} {arg}{whens} "
            f"{render(node['defresult'])})"
        )
    if tag == "CASETESTEXPR":
        return f"(casetest {node['typeId']} {node['typeMod']} {node['collation']})"
    if tag == "ARRAYEXPR":
        return (
            f"(array {node['array_typeid']} {node['element_typeid']} {node['multidims']} "
            f"{node['array_collid']}{render_list(node['elements'] or [])})"
        )
    if tag == "ROWEXPR":
        return f"(row {node['row_typeid']}{render_list(node['args'] or [])})"
    if tag == "COALESCEEXPR":
        return f"(coalesce {node['coalescetype']} {node['coalescecollid']}{render_list(node['args'])})"
    if tag == "MINMAXEXPR":
        name = "greatest" if node["op"] == "0" else "least"
        return (
            f"({name} {node['minmaxtype']} {node['minmaxcollid']} {node['inputcollid']}"
            f"{render_list(node['args'])})"
        )
    if tag == "SQLVALUEFUNCTION":
        return f"(sqlvalue {SQL_VALUE[int(node['op'])]} {node['type']} {node['typmod']})"
    if tag == "BOOLEANTEST":
        return f"(booltest {BOOL_TEST[int(node['booltesttype'])]} {render(node['arg'])})"
    if tag == "NULLTEST":
        name = "isnull" if node["nulltesttype"] == "0" else "notnull"
        row = " row" if node["argisrow"] == "true" else ""
        return f"({name}{row} {render(node['arg'])})"
    if tag == "AGGREF":
        entries = node["args"] or []
        by_ref = {entry["ressortgroupref"]: entry["expr"] for entry in entries}
        args = [entry["expr"] for entry in entries if entry["resjunk"] == "false"]
        order = [by_ref[clause["tleSortGroupRef"]] for clause in node["aggorder"] or []]
        star = "star" if node["aggstar"] == "true" else "-"
        distinct = "distinct" if node["aggdistinct"] else "-"
        filter_ = render(node["aggfilter"]) if node["aggfilter"] else "-"
        return (
            f"(agg {node['aggfnoid']} {node['aggtype']} {node['aggcollid']} {node['inputcollid']} "
            f"{star} {distinct} (direct{render_list(node['aggdirectargs'] or [])}) "
            f"(args{render_list(args)}) (order{render_list(order)}) {filter_})"
        )
    raise SystemExit(f"no rendering for node {tag}")


def query_tree(dsn, create):
    """The Query that the view `v` of `create` stores, and its columns."""
    out, err = psql(
        dsn,
        "begin",
        create,
        "select ev_action from pg_rewrite where ev_class = 'v'::regclass",
        "select atttypid, atttypmod, attcollation from pg_attribute"
        " where attrelid = 'v'::regclass and attnum = 1",
        "rollback",
    )
    if err.strip():
        return None, error_of(err)
    lines = out.strip().splitlines()
    tree = Reader(lines[0]).value()[0]
    return tree, " ".join(lines[1].split("|"))


def run_case(dsn, kind, sql, sql2):  # noqa: C901
    if kind == "expr":
        tree, column = query_tree(dsn, f"create view v as select {sql} as x from t")
        if tree is None:
            return column
        return render(tree["targetList"][0]["expr"]) + " :: " + column
    if kind == "cond":
        tree, column = query_tree(dsn, f"create view v as select 1 as x from t where {sql}")
        if tree is None:
            return column
        return render(tree["jointree"]["quals"])
    if kind == "limit":
        tree, column = query_tree(dsn, f"create view v as select 1 as x from t limit {sql}")
        if tree is None:
            return column
        return render(tree["limitCount"])
    if kind == "query":
        tree, column = query_tree(dsn, f"create view v as {sql}")
        if tree is None:
            return column
        return column
    if kind == "recursive":
        tree, column = query_tree(
            dsn,
            f"create view v as with recursive r(x) as (select {sql} union all select {sql2} from r)"
            " select x from r",
        )
        return column
    if kind == "default":
        out, err = psql(
            dsn,
            "begin",
            f"create table d (c {sql} default {sql2})",
            "select true, adbin from pg_attrdef where adrelid = 'd'::regclass",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        if not out.strip():
            # PostgreSQL stores no default for a bare NULL.
            return "(no stored default)"
        return render(Reader(out.strip().split("|", 1)[1]).value())
    if kind == "prepare":
        out, err = psql(
            dsn,
            f"prepare p as select {sql} from t",
            "select parameter_types::oid[], result_types::oid[] from pg_prepared_statements"
            " where name = 'p'",
        )
        if err.strip():
            return error_of(err)
        params, results = out.strip().split("|")
        return f"params={params} results={results}"
    if kind == "sublink":
        tree, column = query_tree(dsn, f"create view v as select 1 as x from t where {sql}")
        if tree is None:
            return column
        return render(tree["jointree"]["quals"])
    if kind in ("orderby", "groupby"):
        clause = "order by" if kind == "orderby" else "group by"
        tree, column = query_tree(dsn, f"create view v as select 1 as x from t {clause} {sql}")
        if tree is None:
            return column
        key = tree["sortClause" if kind == "orderby" else "groupClause"][0]
        entry = [
            entry
            for entry in tree["targetList"]
            if entry["ressortgroupref"] == key["tleSortGroupRef"]
        ][0]
        expr = entry["expr"]
        if expr[""] == "VAR":
            # A grouped expression is a Var of the GROUP entry of the range
            # table, which holds the expression.
            source = tree["rtable"][int(expr["varno"]) - 1]
            if source.get("groupexprs"):
                expr = source["groupexprs"][int(expr["varattno"]) - 1]
        return f"{render(expr)} :: {key['eqop']} {key['sortop']} {key['hashable']}"
    if kind == "coltype":
        out, err = psql(
            dsn,
            "begin",
            f"create table d (c {sql})",
            "select atttypid, atttypmod, attcollation from pg_attribute"
            " where attrelid = 'd'::regclass and attnum = 1",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        return " ".join(out.strip().split("|"))
    if kind == "catalog":
        out, err = psql(dsn, sql)
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "funcdefaults":
        out, err = psql(dsn, f"select proargdefaults from pg_proc where oid = '{sql}'::regprocedure")
        if err.strip():
            return error_of(err)
        return render_list(Reader(out.strip()).value()).strip()
    if kind == "prepared":
        out, err = psql(
            dsn,
            f"prepare p ({sql}) as select {sql2} from t",
            "select parameter_types::oid[], result_types::oid[] from pg_prepared_statements"
            " where name = 'p'",
        )
        if err.strip():
            return error_of(err)
        params, results = out.strip().split("|")
        return f"params={params} results={results}"
    if kind == "insert":
        out, err = psql(dsn, f"prepare p as insert into t ({sql}) values ({sql2})")
        if err.strip():
            return error_of(err)
        return "ok"
    raise SystemExit(f"unknown kind {kind}")


def unescape(text):
    return re.sub(r"\\(.)", r"\1", text)


def main():
    dsn = sys.argv[1]
    version, err = psql(dsn, "show server_version_num")
    if err.strip() or not version.strip().startswith("18"):
        raise SystemExit(f"the reference server must be PostgreSQL 18, not {version.strip()} {err}")
    psql(dsn, "drop table if exists t cascade")
    out, err = psql(dsn, TABLE)
    if err.strip():
        raise SystemExit(err)
    source = open(os.path.join(HERE, "..", "typer.rs")).read()
    string = r'"((?:[^"\\]|\\.)*)"'
    pattern = re.compile(
        r"\bt\.(expr|cond|limit|query|recursive|default|prepared|prepare|insert|sublink|orderby|groupby"
        r"|coltype|catalog|funcdefaults)\(\s*" + string + r"(?:,\s*" + string + r")?"
    )
    lines = []
    seen = set()
    columns, err = psql(
        dsn,
        "select string_agg(format('%s %s %s %s', attname, atttypid, atttypmod, attcollation), ',' order by attnum)"
        " from pg_attribute where attrelid = 't'::regclass and attnum > 0",
    )
    lines.append("columns\t\t\t" + columns.strip())
    for found in pattern.finditer(source):
        kind = found.group(1)
        sql = unescape(found.group(2))
        takes_second = found.group(3) is not None and kind in ("default", "prepared", "insert", "recursive")
        sql2 = unescape(found.group(3)) if takes_second else ""
        key = (kind, sql, sql2)
        if key in seen:
            continue
        seen.add(key)
        result = run_case(dsn, kind, sql, sql2)
        assert "\t" not in sql + sql2 + result and "\n" not in sql + sql2 + result, key
        lines.append(f"{kind}\t{sql}\t{sql2}\t{result}")
    with open(os.path.join(HERE, "pg18.tsv"), "w") as expected:
        expected.write("\n".join(lines) + "\n")
    print(f"{len(lines) - 1} cases")


main()
