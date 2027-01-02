#!/usr/bin/env python3
"""Writes pg18.tsv: what PostgreSQL makes of each case of ../typer.rs and ../foreign_keys.rs.

Usage:
    postgres/conformance/with-postgres.sh \\
        sh -c 'python3 postgres/frontend/typing/tests/expected/generate.py "$PG_DSN"'

The port in postgres/frontend/typing is translated from the sources of PostgreSQL 18.4.
with-postgres.sh runs the server version of postgres/version, and the first line of pg18.tsv
names the server that wrote the file. The script refuses a server that is not PostgreSQL 18.

The script reads the calls `t.<kind>("SQL", ...)` of each test, which starts with
`T::new("<test>")`, runs each case on the server with psql, and writes one line for each
case: the test, the kind, the SQL texts and the result. The result is the tree that parse
analysis made, in the form that the Rust test prints, or PostgreSQL's error. A call that the
script cannot read is an error.
"""

import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCES = ["typer.rs", "foreign_keys.rs"]

TABLE = """
create table t (
    i2 int2, i4 int4, i8 int8, n numeric, n2 numeric(10,2), f4 float4,
    f8 float8, t text, vc varchar(5), bc bpchar(5), b bool, d date,
    ts timestamp, tz timestamptz, iv interval, ia int4[], ta text[],
    tc text collate "C", tp text collate "POSIX", nm name, o oid, j jsonb,
    by bytea, tm time, u uuid, vcu varchar)
"""

# The kinds that take a second SQL text, and the methods of T that run no case.
TWO_TEXTS = {
    "default", "prepared", "insert", "insertparam", "recursive", "funcdefaults", "fkey",
    "funcsig", "regtype", "sqlbody", "atomic",
}
ONE_TEXT = {
    "expr", "cond", "limit", "query", "prepare", "sublink", "orderby", "groupby", "coltype",
    "catalog", "keymember", "hashfuncs", "fromfunc", "recunion", "ctas", "eqop", "opclass", "funcparam",
}
NOT_CASES = {"done", "typer", "typer_only", "sql_body", "strict_body"}
# The methods of T that run a case of another kind.
SAME_KIND = {"quantified_sublink": "sublink"}

# The user types of ../foreign_keys.rs.
USER_TYPES = [
    "create type color as enum ('red', 'blue')",
    "create domain color_d as color",
    "create domain int4_d as int4",
    "create domain int4range_d as int4range",
    "create domain int4multirange_d as int4multirange",
]

# The node text of a constant into the text of the type's output function. The text of a
# pg_node_tree cannot be cast back, so a cast without a function is made in the transaction.
CONST_TEXT = [
    "create cast (text as pg_node_tree) without function",
    "create function pg_temp.const_text(node text) returns text language plpgsql as $$"
    " declare r text; begin"
    " execute format('select format(%L, %s)', '%s', pg_get_expr(node::pg_node_tree, 0)) into r;"
    " return r; end $$",
]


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
    """Reads the text that nodeToString writes. Each node keeps its own text in the field "@"."""

    TOKEN = re.compile(r"\{|\}|\(|\)|\[|\]|\"(?:[^\"\\]|\\.)*\"|(?:\\.|[^\s{}()\[\]\\])+")

    def __init__(self, text):
        self.text = text
        self.tokens = [(found.group(0), found.start(), found.end()) for found in self.TOKEN.finditer(text)]
        self.at = 0

    def peek(self):
        return self.tokens[self.at][0]

    def take(self):
        token = self.tokens[self.at][0]
        self.at += 1
        return token

    def value(self):
        start = self.tokens[self.at][1]
        token = self.take()
        if token == "{":
            node = {"": self.take()}
            while self.peek() != "}":
                field = self.take()
                assert field.startswith(":"), field
                node[field[1:]] = self.field_value()
            node["@"] = self.text[start : self.tokens[self.at][2]]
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


SQL_VALUE = [
    "CurrentDate", "CurrentTime", "CurrentTime", "CurrentTimestamp", "CurrentTimestamp",
    "LocalTime", "LocalTime", "LocalTimestamp", "LocalTimestamp", "CurrentRole",
    "CurrentUser", "User", "SessionUser", "CurrentCatalog", "CurrentSchema",
]
# CompareType of PostgreSQL: the meanings that a row comparison can have.
ROW_COMPARE = {1: "Less", 2: "LessEqual", 4: "GreaterEqual", 5: "Greater"}
BOOL_TEST = ["IsTrue", "IsNotTrue", "IsFalse", "IsNotFalse", "IsUnknown", "IsNotUnknown"]


def quoted(text):
    """A constant's text in double quotes, as the Rust test writes it."""
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


class Renderer:
    """Writes a tree in the form that the Rust test prints. Constants wait for their text,
    which `finish` asks the server for."""

    def __init__(self):
        self.constants = []
        self.compare_types = []
        # The subquery column whose `=` test `render` is in.
        self.sublink_column = None

    def finish(self, dsn, text):
        for index, type_oid in enumerate(self.compare_types):
            text = text.replace(f"\1{index}\1", default_btree_compare(dsn, type_oid))
        if not self.constants:
            return text
        selects = [f"select pg_temp.const_text('{node.replace(chr(39), chr(39) * 2)}')" for node in self.constants]
        out, err = psql(dsn, "begin", *CONST_TEXT, *selects, "rollback")
        if err.strip():
            raise SystemExit("the text of a constant failed:\n" + err)
        values = out.split("\n")
        for index in range(len(self.constants)):
            text = text.replace(f"\0{index}\0", quoted(values[index]))
        return text

    def render_list(self, nodes):
        return "".join(" " + self.render(node) for node in nodes)

    def flatten(self, boolop, args):
        """The arguments of nested ANDs or ORs as one list."""
        flat = []
        for arg in args:
            if arg[""] == "BOOLEXPR" and arg["boolop"] == boolop and boolop != "not":
                flat.extend(self.flatten(boolop, arg["args"]))
            else:
                flat.append(arg)
        return flat

    def render(self, node):  # noqa: C901
        tag = node[""]
        if tag == "VAR":
            return f"(var {node['varattno']})"
        if tag == "CONST":
            if node["constisnull"] == "true":
                value = "null"
            else:
                value = f"\0{len(self.constants)}\0"
                self.constants.append(node["@"])
            return f"(const {node['consttype']} {node['consttypmod']} {node['constcollid']} {value})"
        if tag == "PARAM" and node["paramkind"] == "2":
            # The value of the subquery's column. The port has no Param node: core reads the
            # column. paramid is the column's number, which the SUBLINK case sets.
            assert node["paramid"] == str(self.sublink_column), node["@"]
            return f"(casetest {node['paramtype']} {node['paramtypmod']} {node['paramcollid']})"
        if tag == "SUBLINK":
            # subLinkType is 1 for ALL and 2 for ANY, which IN is too. The NOT of NOT IN and the
            # sublink itself are syntax, which core keeps.
            kind = {"1": "all", "2": "in"}[node["subLinkType"]]
            test = node["testexpr"]
            if test[""] == "ROWCOMPAREEXPR":
                # A row's test of an order: `(a, b) < ANY (SELECT x, y ..)`. Prints the operator
                # and collation of each pair, as the ROWCOMPAREEXPR case does.
                pairs = []
                fields = zip(test["opnos"][1:], test["inputcollids"][1:], test["largs"], test["rargs"])
                for column, (opno, collation, left, right) in enumerate(fields, start=1):
                    self.sublink_column = column
                    pairs.append(f"{opno} {collation} {self.render(left)} {self.render(right)}")
                strategy = ROW_COMPARE[int(test["cmptype"])]
                return f"({kind}_sublink_row {strategy}" + "".join(f" ({pair})" for pair in pairs) + ")"
            # A row's test is the AND of one `=` per field: `(a, b) IN (SELECT x, y ..)`, or the OR
            # of one `<>` per field.
            row = test[""] == "BOOLEXPR"
            tests = test["args"] if row else [test]
            pairs = []
            for column, op in enumerate(tests, start=1):
                assert op[""] == "OPEXPR", node["@"]
                self.sublink_column = column
                pairs.append(f"{op['opno']} {op['inputcollid']}{self.render_list(op['args'])}")
            if row:
                return f"({kind}_sublink_row {test['boolop']}" + "".join(f" ({pair})" for pair in pairs) + ")"
            return f"({kind}_sublink {pairs[0]})"
        if tag == "PARAM":
            return f"(param {node['paramid']} {node['paramtype']} {node['paramtypmod']} {node['paramcollid']})"
        if tag == "FUNCEXPR":
            return (
                f"(func {node['funcid']} {node['funcresulttype']} {node['funccollid']} "
                f"{node['inputcollid']} {node['funcformat']}{self.render_list(node['args'] or [])})"
            )
        if tag == "OPEXPR":
            return (
                f"(op {node['opno']} {node['opfuncid']} {node['opresulttype']} {node['opcollid']} "
                f"{node['inputcollid']}{self.render_list(node['args'])})"
            )
        if tag == "DISTINCTEXPR":
            return (
                f"(distinct {node['opno']} {node['opfuncid']} {node['inputcollid']}"
                f"{self.render_list(node['args'])})"
            )
        if tag == "NULLIFEXPR":
            return (
                f"(nullif {node['opno']} {node['opfuncid']} {node['opresulttype']} {node['opcollid']} "
                f"{node['inputcollid']}{self.render_list(node['args'])})"
            )
        if tag == "SCALARARRAYOPEXPR":
            quantifier = "any" if node["useOr"] == "true" else "all"
            return (
                f"(saop {node['opno']} {node['opfuncid']} {quantifier} {node['inputcollid']}"
                f"{self.render_list(node['args'])})"
            )
        if tag == "BOOLEXPR":
            boolop = node["boolop"]
            return f"({boolop}{self.render_list(self.flatten(boolop, node['args']))})"
        if tag == "RELABELTYPE":
            return (
                f"(relabel {node['resulttype']} {node['resulttypmod']} {node['resultcollid']} "
                f"{node['relabelformat']} {self.render(node['arg'])})"
            )
        if tag == "COERCEVIAIO":
            return (
                f"(viaio {node['resulttype']} {node['resultcollid']} {node['coerceformat']} "
                f"{self.render(node['arg'])})"
            )
        if tag == "ARRAYCOERCEEXPR":
            return (
                f"(arraycoerce {node['resulttype']} {node['resulttypmod']} {node['resultcollid']} "
                f"{node['coerceformat']} {self.render(node['arg'])} {self.render(node['elemexpr'])})"
            )
        if tag == "COLLATEEXPR":
            return f"(collate {node['collOid']} {self.render(node['arg'])})"
        if tag == "CASEEXPR":
            arg = self.render(node["arg"]) if node["arg"] else "-"
            whens = "".join(
                f" (when {self.render(when['expr'])} {self.render(when['result'])})" for when in node["args"]
            )
            return f"(case {node['casetype']} {node['casecollid']} {arg}{whens} {self.render(node['defresult'])})"
        if tag == "CASETESTEXPR":
            return f"(casetest {node['typeId']} {node['typeMod']} {node['collation']})"
        if tag == "ARRAYEXPR":
            return (
                f"(array {node['array_typeid']} {node['element_typeid']} {node['multidims']} "
                f"{node['array_collid']}{self.render_list(node['elements'] or [])})"
            )
        if tag == "ROWEXPR":
            return f"(row {node['row_typeid']} {node['row_format']}{self.render_list(node['args'] or [])})"
        if tag == "ROWCOMPAREEXPR":
            # Prints the operator and collation of each pair. The typed node holds comparison
            # functions where PostgreSQL's tree lists btree families, so the test skips those.
            strategy = ROW_COMPARE[int(node["cmptype"])]
            return (
                f"(rowcompare {strategy} (ops {' '.join(node['opnos'][1:])}) "
                f"(colls {' '.join(node['inputcollids'][1:])}) (left{self.render_list(node['largs'])}) "
                f"(right{self.render_list(node['rargs'])}))"
            )
        if tag == "COALESCEEXPR":
            return f"(coalesce {node['coalescetype']} {node['coalescecollid']}{self.render_list(node['args'])})"
        if tag == "MINMAXEXPR":
            # MinMaxExpr holds no comparison function. The executor calls btree support
            # function 1 of the type's default operator class, which `finish` looks up.
            name = "greatest" if node["op"] == "0" else "least"
            compare = f"\1{len(self.compare_types)}\1"
            self.compare_types.append(node["minmaxtype"])
            return (
                f"({name} {node['minmaxtype']} {node['minmaxcollid']} {node['inputcollid']} {compare}"
                f"{self.render_list(node['args'])})"
            )
        if tag == "SQLVALUEFUNCTION":
            return f"(sqlvalue {SQL_VALUE[int(node['op'])]} {node['type']} {node['typmod']})"
        if tag == "BOOLEANTEST":
            return f"(booltest {BOOL_TEST[int(node['booltesttype'])]} {self.render(node['arg'])})"
        if tag == "NULLTEST":
            name = "isnull" if node["nulltesttype"] == "0" else "notnull"
            row = " row" if node["argisrow"] == "true" else ""
            return f"({name}{row} {self.render(node['arg'])})"
        if tag == "AGGREF":
            # aggstar, aggdistinct and the sort direction are not printed: the Rust test's
            # Aggregate node copies them from the syntax.
            entries = node["args"] or []
            by_ref = {entry["ressortgroupref"]: entry["expr"] for entry in entries}
            args = [entry["expr"] for entry in entries if entry["resjunk"] == "false"]
            order = [by_ref[clause["tleSortGroupRef"]] for clause in node["aggorder"] or []]
            filter_ = self.render(node["aggfilter"]) if node["aggfilter"] else "-"
            return (
                f"(agg {node['aggfnoid']} {node['aggtype']} {node['aggcollid']} {node['inputcollid']} "
                f"(direct{self.render_list(node['aggdirectargs'] or [])}) "
                f"(args{self.render_list(args)}) (order{self.render_list(order)}) {filter_})"
            )
        raise SystemExit(f"no rendering for node {tag}")


def default_btree_compare(dsn, type_oid):
    """Btree support function 1 of the default operator class of `type_oid`. An index with no
    operator class gets the default one (GetDefaultOpClass), so the server chooses it."""
    out, err = psql(
        dsn,
        "begin",
        f"do $$ begin execute format('create temp table k (x %s)', format_type({type_oid}, null)); end $$",
        "create index k_x on k (x)",
        "select ap.amproc::oid from pg_index i"
        " join pg_opclass oc on oc.oid = i.indclass[0]"
        " join pg_amproc ap on ap.amprocfamily = oc.opcfamily and ap.amproclefttype = oc.opcintype"
        " and ap.amprocrighttype = oc.opcintype and ap.amprocnum = 1"
        " where i.indexrelid = 'k_x'::regclass",
        "rollback",
    )
    if err.strip() or not out.strip():
        raise SystemExit(f"no btree comparison for type {type_oid}:\n{err}")
    return out.strip()


def query_tree(dsn, create):
    """The Query that the view `v` of `create` stores, and its first column's type."""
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


def prepared_types(dsn, prepare, is_query):
    """The parameter types of a prepared statement and, for a query, its result column."""
    out, err = psql(dsn, prepare, "select parameter_types::oid[] from pg_prepared_statements where name = 'p'")
    if err.strip():
        return error_of(err)
    params = out.strip()
    text = f"params={params}"
    if is_query:
        # The table that the query's result fills has the result column's type, typmod and
        # collation. The parameters are NULLs of their types.
        nulls = ", ".join("null" for _ in params.strip("{}").split(",") if _)
        out, err = psql(
            dsn,
            "begin",
            prepare,
            f"create temp table x as execute p({nulls})",
            "select atttypid, atttypmod, attcollation from pg_attribute"
            " where attrelid = 'x'::regclass and attnum = 1",
            "rollback",
        )
        if err.strip():
            raise SystemExit("the result of a prepared query failed:\n" + err)
        text += " result=" + " ".join(out.strip().split("|"))
    return text


def run_case(dsn, kind, sql, sql2):  # noqa: C901
    renderer = Renderer()
    text = run_case_with(dsn, renderer, kind, sql, sql2)
    return renderer.finish(dsn, text)


def run_case_with(dsn, renderer, kind, sql, sql2):  # noqa: C901
    render = renderer.render
    if kind == "expr":
        tree, column = query_tree(dsn, f"create view v as select {sql} as x from t")
        if tree is None:
            return column
        return render(tree["targetList"][0]["expr"]) + " :: " + column
    if kind in ("cond", "sublink"):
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
        if tree is None or not sql.startswith("VALUES"):
            return column
        [values] = [entry for entry in tree["rtable"] if entry["rtekind"] == "5"]
        return f"(values{renderer.render_list(row[0] for row in values['values_lists'])}) :: {column}"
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
    if kind == "insert":
        # The body of a BEGIN ATOMIC function is the analyzed INSERT.
        out, err = psql(
            dsn,
            f"select attnum from pg_attribute where attrelid = 't'::regclass and attname = '{sql}'",
            "begin",
            f"create function f() returns void begin atomic insert into t ({sql}) values ({sql2}); end",
            "select prosqlbody from pg_proc where oid = 'f()'::regprocedure",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        attnum, body = out.strip().split("\n", 1)
        [[query]] = Reader(body).value()
        [entry] = [entry for entry in query["targetList"] if entry["resno"] == attnum]
        return render(entry["expr"])
    if kind == "insertparam":
        return prepared_types(dsn, f"prepare p as insert into t ({sql}) values ({sql2})", False)
    if kind == "prepare":
        return prepared_types(dsn, f"prepare p as select {sql} from t", True)
    if kind == "prepared":
        return prepared_types(dsn, f"prepare p ({sql}) as select {sql2} from t", True)
    if kind in ("orderby", "groupby"):
        clause = "order by" if kind == "orderby" else "group by"
        tree, column = query_tree(dsn, f"create view v as select 1 as x from t {clause} {sql}")
        if tree is None:
            return column
        key = tree["sortClause" if kind == "orderby" else "groupClause"][0]
        entry = [entry for entry in tree["targetList"] if entry["ressortgroupref"] == key["tleSortGroupRef"]][0]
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
    if kind == "keymember":
        # The operator's member of the default btree family of `key`, with the key on its
        # left. A key on the right needs the commutator.
        operator, key, side = sql.split()
        member = operator if side == "left" else f"(select oprcom from pg_operator where oid = {operator})"
        out, err = psql(
            dsn,
            "select coalesce((select amopstrategy || ' ' || amoplefttype::oid || ' ' || amoprighttype::oid"
            " from pg_amop where amopfamily = (select opcfamily from pg_opclass"
            f" where opcmethod = 403 and opcdefault and opcintype = {key})"
            f" and amoppurpose = 's' and amopopr = {member}), '')",
        )
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "hashfuncs":
        # The hash support functions of the left and the right type in the hash family that
        # has the operator, which get_op_hash_functions reads.
        out, err = psql(
            dsn,
            "select coalesce((select l.amproc::oid || ' ' || r.amproc::oid from pg_operator o"
            " join pg_amop a on a.amopopr = o.oid and a.amopmethod = 405 and a.amopstrategy = 1"
            " join pg_amproc l on l.amprocfamily = a.amopfamily and l.amproclefttype = a.amoplefttype"
            " and l.amprocrighttype = a.amoplefttype and l.amprocnum = 1"
            " join pg_amproc r on r.amprocfamily = a.amopfamily and r.amproclefttype = a.amoprighttype"
            " and r.amprocrighttype = a.amoprighttype and r.amprocnum = 1"
            f" where o.oid = {sql} and o.oprcanhash order by a.amopfamily limit 1), '')",
        )
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "funcdefaults":
        out, err = psql(dsn, f"select pronargs, proargdefaults from pg_proc where oid = '{sql}'::regprocedure")
        if err.strip():
            return error_of(err)
        pronargs, defaults = out.strip().split("|", 1)
        defaults = Reader(defaults).value()
        missing = int(pronargs) - int(sql2)
        assert 0 <= missing <= len(defaults), (sql, sql2)
        return renderer.render_list(defaults[len(defaults) - missing :]).strip()
    if kind == "fkey":
        out, err = psql(
            dsn,
            "begin",
            *USER_TYPES,
            f"create table p (a {sql2} primary key)",
            f"create table c (x {sql} references p)",
            "select conpfeqop[1], conppeqop[1], conffeqop[1] from pg_constraint where conname = 'c_x_fkey'",
            "select opcfamily, opcintype from pg_index join pg_opclass on pg_opclass.oid = indclass[0]"
            " where indrelid = 'p'::regclass",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        return " ".join(" ".join(line.split("|")) for line in out.strip().splitlines())
    if kind == "fromfunc":
        # The FROM item's table name and its columns, as the view `v` stores them.
        out, err = psql(
            dsn,
            "begin",
            f"create view v as select * from {sql}",
            "select ev_action from pg_rewrite where ev_class = 'v'::regclass",
            "select string_agg(format('%s %s %s %s', attname, atttypid, atttypmod, attcollation), ','"
            " order by attnum) from pg_attribute where attrelid = 'v'::regclass and attnum > 0",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        lines = out.strip().splitlines()
        tree = Reader(lines[0]).value()[0]
        return tree["rtable"][0]["eref"]["aliasname"] + ": " + lines[1]
    if kind == "ctas":
        out, err = psql(
            dsn,
            "begin",
            f"create table d as select {sql} as c from t",
            "select atttypid, atttypmod, attcollation from pg_attribute"
            " where attrelid = 'd'::regclass and attnum = 1",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        return " ".join(out.strip().split("|"))
    if kind == "eqop":
        # The `=` operator that parse analysis picks for two values of the types, or empty
        # when there is none or more than one.
        left, right = sql.split()
        tree, column = query_tree(dsn, f"create view v as select null::{left} = null::{right} as x")
        if tree is None:
            return "" if column.startswith(("ERROR 42883", "ERROR 42725")) else column
        return tree["targetList"][0]["expr"]["opno"]
    if kind == "opclass":
        # The operator class of an index key of the type that names no operator class.
        out, err = psql(
            dsn,
            "begin",
            f"create table x (c {sql})",
            "create index on x (c)",
            "select indclass[0] from pg_index where indrelid = 'x'::regclass",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "funcparam":
        out, err = psql(
            dsn,
            "begin",
            f"create function f(x {sql}) returns int language sql as 'select 1'",
            "select proargtypes[0] from pg_proc where oid = 'f'::regproc",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "funcsig":
        # CREATE FUNCTION with the argument types `sql` and the return type `sql2`. The checks
        # of the types run also when check_function_bodies is off, and those of the body do not.
        _, err = psql(
            dsn,
            "begin",
            "set local check_function_bodies = off",
            f"create function f({sql}) returns {sql2} language sql as $$select null$$",
            "rollback",
        )
        return error_of(err) if err.strip() else "ok"
    if kind == "atomic":
        # A procedure with parameters of the types `sql` whose body selects `sql2` from t.
        out, err = psql(
            dsn,
            "begin",
            f"create procedure p({sql}) begin atomic select {sql2} from t; end",
            "select prosqlbody from pg_proc where proname = 'p' and pronamespace = 'public'::regnamespace",
            "rollback",
        )
        if err.strip():
            return error_of(err)
        query = Reader(out.strip()).value()[0][0]
        return render(query["targetList"][0]["expr"])
    if kind == "sqlbody":
        # A function that returns `sql` and whose body is `SELECT sql2`.
        _, err = psql(
            dsn,
            "begin",
            f"create function f() returns {sql} language sql as $$select {sql2}$$",
            "rollback",
        )
        return error_of(err) if err.strip() else "ok"
    if kind == "regtype":
        # A type name as text: `soft` reads it as to_regtype does, `hard` as regtype input.
        literal = sql.replace("'", "''")
        if sql2 == "soft":
            query = f"select coalesce(to_regtype('{literal}')::oid || ' ' || to_regtypemod('{literal}'), '')"
        else:
            query = f"select '{literal}'::regtype::oid || ' ' || to_regtypemod('{literal}')"
        out, err = psql(dsn, query)
        if err.strip():
            return error_of(err)
        return out.strip()
    if kind == "recunion":
        _, err = psql(
            dsn,
            "begin",
            *USER_TYPES,
            f"create table x (c {sql})",
            "with recursive r(c) as (select c from x union select c from r) select count(*) from r",
            "rollback",
        )
        return error_of(err) if err.strip() else "ok"
    raise SystemExit(f"unknown kind {kind}")


def unescape(text):
    """The value of the text of a Rust string literal."""
    simple = {"n": "\n", "t": "\t", "r": "\r", "0": "\0", "\\": "\\", '"': '"', "'": "'"}

    def one(found):
        escape = found.group(1)
        if escape.startswith("u{"):
            return chr(int(escape[2:-1], 16))
        if escape in simple:
            return simple[escape]
        raise SystemExit(f"unknown escape \\{escape} in {text}")

    return re.sub(r"\\(u\{[0-9a-fA-F]+\}|.)", one, text)


STRING = r'"((?:[^"\\]|\\.)*)"'


def cases(path):
    """The cases of a test file: (test, kind, sql, sql2)."""
    lines = open(path).read().splitlines()
    # A commented-out call is not a case.
    source = "\n".join("" if line.lstrip().startswith("//") else line for line in lines)
    tests = [(found.start(), found.group(1)) for found in re.finditer(r'\bT::new\("(\w+)"\)', source)]
    found_cases = []
    for call in re.finditer(r"\bt\.(\w+)\(", source):
        kind = call.group(1)
        line = source.count("\n", 0, call.start()) + 1
        where = f"{os.path.basename(path)}:{line}"
        if kind in NOT_CASES:
            continue
        kind = SAME_KIND.get(kind, kind)
        if kind not in ONE_TEXT | TWO_TEXTS:
            raise SystemExit(f"{where}: t.{kind} is no kind of case that this script knows")
        pattern = r"\s*" + STRING + (r"\s*,\s*" + STRING if kind in TWO_TEXTS else "")
        texts = re.compile(pattern).match(source, call.end())
        if texts is None:
            raise SystemExit(f"{where}: t.{kind} does not start with its SQL as string literals")
        owners = [name for start, name in tests if start < call.start()]
        if not owners:
            raise SystemExit(f"{where}: t.{kind} comes before T::new")
        sql = unescape(texts.group(1))
        sql2 = unescape(texts.group(2)) if kind in TWO_TEXTS else ""
        found_cases.append((owners[-1], kind, sql, sql2))
    return found_cases


def main():
    dsn = sys.argv[1]
    version, err = psql(dsn, "show server_version")
    if err.strip() or not version.strip().startswith("18."):
        raise SystemExit(f"the reference server must be PostgreSQL 18, not {version.strip()} {err}")
    psql(dsn, "drop table if exists t cascade")
    out, err = psql(dsn, TABLE)
    if err.strip():
        raise SystemExit(err)
    lines = ["\tversion\t\t\t" + version.strip()]
    columns, err = psql(
        dsn,
        "select string_agg(format('%s %s %s %s', attname, atttypid, atttypmod, attcollation), ',' order by attnum)"
        " from pg_attribute where attrelid = 't'::regclass and attnum > 0",
    )
    lines.append("\tcolumns\t\t\t" + columns.strip())
    results = {}
    seen = set()
    for source in SOURCES:
        for test, kind, sql, sql2 in cases(os.path.join(HERE, "..", source)):
            if (test, kind, sql, sql2) in seen:
                continue
            seen.add((test, kind, sql, sql2))
            key = (kind, sql, sql2)
            if key not in results:
                results[key] = run_case(dsn, kind, sql, sql2)
            result = results[key]
            fields = [test, kind, sql, sql2, result]
            assert all("\t" not in field and "\n" not in field for field in fields), fields
            lines.append("\t".join(fields))
    psql(dsn, "drop table t")
    with open(os.path.join(HERE, "pg18.tsv"), "w") as expected:
        expected.write("\n".join(lines) + "\n")
    print(f"{len(lines) - 2} cases")


main()
