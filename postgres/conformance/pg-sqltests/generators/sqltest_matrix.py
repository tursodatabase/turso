"""Shared code of the generators in this directory.

A generator makes a list of `Case` values. `write_file` gets the answer of
PostgreSQL 18.7 for each case, runs each case on tursopg, and writes a
.sqltest file. A case where tursopg gives another answer becomes a gap test
(see the @compat-gap section of testing/sqltest/docs/dsl-spec.md).

The PostgreSQL answers come from a running PostgreSQL 18.7 server in a Docker
container. Each case runs in one transaction that is rolled back, in a schema
of its own, so the server does not change. Set PG_CONTAINER and PG_DATABASE to
use another container or database.

The tursopg answers come from target/debug/sqltest-pg with the
tursopg-embedded backend. Build it first:
cargo build --manifest-path testing/sqltest-pg/Cargo.toml
"""

import dataclasses
import json
import os
import pathlib
import re
import subprocess
import tempfile

REPO = pathlib.Path(__file__).resolve().parents[4]
SQLTEST_PG = REPO / "target" / "debug" / "sqltest-pg"
CONTAINER = os.environ.get("PG_CONTAINER", "pg-catalog-typing-ref")
DATABASE = os.environ.get("PG_DATABASE", "typediff")
# The cases run in this schema on the reference server. The tests run in the
# schema public of a new database, so the generator writes public for it.
SCHEMA = "zz_sqltest_generator"
REGEX_SPECIAL = re.compile(r"([\\.^$|?*+()\[\]{}])")


@dataclasses.dataclass
class Case:
    """One test: its name, its statements and the label of its gap test."""

    name: str
    statements: list
    label: str
    comment: str = ""


@dataclasses.dataclass
class Answer:
    """The rows of a statement list, or the error of its first failing statement."""

    rows: list = None
    sqlstate: str = None
    message: str = None

    def is_error(self):
        return self.message is not None


def postgres_answer(case):
    """Runs the statements of `case` on the reference server and rolls them back."""
    body = " ".join(s.rstrip().rstrip(";") + ";" for s in case.statements)
    sql = f"BEGIN; CREATE SCHEMA {SCHEMA}; SET LOCAL search_path = {SCHEMA}; {body} ROLLBACK;"
    command = ["docker", "exec", CONTAINER, "psql", "-X", "-U", "postgres", "-d", DATABASE]
    command += ["-Atq", "-v", "VERBOSITY=verbose", "-c", sql]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    for line in result.stderr.splitlines():
        match = re.match(r"ERROR:  ([0-9A-Z]{5}): (.*)", line)
        if match:
            return Answer(sqlstate=match.group(1), message=to_public(match.group(2)))
    if result.returncode != 0:
        raise RuntimeError(f"psql failed for {case.name}: {result.stderr}")
    rows = [to_public(row) for row in result.stdout.splitlines()]
    if any(row == "" for row in rows):
        raise RuntimeError(f"{case.name}: an empty row cannot be written in an expect block")
    return Answer(rows=rows)


def to_public(text):
    return text.replace(f"{SCHEMA}.", "public.").replace(SCHEMA, "public")


def tursopg_answers(cases):
    """Runs the cases on tursopg and returns the answer of each case by name."""
    rows_probe = probe(cases, "expect {\n    __never__\n}\n")
    error_probe = probe(cases, "@sqlstate 00000\nexpect error {\n}\n")
    answers = {}
    for case in cases:
        reason = rows_probe[case.name]
        if reason.startswith("--- expected\n+++ actual\n-__never__\n"):
            lines = reason.split("\n")[3:]
            answers[case.name] = Answer(rows=[line[1:] for line in lines if line.startswith("+")])
            continue
        reason = error_probe[case.name]
        match = re.match(r"expected SQLSTATE 00000 but got ([0-9A-Z]{5}): (.*)", reason, re.S)
        if match:
            answers[case.name] = Answer(sqlstate=match.group(1), message=match.group(2))
        else:
            answers[case.name] = Answer(sqlstate="", message=reason)
    return answers


def probe(cases, expectation):
    """Runs each case with an expectation that fails and returns the failure reasons."""
    with tempfile.TemporaryDirectory() as directory:
        path = pathlib.Path(directory) / "probe.sqltest"
        tests = [f"test {case.name} {{\n{indent(case.statements)}}}\n{expectation}" for case in cases]
        path.write_text("@database :memory:\n\n" + "\n".join(tests))
        command = [str(SQLTEST_PG), "run", str(path), "--backend", "tursopg-embedded", "--compat-gaps", "-o", "json"]
        result = subprocess.run(command, capture_output=True, text=True, check=False, cwd=REPO)
    report = json.loads(result.stdout)
    reasons = {}
    for file in report["files"]:
        for test in file["results"]:
            reasons[test["name"]] = test.get("reason", test["outcome"])
    return reasons


def indent(statements):
    return "".join(f"    {s.rstrip().rstrip(';')};\n" for s in statements)


def escape(message):
    """The message as a pattern that matches only this text."""
    return REGEX_SPECIAL.sub(r"\\\1", " ".join(message.split()))


def expect_block(answer, backend=""):
    target = f" {backend}" if backend else ""
    if answer.is_error():
        return f"@sqlstate {answer.sqlstate}\nexpect{target} error {{\n    {escape(answer.message)}\n}}\n"
    rows = "".join(f"    {row}\n" for row in answer.rows)
    return f"expect{target} {{\n{rows}}}\n"


def same(postgres, tursopg):
    if postgres.is_error() or tursopg.is_error():
        return postgres.is_error() and tursopg.is_error() and postgres.sqlstate == tursopg.sqlstate
    return postgres.rows == tursopg.rows


def render(case, postgres, tursopg):
    """The text of one test and the kind of difference that it records, or None."""
    comment = "".join(f"# {line}\n" for line in case.comment.splitlines())
    test = f"test {case.name} {{\n{indent(case.statements)}}}\n"
    if not tursopg.sqlstate and tursopg.is_error():
        raise RuntimeError(f"{case.name}: tursopg gives no SQLSTATE: {tursopg.message}")
    if same(postgres, tursopg):
        block = expect_block(postgres)
        if postgres.is_error() and escape(postgres.message) != escape(tursopg.message):
            return comment + test + block + expect_block(tursopg, "@tursopg"), "message"
        return comment + test + block, None
    text = f'{comment}@compat-gap "{case.label}"\n{test}{expect_block(postgres)}{expect_block(tursopg, "@tursopg")}'
    return text, kind_of_gap(postgres, tursopg)


def kind_of_gap(postgres, tursopg):
    if not postgres.is_error() and not tursopg.is_error():
        return "wrong"
    if postgres.is_error() and not tursopg.is_error():
        return "accepts"
    if tursopg.sqlstate == "0A000":
        return "unsupported"
    if tursopg.sqlstate in ("XX000", "58000"):
        return "internal"
    if postgres.is_error():
        return "sqlstate"
    return "refused"


def write_file(path, header, cases, log):
    """Writes the .sqltest file at `path` and appends one line per difference to `log`."""
    names = [case.name for case in cases]
    duplicates = {name for name in names if names.count(name) > 1}
    if duplicates:
        raise RuntimeError(f"duplicate test names: {sorted(duplicates)}")
    tursopg = tursopg_answers(cases)
    parts = []
    for case in cases:
        postgres = postgres_answer(case)
        text, kind = render(case, postgres, tursopg[case.name])
        parts.append(text)
        if kind:
            log.append(describe(path, case, kind, postgres, tursopg[case.name]))
    preamble = "".join(f"# {line}\n".replace("# \n", "#\n") for line in header.strip().splitlines())
    path.write_text(preamble + "\n@database :memory:\n\n" + "\n".join(parts))


def describe(path, case, kind, postgres, tursopg):
    def show(answer):
        if answer.is_error():
            return f"ERROR {answer.sqlstate}: {answer.message}"
        return " / ".join(answer.rows)

    return {
        "file": path.name,
        "test": case.name,
        "kind": kind,
        "sql": " ".join(s.rstrip().rstrip(";") + ";" for s in case.statements),
        "tursopg": show(tursopg),
        "postgres": show(postgres),
    }
