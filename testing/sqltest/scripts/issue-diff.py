#!/usr/bin/env python3
"""Compares the issue-test results of a pull request with the results of main.

Each results directory holds the JSON output of `sqltest run --output json`
(see the `issue-results` targets of sqlite/conformance/Makefile and
postgres/conformance/Makefile):

  sqlite.json  the SQLite frontend: issue-repros/ and sqlite-sqltests/issues/
  pg.json      the PostgreSQL frontend: issue-repros/ and pg-sqltests/issues/
  sha          optional: the commit that the results are for

The script prints a Markdown comment with three lists: issues that the pull
request fixes, issues that it breaks again, and the unchanged issues.

  issue-diff.py --head DIR [--base DIR] [--base-url URL]

Without --base, or when DIR has no results, the comment lists only the results
of the pull request. The script exits with status 2 when the results of the
pull request are missing or are not valid JSON.

TODO: add the bindings and synctest reproducers when they are on main
(branch claude/issue-repro-dsl-361b41).
"""

import argparse
import json
import re
import sys
from pathlib import Path

ISSUE_URL = "https://github.com/tursodatabase/turso/issues/{}"
MARKER = "<!-- issue-tests -->"

# A link to an issue adds an event to the timeline of the issue. A pull request
# that breaks many tests at once must not add events to hundreds of issues, so
# each list links only its first LINK_LIMIT items.
LINK_LIMIT = 30

# GitHub refuses a comment longer than 65536 characters.
MAX_COMMENT = 60000

# Each results file: (frontend name, directory of the corpora in the
# repository, {corpus directory: kind}).
SUITES = {
    "sqlite.json": (
        "SQLite",
        "sqlite/conformance/",
        {"issue-repros": "repro", "sqlite-sqltests/issues": "regression"},
    ),
    "pg.json": (
        "PostgreSQL",
        "postgres/conformance/",
        {"issue-repros": "repro", "pg-sqltests/issues": "regression"},
    ),
}

# The states of a test.
REPRODUCES = "reproduces"  # a reproducer gives the recorded wrong answer
FIXED = "fixed"  # a reproducer gives the correct answer, or a regression test passes
FAILS = "fails"  # a regression test fails
OTHER = "other"  # a reproducer gives an answer that is neither, or an error
SKIPPED = "skipped"

STATE_TEXT = {
    REPRODUCES: "reproduces",
    FIXED: "fixed",
    FAILS: "regression test fails",
    OTHER: "other answer or error",
    SKIPPED: "skipped",
    None: "not run",
}

FIXED_REASON = re.compile(r"^issue #(\d+) fixed")
ISSUE_IN_REASON = re.compile(r"issue #(\d+)")


class ResultsError(Exception):
    pass


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--head", type=Path, required=True)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--base-url", help="link to the run of main that made --base")
    args = parser.parse_args()
    try:
        head = load_dir(args.head, required=True)
        base = load_dir(args.base, required=False) if args.base else None
    except ResultsError as error:
        print(f"issue-diff: {error}", file=sys.stderr)
        return 2
    print(render(head, base, read_sha(args.head), read_sha(args.base), args.base_url))
    return 0


def load_dir(directory, required):
    """Returns {(frontend, issue, file name, test name): Test} for a results
    directory, or None when the directory has no results and they are not
    required."""
    tests = {}
    found = False
    for file_name, suite in SUITES.items():
        path = directory / file_name
        if not path.is_file():
            continue
        found = True
        try:
            report = json.loads(path.read_text())
        except (OSError, ValueError) as error:
            raise ResultsError(f"{path}: {error}") from error
        for test in parse_report(report, suite, path):
            tests[test.key] = test
    if not found:
        if required:
            raise ResultsError(f"{directory} has no {' or '.join(SUITES)}")
        return None
    return tests


class Test:
    def __init__(self, frontend, kind, file, name, issue, state):
        self.frontend = frontend
        self.kind = kind
        # The path of the test file in the repository.
        self.file = file
        self.name = name
        self.issue = issue
        self.state = state

    @property
    def key(self):
        # A fixed reproducer moves from issue-repros/ to the regression suite,
        # so the key has the issue and not the directory.
        return (self.frontend, self.issue, Path(self.file).name, self.name)


def parse_report(report, suite, path):
    frontend, prefix, corpora = suite
    try:
        files = report["files"]
    except (TypeError, KeyError) as error:
        raise ResultsError(f"{path}: no 'files' list") from error
    for entry in files:
        file_path = entry["path"]
        corpus, relative = find_corpus(file_path, corpora)
        if corpus is None:
            continue
        kind = corpora[corpus]
        for result in entry["results"]:
            outcome = result["outcome"]
            reason = result.get("reason") or ""
            yield Test(
                frontend,
                kind,
                prefix + corpus + "/" + relative,
                result["name"],
                issue_number(relative, reason),
                state_of(kind, outcome, reason),
            )


def find_corpus(file_path, corpora):
    """Returns (corpus directory, path below it), or (None, None) when the file
    is in no corpus. The runner can print the path relative to the directory it
    runs in, or as an absolute path."""
    normalized = file_path.replace("\\", "/")
    # The longest corpus first, so that sqlite-sqltests/issues wins over a
    # shorter match.
    for corpus in sorted(corpora, key=len, reverse=True):
        marker = corpus + "/"
        if normalized.startswith(marker):
            return corpus, normalized[len(marker) :]
        index = normalized.find("/" + marker)
        if index >= 0:
            return corpus, normalized[index + 1 + len(marker) :]
    return None, None


def issue_number(relative, reason):
    stem = Path(relative).stem
    if stem.isdigit():
        return int(stem)
    match = ISSUE_IN_REASON.search(reason)
    return int(match.group(1)) if match else None


def state_of(kind, outcome, reason):
    if outcome == "skipped":
        return SKIPPED
    if kind == "repro":
        if outcome == "known_issue":
            return REPRODUCES
        if outcome == "failed" and FIXED_REASON.match(reason):
            return FIXED
        return OTHER
    if outcome == "passed":
        return FIXED
    return FAILS


def read_sha(directory):
    if directory is None:
        return None
    try:
        sha = (directory / "sha").read_text().strip()
    except OSError:
        return None
    return sha if re.fullmatch(r"[0-9a-f]{7,40}", sha) else None


def classify(head, base):
    """Returns the lists (fixed, regressed, changed, unchanged) of
    (base test or None, head test) pairs, and the base tests that the pull
    request does not run."""
    fixed, regressed, changed, unchanged = [], [], [], []
    for key, test in sorted(head.items(), key=lambda item: sort_key(item[1])):
        before = base.get(key) if base is not None else None
        pair = (before, test)
        old = before.state if before else None
        new = test.state
        if new == FIXED and old != FIXED and (base is not None or test.kind == "repro"):
            # Without a baseline, a passing regression test is not news.
            fixed.append(pair)
        elif old == FIXED and new in (REPRODUCES, FAILS, OTHER):
            regressed.append(pair)
        elif new == FAILS:
            # A new regression test, or one that failed on main too.
            regressed.append(pair)
        elif base is not None and before is not None and old != new:
            changed.append(pair)
        else:
            unchanged.append(pair)
    gone = []
    if base is not None:
        gone = sorted((t for k, t in base.items() if k not in head), key=sort_key)
    return fixed, regressed, changed, unchanged, gone


def sort_key(test):
    return (test.frontend, test.issue or 0, test.file, test.name)


def render(head, base, head_sha, base_sha, base_url):
    body = render_body(head, base, head_sha, base_sha, base_url, with_issues=True)
    if len(body) > MAX_COMMENT:
        # Drop the long list of unchanged issues; the counts stay.
        body = render_body(head, base, head_sha, base_sha, base_url, with_issues=False)
    return body


def render_body(head, base, head_sha, base_sha, base_url, with_issues):
    fixed, regressed, changed, unchanged, gone = classify(head, base)
    lines = [MARKER, "## Issue tests", ""]
    if base is None:
        lines.append(
            "No results of main were found, so this comment shows only the "
            "results of this pull request."
        )
    else:
        main_text = f"`{base_sha[:10]}`" if base_sha else "the last run"
        if base_url:
            main_text = f"[{main_text}]({base_url})"
        lines.append(f"Compared with main at {main_text}.")
    if head_sha:
        lines[-1] += f" Pull request results are for `{head_sha[:10]}`."
    lines.append("")
    lines += section("Fixed", fixed, "the pull request fixes these issues")
    lines += section(
        "Regressed", regressed, "these issues reproduce again or their regression test fails"
    )
    if changed:
        lines += section("Changed", changed, "the answer changed, but the issue is not fixed")
    lines += unchanged_section(unchanged, gone, with_issues)
    lines.append(
        "A reproducer in `issue-repros/` passes while its issue reproduces. "
        "When an issue is fixed, remove `@issue` and move the test to "
        "`sqlite-sqltests/issues/` or `pg-sqltests/issues/`."
    )
    return "\n".join(lines) + "\n"


def section(title, pairs, description):
    lines = [f"### {title}: {len(pairs)}", ""]
    if not pairs:
        return lines + ["None.", ""]
    lines.append(f"{description[0].upper()}{description[1:]}:")
    lines.append("")
    for index, (before, test) in enumerate(pairs):
        lines.append("- " + item(before, test, link=index < LINK_LIMIT))
    lines.append("")
    return lines


def item(before, test, link):
    if test.issue is None:
        issue = "no issue"
    elif link:
        issue = f"[#{test.issue}]({ISSUE_URL.format(test.issue)})"
    else:
        issue = f"issue {test.issue}"
    change = (
        f"{STATE_TEXT[before.state if before else None]} on main, "
        f"{STATE_TEXT[test.state]} here"
    )
    return f"{issue} ({test.frontend}): {code(test.file)}, test {code(test.name)}: {change}"


def code(text):
    # The results of a pull request from a fork are not trusted: keep each name
    # in one code span.
    return "`" + text.replace("`", "'").replace("\n", " ") + "`"


def unchanged_section(pairs, gone, with_issues):
    groups = {}
    for _, test in pairs:
        directory = str(Path(test.file).parent) + "/"
        groups.setdefault((test.frontend, directory, test.state), []).append(test.issue)
    lines = [f"### Unchanged: {len(pairs)}", ""]
    if not pairs:
        lines.append("None.")
    for (frontend, directory, state), issues in sorted(groups.items()):
        lines.append(f"- {frontend}, `{directory}`, {STATE_TEXT[state]}: {tests(len(issues))}")
    if pairs and with_issues:
        lines += ["", "<details><summary>Unchanged issues</summary>", ""]
        # Plain numbers, not links: see LINK_LIMIT. Each file is <issue>.sqltest.
        for (frontend, directory, state), issues in sorted(groups.items()):
            numbers = ", ".join(str(n) for n in sorted({i for i in issues if i is not None}))
            lines.append(f"- {frontend}, `{directory}`, {STATE_TEXT[state]}: {numbers}")
        lines += ["", "</details>"]
    if gone:
        lines += [
            "",
            f"{tests(len(gone))} of main did not run in this pull request (removed or renamed).",
        ]
    lines.append("")
    return lines


def tests(count):
    return f"{count} test" if count == 1 else f"{count} tests"


if __name__ == "__main__":
    sys.exit(main())
