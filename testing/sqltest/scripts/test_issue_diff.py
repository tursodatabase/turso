#!/usr/bin/env python3
"""Tests of issue-diff.py. Run: python3 testing/sqltest/scripts/test_issue_diff.py

testdata/issue-diff/ has the results of main (base/) and of a pull request
(head/). In head/, issue 100 is fixed, issue 101 is fixed and its test moved
to the regression suite, the regression test of issue 200 fails, issue 300 and
issue 400 are unchanged, the reproducer of issue 401 gives a different wrong
answer, and the test of issue 402 is removed.
"""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "issue-diff.py"
DATA = HERE / "testdata" / "issue-diff"


def run(*args):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *map(str, args)],
        capture_output=True,
        text=True,
    )


def section(output, title):
    """Returns the lines of the section that starts with `### <title>:`."""
    lines = output.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith(f"### {title}:"))
    end = next(
        (i for i in range(start + 1, len(lines)) if lines[i].startswith("### ")),
        len(lines),
    )
    return lines[start:end]


class IssueDiffTest(unittest.TestCase):
    def test_compares_with_main(self):
        result = run("--head", DATA / "head", "--base", DATA / "base")
        self.assertEqual(result.returncode, 0, result.stderr)
        out = result.stdout
        self.assertTrue(out.startswith("<!-- issue-tests -->\n"))
        self.assertIn("Compared with main at `0123456789`.", out)

        fixed = section(out, "Fixed")
        self.assertEqual(fixed[0], "### Fixed: 2")
        self.assertIn(
            "- [#100](https://github.com/tursodatabase/turso/issues/100) (SQLite): "
            "`sqlite/conformance/issue-repros/100.sqltest`, test `wrong-count`: "
            "reproduces on main, fixed here",
            fixed,
        )
        self.assertIn(
            "- [#101](https://github.com/tursodatabase/turso/issues/101) (SQLite): "
            "`sqlite/conformance/sqlite-sqltests/issues/101.sqltest`, test `wrong-type`: "
            "reproduces on main, fixed here",
            fixed,
        )

        regressed = section(out, "Regressed")
        self.assertEqual(regressed[0], "### Regressed: 1")
        self.assertIn(
            "- [#200](https://github.com/tursodatabase/turso/issues/200) (SQLite): "
            "`sqlite/conformance/sqlite-sqltests/issues/200.sqltest`, test `null-order`: "
            "fixed on main, regression test fails here",
            regressed,
        )

        changed = section(out, "Changed")
        self.assertEqual(changed[0], "### Changed: 1")
        self.assertIn("[#401]", "\n".join(changed))

        unchanged = section(out, "Unchanged")
        self.assertEqual(unchanged[0], "### Unchanged: 2")
        text = "\n".join(unchanged)
        self.assertIn("- SQLite, `sqlite/conformance/issue-repros/`, reproduces: 300", text)
        self.assertIn("- PostgreSQL, `postgres/conformance/pg-sqltests/issues/`, fixed: 400", text)
        # Unchanged issues are plain numbers, so that the comment adds no
        # event to their timelines.
        self.assertNotIn("issues/300)", text)
        self.assertIn("1 test of main did not run", text)

    def test_without_main_lists_only_the_pull_request(self):
        with tempfile.TemporaryDirectory() as empty:
            result = run("--head", DATA / "head", "--base", empty)
        self.assertEqual(result.returncode, 0, result.stderr)
        out = result.stdout
        self.assertIn("No results of main were found", out)
        # A fixed reproducer and a failing regression test are listed; a
        # passing regression test is not news without main.
        self.assertEqual(section(out, "Fixed")[0], "### Fixed: 1")
        self.assertIn("[#100]", "\n".join(section(out, "Fixed")))
        self.assertEqual(section(out, "Regressed")[0], "### Regressed: 1")
        self.assertIn("[#200]", "\n".join(section(out, "Regressed")))
        self.assertNotIn("### Changed", out)

    def test_invalid_results_are_an_error(self):
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "sqlite.json").write_text("{not json")
            result = run("--head", directory)
        self.assertEqual(result.returncode, 2)
        self.assertIn("sqlite.json", result.stderr)

    def test_missing_results_are_an_error(self):
        with tempfile.TemporaryDirectory() as directory:
            result = run("--head", directory)
        self.assertEqual(result.returncode, 2)


if __name__ == "__main__":
    unittest.main()
