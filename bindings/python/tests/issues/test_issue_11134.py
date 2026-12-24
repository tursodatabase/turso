"""Issue #11134: DML ... RETURNING through execute() leaves rowcount -1 and lastrowid None."""

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="issue #11134: when this passes, remove the marker and move the test to tests/",
)
def test_returning_sets_rowcount_and_lastrowid(tmp_path):
    conn = turso.connect(str(tmp_path / "t.db"))
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
    conn.execute("INSERT INTO t(v) VALUES (1),(2),(3)")
    cur = conn.execute("INSERT INTO t(v) VALUES (50),(51) RETURNING id")
    assert (cur.rowcount, cur.lastrowid) == (0, 5)
    cur.fetchall()
    assert (cur.rowcount, cur.lastrowid) == (2, 5)
