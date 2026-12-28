"""Issue #11267: lastrowid is None on a new cursor after an INSERT that changes no rows;
sqlite3 reports the last insert rowid of the connection."""

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="issue #11267: when this passes, remove the marker and move the test to tests/",
)
def test_lastrowid_after_insert_that_changes_no_rows():
    conn = turso.connect(":memory:")
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, email TEXT UNIQUE)")
    conn.cursor().execute("INSERT INTO t(id, email) VALUES (1, 'a')")
    cur = conn.cursor()
    cur.execute("INSERT INTO t(email) VALUES ('a') ON CONFLICT(email) DO NOTHING")
    assert cur.lastrowid == 1
