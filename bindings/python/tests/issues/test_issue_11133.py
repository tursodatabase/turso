"""Issue #11133: SQL ROLLBACK through execute() fails while a DML ... RETURNING cursor has unread rows."""

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=turso.OperationalError,
    reason="issue #11133: when this passes, remove the marker and move the test to tests/",
)
def test_rollback_with_unread_returning_rows(tmp_path):
    conn = turso.connect(str(tmp_path / "t.db"))
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)")
    conn.execute("INSERT INTO t(v) VALUES (1),(2),(3)")
    conn.commit()
    cur = conn.execute("UPDATE t SET v=v+10 RETURNING id")
    conn.execute("ROLLBACK")
    assert cur.fetchall() == [(1,), (2,), (3,)]
    conn.commit()
    assert conn.execute("SELECT sum(v) FROM t").fetchone() == (6,)
