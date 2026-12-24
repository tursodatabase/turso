"""Issue #11147: executemany() refuses a DML statement that starts with a WITH clause."""

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=turso.ProgrammingError,
    reason="issue #11147: when this passes, remove the marker and move the test to tests/",
)
def test_executemany_accepts_with_insert():
    conn = turso.connect(":memory:")
    conn.execute("CREATE TABLE t(v INTEGER)")
    conn.executemany("WITH c AS (SELECT 1) INSERT INTO t SELECT ? FROM c", [(1,)])
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (1,)
