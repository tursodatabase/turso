"""Issue #11148: a second statement in execute() gives OperationalError; sqlite3 gives
ProgrammingError. The wrong parameter count part of the issue is fixed."""

import pytest
import turso


@pytest.fixture
def conn():
    c = turso.connect(":memory:")
    c.execute("CREATE TABLE t(v INTEGER)")
    return c


@pytest.mark.xfail(
    strict=True,
    raises=turso.OperationalError,
    reason="issue #11148: when this passes, remove the marker and move the test to tests/",
)
def test_two_statements_is_programming_error(conn):
    with pytest.raises(turso.ProgrammingError):
        conn.execute("INSERT INTO t VALUES (1); garbage")
