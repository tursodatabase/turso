"""Issue #11350: an engine TooBig error gives OperationalError; sqlite3 gives DataError (SQLITE_TOOBIG)."""

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=turso.OperationalError,
    reason="issue #11350: when this passes, remove the marker and move the test to tests/",
)
def test_too_big_error_is_data_error():
    conn = turso.connect(":memory:")
    with pytest.raises(turso.DataError):
        conn.execute("SELECT zeroblob(2000000000)").fetchall()
