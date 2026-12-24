"""Issue #12219: date and datetime parameters are refused; sqlite3 binds them as ISO text."""

import datetime

import pytest
import turso


@pytest.mark.xfail(
    strict=True,
    raises=turso.ProgrammingError,
    reason="issue #12219: when this passes, remove the marker and move the test to tests/",
)
def test_date_parameter_binds_as_iso_text():
    conn = turso.connect(":memory:")
    d = datetime.date(2020, 1, 2)
    assert conn.execute("SELECT ?, typeof(?)", (d, d)).fetchall() == [("2020-01-02", "text")]
