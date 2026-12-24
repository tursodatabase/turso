"""Issue #11141: an object that defines only __index__ is bound as INTEGER; sqlite3 refuses it."""

import pytest
import turso


class OnlyIndex:
    def __index__(self):
        return 5


@pytest.mark.xfail(
    strict=True,
    raises=pytest.fail.Exception,
    reason="issue #11141: when this passes, remove the marker and move the test to tests/",
)
def test_index_only_object_is_refused():
    conn = turso.connect(":memory:")
    with pytest.raises(turso.ProgrammingError):
        conn.execute("SELECT ?, typeof(?)", (OnlyIndex(), OnlyIndex())).fetchall()
