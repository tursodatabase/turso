"""Issue #11132: turso.aio does not raise on an invalid isolation_level, and the getter returns it."""

import pytest
import turso.aio


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=pytest.fail.Exception,
    reason="issue #11132: when this passes, remove the marker and move the test to tests/",
)
async def test_invalid_isolation_level_raises():
    conn = await turso.aio.connect(":memory:")
    try:
        with pytest.raises(ValueError):
            conn.isolation_level = "foo"
    finally:
        await conn.close()
