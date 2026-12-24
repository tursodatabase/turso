# Issue reproducers

Each file `test_issue_<N>.py` reproduces the open GitHub issue N.
Each test asserts the correct behavior and has `@pytest.mark.xfail(strict=True)`.
While the issue is open, the test fails and pytest shows XFAIL.
When a change fixes the issue, the test passes and strict mode makes the run fail.
Then remove the marker and move the test to `tests/`.
`raises=` on the marker names the wrong exception, so an unrelated error does not count.

Run: `uv run pytest tests/issues`.
