#!/bin/bash
# issue-repro-check.sh - check a reproducer file for an open issue
#
# Usage:
#   scripts/issue-repro-check.sh N [--mvcc]
#
# Checks sqlite/conformance/issue-repros/N.sqltest:
#   - each test in the file has `@issue N`;
#   - SQLite gives the expected answers (the default `expect` blocks);
#   - Turso reproduces the issue: each test ends as "issue #N reproduces".
#
# Prints OK and exits 0 when all checks pass. Otherwise prints the failed check
# and exits 1.

set -euo pipefail

if [[ $# -lt 1 || ! "$1" =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: $0 N [--mvcc]" >&2
    exit 2
fi
N="$1"
shift

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
FILE="$ROOT/sqlite/conformance/issue-repros/$N.sqltest"
if [[ ! -f "$FILE" ]]; then
    echo "FAIL: $FILE does not exist" >&2
    exit 1
fi

TESTS=$(grep -c '^test ' "$FILE" || true)
ISSUES=$(grep -c "^@issue $N\$" "$FILE" || true)
if [[ "$TESTS" -eq 0 || "$TESTS" -ne "$ISSUES" ]]; then
    echo "FAIL: $FILE has $TESTS tests and $ISSUES '@issue $N' lines; each test needs one" >&2
    exit 1
fi

SQLTEST=(cargo run -q --manifest-path "$ROOT/testing/sqltest-sqlite/Cargo.toml" --bin sqltest --)
cd "$ROOT/sqlite/conformance"

if ! "${SQLTEST[@]}" run "$FILE" --backend sqlite; then
    echo "FAIL: SQLite does not give the expected answers in $FILE" >&2
    exit 1
fi
if ! "${SQLTEST[@]}" run "$FILE" --backend rust --isolate --timeout 60 "$@"; then
    echo "FAIL: Turso does not reproduce issue #$N with $FILE" >&2
    exit 1
fi
echo "OK: SQLite gives the expected answers and Turso reproduces issue #$N"
