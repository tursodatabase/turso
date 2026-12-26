#!/usr/bin/env bash
# Builds the dependencies of all suites of the concurrent-simulator-windows job,
# which restore the "windows-simulator" cache entry.
set -euo pipefail

# simulator
cargo test --no-run -p turso_whopper
# cli
cargo test --no-run -p turso_cli
# core
cargo test --no-run -p turso_core --features "fs experimental_win_iocp"
cargo test --no-run -p core_tester --test integration_tests --features win_iocp
