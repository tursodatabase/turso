#!/usr/bin/env bash
# Builds the dependencies of all jobs that restore the "sqltest" cache entry.
set -euo pipefail

make -C sqlite/conformance build-tursodb
make -C sqlite/conformance build-runner
make -C sqlite/conformance build-runner SQLTEST_RUNNER_DEBUG=1
make -C postgres/conformance build-runner
make -C postgres/conformance build-runner SQLTEST_RUNNER_DEBUG=1
make -C postgres/conformance build-tursopg
make -C postgres/conformance build
cargo test --no-run --locked --profile pg-dump-fuzzer -p turso_pg_dump_fuzzer
