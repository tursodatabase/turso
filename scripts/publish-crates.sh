#!/bin/sh

# Stop at the first crate that fails to publish. Without this, a failure is
# hidden: the job takes the exit status of the last command only.
set -e

cargo publish -p turso_macros
cargo publish -p turso_ext
cargo publish -p turso_ast
cargo publish -p turso_parser
cargo publish -p turso_pg_catalog
cargo publish -p turso_pg_parser
cargo publish -p turso_core
cargo publish -p turso_sqlite
cargo publish -p turso_sdk_kit_macros
cargo publish -p turso_sdk_kit
cargo publish -p turso_sync_engine
cargo publish -p turso_sync_sdk_kit
cargo publish -p turso
