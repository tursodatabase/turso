#!/usr/bin/env bash
# Finds the items that this branch adds or changes and that have more visibility
# than their uses need. Also finds the fields that break the struct rule: the
# fields of a struct with methods are private, and the fields of a struct
# without methods have the visibility of the struct.
# Usage: scripts/lint/visibility.sh [--fix] [--deny-struct-fields] [--base <commit>] [-- <cargo arguments>]
# Run it with --help for the details.
#
# The tool in tools/visibility links to the compiler, so it needs the rustc-dev
# component of the toolchain in rust-toolchain.toml. This script installs the
# component if it is missing. The tool uses the same target directory as the
# workspace.
#
# If TURSO_VISIBILITY_BIN is the absolute path of a built tool that starts, the
# script runs that tool and does not build it. CI uses this to keep the tool in
# its cache. The tool must come from the same tools/visibility and toolchain.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
if [[ -n "${TURSO_VISIBILITY_BIN:-}" ]]; then
    if "$TURSO_VISIBILITY_BIN" --help >/dev/null 2>&1; then
        exec "$TURSO_VISIBILITY_BIN" "$@"
    fi
    echo "$TURSO_VISIBILITY_BIN does not start, so the script builds the tool." >&2
fi
if ! rustup component list --installed | grep -q '^rustc-dev'; then
    rustup component add rustc-dev
fi
target_dir="$(scripts/cargo-target-dir)"
# The tool uses unstable compiler crates. RUSTC_BOOTSTRAP lets the stable
# toolchain build it.
RUSTC_BOOTSTRAP=1 cargo build --quiet --locked --manifest-path tools/visibility/Cargo.toml --target-dir "$target_dir"
exec "$target_dir/debug/turso-visibility" "$@"
