#!/usr/bin/env bash
# Replaces upstream/ with the time zone data of a PostgreSQL release and
# builds zones.bin from it again.
#
#   ./update.sh REL_18_4
#
# The argument is a tag of https://github.com/postgres/postgres. The script
# downloads src/timezone/data/tzdata.zi of that tag, compiles the zones with
# zic, and writes them to zones.bin. It needs git, zic and cargo.
set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "usage: $0 <tag of postgres/postgres, for example REL_18_4>" >&2
    exit 2
fi
tag=$1

tz_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git clone --quiet --depth 1 --branch "$tag" --filter=blob:none --sparse \
    -c advice.detachedHead=false \
    https://github.com/postgres/postgres.git "$work/postgres"
git -C "$work/postgres" sparse-checkout set --no-cone \
    /src/timezone/data/tzdata.zi
commit=$(git -C "$work/postgres" rev-parse HEAD)

mkdir -p "$tz_dir/upstream"
cp "$work/postgres/src/timezone/data/tzdata.zi" "$tz_dir/upstream/tzdata.zi"

cat > "$tz_dir/upstream/VERSION" <<VERSION
tag: $tag
commit: $commit
VERSION

cargo run --quiet --manifest-path "$tz_dir/generator/Cargo.toml" -- \
    --upstream "$tz_dir/upstream" --output "$tz_dir/zones.bin"
echo "upstream/ and zones.bin are now those of $tag ($commit)"
