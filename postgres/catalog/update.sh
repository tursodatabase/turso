#!/usr/bin/env bash
# Replaces upstream/postgres.bki, upstream/system_functions.sql,
# upstream/errcodes.txt, upstream/pin_oids.h and upstream/initdb.bki with
# those of a PostgreSQL release and generates src/generated.rs and
# ../parser/errcodes.rs from them again. ../parser/errcodes.rs also reads
# raised-errcodes.txt, the conditions that Turso raises.
#
#   ./update.sh REL_18_4
#
# The argument is a tag of https://github.com/postgres/postgres. The script
# downloads the catalog files of that tag and runs PostgreSQL's own
# src/backend/catalog/genbki.pl on them, the script that writes postgres.bki
# when PostgreSQL is built. Then it runs initdb of that release in a Docker
# container and writes the rows of each catalog of the new cluster to
# initdb.bki. It needs git, perl, cargo and Docker.
#
# The image is the postgres image of the release, such as postgres:18.4 for
# REL_18_4. Set POSTGRES_IMAGE to use another image.
set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "usage: $0 <tag of postgres/postgres, for example REL_18_4>" >&2
    exit 2
fi
tag=$1
# REL_18_4 is a release of major version 18.
release=${tag#REL_}
major=${release%%_*}
if ! [[ $major =~ ^[0-9]+$ ]]; then
    echo "error: cannot read the major version from the tag $tag" >&2
    exit 2
fi

catalog_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# genbki.pl reads every catalog header and data file, and three more
# headers for the constants it puts in the output. system_functions.sql
# has the argument defaults of built-in functions, which genbki.pl does not read.
git clone --quiet --depth 1 --branch "$tag" --filter=blob:none --sparse \
    -c advice.detachedHead=false \
    https://github.com/postgres/postgres.git "$work/postgres"
git -C "$work/postgres" sparse-checkout set --no-cone \
    /src/include/catalog/ \
    /src/backend/catalog/genbki.pl \
    /src/backend/catalog/Catalog.pm \
    /src/backend/catalog/system_functions.sql \
    /src/backend/utils/errcodes.txt \
    /src/include/access/transam.h \
    /src/include/mb/pg_wchar.h \
    /src/include/pg_config_manual.h
commit=$(git -C "$work/postgres" rev-parse HEAD)

mkdir "$work/out"
(
    cd "$work/postgres"
    perl -I src/backend/catalog src/backend/catalog/genbki.pl \
        --include-path=src/include \
        --set-version="$major" \
        --output="$work/out/" \
        src/include/catalog/pg_*.h
)

cp "$work/out/postgres.bki" "$catalog_dir/upstream/postgres.bki"
cp "$work/postgres/src/backend/catalog/system_functions.sql" "$catalog_dir/upstream/system_functions.sql"
cp "$work/postgres/src/backend/utils/errcodes.txt" "$catalog_dir/upstream/errcodes.txt"

# The rule that says which objects are pinned names four oids. Their
# #define lines are taken as they are: the oid ranges from transam.h, and
# the oid of public from pg_namespace_d.h, which genbki.pl has just written.
# grep stops the script when a file has none of its lines. The generator
# stops when one line is missing or its value is not a number.
{
    grep -E '^#define[[:space:]]+First(Genbki|Unpinned|Normal)ObjectId[[:space:]]' \
        "$work/postgres/src/include/access/transam.h"
    grep -E '^#define[[:space:]]+PG_PUBLIC_NAMESPACE[[:space:]]' "$work/out/pg_namespace_d.h"
} > "$catalog_dir/upstream/pin_oids.h"

# postgres.bki has the rows of the bootstrap. initdb then adds and changes
# rows with SQL, and gives oids from its counter, so only a cluster that
# initdb made has the rows of a new database. The server does not listen on
# the network, and autovacuum is off so that it does not change the rows
# while they are read.
image=${POSTGRES_IMAGE:-mirror.gcr.io/library/postgres:${release//_/.}}
docker pull --quiet "$image" >/dev/null
docker run --rm --interactive --user postgres "$image" bash -c '
    set -e
    initdb --pgdata=/tmp/data --username=postgres --auth=trust \
        --encoding=UTF8 --locale-provider=builtin --builtin-locale=C.UTF-8 \
        --locale=C >/dev/null
    pg_ctl --pgdata=/tmp/data --options="-c autovacuum=off -c listen_addresses=" \
        --wait --silent start >/dev/null
    psql --no-psqlrc --quiet --username=postgres --dbname=postgres --file=-
' < "$catalog_dir/initdb-rows.sql" > "$work/out/initdb.bki"
cp "$work/out/initdb.bki" "$catalog_dir/upstream/initdb.bki"
image_digest=$(docker image inspect "$image" --format '{{index .RepoDigests 0}}')

cat > "$catalog_dir/upstream/VERSION" <<VERSION
tag: $tag
commit: $commit
image: $image_digest
VERSION

cargo run --quiet --manifest-path "$catalog_dir/generator/Cargo.toml"
echo "the files of upstream/, src/generated.rs and ../parser/errcodes.rs are now those of $tag ($commit)"
