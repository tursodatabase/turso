# PostgreSQL's built-in catalog rows

`postgres.bki` and `initdb.bki` hold every built-in row of every PostgreSQL
system catalog: the types, functions, operators, casts, operator classes,
catalogs and system views that exist in a new database.
`turso_pg_catalog_gen`, in `../generator`, reads them and writes
`../src/generated.rs`, which has Rust tables with the same rows.

- `postgres.bki` has the columns and the indexes of each catalog, and the
  rows that the bootstrap of `initdb` inserts. The generator takes the
  columns and the indexes from it.
- `initdb.bki` has the rows of each catalog after `initdb` has finished. The
  generator takes the rows from it.

The two differ because `initdb` runs SQL after the bootstrap. That SQL makes
the rows of `pg_class` and `pg_attribute` for most catalogs, creates the
system views, `information_schema` and PL/pgSQL, grants privileges, adds
comments and imports the collations of the operating system and of ICU. An
object that this SQL creates gets its oid from a counter, so no file of the
PostgreSQL source tree has that oid.

## Provenance

- Source: https://github.com/postgres/postgres
- The tag and the commit are in `VERSION`. They are the release that
  `postgres/conformance/upstream` takes its regression tests from.
- License: `licenses/postgres-license.md`

`postgres.bki` is not a file of the PostgreSQL source tree. PostgreSQL's
build writes it with `src/backend/catalog/genbki.pl` from the catalog data
files in `src/include/catalog/` (`pg_type.dat`, `pg_proc.dat` and the
others) and the headers beside them. Those data files name the rows they
refer to, such as `castfunc => 'int2(int8)'`, and leave out defaults, array
types and some oids. `genbki.pl` resolves all of that, so `postgres.bki`
has one line per row with every reference as an oid.

`system_functions.sql` is a file of the PostgreSQL source tree, copied
verbatim. `genbki.pl` does not read it, and `initdb` runs it after it loads
`postgres.bki`. It gives the argument defaults of the built-in functions,
which `postgres.bki` leaves out, and the generator sets `pronargdefaults` and
`proargdefaults` in `pg_proc` from it.

`pin_oids.h` is not a file of PostgreSQL. It has four `#define` lines of
PostgreSQL, which `../update.sh` copies as they are: `FirstGenbkiObjectId`,
`FirstUnpinnedObjectId` and `FirstNormalObjectId` from
`src/include/access/transam.h`, and `PG_PUBLIC_NAMESPACE` from
`pg_namespace_d.h`, which `genbki.pl` writes beside `postgres.bki`. They are
the oids of the rule that says which objects are pinned. The rule itself is
`IsPinnedObject` of `src/backend/catalog/catalog.c`, written again in
`../src/pinned.rs`. The generator stops when a row of `pg_depend` in
`initdb.bki` names a pinned object, which PostgreSQL never records, so a
release that changes the rule does not pass without a change to that file.

`../update.sh` produces `postgres.bki` by downloading the catalog files of a tag
and running PostgreSQL's own `genbki.pl` on them. The result is copied here
verbatim. Do not edit these files.

`initdb.bki` is not a file of PostgreSQL either. `../update.sh` runs `initdb`
of the release in a container of the `postgres` Docker image, and
`../initdb-rows.sql` writes the rows of each catalog of the new cluster in
the `insert` syntax of `postgres.bki`. `VERSION` has the digest of the image.
Do not edit the file.

Some rows depend on the image and not only on the release:

- The cluster has the encoding UTF8 and the locale `en_US.utf8`, which the
  rows of `pg_database` show.
- `pg_collation` has the collations of the operating system and of the ICU
  library of the image, with their versions.
- The oids of the objects that `initdb` creates after it imports the
  collations depend on the number of collations. `information_schema` is
  one of them.

Some columns hold expression trees of PostgreSQL as text, such as
`prosqlbody` of `pg_proc`, `adbin` of `pg_attrdef`, `conbin` of
`pg_constraint`, `indexprs` of `pg_index` and `typdefaultbin` of `pg_type`.
Nothing reads them, and code that shows these columns to a user must not
show the trees as if they were SQL.

Two runs with the same image give the same file. The file leaves out
`pg_statistic` and `pg_rewrite`. The generator says why in `ROWS_LEFT_OUT`.

## Updating to another release

```bash
postgres/catalog/update.sh REL_18_4
```

This replaces `postgres.bki`, `system_functions.sql`, `pin_oids.h`,
`initdb.bki` and `VERSION`, and generates `src/generated.rs` again. It needs Docker for
`initdb.bki`. The generator stops with an error when a new file has a column
type or a quoting form that it does not know.

To generate `src/generated.rs` again without new upstream files, after a
change to the generator:

```bash
cargo run -p turso_pg_catalog_gen
```
