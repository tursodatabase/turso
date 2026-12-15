# Vendored pg_query

This directory is a copy of the Rust crate pg_query 18.1.0 and of the C library
libpg_query that it contains. The PostgreSQL frontend uses pg_query to parse SQL
and PL/pgSQL. The copy is here for two reasons:

- crates.io has no release of pg_query with `parse_plpgsql_protobuf`, which gives
  the parse tree of a PL/pgSQL function as Protobuf messages.
- The grammar of libpg_query must accept the same SQL as the grammar of
  PostgreSQL. The patches of libpg_query that accept more SQL are removed here.

The crate is not published (`publish = false`), and it is not a member of the
workspace. Thus `cargo clippy --workspace`, `cargo fmt` and `cargo test
--workspace` do not check it.

## Sources

| Files | Source |
| --- | --- |
| `Cargo.toml`, `build.rs`, `src/`, `README.md`, `LICENSE`, `rustfmt.toml` | [tursodatabase/pg_query.rs](https://github.com/tursodatabase/pg_query.rs) at commit `aeb4756c306ac644df0852dcdaf76ad41ead9b97`. This fork of pganalyze/pg_query.rs adds `parse_plpgsql_protobuf`. |
| `libpg_query/` | [pganalyze/libpg_query](https://github.com/pganalyze/libpg_query) at commit `c55d8c6b46520f360c8af3d134585428fb0a5434` (branch `18-latest`), with the sources of PostgreSQL 18.7. |

The PostgreSQL version is the version in `postgres/version`. A test in
`postgres/parser` fails when the two versions are different.

## Changes from the sources

- `Cargo.toml`: `publish = false`. The tests and the benchmarks of pg_query are
  not copied, so their targets and dev-dependencies are removed.
- `build.rs`: it writes `src/protobuf.rs` again only when the environment
  variable `REGENERATE_PROTOBUF` is set. In pg_query, it also does this each
  time `protoc` is installed. `src/protobuf.rs` is in git here, so a build must
  not change it.
- `libpg_query/Makefile`: PostgreSQL 18.7 instead of 18.6, and the patch list
  below.
- The patches of libpg_query that are not applied:
  - `01_parser_additional_param_ref_support`: it accepts a parameter in more
    places, for example `SELECT DATE $1`.
  - `09_allow_param_junk`: it accepts junk after a parameter, for example
    `SELECT $1abc`.

  PostgreSQL refuses these statements with a syntax error, and tursopg must
  give the same error. libpg_query adds patch 01 to parse normalized queries,
  in which a parameter replaces each constant. tursopg does not parse such
  queries.
- `16_notify_payload_param` is replaced by
  `libpg_query/patches/16_notify_payload_param_node.patch`. The patch of
  libpg_query accepts `NOTIFY ch, $1`, but PostgreSQL refuses it with a syntax
  error. The new patch keeps only the field `payload_param` of `NotifyStmt`.
  Thus the Protobuf schema and `src/protobuf.rs` keep this field, but the
  grammar never sets it.
- `libpg_query/protobuf/pg_query.upb.h`: PostgreSQL 18.7 adds the value
  `WCO_VIEW_CONFLICT_CHECK` to `WCOKind`. The value is added to this file by
  hand, because the generator of this file needs protoc 36.2 with the upb
  plugin. The value is in `pg_query.proto` and in `src/protobuf.rs` too. To
  write `src/protobuf.rs` again from `pg_query.proto`, build the crate with
  `protoc` installed and `REGENERATE_PROTOBUF=1`.
- `libpg_query/src/postgres/src_backend_utils_mmgr_slab.c`: in `SlabStats`, two
  products of 32-bit values are computed as `Size`, with a cast of one factor.
  Without the cast, a product can overflow before it becomes a `Size`, and
  CodeQL reports it (`cpp/integer-multiplication-cast-to-long`). Make this
  change again when you make the files again.
- `libpg_query/src/postgres/src_pl_plpgsql_src_pl_funcs.c`: the walker of
  PL/pgSQL statements checks the stack depth, and `free_stmt` does not walk
  the statement tree. PostgreSQL does not check the stack depth there, because
  a backend has a large stack. libpg_query runs on the threads of its host
  program: in tursopg, a body with 3000 nested blocks overflowed a 2 MiB stack.
  `free_expr` does nothing in libpg_query, so the walk of `free_stmt` freed
  nothing. It runs outside of `PG_TRY`, where the error of the check cannot be
  caught. Make this change again when you make the files again.

## How to make the files of `libpg_query/` again

1. Clone pganalyze/libpg_query and check out the commit above.
2. Copy `libpg_query/Makefile` and `libpg_query/patches/` from this directory
   into the clone.
3. In the clone, run `make extract_source`. This downloads PostgreSQL from
   ftp.postgresql.org, applies the patches, runs Bison and flex, and copies the
   sources that libpg_query needs into `src/postgres/`.
4. Copy `src/`, `pg_query.h`, `pg_query_scan_tokens.h` and
   `protobuf/pg_query.proto` from the clone into `libpg_query/`.

libpg_query does step 3 on macOS. On Linux, step 3 needs these changes:

- Set `LIBCLANG` in the Makefile to the path of `libclang.so`.
- In `scripts/extract_source.rb`, replace the include path that `xcrun` gives
  with `/usr/include`.
- Install the Ruby gem `ffi-clang` version 0.14.0. Later versions changed the
  arguments of `Index.new`.

A Linux run gives other contents for some files than a macOS run: the files
that depend on the platform, such as `pg_config.h`, and the output of Bison and
flex. The files here keep the macOS contents of libpg_query, and add only the
changes of this copy. They were made on Linux as follows:

1. Do step 3 two times: one time with the Makefile of libpg_query (PostgreSQL
   18.6), and one time with the Makefile of this directory.
2. Start from the `src/` directory of libpg_query at the commit above.
3. For each file that is different between the two runs, apply the difference
   to the file of libpg_query with `git merge-file`.
4. Take `src/postgres/src_backend_parser_gram.c` and
   `src/postgres/include/gram.h` from the second run, because the grammar
   changed and the output of two Bison versions cannot be merged. Bison 3.8.2
   made these files. PostgreSQL supports this Bison version.

Do not take `src/postgres/src_backend_parser_scan.c` from a Linux run: merge it
as in step 3. `src/pg_query_scan.c` has a copy of the scanner state of flex,
and reads the length of the token from it. In this copy, the length is a
`size_t`, as in the flex that libpg_query uses. flex 2.6.4 on Linux makes the
length an `int`, so with its scanner `pg_query::scan` gives incorrect token
ends.
