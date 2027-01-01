Turso
=====

Please visit our GitHub for more information:

* https://github.com/tursodatabase/turso

Dependencies
============

This project depends on rustls, rustls-native-certs, and tokio-rustls, distributed by the rustls project:

* License: licenses/bindings/rust/rustls-mit-license.md (MIT License)
* License: licenses/bindings/rust/rustls-native-certs-mit-license.md (MIT License)
* License: licenses/bindings/rust/tokio-rustls-mit-license.md (MIT License)
* Homepage: https://github.com/rustls/rustls
* Homepage: https://github.com/rustls/rustls-native-certs
* Homepage: https://github.com/rustls/tokio-rustls

This project depends on smallvec, distributed by the Servo Project Developers:

* License: licenses/bindings/rust/smallvec-mit-license.md (MIT License)
* Homepage: https://github.com/servo/rust-smallvec

This project depends on compact_str, distributed by Parker Timmerman:

* License: licenses/ast/compact_str-mit-license.md (MIT License)
* Homepage: https://github.com/ParkMyCar/compact_str

This project depends on rustls-platform-verifier, distributed by the rustls project:

* License: licenses/serverless/rust/rustls-platform-verifier-mit-license.md (MIT License)
* Homepage: https://github.com/rustls/rustls-platform-verifier

This product depends on Error Prone, distributed by the Error Prone project:

* License: licenses/bindings/java/assertj-license.md (Apache License v2.0)
* Homepage: https://github.com/google/error-prone

This product depends on AssertJ, distributed by the AssertJ authors:

* License: licenses/bindings/java/errorprone-license.md (Apache License v2.0)
* Homepage: https://joel-costigliola.github.io/assertj/

This product depends on logback, distributed by the logback authors:

* License: licenses/bindings/java/logback-license.md (Apache License v2.0)
* Homepage: https://github.com/qos-ch/logback?tab=License-1-ov-file

This product depends on spotless, distributed by the diffplug authors:

* License: licenses/bindings/java/spotless-license.md (Apache License v2.0)
* Homepage: https://github.com/diffplug/spotless


This project depends on ipnetwork, distributed by the ipnetwork project:

* License: licenses/extensions/ipnetwork-apache-license.md (Apache License v2.0)
* License: licenses/extensions/ipnetwork-mit-license.md (MIT License)
* Homepage: https://github.com/achanda/ipnetwork

This project depends on libm, distributed by the rust-lang project:

* License: licenses/extensions/libm-apache-license.md (Apache License v2.0)
* License: licenses/extensions/libm-mit-license.md (MIT License)
* Homepage: https://github.com/rust-lang/libm

This project depends on memchr, distributed by Andrew Gallant:

* License: licenses/core/memchr-mit-license.md (MIT License)
* Homepage: https://github.com/BurntSushi/memchr

This project includes a vendored copy of crossbeam-skiplist (in `core/skiplist`), distributed by the Crossbeam project developers:

* License: licenses/core/crossbeam-skiplist-apache-license.md (Apache License v2.0)
* License: licenses/core/crossbeam-skiplist-mit-license.md (MIT License)
* Homepage: https://github.com/crossbeam-rs/crossbeam

This project depends on anodized, distributed by the Anodized Project Contributors:

* License: licenses/core/anodized-apache-license.md (Apache License v2.0)
* License: licenses/core/anodized-mit-license.md (MIT License)
* Homepage: https://github.com/anodized-rs/anodized

This project depends on pastey, distributed by the pastey authors:

* License: licenses/core/pastey-apache-license.md (Apache License v2.0)
* License: licenses/core/pastey-mit-license.md (MIT License)
* Homepage: https://github.com/AS1100K/pastey

This project depends on tantivy-common, distributed by the Tantivy project authors:

* License: licenses/core/tantivy-common-mit-license.md (MIT License)
* Homepage: https://github.com/quickwit-oss/tantivy

This project depends on windows-sys, distributed by the Microsoft:

* License: licenses/core/windows-apache.license.md (Apache License v2.0)
* License: licenses/core/windows-mit-license.md (MIT License)
* Homepage: https://github.com/microsoft/windows-rs

The sdk-kit build script depends on find-msvc-tools, distributed by the rust-lang project:

* License: licenses/sdk-kit/find-msvc-tools-apache-license.md (Apache License v2.0)
* License: licenses/sdk-kit/find-msvc-tools-mit-license.md (MIT License)
* Homepage: https://github.com/rust-lang/cc-rs

This project depends on SQLAlchemy, distributed by the SQLAlchemy authors:

* License: licenses/bindings/python/sqlalchemy-mit-license.md (MIT License)
* Homepage: https://github.com/sqlalchemy/sqlalchemy

The FTS benchmark depends on pprof, distributed by the TiKV project:

* License: licenses/perf/pprof-apache-license.md (Apache License v2.0)
* Homepage: https://github.com/tikv/pprof-rs

The FTS profiler depends on spin, distributed by the spin-rs authors:

* License: licenses/perf/spin-mit-license.md (MIT License)
* Homepage: https://github.com/mvdnes/spin-rs

The PostgreSQL frontend contains Rust translated from PostgreSQL 18.6 in
postgres/frontend/resolve/, the rules that choose a function from the types of
its arguments:

* License: licenses/postgres-license.md (PostgreSQL License)
* Homepage: https://www.postgresql.org

The column statistics of ANALYZE in core/column_stats.rs contain Rust
translated from PostgreSQL: the rules for the most common values and the
histogram (src/backend/commands/analyze.c), the reservoir sample
(src/backend/utils/misc/sampling.c), the random number generator
(src/common/pg_prng.c) and the HyperLogLog sketch
(src/backend/lib/hyperloglog.c). The sketch of PostgreSQL is based on the
implementation of Hideaki Ohno:

* License: licenses/postgres-license.md (PostgreSQL License)
* License: licenses/core/hyperloglog-mit-license.md (MIT License)
* Homepage: https://www.postgresql.org

The PostgreSQL frontend depends on Chumsky, distributed by the Chumsky authors:

* License: licenses/chumsky-mit-license.md (MIT License)
* Homepage: https://codeberg.org/zesterer/chumsky

The generator of the PostgreSQL catalog tables uses prettyplease, distributed
by David Tolnay:

* License: licenses/prettyplease-mit-license.md (MIT License)
* Homepage: https://github.com/dtolnay/prettyplease

The PostgreSQL dump fuzzer uses Hegel, distributed by Antithesis, LLC:

* License: licenses/testing/hegeltest-mit-license.md (MIT License)
* Homepage: https://github.com/hegeldev/hegel-rust

The PostgreSQL dump fuzzer uses comfy-table, distributed by its authors:

* License: licenses/testing/comfy-table-mit-license.md (MIT License)
* Homepage: https://github.com/nukesor/comfy-table

postgres/catalog/upstream/postgres.bki is the file that PostgreSQL's genbki.pl
generates from the catalog data files of the PostgreSQL source tree.
postgres/catalog/upstream/initdb.bki has the rows of the system catalogs of a
cluster that PostgreSQL's initdb made. postgres/catalog/src/generated.rs is
generated from those two files:

* License: licenses/postgres-license.md (PostgreSQL License)
* Homepage: https://www.postgresql.org/

postgres/tz/upstream/tzdata.zi is copied from the src/timezone/data directory
of the PostgreSQL source tree. It is the time zone database of the IANA, which
is in the public domain. postgres/tz/zones.bin is built from it:

* License: licenses/postgres-license.md (PostgreSQL License)
* Homepage: https://www.postgresql.org/

The numeric type in core/numeric/decimal.rs and core/numeric/decimal/ is a
port to Rust of parts of src/backend/utils/adt/numeric.c of PostgreSQL:

* License: licenses/postgres-license.md (PostgreSQL License)
* Homepage: https://www.postgresql.org/

The PostgreSQL frontend vendors the default bool, integer, float, and bytea
text-formatting routines from pgwire 0.36.3 in
postgres/frontend/text/pgwire_text.rs, with local buffer and API adaptations:

* License: licenses/pgwire-mit-license.md (MIT License)
* Homepage: https://github.com/sunng87/pgwire

postgres/parser/pg_query is a copy of pg_query, distributed by pganalyze, from our
fork tursodatabase/pg_query.rs. It contains libpg_query, distributed by pganalyze,
which contains parts of the source code of PostgreSQL 18.7. libpg_query contains
upb with utf8_range, distributed by Google, and xxHash, distributed by Yann
Collet. postgres/parser/pg_query/VENDORED.md lists the changes to these files:

* License: licenses/pg_query-mit-license.md (MIT License)
* License: licenses/libpg_query-bsd-license.md (BSD 3-Clause License)
* License: licenses/postgres-license.md (PostgreSQL License)
* License: licenses/upb-bsd-license.md (BSD 3-Clause License)
* License: licenses/utf8_range-mit-license.md (MIT License)
* License: licenses/xxhash-bsd-license.md (BSD 2-Clause License)
* Homepage: https://github.com/pganalyze/pg_query.rs
* Homepage: https://github.com/pganalyze/libpg_query
* Homepage: https://github.com/protocolbuffers/protobuf
* Homepage: https://github.com/Cyan4973/xxHash

The PostgreSQL frontend depends on hex, distributed by its authors:

* License: licenses/hex-mit-license.md (MIT License)
* Homepage: https://github.com/KokaKiwi/rust-hex

The PostgreSQL frontend depends on Ryū, distributed by its authors:

* License: licenses/ryu-boost-license.md (Boost Software License 1.0)
* Homepage: https://github.com/dtolnay/ryu

The PostgreSQL frontend depends on postgres-types, distributed by the rust-postgres project:

* License: licenses/postgres-types-mit-license.md (MIT License)
* Homepage: https://github.com/sfackler/rust-postgres
