# Turso Postgres Compatibility Reference

This document tracks PostgreSQL feature compatibility for the Turso Postgres
frontend. The feature list is based on the official
[PostgreSQL feature matrix](https://www.postgresql.org/about/featurematrix/),
with additional rows for baseline features the matrix does not enumerate.

Status legend:

| Status | Meaning |
|--------|---------|
| ✅ Supported | Feature works and is covered by tests |
| 🟡 Partial | Feature works with limitations (see notes) |
| ❌ Not supported | Feature is not implemented |

## PostgreSQL version

The reference version is PostgreSQL 18.7. The PostgreSQL conformance tests, the
SQLSTATE fuzzer and the `pg_dump` differential fuzzer compare Turso against a
PostgreSQL 18.7 server, and CI uses PostgreSQL 18 clients. The version is set in
`postgres/version`. It names a minor release, because a minor release can change
behavior that the tests check. Behavior that differs between PostgreSQL versions
follows PostgreSQL 18.7, and a newer release is supported only after the version
there is changed and the tests pass against it.

## Architecture

The frontend parses SQL with `pg_query` (libpg_query, the real PostgreSQL
grammar), so virtually all PostgreSQL *syntax* is accepted at parse time.
Support is decided by the translator (`postgres/parser/translator.rs`), which
converts the PostgreSQL AST into Turso's native AST, and by what the Turso
engine can execute. Components:

- `postgres/parser` — parse + translate PostgreSQL SQL to Turso AST
- `postgres/frontend` — pg_catalog emulation, COPY, schemas, session handling
- `postgres/server` — PostgreSQL wire protocol (v3) server, built on `pgwire`
- `postgres/cli` — `tursopg`, a psql-like REPL that can also host the server

Because the parser accepts the full PostgreSQL grammar, a clause the
translator does not implement must be rejected explicitly, or its meaning is
silently dropped. The translator fails closed: unimplemented clauses produce
a "... is not supported" error rather than running with different semantics.
The few remaining cases that are accepted without their full meaning are
called out as "silently ignored" in the notes of the tables below.

ATTACH and DETACH are statements of the SQLite frontend. PostgreSQL has no
such statements: its schemas are in one database. A PostgreSQL connection
rejects them with SQLSTATE 0A000, in SQL and in the connection API, also when
the experimental attach option is on.

## Core SQL baseline

Basics not enumerated by the official feature matrix.

| Feature | Status | Notes |
|---------|--------|-------|
| SELECT (projections, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET) | ✅ Supported | |
| JOINs (INNER, LEFT, RIGHT, FULL, CROSS, NATURAL, USING) | ✅ Supported | |
| UNION / UNION ALL / INTERSECT / EXCEPT | 🟡 Partial | Including ORDER BY/LIMIT on compounds; INTERSECT ALL / EXCEPT ALL, a set operation nested on the right (`A UNION B INTERSECT C`, `A EXCEPT (B UNION C)`) and ORDER BY/LIMIT/WITH on a parenthesized branch are rejected |
| Subqueries (FROM, IN, EXISTS, scalar) | ✅ Supported | `= ANY(array)` and `<> ALL(array)` work, including bound text-array parameters; a string literal as the array is read as the array of the type of the value (`date_column = ANY('{2020-01-01}')`), when the type has arrays: for numeric and bpchar, which have none, the literal is read as text (bpchar) or the call fails with 0A000 (numeric); other ANY/ALL array operators are rejected; `ALL`/row comparison subqueries error; an EXISTS subquery may select no columns (`EXISTS (SELECT FROM t)`), but a SELECT with no columns anywhere else is rejected |
| INSERT (column lists, multi-row VALUES, DEFAULT, DEFAULT VALUES, INSERT ... SELECT) | ✅ Supported | Without a column list, `INSERT ... SELECT *` must give a value for every column that is not generated; duplicate target columns, array-element/field targets, OVERRIDING USER VALUE and ON CONFLICT with DEFAULT VALUES are rejected |
| UPDATE (incl. FROM clause) | ✅ Supported | Multi-column `SET (a,b) = (...)` not supported; duplicate assignments and array-element/field targets rejected |
| DELETE | 🟡 Partial | `USING` clause rejected |
| CREATE TABLE | ✅ Supported | PK, NOT NULL, UNIQUE, DEFAULT, CHECK, FK (with ON DELETE/UPDATE actions); a foreign key or a CHECK without a name gets PostgreSQL's default name, such as `t_pid_fkey` or `t_s_check`, with a number when another constraint of the statement or of the schema has that name, as in PostgreSQL, except that the constraints of domains do not count; the default name of a PRIMARY KEY or UNIQUE constraint, such as `t_pkey` or `t_s_key`, avoids the relations and the constraints of the schema in the same way, and the CHECK constraints of the statement; a foreign key with the name of a key of the same statement is rejected with 42710; the table keeps the name when it is renamed; a foreign key to a table or column that does not exist, a view, a sequence, an index, a system catalog, the same column twice, columns without a PRIMARY KEY or UNIQUE constraint, or a different number of columns than it has, is rejected as in PostgreSQL; a foreign key whose columns have types that PostgreSQL cannot compare with the types of the columns that it references, such as text and integer, is rejected with 42804 as in PostgreSQL; a foreign key that names the columns of a UNIQUE constraint in another order than the constraint is rejected (0A000); IF NOT EXISTS; tables are created STRICT; the index of a UNIQUE constraint keeps NULLs first, where PostgreSQL keeps them last, so on a nullable column `ORDER BY` with the default NULL order sorts instead of reading the index |
| CREATE TABLE AS / SELECT INTO | 🟡 Partial | Schema derived from the SELECT; a result column whose type converts values (timestamptz, timestamp, date, time, uuid, json, numeric, boolean, a comparison or other condition, inet, domains, now()), is rejected with 0A000 because the copy would be a plain column; a copy of a varchar(n), smallint or integer column keeps the values but not the length or range check; a column of a registered type that keeps its stored value (float4, float8, smallint, integer) is declared with the name of its type, so it is shown as that type and written as it is, but the new table is not STRICT, so a value written to it later is not rounded to single precision and an expression on it is typed as a plain REAL; WITH NO DATA supported (lowered to LIMIT 0, so errors in an overridden LIMIT go unreported); explicit column list rejected; INTO on the first leaf of a compound SELECT (legal in PG) rejected; TEMP, WITH (...), TABLESPACE, USING and ON COMMIT rejected; completes with `SELECT n` like PostgreSQL, though an IF NOT EXISTS skip tags `SELECT 0` instead of `CREATE TABLE AS` |
| ALTER TABLE | 🟡 Partial | ADD/DROP COLUMN, RENAME TABLE/COLUMN, OWNER TO, ENABLE/DISABLE ROW LEVEL SECURITY work (RENAME TABLE, like CREATE INDEX, needs CREATE on the schema); one subcommand per statement; ALTER COLUMN TYPE, IF [NOT] EXISTS (except for OWNER TO) and CASCADE rejected; SET/DROP DEFAULT, SET/DROP NOT NULL rejected. ADD CONSTRAINT works for UNIQUE, FOREIGN KEY and CHECK: it checks the rows of the table first and fails with 23505, 23503 or 23514 as PostgreSQL does, and a constraint without a name gets PostgreSQL's default name, such as `t_s_key`, `t_pid_fkey` or `t_s_check`. The rows are checked against a new foreign key also when foreign key checks are off for writes, as PostgreSQL always checks them; a foreign key to a table or columns that cannot be its key, or with key columns of types that PostgreSQL cannot compare (42804), is rejected as in CREATE TABLE; a UNIQUE constraint on a jsonb column is rejected with 42601, as CREATE INDEX does. ADD PRIMARY KEY, EXCLUDE, NOT NULL, NOT VALID, USING INDEX, a UNIQUE constraint on the columns of another UNIQUE or PRIMARY KEY constraint of the table, and a foreign key that names the columns of a UNIQUE constraint in another order are rejected with 0A000; DROP CONSTRAINT is rejected |
| ALTER TABLE/VIEW/MATERIALIZED VIEW/SEQUENCE/INDEX ... OWNER TO | 🟡 Partial | Changes the stored owner, which may then alter and drop the relation; a table's indexes and serial sequences move with it, ALTER INDEX changes nothing, and a serial column's sequence refuses its own OWNER TO (0A000); superuser-only for now, so an owner cannot transfer ownership |
| CREATE INDEX | ✅ Supported | UNIQUE, multi-column, partial (WHERE), expression indexes, IF NOT EXISTS; NULLS FIRST/LAST, and without it NULLs are last for ASC and first for DESC, as in PostgreSQL; an index that an earlier version created without NULLS FIRST/LAST keeps NULLs first for ASC and last for DESC until it is dropped and created again. An omitted name avoids every relation name in the table's schema, including constraint indexes. An index expression or a WHERE clause that uses `->` or `->>` fails with `0A000`. DROP INDEX of the unique index that a foreign key depends on (`pg_constraint.conindid`: the oldest unique index on the referenced columns, in any order) is refused with 2BP01, with the foreign keys in DETAIL. A foreign key is checked only with a unique index that has the referenced columns in the order of the key, so DROP INDEX of the last such index is refused with 0A000, where PostgreSQL drops it when the key depends on another index |
| CREATE VIEW | ❌ Not supported | Every form is rejected with 0A000 and the hint to write the query out where the view would be used; `gaps/` has a gap test for each case that depends on a view |
| COMMENT ON | 🟡 Partial | Stored in `pg_description` for tables, views, materialized views, indexes, sequences, table columns, schemas and functions. Any other kind of object, a column of a view, a catalog relation such as `pg_class`, the index of a PRIMARY KEY or UNIQUE constraint, and any built-in object other than the schema `public`, such as the schema `pg_catalog` or `information_schema` or the function `lower(text)`, is rejected with 0A000. The comment of the schema `public` can be replaced and removed |
| CREATE SCHEMA / DROP SCHEMA | ✅ Supported | A schema is stored in the main database under an id; its objects are stored under names that start with `__turso_ns<id>_`, which no user object may be named; an object qualified with `main` or `temp` is an error, since PostgreSQL has no such schemas; a new database has `public`, which is dropped like any other schema: once dropped it stays dropped until CREATE SCHEMA public, which gives the schema a new oid, as in PostgreSQL; DROP SCHEMA of `pg_catalog` or `pg_toast` is refused with 2BP01, as in PostgreSQL, and DROP SCHEMA information_schema is rejected with 0A000, where PostgreSQL drops it; DROP ... CASCADE; AUTHORIZATION rejected; CREATE TABLE without a schema creates the table in the first schema of `search_path` that exists; DROP SCHEMA is refused with 2BP01 while the schema has an enum type or a domain, and CASCADE drops them after its tables, each domain before the type it is based on; CASCADE is rejected with 0A000 when a column or a type of another schema uses a type of the schema, where PostgreSQL drops that column or type (`gaps/ddl-catalog.sqltest`); DROP SCHEMA ... CASCADE is rejected when a table in another schema has a foreign key to a table of the schema, since a foreign key cannot be dropped; CREATE SCHEMA can contain CREATE TABLE, INDEX and SEQUENCE statements, which create their objects in the new schema, but not inside a transaction block. Databases with schemas in `turso-postgres-schema-*.db` files from earlier versions are not supported; their schemas must be recreated. A database made by an earlier version, whose tables are in no schema, is refused when a session connects. |
| ALTER SEQUENCE | 🟡 Partial | OWNED BY { table.column \| NONE } works, which is how a serial column's sequence belongs to its table; the other options are rejected |
| CREATE SEQUENCE / nextval / currval / setval | ✅ Supported | START, INCREMENT, MIN/MAXVALUE, CYCLE; AS smallint/integer/bigint bounds the range; CACHE 1 accepted, a larger CACHE rejected (Turso does not cache sequence values); OWNED BY a column, TEMP and other options rejected; pg_sequences view; pg_sequence has the row of each sequence of every schema (its type, parameters and cache 1); pg_class lists the sequences of every schema with relkind S; a sequence can be read in `FROM` as the row `(last_value, log_cnt, is_called)` that `pg_dump` reads, and `log_cnt` is always 0; a column default that calls `nextval` prints the sequence as `nextval('name'::regclass)` and depends on it in pg_depend, which decides where `pg_dump` writes the default; AS smallint, integer and bigint set the bounds, and the type is kept in pg_sequence, so pg_sequences shows it and pg_dump writes `AS`; the sequence of a serial or identity column has the type of the column; an UPDATE or DELETE refuses a sequence in its FROM or USING list with 42809 as PostgreSQL does, but a sequence that a subquery or a CTE names runs where PostgreSQL also refuses it; a sequence named without a schema is looked up through `search_path`, and a column default, CHECK constraint, view or policy binds it to the schema it is in when the table, column, view or policy is created; a serial column's sequence is created in the table's schema |
| Identity columns (GENERATED ALWAYS / BY DEFAULT AS IDENTITY) | ✅ Supported | smallint, integer and bigint columns; the column is NOT NULL and gets its values from a sequence named `<table>_<column>_seq`, which takes the options of CREATE SEQUENCE (START WITH, INCREMENT BY, MINVALUE, MAXVALUE, CYCLE) and is bounded by the range of the column type; GENERATED ALWAYS rejects a value other than DEFAULT in INSERT, UPDATE and ON CONFLICT DO UPDATE with SQLSTATE 428C9, while COPY FROM and INSERT ... OVERRIDING SYSTEM VALUE write the values they are given; another column type (22023) and a DEFAULT on an identity column (42601) are rejected; OVERRIDING USER VALUE is rejected; ALTER SEQUENCE ... OWNED BY on its sequence is rejected (0A000) |
| CREATE DOMAIN | ✅ Supported | Base type + DEFAULT, NOT NULL, CHECK constraints enforced; array base types, type modifiers and non-binary COLLATE rejected; A domain belongs to a schema like an enum type, and a pseudo-type is not a valid base type (42804). A CAST to a domain and a value written to a column of a domain are converted as a cast to the type the domain is based on, and then checked by the domain, as in PostgreSQL: a timestamp written to a domain over date stores its date, and a bigint fails with 42804. DROP TYPE drops a domain, as in PostgreSQL; DROP TYPE and DROP DOMAIN on an array type such as `d[]` or with a type modifier such as `d(5)` are rejected (0A000) |
| CREATE TYPE ... AS ENUM | ✅ Supported | A column stores an id for each label, so values sort and compare in the order the labels were declared, in ORDER BY, comparisons, min, max, GROUP BY, DISTINCT, joins and indexes. Values validated on write. Other CREATE TYPE forms unsupported. A type belongs to a schema. `CREATE TYPE s.t` works, a type made without a schema goes in the first schema of `search_path`, and two schemas can have a type of the same name. A name without a schema is looked up in pg_catalog and then in the schemas of `search_path`. A user type may not be named with the prefix `__turso_ns`. Type names are not case sensitive when quoted: `"Color"` and `color` are one type |
| ALTER TYPE ... ADD VALUE, RENAME VALUE | 🟡 Partial | ADD VALUE [IF NOT EXISTS] ... [BEFORE \| AFTER ...] and RENAME VALUE change the labels without rewriting rows; indexes stay in order. ADD VALUE fails inside a transaction block with 25001, where PostgreSQL 12 and later accept it and fail with 55P04 when the new label is used before the commit. RENAME VALUE is refused with 0A000 when a default, CHECK constraint, view, trigger or index WHERE clause names the label, when an expression index or a generated column is on a table that has a column of the type or casts to it, when the default or a CHECK constraint of an array column of the type names the label, and for the empty label. ALTER TYPE ADD VALUE BEFORE or AFTER an empty label is refused with 0A000. Other ALTER TYPE forms are unsupported |
| `pg_enum` | 🟡 Partial | One row for each label, in a stored table of the database. `enumsortorder` is the position of the label, where PostgreSQL gives a label that is added in the middle a fraction. The oid of a label is its key and the id that a column stores for it: the next rowid of the table when the label is created, so it never changes and a rolled back statement does not give its oid again. The oids of labels and the oids of relations come from different tables, so a label and a relation can have one oid. `enum_range`, `enum_first` and `enum_last` do not exist |
| DROP TABLE / DROP COLUMN / DROP SEQUENCE and sequences | 🟡 Partial | DROP TABLE drops the sequences the table owns and DROP COLUMN drops the sequences the column owns (a serial column, or `ALTER SEQUENCE ... OWNED BY table.column`); each of them, and DROP SEQUENCE, is refused with 2BP01 when a column default, CHECK constraint, view, trigger or policy that is not dropped with it still calls the sequence. An object of a table that the same DROP TABLE drops does not count, so `DROP TABLE p, q` drops both tables when a default of `q` calls the sequence of `p`, in either order and also when each table calls the sequence of the other. DROP COLUMN of a column in the parent key of a foreign key is refused with 2BP01, with the foreign keys in DETAIL. DROP SCHEMA ... CASCADE is rejected when an object of another schema uses a sequence of the schema, where PostgreSQL drops that object |
| DROP TABLE / DROP VIEW [, ...] [CASCADE] | 🟡 Partial | A database cannot get a view from tursopg, so there is no view to refuse the drop or to drop with CASCADE. Without CASCADE, refused with 2BP01 when another table has a foreign key referencing the table, with the foreign keys in DETAIL and PostgreSQL's HINT. Several relations can be named; a foreign key between two of them, also in a cycle, does not stop the drop; all are dropped or none. When other objects depend on more than one of the named tables, DETAIL lists only the dependents of the first table that is refused, where PostgreSQL lists the dependents of all of them. As in PostgreSQL, DROP TABLE runs no foreign key action on the rows of the table, so a foreign key of the table on itself does not stop it, even with RESTRICT. No NOTICE names what CASCADE dropped. CASCADE is rejected with 0A000 when an object that is not a view depends on what it drops, such as a foreign key of a table that stays or a column default that calls a sequence of the table, where PostgreSQL drops that object |
| TRUNCATE | 🟡 Partial | Lowered to DELETE; several tables can be named, and a foreign key between two of them, also in a cycle, does not stop the truncate (all or none); as in PostgreSQL, it runs no foreign key action, so a foreign key of the table on itself does not stop it, even with RESTRICT; CASCADE and RESTART IDENTITY rejected; TRUNCATE of a table that another table outside the statement references with a foreign key is rejected with 0A000, as in PostgreSQL |
| BEGIN / COMMIT / ROLLBACK | ✅ Supported | Every transaction is snapshot isolation, i.e. REPEATABLE READ; `ISOLATION LEVEL REPEATABLE READ` is accepted, every other level, DEFERRABLE and AND CHAIN are rejected. READ ONLY and READ WRITE are enforced, on BEGIN and on SET TRANSACTION; switching a READ ONLY transaction to READ WRITE after its first query is rejected with SQLSTATE 25001 like PostgreSQL. A statement error aborts the transaction but keeps its savepoints, so ROLLBACK TO recovers it; a failed COMMIT rolls the transaction back and returns the connection to idle |
| LOCK TABLE | 🟡 Partial | ACCESS SHARE without NOWAIT is accepted as a no-op inside a transaction for pg_dump compatibility; table names are not checked, no locks are acquired, and no read snapshot is started; other modes are rejected |
| Casts (`expr::type`, CAST) | 🟡 Partial | Also `int4(x)`-style cast functions. Casts to and from int2, int4, int8, float4, float8, bool and text follow `pg_cast`, which lists them: a pair PostgreSQL has no cast for fails with 42846. The same holds for uuid, which has no row in `pg_cast` because its casts go through text: text to uuid is an explicit cast that reads the text as `uuid_in` does, and fails with 22P02 when it is not a UUID, and uuid to text is an assignment cast. A value written to a column by INSERT, UPDATE, ON CONFLICT DO UPDATE, a default or a stored generated column is converted to the column type as an assignment cast, and fails with 42804 when PostgreSQL has no assignment cast. CREATE TABLE and ALTER TABLE ADD COLUMN refuse a column default with no assignment cast to the column type, with 42804 and PostgreSQL's message, which names a real or numeric column as double precision. ADD COLUMN writes a default of another type, converted, into the rows that exist. A value is converted before NOT NULL is checked. Floats round to an integer half to even. A numeric literal and a numeric with a type modifier round half away from zero, as in PostgreSQL. A numeric, with or without a type modifier, rounds half away from zero when it is cast to an integer, and NaN and infinity fail with 0A000. The range of the target is checked. A float8 cast or written to text is in PostgreSQL's form, such as `3` and `1e+20`. regclass casts from text by looking the name up as PostgreSQL does (schema, search path, quoting, digits as an oid) and to text by printing the name, with `42P01` for a relation that does not exist. It finds the relations that `pg_class` lists (tables, views, sequences and indexes under the name `pg_class` gives them, and the catalogs) and the other PostgreSQL catalog tables by their PostgreSQL oid. A catalog view that `pg_class` does not list does not exist here, so its name fails with `42P01`. A regclass column prints the name in a result and in COPY, as PostgreSQL does, and the binary format sends the oid; a binary regclass parameter is refused with 0A000. `regclass[]`, `regtype[]` and a column of another reg type are still integers, and so is a regclass or regtype that goes through an expression such as `min`, `max`, `CASE`, `||`, `concat`, `format` or an array constructor: the engine, not PostgreSQL's rules, gives the expression its type, so it can print the number where PostgreSQL prints the name (`||`, `concat`, `format`, arrays) or the name where PostgreSQL prints the oid (`min`, `max`). A regclass constant that a view, a default, a check, an index, a policy or a materialized view stores is read as the oid of its relation when the statement runs, as in PostgreSQL, so renaming the relation does not break it and a name with no relation fails the statement with `42P01`; a regtype constant is read as the oid of its type in the same way, and fails with `42704`. This covers a string constant cast to regclass or regtype and a string default of a regclass or regtype column, and not a name that reaches regclass another way, such as the argument of `nextval`. A constant that names the table the same statement creates keeps its name, because the table has no oid yet. The object keeps no dependency on the relation, so `DROP TABLE` of that relation is not refused, and the oid then prints as a number. For the same reason pg_dump does not order a table before the table that its default names, so such a dump may not restore. A domain over regclass does not read or print relation names yet: a string default or a text value of the domain fails, and its values print as numbers. A quoted schema name in a regclass matches without regard to case. regtype casts from text by reading a type name as a statement writes it (`int`, `character varying`, `public.t`, `int4[]`, `_int4`, quoting, digits as an oid) and to text by printing the name as `format_type` does, `-` for 0 and the number for an oid that no type has; a type modifier that the type takes is read and dropped, a modifier on a type that takes none fails with `42601`, and a name of no type fails with `42704`. It finds the built-in types that have a `pg_type` row, their arrays, and the enum and domain types of CREATE TYPE and CREATE DOMAIN, whose oid is the one `pg_type` shows: a hash of the name and the schema of the type, so two types can share one. The row type of a relation, the array of an enum or a domain, and a type with no `pg_type` row, such as timetz, fail with 0A000. A regtype column prints the name in a result and in COPY, and the binary format sends the oid, as for regclass; a binary regtype parameter is refused with 0A000. regtype takes the operators of oid, so it is compared with an oid, and with a regclass as oids. PostgreSQL has no `pg_cast` row for an array, and tursopg casts an array as it does. An array cast to an array casts each element with the cast between the element types, in the same context, and keeps the lower bound and the NULL elements; a type modifier of the target applies to each element, so `'{abcdef}'::text[]::varchar(3)[]` is `{abc}` and an assignment of a longer text fails with 22001. An array cast to text, varchar or bpchar in an explicit or an assignment cast is written as `array_out` writes it. A string cast to an array is explicit only, and is read as the input of the array. Any other cast with an array on one side fails with 42846, or with 42804 in an assignment, and so does a DEFAULT of the wrong array type in CREATE TABLE. Arrays of enums, domains and other types that `CASTS` does not list are cast by the engine, and a cast between arrays of different written dimensions, or of an ARRAY constructor to int2vector or oidvector, fails with 0A000. The casts of inet, cidr, the reg types other than regclass and regtype, and domains are not decided by `pg_cast` yet: the engine decides them by its own rules, which accept some casts PostgreSQL refuses (`types/cast-matrix.sqltest` has a gap test for each). A cast of another built-in type, such as point or xid, fails with 0A000. A cast to a name that PostgreSQL has no type for, such as `1::nosuchtype`, fails with 42704. The name of the type is looked up in `pg_catalog` and then in the schemas of the search path, and a cast to a type that is found there and that tursopg cannot cast to keeps 0A000: the row type of a table or a view, the array type `_name` of a row type or of a type that CREATE TYPE made, and a built-in type. An index on a bytea column serves `=` and a range with a literal or a cast to bytea, as an index on a uuid or date column does with a cast to its type. Bytea is a registered type: a text literal is read as bytea input, bytea casts to text as hex, and smallint, integer and bigint cast to and from bytea as their big-endian bytes (explicit casts, as in PostgreSQL 17 and later). A cast of an integer to bytea takes the width of its type, which tursopg knows for a column, a cast, an operator result and a literal that fits in 32 bits. For a literal that does not fit (`4294967296::bytea`) it fails with 0A000, and for the result of a function (`count(*)::bytea`) it fails too. Cast the integer first, as `count(*)::bigint::bytea`. Numeric is a registered type, with and without a type modifier. A decimal constant such as `1.50` is a numeric and keeps its digits. A float4 casts to it with 6 digits and a float8 with 15, and a numeric has no negative zero. `numeric[]` is refused with 0A000. Not covered: the `castfunc` of a `pg_cast` row that is not one of the six of bytea, which is 0; implicit casts in expressions (operator and function arguments, CASE, UNION). The casts between date, timestamp and timestamptz, and from and to text, follow `pg_cast`: date to timestamp and timestamptz and timestamp to timestamptz are implicit, the others assignment casts. A time reads text as `time_in` does, and a timestamp or timestamptz casts to it as an assignment cast, which gives NULL for an infinite one; an interval casts to it as an assignment cast, which keeps the part below one day, and it casts to an interval implicitly. Its casts to and from timetz are missing, because that type is. |
| Parameters (`$1`, `$2`, ...) | 🟡 Partial | Work through the extended wire protocol; text-format values only |
| Operators: `\|\|`, `%`, bitwise, LIKE/ILIKE [ESCAPE], SIMILAR TO [ESCAPE], `~`/`~*`/`!~`/`!~*`, IS [NOT] DISTINCT FROM, BETWEEN | ✅ Supported | BETWEEN SYMMETRIC is rejected. Regex operators lower to REGEXP; `~*`/`!~*` add the `(?i)` flag. SIMILAR TO converts its pattern to a regex the way `similar_to_escape()` does. LIKE is case-sensitive with `\` as the default escape; ILIKE is the operator `~~*`: the translator writes a call of `~~*`, the dialect checks its operands against `pg_operator` as it does for `~~`, and the function lowers both sides and matches like LIKE, with the spaces of a char(n) kept. LIKE and ILIKE in CREATE INDEX are the same operator as in a query, so a partial index with a LIKE predicate serves a query with the same LIKE. A LIKE with ESCAPE in an index fails with 0A000, and SIMILAR TO there needs a string-literal pattern and ESCAPE. The operators of arrays and `jsonb || x` are chosen from the rows of `pg_operator` that take the pseudo-types `anyarray`, `anycompatible` and `anycompatiblearray`: `text[] || varchar[]`, `text[] || text` and `text || text[]` work, `text[] || integer` and `integer[] = bigint[]` fail with 42883, and a string literal next to an array is read as an array literal, so `text[] || 'x'` fails as in PostgreSQL (with 23000 and not 22P02: see `gaps/array-concatenation.sqltest`); `jsonb || "char"` writes the jsonb as text, and `jsonb || jsonb` still concatenates the text (see `gaps/operators-functions.sqltest`). A comparison, an arithmetic or a bit operator, and `||` next to a bytea, fails with 42883 when `pg_operator` has no row for operands of these kinds of types: see `pg_operator` in the Backend section. A string literal next to a bytea is read as bytea, so `bytea_column || '\x01'` joins bytes, except in a generated column and a DEFAULT, which do not run through the binding pass that reads it: a comparison of a bytea with a bare string literal there fails with 0A000, so write `'...'::bytea`, and a CHECK with one fails at CREATE TABLE. A parameter with no declared type next to a bytea is bound as text and compares false: declare it bytea or write `$1::bytea`, and `bytea_column LIKE '\x61%'` matches bytes. `@>` and `<@` next to a bytea fail with 42883, but `&&` does not: the translator lowers `&&` to `array_overlap()` before the types are known, so `bytea && bytea` runs (`types/bytea.sqltest` has a gap test). LIKE is the operator `~~`: the dialect chooses `bytealike` for a bytea operand and `textlike` for every other, and the translator no longer turns a literal pattern into GLOB. A bytea LIKE with a literal pattern in an index predicate fails, since the predicate is compiled without the step that reads the pattern as bytea |
| Dollar-quoted strings, escape strings (`E'...'`), bit/hex string literals | ✅ Supported | |
| generate_series | ✅ Supported | In FROM and with joins; table aliases name the output column (`AS g` gives `g`), explicit column aliases take precedence (`AS g(x)` gives `x`), and without an alias the column is named `generate_series`; qualified and unqualified calls resolve even with an empty search_path |
| pg_catalog emulation | 🟡 Partial | See Backend section |
| SET / SHOW / RESET | 🟡 Partial | Only search_path and custom parameters such as `app.user_id` (`SET [LOCAL]`, `SET ... TO DEFAULT`, `SET ... FROM CURRENT`, `RESET`, `RESET ALL`, `SHOW`, `set_config`, `current_setting`). SET of a few parameters to the value Turso already behaves as (e.g. `statement_timeout = 0`, `DateStyle = ISO`, `extra_float_digits = 3`, as sent by pg_dump) is accepted as a no-op; anything else is rejected |

## Backend

The pg_catalog tables emulated (live, reflecting real schema): `pg_class`,
`pg_namespace`, `pg_attribute`, `pg_type` (the built-in types that tursopg supports, with the values of PostgreSQL 18, the array of each, and the enum and domain types of the schema; a type without a row is not supported),
`pg_enum`, `pg_index`, `pg_constraint`, `pg_attrdef`, `pg_tables`, `pg_sequence`, `pg_sequences`,
`pg_database`, `pg_roles` (built-in `postgres` superuser and `pg_database_owner`, and roles from `CREATE ROLE`), `pg_auth_members` (memberships from `GRANT role TO role`), `pg_proc`, `pg_am`,
`pg_policy` (row-level security policies), `pg_policies`, `pg_trigger` (triggers of
`CREATE TRIGGER`), plus `pg_input_error_info` and
`pg_get_sequence_data` (only as a function in FROM). Present but
always empty: `pg_statistic_ext`, `pg_inherits`,
`pg_foreign_table`, `pg_user_mapping`, `pg_partitioned_table`, `pg_collation`,
`pg_publication*`, `pg_seclabels` (security labels are not supported).
`pg_attribute`, `pg_proc` and `pg_database` have the columns of PostgreSQL 18, in its order.
`pg_namespace` lists `pg_toast`, but `CREATE TYPE pg_toast.e AS ENUM ('a')` fails with
`schema "pg_toast" does not exist`, where PostgreSQL creates the type.
`pg_class` is a stored catalog with all 34 PostgreSQL 18 columns and a hidden
`tableoid`. The stored table has the name, the columns and the indexes of
PostgreSQL's `pg_class`, and it holds the rows of the user relations. A read
adds built-in rows from the running binary. The binary has the 415 rows of a
new PostgreSQL 18 database, and a read shows the 58 rows of the relations
that tursopg serves: the implemented catalogs and views, and the catalogs
that are present but always empty. The other rows are hidden: the indexes of
the catalogs, the relations of `pg_toast` and `information_schema`, and the
catalogs and views that tursopg does not have, such as `pg_stat_activity`.
DDL updates the stored rows in the same
transaction, and schema loading rejects missing or orphaned user identities.
`relnatts`, `relchecks` and `relhasindex` are stored: ADD COLUMN, DROP COLUMN
and ADD CONSTRAINT update them, and `relhasindex` stays true after the last
index of a table is dropped, as in PostgreSQL before a VACUUM. `relacl` is
stored with role names, as `pg_namespace.nspacl` is. The privileges on columns
are in a private table, because `pg_attribute` is not a stored catalog.
Changes to built-in catalog definitions do not require file updates.
Views report zero pages and an unknown row estimate (`reltuples = -1`). Stored
relations report initial estimates; collected PostgreSQL planner statistics are
not implemented.
The built-in rows have the values of PostgreSQL, also where tursopg differs:
`relhasindex` is true for a catalog, and `pg_class` shows no row for the
indexes of the catalogs.
`pg_init_privs` has the 229 rows of a new PostgreSQL 18 database: the
privileges that `initdb` granted on its relations, functions and schemas. The
rows come from the running binary, as the built-in rows of `pg_description` do.
No statement writes the catalog.
`pg_largeobject_metadata` is a stored table with no rows, because large objects
are not supported. `lomacl` has the type `text`, where PostgreSQL has
`aclitem[]`, so the array operators `@>`, `<@` and `&&` do not accept it.
`pg_parameter_acl` is a stored table with no rows: `GRANT ... ON PARAMETER`,
which writes it in PostgreSQL, is not supported. `pg_class` lists it as a shared
catalog. `paracl` has the type `text`, where PostgreSQL has `aclitem[]`.
`pg_publication` is a stored table with no rows and the columns of PostgreSQL 18:
`CREATE PUBLICATION`, which writes it in PostgreSQL, is not supported.
`pg_subscription` has the columns of PostgreSQL 18, except that `subskiplsn`
is `text`, and a row in `pg_class`. It is always empty: subscriptions are not
supported, and no statement writes the catalog.
`pg_default_acl` has the columns and the indexes of PostgreSQL 18 and a row in
`pg_class`. It has no rows, because ALTER DEFAULT PRIVILEGES is not supported.
`defaclacl` has the type `text`, where PostgreSQL has `aclitem[]`.
`pg_transform` is a stored table with the columns and the indexes of
PostgreSQL 18. It has no rows, because no statement writes it: `CREATE
TRANSFORM` is not supported.
`pg_foreign_data_wrapper` is a stored table with no rows: no statement writes
it. `fdwacl` has the type `text`, where PostgreSQL has `aclitem[]`.
`pg_index` is a stored table with one row for each index. It also shows the
rows of the indexes of PostgreSQL's system catalogs, which come from the
running binary. `indkey` and `indoption` hold the columns of the index and
their sort order as in PostgreSQL. `indcollation` and `indclass` of a user
index hold 0 for each column. `indexprs` and `indpred` hold the expressions
and the predicate in a form that only tursopg reads, and
`pg_get_expr(indexprs, indrelid)` and `pg_get_expr(indpred, indrelid)` print
them. `ALTER TABLE ... DROP COLUMN` gives the later columns new numbers in
`pg_attribute`, and `indkey` follows them.
`pg_attrdef` is a stored table with one row for each column default and for
each stored generated column. An identity column has no row, as in PostgreSQL.
A default gets its oid when its column gets the default, and keeps it until
the column or its table is dropped. `adbin` holds the default in a form that
only tursopg reads, and `pg_get_expr(adbin, adrelid)` prints the default that
the column has now. `ALTER TABLE ... DROP COLUMN` gives the later columns new
numbers in `pg_attribute`, and `adnum` follows them.
`pg_policy` is a stored table with one row for each row-level security
policy. `polqual` and `polwithcheck` hold the conditions in a form that only
tursopg reads, as a `pg_node_tree` is a form that only PostgreSQL reads.
`pg_get_expr(polqual, polrelid)` prints the condition as PostgreSQL does. For a
condition that it cannot print in that form, it prints the text that
`CREATE POLICY` wrote. A policy that names `PUBLIC` and other roles has
`polroles = '{0}'`, as in PostgreSQL.
`pg_constraint` is a stored table with one row for each PRIMARY KEY, UNIQUE,
FOREIGN KEY, CHECK and NOT NULL constraint of a table. A constraint gets its oid when it
is made and keeps it. It also shows the rows of the constraints of
PostgreSQL's system catalogs, which come from the running binary. `conkey` and
`confkey` are arrays of column numbers, and `conindid` is the index that
PostgreSQL chooses when it makes the constraint. `ALTER TABLE ... DROP COLUMN`
gives the later columns new numbers in `pg_attribute`, and `conkey` and
`confkey` follow them. `conbin` holds the expression of a CHECK in a form that
only tursopg reads, and `pg_get_expr(conbin, conrelid)` prints it.
`conpfeqop`, `conppeqop` and `conffeqop` of a foreign key are NULL. The oids
are in the order in which PostgreSQL makes the constraints of a table, but
the CHECK constraints of a table come before those of its columns. Two
constraints of a new table with the same name are refused with 42710. A
column that is NOT NULL has a row with `contype` `n`, as in PostgreSQL 18:
a column with NOT NULL, a column of a PRIMARY KEY, a serial column and an
identity column, in CREATE TABLE and in ALTER TABLE ADD COLUMN. The row has
the name `<table>_<column>_not_null`, or the name that `CONSTRAINT name NOT
NULL` wrote, and `pg_get_constraintdef` prints it as `NOT NULL column`. The
rows have the order and the names that PostgreSQL gives them, and a name that
PostgreSQL refuses is refused with the same SQLSTATE (42710, 23505 or XX000).
The 23505 error for a name that the table has already has no DETAIL. The
constraint keeps its name when the column or the table gets a new name. Only
the row has the name of the constraint, so a table of a database that an
earlier version wrote has no such rows. A NOT NULL table constraint (`NOT NULL
column`), ADD CONSTRAINT ... NOT NULL, SET NOT NULL, DROP NOT NULL and DROP
CONSTRAINT are refused with 0A000, so the rows of a column change only when
the column is dropped. A domain has no rows for its NOT NULL and CHECK
constraints.
`pg_description` has the 3,675 built-in comments of PostgreSQL 18 and the
comments that `COMMENT ON` stored. The built-in comments come from the running
binary and are not stored in the database file, so a newer binary shows its own
built-in comments. One of them is the `standard public schema` comment of
`public`, so pg_dump does not emit a command to clear that comment on restore.
`COMMENT ON SCHEMA public` replaces or removes the built-in comment of `public`:
the database file then has a tombstone for the built-in row, and the row stays
hidden in a newer binary too. `COMMENT ON` any other built-in object, such as the
schema `pg_catalog` or `information_schema`, is rejected with 0A000, where PostgreSQL stores the comment. A built-in comment names its object by the
oid of PostgreSQL, and `pg_proc` has other oids, so `obj_description(oid)`
without a catalog name can return the built-in comment of another object.
The catalog also has the comments that PostgreSQL's `initdb` adds after the
bootstrap, such as those of the functions that implement an operator. It
has the comments of the collations of the image that made the rows, and
`pg_collation` has no rows, so those comments name no object that a catalog
lists. Dropping a relation, a
column, a function or a schema deletes its comments. The public schema reports
`pg_database_owner` as its owner, with CREATE and USAGE for that role and USAGE
for PUBLIC. These are catalog defaults; role management is not implemented.
`pg_depend` is a stored table. The statement that makes an object writes the
rows of its dependencies, and the statement that drops it deletes them. It
has these rows: a table depends on its schema; an index depends on its key
columns, or on its PRIMARY KEY or UNIQUE constraint; a constraint depends on
its columns, and a foreign key on the referenced columns and their index; a
column default depends on its column and on each relation that it names; a
sequence that a column owns depends on the column, with `deptype` `i` for the
sequence of an identity column and `a` for the sequence of a serial column or
of `ALTER SEQUENCE ... OWNED BY`. `pg_depend` also shows the rows of the
objects of PostgreSQL itself, which come from the running binary.
`refobjsubid` is the number of a column. `ALTER TABLE ... DROP COLUMN` gives
the later columns new numbers in `pg_attribute`, and `refobjsubid` follows
them. PostgreSQL has rows that tursopg does not have, such as the row of the
row type of a table and the row of a sequence on its schema.
`pg_depend` has the rows of each view's `_RETURN` rule: the rule is part of
the view, and depends on each table and view that the view reads, as whole
relations and not column by column. The rule is in `pg_rewrite` and the
view is in `pg_class` with `relhasrules` set. The rule action is SQL text,
not a PostgreSQL query tree. DROP reads these rows to find the views that depend
on what it drops.
`pg_operator` has the rows of PostgreSQL 18, with PostgreSQL's oids, for the
operators `=`, `<>`, `<`, `<=`, `>`, `>=`, `+`, `-`, `*`, `/`, `%`, `&`, `|`,
`<<`, `>>`, `~`, `!~`, `~*`, `!~*` and `||` whose operand and result types are
all among boolean, smallint, integer, bigint, real, double precision, numeric,
text, bytea, date, time, timestamp, timestamptz, interval and uuid, and for the six comparisons
of jsonb, macaddr and macaddr8, and for the operators of inet except `<<=` and `>>=`: 369 of PostgreSQL's 799 rows. It
leaves out every other operator of jsonb, `<<=` and `>>=` of inet, every operator of another type, such as
json and the array types, and every other
operator name, such as `^` and `@`, and `~~` and `!~~` of any type but text and bytea. `oprcode`, `oprrest` and `oprjoin`
are 0, because `pg_proc` does not have PostgreSQL's functions under their oids.
`pg_proc` has the rows of PostgreSQL 18, with PostgreSQL's oids, for 95 functions:
the aggregates `count`, `sum`, `avg`, `min`, `max`, `stddev` and `string_agg` over
the number, text, bytea, date, timestamp and timestamptz types that tursopg
accepts, `abs` for the six number types, and `now`, `quote_ident`,
`format_type`, `pg_get_constraintdef` and `pg_is_in_recovery`, and the functions of bytea: `byteacat`,
`bytealike`, `byteanlike` and the casts `bytea(int2)`, `bytea(int4)`, `bytea(int8)`, `int2(bytea)`, `int4(bytea)` and
`int8(bytea)`, and the functions of inet: `host`, `text`, `abbrev`, `masklen`, `family`, `broadcast`, `network`, `netmask`, `hostmask`, `set_masklen`, `cidr`, `inet_merge`, `inet_same_family` and the functions of its operators. It does not list
the other functions of PostgreSQL, and it does not list any function that
only tursopg has.
A comparison (also of BETWEEN, an IN list, `IN (SELECT ...)`, `CASE x WHEN`,
NULLIF and each pair of two row values), an arithmetic operator or a
bit operator is refused with 42883 (`operator does not exist`) when no row of
that name has operand types of the same type category (`pg_type.typcategory`)
as the operands: `text_column = 1`, `timestamptz_column > 5`, `true = 1`,
`-date_column`. A string literal or a parameter fits any type. A CASE, a COALESCE,
a column of a VALUES list or an array whose values are string literals is
text, as in PostgreSQL. A scalar subquery has no type yet when the operator is
chosen, so it fits any type too. The arithmetic and bit operators
with a numeric that has a precision such as `numeric(10, 2)` are not
decided by `pg_operator` but by the operator list of the engine, which fails
with 42883 too; its message names the engine's type (`numeric % real` where
PostgreSQL says `numeric % double precision`). Every comparison is decided by
`pg_operator`. Still different
from PostgreSQL, because the implicit casts of `pg_cast` are not used: two
operands of the same category always pass, so `1.5::float8 % 2` and `5 & 1.0`
run where PostgreSQL has no such operator. A value of type text may be a
uuid, json or jsonb value that a cast or a function returned, so only
the comparisons of text are checked: `text_column + 1` runs, and
`uuid_column = text_column` is compared. An operand of a type without rows
(arrays, domains over them) is not
checked. For a json or jsonb operand only the comparisons are checked: `jsonb_column = 1` and
`json_column -> 'a' < 1` fail with 42883, and so does `json_column = json_column`,
because PostgreSQL has no comparison of json. Neither is an operand that is a subquery, or that reads a column of
a subquery, a CTE, a view or a catalog table, unless the column has one of the
types boolean, smallint, bigint, numeric, varchar, date, timestamp,
timestamptz or uuid: `text_column = (SELECT 1)` is compared. A string literal next to a value of a number type is read as that type when
`pg_operator` has the operator for two operands of the type: `1 = '1'` is
true, and `1 = 'a'`, `'a' + 1` and `int_column IN (1, 'x')` fail with 22P02. The values of an IN list that
read no column are given one type together with the left side, as PostgreSQL
does with `select_common_type`: `1 IN ('1.5', 1.5)` reads `'1.5'` as a
numeric and is false, while `1 IN ('1.5', 2)` fails with 22P02. A value that
reads a column is compared with the left side alone. The implicit casts of that choice are the
rows of `pg_cast` between the types that `pg_operator` has rows for, written
in the frontend.
A literal next to a numeric that the engine stores as a double, and that a double does not keep exactly (`n = '9007199254740993'`), fails with 0A000, where PostgreSQL compares all the digits of a numeric. Still different from PostgreSQL: a literal next to an integer that has no registered type, such as an integer written in the statement or the result of a function, is checked
against the range of bigint, a literal that is NaN, an infinity or a numeric past the range
of a double next to a numeric is compared as text, `x IS DISTINCT FROM y` does not choose an operator unless an operand is a string literal, and `-'1'` is -1 where PostgreSQL fails with 42725.
`pg_statistic_ext` is a stored table with the columns and the indexes of
PostgreSQL 18. No statement writes it, because `CREATE STATISTICS` is not
supported, so it has no rows. `stxexprs` has the type `text`, where
PostgreSQL has `pg_node_tree`. It exposes the hidden system column
`tableoid` for pg_dump discovery. `pg_trigger` has the columns of
PostgreSQL 18, such as `tgparentid` for parent-trigger lookup, and hidden
`tableoid` during dump discovery.
`pg_rewrite` also exposes hidden `tableoid` for rule discovery, and `pg_policy`
exposes it for policy discovery. `pg_publication`, `pg_publication_rel`, and
`pg_publication_namespace` expose hidden `tableoid` for publication discovery.
`pg_get_triggerdef(oid)` and `pg_get_triggerdef(oid, pretty)` give the
`CREATE TRIGGER` statement of a trigger, as PostgreSQL writes it.
`CREATE TRIGGER` sets `pg_class.relhastriggers` and `pg_tables.hastriggers` of
the table, and `DROP TRIGGER` leaves them set, as in PostgreSQL. PostgreSQL
clears them at `VACUUM` and `ANALYZE` of a table that has no trigger, and
tursopg does not.
`pg_partition_ancestors(regclass)` works in FROM and in a select list, and
returns no rows: partitioned tables are not supported. An argument whose type
has only an explicit cast to `regclass`, such as `name`, is accepted;
PostgreSQL fails with 42883. In a select list the call must be a whole item
of the list, as in `SELECT a, pg_partition_ancestors(b) FROM t`. It fails
with 0A000 inside an expression, in ORDER BY, next to `*`, an aggregate, a
window function, GROUP BY, DISTINCT ON or a second set-returning function.
`generate_series` and `unnest` work in FROM only: in a select list they fail
with 42883.
Catalog introspection functions: `format_type`,
`pg_get_constraintdef`, `pg_get_indexdef`, `pg_get_expr` (`pg_get_expr` and
`pg_get_constraintdef` print `CHECK` constraints, `pg_get_expr` prints
column defaults in `pg_attrdef.adbin`, and `pg_get_indexdef`, `pg_indexes` and
`pg_get_expr` of `pg_index.indexprs` and `pg_index.indpred` print the
expressions and the predicate of an index, as PostgreSQL does for the forms the
manual lists under `CREATE POLICY`, and return TursoPG's stored SQL for
other forms; relation oid and pretty printing do not change the output,
except that `pg_get_indexdef(oid, 0, true)` leaves the schema out of the name
of a table that the search path finds),
`pg_get_userbyid`, `pg_*_is_visible`, `pg_encoding_to_char`,
Casting a value of date, time, timestamp, timestamptz, json or an
enum to a type that does not read text fails with 42846. A number cast to, or stored in a column of, one of these types other
than json and the date and time types is read as its text: `20200101::inet` gives the address,
where PostgreSQL refuses it, while `20200101::date` fails with 42846 and storing 20200101
in a date column with 42804. TursoPG binds a parameter sent
without a type as a number when its text is one, so refusing numbers would
refuse such parameters too. The casts of
json and jsonb follow `pg_cast`: `1::json` and `1::jsonb` fail with 42846, and
a number stored in a json or jsonb column fails with 42804. `date::json` and
`date::jsonb` fail with 42846. A jsonb value
may be cast to a number: `'1'::jsonb::int`, `::bigint`, `::numeric`, `::float8`.
A smallint, integer or bigint column refuses a value outside its range with
22003, also when the column is the primary key. An error that names the type
of an integer value may say `int4`, where PostgreSQL says `integer`. Text that is not an integer and
a decimal written to such a column fail with 23000, where PostgreSQL fails with
22P02 for the text and rounds the decimal. A cast to one of these types reads
text as PostgreSQL does (white space around the number, a sign, `0x`, `0o` and
`0b`, `_` between digits; 22P02 for other text, 22003 outside the range) and
rounds a decimal half away from zero. A float8 is rounded the same way, where
PostgreSQL rounds it half to even. `+ - * / % & | << >>`, `-x` and `~x` on
these types run the function of their `pg_operator` row (`int4pl`, `int48mul`
and the others): the result has the wider type of the operands and fails with
22003 outside its range, and division by zero fails with 22012. An integer
written in the statement and the result of a function that no `pg_proc` row
types have no registered type:
next to a smallint, integer or bigint they count as an integer, or as a bigint
when the value is outside the range of integer, and two of them are added as
64-bit integers, so `2147483647 + 1` gives 2147483648 where PostgreSQL fails.
`pg_input_is_valid`, `to_char` (integer, float, numeric, timestamp, timestamptz and interval, in the C locale: the group separator is `,`, the currency symbol is a space, and the names of days and months are English), `now`/`clock_timestamp`/
`transaction_timestamp`/`statement_timestamp`. `to_timestamp(double precision)` works; `to_timestamp(text, text)` fails with 0A000.
`date_trunc(text, timestamp)`, `date_trunc(text, timestamptz)` and `date_trunc(text, interval)` (a date is cast to timestamptz and a time to interval) for the units
microseconds, milliseconds, second, minute, hour, day, week, month, quarter,
year, decade, century and millennium, with every spelling in PostgreSQL's units
table; the result has the type of the second argument, or its base type for a
domain over timestamp or timestamptz. An unknown unit fails
with 22023. The units `timezone`, `timezone_h` and `timezone_m` fail with 0A000, and so does the `week` of an interval, as in PostgreSQL. The three-argument form `date_trunc(field, timestamptz, zone)` cuts the time down in the zone, which is looked up as `AT TIME ZONE` looks it up, except that an abbreviation of the rules of a zone stands for the whole zone. `date_trunc` is resolved by the argument types: a timestamp or a date in the second place of the three-argument form is cast to timestamptz, and an untyped literal there is read as timestamptz. With two arguments, an untyped literal as the second argument is ambiguous (42725). Any other combination of types finds no function (42883).
Session information functions: `version()`, `current_database()` /
`current_catalog`, `current_schema` (call, bare-keyword, and FROM-position
forms; the first schema of `search_path` that exists and that the current role has `USAGE` on), `current_schemas(boolean)`
(existing schemas with `USAGE` in search order, optionally including implicit `pg_catalog`), `pg_backend_pid()`, `quote_ident()`, `quote_literal()`;
`has_schema_privilege()` in its six forms, with the role and the schema each given by name or oid, and `USAGE`, `CREATE` and their `WITH GRANT OPTION` forms, which only the owner and superusers have;
`obj_description()`/`col_description()` read `pg_description`; `obj_description()`
knows the catalogs `pg_class` and `pg_namespace` and returns NULL for any other.
A call of either in a column DEFAULT, a CHECK constraint or an index, or with an aggregate or window function in an argument, is rejected with 0A000.
`pg_table_is_visible(oid)` checks the current search path and name shadowing,
including the implicit position of `pg_catalog`, and returns NULL for an unknown OID.
DML against pg_catalog is rejected. `pg_typeof` is not
implemented.
Configuration settings functions: `set_config()` and `current_setting()`,
for `search_path` and for custom parameters (see Configuration Management).
Setting changes follow the transaction as in PostgreSQL: a value that
`set_config()` sets with `is_local = true` ends with the transaction,
ROLLBACK undoes the setting changes of the transaction, ROLLBACK TO
SAVEPOINT undoes the changes after the savepoint, and a statement that
fails undoes its own changes.

| Feature | Status | Notes |
|---------|--------|-------|
| 64-bit large objects | ❌ Not supported | |
| Advisory locks | ❌ Not supported | |
| Custom background workers | ❌ Not supported | |
| Disk based FSM | ❌ Not supported | |
| Dynamic Background Workers | ❌ Not supported | |
| EXPLAIN (BUFFERS) support | ❌ Not supported | EXPLAIN is not supported at all |
| EXPLAIN (MEMORY) | ❌ Not supported | |
| EXPLAIN (SERIALIZE) support | ❌ Not supported | |
| EXPLAIN (WAL) support | ❌ Not supported | |
| "jsonlog" logging format | ❌ Not supported | |
| Loadable plugin infrastructure for monitoring the planner | ❌ Not supported | |
| Payload support for LISTEN/NOTIFY | ❌ Not supported | LISTEN/NOTIFY not supported |
| pg_stat_checkpointer system view | ❌ Not supported | |
| pg_stat_io - I/O metrics view | ❌ Not supported | |
| pg_wait_events system view | ❌ Not supported | |
| Server statistics in shared memory | ❌ Not supported | |
| SQL-standard information schema | 🟡 Partial | `information_schema.schemata`, `tables` and `columns`, with PostgreSQL's column names. `tables` and `columns` list the tables and views of the user schemas, not those of `pg_catalog` or `information_schema`, and do not filter rows by privilege. A view is reported as not insertable into and not updatable, because a write to a view fails here. `column_default` is the text that `pg_get_expr` gives for the default, so a serial default prints in the engine's form. `identity_start`, `identity_increment`, `identity_maximum`, `identity_minimum` and the `character_set_*`, `collation_*`, `interval_*` and `scope_*` columns are NULL. A column of a view has no length, precision or array type, because the schema of a view keeps none. A `varchar` without a length, a `numeric` without a precision and a `real` report the type of the engine (`text`, `double precision`). `ordinal_position` is the position of the column among the columns that remain, so it moves down after `ALTER TABLE ... DROP COLUMN`, where PostgreSQL keeps a gap. The other views of the standard are not supported |
| Support for anonymous shared memory | ❌ Not supported | |
| XML, JSON and YAML output for EXPLAIN | ❌ Not supported | |

## Data Types, Functions, & Operators

A call of a function that `pg_proc` has, and that no row of it takes, fails with
42883 while the call is analyzed, as in PostgreSQL: `abs('1 day'::interval)`,
`upper(timestamptz_column)`, `concat_ws(uuid_column, 'x')` and
`format(jsonb_column, 1)`. The typer judges a call when it types every argument:
a column, a number, a string literal, a boolean, or a cast of one of them. A call
with an argument that it cannot type, such as the result of another function or
an `ARRAY[...]`, and a call of a function that `pg_proc` does not have, run as the
engine runs them (see `FIXME(pg-proc-only)`). `GREATEST` and `LEAST` are not
calls of a function, and `max(a, b)` fails with 42883.

Type mapping: serial, smallserial and bigserial (and serial2/4/8) become
`int4`, `smallint` and `bigint` with `NOT NULL DEFAULT nextval(...)` and an
implicit sequence named `<table>_<column>_seq`, or, when a relation of the
schema has that name, the first of `<table>_<column>_seq1`, `..._seq2`, ...
that none has. A primary key of one smallint, integer, bigint or oid column is the
rowid of its table and has no index of its own. A negative integer that a single-row INSERT, an INSERT ... SELECT, an UPDATE or an upsert gives to an oid key fails with 22003, where PostgreSQL wraps it around, so that -1 is 4294967295 (`gaps/oid-primary-key.sqltest`). boolean, smallint, integer, bigint, uuid, date, time, timestamp[tz], bytea, json, jsonb, inet,
cidr, macaddr, macaddr8 map to Turso custom types. varchar(n), char(n) and
numeric(p,s) keep their type modifiers; type modifiers on any other type,
including time(p), timestamp(p) and bit(n), are rejected. xml, tsvector/tsquery,
bit/varbit, geometric types degrade to TEXT; money to REAL; OID/reg* types to
INTEGER. Unknown type names pass through as custom types.

float4 and float8 are registered types. Their INPUT functions read text for
casts, typed parameters, literal checks, `pg_input_is_valid` and
`pg_input_error_info`. A float4 INPUT reads directly at single precision;
it does not round through float8 first. Integer casts to float4 also round
directly to single precision. Float INPUT accepts hexadecimal significands
and binary exponents, such as `0x1.8p2`.
A column stores the float as a REAL of the engine, so NaN, the infinities
and -0 are kept, and a float4 is rounded to single precision. NaN equals
itself and sorts after every number, as in PostgreSQL. A value is written as PostgreSQL's float
output writes it (`1e+20`, `-0`, `Infinity`). `abs`, `round`,
`sqrt`, `exp`, `ln`, `trunc`, `sum`, `avg` and `total` pass on a NaN. `+ - * /` and `-x` on floats
run `float8pl` and the other functions of their `pg_operator` rows, with the 22003
and 22012 errors. An integer, or a number written in the statement, next to a
float is cast to the type of the row that PostgreSQL picks, so `x + 1` is a
float8 for a float4 and for a float8, and `real + real` is a real. Still
different from PostgreSQL: two operands with no registered float, such as
`1.5 + 2`, run as the engine runs them. `choose_function` gives `coalesce`,
`ifnull`, `greatest`, `least`, `sum`, `min`, `max` and `avg` of a float the type
that PostgreSQL gives them: a float4 with numbers written in the statement is a
float4, any float8 makes a float8, and `avg` is a float8. `||` with a text, `concat`,
`concat_ws` and `format` write a float with the output of its type, and a `CASE`
gives its results their common type. Still different from PostgreSQL: the
result of other functions of a float has no registered type and is written as
a plain REAL (`abs('-Infinity'::float8)` is `inf`), and an overflow in a function gives an infinity where PostgreSQL
fails with 22003. `sqrt` of a negative number is NaN where PostgreSQL fails with
2201F, and `round` rounds half away from zero. A float in an array is written
as the engine writes a REAL (`{inf,0.0}`, and a float4 with the digits of a
float8), because the text of an array does not use the output of the element
type yet. For the same reason the DETAIL of a unique violation writes a float as
the engine writes a REAL. A float cast to numeric keeps its value, where
PostgreSQL keeps 6 digits of a float4 and 15 of a float8
(`0.1::float4::numeric` is `0.10000000149011612`).

A comparison, `AND`, `OR`, `NOT`, `IS` tests, `IN`, `BETWEEN`, `LIKE`, `EXISTS`,
the regular expression operators, `= ANY(array)`, `@>`, `<@`, `&&` and the
functions that answer a condition are boolean: they print as `t` or `f` and are
described with OID 16. The type is kept through a subquery in FROM, a CTE, a
view, a VALUES list, a UNION, a CASE and a coalesce. Still different from
PostgreSQL: a boolean in an array prints as `t` or `f` in a result, but
`array_to_string` still writes `1` and `0`, CREATE
TABLE AS of a condition fails with 0A000, and `pg_is_in_recovery()` is true
where a primary gives false. A subquery in FROM and a VALUES list in FROM keep only this type
and the types of table columns: any other column, such as `1` or `now()`, is
described with a wrong type, such as bytea, and a date or time value from it
prints as it is stored.

timetz, and arrays of every date and time type
(`date[]`, `time[]`, `timestamp[]`, `timestamptz[]` and `interval[]` included), are rejected as not
supported (0A000) in column types, casts, typed literals and domains. So are
`CURRENT_TIME` and the built-in functions that
return date, time, timetz or interval that tursopg has not ported (`LOCALTIME` is `now()::time`), such as `make_date`, `to_date`
and `date()`.

An interval is stored as PostgreSQL stores it, in 16 bytes: the microseconds,
the days and the months. It sorts, groups and compares by its length with a month of
30 days and a day of 24 hours, so `'1 day'` equals `'24:00:00'`, as in PostgreSQL. The OUTPUT
writes the IntervalStyle `postgres` (`1 year 2 mons 3 days 04:05:06.789`). The input reads
what `interval_in` reads: the PostgreSQL units and their abbreviations, `ago`, `@`, the SQL
forms `1-2` and `3 4:05:06`, the ISO 8601 forms `P1Y2M3DT4H5M6S` and `P0001-02-03T04:05:06`,
fractions that go down to the next unit, and `infinity` and `-infinity`. It was checked against
PostgreSQL 18 on 3600 generated texts. The operators are the rows of `pg_operator`: the six comparisons,
`interval + interval`, `interval - interval`, `-interval`, `interval * float8`,
`float8 * interval`, `interval / float8`, a date, timestamp or timestamptz plus or minus an interval, `interval +
date`, `interval + timestamp`, `interval + timestamptz`, and `timestamp - timestamp` and `timestamptz - timestamptz`,
which give an interval. An untyped literal next to
one of these is read as PostgreSQL resolves it: `timestamp + '1 day'` reads an interval and
`timestamp - '1 day'` fails with 22007. `sum`, `avg`, `justify_days`, `justify_hours`, `justify_interval`, `make_interval` without
named arguments, `make_timestamp`, `make_timestamptz`, `age`, and `extract` and `date_part` of a date, timestamp, timestamptz or interval work. A time casts to an interval implicitly, so the operators of interval, `sum` and `avg` take a time too. Gaps: `make_timestamptz` with a time zone argument fails with 0A000, a bare `NULL` as an argument of `make_timestamp`, of an operator function such as `interval_pl`, or as the unit of `date_part` fails with 42P18, `extract` and `date_part` of a time fail with 0A000, and an index on `extract` or `date_part` of a timestamptz is accepted, where PostgreSQL refuses it with 42P17; an interval type
modifier (`interval(3)`, `interval day to second`) and an interval array fail with 0A000;
`sum` and `avg` of an interval fail with 0A000 as window functions; `generate_series` with an argument written as an interval or a time fails with 0A000, and a column
of those types still runs on the stored numbers, where an interval step counts as one microsecond; the functions behind the
operators of times (`time_pl_interval`) cannot be called by name; the session setting `IntervalStyle` is `postgres` only;
a timestamptz plus an interval is computed in UTC; the binary format is refused.

`now()`, `transaction_timestamp()` and `CURRENT_TIMESTAMP` are the time the
transaction started, `LOCALTIMESTAMP` is that time as a timestamp in UTC, and
`CURRENT_DATE` is its date;
`statement_timestamp()` is the time the client's query arrived, shared by all
statements of one query string;
`clock_timestamp()` reads the clock at each call. All of them have microsecond
precision.

Comparing values of two different custom types fails when either type changes
the values it stores (a STRUCT or UNION, a type with ENCODE), unless the two already have one order in common, as `numeric`
and `bigint` do. A domain compares as the type it is declared on, so two
domains over one type compare as that type. A `date` compares with a `timestamp` and a `timestamptz` as the timestamp at
midnight of the date, and a `timestamp` compares with a `timestamptz` (`=`, `<`,
IN, joins, index seeks) because both store the same number and the session time
zone is always UTC; that stops being correct once another time zone exists. So tursopg refuses a connection that asks
for another time zone, in the `TimeZone` startup parameter or in `options`
(`-c TimeZone=x`, `--TimeZone=x`), with 0A000. It accepts only names for UTC,
such as `UTC`, `Etc/UTC`, `GMT` and `+00`, and `SET TIME ZONE`, `SET TimeZone` and `set_config('TimeZone', ...)` accept the same names: another zone fails with 0A000, and a text that is no zone fails with 22023. `SHOW TimeZone` gives `Etc/UTC` unless the session set another name for UTC. Like PostgreSQL, tursopg refuses the
comparison in a generated column, an index expression and a partial index WHERE
(42P17, because PostgreSQL's comparison functions of the two types are not
IMMUTABLE); a CHECK constraint and a DEFAULT allow it. A `JOIN ... USING` or NATURAL JOIN of the two is still refused. A CASE, coalesce, `greatest`, `least`, UNION,
INTERSECT, EXCEPT or VALUES of the two gives a timestamptz, as in PostgreSQL.
The error is `cannot compare type x with type y` with SQLSTATE 0A000. A pair
that `pg_operator` has no comparison for, such as a `timestamptz` with a
`varchar(n)`, fails with 42883 before this check, as in PostgreSQL. It covers `=`, `<`,
`IS DISTINCT FROM`, BETWEEN, IN, `IN (SELECT ...)` and `IN (VALUES ...)`,
`CASE x WHEN`, `NULLIF`, `min` and `max`, and joins, with or without an index.
Not refused yet, and compared as stored: a join with a VALUES list in FROM or
in a CTE, such as `WITH v(x) AS (VALUES (ts)) SELECT * FROM t, v WHERE d = x`.
Other pairs that tursopg refuses to compare, such as a date and a
timestamp, fail the same way in one result column: in UNION, UNION ALL, INTERSECT and EXCEPT,
also with a VALUES part such as `SELECT d FROM t UNION ALL VALUES (CAST('2024-01-05' AS timestamp))`, a
multi-row VALUES that is not the row source of an INSERT, a recursive CTE with
UNION or UNION ALL, the results of CASE, `coalesce`, `ifnull` and `iif`, and `lag` and `lead`
with a default of another type. A string literal compared with a custom type is read as that type.
Two arrays compare when their element types compare, so `date[]` with
`timestamp[]` fails. So do the array functions and operators that compare
an array's elements with other values or put values into one array, such as
`array_position(ats, d)`, `array_append(ats, d)`, `array_set_element(ats, 1, d)`,
`ats || d`, `ARRAY[d, ts]`, `@>`, `<@` and `&&` for a `timestamp[]` and a
`date`. A function that turns its arguments into text, such as `concat(ats, d)`,
compares nothing and is accepted. PostgreSQL converts or refuses these. Two types that only check a value, such as `varchar(n)` and
`smallint`, compare as they did before this check, as stored. PostgreSQL refuses
that pair, so Turso accepts a comparison that PostgreSQL rejects.

| Feature | Status | Notes |
|---------|--------|-------|
| Arrays of compound types | ❌ Not supported | |
| Array support | ✅ Supported | `type[]` columns, ARRAY[...] literals, subscripts `a[i]`, slices `a[i:j]`, `@>`, `<@`, `&&`, array_length, array_append, array_agg; backed by native Turso arrays. An array keeps a lower bound other than 1: `'[0:2]={10,20,30}'` is read and printed, and subscripts, slices, array_lower, array_upper, array_position, array_append, array_prepend, array_cat, array_remove and `\|\|` follow it. Two arrays with other lower bounds are different values. The text form of an array of more than one dimension is not supported: `'{{1,2},{3,4}}'` is refused, with or without a lower bound, and printing such an array shows each inner array as bytes. Build it with `ARRAY[ARRAY[1,2],ARRAY[3,4]]` and read it with subscripts. A Turso version that does not know lower bounds cannot read such an array: it reports a corrupt record or reads it as NULL |
| int2vector, oidvector | ✅ Supported | Read as numbers separated by spaces and printed the same way, as PostgreSQL does. A value is an array that starts at subscript 0, so `indkey[0]` is the first column and `indkey::int2[]` prints `[0:1]={1,2}`. `pg_index.indkey` and `pg_proc.proargtypes` have these types; `indclass`, `indcollation` and `indoption` of pg_index are still NULL. Vectors compare element by element, and a string literal compared with a vector is read as one. `\|\|` and the array functions take a vector as an array of smallint or oid. The binary format is refused, and so are columns and casts of arrays of the types (`int2vector[]`); `ARRAY['1 2'::int2vector]` prints the stored bytes. A cast of a vector to an array or to json is decided by the engine, as it is for an array, so `'1 2'::int2vector::json` is accepted where PostgreSQL gives 42846. An oidvector compares by length first, as PostgreSQL does, but `min` and `max` of an oidvector column use that order where PostgreSQL compares `oid[]` element by element. `\|\|`, `array_cat` and `@>` take any two arrays, as they do for arrays, so they accept a vector with an array of another element type, and `'x' \|\| v` puts a text in a smallint array, where PostgreSQL refuses them. `format('%s', v)` and `concat` print the stored bytes of a vector |
| ENUM data type | ✅ Supported | CREATE TYPE ... AS ENUM; values validated on write and sorted in the order of the labels; ALTER TYPE ADD VALUE and RENAME VALUE (ADD VALUE fails inside a transaction block with 25001, where PostgreSQL 12 and later accept it and refuse to use the new label before the commit, with 55P04); DROP TYPE [IF EXISTS]. An array of an enum compares its elements by their ids, not in the order of the enum, and cannot be an index, primary key or unique key (0A000), and an index on an expression of an enum type is refused with 0A000 as well. An enum is cast to itself and, by its text, to and from the string types: any other explicit cast fails with 42846 and any other assignment with 42804, as in PostgreSQL, and an implicit cast is left to the engine. An enum has the comparisons with the same enum and `||`, and a string literal or a parameter next to it is read as the enum: any other operator with an enum operand, and a comparison with another type, fails with 42883. A string literal or a parameter next to an enum array is refused with 0A000, where PostgreSQL reads it as the enum or the array: in `=`, `<>`, `IN`, `||`, `= ANY`, `<> ALL`, and in `array_cat`, `array_position`, `array_remove`, `array_append` and `array_prepend`. Cast it to the enum type or to the array type. The embedded API returns the id of a label as an integer: cast the column to text to read the label. The wire protocol and `tursopg` write the label. `percentile_disc` and `mode` of an enum column give the id of the label, because an enum has no row in `pg_type` for the resolver to give the result |
| GUID/UUID data type | ✅ Supported | uuid is a registered type stored as 16 bytes. Text is read as `uuid_in` reads it (braces, no hyphens, a hyphen after every four digits, upper case; no surrounding space) in a literal, a cast, a column and a parameter, and is written in the canonical form. Values sort by their bytes. `gen_random_uuid()` returns a uuid. A uuid computes as its 16 bytes, and is written as text only where it is shown. The embedded API returns the 16 bytes as a blob: cast the column to text to read the text. The wire protocol and `tursopg` write the text. Gaps: `uuid_column = text_column` is compared, because a uuid that a cast or most functions return is typed text |
| date, timestamp and timestamptz data types | 🟡 Partial | Registered types. A date is stored as the days and a timestamp or timestamptz as the microseconds since 2000-01-01, as PostgreSQL stores them, so the stored numbers sort as the values do; `infinity` and `-infinity` are the largest and the smallest number. The OUTPUT writes the ISO style (`2024-01-05`, `2024-01-05 10:00:00.5`, `2024-01-05 10:00:00+00`, and ` BC` for the years before 1) in a result, `COPY`, an array, a cast to text, `||`, `concat`, `format` and JSON. Text is read as `date_in`, `timestamp_in` and `timestamptz_in` read it, in a literal, a cast, a column, a default and a parameter: the ISO, month-name, slash, compact (`20240105`, `240105`), day-of-year, Julian, `T` and AM/PM forms, BC, `epoch`, `infinity`, `now`, `today`, `tomorrow` and `yesterday`, an offset or an abbreviation of PostgreSQL's default set, a zone of the time zone database (`Europe/Helsinki`, in any letter case) and a POSIX zone such as `utc+3` or `est5edt`; an abbreviation that PostgreSQL resolves with the rules of a zone, such as `MSK`, has the offset that it has in that zone around the date of the text. It was checked against PostgreSQL 18 on 8000 generated texts for each type. The session time zone is UTC, so a timestamptz is written in UTC. `AT TIME ZONE` and `timezone(zone, value)` work on a timestamp, a timestamptz, a date and an untyped literal, with the rules of the zone: the zone is an abbreviation of a fixed offset (`EST`), which PostgreSQL tries first, or an abbreviation that PostgreSQL resolves with the rules of a zone (`MSK`), which has the offset it has in its zone around the instant, or a zone of the database or a POSIX zone; an infinity stays one, and a result out of range fails with 22008. A zone given as an interval, and a `time`, fail with 0A000. The comparisons have the rows of `pg_operator`, also between the three types, and a string literal is read as the type; `date + integer`, `integer + date`, `date - integer` and `date - date` run the functions of their rows; `date_trunc` works on the stored number and fails with 22008 outside the range; `date_trunc(field, timestamptz, zone)` cuts the time down in the zone. A cast between the three types, and from and to text, follows `pg_cast`; any other cast fails with 42846. Gaps: `now` read as text is the clock when it is read, not the time the transaction started; the types have no arrays and no precision modifier; the binary format is refused. |
| inet and cidr data types | 🟡 Partial | Registered types stored as the bytes of PostgreSQL's `inet_struct` (the family, the number of mask bits and the address). They are written as `network_out` writes them: inet without `/32` or `/128`, cidr with its mask, and a cast to text and `||` write the mask as `network_show` does. Text is read as `network_in` reads it in a literal, a cast, a column, a default and a parameter: the same IPv4 and IPv6 forms, cidr takes the abbreviated and hexadecimal forms and refuses bits to the right of the mask, and a bad text fails with 22P02. The values sort as `network_cmp` does: by family, then the network bits, the mask length and the address, so ORDER BY, DISTINCT, GROUP BY, UNIQUE, an index, `min` and `max` follow it. The comparisons `=`, `<>`, `<`, `<=`, `>` and `>=` have the rows of `pg_operator` for inet, a cidr takes them through its implicit cast, and a string literal is read as an inet, also in `IN`; a comparison with another type fails with 42883. The operators `<<`, `>>`, `&&`, `~`, `&`, `\|`, `+` and `-`, and the functions `host`, `text`, `abbrev`, `masklen`, `family`, `broadcast`, `network`, `netmask`, `hostmask`, `set_masklen`, `cidr`, `inet_merge` and `inet_same_family` run the functions of `network.c` of PostgreSQL, and give its answers and errors. A parameter or a literal of unknown type next to an inet, or as the argument of one of these functions, is read as an inet. A column of inet or cidr that an older version wrote holds text, and is not converted. A function that PostgreSQL has for text, such as `lower` and `length`, fails with 42883 for an inet, as it does there, because an inet casts to text only by assignment. `pg_cast` has the cast of cidr to inet and of inet to cidr, which clears the bits to the right of the mask; a cast to or from text works and a cast to or from any other type fails with 42846, or with 42804 when a value is stored. Gaps: the operators `<<=` and `>>=` fail with 0A000, because the parser does not read them; the functions of inet fail with 42883 where a CHECK constraint, a generated column or an index expression calls them, because those expressions do not choose their functions; the functions that take any type (`concat`, `concat_ws`, `format`, `to_jsonb`, `array_to_string`) fail with 42883 for an inet, where PostgreSQL writes it with its output function, because the engine would write its stored bytes; a column of an array of inet or cidr is refused |
| macaddr and macaddr8 data types | 🟡 Partial | Registered types stored as their 6 or 8 bytes, which sort as the values do, and written as `08:00:2b:01:02:03` by their OUTPUT, in a result, `COPY`, an array, a cast to text and `||`. Text is read as `macaddr_in` and `macaddr8_in` read it in a literal, a cast, a column, a default and a parameter: the same separators and groupings, a six-byte macaddr8 gets `ff:fe` after its third byte, and a bad text fails with 22P02 (22003 for a macaddr byte above 255). The comparisons `=`, `<>`, `<`, `<=`, `>` and `>=` have the rows of `pg_operator` and read a string literal as the type, also in `IN`; a comparison with another type fails with 42883, as in PostgreSQL. ORDER BY, DISTINCT, GROUP BY, UNIQUE and an index work. The types have no rows in `pg_cast`, so a cast to or from text works and a cast to or from any other type fails with 42846, or with 42804 when a value is stored. Gaps: the casts between macaddr and macaddr8 and the operators `~`, `&` and `\|` fail where PostgreSQL has them; `trunc(macaddr)` gives NULL; `macaddr = macaddr8` fails with 42883 where PostgreSQL gives 42725 |
| "char" data type | 🟡 Partial | The one-byte type, not `char(n)`. It is a registered type stored as the byte, a number from 0 to 255, so the values sort as unsigned bytes. Text is read as `charin` reads it: the first byte of the text, a backslash and three octal digits as that byte, and nothing as the byte 0. The OUTPUT writes the character, nothing for 0, and a backslash with three octal digits above 127. The comparisons have the rows of `pg_operator`, and a comparison with a text, a varchar or a bpchar casts the `"char"` to text. A function that takes text gets the `"char"` as text. `pg_cast` has the casts to and from int4, text, varchar and bpchar, and a cast to or from any other type fails with 42846. The catalog columns of that type (`relkind`, `typtype`, `contype`, `prokind` and the others of the tables that tursopg serves) are `"char"` columns: their rows are made as text and the table gives the engine the byte, and the stored catalogs keep the byte. A gap, because the engine holds a `"char"` as a number and this path does not convert it: the regex operators and `SIMILAR TO` on a `"char"` never match, because the translator makes them calls of the engine's regex function. Also a quoted `"CHAR"` is read as `"char"`, because the type registry of the engine matches type names without regard to case; the binary format is refused |
| time data type | 🟡 Partial | A registered type, stored as the microseconds since midnight, so the stored numbers sort as the values do, and `24:00:00` is the largest. The OUTPUT writes `10:00:00.5`, in a result, `COPY`, a cast to text, `||`, `concat`, `format` and JSON. Text is read as `time_in` reads it (`DecodeTimeOnly`): a date and a time zone in the text are read and left out, as are the other forms of the timestamp INPUT, and a date alone, `epoch`, `infinity`, `today` and a month name fail with 22007. The comparisons have the rows of `pg_operator`, and a string literal is read as the type; a time compared with a date or a timestamp, or with an integer, fails, and a time compared with an interval is cast to an interval. A timestamp, timestamptz or interval casts to a time, which is the time of the day or the part of the interval below one day, and a time casts to an interval. `time ± interval`, `interval + time`, `time - time`, `date + time` and `time + date` are rows of `pg_operator`. Any other operator on a time (`time * 2`, `-time`, `timestamp + time`, `date - time`) runs as the operator of interval, as in PostgreSQL, and `time + time` fails with 42725. `sum` and `avg` of a time give an interval. `LOCALTIME` is `now()::time`. Gaps: the type has no arrays and no precision modifier; the binary format is refused. |
| Multiranges | ❌ Not supported | |
| NULLs in Array | ✅ Supported | `ARRAY[1, NULL, 3]` round-trips |
| Phrase search | ❌ Not supported | tsvector/tsquery degrade to TEXT; no full-text search |
| Range types | ❌ Not supported | |
| smallserial type | ✅ Supported | serial2/serial4/serial8 aliases too; serial implies NOT NULL + implicit sequence, not PRIMARY KEY |
| Type modifier support | 🟡 Partial | varchar(n) and char(n) lengths enforced (22001 "value too long for type character varying(n)"), char(n) padded with spaces; numeric(p,s) scale applied; a cast to varchar(n), char(n) and numeric(p,s) cuts, pads or rounds as PostgreSQL does; a modifier on a type that takes none (`int4(3)`, `text(5)`, `date(2)`, `"char"(2)`), in a column, a cast or `CREATE DOMAIN`, fails with 42601 as in PostgreSQL, which `typmodin` of `pg_type` decides; an array such as `text(3)[]` is decided by the row of its array (`_text`), and the message names `text[]`; a modifier on another type, such as `timestamp(0)` or `bit(8)`, and a modifier on an enum or a domain, is rejected with 0A000 |
| UUIDv7 | ❌ Not supported | |
| XML data type | ❌ Not supported | xml columns degrade to TEXT; no XML functions |

## Indexing & Constraints

| Feature | Status | Notes |
|---------|--------|-------|
| Block-range (BRIN) indexes | ❌ Not supported | |
| B-tree bottom-up index deletion | ❌ Not supported | |
| B-tree deduplication | ❌ Not supported | |
| Concurrent GiST indexes | ❌ Not supported | |
| Covering Indexes for B-trees (INCLUDE) | ❌ Not supported | INCLUDE rejected |
| Covering indexes for GiST (INCLUDE) | ❌ Not supported | |
| Deferrable unique constraints | ❌ Not supported | DEFERRABLE / INITIALLY DEFERRED rejected on every constraint |
| Exclusion constraints | ❌ Not supported | |
| GIN (Generalized Inverted Index) indexes | ❌ Not supported | `USING <method>` other than btree rejected |
| GIN indexes partial match | ❌ Not supported | |
| GIN index performance and size improvements | ❌ Not supported | |
| GiST (Generalized Search Tree) indexes | ❌ Not supported | |
| Indexes on expressions | ✅ Supported | Partial (WHERE) indexes also supported |
| Index-only scans | ❌ Not supported | |
| Index-only scans on GiST | ❌ Not supported | |
| Index support for IS NULL | ❌ Not supported | |
| In-memory Bitmap Indexes | ❌ Not supported | |
| K-nearest neighbor GiST support | ❌ Not supported | |
| K-nearest neighbor SP-GiST support | ❌ Not supported | |
| Non-blocking CREATE INDEX | ❌ Not supported | CONCURRENTLY accepted; the index is built the ordinary way |
| Parallel B-tree index scans | ❌ Not supported | |
| Parallelized CREATE INDEX for BRIN indexes | ❌ Not supported | |
| Parallelized CREATE INDEX for B-tree indexes | ❌ Not supported | |
| Parallelized CREATE INDEX for GIN indexes | ❌ Not supported | |
| Skip scan on multicolumn B-tree indexes | ❌ Not supported | |
| Space-Partitioned GiST (SP-GiST) indexes | ❌ Not supported | |
| SP-GiST indexes for range types | ❌ Not supported | |
| UNIQUE NULLS NOT DISTINCT | ❌ Not supported | Rejected |
| WAL support for hash indexes | ❌ Not supported | |

## SQL

| Feature | Status | Notes |
|---------|--------|-------|
| ANY_VALUE aggregate | ❌ Not supported | |
| DISTINCT ON | 🟡 Partial | Rejected: COLLATE in a DISTINCT ON expression or in its ORDER BY; a volatile function such as `nextval()` or `random()` in the select list; in a query with aggregates, an expression that reads a column outside GROUP BY (PostgreSQL accepts a column that depends on a grouped primary key); an aggregate that appears only in a DISTINCT ON expression; an expression computed on an aggregate when there is no GROUP BY |
| FETCH FIRST .. WITH TIES | ❌ Not supported | `FETCH FIRST n ROWS ONLY` works (lowered to LIMIT); WITH TIES rejected |
| GROUPING SETS, CUBE and ROLLUP support | ❌ Not supported | Translation error |
| INSERT/UPDATE/DELETE RETURNING | ✅ Supported | Including `RETURNING *`; on UPDATE ... FROM, `RETURNING *` is rejected (it would omit the FROM tables' columns) |
| LATERAL clause | 🟡 Partial | LATERAL subqueries work with a comma, [CROSS] JOIN, and LEFT JOIN. Column alias lists such as `AS s(x)` work on subqueries, unnest(), generate_series(), current_schema(), current_database() and version(); outer columns in LIMIT/OFFSET are not supported; LATERAL tvf() is not supported     |
| MERGE | ❌ Not supported | |
| MERGE ... RETURNING | ❌ Not supported | |
| Multirow VALUES | ✅ Supported | In INSERT and as standalone VALUES lists |
| VALUES list in UNION, INTERSECT and EXCEPT | 🟡 Partial | The VALUES list takes the common type of the set operation. Rejected with `0A000` when a column of the list has only string literals, NULLs or parameters: PostgreSQL gives such a column the type text. Cast a value of the column, such as `'a'::text` |
| ORDER BY / LIMIT on a standalone VALUES list | ❌ Not supported | Rejected: "ORDER BY clause is not allowed with VALUES clause" |
| Non-decimal integer literals | ✅ Supported | `0x`, `0o`, `0b` |
| ORDER BY NULLS FIRST/LAST | ✅ Supported | Honored in SELECT, window, and compound SELECT ORDER BY; without it, NULLs sort last for ASC and first for DESC, as in PostgreSQL |
| ORDER BY of a SELECT DISTINCT | 🟡 Partial | Every ORDER BY term must be in the select list, as in PostgreSQL. Rejected: COLLATE in the select list or in the ORDER BY of such a query |
| ORDER BY a signed integer constant | ❌ Not supported | `ORDER BY +1` and `ORDER BY -(+1)`, also as a DISTINCT ON expression, are rejected. PostgreSQL sorts by the constant, where the engine would read a position in the select list |
| ORDER BY USING operator | 🟡 Partial | Built-in `<` and `>` (including `pg_catalog` qualification) are translated to ascending and descending order; other operators are rejected |
| range_agg range type aggregation function | ❌ Not supported | |
| Recursive queries | 🟡 Partial | WITH RECURSIVE works with SQLite semantics (row-at-a-time recursive term, so e.g. DISTINCT in the recursive term over a multi-row anchor can differ from PG); SEARCH/CYCLE clauses are rejected; a recursive query whose top-level set operation is not UNION or UNION ALL raises 42P19, and ORDER BY, LIMIT, OFFSET and FOR UPDATE/SHARE on it raise 0A000, as in PostgreSQL |
| regexp_count, regexp_instr, regexp_like | ❌ Not supported | Regex *operators* (`~`, `~*`, SIMILAR TO) work |
| Return OLD and NEW values from modified rows | ❌ Not supported | |
| Row-wise comparison | ❌ Not supported | Row constructors `(a,b) < (c,d)` fail to translate |
| SELECT ... FOR UPDATE/SHARE | ❌ Not supported | Rejected |
| SELECT FOR NO KEY UPDATE/SELECT FOR KEY SHARE lock modes | ❌ Not supported | Rejected |
| interval data type | 🟡 Partial | Registered type, stored as PostgreSQL stores it; input of every `interval_in` form, the postgres output style, the comparisons and the arithmetic operators of `pg_operator`, `age`, `justify_*` and `make_interval`. No type modifier, no array, no `sum` or `avg` over a window; see the date and time paragraph above. |
| SYSTEM_USER | ❌ Not supported | current_user, current_role and session_user are supported |
| TABLE statement | ✅ Supported | |
| Underscores (_) for thousands separators | ✅ Supported | |
| unnest/array_agg | 🟡 Partial | array_agg works; unnest works in FROM with up to 100 arrays, and not in the select list. `unnest(a, b)` needs a column alias list that gives its columns different names, because two columns named `unnest` are rejected |
| Upsert (INSERT ... ON CONFLICT DO ...) | ✅ Supported | DO NOTHING and DO UPDATE SET ... (with EXCLUDED and conflict targets) |
| Window functions | 🟡 Partial | Aggregate window functions (COUNT/SUM/AVG/MIN/MAX OVER), row_number, PARTITION BY/ORDER BY, frame clauses, and named WINDOW clauses work; rank, dense_rank, lag, lead, etc. are not implemented |
| WITHIN GROUP clause | 🟡 Partial | Supports mode(), percentile_cont(), and percentile_disc() with one ORDER BY expression; DESC is not supported; NULLS FIRST/LAST is accepted and has no effect because these functions skip NULLs |
| WITH ORDINALITY clause | 🟡 Partial | Works on generate_series(), unnest(), json_each(), current_schema(), current_database(), version(), and on json_to_record / json_to_recordset and their jsonb_ variants in `ROWS FROM (f(...) AS (...))`; rejected on other functions and on ROWS FROM with several functions. Two columns with the same name, as in `generate_series(1, 2) WITH ORDINALITY AS ordinality`, are rejected. The ordinality column has type `integer`; in PostgreSQL it is `bigint` |
| WITH queries (Common Table Expressions) | ✅ Supported | Including WITH RECURSIVE; MATERIALIZED hints accepted |
| Writable WITH queries (Common Table Expressions) | ❌ Not supported | "CTE query is not a SELECT statement" |

## Data Definition Language (DDL)

| Feature | Status | Notes |
|---------|--------|-------|
| ALTER object IF EXISTS | 🟡 Partial | ALTER TABLE IF EXISTS ... OWNER TO skips a missing table; for the other subcommands it works when the table exists, but a missing table still errors instead of being skipped |
| ALTER TABLE ... ADD UNIQUE/PRIMARY KEY USING INDEX | ❌ Not supported | Rejected with 0A000 |
| ALTER TABLE ... SET ACCESS METHOD | ❌ Not supported | |
| ALTER TABLE ... SET LOGGED / UNLOGGED | ❌ Not supported | |
| Changing column types (ALTER TABLE .. ALTER COLUMN TYPE) | ❌ Not supported | Translates but breaks at execution ("no such column" on subsequent use) |
| CREATE ACCESS METHOD | ❌ Not supported | |
| CREATE TABLE ... (LIKE) with foreign tables, views and composite types | ❌ Not supported | LIKE rejected |
| DROP object IF EXISTS | ✅ Supported | TABLE, INDEX, VIEW, MATERIALIZED VIEW, TYPE, DOMAIN, SEQUENCE, SCHEMA |
| ON COMMIT clause for CREATE TEMPORARY TABLE | ❌ Not supported | Rejected, like TEMP itself |
| REINDEX CONCURRENTLY | ❌ Not supported | REINDEX not supported at all |
| Stored generated columns | 🟡 Partial | GENERATED ALWAYS AS (...) STORED, including ADD COLUMN; the type of the expression is not checked against the column type at CREATE, so a mismatch fails at INSERT instead; immutability is checked against a list of known non-immutable functions, and date/time casts and functions are checked using the declared types of the columns they read; `+`, `-`, `||` and casts to text or date/time types need the type of their operands, which is known for a literal, a cast, a column of the table being created, and the result of an operator with a known type rule, so any other operand (a function result, a `CASE` or `COALESCE`, or any column in `ADD COLUMN`) is rejected as not supported (0A000); a generated column of an array type, or one whose expression reads an array column, is rejected with 42601; numeric, varchar(n), smallint, bigint, uuid, enum and other scalar types are allowed and check or convert their values; an expression that uses `->` or `->>` fails with `0A000`; `@>` and `<@` compare arrays only, so they return NULL for jsonb values |
| Temporal constraints | ❌ Not supported | |
| Temporary tables (CREATE TEMP TABLE) | ❌ Not supported | Rejected (UNLOGGED is accepted and creates an ordinary table) |
| Typed tables | ❌ Not supported | |
| Virtual generated columns | ❌ Not supported | GENERATED ... AS rejected |

## Performance

| Feature | Status | Notes |
|---------|--------|-------|
| Abbreviated keys | ❌ Not supported | |
| Asynchronous commit | ❌ Not supported | |
| Asynchronous I/O (AIO) | ❌ Not supported | |
| Automatic plan invalidation | ❌ Not supported | |
| Background checkpointer | ❌ Not supported | |
| Background writer | ❌ Not supported | |
| Base backup throttling | ❌ Not supported | |
| CREATE STATISTICS - most-common values (MCV) statistics | ❌ Not supported | |
| CREATE STATISTICS - multicolumn | ❌ Not supported | |
| CREATE STATISTICS - "OR" and "IN/ANY" statistics | ❌ Not supported | |
| Cross datatype hashing support | ❌ Not supported | |
| Distributed checkpointing | ❌ Not supported | |
| Foreign keys marked as NOT VALID | ❌ Not supported | NOT VALID rejected on every constraint; so are MATCH FULL/PARTIAL and ON DELETE SET NULL/DEFAULT (columns) |
| Frozen page map | ❌ Not supported | |
| Full text search | ❌ Not supported | tsvector/tsquery degrade to TEXT |
| Hash aggregation can use disk | ❌ Not supported | |
| Hashing support for DISTINCT/UNION/INTERSECT/EXCEPT | ❌ Not supported | |
| Hashing support for FULL OUTER JOIN, LEFT OUTER JOIN and RIGHT OUTER JOIN | ❌ Not supported | |
| Heap Only Tuples (HOT) | ❌ Not supported | |
| Improved performance for sorts exceeding working memory | ❌ Not supported | |
| Improved window function performance | ❌ Not supported | |
| Incremental sort | ❌ Not supported | |
| Incremental sort for SELECT DISTINCT | ❌ Not supported | |
| Incremental sort for window functions | ❌ Not supported | |
| Inlined WITH queries (Common Table Expressions) | ❌ Not supported | |
| Inlining of SQL functions | ❌ Not supported | |
| Just-in-Time (JIT) compilation for expression evaluation and tuple deforming | ❌ Not supported | |
| Load balancing for libpq / psql | ❌ Not supported | |
| LZ4 compression for TOAST tables | ❌ Not supported | |
| Multi-core scalability for read-only workloads | ❌ Not supported | |
| Multiple temporary tablespaces | ❌ Not supported | |
| Outer join reordering | ❌ Not supported | |
| Parallel bitmap heap scans | ❌ Not supported | |
| Parallel FULL and RIGHT joins | ❌ Not supported | |
| Parallel full table scans (sequential scans) | ❌ Not supported | |
| Parallel hash joins | ❌ Not supported | |
| Parallel JOIN, aggregate | ❌ Not supported | |
| Parallel merge joins | ❌ Not supported | |
| Parallel query | ❌ Not supported | |
| Parallel "SELECT DISTINCT" | ❌ Not supported | |
| Partial sort capability (top-n sorting) | ❌ Not supported | |
| Query pipelining | ❌ Not supported | |
| Reduced lock levels for ALTER TABLE commands | ❌ Not supported | |
| SELECT ... FOR UPDATE/SHARE NOWAIT | ❌ Not supported | Rejected |
| Set costs specific to TABLESPACEs | ❌ Not supported | |
| Shared row level locking | ❌ Not supported | |
| SIMD support for ARM | ❌ Not supported | |
| SIMD support for x86 | ❌ Not supported | |
| SKIP LOCKED clause | ❌ Not supported | Rejected |
| Synchronized sequential scanning | ❌ Not supported | |
| TABLESAMPLE clause | ❌ Not supported | Translation error |
| Tablespaces | ❌ Not supported | |
| Unlogged tables | ❌ Not supported | |
| WAL buffer auto-tuning | ❌ Not supported | |

## JSON

| Feature | Status | Notes |
|---------|--------|-------|
| Improved set of JSON functions and operators | ❌ Not supported | |
| JSONB data type | 🟡 Partial | A value is checked and stored as PostgreSQL's jsonb input and output functions do: one field of each name, the fields in jsonb's order, numbers as numeric writes them, and the jsonb output format (`{"a": 1, "b": 2}`). A cast to `jsonb[]` checks and stores each element so, and gives an array of jsonb. Casts follow PostgreSQL's pg_cast rows. Input nested deeper than 1000 levels fails with `54001`, where PostgreSQL's limit depends on `max_stack_depth`. `=`, UNIQUE and DISTINCT compare the stored text, so `'1'::jsonb = '1.0'::jsonb` is false where PostgreSQL gives true, and ORDER BY a jsonb column fails. A value that an older version stored in the binary form of SQLite's jsonb() is not converted: writing one fails with `0A000`, and reading a stored one gives its bytes |
| JSONB operators `->` and `->>` | 🟡 Partial | `->` and `->>` work: a text key is the name of a field, not a JSON path, and of two fields with the same name the last one counts. `->>` returns text, and it writes a number as jsonb does (`1e2` as `100`), where PostgreSQL's json keeps the text of the input. A number with more digits than numeric allows makes `->>` fail with `22003`, where PostgreSQL fails when it makes the jsonb value. `->` returns a value of the type of the document, json or jsonb. A string literal on the left of `->` is read as json, where PostgreSQL fails with `42725`. The types of the operands are checked for each value when the query runs: a text left operand and a bigint key work, and a table without rows gives no error, where PostgreSQL reports `42883`. An integer key on a scalar returns NULL, as PostgreSQL does for json. For jsonb, PostgreSQL reads a scalar as an array of one element: `'"x"'::jsonb ->> 0` is `x`. A `CREATE INDEX` or a stored generated column that uses `->` or `->>` fails with `0A000` |
| JSONB operators `@>` and `<@` | 🟡 Partial | `@>` and `<@` compare jsonb values as PostgreSQL does when neither operand is an array. A json or text value is compared as jsonb too, where PostgreSQL has no `@>` for it and fails with `42883`, and two string literals are compared as jsonb, where PostgreSQL fails with `42725`. Two values that are arrays and not JSON documents are compared as arrays: a column of a VALUES list or of a table that CREATE TABLE AS made has no array type, and two string literals such as `'{a}'` are not JSON. Thus `'{}'::jsonb @> '{a}'` is false, because `{}` is also an empty array, where PostgreSQL fails with `22P02`. An index expression and a stored generated column use the array function for `@>` and `<@`, which returns NULL for jsonb values |
| JSONB operators `#>` and `#>>` | 🟡 Partial | `#>` and `#>>` find the value at a path of field names and array indexes, and return it as `->` and `->>` do. A text value on the right is read as a text array literal, where PostgreSQL fails with `42883`. An unquoted element with a space inside, such as `{- 1}`, fails with `22P02`, and an array literal with two dimensions is read as an array with one dimension. Two string literals around `#>` or `#>>` work, where PostgreSQL fails with `42725`; `#>` reads the left one as json. A `CREATE INDEX` or a stored generated column that uses `#>` or `#>>` fails with `0A000` |
| JSONB operators `?`, `?\|` and `?&` | 🟡 Partial | `?`, `?\|` and `?&` test the keys at the top level. A json or text value is read as jsonb for these operators too, where PostgreSQL has them only for jsonb and fails with `42883`. The right operand of `?` is read as text, so `j ? 1` tests the key `1`, where PostgreSQL fails with `42883`. A text value on the right of `?\|` and `?&` is read as a text array literal, where PostgreSQL fails with `42883`. An unquoted element with a space inside, such as `{- 1}`, fails with `22P02`, and an array literal with two dimensions is read as an array with one dimension. A `CREATE INDEX` or a stored generated column that uses `?`, `?\|` or `?&` fails with `0A000` |
| JSONB operator `@@` | ❌ Not supported | It fails to translate |
| JSONB operator `-` | 🟡 Partial | `-` deletes from jsonb values. The rows of `jsonb - x` in pg_operator take a text, an integer or a text array on the right, so another right operand, such as a boolean, a uuid, a bigint, a json or a jsonb value, fails with `42883`, as in PostgreSQL. A parameter is read as text, as in PostgreSQL. A function result that has no type in core, such as `count(*)`, is read as text too, where PostgreSQL fails with `42883`. Another value that has no type in core, such as a scalar subquery, goes to `jsonb_delete` as it is, and the function chooses by the value what it deletes. A CHECK constraint that uses `-` on a jsonb value fails at CREATE TABLE with `42601`. A call of `jsonb_delete` by name fails with `42883`, where PostgreSQL runs it, because tursopg cannot check the types of its arguments |
| JSONB-modifying operators and functions | ❌ Not supported | `\|\|` joins the texts of two jsonb values. `#-`, `jsonb_set`, `jsonb_insert` and the other functions that modify jsonb are not supported |
| JSONB subscripting | ❌ Not supported | |
| JSON data type | ✅ Supported | A value is stored as it is written, with its spaces, and only its syntax is checked, as in PostgreSQL. A cast to `json[]` checks each element so, and gives an array of json. Casts follow PostgreSQL's pg_cast rows. A json column, or a column of a domain over json, cannot be a column of an index, a UNIQUE constraint or a PRIMARY KEY: the statement fails with 42704, as in PostgreSQL |
| array_to_json | ✅ Supported | |
| json_array_length / jsonb_array_length | ✅ Supported | |
| to_json / to_jsonb / row_to_json | 🟡 Partial | A value is written by its type, as PostgreSQL writes it; to_jsonb uses the jsonb output format. The row of a table, as `to_json(t)`, `to_json(t.*)` or `row_to_json(t [, pretty])`, is written as a JSON object, and is NULL when an outer join left it out. The row of a subquery, a view or a table without a rowid that an outer join can leave out fails with `0A000` |
| json_strip_nulls | 🟡 Partial | Input nested deeper than 1000 levels errors with `stack depth limit exceeded`, where PostgreSQL's limit depends on `max_stack_depth`; a text or jsonb argument is accepted, where PostgreSQL only takes json; `jsonb_strip_nulls` is not supported |
| json_each | 🟡 Partial | Returns `key` (text) and `value` (json), accepts WITH ORDINALITY and column aliases. The wire protocol describes `value` as `text` (OID 25), where PostgreSQL describes it as `json` (OID 114). Input nested deeper than 1000 levels errors with `stack depth limit exceeded`, where PostgreSQL's limit depends on `max_stack_depth`; a text or jsonb argument is accepted, where PostgreSQL only takes json. `jsonb_each`, `json_each_text`, `jsonb_each_text` and the other functions that return members are not supported |
| Table functions of SQLite (json_tree, completion, ...) | ❌ Not supported | Refused with `0A000` as a function in FROM; PostgreSQL has no such function and reports `42883`. The `pragma_*` functions work and check the privilege of the PRAGMA |
| json_to_record / json_to_recordset (and jsonb_ variants) | 🟡 Partial | Work with a column definition list, after the alias or inside ROWS FROM (); WITH ORDINALITY works on the ROWS FROM form; ROWS FROM with several functions is not supported; error messages for malformed input differ from PostgreSQL; a json column drops whitespace (`{"y": 2}` comes back as `{"y":2}`); an array column (`int[]`) accepts only an array literal string such as `"{1,2}"`, not a JSON array |
| SQL/JSON constructors | ❌ Not supported | |
| SQL/JSON: datetime() | ❌ Not supported | |
| SQL/JSON IS JSON | ❌ Not supported | |
| SQL/JSON JSON_TABLE | ❌ Not supported | |
| SQL/JSON path expressions | ❌ Not supported | |
| SQL/JSON query functions | ❌ Not supported | |

## Partitioning & Inheritance

| Feature | Status | Notes |
|---------|--------|-------|
| Accelerated partition pruning | ❌ Not supported | |
| Declarative table partitioning | ❌ Not supported | PARTITION BY / PARTITION OF rejected |
| Default partition | ❌ Not supported | |
| Foreign key references for partitioned tables | ❌ Not supported | |
| Foreign table inheritance | ❌ Not supported | |
| Partitioning by a hash key | ❌ Not supported | |
| Partition pruning during query execution | ❌ Not supported | |
| Support for PRIMARY KEY, FOREIGN KEY, indexes, and triggers on partitioned tables | ❌ Not supported | |
| Table inheritance (INHERITS) | ❌ Not supported | INHERITS rejected |
| Table partitioning | ❌ Not supported | PARTITION BY / PARTITION OF rejected |
| UPDATE on a partition key | ❌ Not supported | |

## Views & Materialized Views

| Feature | Status | Notes |
|---------|--------|-------|
| Materialized views | ✅ Supported | Incrementally maintained (live, DBSP-based) — always fresh, unlike PostgreSQL snapshots; REFRESH MATERIALIZED VIEW is accepted as a no-op; WITH NO DATA (on CREATE or REFRESH) is rejected |
| Materialized views with concurrent refresh | 🟡 Partial | Moot: views are always fresh; REFRESH (CONCURRENTLY) is a no-op |
| SECURITY INVOKER views | ❌ Not supported | |
| Temporary VIEWs | ❌ Not supported | Rejected |
| Updatable views | ❌ Not supported | |
| WITH CHECK clause | ❌ Not supported | |

## Replication

Replication is not supported.

## Backup, Restore, & Data Integrity

Backup and restore is not supported.

## Upgrade

Upgrade is not supported.

## Data Import & Export

| Feature | Status | Notes |
|---------|--------|-------|
| COPY table FROM 'file' (text format) | ✅ Supported | DELIMITER (one character), NULL string, HEADER (not HEADER MATCH), column lists, backslash escapes, `\.` end-of-data marker; atomic (rolls back on malformed rows); other options rejected |
| COPY table TO STDOUT | ✅ Supported | Simple query protocol, text format; column lists, search_path lookup, COPY text escaping; excludes generated columns by default and rejects them in explicit lists; database reads use blocking helpers, rows are sent one at a time |
| COPY FROM STDIN | ❌ Not supported | Rejected with an error |
| COPY FROM ... WHERE | ❌ Not supported | Rejected |
| COPY ... ON_ERROR | ❌ Not supported | Rejected |
| COPY with arbitrary SELECT | ❌ Not supported | COPY TO requires a plain table |
| CSV support for COPY | ❌ Not supported | `FORMAT csv` and `FORMAT binary` rejected with an error |

## Configuration Management

| Feature | Status | Notes |
|---------|--------|-------|
| SET / SHOW configuration parameters | 🟡 Partial | Only search_path and custom parameters; other parameters are rejected, except SET to a value matching existing behaviour (see SET / SHOW / RESET above) |
| Custom configuration parameters (`app.user_id`) | 🟡 Partial | In server mode, all clients share the values |
| DISCARD | 🟡 Partial | Only `DISCARD ALL`, which resets every parameter and forgets `currval` values. In server mode it does not drop the client's protocol-level prepared statements, and it resets the parameters of all clients |
| ALTER SYSTEM | ❌ Not supported | |
| Fractional input for "integer" values | ❌ Not supported | |
| Include directives for pg_hba.conf and pg_ident.conf | ❌ Not supported | |
| Per user/database server configuration settings | ❌ Not supported | |
| pg_config system view | ❌ Not supported | |
| Regular expression matching in pg_hba.conf and pg_ident.conf | ❌ Not supported | |

## Security

| Feature | Status | Notes |
|---------|--------|-------|
| Authentication (any method) | ❌ Not supported | The wire server trusts every connection; no password, MD5, SCRAM, or certificate checks |
| Channel binding for SCRAM authentication | ❌ Not supported | |
| Client can require SCRAM channel binding | ❌ Not supported | |
| Client-specified requirements for authentication | ❌ Not supported | |
| Column level permissions | ❌ Not supported | |
| Default permissions | ❌ Not supported | |
| Direct TLS negotiation ("sslnegotiation") | ❌ Not supported | |
| FIPS mode validation | ❌ Not supported | |
| GRANT/REVOKE ON ALL TABLES/SEQUENCES/FUNCTIONS | 🟡 Partial | `GRANT` and `REVOKE ... ON ALL TABLES IN SCHEMA` and `... ON ALL SEQUENCES IN SCHEMA` change the privileges in each relation's `pg_class.relacl`; functions are not supported |
| GSSAPI client and server-side encryption | ❌ Not supported | |
| GSSAPI support | ❌ Not supported | |
| Kerberos credential delegation | ❌ Not supported | |
| krb5 authentication (without gssapi) | ❌ Not supported | |
| Large object access controls | ❌ Not supported | |
| LDAP server discovery | ❌ Not supported | |
| Multifactor authentication via valid client SSL/TLS certificate | ❌ Not supported | |
| Native LDAP authentication | ❌ Not supported | |
| Native RADIUS authentication | ❌ Not supported | |
| OAuth authentication / authorization | ❌ Not supported | |
| Per user/database connection limits | ❌ Not supported | |
| Predefined roles | ❌ Not supported | |
| Privileges for setting configuration parameters | ❌ Not supported | |
| ROLES | 🟡 Partial | `CREATE ROLE name` with the options `BYPASSRLS`, `NOBYPASSRLS`, `INHERIT`, `NOINHERIT` and `NOLOGIN`, `SET [LOCAL] ROLE`, `RESET ROLE`, `SHOW role`; `GRANT role TO role` and `REVOKE role FROM role` by a superuser, shown in `pg_auth_members`, without `WITH ADMIN`, `WITH INHERIT`, `WITH SET`, `GRANTED BY` or `CASCADE`; a role may `SET ROLE` to the roles it is a member of, and with `INHERIT` has their privileges, acts as the owner of what they own, and is subject to their row-level security policies; roles that are not superusers may read and write the tables they own or were granted `SELECT`, `INSERT`, `UPDATE` and `DELETE` on, with SELECT also needed when a write reads the table's columns, and call `nextval` with `USAGE` or `UPDATE` and `setval` with `UPDATE` on the sequence, create tables, sequences, indexes and functions in a schema that they have `CREATE` on, but not types or domains, which are refused with 0A000, and not change the schema they do not own; `GRANT` and `REVOKE` of privileges on whole tables and sequences, `ALL` included, change `pg_class.relacl`; `GRANT` and `REVOKE` of `USAGE` and `CREATE` on schemas change `pg_namespace.nspacl`, which starts as in PostgreSQL 15 and later (`public` owned by `pg_database_owner`, with `USAGE` for `PUBLIC`), and are refused with 0A000 on `pg_catalog`, `information_schema` and `pg_toast`; a role that is not a superuser needs `USAGE` on a schema to look up a table, sequence, function or type in it, and the search path leaves out the schemas that it has no `USAGE` on; renaming or indexing a table, and giving it to a new owner, need `CREATE` on its schema as in PostgreSQL; `TRUNCATE` needs the `TRUNCATE` privilege; `CREATE TABLE` and `ALTER TABLE ... ADD FOREIGN KEY` need the `REFERENCES` privilege on the table that a foreign key references; the `TRIGGER` privilege lets a role create a trigger on the table, and the `MAINTAIN` privilege lets a role do nothing yet; `pg_roles` lists the built-in `postgres` superuser, `pg_database_owner`, and created roles; `DROP ROLE` and `DROP ROLE IF EXISTS` by a superuser, which fail while the role owns a relation, has privileges on one or on a schema, or is a policy's role, and drop its memberships; roles belong to one database file, not to the whole server as in PostgreSQL |
| Row-level security | 🟡 Partial | `ALTER TABLE ... ENABLE/DISABLE ROW LEVEL SECURITY` works and is shown in `pg_class.relrowsecurity`; `CREATE POLICY` and `DROP POLICY` work, with permissive and restrictive `USING` policies limiting what roles read; `UPDATE` and `DELETE` change only the rows the policies of the command allow, with the `SELECT` policies too when the statement reads columns, and new rows of `INSERT` and `UPDATE` must pass `WITH CHECK`, and the `SELECT` policies with `RETURNING`, or the statement fails with 42501; `TRUNCATE` is not subject to policies, as in PostgreSQL; `INSERT ... ON CONFLICT DO UPDATE` checks the conflicting row against the `UPDATE` and `SELECT` policies and fails if it does not pass; a new row is checked after its `NOT NULL` constraints instead of before; `pg_policy` lists the policies, with conditions printed as PostgreSQL's `pg_get_expr` prints them for common forms and as `CREATE POLICY` wrote them otherwise, and so does `pg_policies`; policies cannot use subqueries with `FROM`, and the columns they use cannot be renamed or dropped; `FORCE ROW LEVEL SECURITY` is not supported; views apply it as the view's owner, except that a superuser reading a view sees every row |
| SCRAM-SHA-256 authentication | ❌ Not supported | |
| Search+bind mode operation for LDAP authentication | ❌ Not supported | |
| security_barrier option on views | ❌ Not supported | |
| Security Service Provider Interface (SSPI) | ❌ Not supported | |
| SHA-2 encryption for password hashing | ❌ Not supported | |
| SSL certificate validation in libpq | ❌ Not supported | |
| SSL client certificate authentication | ❌ Not supported | |
| SSPI authentication via GSSAPI | ❌ Not supported | |
| Support using the client's OS trusted CA | ❌ Not supported | |
| TLS v1.3 cipher suite allowlisting | ❌ Not supported | |

## Transactions and Visibility

| Feature | Status | Notes |
|---------|--------|-------|
| Cursors | ❌ Not supported | DECLARE/FETCH/MOVE not translated |
| Savepoints | ✅ Supported | SAVEPOINT, RELEASE, ROLLBACK TO |
| Serializable Snapshot Isolation | ❌ Not supported | BEGIN ISOLATION LEVEL SERIALIZABLE is rejected |
| Two-phase commit | ❌ Not supported | PREPARE TRANSACTION rejected |
| Updatable cursors | ❌ Not supported | |

## VACUUM and Maintenance

| Feature | Status | Notes |
|---------|--------|-------|
| VACUUM / ANALYZE statements | ❌ Not supported | Rejected with an error |
| Inserted data can trigger autovacuum | ❌ Not supported | |
| Integrated autovacuum daemon | ❌ Not supported | |
| Page freezing optimizations | ❌ Not supported | |
| Parallelized VACUUM for indexes | ❌ Not supported | |
| Parallel vacuumdb jobs | ❌ Not supported | |
| Radix tree memory structure for vacuum | ❌ Not supported | |
| Vacuum "emergency mode" | ❌ Not supported | |
| Visibility map for vacuuming | ❌ Not supported | |

## Foreign Data Wrappers

| Feature | Status | Notes |
|---------|--------|-------|
| Certificate authentication with postgres_fdw | ❌ Not supported | |
| CREATE FOREIGN TABLE ... LIKE | ❌ Not supported | |
| Foreign data wrapper query parallelism | ❌ Not supported | |
| Foreign data wrappers | ❌ Not supported | |
| Foreign tables | ❌ Not supported | |
| IMPORT FOREIGN SCHEMA | ❌ Not supported | |
| Import foreign table partitions | ❌ Not supported | |
| Parallel query execution on remote databases | ❌ Not supported | |
| postgres_fdw parallel commit | ❌ Not supported | |
| postgres_fdw pushdown | ❌ Not supported | |
| postgres_fdw SCRAM authentication passthrough | ❌ Not supported | |
| PostgreSQL Foreign Data Wrapper | ❌ Not supported | |
| Writable Foreign Data Wrappers | ❌ Not supported | |

## Custom Functions, Stored Procedures, & Triggers

| Feature | Status | Notes |
|---------|--------|-------|
| ALTER TABLE ENABLE/DISABLE TRIGGER | ❌ Not supported | |
| ALTER TABLE / ENABLE REPLICA TRIGGER/RULE | ❌ Not supported | |
| BEGIN ATOMIC function bodies | ❌ Not supported | |
| CALL syntax for executing procedures | ❌ Not supported | |
| CREATE FUNCTION | 🟡 Partial | Only `LANGUAGE sql` functions that return one value and whose body, given with `AS`, is one `SELECT` of one expression without `FROM`: the function is inlined where it is called, so it cannot return a set, modify data, call itself or have a subquery in its body. Also trigger functions in `LANGUAGE plpgsql` whose body only returns NEW, OLD or NULL. A body without RETURN is refused with 0A000. Not supported: `SECURITY DEFINER`, `STRICT` with parameters, `SET`, `SUPPORT`, `TRANSFORM`, `WINDOW`, parameter defaults, `OUT` and `VARIADIC` parameters, polymorphic and array types, a function with the name and number of arguments of a built-in function of tursopg or PostgreSQL, a function in `pg_catalog` or `information_schema`, and two functions of a schema with the same name and number of arguments. The types of the arguments choose the function of a call in a statement, as in PostgreSQL: among the functions that the schemas of the search path define with the name, and a call with an argument that has no implicit cast to the type of the parameter fails with 42883. A function is chosen only from types that are PostgreSQL's. An argument without such a type is passed to the only function of the name, and is refused with 0A000 when schemas define the name with different parameter types: a column of a table function, a role keyword such as `CURRENT_USER`, and the result of a function or an operator that tursopg types as the engine does, such as `lower(x)` and `x || 'z'`. The statement that creates a table, an index or a function checks the calls in it in this way. When a stored DEFAULT, CHECK constraint or index expression runs later, and for a call in the body of another function or in a policy, the types of the arguments are not checked, and a name that schemas define with different parameter types fails with 0A000. Only a superuser creates, replaces and drops functions; every role may call one. See MANUAL.md |
| DROP FUNCTION | 🟡 Partial | The argument list selects a function by the names of the types of its parameters, without their schema. The drop fails with `2BP01` for a built-in function of PostgreSQL, and while a default, a `CHECK` constraint, a view or a trigger calls the function. `CASCADE` drops the triggers that execute the function, without a NOTICE, and fails with `0A000` when another object calls the function, because tursopg cannot drop that object too. See MANUAL.md |
| CREATE TRIGGER / DROP TRIGGER | 🟡 Partial | `CREATE TRIGGER name BEFORE { INSERT \| UPDATE \| DELETE } ON table FOR EACH ROW EXECUTE { FUNCTION \| PROCEDURE } f(arguments)` stores the trigger in `pg_trigger`. A statement that fires the trigger runs its function for each row: `RETURN NEW` keeps the row, `RETURN OLD` keeps the old row of an UPDATE, and `RETURN NULL` skips the row and the later triggers of the row. On a table with an integer primary key, a BEFORE UPDATE trigger whose function returns OLD fails with `0A000`, because a trigger cannot keep the old key of the row. When a BEFORE trigger of a child table skips the row of a foreign key action, such as `ON DELETE CASCADE` or `ON UPDATE CASCADE`, tursopg fails the statement with `23503`, where PostgreSQL completes it and keeps the child row without its parent. `TRUNCATE` fires no trigger, as in PostgreSQL. Refused with `0A000`: AFTER, INSTEAD OF, FOR EACH STATEMENT (the default without FOR EACH), TRUNCATE, more than one event, UPDATE OF, WHEN, REFERENCING, CONSTRAINT TRIGGER, OR REPLACE, a trigger on a temporary table, and a built-in trigger function. `DROP TRIGGER [IF EXISTS] name ON table`. `DROP TABLE` drops the triggers of the table. No NOTICE names what `IF EXISTS` skips. See MANUAL.md |
| Column level triggers | ❌ Not supported | |
| CREATE PROCEDURE syntax for SQL stored procedures | ❌ Not supported | |
| Event triggers | ❌ Not supported | |
| FILTER clause for aggregate functions | ✅ Supported | |
| ORDER BY support within aggregates | ❌ Not supported | Silently dropped |
| Per function GUC settings | ❌ Not supported | |
| Per function statistics | ❌ Not supported | |
| RETURN QUERY EXECUTE | ❌ Not supported | |
| RETURNS TABLE | ❌ Not supported | |
| Statement level triggers | ❌ Not supported | Refused with `0A000` |
| Statement level TRUNCATE triggers | ❌ Not supported | |
| Triggers on views | ❌ Not supported | |
| Variadic functions | ❌ Not supported | VARIADIC arguments rejected |
| WHEN clause for CREATE TRIGGER | ❌ Not supported | Refused with `0A000` |

## Procedural Languages

| Feature | Status | Notes |
|---------|--------|-------|
| Procedural languages (PL/pgSQL, PL/Python, ...) | 🟡 Partial | Only trigger functions in PL/pgSQL whose body only returns NEW, OLD or NULL, which BEFORE ROW triggers run. CREATE FUNCTION of other PL/pgSQL functions, in other languages, and DO are rejected with an error. See MANUAL.md |
| CASE in pl/pgsql | ❌ Not supported | |
| CONTINUE statement for PL/pgSQL | ❌ Not supported | |
| CREATE TRANSFORM | ❌ Not supported | |
| DO statement for pl/perl | ❌ Not supported | |
| DO statement for pl/pgsql | ❌ Not supported | |
| EXCEPTION support in PL/pgSQL | ❌ Not supported | |
| EXECUTE USING in PL/pgSQL | ❌ Not supported | |
| FOREACH IN ARRAY in pl/pgsql | ❌ Not supported | |
| IN/OUT/INOUT parameters for pl/pgsql and PL/SQL | ❌ Not supported | |
| Named parameters | ❌ Not supported | Named arguments in calls, such as `jsonb_path_exists(j, p, silent => true)`, are rejected |
| Non-superuser language creation | ❌ Not supported | |
| pl/pgsql installed by default | 🟡 Partial | `pg_language` lists `plpgsql`. `pg_extension` does not list it |
| Polymorphic functions | ❌ Not supported | |
| Python 3 support for pl/python | ❌ Not supported | |
| Qualified function parameters | ❌ Not supported | |
| Query parallelism for RETURN QUERY | ❌ Not supported | |
| RETURN QUERY in pl/pgsql | ❌ Not supported | |
| ROWS and COST specification for functions | ❌ Not supported | |
| Scrollable and updatable cursor support for pl/pgsql | ❌ Not supported | |
| SQLERRM/SQLSTATE for pl/pgsql | ❌ Not supported | |
| Unicode object support in PL/python | ❌ Not supported | |
| User defined exceptions | ❌ Not supported | |
| Validator function for pl/perl | ❌ Not supported | |

## Extensions

| Feature | Status | Notes |
|---------|--------|-------|
| CREATE EXTENSION .. CASCADE | ❌ Not supported | |
| Extension installation | ❌ Not supported | CREATE EXTENSION not translated |
| Trusted extensions | ❌ Not supported | |

## Internationalisation

| Feature | Status | Notes |
|---------|--------|-------|
| Built-in, platform independent immutable collation | ❌ Not supported | |
| casefold | ❌ Not supported | |
| Column-level collation support | ❌ Not supported | Binary collations (C, POSIX, ucs_basic, default) are accepted, as Turso compares text byte-wise; any other COLLATE is rejected |
| Database level collation | ❌ Not supported | |
| Default ICU collations for clusters/databases | ❌ Not supported | |
| EUC_JIS_2004 / SHIFT_JIS_2004 support | ❌ Not supported | |
| ICU collations | ❌ Not supported | |
| LIKE comparisons for nondeterministic collations | ❌ Not supported | |
| Multibyte encoding support, incl. UTF8 | 🟡 Partial | UTF-8 only (Turso native encoding); no other server encodings |
| Multiple language support | ❌ Not supported | |
| Nondeterministic collations | ❌ Not supported | |
| pg_unicode_fast collation | ❌ Not supported | |
| Unicode string literals and identifiers | ❌ Not supported | |
| UTF8 support on Windows | ❌ Not supported | |

## Client Applications

| Feature | Status | Notes |
|---------|--------|-------|
| psql-style REPL | 🟡 Partial | `tursopg` (not psql itself); supports `\d[+]`, `\dt[+]`, `\di`, `\dv`, `\dn`, `\dT`, `\du`/`\dg`, `\df`, `\l`, `\x`, `\timing`, `\echo`, `\conninfo`, `\?`, `\q`, and interactive `quit`/`exit`; no `\copy`, `\i`, `\e`, `\set`, `\pset`, `\g`, `\watch` |
| pgbench | ❌ Not supported | |
| pg_combinebackup | ❌ Not supported | |
| pg_createsubscriber | ❌ Not supported | |
| pg_prewarm | ❌ Not supported | |
| pg_rewind | ❌ Not supported | |
| pg_standby | ❌ Not supported | |
| pg_upgrade | ❌ Not supported | |
| pg_waldump | ❌ Not supported | |
| pg_walsummary | ❌ Not supported | |
| pg_xlogdump | ❌ Not supported | |
| psql \bind | ❌ Not supported | |
| psql \dconfig | ❌ Not supported | |
| psql pipeline queries | ❌ Not supported | |
| psql named prepared statements | 🟡 Partial | SQL-level PREPARE, EXECUTE and DEALLOCATE work when every parameter is written in PREPARE with the type oid, as pg_dump does, and each EXECUTE argument is a literal constant or a signed number. A parameter of another type is refused, because the query is compiled without the types of its parameters. A statement named in PREPARE and one named in a Parse message are separate sets, so a name can be used in both |
| Version aware psql | ❌ Not supported | |

## Additional Modules (contrib)

| Feature | Status | Notes |
|---------|--------|-------|
| adminpack | ❌ Not supported | |
| auth_delay | ❌ Not supported | |
| auto_explain | ❌ Not supported | |
| btree_gin | ❌ Not supported | |
| btree_gist | ❌ Not supported | |
| citext | ❌ Not supported | |
| dblink | ❌ Not supported | |
| dblink asynchronous notification support | ❌ Not supported | |
| file_fdw | ❌ Not supported | |
| fuzzystrmatch | ❌ Not supported | |
| hstore | ❌ Not supported | |
| intarray | ❌ Not supported | |
| isn (ISBN) | ❌ Not supported | |
| KNN support for CUBE | ❌ Not supported | |
| ltree | ❌ Not supported | |
| pageinspect | ❌ Not supported | |
| passwordcheck | ❌ Not supported | |
| pg_buffercache | ❌ Not supported | |
| pg_freespacemap | ❌ Not supported | |
| pg_logicalinspect | ❌ Not supported | |
| pg_overexplain | ❌ Not supported | |
| pg_stat_statements | ❌ Not supported | |
| pgstattuple | ❌ Not supported | |
| pg_trgm | ❌ Not supported | |
| pg_trgm regular expressions indexing | ❌ Not supported | |
| pg_walinspect | ❌ Not supported | |
| seg | ❌ Not supported | |
| sepgsql | ❌ Not supported | |
| sslinfo | ❌ Not supported | |
| tablefunc | ❌ Not supported | |
| tcn | ❌ Not supported | |
| tsearch2 compatibility wrapper | ❌ Not supported | |
| unaccent | ❌ Not supported | |
| uuid-ossp | ❌ Not supported | gen_random_uuid() (core) is available |
| xml2 | ❌ Not supported | |

## Network

| Feature | Status | Notes |
|---------|--------|-------|
| Full SSL support | ❌ Not supported | SSLRequest answered with "SSL not available"; plaintext only |
| IPv6 support | 🟡 Partial | Server binds whatever address it is given, including IPv6 literals; no dual-stack handling |
| V2 client protocol | ❌ Not supported | |
| V3 client protocol | 🟡 Partial | Via pgwire: simple query and extended query (Parse/Bind/Execute/Describe/Sync) protocols; trust auth only; parameter values must be text-format; Execute row limits ignored (no portal suspension); text COPY TO STDOUT in simple queries; no COPY FROM STDIN, CancelRequest, or NotificationResponse; a simple query with several statements runs each statement in its own transaction, not in one implicit transaction block |

## Platforms

Not applicable: the Turso Postgres frontend is Rust and builds on every
platform Turso supports; PostgreSQL's platform/compiler feature entries do
not carry over.

Each built-in relation that tursopg serves has its row in `pg_class`, with
PostgreSQL 18's OID and values. The rows come from the running binary.
`pg_attribute` lists the columns of the same relations.
