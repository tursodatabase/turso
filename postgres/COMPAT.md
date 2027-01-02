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
| JOINs (INNER, LEFT, RIGHT, FULL, CROSS, NATURAL, USING) | ✅ Supported | A NATURAL JOIN or JOIN USING of two columns of different types, such as a date and a timestamp, or of a column that an earlier FULL or RIGHT JOIN merged, fails with 0A000 |
| UNION / UNION ALL / INTERSECT / EXCEPT | 🟡 Partial | Including ORDER BY/LIMIT on compounds; INTERSECT ALL / EXCEPT ALL, a set operation nested on the right (`A UNION B INTERSECT C`, `A EXCEPT (B UNION C)`) and ORDER BY/LIMIT/WITH on a parenthesized branch are rejected |
| Subqueries (FROM, IN, EXISTS, scalar) | ✅ Supported | `x op ANY (array)` and `x op ALL (array)` work with the operators of `pg_operator`, including bound text-array parameters; a string literal as the array is read as the array of the type of the value (`date_column = ANY('{2020-01-01}')`); `x IN (subquery)` compares with the `=` operator of the two types, and converts the left side or the column of the subquery as that operator needs (`oid_column IN (SELECT int_column ...)`); values that the comparison function of the operator's family finds equal match (numeric `1.0` and `1.00`, float8 `NaN` and `NaN`, interval `'1 day'` and `'24 hours'`); when the engine cannot search the values of the subquery with that operator, such as a timestamp in a subquery of timestamptz values, a float8 in a subquery of float4 values, or a comparison whose collation is not the collation of the values of the subquery, it calls the operator on each value of the subquery, and an index on the left column is not used; `x = ANY (subquery)` is `x IN (subquery)`; `x op ANY (subquery)` and `x op ALL (subquery)` work with every operator of `pg_operator` except `path @> point`, whose function is written in SQL: `path @> ANY (..)` and `path @> ALL (..)` of a subquery or an array fail with 0A000; all rows of the subquery are computed before the first one is compared, so `0 < ANY (SELECT 1/x FROM (VALUES (1), (0)) v(x))` fails with division by zero, and PostgreSQL returns true; with a row on the left side only `=` and `<>` work, and the other operators fail with 0A000; a volatile function on the left side, as in `nextval('s') < ANY (SELECT ..)`, fails with 0A000, except with IN, NOT IN and `= ANY`; an EXISTS subquery may select no columns (`EXISTS (SELECT FROM t)`), but a SELECT with no columns anywhere else is rejected |
| INSERT (column lists, multi-row VALUES, DEFAULT, DEFAULT VALUES, INSERT ... SELECT) | ✅ Supported | Without a column list, fewer values than columns go to the first columns, and the other columns get their defaults: `INSERT INTO t VALUES (1)`; a generated column has its place in the row and takes only DEFAULT, also without a column list: `INSERT INTO t VALUES (1, DEFAULT, 3)`; duplicate target columns, array-element/field targets, OVERRIDING USER VALUE and ON CONFLICT with DEFAULT VALUES are rejected |
| UPDATE (incl. FROM clause) | ✅ Supported | Multi-column `SET (a,b) = (1, 2)` and `SET (a,b) = (SELECT ...)` work, also in ON CONFLICT DO UPDATE: each value is converted to its column, a subquery with no row sets the columns to NULL, a second row fails with 21000 and a wrong count of values with 42601; a subquery that can read rows that the same statement has already changed fails with 0A000, such as `UPDATE t SET (a,b) = (SELECT u.a, u.b FROM t u WHERE u.id = t.id - 1)`; `ROW(w.*)` as the source fails with 0A000; duplicate assignments and array-element/field targets rejected |
| DELETE | 🟡 Partial | `USING` clause rejected |
| CREATE TABLE | ✅ Supported | PK, NOT NULL, UNIQUE, DEFAULT, CHECK, FK (with ON DELETE/UPDATE actions); a column named as a system column (`tableoid`, `ctid`, `xmin`, `xmax`, `cmin`, `cmax`) fails with 42701, also in ADD COLUMN, after the check of a repeated column name (42701), as in PostgreSQL; a foreign key or a CHECK without a name gets PostgreSQL's default name, such as `t_pid_fkey` or `t_s_check`, with a number when a constraint of the schema has that name, as in PostgreSQL, except that the constraints of domains do not count; the name of a CHECK also differs from the names of the CHECK constraints before it in the statement, and a later constraint of the statement with that name fails with 42710, as in PostgreSQL; the name of a foreign key differs from the names of the other constraints of the statement; the default name of a PRIMARY KEY or UNIQUE constraint, such as `t_pkey` or `t_s_key`, avoids the relations and the constraints of the schema in the same way, and the CHECK constraints of the statement; a foreign key with the name of a key of the same statement is rejected with 42710; the table keeps the name when it is renamed; a foreign key to a table or column that does not exist, a view, a sequence, an index, a system catalog, the same column twice, columns without a PRIMARY KEY or UNIQUE constraint, or a different number of columns than it has, is rejected as in PostgreSQL; a foreign key whose columns have types that PostgreSQL cannot compare with the types of the columns that it references, such as text and integer, is rejected with 42804 as in PostgreSQL; a foreign key that names the columns of a UNIQUE constraint in another order than the constraint is rejected (0A000); IF NOT EXISTS; the index of a UNIQUE constraint keeps NULLs first, where PostgreSQL keeps them last, so on a nullable column `ORDER BY` with the default NULL order sorts instead of reading the index |
| CREATE TABLE AS / SELECT INTO | 🟡 Partial | Each column gets the type, the type modifier and the collation of its result column, as in PostgreSQL, so a copy of a varchar(n) or smallint column keeps the length or range check; a result column of a type that is not in `pg_catalog`, such as an enum, a domain or an array of one, is rejected with 0A000; WITH NO DATA supported (lowered to LIMIT 0, so errors in an overridden LIMIT go unreported); explicit column list rejected; INTO on the first leaf of a compound SELECT (legal in PG) rejected; TEMP, WITH (...), TABLESPACE, USING and ON COMMIT rejected; completes with `SELECT n` like PostgreSQL, though an IF NOT EXISTS skip tags `SELECT 0` instead of `CREATE TABLE AS` |
| ALTER TABLE | 🟡 Partial | ADD/DROP COLUMN, RENAME TABLE/COLUMN, OWNER TO, ENABLE/DISABLE ROW LEVEL SECURITY work (RENAME TABLE, like CREATE INDEX, needs CREATE on the schema); one subcommand per statement; ALTER COLUMN TYPE, IF [NOT] EXISTS (except for OWNER TO) and CASCADE rejected. ALTER COLUMN SET/DROP DEFAULT and SET/DROP NOT NULL work: SET NOT NULL checks the rows first (23502), and the default gets a new pg_attrdef row; SET DEFAULT NULL keeps a pg_attrdef row, as DEFAULT NULL of CREATE TABLE does, where PostgreSQL has none. ADD CONSTRAINT works for UNIQUE, FOREIGN KEY and CHECK: it checks the rows of the table first and fails with 23505, 23503 or 23514 as PostgreSQL does, and a constraint without a name gets PostgreSQL's default name, such as `t_s_key`, `t_pid_fkey` or `t_s_check`. The rows are checked against a new foreign key also when foreign key checks are off for writes, as PostgreSQL always checks them; a foreign key to a table or columns that cannot be its key, or with key columns of types that PostgreSQL cannot compare (42804), is rejected as in CREATE TABLE; a UNIQUE constraint on a column that CREATE INDEX refuses as a key, such as a jsonb or an array column, is rejected with 0A000. ADD PRIMARY KEY, EXCLUDE, NOT NULL, NOT VALID, USING INDEX, a UNIQUE constraint on the columns of another UNIQUE or PRIMARY KEY constraint of the table, and a foreign key that names the columns of a UNIQUE constraint in another order are rejected with 0A000; DROP CONSTRAINT is rejected |
| ALTER TABLE/VIEW/MATERIALIZED VIEW/SEQUENCE/INDEX ... OWNER TO | 🟡 Partial | Changes the stored owner, which may then alter and drop the relation; a table's indexes and serial sequences move with it, ALTER INDEX changes nothing, and a serial column's sequence refuses its own OWNER TO (0A000); superuser-only for now, so an owner cannot transfer ownership |
| CREATE INDEX | ✅ Supported | UNIQUE, multi-column, partial (WHERE), expression indexes, IF NOT EXISTS; a COLLATE clause on a key, such as `s COLLATE "C"` or `(lower(s)) COLLATE "C"`, gives the key the order of that collation, `pg_index.indcollation` its oid, and `pg_get_indexdef` prints it as PostgreSQL does; a key column of type jsonb, of an array type, or of type timetz, money, bit, varbit, pg_lsn, macaddr8 or oidvector, and a text key with a collation that tursopg cannot compare, such as `en_US`, is refused with 0A000, where PostgreSQL makes the index, and so is a UNIQUE or PRIMARY KEY constraint on such a column; NULLS FIRST/LAST, and without it NULLs are last for ASC and first for DESC, as in PostgreSQL; an index that an earlier version created without NULLS FIRST/LAST keeps NULLs first for ASC and last for DESC until it is dropped and created again. An omitted name avoids every relation name in the table's schema, including constraint indexes. DROP INDEX of the unique index that a foreign key depends on (`pg_constraint.conindid`: the oldest unique index on the referenced columns, in any order) is refused with 2BP01, with the foreign keys in DETAIL. A foreign key is checked only with a unique index that has the referenced columns in the order of the key, so DROP INDEX of the last such index is refused with 0A000, where PostgreSQL drops it when the key depends on another index |
| CREATE VIEW | ❌ Not supported | Every form is rejected with 0A000 and the hint to write the query out where the view would be used; `gaps/` has a gap test for each case that depends on a view |
| COMMENT ON | 🟡 Partial | Stored in `pg_description` for tables, views, materialized views, indexes, sequences, table columns, schemas, functions and installed extensions. Any other kind of object, a column of a view, a catalog relation such as `pg_class`, the index of a PRIMARY KEY or UNIQUE constraint, and any built-in object other than the schema `public`, such as the schema `pg_catalog` or `information_schema`, the function `lower(text)` or the extension `plpgsql`, is rejected with 0A000. The comment of the schema `public` can be replaced and removed |
| CREATE SCHEMA / DROP SCHEMA | ✅ Supported | A schema is stored in the main database under an id; its objects are stored under names that start with `__turso_ns<id>_`, which no user object may be named; an object qualified with `main` or `temp` is an error, since PostgreSQL has no such schemas; a new database has `public`, which is dropped like any other schema: once dropped it stays dropped until CREATE SCHEMA public, which gives the schema a new oid, as in PostgreSQL; DROP SCHEMA of `pg_catalog` or `pg_toast` is refused with 2BP01, as in PostgreSQL, and DROP SCHEMA information_schema is rejected with 0A000, where PostgreSQL drops it; DROP ... CASCADE; AUTHORIZATION rejected; CREATE TABLE without a schema creates the table in the first schema of `search_path` that exists; DROP SCHEMA is refused with 2BP01 while the schema has an enum type or a domain, and CASCADE drops them in one statement after its tables, with the domains of other schemas that are based on them; CASCADE is rejected with 0A000 when another object outside the schema, such as a column of a table, uses a type of the schema, or when a domain outside the schema uses the sequence of a serial column of the schema, where PostgreSQL drops that object (`gaps/ddl-catalog.sqltest`); DROP SCHEMA ... CASCADE is rejected when a table in another schema has a foreign key to a table of the schema, since a foreign key cannot be dropped; DROP SCHEMA ... CASCADE is rejected with 0A000 when another session creates a table, a sequence, a type or an extension in the schema while the statement runs, where PostgreSQL drops that object too; CREATE SCHEMA can contain CREATE TABLE, INDEX and SEQUENCE statements, which create their objects in the new schema, but not inside a transaction block. Databases with schemas in `turso-postgres-schema-*.db` files from earlier versions are not supported; their schemas must be recreated. A database made by an earlier version, whose tables are in no schema, is refused when a session connects. |
| ALTER SEQUENCE | 🟡 Partial | OWNED BY { table.column \| NONE } works, which is how a serial column's sequence belongs to its table; the other options are rejected |
| CREATE SEQUENCE / nextval / currval / setval | 🟡 Partial | nextval, setval and currval take the sequence as a regclass constant, as `nextval('s')` or `nextval('s'::regclass)` write it; a sequence that is not a constant, such as a regclass column, fails with 0A000, and so does `lastval()`. A rollback undoes nextval and setval in a transaction that is exclusive (a statement outside BEGIN, or a transaction after a schema change), where PostgreSQL keeps the new state of the sequence (gap E-132). A `serial` or identity column that ALTER TABLE adds fails with 0A000, and so does a read of a sequence as a relation. A DEFAULT or a CHECK of CREATE TABLE that names the sequence of a serial or identity column of the same statement fails with 0A000, where PostgreSQL accepts it. START, INCREMENT, MIN/MAXVALUE, CYCLE; AS smallint/integer/bigint bounds the range; CACHE 1 accepted, a larger CACHE rejected (Turso does not cache sequence values); OWNED BY a column, TEMP and other options rejected; pg_sequences view; pg_sequence has the row of each sequence of every schema (its type, parameters and cache 1); pg_class lists the sequences of every schema with relkind S; a sequence can be read in `FROM` as the row `(last_value, log_cnt, is_called)` that `pg_dump` reads, and `log_cnt` is always 0; a column default that calls `nextval` prints the sequence as `nextval('name'::regclass)` and depends on it in pg_depend, which decides where `pg_dump` writes the default; AS smallint, integer and bigint set the bounds, and the type is kept in pg_sequence, so pg_sequences shows it and pg_dump writes `AS`; the sequence of a serial or identity column has the type of the column; an UPDATE or DELETE refuses a sequence in its FROM or USING list with 42809 as PostgreSQL does, but a sequence that a subquery or a CTE names runs where PostgreSQL also refuses it; a sequence named without a schema is looked up through `search_path`, and a column default, CHECK constraint, view or policy binds it to the schema it is in when the table, column, view or policy is created; a serial column's sequence is created in the table's schema; `pg_get_sequence_data(regclass)` in FROM gives `last_value` and `is_called` of a sequence, and a row of NULLs for a relation that is not a sequence, for an oid of no relation and for a role without SELECT on the sequence, as in PostgreSQL; pg_dump reads the state of each sequence with it; outside FROM the call fails with 0A000, because its value is a composite value |
| Identity columns (GENERATED ALWAYS / BY DEFAULT AS IDENTITY) | ✅ Supported | smallint, integer and bigint columns; the column is NOT NULL and gets its values from a sequence named `<table>_<column>_seq`, which takes the options of CREATE SEQUENCE (START WITH, INCREMENT BY, MINVALUE, MAXVALUE, CYCLE) and is bounded by the range of the column type; GENERATED ALWAYS rejects a value other than DEFAULT in INSERT, UPDATE and ON CONFLICT DO UPDATE with SQLSTATE 428C9, while COPY FROM and INSERT ... OVERRIDING SYSTEM VALUE write the values they are given; another column type (22023) and a DEFAULT on an identity column (42601) are rejected; OVERRIDING USER VALUE is rejected; ALTER SEQUENCE ... OWNED BY on its sequence is rejected (0A000) |
| CREATE DOMAIN / DROP DOMAIN | 🟡 Partial | NOT NULL and CHECK constraints, checked where PostgreSQL converts a value to the domain (casts, INSERT, UPDATE, a column left out of INSERT, ADD COLUMN on a table with rows), NOT NULL first, then the checks in the order of their names, with PostgreSQL's messages (23502, 23514); a NULL goes through the checks. The value gets the type modifier of the base type before the checks. A CAST to a domain and a value written to a column of a domain are converted as a cast to the base type of the domain, and then checked by the domain, as in PostgreSQL: a timestamp written to a domain over date stores its date, and a bigint fails with 42804. A column can have the type of an array of a domain such as `d[]`, and the constraints are checked on each element, also when the array is read from a string such as `'{1,2}'`. Such a string is refused with 0A000 in a stored definition, such as a column `DEFAULT`, when the domain has a CHECK. A parameter of a domain type, as in `INSERT INTO t VALUES ($1)`, is checked when the client binds it. A CHECK that calls a sequence function such as `nextval` is refused with 0A000 for such a string and for a parameter; a cast such as `5::d` runs it. pg_type and pg_constraint show the domain, its array type and its constraints. When a function that a CHECK calls is replaced, the new function takes effect at once; PostgreSQL keeps the old one in the session's type cache. A domain over another domain has the constraints of each domain of the chain: NOT NULL of any of them first, then the checks of the base domain before the checks of the domain over it. COLLATE gives the domain its collation, which a value converted to the domain takes, whatever collation the input has; VALUE in a CHECK has the collation of the base type. A column with no DEFAULT of its own takes the DEFAULT of its domain, which is in `pg_type.typdefault`, and a domain over a domain takes the DEFAULT of the domain under it. Refused with 0A000: a DEFAULT that calls a function of a user without its schema, a domain over an array, a composite or a range type, a CHECK that calls a function of a user without its schema, a check that converts a value to the same domain (PostgreSQL: 54001), and a value of a built-in domain that has a check (cardinal_number, yes_or_no). A domain belongs to a schema like an enum type, and a pseudo-type is not a valid base type (42804). DROP TYPE drops a domain, as in PostgreSQL; DROP DOMAIN of another type fails with 42809; DROP TYPE and DROP DOMAIN look the name up as PostgreSQL does: `DROP TYPE d[]` names the array type of `d` and fails with 2BP01, and a type modifier such as `d(5)` fails with 42601 after the lookup, so IF EXISTS skips a missing type first; DROP TYPE and DROP DOMAIN find the objects that depend on all the types of the statement at once in pg_depend, and with CASCADE drop the domains over the types, each domain over those, and their array types and constraints; a CASCADE that would drop another kind of object, such as a column or a CHECK constraint of another domain, fails with 0A000, and no NOTICE lists the dropped objects |
| CREATE TYPE ... AS ENUM | ✅ Supported | A column stores an id for each label, so values sort and compare in the order the labels were declared, in ORDER BY, comparisons, min, max, GROUP BY, DISTINCT, joins and indexes. An enum column can be the key of an index, of a UNIQUE or PRIMARY KEY constraint, and of a foreign key. Values validated on write. Other CREATE TYPE forms unsupported. A type belongs to a schema. `CREATE TYPE s.t` works, a type made without a schema goes in the first schema of `search_path`, and two schemas can have a type of the same name. A name without a schema is looked up in pg_catalog and then in the schemas of `search_path`. A user type may not be named with the prefix `__turso_ns`. Type names are not case sensitive when quoted: `"Color"` and `color` are one type |
| CREATE TYPE ... AS (fields) / DROP TYPE | 🟡 Partial | A composite type has the rows of PostgreSQL in `pg_class` (relkind `c`), `pg_attribute`, `pg_type` with its array type, and `pg_depend`. A field can have any type that a column can have, with its type modifier and its number of array bounds, and the type can be an array or another composite type. The type is the type of a column, of a field and of an array element, a literal is read as `record_in` reads it, and `pg_dump` writes it and the dump restores into PostgreSQL. A new type fails with 42710 when the name is of a type or a table, and a table with the name of a type fails with 42P07, as in PostgreSQL. DROP TYPE drops it, and fails with 2BP01 while a column, a field or a function uses it; `DROP TYPE a, b` drops both when `b` has a field of type `a`; CASCADE fails with 0A000. DROP SCHEMA drops the composite types of the schema, a type before the types that it uses, and fails with 2BP01 without CASCADE; with CASCADE it fails with 0A000 when a column of another schema uses one, where PostgreSQL drops the column. Refused with 0A000: ALTER TYPE, COMMENT ON TYPE, COMMENT ON COLUMN of a field, COLLATE on a field, a comparison, an ordering, an index or a DISTINCT of a composite value, the selection of a field such as `(c).a`, `ROW(...)::type`, an assignment to a field, a domain over the type, and a function that returns it. A statement that names the relation of a composite type, such as SELECT, INSERT, ALTER TABLE, GRANT or DROP TABLE, fails with 42P01, where PostgreSQL fails with 42809; COMMENT ON TABLE fails with 42809, and DROP TABLE IF EXISTS of its name skips the error, and CREATE TABLE IF NOT EXISTS of its name fails with 42P07 where PostgreSQL skips. The schema of the type of a field is not checked for USAGE, as for a domain |
| ALTER TYPE ... ADD VALUE, RENAME VALUE | 🟡 Partial | ADD VALUE [IF NOT EXISTS] ... [BEFORE \| AFTER ...] and RENAME VALUE change the rows of `pg_enum` without rewriting rows, with the sort orders and label oids of PostgreSQL. ADD VALUE is refused with 0A000 inside a transaction block, where PostgreSQL accepts it and fails with 55P04 when the new label is used before the commit (the check is made when the statement is prepared, so an ADD VALUE prepared outside a transaction block and run inside one is not refused and its label can be used before the commit), and when the new label needs new sort orders for all labels (PostgreSQL renumbers them). ADD VALUE is also refused with 0A000 when a column of the type, or of a domain over it, is a key of an index and the new label is not added at the end, or an older label was not added at the end: drop the index, add the label, and create the index again. IF NOT EXISTS sends no NOTICE. RENAME VALUE is refused with 0A000 when a string constant of a stored expression (default, CHECK constraint, index, policy, view, trigger) contains the label, because the stored text names the label where PostgreSQL stores its oid. Other ALTER TYPE forms are unsupported |
| `pg_enum` | 🟡 Partial | One row for each label, in a stored table of the database. `enumsortorder` is the one PostgreSQL gives: the position of the label in CREATE TYPE, and for a label that ALTER TYPE adds in the middle, the midpoint of its neighbours. The oid of a label is its key and the id that a column stores for it: the next rowid of the table when the label is created, so it never changes and a rolled back statement does not give its oid again. The oids of labels and the oids of relations come from different tables, so a label and a relation can have one oid |
| DROP TABLE / DROP COLUMN / DROP SEQUENCE and sequences | 🟡 Partial | DROP TABLE drops the sequences the table owns and DROP COLUMN drops the sequences the column owns (a serial column, or `ALTER SEQUENCE ... OWNED BY table.column`); each of them, and DROP SEQUENCE, is refused with 2BP01 when a column default, CHECK constraint, view, trigger or policy that is not dropped with it still calls the sequence. DROP SEQUENCE of the sequence of an identity column is refused with 2BP01: only DROP of the column or the table drops it. An object of a table that the same DROP TABLE drops does not count, so `DROP TABLE p, q` drops both tables when a default of `q` calls the sequence of `p`, in either order and also when each table calls the sequence of the other. DROP COLUMN of a column in the parent key of a foreign key is refused with 2BP01, with the foreign keys in DETAIL. DROP SCHEMA ... CASCADE is rejected when an object of another schema uses a sequence of the schema, where PostgreSQL drops that object |
| DROP TABLE / DROP VIEW [, ...] [CASCADE] | 🟡 Partial | A database cannot get a view from tursopg, so there is no view to refuse the drop or to drop with CASCADE. Without CASCADE, refused with 2BP01 when another table has a foreign key referencing the table, with the foreign keys in DETAIL and PostgreSQL's HINT. Several relations can be named; a foreign key between two of them, also in a cycle, does not stop the drop; all are dropped or none. When other objects depend on more than one of the named tables, DETAIL lists only the dependents of the first table that is refused, where PostgreSQL lists the dependents of all of them. As in PostgreSQL, DROP TABLE runs no foreign key action on the rows of the table, so a foreign key of the table on itself does not stop it, even with RESTRICT. No NOTICE names what CASCADE dropped. CASCADE is rejected with 0A000 when an object that is not a view depends on what it drops, such as a foreign key of a table that stays or a column default that calls a sequence of the table, where PostgreSQL drops that object |
| TRUNCATE | 🟡 Partial | Lowered to DELETE; several tables can be named, and a foreign key between two of them, also in a cycle, does not stop the truncate (all or none); as in PostgreSQL, it runs no foreign key action, so a foreign key of the table on itself does not stop it, even with RESTRICT; CASCADE and RESTART IDENTITY rejected; TRUNCATE of a table that another table outside the statement references with a foreign key is rejected with 0A000, as in PostgreSQL |
| BEGIN / COMMIT / ROLLBACK | ✅ Supported | Every transaction is snapshot isolation, i.e. REPEATABLE READ; `ISOLATION LEVEL REPEATABLE READ` is accepted, every other level, DEFERRABLE and AND CHAIN are rejected. READ ONLY and READ WRITE are enforced, on BEGIN and on SET TRANSACTION; switching a READ ONLY transaction to READ WRITE after its first query is rejected with SQLSTATE 25001 like PostgreSQL. A statement error aborts the transaction but keeps its savepoints, so ROLLBACK TO recovers it; a failed COMMIT rolls the transaction back and returns the connection to idle |
| LOCK TABLE | 🟡 Partial | ACCESS SHARE without NOWAIT is accepted as a no-op inside a transaction for pg_dump compatibility; table names are not checked, no locks are acquired, and no read snapshot is started; other modes are rejected |
| Casts (`expr::type`, CAST) | 🟡 Partial | Also `int4(x)`-style cast functions. Casts to and from int2, int4, int8, float4, float8, bool and text follow `pg_cast`, which lists them: a pair PostgreSQL has no cast for fails with 42846. The same holds for uuid, which has no row in `pg_cast` because its casts go through text: text to uuid is an explicit cast that reads the text as `uuid_in` does, and fails with 22P02 when it is not a UUID, and uuid to text is an assignment cast. A value written to a column by INSERT, UPDATE, ON CONFLICT DO UPDATE, a default or a stored generated column is converted to the column type as an assignment cast, and fails with 42804 when PostgreSQL has no assignment cast. CREATE TABLE and ALTER TABLE ADD COLUMN refuse a column default with no assignment cast to the column type, with 42804 and PostgreSQL's message. ADD COLUMN writes a default of another type, converted, into the rows that exist. A value is converted before NOT NULL is checked. Floats round to an integer half to even. A numeric literal and a numeric with a type modifier round half away from zero, as in PostgreSQL. A numeric, with or without a type modifier, rounds half away from zero when it is cast to an integer, and NaN and infinity fail with 0A000, as in PostgreSQL. The range of the target is checked. A float8 cast or written to text is in PostgreSQL's form, such as `3` and `1e+20`. regclass casts from text by looking the name up as PostgreSQL does (schema, search path, quoting, digits as an oid) and to text by printing the name, with `42P01` for a relation that does not exist. It finds the relations that `pg_class` lists (tables, views, sequences and indexes under the name `pg_class` gives them, and the catalogs) and the other PostgreSQL catalog tables by their PostgreSQL oid. A catalog view that `pg_class` does not list does not exist here, so its name fails with `42P01`. A regclass column prints the name in a result and in COPY, as PostgreSQL does, and the binary format sends the oid; a binary regclass parameter is refused with 0A000. A regclass constant that a view, a default, a check, an index, a policy or a materialized view stores is read as the oid of its relation when the statement runs, as in PostgreSQL, so renaming the relation does not break it and a name with no relation fails the statement with `42P01`; a regtype constant is read as the oid of its type in the same way, and fails with `42704`. This covers a string constant cast to regclass or regtype and a string default of a regclass or regtype column, and not a name that reaches regclass another way, such as the argument of `nextval`. A constant that names the table the same statement creates keeps its name, because the table has no oid yet. The object keeps no dependency on the relation, so `DROP TABLE` of that relation is not refused, and the oid then prints as a number. For the same reason pg_dump does not order a table before the table that its default names, so such a dump may not restore. A string constant of a domain over regclass or regtype in a stored expression, such as the default `'t'` of a column of such a domain or `'t'::d` in a CHECK, fails with 0A000, because the stored text would keep the name and not the oid. A quoted schema name in a regclass matches without regard to case. regtype casts from text by reading a type name as a statement writes it (`int`, `character varying`, `public.t`, `int4[]`, `_int4`, quoting, digits as an oid) and to text by printing the name as `format_type` does, `-` for 0 and the number for an oid that no type has; a type modifier that the type takes is read and dropped, a modifier on a type that takes none fails with `42601`, and a name of no type fails with `42704`. It finds the built-in types that have a `pg_type` row, their arrays, and the enum and domain types of CREATE TYPE and CREATE DOMAIN, whose oid is the one `pg_type` shows. It finds the row type of a table and the array type of that row type too: CREATE TABLE makes both rows of `pg_type` as PostgreSQL does, `pg_class.reltype` has the oid of the row type, and DROP TABLE, RENAME and OWNER TO change the two rows with the table. `DROP TYPE` of one of them fails with 2BP01. A statement cannot name the row type of a table that a user made, or its array type, as the type of a cast, a column, a parameter or a result: it fails with 0A000, because tursopg keeps no dependency of the statement's object on the table. A new type or relation whose name, or whose array type name, is the name of the array type of another type fails with 0A000 too, where PostgreSQL renames the array type. A regtype column prints the name in a result and in COPY, and the binary format sends the oid, as for regclass; a binary regtype parameter is refused with 0A000. regtype takes the operators of oid, so it is compared with an oid, and with a regclass as oids. PostgreSQL has no `pg_cast` row for an array, and tursopg casts an array as it does. An array cast to an array casts each element with the cast between the element types, in the same context, and keeps the lower bound and the NULL elements; a type modifier of the target applies to each element, so `'{abcdef}'::text[]::varchar(3)[]` is `{abc}` and an assignment of a longer text fails with 22001. An array cast to text, varchar or bpchar in an explicit or an assignment cast is written as `array_out` writes it. A string cast to an array is explicit only, and is read as the input of the array. Any other cast with an array on one side fails with 42846, or with 42804 in an assignment, and so does a DEFAULT of the wrong array type in CREATE TABLE. The casts of every other type, such as inet, point and the reg types, follow `pg_cast` too, and a pair with no row fails with 42846. A cast to a name that PostgreSQL has no type for, such as `1::nosuchtype`, fails with 42704. The name of the type is looked up in `pg_catalog` and then in the schemas of the search path, and a cast to a type that is found there and that tursopg cannot cast to keeps 0A000: the row type of a table or a view, and the array type `_name` of a row type. An index on a bytea column serves `=` and a range with a literal or a cast to bytea, as an index on a uuid or date column does with a cast to its type. For bytea, a text literal is read as bytea input, bytea casts to text as hex, and smallint, integer and bigint cast to and from bytea as their big-endian bytes (explicit casts, as in PostgreSQL 17 and later). A cast of an integer to bytea takes the width of its type. A decimal constant such as `1.50` is a numeric and keeps its digits. A float4 casts to it with 6 digits and a float8 with 15, and a numeric has no negative zero. The casts between date, timestamp and timestamptz, and from and to text, follow `pg_cast`: date to timestamp and timestamptz and timestamp to timestamptz are implicit, the others assignment casts. A time reads text as `time_in` does, and a timestamp or timestamptz casts to it as an assignment cast, which gives NULL for an infinite one; an interval casts to it as an assignment cast, which keeps the part below one day, and it casts to an interval implicitly. |
| Parameters (`$1`, `$2`, ...) | 🟡 Partial | Work through the extended wire protocol; text-format values only |
| Operators: `\|\|`, `%`, bitwise, LIKE/ILIKE [ESCAPE], SIMILAR TO [ESCAPE], `~`/`~*`/`!~`/`!~*`, IS [NOT] DISTINCT FROM, BETWEEN | ✅ Supported | Each operator is chosen from the rows of `pg_operator`, as PostgreSQL chooses it (see `pg_operator` in the Backend section), also in CREATE INDEX, a generated column, a DEFAULT and a CHECK constraint. SIMILAR TO converts its pattern to a regex the way `similar_to_escape()` does. LIKE is case-sensitive with `\` as the default escape, and LIKE and ILIKE keep the spaces of a char(n) |
| Dollar-quoted strings, escape strings (`E'...'`), bit/hex string literals | ✅ Supported | |
| generate_series | ✅ Supported | In FROM and with joins; table aliases name the output column (`AS g` gives `g`), explicit column aliases take precedence (`AS g(x)` gives `x`), and without an alias the column is named `generate_series`; qualified and unqualified calls resolve even with an empty search_path |
| pg_catalog emulation | 🟡 Partial | See Backend section |
| SET / SHOW / RESET | 🟡 Partial | Only search_path and custom parameters such as `app.user_id` (`SET [LOCAL]`, `SET ... TO DEFAULT`, `SET ... FROM CURRENT`, `RESET`, `RESET ALL`, `SHOW`, `set_config`, `current_setting`). SET of a few parameters to the value Turso already behaves as (e.g. `statement_timeout = 0`, `DateStyle = ISO`, `extra_float_digits = 3`, as sent by pg_dump) is accepted as a no-op; anything else is rejected |

## Backend

The pg_catalog tables emulated (live, reflecting real schema): `pg_class`,
`pg_namespace`, `pg_attribute`, `pg_type` (the rows of PostgreSQL 18, and the enum and domain types of the schema with their arrays),
`pg_enum`, `pg_index`, `pg_constraint`, `pg_attrdef`, `pg_tables`, `pg_sequence`, `pg_sequences`,
`pg_database` (`template0`, `template1` and the database of the file, with the oid 5 and the name that `current_database()` gives), `pg_roles` (built-in `postgres` superuser and `pg_database_owner`, and roles from `CREATE ROLE`), `pg_auth_members` (memberships from `GRANT role TO role`), `pg_proc`, `pg_am`,
`pg_policy` (row-level security policies), `pg_policies`, `pg_trigger` (triggers of
`CREATE TRIGGER`), `pg_collation` (the rows of PostgreSQL 18), plus `pg_input_error_info`. Present but
always empty: `pg_statistic_ext`, `pg_inherits`,
`pg_foreign_table`, `pg_user_mapping`, `pg_partitioned_table`,
`pg_publication*`, `pg_seclabels` (security labels are not supported).
`pg_attribute`, `pg_proc` and `pg_database` have the columns of PostgreSQL 18, in its order.
`pg_namespace` lists `pg_toast`, but `CREATE TYPE pg_toast.e AS ENUM ('a')` fails with
`schema "pg_toast" does not exist`, where PostgreSQL creates the type.
`pg_class` is a stored catalog with all 34 PostgreSQL 18 columns and a hidden
`tableoid`. The stored table has the name, the columns and the indexes of
PostgreSQL's `pg_class`, and it holds the rows of the user relations. A read
adds built-in rows from the running binary. The binary has the 415 rows of a
new PostgreSQL 18 database, and a read shows the 69 rows of the relations
that tursopg serves: the implemented catalogs and views, and the catalogs
that have only their built-in rows. The other rows are hidden: the indexes of
the catalogs, the relations of `pg_toast` and `information_schema`, and the
catalogs and views that tursopg does not have, such as `pg_stat_activity`.
DDL updates the stored rows in the same
transaction, and schema loading rejects missing or orphaned user identities.
`relnatts`, `relchecks` and `relhasindex` are stored: ADD COLUMN, DROP COLUMN
and ADD CONSTRAINT update them. `relnatts` counts the dropped columns too, as
in PostgreSQL, and `relhasindex` stays true after the last
index of a table is dropped, as in PostgreSQL before a VACUUM. `relacl` is
stored with role names, as `pg_namespace.nspacl` is.
`pg_attribute` is a stored catalog with the 25 PostgreSQL 18 columns and a
hidden `tableoid`. The stored table has the name, the columns and the indexes
of PostgreSQL's `pg_attribute`, and it holds the rows of the columns of the
user tables, indexes and sequences. DDL updates the stored rows in the
same transaction. A read adds the PostgreSQL 18 rows of the columns of each
built-in relation that `pg_class` shows. The rows of the system columns
(`ctid`, `xmin`, `tableoid` and the others, with `attnum` below 1) are not
shown, because tursopg has no such columns. `attacl` holds the privileges on
a column, stored with role names as `relacl` is. A column keeps its number:
DROP COLUMN keeps the row of the column, with `attisdropped` and the name
`........pg.dropped.N........`, as PostgreSQL does, and a new column gets a
number that no column of the table had. A table that used 1600 numbers
refuses a new column (54011), as in PostgreSQL: the dropped columns count.
The columns of a table are stored twice, as the `CREATE TABLE` text
and as the rows of `pg_attribute`: when a database opens, tursopg compares
the two and reports corruption if they differ. The catalogs that name a column by
its number (`pg_index.indkey`, `pg_attrdef.adnum`, `pg_constraint.conkey` and
`confkey`, `pg_depend.objsubid` and `refobjsubid`, `pg_description.objsubid`,
`pg_trigger.tgattr` and `tgqual`) do not change when another column is dropped. A column of a user relation has `attlen`,
`attbyval`, `attalign` and `attstorage` of its type, an empty
`attcompression`, and a NULL `attstattarget`, `attoptions`, `attfdwoptions`
and `attmissingval`.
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
`pg_class.relacl` of a catalog and `pg_attribute.attacl` of a catalog column
show the same privileges, as in PostgreSQL, so pg_dump finds no difference to
write. A read of a catalog does not check them.
`pg_largeobject_metadata` is a stored table with no rows, because large objects
are not supported.
`pg_parameter_acl` is a stored table with no rows: `GRANT ... ON PARAMETER`,
which writes it in PostgreSQL, is not supported. `pg_class` lists it as a shared
catalog.
`pg_publication` is a stored table with no rows and the columns of PostgreSQL 18:
`CREATE PUBLICATION`, which writes it in PostgreSQL, is not supported.
`pg_subscription` has the columns of PostgreSQL 18 and a row in `pg_class`.
It is always empty: subscriptions are not supported, and no statement writes
the catalog.
`pg_default_acl` has the columns and the indexes of PostgreSQL 18 and a row in
`pg_class`. It has no rows, because ALTER DEFAULT PRIVILEGES is not supported.
`pg_transform` is a stored table with the columns and the indexes of
PostgreSQL 18. It has no rows, because no statement writes it: `CREATE
TRANSFORM` is not supported.
`pg_foreign_data_wrapper` is a stored table with no rows: no statement writes
it.
`pg_index` is a stored table with one row for each index. It also shows the
rows of the indexes of PostgreSQL's system catalogs, which come from the
running binary. `indkey`, `indoption`, `indclass` and `indcollation` hold the columns of the
index, their sort order, their operator classes and their collations as in
PostgreSQL. `indexprs` and `indpred` hold the expressions
and the predicate in a form that only tursopg reads, and
`pg_get_expr(indexprs, indrelid)` and `pg_get_expr(indpred, indrelid)` print
them.
`pg_attrdef` is a stored table with one row for each column default and for
each stored generated column. An identity column has no row, as in PostgreSQL.
A default gets its oid when its column gets the default, and keeps it until
the column or its table is dropped. `adbin` holds the typed tree of the
default in a form that only tursopg reads, as a `pg_node_tree` is a form that
only PostgreSQL reads. `pg_get_expr(adbin, adrelid)` prints that tree. A copy
of an `adbin` value still prints after the default or its table is dropped,
as in PostgreSQL.
`pg_policy` is a stored table with one row for each row-level security
policy. `polqual` and `polwithcheck` hold the conditions in a form that only
tursopg reads, as a `pg_node_tree` is a form that only PostgreSQL reads.
`pg_get_expr(polqual, polrelid)` prints the condition as PostgreSQL does, and
fails with 0A000 for a condition that it cannot print. A policy that names `PUBLIC` and other roles has
`polroles = '{0}'`, as in PostgreSQL.
`pg_constraint` is a stored table with one row for each PRIMARY KEY, UNIQUE,
FOREIGN KEY, CHECK and NOT NULL constraint of a table. A constraint gets its oid when it
is made and keeps it. It also shows the rows of the constraints of
PostgreSQL's system catalogs, which come from the running binary. `conkey` and
`confkey` are arrays of column numbers, and `conindid` is the index that
PostgreSQL chooses when it makes the constraint. `conbin` holds the
typed tree of the condition of a CHECK in a form that only tursopg reads, and
`pg_get_expr(conbin, conrelid)` prints that tree. A copy of a `conbin` value
still prints after the constraint or its table is dropped, as in PostgreSQL.
`conpfeqop`, `conppeqop` and `conffeqop` of a foreign key are NULL. The oids
are in the order in which PostgreSQL makes the constraints of a table, but
the CHECK constraints of a table come before those of its columns. Two
constraints of a new table with the same name are refused with 42710. A
column that is NOT NULL has a row with `contype` `n`, as in PostgreSQL 18:
a column with NOT NULL, a column of a PRIMARY KEY, a serial column and an
identity column, in CREATE TABLE and in ALTER TABLE ADD COLUMN. The row has
the name `<table>_<column>_not_null`, or the name that `CONSTRAINT name NOT
NULL` wrote, and `pg_get_constraintdef` prints it as `NOT NULL column`. The
rows have the names that PostgreSQL gives them, and a name that PostgreSQL
refuses is refused with the same SQLSTATE (42710, 23505 or XX000). The 23505
error for a name that the table has already has no DETAIL. The rows of a new
table get their oids in the order of the columns. PostgreSQL makes the row of
a column that only a PRIMARY KEY table constraint makes NOT NULL after the
others. The constraint keeps its name when the column or the table gets a new
name. Only the row has the name of the constraint, so a table of a database
that an earlier version wrote has no such rows. A NOT NULL table constraint
(`NOT NULL column`), ADD CONSTRAINT ... NOT NULL and DROP CONSTRAINT are
refused with 0A000. The NOT NULL and CHECK constraints of a
domain have rows too, with the oids that `CREATE DOMAIN` gave them.
`pg_description` has the built-in comments of PostgreSQL 18 and the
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
bootstrap, such as those of the functions that implement an operator.
Dropping a relation, a
column, a function or a schema deletes its comments. The public schema reports
`pg_database_owner` as its owner, with CREATE and USAGE for that role and USAGE
for PUBLIC. These are catalog defaults; role management is not implemented.
`pg_depend` is a stored table. The statement that makes an object writes the
rows of its dependencies, and the statement that drops it deletes them. It
has these rows: a table, a sequence, a type and a function depend on their
schema; an index depends on its key
columns, or on its PRIMARY KEY or UNIQUE constraint; a constraint depends on
its columns, and a foreign key on the referenced columns and their index; a
column default depends on its column and on each relation that it names; a
sequence that a column owns depends on the column, with `deptype` `i` for the
sequence of an identity column and `a` for the sequence of a serial column or
of `ALTER SEQUENCE ... OWNED BY`. `pg_depend` also shows the rows of the
objects of PostgreSQL itself, which come from the running binary.
`refobjsubid` is the number of a column. PostgreSQL has rows that tursopg
does not have, such as the row of the TOAST table of a table.
`pg_depend` has the rows of each view's `_RETURN` rule: the rule is part of
the view, and depends on each table and view that the view reads, as whole
relations and not column by column. The rule is in `pg_rewrite` and the
view is in `pg_class` with `relhasrules` set. The rule action is SQL text,
not a PostgreSQL query tree. DROP reads these rows to find the views that depend
on what it drops.
`pg_operator`, `pg_proc` and `pg_cast` have the rows of PostgreSQL 18, with
PostgreSQL's oids. `pg_proc` also has the functions that `CREATE FUNCTION`
made, and no function that only tursopg has.
An operator, a function call and a cast are resolved from these rows by
PostgreSQL's rules, with the implicit casts of `pg_cast`, as PostgreSQL
resolves them: `text_column = 1`, `timestamptz_column > 5`, `true = 1` and
`-date_column` fail with 42883 (`operator does not exist`), a string literal
or a parameter is read as the type of the row that is chosen (`1 = '1'` is
true, and `1 = 'a'` fails with 22P02), a choice between rows that no rule
decides fails with 42725, and the values of an IN list get one type together
with the left side (`1 IN ('1.5', 1.5)` is false). Nothing falls back to the
types of SQLite. An operator or a function that tursopg cannot run, such
as one of the range types (`int4range @> 2`), fails with 0A000.
`pg_statistic_ext` is a stored table with the columns and the indexes of
PostgreSQL 18. No statement writes it, because `CREATE STATISTICS` is not
supported, so it has no rows. It exposes the hidden system column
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
`pg_partition_ancestors(regclass)` works in FROM and in a select list. It
returns no rows for a table that is not a partition, and partitioned tables
are not supported.
A set-returning function, such as `generate_series` or `unnest`, works in
FROM and as a whole item of the select list of a `SELECT`, as in
`SELECT a, generate_series(1, b) FROM t`: each row of FROM gives one row for
each row of the function. In a select list the call fails with 0A000 inside
an expression (PostgreSQL accepts it in an argument of a function or of an
operator), next to a second set-returning function, an aggregate, a window
function, GROUP BY, HAVING or DISTINCT ON, when the function returns
several columns, and when an argument has a subquery. It also fails with 0A000 in ORDER BY, in GROUP BY and in the
one row of `INSERT ... VALUES`, where PostgreSQL accepts it.
Catalog introspection functions: `format_type`,
`pg_get_constraintdef`, `pg_get_indexdef`, `pg_get_expr` (`pg_get_expr` and
`pg_get_constraintdef` print `CHECK` constraints, `pg_get_expr` prints
column defaults in `pg_attrdef.adbin`, and `pg_get_indexdef`, `pg_indexes` and
`pg_get_expr` of `pg_index.indexprs` and `pg_index.indpred` print the
expressions and the predicate of an index, as PostgreSQL does, and fail with
0A000 for a form that tursopg cannot print; relation oid and pretty printing do not change the output,
except that `pg_get_indexdef(oid, 0, true)` leaves the schema out of the name
of a table that the search path finds),
`pg_get_userbyid`, `pg_*_is_visible`, `pg_encoding_to_char`,
Casting a value of date, time, timestamp, timestamptz, json or an
enum to a type that does not read text fails with 42846, and so does a
number cast to inet, date, json or jsonb, as in PostgreSQL; a number stored
in a column of such a type fails with 42804. A jsonb value
may be cast to a number: `'1'::jsonb::int`, `::bigint`, `::numeric`, `::float8`.
A smallint, integer or bigint column refuses a value outside its range with
22003, also when the column is the primary key, and text that is not an
integer with 22P02. A cast to one of these types reads
text as PostgreSQL does (white space around the number, a sign, `0x`, `0o` and
`0b`, `_` between digits; 22P02 for other text, 22003 outside the range), and
rounds a numeric half away from zero and a float half to even, as PostgreSQL
does. `+ - * / % & | << >>`, `-x` and `~x` on
these types run the function of their `pg_operator` row (`int4pl`, `int48mul`
and the others): the result has the wider type of the operands and fails with
22003 outside its range, and division by zero fails with 22012. An integer
written in the statement is an integer, or a bigint when it is outside the
range of integer, so `2147483647 + 1` fails with 22003, as in PostgreSQL.
`pg_input_is_valid`, `to_char` (integer, float, numeric, timestamp, timestamptz and interval, in the C locale: the group separator is `,`, the currency symbol is a space, and the names of days and months are English), `now`/`clock_timestamp`/
`transaction_timestamp`/`statement_timestamp`. `to_timestamp(double precision)` and `to_timestamp(text, text)` work.
`date_trunc(text, timestamp)`, `date_trunc(text, timestamptz)` and `date_trunc(text, interval)` (a date is cast to timestamptz and a time to interval) for the units
microseconds, milliseconds, second, minute, hour, day, week, month, quarter,
year, decade, century and millennium, with every spelling in PostgreSQL's units
table; the result has the type of the second argument, or its base type for a
domain over timestamp or timestamptz. An unknown unit fails
with 22023. The units `timezone`, `timezone_h` and `timezone_m` fail with 0A000, and so does the `week` of an interval, as in PostgreSQL. The three-argument form `date_trunc(field, timestamptz, zone)` cuts the time down in the zone, which is looked up as `AT TIME ZONE` looks it up, except that an abbreviation of the rules of a zone stands for the whole zone. `date_trunc` is resolved by the argument types: a timestamp or a date in the second place of the three-argument form is cast to timestamptz, and an untyped literal there is read as timestamptz. With two arguments, an untyped literal as the second argument is ambiguous (42725). Any other combination of types finds no function (42883).
Session information functions: `version()`, `current_database()` /
`current_catalog`, `current_schema` (call, bare-keyword, and FROM-position
forms; the first schema of `search_path` that exists and that the current role has `USAGE` on), `current_schemas(boolean)`
(existing schemas with `USAGE` in search order, optionally including implicit `pg_catalog`), `pg_backend_pid()` (a number of the session, because tursopg has one process for all sessions; the server sends the same number in BackendKeyData), `quote_ident()`, `quote_literal()`;
`has_schema_privilege()` in its six forms, with the role and the schema each given by name or oid, and `USAGE`, `CREATE` and their `WITH GRANT OPTION` forms, which only the owner and superusers have;
`obj_description()`, `col_description()` and `shobj_description()`: PostgreSQL writes them in SQL with a `BEGIN ATOMIC` body that is one `SELECT` from a catalog table, and runs that body for each call. tursopg puts the body in place of the call as a scalar subquery, with the arguments in it. A call fails with 0A000 where tursopg cannot plan a subquery (a column `DEFAULT`, a `CHECK` constraint, an index expression, the row of `INSERT ... VALUES`), and with an argument that has an aggregate function, a subquery or a volatile function;
`pg_table_is_visible(oid)` checks the current search path and name shadowing,
including the implicit position of `pg_catalog`, and returns NULL for an unknown OID.
DML against pg_catalog is rejected.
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
| EXPLAIN (BUFFERS) support | ❌ Not supported | EXPLAIN with no options prints Turso's query plan (columns `id`, `parent`, `notused`, `detail`), not PostgreSQL's plan tree in the column `QUERY PLAN`. EXPLAIN with any option is refused |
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
| SQL-standard information schema | 🟡 Partial | `information_schema.schemata`, `tables` and `columns`, with PostgreSQL's column names. `tables` and `columns` list the tables and views of the user schemas, not those of `pg_catalog` or `information_schema`, and do not filter rows by privilege. A view is reported as not insertable into and not updatable, because a write to a view fails here. `column_default` is the text that `pg_get_expr` gives for the default. `identity_start`, `identity_increment`, `identity_maximum`, `identity_minimum` and the `character_set_*`, `collation_*`, `interval_*` and `scope_*` columns are NULL. A column of a view has no length, precision or array type, because the schema of a view keeps none. `ordinal_position` is the position of the column among the columns that remain, so it moves down after `ALTER TABLE ... DROP COLUMN`, where PostgreSQL keeps a gap. The other views of the standard are not supported |
| Support for anonymous shared memory | ❌ Not supported | |
| XML, JSON and YAML output for EXPLAIN | ❌ Not supported | |

## Data Types, Functions, & Operators

A call of a function is resolved from the rows of `pg_proc`, as in PostgreSQL:
a call that no row takes fails with 42883 while the call is analyzed
(`abs('1 day'::interval)`, `upper(timestamptz_column)`,
`concat_ws(uuid_column, 'x')`, `format(jsonb_column, 1)`), and so does a call
of a function of SQLite that PostgreSQL does not have, such as `hex`, `instr`
or `typeof`. A function of `pg_proc` that tursopg cannot run, such as
`pg_backend_pid` or the hypothetical-set aggregate `rank(...) WITHIN GROUP (...)`,
fails with 0A000.
`GREATEST` and `LEAST` are not calls of a function, and `max(a, b)` fails with 42883.

Type mapping: serial, smallserial and bigserial (and serial2/4/8) become
`int4`, `smallint` and `bigint` with `NOT NULL DEFAULT nextval(...)` and an
implicit sequence named `<table>_<column>_seq`, or, when a relation of the
schema has that name, the first of `<table>_<column>_seq1`, `..._seq2`, ...
that none has. A primary key of one smallint, integer or bigint column is the
rowid of its table and has no index of its own. A column has the built-in
type of PostgreSQL that CREATE TABLE gives it, with its type modifier, such as
`varchar(n)`, `numeric(p,s)`, `timestamp(p)` or `bit(n)`. CREATE TABLE,
CREATE TABLE AS, ADD COLUMN and CREATE DOMAIN refuse with 0A000 a type whose
input or output function tursopg does not have, such as xml, tsvector, tsquery,
jsonpath, the range and multirange types, and an array of such a type, because a column of it could hold only
NULL. PostgreSQL accepts these columns. A name of no type fails with 42704.

The INPUT functions of float4 and float8 read text for
casts, typed parameters, literal checks, `pg_input_is_valid` and
`pg_input_error_info`. A float4 INPUT reads directly at single precision;
it does not round through float8 first. Integer casts to float4 also round
directly to single precision. Float INPUT accepts hexadecimal significands
and binary exponents, such as `0x1.8p2`.
A column stores the float as a REAL of the engine, so NaN, the infinities
and -0 are kept, and a float4 is rounded to single precision. NaN equals
itself and sorts after every number, as in PostgreSQL. A value is written as PostgreSQL's float
output writes it (`1e+20`, `-0`, `Infinity`), also in an array and in the
DETAIL of a unique violation. The operators and the functions of floats
give the types, the results and the errors of PostgreSQL: `x + 1` is a float8
for a float4 and for a float8, `real + real` and `sum` of a real are a real,
`avg` is a float8, an overflow fails with 22003, `sqrt` of a negative number
fails with 2201F, and `round` rounds half to even. A float cast to numeric
keeps 6 digits of a float4 and 15 of a float8, as in PostgreSQL.

A comparison, `AND`, `OR`, `NOT`, `IS` tests, `IN`, `BETWEEN`, `LIKE`, `EXISTS`,
the regular expression operators, `= ANY(array)`, `@>`, `<@`, `&&` and the
functions that answer a condition are boolean: they print as `t` or `f` and are
described with OID 16. The type is kept through a subquery in FROM, a CTE, a
view, a VALUES list, a UNION, a CASE, a coalesce, an array and CREATE TABLE AS.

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
named arguments, `make_timestamp`, `make_timestamptz`, `age`, `generate_series`, and `extract` and `date_part` of a date, time, timestamp, timestamptz or interval work, as do an interval type
modifier (`interval(3)`, `interval day to second`) and an interval array. A time casts to an interval implicitly, so the operators of interval, `sum` and `avg` take a time too. Gaps: a call with named arguments, such as `make_interval(days => 1)`, fails with 0A000; the session setting `IntervalStyle` is `postgres` only;
a timestamptz plus an interval is computed in UTC; the binary format is refused.

`now()`, `transaction_timestamp()` and `CURRENT_TIMESTAMP` are the time the
transaction started, `LOCALTIMESTAMP` is that time as a timestamp in UTC, and
`CURRENT_DATE` is its date;
`statement_timestamp()` is the time the client's query arrived, shared by all
statements of one query string;
`clock_timestamp()` reads the clock at each call. All of them have microsecond
precision.

A domain compares as the type it is declared on, so two
domains over one type compare as that type. A date, a timestamp and a
timestamptz compare with each other by the rows of `pg_operator` and the
implicit casts of `pg_cast`, in comparisons, IN, joins, UNION, CASE and the
array functions, as in PostgreSQL. A comparison of a timestamp with a
timestamptz depends on the session time zone, which is always UTC.
So tursopg refuses a connection that asks
for another time zone, in the `TimeZone` startup parameter or in `options`
(`-c TimeZone=x`, `--TimeZone=x`), with 0A000. It accepts only names for UTC,
such as `UTC`, `Etc/UTC`, `GMT` and `+00`, and `SET TIME ZONE`, `SET TimeZone` and `set_config('TimeZone', ...)` accept the same names: another zone fails with 0A000, and a text that is no zone fails with 22023. `SHOW TimeZone` gives `Etc/UTC` unless the session set another name for UTC. Like PostgreSQL, tursopg refuses the
comparison in a generated column, an index expression and a partial index WHERE
(42P17, because PostgreSQL's comparison functions of the two types are not
IMMUTABLE); a CHECK constraint and a DEFAULT allow it.

| Feature | Status | Notes |
|---------|--------|-------|
| Arrays of compound types | ❌ Not supported | |
| Array support | ✅ Supported | `type[]` columns, ARRAY[...] literals, subscripts `a[i]`, slices `a[i:j]`, `@>`, `<@`, `&&`, array_length, array_append, array_agg; backed by native Turso arrays. An array keeps a lower bound other than 1: `'[0:2]={10,20,30}'` is read and printed, and subscripts, slices, array_lower, array_upper, array_position, array_append, array_prepend, array_cat, array_remove and `\|\|` follow it. Two arrays with other lower bounds are different values. An array of more than one dimension is read and printed in its text form, as in PostgreSQL. A Turso version that does not know lower bounds cannot read such an array: it reports a corrupt record or reads it as NULL |
| int2vector, oidvector | ✅ Supported | Read as numbers separated by spaces and printed the same way, as PostgreSQL does. A value is an array that starts at subscript 0, so `indkey[0]` is the first column and `indkey::int2[]` prints `[0:1]={1,2}`. `pg_index.indkey` and `pg_proc.proargtypes` have these types. Vectors compare element by element, an oidvector by length first, and a string literal compared with a vector is read as one. The operators, the array functions and the casts of a vector, and of an array of vectors, are those of PostgreSQL. The binary format is refused |
| ENUM data type | ✅ Supported | CREATE TYPE ... AS ENUM; values validated on write and sorted in the order of the labels; ALTER TYPE ADD VALUE and RENAME VALUE (ADD VALUE is refused with 0A000 inside a transaction block, where PostgreSQL accepts it and refuses to use the new label before the commit, with 55P04); DROP TYPE [IF EXISTS]. An array of an enum compares its elements in the order of the enum, and cannot be the key of an index, primary key or unique key (0A000), and an index on an expression of an enum type, such as `enum_array[1]`, is refused with 0A000 as well. The casts, the operators and the array functions of an enum and of an enum array are those of PostgreSQL: a cast to a type other than the enum and the string types fails with 42846, a comparison with another type fails with 42883, and a string literal next to an enum or an enum array is read as that type. The embedded API returns the id of a label as an integer: cast the column to text to read the label. The wire protocol and `tursopg` write the label |
| GUID/UUID data type | ✅ Supported | uuid is stored as 16 bytes. Text is read as `uuid_in` reads it (braces, no hyphens, a hyphen after every four digits, upper case; no surrounding space) in a literal, a cast, a column and a parameter, and is written in the canonical form. Values sort by their bytes. `gen_random_uuid()` returns a uuid. A uuid computes as its 16 bytes, and is written as text only where it is shown. The embedded API returns the 16 bytes as a blob: cast the column to text to read the text. The wire protocol and `tursopg` write the text |
| date, timestamp and timestamptz data types | 🟡 Partial | A date is stored as the days and a timestamp or timestamptz as the microseconds since 2000-01-01, as PostgreSQL stores them, so the stored numbers sort as the values do; `infinity` and `-infinity` are the largest and the smallest number. The OUTPUT writes the ISO style (`2024-01-05`, `2024-01-05 10:00:00.5`, `2024-01-05 10:00:00+00`, and ` BC` for the years before 1) in a result, `COPY`, an array, a cast to text, `||`, `concat`, `format` and JSON. Text is read as `date_in`, `timestamp_in` and `timestamptz_in` read it, in a literal, a cast, a column, a default and a parameter: the ISO, month-name, slash, compact (`20240105`, `240105`), day-of-year, Julian, `T` and AM/PM forms, BC, `epoch`, `infinity`, an offset or an abbreviation of PostgreSQL's default set, a zone of the time zone database (`Europe/Helsinki`, in any letter case) and a POSIX zone such as `utc+3` or `est5edt`; an abbreviation that PostgreSQL resolves with the rules of a zone, such as `MSK`, has the offset that it has in that zone around the date of the text. It was checked against PostgreSQL 18 on 8000 generated texts for each type. The session time zone is UTC, so a timestamptz is written in UTC. `AT TIME ZONE` and `timezone(zone, value)` work on a timestamp, a timestamptz, a date and an untyped literal, with the rules of the zone: the zone is an abbreviation of a fixed offset (`EST`), which PostgreSQL tries first, or an abbreviation that PostgreSQL resolves with the rules of a zone (`MSK`), which has the offset it has in its zone around the instant, or a zone of the database or a POSIX zone; an infinity stays one, and a result out of range fails with 22008. A zone given as an interval, and a `time`, fail with 0A000. The comparisons have the rows of `pg_operator`, also between the three types, and a string literal is read as the type; `date + integer`, `integer + date`, `date - integer` and `date - date` run the functions of their rows; `date_trunc` works on the stored number and fails with 22008 outside the range; `date_trunc(field, timestamptz, zone)` cuts the time down in the zone. A cast between the three types, and from and to text, follows `pg_cast`; any other cast fails with 42846. The constants `now`, `today`, `tomorrow` and `yesterday` are read with the start of the transaction, the instant that `now()` gives, when the statement is prepared; in autocommit, the prepare and the first run of a statement are one transaction, and a later run of the same prepared statement keeps the constant, as a prepared statement of PostgreSQL does. Gaps: such a constant in a definition that is stored (a DEFAULT, a CHECK, an index key, the WHERE of a partial index, a generated column, a policy, the CHECK of a domain), also in the body of an SQL function that such a definition calls, fails with 0A000 when the definition is created, because tursopg stores the text of the definition and not the value that PostgreSQL stores; `EXECUTE` of a `PREPARE`, or Execute of a Parse message, in a later transaction than the `PREPARE` or the Parse fails with 0A000 for such a constant, because tursopg keeps the text and not the analyzed query; a prepared statement with such a constant that the engine must prepare again after a change of the schema fails with 0A000 in a later transaction; the binary format is refused. |
| inet and cidr data types | 🟡 Partial | Stored as the bytes of PostgreSQL's `inet_struct` (the family, the number of mask bits and the address). They are written as `network_out` writes them: inet without `/32` or `/128`, cidr with its mask, and a cast to text and `||` write the mask as `network_show` does. Text is read as `network_in` reads it in a literal, a cast, a column, a default and a parameter: the same IPv4 and IPv6 forms, cidr takes the abbreviated and hexadecimal forms and refuses bits to the right of the mask, and a bad text fails with 22P02. The values sort as `network_cmp` does: by family, then the network bits, the mask length and the address, so ORDER BY, DISTINCT, GROUP BY, UNIQUE, an index, `min` and `max` follow it. The comparisons `=`, `<>`, `<`, `<=`, `>` and `>=` have the rows of `pg_operator` for inet, a cidr takes them through its implicit cast, and a string literal is read as an inet, also in `IN`; a comparison with another type fails with 42883. The operators `<<`, `<<=`, `>>`, `>>=`, `&&`, `~`, `&`, `\|`, `+` and `-`, and the functions `host`, `text`, `abbrev`, `masklen`, `family`, `broadcast`, `network`, `netmask`, `hostmask`, `set_masklen`, `cidr`, `inet_merge` and `inet_same_family` run the functions of `network.c` of PostgreSQL, and give its answers and errors. A parameter or a literal of unknown type next to an inet, or as the argument of one of these functions, is read as an inet. A column of inet or cidr that an older version wrote holds text, and is not converted. A function that PostgreSQL has for text, such as `lower` and `length`, fails with 42883 for an inet, as it does there, because an inet casts to text only by assignment. `pg_cast` has the cast of cidr to inet and of inet to cidr, which clears the bits to the right of the mask; a cast to or from text works and a cast to or from any other type fails with 42846, or with 42804 when a value is stored. The functions that take any type (`concat`, `format`, `to_jsonb`, `array_to_string`) write an inet with its output function, and a column can be an array of inet or cidr |
| macaddr and macaddr8 data types | 🟡 Partial | Stored as their 6 or 8 bytes, which sort as the values do, and written as `08:00:2b:01:02:03` by their OUTPUT, in a result, `COPY`, an array, a cast to text and `||`. Text is read as `macaddr_in` and `macaddr8_in` read it in a literal, a cast, a column, a default and a parameter: the same separators and groupings, a six-byte macaddr8 gets `ff:fe` after its third byte, and a bad text fails with 22P02 (22003 for a macaddr byte above 255). The comparisons `=`, `<>`, `<`, `<=`, `>` and `>=` have the rows of `pg_operator` and read a string literal as the type, also in `IN`; a comparison with another type fails with 42883, as in PostgreSQL. ORDER BY, DISTINCT, GROUP BY, UNIQUE and an index work. The casts follow `pg_cast`: macaddr and macaddr8 cast to each other, a cast to or from text works, and a cast to or from any other type fails with 42846, or with 42804 when a value is stored. The operators `~`, `&` and `\|` and `trunc` give the answers of PostgreSQL, and `macaddr = macaddr8` fails with 42725, as in PostgreSQL |
| "char" data type | 🟡 Partial | The one-byte type, not `char(n)`. It is stored as the byte, a number from 0 to 255, so the values sort as unsigned bytes. Text is read as `charin` reads it: the first byte of the text, a backslash and three octal digits as that byte, and nothing as the byte 0. The OUTPUT writes the character, nothing for 0, and a backslash with three octal digits above 127. The comparisons have the rows of `pg_operator`, and a comparison with a text, a varchar or a bpchar casts the `"char"` to text. A function that takes text gets the `"char"` as text. `pg_cast` has the casts to and from int4, text, varchar and bpchar, and a cast to or from any other type fails with 42846. The catalog columns of that type (`relkind`, `typtype`, `contype`, `prokind` and the others of the tables that tursopg serves) are `"char"` columns: their rows are made as text and the table gives the engine the byte, and the stored catalogs keep the letters. The regex operators and `SIMILAR TO` take a `"char"` as text, and a quoted `"CHAR"` is no type (42704), as in PostgreSQL. Gap: the binary format is refused |
| time data type | 🟡 Partial | Stored as the microseconds since midnight, so the stored numbers sort as the values do, and `24:00:00` is the largest. The OUTPUT writes `10:00:00.5`, in a result, `COPY`, a cast to text, `||`, `concat`, `format` and JSON. Text is read as `time_in` reads it (`DecodeTimeOnly`): a date and a time zone in the text are read and left out, as are the other forms of the timestamp INPUT, and a date alone, `epoch`, `infinity`, `today` and a month name fail with 22007. The comparisons have the rows of `pg_operator`, and a string literal is read as the type; a time compared with a date or a timestamp, or with an integer, fails, and a time compared with an interval is cast to an interval. A timestamp, timestamptz or interval casts to a time, which is the time of the day or the part of the interval below one day, and a time casts to an interval. `time ± interval`, `interval + time`, `time - time`, `date + time` and `time + date` are rows of `pg_operator`. Any other operator on a time (`time * 2`, `-time`, `timestamp + time`, `date - time`) runs as the operator of interval, as in PostgreSQL, and `time + time` fails with 42725. `sum` and `avg` of a time give an interval. `LOCALTIME` is `now()::time`. Arrays of time and `time(p)` work. The constant `now` is the time of the start of the transaction, as `LOCALTIME` is. Gaps: the constant `now` has the gaps of the constants of a timestamp; the binary format is refused. |
| Multiranges | ❌ Not supported | |
| NULLs in Array | ✅ Supported | `ARRAY[1, NULL, 3]` round-trips |
| Phrase search | ❌ Not supported | A value of tsvector or tsquery fails with 0A000; no full-text search |
| Range types | ❌ Not supported | A column of a range type, a value of it, and the operators and functions of ranges fail with 0A000 |
| smallserial type | ✅ Supported | serial2/serial4/serial8 aliases too; serial implies NOT NULL + implicit sequence, not PRIMARY KEY |
| Type modifier support | 🟡 Partial | varchar(n) and char(n) lengths enforced (22001 "value too long for type character varying(n)"), char(n) padded with spaces; numeric(p,s) scale applied; a cast to varchar(n), char(n) and numeric(p,s) cuts, pads or rounds as PostgreSQL does; a modifier on a type that takes none (`int4(3)`, `text(5)`, `date(2)`, `"char"(2)`), in a column, a cast or `CREATE DOMAIN`, fails with 42601 as in PostgreSQL, which `typmodin` of `pg_type` decides; an array such as `text(3)[]` is decided by the row of its array (`_text`), and the message names `text[]`; the modifier of another type, such as `timestamp(0)`, `interval(3)` or `bit(8)`, is applied as in PostgreSQL; a modifier on an enum or a domain fails with 42601, as in PostgreSQL |
| UUIDv7 | 🟡 Partial | `uuidv7()` works; no conformance test covers it yet |
| XML data type | ❌ Not supported | A column of type xml, an xml value and the XML functions fail with 0A000 |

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
| ANY_VALUE aggregate | ✅ Supported | |
| DISTINCT ON | 🟡 Partial | Rejected: a volatile function such as `nextval()` or `random()` in the select list; in a query with aggregates, an expression that reads a column outside GROUP BY (PostgreSQL accepts a column that depends on a grouped primary key); an aggregate that appears only in a DISTINCT ON expression; an expression computed on an aggregate when there is no GROUP BY |
| FETCH FIRST .. WITH TIES | ❌ Not supported | `FETCH FIRST n ROWS ONLY` works (lowered to LIMIT); WITH TIES rejected |
| GROUPING SETS, CUBE and ROLLUP support | ❌ Not supported | Translation error |
| INSERT/UPDATE/DELETE RETURNING | ✅ Supported | Including `RETURNING *`; on UPDATE ... FROM, `RETURNING *` is rejected (it would omit the FROM tables' columns) |
| LATERAL clause | 🟡 Partial | LATERAL subqueries work with a comma, [CROSS] JOIN, and LEFT JOIN. Column alias lists such as `AS s(x)` work on subqueries, unnest(), generate_series(), current_schema(), current_database() and version(); outer columns in LIMIT/OFFSET are not supported; LATERAL tvf() is not supported     |
| MERGE | ❌ Not supported | |
| MERGE ... RETURNING | ❌ Not supported | |
| Multirow VALUES | ✅ Supported | In INSERT and as standalone VALUES lists |
| VALUES list in UNION, INTERSECT and EXCEPT | 🟡 Partial | The VALUES list takes the common type of the set operation, and a column of the list that has only string literals or NULLs is text, as in PostgreSQL |
| ORDER BY / LIMIT on a standalone VALUES list | ❌ Not supported | Rejected: "ORDER BY clause is not allowed with VALUES clause" |
| Non-decimal integer literals | ✅ Supported | `0x`, `0o`, `0b` |
| ORDER BY NULLS FIRST/LAST | ✅ Supported | Honored in SELECT, window, and compound SELECT ORDER BY; without it, NULLs sort last for ASC and first for DESC, as in PostgreSQL |
| ORDER BY of a SELECT DISTINCT | ✅ Supported | Every ORDER BY term must be in the select list, as in PostgreSQL |
| ORDER BY a signed integer constant | ❌ Not supported | `ORDER BY +1` and `ORDER BY -(+1)`, also as a DISTINCT ON expression, are rejected. PostgreSQL sorts by the constant, where the engine would read a position in the select list |
| ORDER BY USING operator | 🟡 Partial | Built-in `<` and `>` (including `pg_catalog` qualification) are translated to ascending and descending order; other operators are rejected |
| range_agg range type aggregation function | ❌ Not supported | |
| Recursive queries | 🟡 Partial | WITH RECURSIVE works; GROUP BY, a window function, ORDER BY, LIMIT, OFFSET, a set operation, DISTINCT ON, or DISTINCT after UNION ALL in the recursive term is rejected, because the recursive term runs once for each row and not once for each iteration; SEARCH/CYCLE clauses are rejected; a recursive query whose top-level set operation is not UNION or UNION ALL raises 42P19, and ORDER BY, LIMIT, OFFSET and FOR UPDATE/SHARE on it raise 0A000, as in PostgreSQL |
| regexp_count, regexp_instr, regexp_like | 🟡 Partial | The functions work; no conformance test covers them yet |
| Return OLD and NEW values from modified rows | ❌ Not supported | |
| Row-wise comparison | 🟡 Partial | `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS DISTINCT FROM`, `IN` and `BETWEEN` of row constructors work, also with a subquery on the right (`(a, b) IN (SELECT ..)`, `NOT IN`, `(a, b) = ANY (SELECT ..)`, `(a, b) <> ALL (SELECT ..)`, `= ALL` and `<> ANY`, `(a, b) < (SELECT ..)`); ANY or ALL of a subquery with an operator other than `=` and `<>`, `IS NULL` of a row and a row inside a row fail with 0A000 |
| SELECT ... FOR UPDATE/SHARE | ❌ Not supported | Rejected |
| SELECT FOR NO KEY UPDATE/SELECT FOR KEY SHARE lock modes | ❌ Not supported | Rejected |
| interval data type | 🟡 Partial | Stored as PostgreSQL stores it; input of every `interval_in` form, the postgres output style only, the comparisons and the arithmetic operators of `pg_operator`, `age`, `justify_*` and `make_interval`, type modifiers and arrays; see the date and time paragraph above. |
| SYSTEM_USER | ❌ Not supported | current_user, current_role and session_user are supported |
| TABLE statement | ✅ Supported | |
| Underscores (_) for thousands separators | ✅ Supported | |
| unnest/array_agg | 🟡 Partial | array_agg works; unnest of one array works in FROM and as a whole item of a select list; unnest of several arrays, `unnest(a, b)`, fails with 0A000 |
| Upsert (INSERT ... ON CONFLICT DO ...) | ✅ Supported | DO NOTHING and DO UPDATE SET ... (with EXCLUDED and conflict targets); to use a partial unique index, the target must repeat the WHERE of the index as CREATE INDEX has it, and a different WHERE is rejected |
| Whole-row reference (`t`, `t.*` as one value) | 🟡 Partial | The name of a table of the query that no column has is the row of the table, with the row type that `pg_class.reltype` shows (makeWholeRowVar); `t.*` as an argument or operand is the same value. It works as a result column, in RETURNING, in ON CONFLICT (also `excluded`), in a subquery that reads the table of an outer query, as the argument of `to_json`, `to_jsonb`, `row_to_json`, of an aggregate (`count`, `array_agg`, `json_agg`, `jsonb_agg`) and of a function that takes any type, in a cast to text or record (`record_out`), in `=`, `<>`, `IS [NOT] DISTINCT FROM` and `IN`, which compare each field (`record_eq`), and in `IS [NOT] NULL`, which tests each field. The row of a table or a subquery that an outer join left out is NULL, also in a query that groups its rows. A query that groups its rows does not check the row, as it does not check a column: `SELECT t, count(*) FROM t` gives a row where PostgreSQL fails with 42803. The name of a subquery, a CTE, VALUES or a function in FROM is its row, a value of the type `record` with the columns of the query, in the same uses; the name of a function that returns one value that is not a row is the value. `(t).a` is the column `a` of the row, as `t.a`, and needs the SELECT privilege on each column of `t`. Refused with 0A000: the row of a view of information_schema; `(t).*` and `a(t)`; `unnest` of an array of rows, as in `unnest(ARRAY[s]) AS u(a int)`; a field of a computed row (`(ROW(1, 2)).f1`), a function written as a field (`(t).row_to_json`) and a system column of a row (`(t).ctid`); a name with a schema (`to_json(public.t.*)`); `<`, `<=`, `>`, `>=`, ORDER BY, DISTINCT, GROUP BY, UNION, `min` and `max` of rows; the row of the table, and `(t).a`, in a CHECK constraint, a policy, a generated column, an index expression or a partial index condition; the row of a join in parentheses or of a table in it, as `u` in `t LEFT JOIN (u JOIN v ON ...) ON ...`; a cast to the row type of a table; CREATE TABLE AS with a column that is a row; a row in a result that the client asks for in the binary format (`record_send`) |
| Window functions | 🟡 Partial | Every window function of `pg_proc` works (`row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`), and an aggregate function with `OVER` works (the aggregates of `pg_aggregate` that have code, with `FILTER`), with PARTITION BY, ORDER BY and named WINDOW clauses. An aggregate, `first_value`, `last_value` and `nth_value` take each frame: `ROWS`, `RANGE` or `GROUPS` mode, offsets (`n PRECEDING`, `n FOLLOWING`) and `EXCLUDE`. A `RANGE` offset uses the `in_range` function of `pg_amproc`. A volatile function in a subquery in an argument or in `FILTER` of a call with `OVER` fails with 0A000: `lag((SELECT nextval('s') + t.a)) OVER (ORDER BY a)`. The same call with a volatile argument twice over one window, also when one of them is in the ORDER BY of the query, fails with 0A000: `SELECT sum(nextval('s')) OVER w, sum(nextval('s')) OVER w`. When a query has several different volatile expressions, they can run in another order than in PostgreSQL, so `nextval` can give them other numbers. The rules of a window definition, of an offset and of the place of a call give PostgreSQL's errors. A subquery in an argument or in `FILTER` is computed for each row, also when the function does not read that row: `lag((SELECT 1 / a))` can fail with a division by zero where PostgreSQL returns rows. With `LIMIT`, the arguments of rows after the limit can be computed, and can fail: `SELECT last_value(10 / x) OVER w, lag(x) OVER w FROM t WINDOW w AS (ORDER BY a) ORDER BY a LIMIT 2` can fail with a division by zero when `x` is 0 in row 4. PostgreSQL stops after row 2. A filter on a subquery runs after the window calls of the subquery, and PostgreSQL filters on a PARTITION BY column first: `SELECT * FROM (SELECT g, ntile(g) OVER (PARTITION BY g) FROM t) q WHERE g = 1` fails when a row has `g` = 0. A window call on the left side of a subquery that reads the row around it fails with 0A000: `rank() OVER (ORDER BY a) IN (SELECT t.a)`, `= ANY (SELECT t.a)` and `sum(a) OVER () IN (SELECT t.a)`. The names and types in a named window that no call uses are checked, but its keys are not computed: `SELECT a FROM t WINDOW w AS (ORDER BY 1 / (a - a))` returns rows, and PostgreSQL gives a division by zero. When the query has no ORDER BY, the partitions can come in another order: `SELECT a, row_number() OVER (PARTITION BY a) FROM t` returns the rows with a NULL in `a` first, and PostgreSQL returns them last |
| WITHIN GROUP clause | 🟡 Partial | `mode()`, `percentile_cont` and `percentile_disc` work, with one fraction or an array of fractions, also with `FILTER`. These fail with 0A000: a fraction that reads a column outside GROUP BY (PostgreSQL accepts a column that depends on a grouped primary key, and fails with 42803 on others); a fraction with a subquery that reads a column of an outer query; the hypothetical-set aggregates (`rank`, `dense_rank`, `percent_rank` and `cume_dist` with `WITHIN GROUP`); `ORDER BY ... USING`. The values of each group are kept in memory |
| WITH ORDINALITY clause | 🟡 Partial | Works on generate_series(), unnest(), json_each(), current_schema(), current_database(), version(), and on json_to_record / json_to_recordset and their jsonb_ variants in `ROWS FROM (f(...) AS (...))`; rejected on other functions and on ROWS FROM with several functions. Two columns with the same name, as in `generate_series(1, 2) WITH ORDINALITY AS ordinality`, are rejected. The ordinality column has type `bigint`, as in PostgreSQL |
| WITH queries (Common Table Expressions) | ✅ Supported | Including WITH RECURSIVE; MATERIALIZED hints accepted |
| Writable WITH queries (Common Table Expressions) | ❌ Not supported | "CTE query is not a SELECT statement" |

## Data Definition Language (DDL)

| Feature | Status | Notes |
|---------|--------|-------|
| ALTER object IF EXISTS | 🟡 Partial | ALTER TABLE IF EXISTS ... OWNER TO skips a missing table; for the other subcommands it works when the table exists, but a missing table still errors instead of being skipped |
| ALTER TABLE ... ADD UNIQUE/PRIMARY KEY USING INDEX | ❌ Not supported | Rejected with 0A000 |
| ALTER TABLE ... SET ACCESS METHOD | ❌ Not supported | |
| ALTER TABLE ... SET LOGGED / UNLOGGED | ❌ Not supported | |
| Changing column types (ALTER TABLE .. ALTER COLUMN TYPE) | ❌ Not supported | Rejected with 0A000 |
| CREATE ACCESS METHOD | ❌ Not supported | |
| CREATE TABLE ... (LIKE) with foreign tables, views and composite types | ❌ Not supported | LIKE rejected |
| DROP object IF EXISTS | ✅ Supported | TABLE, INDEX, VIEW, MATERIALIZED VIEW, TYPE, DOMAIN, SEQUENCE, SCHEMA |
| ON COMMIT clause for CREATE TEMPORARY TABLE | ❌ Not supported | Rejected, like TEMP itself |
| REINDEX CONCURRENTLY | ❌ Not supported | REINDEX not supported at all |
| Stored generated columns | 🟡 Partial | GENERATED ALWAYS AS (...) STORED, including ADD COLUMN on an empty table; ADD COLUMN of one on a table with rows is refused with 0A000, where PostgreSQL computes it for each row; the type of the expression is checked against the column type at CREATE (42804), and an expression that is not immutable is refused with 42P17, as in PostgreSQL; a call of a function that CREATE FUNCTION made fails with 0A000 |
| Temporal constraints | ❌ Not supported | |
| Temporary tables (CREATE TEMP TABLE) | ❌ Not supported | Rejected |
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
| Full text search | ❌ Not supported | A column or a value of tsvector or tsquery fails with 0A000 |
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
| Unlogged tables | ❌ Not supported | CREATE UNLOGGED TABLE and CREATE UNLOGGED SEQUENCE are rejected with 0A000 |
| WAL buffer auto-tuning | ❌ Not supported | |

## JSON

| Feature | Status | Notes |
|---------|--------|-------|
| Improved set of JSON functions and operators | ❌ Not supported | |
| JSONB data type | 🟡 Partial | A value is checked and stored as PostgreSQL's jsonb input and output functions do: one field of each name, the fields in jsonb's order, numbers as numeric writes them, and the jsonb output format (`{"a": 1, "b": 2}`). A cast to `jsonb[]` checks and stores each element so, and gives an array of jsonb. Casts follow PostgreSQL's pg_cast rows. Input nested deeper than 1000 levels fails with `54001`, where PostgreSQL's limit depends on `max_stack_depth`. `=`, DISTINCT and ORDER BY compare jsonb values as PostgreSQL does, so `'1'::jsonb = '1.0'::jsonb` is true; a jsonb key of an index or a UNIQUE constraint fails with 0A000 (see CREATE INDEX). A value that an older version stored in the binary form of SQLite's jsonb() is not converted: writing one fails with `0A000`, and reading a stored one gives its bytes |
| JSONB operators `->` and `->>` | 🟡 Partial | `->` and `->>` work: a text key is the name of a field, not a JSON path, and of two fields with the same name the last one counts. `->>` returns text, and `->` returns a value of the type of the document, json or jsonb. The operands are typed as in PostgreSQL: a string literal on the left fails with `42725`, and a text left operand or a bigint key fails with `42883`. An integer key on a scalar returns NULL for json, and for jsonb a scalar is read as an array of one element: `'"x"'::jsonb ->> 0` is `x`, as in PostgreSQL. An index on an expression of type jsonb, such as `(j -> 'a')`, fails with `0A000` (see CREATE INDEX) |
| JSONB operators `@>` and `<@` | ✅ Supported | `@>` and `<@` compare jsonb values as PostgreSQL does, also in an index expression and a stored generated column. A json or text operand fails with `42883` and two string literals fail with `42725`, as in PostgreSQL |
| JSONB operators `#>` and `#>>` | ✅ Supported | `#>` and `#>>` find the value at a path of field names and array indexes, and return it as `->` and `->>` do. The operands are typed as in PostgreSQL: a text value on the right fails with `42883`, and two string literals fail with `42725` |
| JSONB operators `?`, `?\|` and `?&` | ✅ Supported | `?`, `?\|` and `?&` test the keys at the top level. The operands are typed as in PostgreSQL: a json or text left operand, `j ? 1` and a text value on the right of `?\|` and `?&` fail with `42883` |
| JSONB operator `@@` | ❌ Not supported | A jsonpath value fails with 0A000 |
| JSONB operator `-` | ✅ Supported | `-` deletes from jsonb values. The rows of `jsonb - x` in pg_operator take a text, an integer or a text array on the right, so another right operand, such as a boolean, a uuid, a bigint (`j - count(*)`), a json or a jsonb value, fails with `42883`, as in PostgreSQL. A parameter is read as text, as in PostgreSQL. `jsonb_delete` can be called by name |
| JSONB-modifying operators and functions | 🟡 Partial | `\|\|` joins two jsonb values as PostgreSQL does, and `#-`, `jsonb_set`, `jsonb_set_lax` and `jsonb_insert` work. A function that takes a jsonpath fails with 0A000 |
| JSONB subscripting | ❌ Not supported | `j['a']` fails with 0A000 |
| JSON data type | ✅ Supported | A value is stored as it is written, with its spaces, and only its syntax is checked, as in PostgreSQL. A cast to `json[]` checks each element so, and gives an array of json. Casts follow PostgreSQL's pg_cast rows. A json column, or a column of a domain over json, cannot be a column of an index, a UNIQUE constraint or a PRIMARY KEY: the statement fails with 42704, as in PostgreSQL |
| array_to_json | ✅ Supported | |
| json_array_length / jsonb_array_length | ✅ Supported | |
| to_json / to_jsonb / row_to_json | 🟡 Partial | A value is written by its type, as PostgreSQL writes it; to_jsonb uses the jsonb output format. The row of a table, as `to_json(t)`, `to_json(t.*)` or `row_to_json(t [, pretty])`, is written as a JSON object, and is NULL when an outer join left it out (see the whole-row reference in the SQL section). The row of a subquery, a CTE, `VALUES` or a function in FROM is written in the same way. The row of a view of information_schema fails with `0A000`, and so does `row_to_json` of a `ROW` constructor |
| json_strip_nulls | 🟡 Partial | Input nested deeper than 1000 levels errors with `stack depth limit exceeded`, where PostgreSQL's limit depends on `max_stack_depth`; as in PostgreSQL, a text or jsonb argument fails with `42883`, and `jsonb_strip_nulls` takes jsonb |
| json_each | 🟡 Partial | Returns `key` (text) and `value` (json), accepts WITH ORDINALITY and column aliases. Input nested deeper than 1000 levels errors with `stack depth limit exceeded`, where PostgreSQL's limit depends on `max_stack_depth`; as in PostgreSQL, a text or jsonb argument fails with `42883`. `jsonb_each`, `json_each_text` and `jsonb_each_text` work in FROM. In a select list, these functions fail with 0A000, because they return several columns |
| Table functions of SQLite (json_tree, completion, ...) | ❌ Not supported | A call fails with `42883`, as PostgreSQL has no such function. So do the `pragma_*` functions |
| json_to_record / json_to_recordset (and jsonb_ variants) | 🟡 Partial | Work with a column definition list, after the alias or inside ROWS FROM (); WITH ORDINALITY works on the ROWS FROM form; ROWS FROM with several functions is not supported; error messages for malformed input differ from PostgreSQL; an array column (`int[]`) accepts an array literal string such as `"{1,2}"`, and a JSON array fails with 0A000; a column of a domain checks the constraints of the domain |
| SQL/JSON constructors | ❌ Not supported | |
| SQL/JSON: datetime() | ❌ Not supported | |
| SQL/JSON IS JSON | ❌ Not supported | Rejected with 0A000 |
| SQL/JSON JSON_TABLE | ❌ Not supported | |
| SQL/JSON path expressions | ❌ Not supported | A jsonpath value fails with 0A000 |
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
| ROLES | 🟡 Partial | `CREATE ROLE name` with the options `BYPASSRLS`, `NOBYPASSRLS`, `INHERIT`, `NOINHERIT` and `NOLOGIN`, `SET [LOCAL] ROLE`, `RESET ROLE`, `SHOW role`; `GRANT role TO role` and `REVOKE role FROM role` by a superuser, shown in `pg_auth_members`, without `WITH ADMIN`, `WITH INHERIT`, `WITH SET`, `GRANTED BY` or `CASCADE`; a role may `SET ROLE` to the roles it is a member of, and with `INHERIT` has their privileges, acts as the owner of what they own, and is subject to their row-level security policies; roles that are not superusers may read and write the tables they own or were granted `SELECT`, `INSERT`, `UPDATE` and `DELETE` on, with SELECT also needed when a write reads the table's columns, and call `nextval` with `USAGE` or `UPDATE` and `setval` with `UPDATE` on the sequence, create tables, sequences, indexes and functions in a schema that they have `CREATE` on, but not types or domains, which are refused with 0A000, and not change the schema they do not own; `GRANT` and `REVOKE` of privileges on whole tables and sequences, `ALL` included, change `pg_class.relacl`; `GRANT` and `REVOKE` of `USAGE` and `CREATE` on schemas change `pg_namespace.nspacl`, which starts as in PostgreSQL 15 and later (`public` owned by `pg_database_owner`, with `USAGE` for `PUBLIC`), and are refused with 0A000 on `pg_catalog`, `information_schema` and `pg_toast`; a role that is not a superuser needs `USAGE` on a schema to look up a table, sequence, function or type in it, and the search path leaves out the schemas that it has no `USAGE` on, but a DEFAULT that calls an SQL function whose body names a schema without `USAGE` runs, where PostgreSQL gives 42501, because the body of a DEFAULT is bound once, when the schema is read; renaming or indexing a table, and giving it to a new owner, need `CREATE` on its schema as in PostgreSQL; `TRUNCATE` needs the `TRUNCATE` privilege; `CREATE TABLE` and `ALTER TABLE ... ADD FOREIGN KEY` need the `REFERENCES` privilege on the table that a foreign key references; the `TRIGGER` privilege lets a role create a trigger on the table, and the `MAINTAIN` privilege lets a role do nothing yet; `pg_roles` lists the built-in `postgres` superuser, `pg_database_owner`, and created roles; `DROP ROLE` and `DROP ROLE IF EXISTS` by a superuser, which fail while the role owns a relation, has privileges on one or on a schema, or is a policy's role, and drop its memberships; roles belong to one database file, not to the whole server as in PostgreSQL |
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
| CREATE FUNCTION | 🟡 Partial | Only `LANGUAGE sql` functions that return one value and whose body, given with `AS`, is one `SELECT` of one expression without `FROM`: the function is inlined where it is called, so it cannot return a set, modify data, call itself or have a subquery in its body. Also trigger functions in `LANGUAGE plpgsql` whose body assigns to columns of NEW (`NEW.column := value`), declares variables in blocks and assigns to them, runs `IF`, `CASE` and `RAISE EXCEPTION`, reads the TG_ variables, such as `TG_OP` and `TG_ARGV`, and returns NEW, OLD or NULL. A variable in a query, an assignment to a TG_ variable, and a declaration with `ALIAS FOR`, `COLLATE`, `%TYPE` or a type modifier, such as `varchar(3)`, are refused with 0A000. An assignment and the condition of an `IF` or a `CASE` convert their value as PL/pgSQL does, also through text when no cast exists. `RAISE EXCEPTION` takes `%` parameters, the options `MESSAGE`, `DETAIL`, `HINT` and `ERRCODE`, and `RAISE SQLSTATE 'code'`, and raises P0001 when it gives no code; the other levels, the name of a condition, as in `RAISE unique_violation` or `ERRCODE = 'unique_violation'` (when the RAISE runs), and the other options are refused with 0A000. The errors of an assignment, of the condition of an `IF`, of the selector and the values of a `CASE` and of the parameters and options of RAISE EXCEPTION, such as 42703 for a field that NEW does not have, come when the statement that fires the trigger is prepared, also when it changes no row. `CREATE OR REPLACE FUNCTION` of a function that an index uses, in an index expression or in the WHERE of a partial index, directly or through the body of another function, is rejected with 0A000, because a DELETE would compute the keys of the rows again with the new body. Not supported: `SECURITY DEFINER`, `STRICT` with parameters, `SET`, `SUPPORT`, `TRANSFORM`, `WINDOW`, parameter defaults, `OUT` and `VARIADIC` parameters, a function with the name and number of arguments of a built-in function of tursopg or PostgreSQL, a function in `pg_catalog` or `information_schema`, and two functions of a schema with the same name and number of arguments. The types of the arguments choose the function of a call in a statement, as in PostgreSQL: among the functions that the schemas of the search path define with the name, and a call with an argument that has no implicit cast to the type of the parameter fails with 42883. A call in the body of another function, in a CHECK constraint, in an index expression and in a policy is chosen in the same way. Parameters and results can have array, enum, domain and polymorphic types, such as `anyelement`. A role creates a function in a schema that it has CREATE on; every role may call one. The built-in functions that PostgreSQL writes in SQL with a `RETURN` body, such as `date_part(text, date)`, `age(timestamp)`, `round(numeric)` and the `overlaps` functions, are inlined in the same way. Those with a `BEGIN ATOMIC` body that is one `SELECT` of one column from a table (`obj_description`, `col_description`, `shobj_description`) take the place of the call as a scalar subquery. `ts_debug`, which returns a set, fails with 0A000. See MANUAL.md |
| DROP FUNCTION | 🟡 Partial | The argument list selects a function by the names of the types of its parameters, without their schema. The drop fails with `2BP01` for a built-in function of PostgreSQL, and while a default, a `CHECK` constraint, a view or a trigger calls the function. `CASCADE` drops the triggers that execute the function or whose `WHEN` condition calls it, without a NOTICE, and fails with `0A000` when another object calls the function, because tursopg cannot drop that object too. See MANUAL.md |
| CREATE TRIGGER / DROP TRIGGER | 🟡 Partial | `CREATE TRIGGER name BEFORE { INSERT \| UPDATE [ OF column [, ...] ] \| DELETE } ON table FOR EACH ROW [ WHEN ( condition ) ] EXECUTE { FUNCTION \| PROCEDURE } f(arguments)` stores the trigger in `pg_trigger`. A statement that fires the trigger runs its function for each row: `RETURN NEW` keeps the row, `RETURN OLD` keeps the old row of an UPDATE, and `RETURN NULL` skips the row and the later triggers of the row. A trigger of `UPDATE OF` fires when the SET list of the UPDATE, or of `INSERT ... ON CONFLICT DO UPDATE`, names a column of its list; as in PostgreSQL, a generated column in the list makes it fire for each UPDATE. The trigger depends on the columns of its list: `RENAME COLUMN` keeps it on its column, and `DROP COLUMN` of such a column fails with `2BP01` (`DROP COLUMN ... CASCADE` is refused with `0A000`). A `WHEN` condition runs for each row, after the earlier triggers of the row, with the checks and errors of PostgreSQL, and the trigger depends on the columns that it reads and the functions that it calls. On a table with an integer primary key, a BEFORE UPDATE trigger whose function returns OLD fails with `0A000`, because a trigger cannot keep the old key of the row. When a BEFORE trigger of a child table skips the row of a foreign key action, such as `ON DELETE CASCADE` or `ON UPDATE CASCADE`, tursopg fails the statement with `23503`, where PostgreSQL completes it and keeps the child row without its parent. `TRUNCATE` fires no trigger, as in PostgreSQL. Refused with `0A000`: AFTER, INSTEAD OF, FOR EACH STATEMENT (the default without FOR EACH), TRUNCATE, more than one event, a WHEN condition that reads a system column of OLD, REFERENCING, CONSTRAINT TRIGGER, OR REPLACE, a trigger on a temporary table, and a built-in trigger function. `DROP TRIGGER [IF EXISTS] name ON table`. `DROP TABLE` drops the triggers of the table. No NOTICE names what `IF EXISTS` skips. See MANUAL.md |
| Column level triggers | 🟡 Partial | BEFORE ROW triggers of `UPDATE OF` columns; see CREATE TRIGGER |
| CREATE PROCEDURE syntax for SQL stored procedures | ❌ Not supported | |
| Event triggers | ❌ Not supported | |
| FILTER clause for aggregate functions | ✅ Supported | |
| ORDER BY support within aggregates | ✅ Supported | |
| Per function GUC settings | ❌ Not supported | |
| Per function statistics | ❌ Not supported | |
| RETURN QUERY EXECUTE | ❌ Not supported | |
| RETURNS TABLE | ❌ Not supported | |
| Statement level triggers | ❌ Not supported | Refused with `0A000` |
| Statement level TRUNCATE triggers | ❌ Not supported | |
| Triggers on views | ❌ Not supported | |
| Variadic functions | ❌ Not supported | VARIADIC arguments rejected |
| WHEN clause for CREATE TRIGGER | 🟡 Partial | BEFORE ROW triggers; a condition that reads a system column of `OLD` is refused with `0A000`. `pg_trigger.tgqual` has the typed tree of tursopg, not the node tree of PostgreSQL; see CREATE TRIGGER |

## Procedural Languages

| Feature | Status | Notes |
|---------|--------|-------|
| Procedural languages (PL/pgSQL, PL/Python, ...) | 🟡 Partial | Only trigger functions in PL/pgSQL whose body declares variables in blocks, assigns to them and to columns of NEW, runs IF, CASE and RAISE EXCEPTION, reads the TG_ variables, and returns NEW, OLD or NULL, which BEFORE ROW triggers run. CREATE FUNCTION of other PL/pgSQL functions, in other languages, and DO are rejected with an error. See MANUAL.md |
| CASE in pl/pgsql | 🟡 Partial | Only in trigger functions, the only PL/pgSQL functions that tursopg runs. See MANUAL.md |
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
| pl/pgsql installed by default | 🟡 Partial | `pg_language` and `pg_extension` list `plpgsql`, and CREATE FUNCTION defines trigger functions in it; see CREATE FUNCTION |
| Polymorphic functions | 🟡 Partial | A function of `CREATE FUNCTION` can have polymorphic parameters and results, such as `anyelement` and `anycompatible`; see CREATE FUNCTION |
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
| CREATE EXTENSION .. CASCADE | 🟡 Partial | Accepted. The extensions that this build has require no other extension |
| Extension installation | 🟡 Partial | Only extensions that this build has, in their default version only. The function of an extension that this build has no port of is not made. A version that PostgreSQL installs and this build does not, such as pgcrypto 1.3, fails with 0A000 |
| Trusted extensions | 🟡 Partial | Only a superuser installs an extension: tursodb has no privileges on a database |
| Function of an extension in a domain | 🟡 Partial | A `CHECK` or `DEFAULT` of a domain that calls one without its schema fails with 0A000. The same call with the schema, `public.uuid_nil()`, works |
| DROP EXTENSION | 🟡 Partial | RESTRICT. CASCADE fails with 0A000 when a stored default or CHECK calls a function of the extension. A default or CHECK that calls an SQL function whose body calls a function of the extension fails with 0A000, where PostgreSQL drops the extension. plpgsql cannot be dropped |
| ALTER EXTENSION | ❌ Not supported | |
| COMMENT ON EXTENSION | 🟡 Partial | Installed extensions. `plpgsql` is a built-in object and fails with 0A000 |
| pg_available_extensions() | ✅ Yes | Lists the extensions that this build has: plpgsql, pgcrypto and uuid-ossp |

## Internationalisation

| Feature | Status | Notes |
|---------|--------|-------|
| Built-in, platform independent immutable collation | ✅ Supported | `pg_c_utf8` compares, sorts and changes case as in PostgreSQL |
| casefold | 🟡 Partial | `casefold` works; no conformance test covers it yet |
| Column-level collation support | 🟡 Partial | A column and an expression can have any collation of `pg_collation`. Text compares and sorts with `C`, `POSIX`, `ucs_basic`, `default`, `pg_c_utf8` and `pg_unicode_fast`; a comparison, a sort or an index key with another collation, such as `en_US` or an ICU collation, fails with 0A000. CREATE COLLATION is rejected with 0A000 |
| Database level collation | ❌ Not supported | |
| Default ICU collations for clusters/databases | ❌ Not supported | |
| EUC_JIS_2004 / SHIFT_JIS_2004 support | ❌ Not supported | |
| ICU collations | ❌ Not supported | |
| LIKE comparisons for nondeterministic collations | ❌ Not supported | |
| Multibyte encoding support, incl. UTF8 | 🟡 Partial | UTF-8 only (Turso native encoding); no other server encodings |
| Multiple language support | ❌ Not supported | |
| Nondeterministic collations | ❌ Not supported | |
| pg_unicode_fast collation | 🟡 Partial | It compares, sorts and changes case as in PostgreSQL; no conformance test covers it yet |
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
| psql named prepared statements | ✅ Supported | SQL-level PREPARE, EXECUTE and DEALLOCATE. EXECUTE converts each argument to the type of its parameter as an assignment does, and computes it once. A statement named in PREPARE and one named in a Parse message are separate sets, so a name can be used in both |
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
| pgcrypto | 🟡 Partial | gen_random_bytes and gen_random_uuid. The other functions of the extension are not made, so a call of one fails with 42883 |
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
| uuid-ossp | 🟡 Partial | uuid_nil, uuid_ns_dns, uuid_ns_url, uuid_ns_oid, uuid_ns_x500 and uuid_generate_v4. Not made: uuid_generate_v1, uuid_generate_v1mc, uuid_generate_v3 and uuid_generate_v5. gen_random_uuid() is in the core |
| xml2 | ❌ Not supported | |

## Network

| Feature | Status | Notes |
|---------|--------|-------|
| Full SSL support | ❌ Not supported | SSLRequest answered with "SSL not available"; plaintext only |
| IPv6 support | 🟡 Partial | Server binds whatever address it is given, including IPv6 literals; no dual-stack handling |
| V2 client protocol | ❌ Not supported | |
| V3 client protocol | 🟡 Partial | Via pgwire: simple query and extended query (Parse/Bind/Execute/Describe/Sync) protocols; trust auth only; parameter values must be text-format; Execute row limits ignored (no portal suspension); text COPY TO STDOUT in simple queries; a RowDescription gives the length (`pg_type.typlen`) and the type modifier of each column as PostgreSQL does, but 0 for the table oid and the column number; no COPY FROM STDIN, CancelRequest, or NotificationResponse; a simple query with several statements runs each statement in its own transaction, not in one implicit transaction block |

## Platforms

Not applicable: the Turso Postgres frontend is Rust and builds on every
platform Turso supports; PostgreSQL's platform/compiler feature entries do
not carry over.

Each built-in relation that tursopg serves has its row in `pg_class`, with
PostgreSQL 18's OID and values. The rows come from the running binary.
`pg_attribute` lists the columns of the same relations.
