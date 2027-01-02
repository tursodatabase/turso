# Schema namespaces

This document describes how Turso manages schema namespaces: what a namespace is, how it is stored, how a written name resolves to one, how namespaces are created and dropped, and what the SQLite and Postgres frontends do with them. It is for people working on `core/` and `postgres/`.

## What is a namespace?

A namespace is a set of object names. For example, two tables can have the same table name if they are in different namespaces. In SQLite, two tables have the same name if a database is attached to the main database. In Postgres, you have the same thing if the tables belong to different Postgres schemas. In other words, a namespace is a unified view of the object names that are visible to a connection.

Every database has one namespace to begin with, the root namespace, whose id is `NamespaceId::ROOT`. For SQLite it holds the objects of the database itself, and an attached database is the root namespace of another database, so SQLite's "same name in two databases" is this mechanism. The main database can also have namespaces, each with its own tables, views, indexes, triggers and sequences. Postgres schemas are namespaces, `public` included, so "same name in two schemas" is the same mechanism again. In a Postgres database the root namespace holds only the engine's own tables and the catalog tables.

The types live in `core/namespace.rs`:

- `NamespaceId` is the id of a namespace within one database's schema.
- `NamespaceRef` is a database id together with a namespace id. It is the place a name resolves to. `NamespaceRef::root_of(database_id)` is the root namespace of a database.
- `Qualifier` is a name that qualifies object names in SQL, such as `main`, `aux`, `public` or `app`, together with the `NamespaceRef` it refers to. A qualifier is not a namespace: it names one.
- `Qualifiers` is the connection's table of those names. ATTACH adds a qualifier to it with `Connection::add_qualifier`; the qualifiers of the namespaces stored in the main database are not added but read from the schema, so they follow its transactions and reloads.

`Schema` in `core/schema.rs` is the catalog of one database. It keeps the objects of each namespace apart, and every accessor takes the namespace id first: `get_table(namespace, name)`, `get_indices(namespace, table)`, `get_view`, `get_sequence`, `triggers(namespace)`, and so on. An object is always looked up by `(NamespaceId, bare name)`. The bare name is the name the user wrote, `users`, never an encoded form. Nothing above the schema loader and the DDL writers knows how a namespace is written to disk.

## Namespace representation

The engine has no table for namespaces. A dialect has default namespaces, which a new database has and which have no stored row (`SchemaFacts::default_namespaces`). The catalog of the dialect records the drop of a default namespace, and stores the other namespaces: `Catalog::emit` stores the row of a new namespace and puts its id into a register, `Catalog::emit` deletes the row of a dropped one, and a load step of the catalog (`Catalog::load_steps`) reads the `(id, name)` rows and the ids of the dropped default namespaces, and gives them to `Schema::load_namespace_names`. Core has no step of its own for that: the catalog of a dialect that supports namespaces must have one. The catalog of SQLite stores none and refuses both commands. The Postgres frontend has the default namespace `public`, and stores the schemas that statements create in the stored table of `pg_namespace` in the root namespace, shown in the figure below with the `sqlite_schema` rows of the objects.

![On-disk format](namespaces/ondisk.svg)

A row of `pg_namespace` records a namespace: its oid, which is the rowid and the id of the namespace, and its name. The open functions of the frontend create the stored table, which is empty in a new database: `public` is a built-in row, as `pg_catalog` is. A namespace of a stored row exists while its row exists, so a schema can be empty. The id of a namespace is the oid of its row, as in PostgreSQL: `public` is namespace 2200, and a new schema takes the next oid of the database, 16384 or more. So a table `users` of `public` is stored as `__turso_ns2200_users`.

Before the open functions create `pg_namespace`, the database stores no namespaces and has only the default one, `public` with id 2200. A database that is opened with the Postgres dialect but without those open functions stays in that state, and CREATE SCHEMA and DROP SCHEMA fail in it.

The objects of a namespace share the one `sqlite_schema` with the engine's tables of the root namespace, so their names encode the namespace. An object `users` of the namespace with id 16384 is stored under the name `__turso_ns16384_users`. The `name` and `tbl_name` columns of its row use that name, and so does the SQL text of the row: the loader reads `CREATE TABLE __turso_ns16384_users (...)` and decodes it to table `users` of namespace 16384. Views, indexes, triggers and sequences are named the same way. Encoding the id rather than the name means the mangled names of two schemas can never collide, whatever the schemas are called: `app."sub.t"` and `"app.sub".t` are different tables, and `public."app.x"` is not a table of schema `app`.

The objects the engine derives from a table also use the mangled name and live in the root namespace: the autoincrement sequence of `app.users` is `__turso_internal_autoincrement___turso_ns16384_users`, the backing table of a sequence is named after the mangled sequence name, the hidden state tables of a materialized view are named after the view's mangled name, and the rows of `sqlite_sequence` and `sqlite_stat1` name the mangled table. The maintenance of a materialized view knows the view by that mangled name, its view key.

The encoding is confined to two places:

- The loader decodes. `add_stored_table`, `add_stored_view`, `add_stored_trigger` and `populate_indices` in `core/schema.rs` call `demangle_name`, and `load_sqlite_stat1_row` decodes the `tbl` column. The schema rows carry only the id of a namespace, so the names are read with the query of the catalog after the schema rows: when the database is opened, after the MVCC bootstrap, whose recovery rebuilds the schema from the schema rows, and when a connection reparses the schema. A materialized view is built while the schema loads, and its body names tables by their namespace, so until the names are read the views wait in the schema and are built once they are.
- The DDL writers encode. `Resolver::mangle_name(namespace, name)` is the name to write into a schema row, and `Resolver::name_in_sql` is the name to write into stored SQL text. CREATE TABLE, CREATE TABLE AS, CREATE INDEX, CREATE VIEW, CREATE TRIGGER, CREATE SEQUENCE and ALTER TABLE use them.

Only a database of a dialect that supports namespaces decodes these names, reads the stored namespaces, or refuses `__turso_ns...` as a user name. `SchemaFacts::supports_namespaces` says so; it is true for the Postgres dialect and false for SQLite, and the schema keeps the answer for its loader. SQLite allows a table called `__turso_ns1_t`, and a database made by SQLite may hold one, so under the SQLite dialect such a name is the name of an ordinary object of the root namespace and nothing is decoded. A database is always opened with the dialect that made it, so a Postgres database never reads its mangled names as plain ones.

VACUUM INTO copies the table that stores the namespaces like the other tables, and names the namespaces of the copy just before it copies the rows of their tables, which it inserts by the namespace's name. Naming them earlier would not last: switching the copy to MVCC reloads its schema.

Limits of the format:

- Databases with schemas in `turso-postgres-schema-*.db` files from earlier versions are not read and are not migrated.

## Object name resolution

Object name resolution happens through a connection, which has a set of namespaces represented by the `Qualifiers` in-memory data structure.

![Object name resolution](namespaces/resolution.svg)

The figure shows `public.users` shadowed by `app.users`: with `app` first on the search path, the bare name `users` resolves to namespace 16384.

`Qualifiers` maps each name to a `NamespaceRef`. `main` and `temp` always exist and refer to the roots of the main and temp databases. ATTACH adds a name for the root of the attached database. `Connection::qualifiers(schema)` adds every namespace of the main database under its name, read from the schema in memory; for a Postgres database that includes `public`. When the schema has no namespaces, as a SQLite database never has, it returns the connection's own `Qualifiers` without copying them.

The resolver (`core/translate/emitter/mod.rs`) turns a written name into a `NamespaceRef`:

- A qualified name, `app.users`, is looked up in the namespace called `app`.
- An unqualified name, `users`, is looked up through the search order, a list of namespaces. With no search path the order is main, then the attached databases by id. With a search path it is the namespaces of the names that exist, each once, so `public` and `app` can both be in the order although both are in the main database. The first namespace of the order is where CREATE puts an object whose name has no namespace. Temp is not in the list: it comes before the list when the connection has a temp database.
- The body of a view or trigger resolves names written without a namespace in the namespace of the view or trigger, not in the search path of the session that runs it. A trigger created without a namespace goes into the namespace of its table.
- The engine's virtual tables, such as table-valued functions and a frontend's catalog tables, exist only in the root namespace and are found from every namespace when no namespace of the search order has an object of that name, the way PostgreSQL's `pg_catalog` is on every search path.
- A dialect can name a catalog namespace (`SchemaFacts::catalog_namespace_name`, `pg_catalog` in PostgreSQL) whose relations are in the root namespace of main. Its relations (`Dialect::is_catalog_relation`) are found at the place where the search path names that namespace, and before every namespace of the order when the path does not name it. The typer gets the same order, with the root namespace of main at that place (`Connection::search_order_with_catalog`).

Once resolved, the namespace travels with the object through the planner and into the bytecode:

- `JoinedTable` and `OuterQueryReference` in `core/translate/plan.rs` have a `namespace: NamespaceRef`, so two tables named `users` in two schemas are different tables in a plan.
- The opcodes that change the schema in memory (`DropTable`, `DropView`, `DropIndex`, `DropTrigger`, `DropSequence`, `AddNamespace`, `DropNamespace`, `RenameTable`, `DropColumn`, `SetColumnData`, `AlterColumnData`) and the sequence opcodes have a `namespace: NamespaceId` next to the database id.
- A foreign key records the namespace of its parent table (`ForeignKey::parent_namespace`), so a table of one schema can reference a table of another, and the checks that find the foreign keys referencing a table scan every namespace.
- Analyze statistics are keyed by `(NamespaceId, table name)`.

Places that address an internal table like `sqlite_schema` name `NamespaceId::ROOT` explicitly.

## Creating and dropping namespaces

`CREATE SCHEMA app` and `DROP SCHEMA app` are statements of core (`translate_create_schema` and `translate_drop_schema` in `core/translate/schema/mod.rs`), accepted only when the dialect supports namespaces. They exist only in the AST: the SQLite parser has no such syntax, and a frontend runs them through `Connection::create_namespace` and `drop_namespace`, which prepare the statement without parsing it.

CREATE SCHEMA asks the catalog of the dialect to store the namespace, and the catalog gives it its id. The Postgres frontend takes the id from the oid counter, which never gives an oid twice, so an id whose objects are still stored is never given out again. CREATE SCHEMA then names the namespace in the schema in memory with the `AddNamespace` opcode, and bumps the schema cookie. The cookie change makes the namespace visible to every connection of the database, and the row is deleted again if the transaction rolls back.

DROP SCHEMA deletes the row and forgets the name with the `DropNamespace` opcode. The objects stored under the id stay until they are dropped, so the caller drops them first; the id is not reused while any of them remain.

`Connection::create_namespace(name)` and `Connection::drop_namespace(name)` run these statements for a frontend that creates schemas from its own syntax.

## SQLite frontend

Only root namespaces exist, so every `NamespaceRef` is the root of some database, the search order is main, then the attached databases, and every lookup finds what it found when the catalog was keyed by database alone. `CREATE SCHEMA` is refused, and a name that looks like a mangled name is an ordinary name.

## Postgres frontend

The frontend (`postgres/frontend/session.rs`) maps the statements:

- Opening a new database, a file that is empty or an in-memory database, has the namespace `public`, as a database that CREATE DATABASE made has in PostgreSQL. A dropped `public` stays dropped for later connections until CREATE SCHEMA public. A database whose tables are in the root namespace and in no schema, as an earlier version of tursopg or SQLite made it, is refused when a session connects, since every table would be hidden otherwise. `search_path` starts as `"$user", public`. An object qualified with `main` or `temp` is refused with `schema "main" does not exist`, as PostgreSQL has no such schemas, so the root namespace of a PostgreSQL database holds only the engine's own tables.
- `CREATE SCHEMA app` creates the namespace `app`. Its elements, if any, are created in it.
- `DROP SCHEMA app [CASCADE]` lists the objects of the namespace through the catalog, drops them, then drops the namespace. Without CASCADE a namespace that still has objects is refused. `public` is dropped like any other schema. It is a built-in row of `pg_namespace` and has no stored row, so `DROP SCHEMA public` writes a tombstone for the built-in row in `__turso_internal_pg_tombstones`, and the load step gives core the id 2200 as a dropped default namespace. `CREATE SCHEMA public` then stores a row with a new oid, as in PostgreSQL.
- Every table a foreign key names is rewritten to the table's mangled name before the statement is translated, because the stored text names the table as it is stored. A table named with a schema is in that schema; a table named without one is in the first schema of the search path that has it, or else in the schema the statement creates its table in. A foreign key to another database is refused.
- The stored text of a table names it by its mangled name, so a serial column read back from that text takes its default from its sequence's mangled name, which names the namespace by its id.
- A missing namespace is reported as `schema "x" does not exist`.

`pg_namespace` lists the schemas. `public` has OID 2200, and the OID of any other namespace is its id, which comes from the oid counter, so it stays the same while other schemas come and go. `pg_class`, `pg_tables`, `pg_indexes`, `pg_sequences` and the other catalogs iterate every namespace of the main database and report each object under its schema. The root namespace and attached databases are not schemas and are not listed.

Limits of the frontend:

- `ALTER TABLE RENAME` rewrites the table's own rows and the views that read the table, but does not rewrite references written without a schema inside the trigger bodies of the same schema on disk.
