//! Generates the Rust tables of `turso_pg_catalog` from `postgres.bki` and
//! `initdb.bki`.
//!
//! `postgres.bki` is what PostgreSQL's `genbki.pl` writes from the catalog
//! data files of its source tree: every built-in row of every system
//! catalog, with each reference to another row already an oid and each
//! default filled in. `initdb` reads it to fill a new cluster.
//!
//! `initdb` then adds and changes rows with SQL. `initdb.bki` has the rows
//! of each catalog of a cluster after `initdb` has finished, as `insert`
//! lines of the same syntax. The generator takes the columns and the
//! indexes of a catalog from `postgres.bki` and its rows from `initdb.bki`.
//!
//! The file has one block per catalog:
//!
//! ```text
//! create pg_cast 2605
//!  (
//!  oid = oid ,
//!  castsource = oid ,
//!  castcontext = char
//!  )
//! open pg_cast
//! insert ( 10000 20 21 714 a f )
//! close pg_cast
//! ```
//!
//! A catalog that `create` marks `bootstrap` has no `open` line: its rows
//! follow the column list. The values of a row are separated by spaces.
//! `_null_` is NULL. A value with a space or punctuation is in single
//! quotes, and a quote inside it is written twice.
//!
//! The generator has these parts, one in each module:
//!
//! - `grammar` reads the commands of the file with chumsky parsers.
//! - `bki` puts the rows of each catalog together.
//! - `defaults` sets the argument defaults of the rows of `pg_proc` from
//!   `system_functions.sql`, which `postgres.bki` does not have.
//! - `sql_bodies` reads the SQL body text of the built-in SQL functions.
//! - `column` gives a column its Rust type, and a value its Rust expression
//!   and its SQL value.
//! - `sql` writes the `CREATE TABLE` and `CREATE INDEX` statements of a
//!   catalog.
//! - `table` works out the columns, the key, the SQL and the order of the
//!   rows of a catalog once, for all that the generator writes.
//! - `pin` reads the oids of the rule that says which objects are pinned,
//!   and checks the rule against the rows of `pg_depend`.
//! - `version` computes the version of the built-in rows of a catalog.
//! - `size` measures the size of the built-in rows in a database file.
//! - `emit` writes the struct, the table, the lookup, the SQL and the
//!   built-in catalog of a catalog.
//! - `text_out`, a file of `turso_pg_catalog`, gives the text that
//!   PostgreSQL prints for a vector, an array and a `float4`.
//!
//! Each catalog of the file gets a struct and a table. A catalog without
//! built-in rows gets an empty table. A catalog gets a lookup by oid when
//! a unique index of the file is on its first column alone.
//!
//! # A row that a statement stores
//!
//! The struct of each catalog also makes the rows that statements store.
//! The generator writes the same code for each catalog, and only the
//! columns of the catalog decide what it writes:
//!
//! - A catalog with a text column gets a struct with a type parameter for
//!   its texts: `PgClass<S = &'static str>`. `PgClass` is a built-in row,
//!   and `PgClass<String>` is a row that owns its texts. A text column is a
//!   `name`, `text` or `pg_node_tree` column, or a column of a type that the
//!   generator does not read, such as `timestamptz`. A catalog without a
//!   text column, such as `pg_depend`, gets a struct without a parameter,
//!   which is both forms.
//! - The owning form implements `StoredRow` of `turso_pg_catalog`.
//!   `write_values` writes the row in the form of the built-in rows,
//!   `from_values` reads the row back from these values, and `as_ref` gives
//!   the row with its texts borrowed: `PgClass<&str>`.
//!
//! A list field (a vector or an array) holds the static elements of a
//! built-in row in each form. An owning row thus cannot hold a new list,
//! and `from_values` gives None for a row with a list that is not NULL.
//!
//! # The catalog as a SQLite table
//!
//! Each catalog also gets the SQL that stores it in a SQLite table:
//! `CREATE_SQL`, a `CREATE TABLE` statement with the columns of the file
//! in their order, and `INDEX_SQL`, a `CREATE INDEX` statement for each
//! `declare index` and `declare unique index` line of the catalog, with
//! the name of the index in PostgreSQL. The statements have no collations
//! and no operator classes.
//!
//! A column is `NOT NULL` when PostgreSQL makes it NOT NULL: the column
//! list forces it with `FORCE NOT NULL`, or the column and each column
//! before it have a type of fixed width, as `genbki.pl` decides. When
//! a unique index is on `oid` alone, `oid` is the `PRIMARY KEY` of the
//! table and the index has no statement in `INDEX_SQL`. The type of the
//! column can be the rowid of a table, so the rowid of a stored row is its
//! oid.
//!
//! A column has the SQLite type of the values that the built-in rows
//! write for it, as the next section gives them: `INTEGER`, `REAL` or
//! `TEXT`. The table is STRICT, so a column holds only values of its type.
//! `COLUMNS` gives the name and the PostgreSQL type of each column.
//!
//! # The built-in rows of a catalog
//!
//! Each catalog gets a `BuiltinCatalog` of `turso_pg_catalog`: `PG_CAST_CATALOG`
//! for `pg_cast`, with `CREATE_SQL`, `INDEX_SQL` and the built-in rows of the
//! table of the catalog. `BUILTIN_CATALOGS` has them all. The built-in rows write the
//! values of a row in the order of the columns of `CREATE_SQL`, as
//! PostgreSQL 18 prints them in its text output format:
//!
//! | bki type                                    | SQL value                         |
//! |---------------------------------------------|-----------------------------------|
//! | `oid`, `regproc`, `xid`, `int2`, `int4`, `int8` | integer                       |
//! | `bool`                                      | integer 1 or 0                    |
//! | `float4`                                    | real: the `f64` of the shortest text of the `f32`, so `0.01` and not `0.009999999776482582` |
//! | `char`                                      | text of one ASCII character, and an empty text for the zero byte |
//! | `name`, `text`, `pg_node_tree`              | text, as in the file              |
//! | `oidvector`, `int2vector`                   | text: the elements separated by spaces, such as `23 25`, and an empty text for no elements |
//! | `_oid`, `_int2`, `_float4`, `_char`, `_text`, `_aclitem` | text: the elements in braces, separated by commas, such as `{i,o}`, with the quotes of `array_out` |
//! | the other types                             | none: a value stops the generation |
//!
//! NULL is NULL. A `float4` in an array has the text of `float4out`, such
//! as `1e+10`.
//! The version of the built-in rows is computed when the file is generated: the
//! module `version` describes it.

mod bki;
mod column;
mod defaults;
mod emit;
pub mod errcodes;
#[allow(dead_code)]
#[path = "../../src/float_out.rs"]
mod float_out;
mod grammar;
mod pin;
#[path = "../../src/pinned.rs"]
mod pinned;
mod size;
mod sql;
mod sql_bodies;
mod table;
#[path = "../../src/text_out.rs"]
mod text_out;
mod version;

use table::Table;

/// A value of a column of a built-in catalog, as the built-in rows of the catalog
/// write it.
#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
}

/// The text of each file of `postgres/catalog/upstream` that the generator
/// reads.
#[derive(Clone, Copy)]
pub struct Upstream<'a> {
    /// `postgres.bki`: the columns and the indexes of each catalog.
    pub bki: &'a str,
    /// `system_functions.sql`: argument defaults and SQL function bodies.
    pub system_functions: &'a str,
    /// `initdb.bki`: the rows of each catalog.
    pub initdb: &'a str,
    /// `pin_oids.h`: the oid ranges and the oid of the schema `public`.
    pub pin_oids: &'a str,
}

/// The Rust source of the pin rule and of a struct, a table and a built-in
/// catalog for each catalog of `postgres.bki`. Fails when a file has
/// something this generator does not know: a command, a column type, a
/// symbol or a quoting form. A new PostgreSQL release then stops the
/// generation instead of producing wrong rows.
pub fn generate(upstream: &Upstream) -> Result<String, String> {
    let catalogs = catalogs(upstream)?;
    let oids = pin::PinOids::parse(upstream.pin_oids)?;
    let rule = pin::rule(&catalogs, &oids)?;
    let mut code = String::from(emit::HEADER);
    pin::emit(&mut code, &oids, &rule);
    let mut tables = Vec::with_capacity(catalogs.len());
    for catalog in &catalogs {
        let table = Table::of_catalog(catalog)?;
        emit::emit_catalog(&mut code, &table)?;
        tables.push(table);
    }

    let unshared_bytes = size::measure_unshared_catalogs(&tables)?;
    emit::emit_builtin_catalogs(&mut code, &tables, unshared_bytes);
    emit::emit_sql_bodies(
        &mut code,
        &sql_bodies::read(&catalogs, upstream.system_functions)?,
    );
    Ok(code)
}

/// The catalogs of `postgres.bki`, with their rows in `initdb.bki` and the
/// argument defaults of `system_functions.sql`.
fn catalogs(upstream: &Upstream) -> Result<Vec<bki::Catalog>, String> {
    let mut catalogs =
        bki::parse(upstream.bki).map_err(|error| format!("postgres.bki: {error}"))?;
    bki::replace_rows(&mut catalogs, upstream.initdb)
        .map_err(|error| format!("initdb.bki: {error}"))?;
    // `initdb.bki` has the rows of each catalog but those that the
    // generated file leaves out. A catalog that is new in a release is
    // then not empty without a reason.
    for catalog in &catalogs {
        match (catalog.dumped, table::rows_are_left_out(&catalog.name)) {
            (false, false) => {
                return Err(format!(
                    "initdb.bki does not have the rows of {}",
                    catalog.name
                ))
            }
            (true, true) => {
                return Err(format!(
                    "initdb.bki has the rows of {}, which the generator leaves out",
                    catalog.name
                ))
            }
            _ => {}
        }
    }
    defaults::apply(&mut catalogs, upstream.system_functions)?;
    Ok(catalogs)
}

/// The built-in rows of a catalog: the values of each row, in the order of the table.
type BuiltinValues = Vec<Vec<SqlValue>>;

/// The SQL values of the rows of each catalog of the file, under the name
/// of the catalog, in the order of its table: what its built-in rows
/// write. A test of `turso_pg_catalog` compares the built-in rows with them.
pub fn builtin_values(upstream: &Upstream) -> Result<Vec<(String, BuiltinValues)>, String> {
    let catalogs = catalogs(upstream)?;
    let mut values = Vec::with_capacity(catalogs.len());
    for catalog in &catalogs {
        let table = Table::of_catalog(catalog)?;
        values.push((catalog.name.clone(), table.sql_rows()?));
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) const UPSTREAM: Upstream = Upstream {
        bki: include_str!("../../upstream/postgres.bki"),
        system_functions: include_str!("../../upstream/system_functions.sql"),
        initdb: include_str!("../../upstream/initdb.bki"),
        pin_oids: include_str!("../../upstream/pin_oids.h"),
    };

    #[test]
    fn the_file_of_postgresql_has_a_table_for_each_catalog() {
        let code = generate(&UPSTREAM).unwrap();
        // PostgreSQL 18 has 64 catalogs. The bootstrap gives it 3,397
        // functions, and `initdb` adds 16: those of `information_schema`,
        // of the Snowball dictionaries and of PL/pgSQL.
        // PG_PROC_SQL_BODIES is not a catalog, and only turso_pg_catalog reads it.
        assert_eq!(code.matches("\npub static PG_").count(), 64);
        assert!(code.contains("pub(crate) static PG_PROC_SQL_BODIES: [(Oid, &str); 46] = ["));
        assert!(code.contains("pub static PG_PROC: [PgProc; 3413] = ["));
        // A catalog without built-in rows has an empty table.
        assert!(code.contains("pub static PG_TRIGGER: [PgTrigger; 0] = ["));
    }

    #[test]
    fn the_defaults_of_system_functions_are_set_in_pg_proc() {
        let catalogs = catalogs(&UPSTREAM).unwrap();
        let proc = catalogs.iter().find(|c| c.name == "pg_proc").unwrap();
        let column = |name: &str| proc.columns.iter().position(|c| c.name == name).unwrap();
        let with_defaults = proc
            .rows
            .iter()
            .filter(|row| row[column("pronargdefaults")].text() != "0")
            .count();
        assert_eq!(with_defaults, 36);
        let make_interval = proc
            .rows
            .iter()
            .find(|row| row[column("proname")].text() == "make_interval")
            .unwrap();
        assert_eq!(make_interval[column("pronargdefaults")].text(), "7");
        assert_eq!(
            make_interval[column("proargdefaults")].text(),
            "0, 0, 0, 0, 0, 0, 0.0"
        );
    }

    #[test]
    fn a_catalog_whose_rows_are_left_out_says_why() {
        let code = generate(&UPSTREAM).unwrap();
        assert!(code.contains(
            "/// `pg_statistic` without rows: its rows are the statistics that `initdb` collects \
             about the catalogs of the cluster that it makes.\n\
             pub static PG_STATISTIC: [PgStatistic; 0] = ["
        ));
        assert!(code.contains("pub static PG_REWRITE: [PgRewrite; 0] = ["));
    }

    #[test]
    fn each_catalog_is_a_builtin_catalog() {
        let code = generate(&UPSTREAM).unwrap();
        assert!(code.contains("pub static BUILTIN_CATALOGS: [BuiltinCatalog; 64] = ["));
        assert_eq!(code.matches("_CATALOG: BuiltinCatalog = ").count(), 64);
        assert!(code.contains("    PG_PROC_CATALOG,\n"));
    }

    #[test]
    fn the_pin_rule_has_the_oids_of_the_files_of_postgresql() {
        let code = generate(&UPSTREAM).unwrap();
        assert!(code.contains("pub const FIRST_GENBKI_OBJECT_ID: Oid = 10000;"));
        assert!(code.contains("pub const FIRST_UNPINNED_OBJECT_ID: Oid = 12000;"));
        assert!(code.contains("pub const FIRST_NORMAL_OBJECT_ID: Oid = 16384;"));
        assert!(code.contains("pub const PG_PUBLIC_NAMESPACE: Oid = 2200;"));
        assert!(code.contains(
            "    large_object_catalog: 2613,\n    namespace_catalog: 2615,\n    \
             public_namespace: PG_PUBLIC_NAMESPACE,\n    database_catalog: 1262,\n"
        ));
    }

    #[test]
    fn the_builtin_values_are_in_the_order_of_the_table() {
        let values = builtin_values(&UPSTREAM).unwrap();
        assert_eq!(values.len(), 64);
        let (_, pg_cast) = values.iter().find(|(name, _)| name == "pg_cast").unwrap();
        // pg_cast is in the order of its oid.
        assert_eq!(
            pg_cast[0],
            [
                SqlValue::Integer(10000),
                SqlValue::Integer(20),
                SqlValue::Integer(21),
                SqlValue::Integer(714),
                SqlValue::Text("a".to_string()),
                SqlValue::Text("f".to_string()),
            ]
        );
        let (_, pg_rewrite) = values
            .iter()
            .find(|(name, _)| name == "pg_rewrite")
            .unwrap();
        assert!(pg_rewrite.is_empty());
    }
}
