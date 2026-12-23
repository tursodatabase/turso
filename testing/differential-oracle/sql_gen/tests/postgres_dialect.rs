//! Statements of the PostgreSQL dialect are valid PostgreSQL.
//!
//! `postgres_statements_parse` parses every generated statement with
//! PostgreSQL's own parser (`pg_query`). The tests that need `PG_DSN` run the
//! statements on a PostgreSQL server and fail on every error that means the
//! statement is not valid or not type-correct. Run them with:
//!
//! ```text
//! postgres/conformance/with-postgres.sh \
//!     cargo test -p sql_gen --test postgres_dialect -- --nocapture
//! ```

use std::collections::BTreeMap;
use turso_pg_parser::pg_query;

use sql_gen::{
    ColumnDef, Context, DataType, Dialect, FkAction, ForeignKey, Full, Index, Policy, Schema,
    SchemaBuilder, SqlGen, Stmt, StmtKind, StmtWeights, Table,
};
use turso_pg_client::{BackendEvent, ConnParams, PgConn};

/// A column of a table of the test schema.
struct ColumnSpec {
    name: &'static str,
    type_name: &'static str,
    family: DataType,
    primary_key: bool,
    unique: bool,
    not_null: bool,
}

const fn column(name: &'static str, type_name: &'static str, family: DataType) -> ColumnSpec {
    ColumnSpec {
        name,
        type_name,
        family,
        primary_key: false,
        unique: false,
        not_null: false,
    }
}

impl ColumnSpec {
    const fn primary_key(mut self) -> Self {
        self.primary_key = true;
        self
    }

    const fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    const fn not_null(mut self) -> Self {
        self.not_null = true;
        self
    }
}

/// A foreign key of a table of the test schema.
struct ForeignKeySpec {
    columns: &'static [&'static str],
    parent_schema: Option<&'static str>,
    parent_table: &'static str,
    parent_columns: &'static [&'static str],
    on_delete: FkAction,
}

struct TableSpec {
    schema: Option<&'static str>,
    name: &'static str,
    columns: Vec<ColumnSpec>,
    foreign_keys: Vec<ForeignKeySpec>,
}

impl TableSpec {
    fn qualified_name(&self) -> String {
        match self.schema {
            Some(schema) => format!("{schema}.{}", self.name),
            None => self.name.to_string(),
        }
    }
}

/// Tables in `public`, `auth` and `billing`: every column type the dialect
/// generates, a table name in all three schemas, primary keys of each
/// integer type, UNIQUE columns, and foreign keys within a schema, across
/// schemas and to the table itself. Parents come before children.
fn table_specs() -> Vec<TableSpec> {
    use DataType::{Boolean, Integer, Numeric, Real, Text};
    vec![
        TableSpec {
            schema: Some("auth"),
            name: "users",
            columns: vec![
                column("id", "integer", Integer).primary_key(),
                column("email", "varchar(255)", Text).unique(),
                column("verified", "boolean", Boolean).not_null(),
                column("logins", "bigint", Integer),
                column("nickname", "text", Text),
            ],
            foreign_keys: vec![],
        },
        TableSpec {
            schema: Some("auth"),
            name: "sessions",
            columns: vec![
                column("id", "bigint", Integer).primary_key(),
                column("user_id", "integer", Integer),
                column("parent_id", "bigint", Integer),
                column("started", "bigint", Integer),
                column("active", "boolean", Boolean),
            ],
            foreign_keys: vec![
                ForeignKeySpec {
                    columns: &["user_id"],
                    parent_schema: Some("auth"),
                    parent_table: "users",
                    parent_columns: &["id"],
                    on_delete: FkAction::Cascade,
                },
                ForeignKeySpec {
                    columns: &["parent_id"],
                    parent_schema: Some("auth"),
                    parent_table: "sessions",
                    parent_columns: &["id"],
                    on_delete: FkAction::SetNull,
                },
            ],
        },
        TableSpec {
            schema: Some("billing"),
            name: "users",
            columns: vec![
                column("id", "bigint", Integer).primary_key(),
                column("plan", "text", Text),
                column("credit", "numeric(18,4)", Numeric),
            ],
            foreign_keys: vec![],
        },
        TableSpec {
            schema: Some("billing"),
            name: "invoices",
            columns: vec![
                column("id", "bigint", Integer).primary_key(),
                column("user_id", "integer", Integer),
                column("amount", "numeric(12,2)", Numeric).not_null(),
                column("paid", "boolean", Boolean),
                column("note", "text", Text),
                column("issued", "smallint", Integer),
                column("rate", "double precision", Real),
            ],
            foreign_keys: vec![ForeignKeySpec {
                columns: &["user_id"],
                parent_schema: Some("auth"),
                parent_table: "users",
                parent_columns: &["id"],
                on_delete: FkAction::Restrict,
            }],
        },
        TableSpec {
            schema: None,
            name: "users",
            columns: vec![
                column("id", "bigint", Integer).primary_key(),
                column("name", "varchar(32)", Text).unique().not_null(),
                column("age", "smallint", Integer),
                column("score", "double precision", Real),
                column("balance", "numeric(12,2)", Numeric),
                column("active", "boolean", Boolean),
                column("bio", "text", Text),
                column("rank", "integer", Integer),
                column("weight", "numeric", Numeric),
            ],
            foreign_keys: vec![],
        },
        TableSpec {
            schema: None,
            name: "orders",
            columns: vec![
                column("id", "smallint", Integer).primary_key(),
                column("user_id", "bigint", Integer),
                column("invoice_id", "bigint", Integer),
                column("qty", "smallint", Integer),
                column("price", "double precision", Real),
                column("code", "varchar(8)", Text).unique(),
            ],
            foreign_keys: vec![
                ForeignKeySpec {
                    columns: &["user_id"],
                    parent_schema: None,
                    parent_table: "users",
                    parent_columns: &["id"],
                    on_delete: FkAction::NoAction,
                },
                ForeignKeySpec {
                    columns: &["invoice_id"],
                    parent_schema: Some("billing"),
                    parent_table: "invoices",
                    parent_columns: &["id"],
                    on_delete: FkAction::SetNull,
                },
            ],
        },
    ]
}

/// Indexes of the test schema: (schema, name, table, columns).
const INDEXES: &[(Option<&str>, &str, &str, &[&str])] = &[
    (None, "idx_users_age_score", "users", &["age", "score"]),
    (
        Some("billing"),
        "idx_invoices_user",
        "invoices",
        &["user_id"],
    ),
    (Some("auth"), "idx_users_logins", "users", &["logins"]),
];

/// The test schema as the generator sees it.
fn test_schema() -> Schema {
    let mut builder = SchemaBuilder::new().database("auth").database("billing");
    for spec in table_specs() {
        let columns = spec
            .columns
            .iter()
            .map(|column| {
                let mut def = ColumnDef::new(column.name, column.family);
                if column.primary_key {
                    def = def.primary_key();
                }
                if column.unique {
                    def = def.unique();
                }
                if column.not_null {
                    def = def.not_null();
                }
                def
            })
            .collect();
        let mut table = Table::new(spec.name, columns);
        if let Some(schema) = spec.schema {
            table = table.in_database(schema);
        }
        for fk in &spec.foreign_keys {
            table = table.with_foreign_key(ForeignKey {
                columns: fk.columns.iter().map(|c| c.to_string()).collect(),
                parent_database: fk.parent_schema.map(str::to_string),
                parent_table: fk.parent_table.to_string(),
                parent_columns: fk.parent_columns.iter().map(|c| c.to_string()).collect(),
                on_delete: fk.on_delete,
                on_update: FkAction::NoAction,
                deferred: false,
            });
        }
        builder = builder.table(table);
    }
    for (schema, name, table, columns) in INDEXES {
        let mut index = Index::new(
            *name,
            *table,
            columns.iter().map(|c| c.to_string()).collect(),
        );
        if let Some(schema) = schema {
            index = index.in_database(*schema);
        }
        builder = builder.index(index);
    }
    builder.build()
}

/// The statements that create the test schema.
fn schema_ddl() -> Vec<String> {
    let mut statements = Vec::new();
    for spec in table_specs() {
        let mut parts: Vec<String> = spec
            .columns
            .iter()
            .map(|column| {
                let mut part = format!("{} {}", column.name, column.type_name);
                if column.primary_key {
                    part.push_str(" PRIMARY KEY");
                }
                if column.unique {
                    part.push_str(" UNIQUE");
                }
                if column.not_null {
                    part.push_str(" NOT NULL");
                }
                part
            })
            .collect();
        for fk in &spec.foreign_keys {
            let parent = match fk.parent_schema {
                Some(schema) => format!("{schema}.{}", fk.parent_table),
                None => fk.parent_table.to_string(),
            };
            parts.push(format!(
                "FOREIGN KEY ({}) REFERENCES {parent} ({}) ON DELETE {}",
                fk.columns.join(", "),
                fk.parent_columns.join(", "),
                fk.on_delete
            ));
        }
        statements.push(format!(
            "CREATE TABLE {} ({})",
            spec.qualified_name(),
            parts.join(", ")
        ));
    }
    for (schema, name, table, columns) in INDEXES {
        let table = match schema {
            Some(schema) => format!("{schema}.{table}"),
            None => table.to_string(),
        };
        statements.push(format!(
            "CREATE INDEX {name} ON {table} ({})",
            columns.join(", ")
        ));
    }
    statements
}

/// Tell the generator the declared type of each column, so that values fit
/// their columns.
fn record_column_types(ctx: &mut Context) {
    for spec in table_specs() {
        for column in &spec.columns {
            ctx.set_column_type_name(&spec.qualified_name(), column.name, column.type_name);
        }
    }
}

/// A PostgreSQL policy with every feature turned up, including those that
/// the dialect must turn off: the generator must still write valid
/// PostgreSQL. `seed` varies the subquery correlation.
fn postgres_policy(ddl: bool, seed: u64) -> Policy {
    let mut policy = Policy::default().with_dialect(Dialect::Postgres);
    if !ddl {
        policy = policy.with_stmt_weights(StmtWeights {
            create_table: 0,
            drop_table: 0,
            alter_table: 0,
            create_index: 0,
            drop_index: 0,
            ..StmtWeights::default()
        });
    }
    let select = &mut policy.select_config;
    select.require_order_by_with_limit = true;
    select.join_config.join_probability = 0.3;
    select.join_config.parenthesized_group_probability = 0.2;
    select.subquery_correlation_probability = if seed % 2 == 0 { 0.0 } else { 0.5 };
    select.subquery_aggregate_probability = 0.3;
    select.cte_probability = 0.3;
    select.derived_table_probability = 0.3;
    select.window_function_probability = 0.3;
    let update = &mut policy.update_config;
    update.from_probability = 0.3;
    update.returning_probability = 0.2;
    update.target_alias_probability = 0.3;
    update.from_set_reference_probability = 0.5;
    update.subquery_from_probability = 0.2;
    update.self_join_probability = 0.2;
    update.or_replace_probability = 0.2;
    policy.insert_config.or_ignore_probability = 0.2;
    policy.binop_weights.glob = 10;
    policy.create_table_config.strict_probability = 0.5;
    policy.create_table_config.generated_column_probability = 0.5;
    policy
}

/// Every generated statement, with and without foreign keys and upserts, is
/// accepted by PostgreSQL's parser.
#[test]
fn postgres_statements_parse() {
    let schema = test_schema();
    let mut count = 0;
    for (ddl, foreign_keys) in [(false, false), (true, false), (true, true)] {
        for seed in 0..20 {
            let generator: SqlGen<Full> =
                SqlGen::new(schema.clone(), policy(ddl, foreign_keys, seed));
            let mut ctx = Context::new_with_seed(seed);
            record_column_types(&mut ctx);
            for _ in 0..250 {
                let Ok(stmt) = generator.statement(&mut ctx) else {
                    continue;
                };
                let sql = stmt.to_string();
                if let Err(error) = pg_query::parse(&sql, pg_query::ParserOptions::DEFAULT) {
                    panic!("seed {seed}: PostgreSQL cannot parse {sql}\n{error}");
                }
                count += 1;
            }
        }
    }
    assert!(count > 13500, "only {count} statements were generated");
}

/// The statements, without DDL, run on PostgreSQL without a syntax or type
/// error.
#[test]
fn postgres_statements_are_type_correct() {
    run_on_postgres(false, false);
}

/// The statements, with DDL, run on PostgreSQL without a syntax or type
/// error. The schema is read back from PostgreSQL after each DDL statement.
#[test]
fn postgres_ddl_statements_are_type_correct() {
    run_on_postgres(true, false);
}

/// The statements, with DDL, foreign keys and upserts, run on PostgreSQL
/// without a syntax or type error.
#[test]
fn postgres_foreign_key_statements_are_type_correct() {
    run_on_postgres(true, true);
}

/// [`postgres_policy`], with foreign keys and upserts when `foreign_keys`.
fn policy(ddl: bool, foreign_keys: bool, seed: u64) -> Policy {
    let policy = postgres_policy(ddl, seed);
    if foreign_keys {
        policy.with_foreign_keys()
    } else {
        policy
    }
}

const SEEDS: u64 = 30;
const STATEMENTS_PER_SEED: usize = 300;

/// The outcome of one statement on PostgreSQL.
struct Outcome {
    sqlstate: Option<String>,
    message: String,
    transaction_status: u8,
}

fn run_on_postgres(ddl: bool, foreign_keys: bool) {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN is not set; skipping");
        return;
    };
    let mut params = ConnParams::parse(&dsn).expect("PG_DSN is a valid DSN");
    let database = match (ddl, foreign_keys) {
        (false, _) => "sql_gen_dialect_dml",
        (true, false) => "sql_gen_dialect_ddl",
        (true, true) => "sql_gen_dialect_fk",
    };
    let mut admin = PgConn::connect(&params, &[]).expect("connect to PostgreSQL");
    run(&mut admin, &format!("DROP DATABASE IF EXISTS {database}"));
    let created = run(&mut admin, &format!("CREATE DATABASE {database}"));
    assert!(created.sqlstate.is_none(), "{}", created.message);
    params.database = database.to_string();
    let mut conn = PgConn::connect(&params, &[]).expect("connect to the test database");
    run(&mut conn, "SET statement_timeout = 5000");

    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut invalid: Vec<String> = Vec::new();
    let mut total = 0;
    for seed in 0..SEEDS {
        reset_database(&mut conn);
        let mut ctx = Context::new_with_seed(seed);
        record_column_types(&mut ctx);
        let mut schema = if ddl {
            read_schema(&mut conn, &mut ctx)
        } else {
            test_schema()
        };
        for _ in 0..STATEMENTS_PER_SEED {
            let generator: SqlGen<Full> =
                SqlGen::new(schema.clone(), policy(ddl, foreign_keys, seed));
            let Ok(stmt) = generator.statement(&mut ctx) else {
                continue;
            };
            let sql = stmt.to_string();
            let outcome = run(&mut conn, &sql);
            total += 1;
            let sqlstate = outcome.sqlstate.clone().unwrap_or_else(|| "ok".to_string());
            *counts.entry(sqlstate.clone()).or_default() += 1;
            if is_invalid_statement(&sqlstate, &outcome.message) {
                invalid.push(format!(
                    "seed {seed}: {sqlstate} {}\n  {sql}",
                    outcome.message
                ));
            }
            // A failed statement aborts the transaction. Roll it back so
            // that the next statements are checked, not refused with 25P02.
            // The rollback also undoes the DDL of the transaction.
            let mut status = outcome.transaction_status;
            let rolled_back = status == b'E';
            if rolled_back {
                status = run(&mut conn, "ROLLBACK").transaction_status;
            }
            ctx.transaction_mut().set_open(status != b'I');
            if ddl && (rolled_back || changes_schema(&stmt)) {
                schema = read_schema(&mut conn, &mut ctx);
            }
        }
    }

    println!(
        "{} statements on PostgreSQL ({}{}), outcome by SQLSTATE:",
        total,
        if ddl { "with DDL" } else { "without DDL" },
        if foreign_keys {
            ", foreign keys and upserts"
        } else {
            ""
        }
    );
    for (sqlstate, count) in &counts {
        println!("  {sqlstate}: {count}");
    }
    for failure in invalid.iter().take(30) {
        println!("{failure}");
    }
    assert!(
        invalid.is_empty(),
        "{} statements were not valid or not type-correct PostgreSQL",
        invalid.len()
    );
}

/// Whether an error means the statement is not valid or not type-correct
/// PostgreSQL, whatever the data: a syntax or semantic error (class 42), text
/// that is not a value of its type (22P02), a feature PostgreSQL does not
/// have (0A000), or a scalar subquery that returns more than one row (21000).
/// An upsert whose rows hit one row twice also fails with 21000, but that
/// depends on the values, so it is not counted.
fn is_invalid_statement(sqlstate: &str, message: &str) -> bool {
    sqlstate.starts_with("42")
        || matches!(sqlstate, "22P02" | "0A000")
        || (sqlstate == "21000" && !message.starts_with("ON CONFLICT DO UPDATE"))
}

/// Whether the schema can differ after `stmt`. ROLLBACK undoes DDL too.
fn changes_schema(stmt: &Stmt) -> bool {
    let kind = StmtKind::from(stmt);
    kind.is_ddl() || kind == StmtKind::Rollback
}

fn run(conn: &mut PgConn, sql: &str) -> Outcome {
    let events = conn.simple_query(sql).expect("the connection works");
    let mut outcome = Outcome {
        sqlstate: None,
        message: String::new(),
        transaction_status: b'I',
    };
    for event in events {
        match event {
            BackendEvent::ErrorResponse(fields) => {
                outcome.sqlstate = fields.get(&b'C').cloned();
                outcome.message = fields.get(&b'M').cloned().unwrap_or_default();
            }
            BackendEvent::ReadyForQuery(status) => outcome.transaction_status = status,
            BackendEvent::RowDescription(_)
            | BackendEvent::DataRow(_)
            | BackendEvent::CopyData(_)
            | BackendEvent::CommandComplete(_)
            | BackendEvent::EmptyQueryResponse
            | BackendEvent::NoticeResponse(_)
            | BackendEvent::Other(_) => {}
        }
    }
    outcome
}

fn rows(conn: &mut PgConn, sql: &str) -> Vec<Vec<Option<String>>> {
    let events = conn.simple_query(sql).expect("the connection works");
    let mut rows = Vec::new();
    for event in events {
        match event {
            BackendEvent::DataRow(row) => rows.push(row),
            BackendEvent::ErrorResponse(fields) => panic!("{sql}: {fields:?}"),
            BackendEvent::RowDescription(_)
            | BackendEvent::CopyData(_)
            | BackendEvent::CommandComplete(_)
            | BackendEvent::EmptyQueryResponse
            | BackendEvent::NoticeResponse(_)
            | BackendEvent::ReadyForQuery(_)
            | BackendEvent::Other(_) => {}
        }
    }
    rows
}

/// Drop everything and create the test schema again.
fn reset_database(conn: &mut PgConn) {
    if run(conn, "ROLLBACK").sqlstate.is_some() {
        panic!("ROLLBACK failed");
    }
    for sql in [
        "DROP SCHEMA IF EXISTS public, auth, billing CASCADE",
        "CREATE SCHEMA public",
        "CREATE SCHEMA auth",
        "CREATE SCHEMA billing",
    ]
    .into_iter()
    .map(str::to_string)
    .chain(schema_ddl())
    {
        let outcome = run(conn, &sql);
        assert!(outcome.sqlstate.is_none(), "{sql}: {}", outcome.message);
    }
}

/// Read the tables and indexes of the three schemas from the catalog, and
/// record the declared type of each column in `ctx`.
fn read_schema(conn: &mut PgConn, ctx: &mut Context) -> Schema {
    const SCHEMAS: &str = "('public', 'auth', 'billing')";
    let columns = rows(
        conn,
        &format!(
            "SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod), \
             a.attnotnull, \
             EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary \
                     AND i.indnatts = 1 AND i.indkey[0] = a.attnum), \
             EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisunique \
                     AND NOT i.indisprimary AND i.indnatts = 1 AND i.indkey[0] = a.attnum) \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE c.relkind = 'r' AND n.nspname IN {SCHEMAS} \
             AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY n.nspname, c.relname, a.attnum"
        ),
    );
    let mut tables: Vec<Table> = Vec::new();
    for row in columns {
        let [
            schema,
            table,
            name,
            type_name,
            not_null,
            primary_key,
            unique,
        ] = row.try_into().expect("the query returns seven columns");
        let (schema, table, name, type_name) = (
            schema.expect("a schema name"),
            table.expect("a table name"),
            name.expect("a column name"),
            type_name.expect("a type name"),
        );
        let database = (schema != "public").then_some(schema);
        let (family, type_name) = generator_type(&type_name);
        let mut column = ColumnDef::new(name.clone(), family);
        column.nullable = not_null.as_deref() != Some("t");
        column.primary_key = primary_key.as_deref() == Some("t");
        column.unique = unique.as_deref() == Some("t");
        let position = tables
            .iter()
            .position(|t| t.name == table && t.database == database);
        let position = position.unwrap_or_else(|| {
            let mut new_table = Table::new(table.clone(), Vec::new());
            new_table.database.clone_from(&database);
            tables.push(new_table);
            tables.len() - 1
        });
        ctx.set_column_type_name(&tables[position].qualified_name(), &name, &type_name);
        tables[position].columns.push(column);
    }
    let indexes = rows(
        conn,
        &format!(
            "SELECT n.nspname, ic.relname, c.relname, \
             array_to_string(ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY \
                 AS k(attnum, ord) JOIN pg_attribute a ON a.attrelid = c.oid \
                 AND a.attnum = k.attnum ORDER BY k.ord), ',') \
             FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname IN {SCHEMAS} \
             AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)"
        ),
    );
    let mut builder = SchemaBuilder::new().database("auth").database("billing");
    for table in tables {
        builder = builder.table(table);
    }
    for row in indexes {
        let [schema, name, table, columns] =
            row.try_into().expect("the query returns four columns");
        let schema = schema.expect("a schema name");
        let columns = columns
            .expect("a column list")
            .split(',')
            .map(str::to_string)
            .collect();
        let mut index = Index::new(
            name.expect("an index name"),
            table.expect("a table name"),
            columns,
        );
        if schema != "public" {
            index = index.in_database(schema);
        }
        builder = builder.index(index);
    }
    builder.build()
}

/// The type family and the type name, as CREATE TABLE writes it, of a type
/// that `format_type` names.
fn generator_type(format_type: &str) -> (DataType, String) {
    if let Some(length) = format_type
        .strip_prefix("character varying(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        return (DataType::Text, format!("varchar({length})"));
    }
    let family = match format_type {
        "smallint" | "integer" | "bigint" => DataType::Integer,
        "double precision" => DataType::Real,
        "boolean" => DataType::Boolean,
        "text" | "character varying" => DataType::Text,
        other if other.starts_with("numeric") => DataType::Numeric,
        other => panic!("the generator does not write the type {other}"),
    };
    (family, format_type.to_string())
}
