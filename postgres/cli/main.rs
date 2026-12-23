// tursopg — PostgreSQL-compatible micro database CLI
#![allow(clippy::arc_with_non_send_sync)]

#[path = "../../cli/config/mod.rs"]
mod config;
#[path = "../../cli/dot_command.rs"]
mod dot_command;
#[path = "../../cli/helper.rs"]
mod helper;

// Stubs for shared modules that reference crate-level types from the tursodb binary.
// tursopg doesn't use these codepaths, but the types must exist so shared code compiles.
mod commands {
    #[derive(clap::Parser, Debug)]
    #[command(name = "tursopg-stub", disable_help_flag(true))]
    pub struct CommandParser {}
}
mod input {
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    #[allow(dead_code)]
    pub(crate) enum OutputMode {
        List,
        Pretty,
        Line,
    }
}

use clap::Parser;
use comfy_table::{Attribute, Cell, CellAlignment, ContentArrangement, Row, Table};
use config::{TableConfig, CONFIG_DIR};
use helper::LimboHelper;
use rustyline::error::ReadlineError;
use rustyline::history::DefaultHistory;
use rustyline::Editor;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;
use turso_core::{OpenFlags, SessionRole, Value};
use turso_pg::{Connection, Error, Statement};
use turso_pg_scanner::{Scanner, Segment};
use turso_pg_server::TursoPgServer;

// ---------------------------------------------------------------------------
// Statics
// ---------------------------------------------------------------------------

static HOME_DIR: LazyLock<PathBuf> =
    LazyLock::new(|| dirs::home_dir().expect("Could not determine home directory"));

static HISTORY_FILE: LazyLock<PathBuf> = LazyLock::new(|| HOME_DIR.join(".tursopg_history"));

const PROMPT: &str = "tursopg> ";
const PROMPT_CONT: &str = "tursopg-> ";

// ---------------------------------------------------------------------------
// CLI options
// ---------------------------------------------------------------------------

#[derive(Parser, Debug)]
#[command(name = "tursopg")]
#[command(author, version, about = "PostgreSQL-compatible micro database")]
struct Opts {
    #[clap(index = 1, help = "Database file", default_value = ":memory:")]
    database: Option<PathBuf>,

    #[clap(index = 2, help = "Optional SQL command to execute")]
    sql: Option<String>,

    #[clap(short, long, help = "Don't display program information on start")]
    quiet: bool,

    #[clap(short = 'v', long, help = "Select VFS")]
    vfs: Option<String>,

    #[clap(long, help = "Open the database in read-only mode")]
    readonly: bool,

    #[clap(short = 't', long, help = "Specify output file for log traces")]
    tracing_output: Option<String>,

    #[clap(
        long,
        help = "Start PostgreSQL wire protocol server at given address (e.g. 0.0.0.0:5432)"
    )]
    server: Option<String>,
}

// ---------------------------------------------------------------------------
// Database setup
// ---------------------------------------------------------------------------

fn open_database(
    db_path: &str,
    vfs: Option<&String>,
    readonly: bool,
    enable_load_extension: bool,
) -> anyhow::Result<(
    Arc<dyn turso_core::IO>,
    Arc<turso_core::Database>,
    Connection,
)> {
    let db_opts = turso_pg::tursopg_database_opts();
    let db_opts = if enable_load_extension {
        db_opts.turso_cli()
    } else {
        db_opts
    };

    let flags = if readonly {
        OpenFlags::default().union(OpenFlags::ReadOnly)
    } else {
        OpenFlags::default()
    };

    let (io, db) = turso_pg::open_database(db_path, vfs.map(|v| v.as_str()), flags, db_opts)?;
    let conn = Connection::connect(&db)?;
    Ok((io, db, conn))
}

// ---------------------------------------------------------------------------
// Tracing setup
// ---------------------------------------------------------------------------

fn init_tracing(opts: &Opts) -> Result<WorkerGuard, std::io::Error> {
    let (non_blocking, guard) = if let Some(ref path) = opts.tracing_output {
        let file = std::fs::File::create(path)?;
        tracing_appender::non_blocking(file)
    } else {
        tracing_appender::non_blocking(std::io::sink())
    };
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer().with_writer(non_blocking))
        .init();
    Ok(guard)
}

// ---------------------------------------------------------------------------
// Meta-commands
// ---------------------------------------------------------------------------

fn cmd_help(w: &mut dyn Write) -> bool {
    let _ = writeln!(w, "Meta-commands:");
    let _ = writeln!(w, "  \\dt            List tables");
    let _ = writeln!(w, "  \\dt+           List tables (extended)");
    let _ = writeln!(w, "  \\d <table>     Describe table columns");
    let _ = writeln!(w, "  \\d+ <table>    Describe table (extended)");
    let _ = writeln!(w, "  \\di            List indexes");
    let _ = writeln!(w, "  \\dv            List views");
    let _ = writeln!(w, "  \\dn            List schemas");
    let _ = writeln!(w, "  \\dT            List types");
    let _ = writeln!(w, "  \\du            List roles");
    let _ = writeln!(w, "  \\df            List functions");
    let _ = writeln!(w, "  \\l             List databases");
    let _ = writeln!(w, "  \\x             Toggle expanded display");
    let _ = writeln!(w, "  \\timing        Toggle query timing");
    let _ = writeln!(w, "  \\echo <text>   Print text");
    let _ = writeln!(w, "  \\conninfo      Show connection info");
    let _ = writeln!(w, "  \\?             Show this help");
    let _ = writeln!(w, "  \\q             Quit");
    true
}

fn cmd_list_tables(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![Cell::new("Table").add_attribute(Attribute::Bold)]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                table.add_row(vec![Cell::new(&name)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No tables found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No tables found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_describe_table(conn: &Connection, table_name: &str, w: &mut dyn Write) -> bool {
    let safe_name = table_name.replace('\'', "''");
    let sql = format!(
        "SELECT a.attname, t.typname, a.attnotnull, COALESCE(pg_get_expr(d.adbin, d.adrelid), ''), a.attnum \
         FROM pg_attribute a \
         JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_type t ON a.atttypid = t.oid \
         LEFT JOIN pg_attrdef d ON a.attrelid = d.adrelid AND a.attnum = d.adnum \
         WHERE c.relname = '{safe_name}' AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attnum"
    );
    match conn.query(&sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Column").add_attribute(Attribute::Bold),
                Cell::new("Type").add_attribute(Attribute::Bold),
                Cell::new("Nullable").add_attribute(Attribute::Bold),
                Cell::new("Default").add_attribute(Attribute::Bold),
            ]);
            let mut found = false;
            let _ = rows.run_with_row_callback(|row| {
                found = true;
                let col_name = row.get_value(0).to_string();
                let col_type = row.get_value(1).to_string();
                let notnull = row.get_value(2).to_string();
                let nullable = if notnull == "1" { "NOT NULL" } else { "NULL" };
                let default_str = row.get_value(3).to_string();
                table.add_row(vec![
                    Cell::new(&col_name),
                    Cell::new(&col_type),
                    Cell::new(nullable),
                    Cell::new(default_str),
                ]);
                Ok(())
            });
            if found {
                let _ = writeln!(w, "Table: {table_name}");
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "Table '{table_name}' not found.");
                return false;
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "Table '{table_name}' not found.");
            return false;
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_databases(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT datname FROM pg_database ORDER BY datname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![Cell::new("Name").add_attribute(Attribute::Bold)]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                table.add_row(vec![Cell::new(&name)]);
                Ok(())
            });
            let _ = writeln!(w, "{table}");
        }
        Ok(None) => {}
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_conninfo(db_file: &str, w: &mut dyn Write) -> bool {
    let _ = writeln!(w, "Database: {db_file}");
    let _ = writeln!(w, "Dialect:  PostgreSQL");
    true
}

fn cmd_list_indexes(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT c2.relname, c.relname \
               FROM pg_index i \
               JOIN pg_class c ON i.indexrelid = c.oid \
               JOIN pg_class c2 ON i.indrelid = c2.oid \
               ORDER BY 1, 2";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Table").add_attribute(Attribute::Bold),
                Cell::new("Index").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let tbl = row.get_value(0).to_string();
                let idx = row.get_value(1).to_string();
                table.add_row(vec![Cell::new(&tbl), Cell::new(&idx)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No indexes found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No indexes found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_views(conn: &Connection, w: &mut dyn Write) -> bool {
    // Keep this query in step with psql's listTables("v", ...) query.
    let sql = r#"SELECT n.nspname as "Schema",
  c.relname as "Name",
  CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type",
  pg_catalog.pg_get_userbyid(c.relowner) as "Owner"
FROM pg_catalog.pg_class c
     LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('v','')
      AND n.nspname <> 'pg_catalog'
      AND n.nspname !~ '^pg_toast'
      AND n.nspname <> 'information_schema'
  AND pg_catalog.pg_table_is_visible(c.oid)
ORDER BY 1,2;"#;
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(
                ["Schema", "Name", "Type", "Owner"]
                    .map(|name| Cell::new(name).add_attribute(Attribute::Bold)),
            );
            if let Err(e) = rows.run_with_row_callback(|row| {
                table.add_row((0..4).map(|column| Cell::new(row.get_value(column).to_string())));
                Ok(())
            }) {
                write_pg_error(w, &e);
                return false;
            }
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No views found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No views found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_schemas(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT nspname, rolname \
               FROM pg_namespace n \
               JOIN pg_roles r ON n.nspowner = r.oid \
               ORDER BY nspname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Schema").add_attribute(Attribute::Bold),
                Cell::new("Owner").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                let owner = row.get_value(1).to_string();
                table.add_row(vec![Cell::new(&name), Cell::new(&owner)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No schemas found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No schemas found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_types(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT typname, typcategory FROM pg_type WHERE typtype = 'e' ORDER BY typname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Type").add_attribute(Attribute::Bold),
                Cell::new("Category").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                let cat = row.get_value(1).to_string();
                table.add_row(vec![Cell::new(&name), Cell::new(&cat)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No types found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No types found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_roles(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT rolname, CASE WHEN rolsuper THEN 'Superuser' ELSE '' END \
               FROM pg_roles ORDER BY rolname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Role").add_attribute(Attribute::Bold),
                Cell::new("Attributes").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                let attrs = row.get_value(1).to_string();
                table.add_row(vec![Cell::new(&name), Cell::new(&attrs)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No roles found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No roles found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_list_functions(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT p.proname, p.pronargs, COALESCE(t.typname, '') \
               FROM pg_proc p \
               LEFT JOIN pg_type t ON p.prorettype = t.oid \
               ORDER BY p.proname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Function").add_attribute(Attribute::Bold),
                Cell::new("Args").add_attribute(Attribute::Bold),
                Cell::new("Return Type").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                let nargs = row.get_value(1).to_string();
                let ret = row.get_value(2).to_string();
                table.add_row(vec![Cell::new(&name), Cell::new(&nargs), Cell::new(&ret)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No functions found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No functions found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

fn cmd_describe_table_extended(conn: &Connection, table_name: &str, w: &mut dyn Write) -> bool {
    // First show the regular column description
    if !cmd_describe_table(conn, table_name, w) {
        return false;
    }

    let safe_name = table_name.replace('\'', "''");

    // Show indexes
    let idx_sql = format!(
        "SELECT c.relname \
         FROM pg_index i \
         JOIN pg_class c ON i.indexrelid = c.oid \
         JOIN pg_class c2 ON i.indrelid = c2.oid \
         WHERE c2.relname = '{safe_name}' \
         ORDER BY c.relname"
    );
    if let Ok(Some(mut rows)) = conn.query(&idx_sql) {
        let mut indexes = Vec::new();
        let _ = rows.run_with_row_callback(|row| {
            indexes.push(row.get_value(0).to_string());
            Ok(())
        });
        if !indexes.is_empty() {
            let _ = writeln!(w, "Indexes:");
            for idx in &indexes {
                let _ = writeln!(w, "  {idx}");
            }
        }
    }

    // Show constraints
    let con_sql = format!(
        "SELECT conname, contype \
         FROM pg_constraint con \
         JOIN pg_class c ON con.conrelid = c.oid \
         WHERE c.relname = '{safe_name}' \
         ORDER BY conname"
    );
    if let Ok(Some(mut rows)) = conn.query(&con_sql) {
        let mut constraints = Vec::new();
        let _ = rows.run_with_row_callback(|row| {
            let name = row.get_value(0).to_string();
            let ctype = row.get_value(1).to_string();
            let kind = match ctype.as_str() {
                "p" => "PRIMARY KEY",
                "u" => "UNIQUE",
                "c" => "CHECK",
                "f" => "FOREIGN KEY",
                "n" => "NOT NULL",
                _ => &ctype,
            };
            constraints.push(format!("{name} ({kind})"));
            Ok(())
        });
        if !constraints.is_empty() {
            let _ = writeln!(w, "Constraints:");
            for c in &constraints {
                let _ = writeln!(w, "  {c}");
            }
        }
    }
    true
}

fn cmd_list_tables_extended(conn: &Connection, w: &mut dyn Write) -> bool {
    let sql = "SELECT c.relname, c.reltuples \
               FROM pg_class c \
               JOIN pg_namespace n ON c.relnamespace = n.oid \
               WHERE c.relkind = 'r' AND n.nspname = 'public' \
               ORDER BY c.relname";
    match conn.query(sql) {
        Ok(Some(mut rows)) => {
            let mut table = Table::new();
            table.set_content_arrangement(ContentArrangement::Dynamic);
            table.set_header(vec![
                Cell::new("Table").add_attribute(Attribute::Bold),
                Cell::new("Rows").add_attribute(Attribute::Bold),
            ]);
            let _ = rows.run_with_row_callback(|row| {
                let name = row.get_value(0).to_string();
                let nrows = row.get_value(1).to_string();
                table.add_row(vec![Cell::new(&name), Cell::new(&nrows)]);
                Ok(())
            });
            if !table.is_empty() {
                let _ = writeln!(w, "{table}");
            } else {
                let _ = writeln!(w, "No tables found.");
            }
        }
        Ok(None) => {
            let _ = writeln!(w, "No tables found.");
        }
        Err(e) => {
            write_pg_error(w, &e);
            return false;
        }
    }
    true
}

/// What a meta-command did.
#[derive(Debug, PartialEq, Eq)]
enum MetaOutcome {
    Done,
    /// The command is unknown or failed. As in psql, the rest of its line
    /// does not run.
    Failed,
    Quit,
}

/// Dispatch a backslash meta-command.
fn handle_meta_command(
    line: &str,
    conn: &Connection,
    db_file: &str,
    expanded_display: &mut bool,
    timing: &mut bool,
    w: &mut dyn Write,
) -> MetaOutcome {
    let (tokens, unterminated_quote) = dot_command::tokenize_dot_command(line);
    if let Some(quote) = unterminated_quote {
        let _ = writeln!(w, "unterminated {quote} quote");
        return MetaOutcome::Failed;
    }
    let cmd = tokens.first().map(String::as_str).unwrap_or_default();
    let arg = tokens.get(1..).unwrap_or_default().join(" ");
    let arg = arg.as_str();
    let ok = match cmd {
        "\\q" => return MetaOutcome::Quit,
        "\\?" => cmd_help(w),
        "\\dt+" => cmd_list_tables_extended(conn, w),
        "\\dt" => cmd_list_tables(conn, w),
        "\\di" => cmd_list_indexes(conn, w),
        "\\dv" => cmd_list_views(conn, w),
        "\\dn" => cmd_list_schemas(conn, w),
        "\\dT" => cmd_list_types(conn, w),
        "\\du" | "\\dg" => cmd_list_roles(conn, w),
        "\\df" => cmd_list_functions(conn, w),
        "\\d+" => {
            if arg.is_empty() {
                cmd_list_tables_extended(conn, w)
            } else {
                cmd_describe_table_extended(conn, arg, w)
            }
        }
        "\\d" => {
            if arg.is_empty() {
                cmd_list_tables(conn, w)
            } else {
                cmd_describe_table(conn, arg, w)
            }
        }
        "\\l" => cmd_list_databases(conn, w),
        "\\x" => {
            *expanded_display = !*expanded_display;
            if *expanded_display {
                let _ = writeln!(w, "Expanded display is on.");
            } else {
                let _ = writeln!(w, "Expanded display is off.");
            }
            true
        }
        "\\timing" => {
            *timing = !*timing;
            if *timing {
                let _ = writeln!(w, "Timing is on.");
            } else {
                let _ = writeln!(w, "Timing is off.");
            }
            true
        }
        "\\echo" => {
            let _ = writeln!(w, "{arg}");
            true
        }
        "\\conninfo" => cmd_conninfo(db_file, w),
        _ => {
            let _ = writeln!(w, "Unknown command: {cmd}. Type \\? for help.");
            false
        }
    };
    if ok {
        MetaOutcome::Done
    } else {
        MetaOutcome::Failed
    }
}

// ---------------------------------------------------------------------------
// SQL execution
// ---------------------------------------------------------------------------

fn execute_sql(
    conn: &Connection,
    sql: &str,
    table_config: &TableConfig,
    expanded: bool,
    w: &mut dyn Write,
) -> bool {
    let runner = conn.query_runner(sql.as_bytes());
    let mut had_error = false;
    for mut output in runner {
        match output {
            Ok(Some(ref mut stmt)) => {
                let result = if expanded {
                    print_result_set_expanded(stmt, w)
                } else {
                    print_result_set(stmt, table_config, w)
                };
                if let Err(e) = result {
                    write_pg_error(w, &e);
                    had_error = true;
                    break;
                }
            }
            Ok(None) => {}
            Err(ref e) => {
                write_pg_error(w, e);
                had_error = true;
                break;
            }
        }
    }
    had_error
}

fn write_pg_error(w: &mut dyn Write, error: &Error) {
    let _ = writeln!(w, "ERROR:  {}", error.message);
    if let Some(detail) = &error.detail {
        let _ = writeln!(w, "DETAIL:  {detail}");
    }
    if let Some(hint) = &error.hint {
        let _ = writeln!(w, "HINT:  {hint}");
    }
}

fn print_result_set(
    stmt: &mut Statement,
    table_config: &TableConfig,
    w: &mut dyn Write,
) -> Result<(), Error> {
    let num_columns = stmt.num_columns();
    if num_columns == 0 {
        stmt.run_with_row_callback(|_| Ok(()))?;
        return Ok(());
    }

    let header_color = table_config.header_color.as_comfy_table_color();
    let column_colors: Vec<_> = table_config
        .column_colors
        .iter()
        .map(|c| c.as_comfy_table_color())
        .collect();

    let column_names: Vec<String> = (0..num_columns)
        .map(|i| stmt.get_column_name(i).to_string())
        .collect();

    let mut table = Table::new();
    table
        .set_content_arrangement(ContentArrangement::Dynamic)
        .load_preset("││──├─┼┤│    ┬┴┌┐└┘");

    let header: Vec<Cell> = column_names
        .iter()
        .map(|name| {
            Cell::new(name)
                .add_attribute(Attribute::Bold)
                .fg(header_color)
        })
        .collect();
    table.set_header(header);

    let text_types = column_text_types(stmt);
    let connection = stmt.connection().clone();
    stmt.run_with_row_callback(|row| {
        let mut table_row = Row::new();
        table_row.max_height(1);
        for (idx, value) in row.get_values().enumerate() {
            let content = value_content(value, &text_types[idx], &connection);
            let alignment = match value {
                Value::Numeric(_) => CellAlignment::Right,
                _ => CellAlignment::Left,
            };
            table_row.add_cell(
                Cell::new(content)
                    .set_alignment(alignment)
                    .fg(column_colors[idx % column_colors.len()]),
            );
        }
        table.add_row(table_row);
        Ok(())
    })?;

    if !table.is_empty() {
        writeln!(w, "{table}").map_err(|e| turso_core::io_error(e, "write"))?;
    }
    Ok(())
}

fn column_text_types(stmt: &Statement) -> Vec<turso_pg::TextType> {
    (0..stmt.num_columns())
        .map(|index| turso_pg::TextType::of_column(stmt, index))
        .collect()
}

/// The text of a result value, as the server sends it.
fn value_content(
    value: &Value,
    text_type: &turso_pg::TextType,
    connection: &Arc<turso_core::Connection>,
) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        _ => turso_pg::value_text(value, text_type, connection)
            .map_or_else(|| format!("{value}"), |text| text.into_owned()),
    }
}

fn print_result_set_expanded(stmt: &mut Statement, w: &mut dyn Write) -> Result<(), Error> {
    let num_columns = stmt.num_columns();
    if num_columns == 0 {
        stmt.run_with_row_callback(|_| Ok(()))?;
        return Ok(());
    }

    let column_names: Vec<String> = (0..num_columns)
        .map(|i| stmt.get_column_name(i).to_string())
        .collect();

    let max_col_width = column_names.iter().map(|n| n.len()).max().unwrap_or(0);
    let mut record_num = 0u64;

    let text_types = column_text_types(stmt);
    let connection = stmt.connection().clone();
    stmt.run_with_row_callback(|row| {
        record_num += 1;
        let separator = "-".repeat(max_col_width + 3);
        writeln!(w, "-[ RECORD {record_num} ]{separator}")
            .map_err(|e| turso_core::io_error(e, "write"))?;
        for (idx, value) in row.get_values().enumerate() {
            let col = &column_names[idx];
            let val_str = value_content(value, &text_types[idx], &connection);
            writeln!(w, "{col:<max_col_width$} | {val_str}")
                .map_err(|e| turso_core::io_error(e, "write"))?;
        }
        Ok(())
    })?;
    Ok(())
}

// ---------------------------------------------------------------------------
// REPL
// ---------------------------------------------------------------------------

fn rustyline_config() -> rustyline::Config {
    rustyline::Config::builder()
        .completion_type(rustyline::CompletionType::List)
        .auto_add_history(true)
        .build()
}

struct Repl {
    conn: Connection,
    #[allow(dead_code)]
    io: Arc<dyn turso_core::IO>,
    db_file: String,
    table_config: TableConfig,
    input_buf: String,
    /// The statement to send, as the scanner reads `input_buf`: the same
    /// text, but with `;` and `:` for `\;` and `\:`, as psql sends it.
    sql_buf: String,
    /// The statements and meta-commands that the input has ended so far,
    /// which run one at a time and in order, as psql runs them.
    pending: Vec<Pending>,
    scanner: Scanner,
    interrupt_count: Arc<AtomicUsize>,
    had_error: bool,
    expanded_display: bool,
    timing: bool,
}

impl Repl {
    fn new(
        conn: Connection,
        io: Arc<dyn turso_core::IO>,
        db_file: String,
        table_config: TableConfig,
        interrupt_count: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            conn,
            io,
            db_file,
            table_config,
            input_buf: String::new(),
            sql_buf: String::new(),
            pending: Vec::new(),
            scanner: Scanner::default(),
            interrupt_count,
            had_error: false,
            expanded_display: false,
            timing: false,
        }
    }

    fn prompt(&self) -> &str {
        if self.input_buf.is_empty() {
            PROMPT
        } else {
            PROMPT_CONT
        }
    }

    fn reset_input(&mut self) {
        self.input_buf.clear();
        self.sql_buf.clear();
        self.pending.clear();
        self.scanner = Scanner::default();
    }

    /// Reads the input from byte `from` of `input_buf` on, adds it to the
    /// statement to send, and runs the statements and meta-commands that it
    /// ends. As in psql, a meta-command runs before the text after it is
    /// read, and the rest of the line does not run after a meta-command
    /// that is unknown or fails.
    fn scan_input(&mut self, mut from: usize) {
        while let Some(resume) = self.scan_up_to_meta_command(from) {
            if self.run_pending() {
                from += resume;
            } else {
                // psql drops the rest of the line, but keeps the newline
                // between the lines of a statement.
                let line_end = self.input_buf.len() - usize::from(self.input_buf.ends_with('\n'));
                if from + resume > line_end {
                    return;
                }
                from = line_end;
            }
        }
        self.run_pending();
    }

    /// Reads the input from byte `from` of `input_buf` on, up to the end of
    /// its first meta-command, and queues what it ends. Returns where the
    /// rest of the input starts, from `from`, as [`Scanner::scan`] does.
    fn scan_up_to_meta_command(&mut self, from: usize) -> Option<usize> {
        let Self {
            input_buf,
            sql_buf,
            pending,
            scanner,
            ..
        } = self;
        scanner.scan(&input_buf[from..], |segment| match segment {
            // As in psql, whitespace and `--` comments before a statement
            // are not part of it, so that a script can end with them.
            Segment::Code(text) if sql_buf.is_empty() => sql_buf.push_str(text.trim_start()),
            Segment::LineComment(_) if sql_buf.is_empty() => {}
            Segment::Code(text)
            | Segment::Quoted(text)
            | Segment::LineComment(text)
            | Segment::Variable { text, .. } => sql_buf.push_str(text),
            // As in psql, the meta-command runs when the scanner reads it,
            // and the statement that it interrupts stays in `sql_buf`.
            Segment::MetaCommand(text) => pending.push(Pending::MetaCommand(text.to_string())),
            Segment::End => {
                sql_buf.push(';');
                pending.push(Pending::Statement(std::mem::take(sql_buf)));
            }
        })
    }

    /// Runs the statements and the meta-command that the input has ended,
    /// in order. Returns false when the meta-command is unknown or failed.
    fn run_pending(&mut self) -> bool {
        for item in std::mem::take(&mut self.pending) {
            match item {
                Pending::Statement(sql) => self.run_sql(&sql),
                Pending::MetaCommand(command) => match handle_meta_command(
                    command.trim(),
                    &self.conn,
                    &self.db_file,
                    &mut self.expanded_display,
                    &mut self.timing,
                    &mut std::io::stdout(),
                ) {
                    MetaOutcome::Done => {}
                    MetaOutcome::Failed => return false,
                    MetaOutcome::Quit => std::process::exit(0),
                },
            }
        }
        true
    }

    /// Finishes reading a line: at the end of the input, runs what is left,
    /// and starts a new statement when the query buffer is empty.
    fn consume(&mut self, flush: bool) {
        if self.input_buf.trim().is_empty() {
            return;
        }
        // At the end of the input, psql sends what is left without a
        // semicolon.
        if flush {
            let sql = std::mem::take(&mut self.sql_buf);
            self.run_sql(&sql);
        }
        // psql shows the prompt for a new statement when its query buffer is
        // empty, for example after a meta-command.
        let empty = self.sql_buf.is_empty() && !self.scanner.in_quote();
        if self.scanner.is_complete() || empty || flush {
            self.reset_input();
        }
    }

    /// Runs one statement and prints its result.
    fn run_sql(&mut self, sql: &str) {
        let sql = sql.trim();
        // psql would send an empty query, which prints nothing. A query of
        // comments alone is empty too, as the server reads it.
        let no_statements = matches!(turso_pg_parser::split_statements(sql), Ok(statements) if statements.is_empty());
        if sql.is_empty() || no_statements {
            return;
        }
        let start = if self.timing {
            Some(Instant::now())
        } else {
            None
        };
        let had_err = execute_sql(
            &self.conn,
            sql,
            &self.table_config,
            self.expanded_display,
            &mut std::io::stdout(),
        );
        if let Some(start) = start {
            let elapsed = start.elapsed();
            let _ = writeln!(
                std::io::stdout(),
                "Time: {:.3}ms",
                elapsed.as_secs_f64() * 1000.0
            );
        }
        if had_err {
            self.had_error = true;
        }
    }

    fn run_interactive(&mut self) {
        let mut rl = match Editor::<LimboHelper, DefaultHistory>::with_config(rustyline_config()) {
            Ok(rl) => rl,
            Err(e) => {
                eprintln!("Failed to initialize readline: {e}");
                return;
            }
        };

        if HISTORY_FILE.exists() {
            let _ = rl.load_history(HISTORY_FILE.as_path());
        }

        let config_file = CONFIG_DIR.join("limbo.toml");
        let config = config::Config::from_config_file(config_file);
        let h = LimboHelper::new(self.conn.inner().clone(), Some(config.highlight));
        rl.set_helper(Some(h));

        println!("tursopg v{}", env!("CARGO_PKG_VERSION"));
        println!("Type \\? for help, \\q to quit.");
        if self.db_file == ":memory:" {
            println!("Connected to a transient in-memory database.");
        }

        loop {
            let prompt = self.prompt().to_string();
            match rl.readline(&prompt) {
                Ok(line) => {
                    if self.input_buf.trim().is_empty() && is_exit_command(&line) {
                        break;
                    }

                    self.interrupt_count.store(0, Ordering::Release);
                    self.read_interactive_line(&line);
                }
                Err(ReadlineError::Interrupted) => {
                    if self.interrupt_count.fetch_add(1, Ordering::SeqCst) >= 1 {
                        eprintln!("Interrupted. Exiting...");
                        break;
                    }
                    println!("Use \\q to exit or press Ctrl-C again to force quit.");
                    self.reset_input();
                }
                Err(ReadlineError::Eof) => {
                    self.consume(true);
                    break;
                }
                Err(e) => {
                    eprintln!("Error: {e}");
                    break;
                }
            }
        }

        let _ = rl.save_history(HISTORY_FILE.as_path());
    }

    /// Reads and runs one line that the user typed.
    fn read_interactive_line(&mut self, line: &str) {
        let prev_len = self.input_buf.len();
        // The newline ends a `--` comment of the line, also in the text that
        // goes to the server.
        self.input_buf.push_str(line);
        self.input_buf.push('\n');
        self.scan_input(prev_len);
        self.consume(false);
    }

    fn run_stdin(&mut self) {
        let stdin = std::io::stdin();
        loop {
            let prev_len = self.input_buf.len();
            if std::io::BufRead::read_line(&mut stdin.lock(), &mut self.input_buf).unwrap_or(0) == 0
            {
                self.consume(true);
                break;
            }
            self.scan_input(prev_len);
            self.consume(false);
        }
    }
}

/// A statement or a meta-command that the input has ended, and that has
/// not run yet.
enum Pending {
    /// A statement, with its semicolon.
    Statement(String),
    /// A meta-command, from its backslash to the end of its line.
    MetaCommand(String),
}

fn is_exit_command(line: &str) -> bool {
    let line = line.trim_end();
    let line = line.strip_suffix(';').unwrap_or(line).trim_end();
    line.eq_ignore_ascii_case("exit") || line.eq_ignore_ascii_case("quit")
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

fn main() -> anyhow::Result<()> {
    let opts = Opts::parse();
    let _guard = init_tracing(&opts)?;

    let db_file = opts
        .database
        .as_ref()
        .map_or(":memory:".to_string(), |p| p.to_string_lossy().to_string());

    let (io, db, conn) = open_database(
        &db_file,
        opts.vfs.as_ref(),
        opts.readonly,
        opts.server.is_none(),
    )?;

    let interrupt_count = Arc::new(AtomicUsize::new(0));
    {
        let ic = Arc::clone(&interrupt_count);
        ctrlc::set_handler(move || {
            ic.fetch_add(1, Ordering::Release);
        })
        .expect("Error setting Ctrl-C handler");
    }

    // Server mode: start PG wire protocol server and exit
    if let Some(ref address) = opts.server {
        conn.close()?;
        let server = TursoPgServer::new(
            address.clone(),
            db_file,
            db,
            turso_core::ConnectOpts::new(SessionRole::Superuser),
            interrupt_count,
        );
        return server.run();
    }

    let table_config = TableConfig::adaptive_colors();

    // Execute a single SQL command and exit
    if let Some(ref sql) = opts.sql {
        let had_error = execute_sql(&conn, sql, &table_config, false, &mut std::io::stdout());
        conn.close()?;
        if had_error {
            std::process::exit(1);
        }
        return Ok(());
    }

    let mut repl = Repl::new(conn.clone(), io, db_file, table_config, interrupt_count);

    let interactive = IsTerminal::is_terminal(&std::io::stdin());
    if interactive {
        repl.run_interactive();
    } else {
        repl.run_stdin();
    }

    let _ = conn.close();
    if !interactive && repl.had_error {
        std::process::exit(1);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// After a meta-command, the query buffer is empty, so the shell shows
    /// the prompt for a new statement and `exit` quits, as in psql. The shell
    /// showed the continuation prompt and sent `exit` to the server.
    #[test]
    fn prompt_after_meta_command_is_for_a_new_statement() {
        let (io, _db, conn) = open_database(":memory:", None, false, false).unwrap();
        let mut repl = Repl::new(
            conn,
            io,
            ":memory:".to_string(),
            TableConfig::adaptive_colors(),
            Arc::new(AtomicUsize::new(0)),
        );
        for line in ["\\x", "-- comment", "SELECT 1;"] {
            repl.read_interactive_line(line);
            assert_eq!(repl.prompt(), PROMPT, "after {line:?}");
        }
        repl.read_interactive_line("SELECT");
        assert_eq!(repl.prompt(), PROMPT_CONT);
    }

    #[test]
    fn test_successful_exit_commands() {
        for command in [
            "exit", "quit", "EXIT", "QuIt", "exit;", "quit;", "EXIT;", "exit ;  ", "quit ;  ",
        ] {
            assert!(
                is_exit_command(command),
                "expected {command:?} to be an exit command"
            );
        }
    }

    #[test]
    fn test_unsuccessful_exit_commands() {
        for command in [
            "",
            " quit ",
            "exit;;",
            "exit now",
            "quitter",
            "some_exit",
            "SELECT 'quit';",
            "quit;;",
        ] {
            assert!(
                !is_exit_command(command),
                "expected {command:?} not to be an exit command"
            );
        }
    }
}
