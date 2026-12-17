//! Row-level security policies: the rows of `pg_policy`.
//!
//! `pg_policy` is a catalog of [`crate::catalog_table`]. `CREATE POLICY`
//! inserts a row in its stored table with the next oid of the database,
//! `DROP POLICY` deletes the row, and a statement that drops a table deletes
//! the rows of its policies. The load of the schema state reads the rows and
//! gives each table its policies.
//!
//! The stored table holds each value as a built-in row of a catalog holds
//! it (see [`crate::catalog_columns::stored_table_sql`]). `polroles` is the
//! text of an `oid[]` with the oids of the roles, and `{0}` for a policy
//! that applies to `PUBLIC`. `polcmd` is the letter of the command.
//!
//! `polqual` and `polwithcheck` are of the type `pg_node_tree` in
//! PostgreSQL: a form of the condition that only the server reads, and that
//! `pg_get_expr` prints. Here the stored form is a JSON object with two
//! keys:
//!
//! | key   | value                                                        |
//! |-------|--------------------------------------------------------------|
//! | `rel` | the oid of the table of the policy                           |
//! | `sql` | the condition as PostgreSQL SQL, as `CREATE POLICY` wrote it |
//!
//! `sql` names each column without its table. It names with its schema
//! each function and each type that the search path of the statement found
//! outside pg_catalog, and it names a relation by its oid. A load of the
//! schema reads `sql` with the PostgreSQL parser, and each statement that
//! applies the policy types the condition.
// FIXME(pg-catalog): PostgreSQL stores the condition of a policy as the
// typed expression tree that CREATE POLICY made (pg_policy.polqual holds
// `{OPEXPR :opno 96 ...}` for `a = 1`), and reads that tree back. The tree
// names each function, operator and type by its oid. Here the stored
// condition is text, and each statement binds its names again. A stored
// typed tree replaces the text.

use serde::{Deserialize, Serialize};
use turso_core::ast;
use turso_core::schema::Schema;
use turso_core::security::policy::RowPolicy;
use turso_core::security::roles::RoleId;
use turso_core::{CmdContext, Insn, LimboError, Numeric, ProgramBuilder, Result, Value};
use turso_pg_catalog::{CatalogTable, PgPolicy};

use crate::catalog::{role_id_from_oid, role_oid};
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::ruleutils::PrintMode;

const NAME_COLUMN: usize = 1;
const TABLE_COLUMN: usize = 2;
const COMMAND_COLUMN: usize = 3;
const PERMISSIVE_COLUMN: usize = 4;
const ROLES_COLUMN: usize = 5;
const USING_COLUMN: usize = 6;
const CHECK_COLUMN: usize = 7;

/// The stored form of a condition of a policy. A value with another key is
/// not this form.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredCondition {
    /// The oid of the table of the policy, which has the columns that the
    /// condition names.
    rel: i64,
    sql: String,
}

/// The row-level security policies of a table, in the order of their oids,
/// which is the order in which they were created.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TablePolicies {
    policies: Vec<RowPolicy>,
    /// The catalog's details of each policy of `policies`.
    details: Vec<PolicyDetails>,
}

/// What the catalog keeps of a policy beside what the engine applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PolicyDetails {
    pub(crate) oid: i64,
    /// The `USING` condition as PostgreSQL SQL, as `CREATE POLICY` wrote it.
    pub(crate) using_sql: Option<String>,
    /// The `WITH CHECK` condition as PostgreSQL SQL, as `CREATE POLICY`
    /// wrote it.
    pub(crate) check_sql: Option<String>,
}

impl TablePolicies {
    pub(crate) fn as_slice(&self) -> &[RowPolicy] {
        &self.policies
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }

    /// The policies with their details.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&PolicyDetails, &RowPolicy)> {
        self.details.iter().zip(&self.policies)
    }

    /// The oid of the policy named `name`.
    pub(crate) fn oid_of(&self, name: &str) -> Option<i64> {
        self.iter()
            .find(|(_, policy)| policy.name == name)
            .map(|(details, _)| details.oid)
    }

    /// Adds a policy after the other ones.
    pub(crate) fn push(&mut self, details: PolicyDetails, policy: RowPolicy) {
        self.details.push(details);
        self.policies.push(policy);
    }

    /// Removes the policy named `name`.
    pub(crate) fn remove(&mut self, name: &str) {
        if let Some(position) = self.policies.iter().position(|policy| policy.name == name) {
            self.policies.remove(position);
            self.details.remove(position);
        }
    }
}

/// The query that reads the rows of the stored table of `pg_policy` in the
/// order of their oids, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgPolicy::NAME)
        .then(|| {
            format!(
                "SELECT oid, polname, polrelid, polcmd, polpermissive, polroles, polqual, polwithcheck FROM {} ORDER BY oid",
                PgPolicy::NAME
            )
        })
}

/// The oid of the table, the details and the policy of `row`, a row that
/// [`schema_state_query`] read. Stored rows are input from disk, so an
/// invalid row is corruption.
pub(crate) fn policy_from_row(row: &[Value]) -> Result<(i64, PolicyDetails, RowPolicy)> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgPolicy::NAME));
    let [Value::Numeric(Numeric::Integer(oid)), Value::Text(name), Value::Numeric(Numeric::Integer(table_oid)), Value::Text(command), Value::Numeric(Numeric::Integer(permissive @ (0 | 1))), Value::Text(roles), using, check] =
        row
    else {
        return Err(corrupt());
    };
    if *oid <= 0 {
        return Err(corrupt());
    }
    let condition = |value: &Value| match value {
        Value::Null => Some((None, None)),
        Value::Text(text) => {
            let (rel, expr, sql) = parse_stored_condition(text.as_str())?;
            (rel == *table_oid).then_some((Some(expr), Some(sql)))
        }
        _ => None,
    };
    let (using_expr, using_sql) = condition(using).ok_or_else(corrupt)?;
    let (check_expr, check_sql) = condition(check).ok_or_else(corrupt)?;
    let policy = RowPolicy {
        name: name.as_str().to_string(),
        permissive: *permissive == 1,
        command: command_of_letter(command.as_str()).ok_or_else(corrupt)?,
        roles: parse_roles(roles.as_str()).ok_or_else(corrupt)?,
        using_expr,
        check_expr,
    };
    let details = PolicyDetails {
        oid: *oid,
        using_sql,
        check_sql,
    };
    Ok((*table_oid, details, policy))
}

/// Emits the insert of the row of `policy` on the table with the oid
/// `table_oid`, and returns the register that holds the oid of the policy.
/// Fails when a condition does not read back from its stored form, so that
/// no statement leaves a database that cannot be opened.
/// Each condition of `policy` becomes the condition that reads back from
/// its stored form.
pub(crate) fn emit_create_policy(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table_oid: i64,
    policy: &mut RowPolicy,
    using_sql: Option<&str>,
    check_sql: Option<&str>,
) -> Result<usize> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgPolicy>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::String8 {
        value: policy.name.clone(),
        dest: row.column(NAME_COLUMN),
    });
    program.emit_int(table_oid, row.column(TABLE_COLUMN));
    program.emit_insn(Insn::String8 {
        value: command_letter(policy.command).to_string(),
        dest: row.column(COMMAND_COLUMN),
    });
    program.emit_int(i64::from(policy.permissive), row.column(PERMISSIVE_COLUMN));
    program.emit_insn(Insn::String8 {
        value: stored_roles(&policy.roles),
        dest: row.column(ROLES_COLUMN),
    });
    let conditions = [
        (USING_COLUMN, &mut policy.using_expr, using_sql),
        (CHECK_COLUMN, &mut policy.check_expr, check_sql),
    ];
    for (column, expr, sql) in conditions {
        let (expr, sql) = match (expr, sql) {
            (Some(expr), Some(sql)) => (expr, sql),
            (None, None) => continue,
            _ => unreachable!("a condition has its SQL text, and only a condition has one"),
        };
        let stored = stored_condition(table_oid, sql);
        let Some((_, read_back, _)) = parse_stored_condition(&stored) else {
            return Err(crate::error::not_supported(format!(
                "storing the conditions of policy \"{}\"",
                policy.name
            )));
        };
        // The stored text names its functions and types with their
        // schemas, which the tree of the statement does not. The session
        // uses the tree that a later load of the schema reads, so the
        // policy does not change at a reopen.
        *expr = read_back;
        program.emit_insn(Insn::String8 {
            value: stored,
            dest: row.column(column),
        });
    }
    writer.insert(program, &row);
    Ok(row.rowid)
}

/// Emits the deletion of the row of the policy with the oid `oid`.
pub(crate) fn emit_drop_policy(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgPolicy>())?;
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for the policy {oid}", PgPolicy::NAME),
    );
    writer.delete(program, &row);
    Ok(())
}

/// PostgreSQL's text of the condition that `stored` holds, the value of
/// `polqual` or `polwithcheck` of a policy, as pg_get_expr prints it in
/// `mode`. None when `stored` is not the stored form of a condition. Fails
/// with SQLSTATE 0A000 for a condition that the printer does not print.
pub(crate) fn stored_condition_text(
    conn: &turso_core::Connection,
    stored: &str,
    mode: PrintMode,
) -> Option<Result<String>> {
    let (table_oid, _, sql) = parse_stored_condition(stored)?;
    let schema = conn.current_schema();
    let table = crate::classes::class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(table_oid))
        .and_then(|class| {
            let table = schema.get_table(class.relnamespace, &class.relname)?;
            Some((class.relnamespace, table))
        });
    Some(match table {
        Some((namespace, table)) => condition_text(conn, namespace, &table, &sql, mode),
        // FIXME(pg-ruleutils): PostgreSQL prints the node tree of the value,
        // which stays valid after the table is dropped. The stored form
        // names the columns of its table, so the value of a policy of a
        // dropped table is refused.
        None => Err(crate::environment::unsupported(
            "pg_get_expr of a condition of a policy of a dropped table is not supported",
        )),
    })
}

/// PostgreSQL's text of the condition `sql` of a policy on `table`, a table
/// of the schema `namespace`, as pg_get_expr prints it in `mode`. `sql` is
/// the text that the catalog stores. The printer reads it as it is written,
/// not in the form that the engine applies, which has no IN of a subquery.
pub(crate) fn condition_text(
    conn: &turso_core::Connection,
    namespace: turso_core::NamespaceId,
    table: &turso_core::schema::Table,
    sql: &str,
    mode: PrintMode,
) -> Result<String> {
    let Ok(expr) = turso_pg_parser::translator::PostgreSQLTranslator::new()
        .translate_function_body(&format!("SELECT {sql}"))
    else {
        unreachable!("the stored text of a condition reads back: {sql}");
    };
    crate::ruleutils::print_stored_expression(
        conn,
        namespace,
        turso_core::AnalyzedExpression::Policy(table),
        &expr,
        mode,
    )
}

/// The roles that a policy with the roles `roles` applies to, as
/// PostgreSQL stores them: only [`RoleId::PUBLIC`] when it is one of them.
pub(crate) fn policy_roles(roles: Vec<RoleId>) -> Vec<RoleId> {
    if roles.contains(&RoleId::PUBLIC) {
        vec![RoleId::PUBLIC]
    } else {
        roles
    }
}

/// `pg_policy.polroles`: the oids of `roles` as PostgreSQL prints an
/// `oid[]`, which is the text that the input function of the type reads
/// for a query of the catalog.
fn stored_roles(roles: &[RoleId]) -> String {
    let oids: Vec<String> = roles
        .iter()
        .map(|role| role_oid(*role).to_string())
        .collect();
    format!("{{{}}}", oids.join(","))
}

/// The roles of `text`, which [`stored_roles`] wrote. None when it is not
/// that form: only this module writes the column, so this does not read
/// the other forms that the input of an array accepts.
fn parse_roles(text: &str) -> Option<Vec<RoleId>> {
    text.strip_prefix('{')?
        .strip_suffix('}')?
        .split(',')
        .map(|oid| {
            let is_number = !oid.is_empty() && oid.bytes().all(|byte| byte.is_ascii_digit());
            is_number.then_some(())?;
            role_id_from_oid(oid.parse().ok()?)
        })
        .collect()
}

/// The stored form of the condition of a policy on the table with the oid
/// `table_oid`, which `CREATE POLICY` wrote as `sql`.
fn stored_condition(table_oid: i64, sql: &str) -> String {
    serde_json::to_string(&StoredCondition {
        rel: table_oid,
        sql: sql.to_string(),
    })
    .expect("a condition serializes")
}

/// Reads back what [`stored_condition`] wrote: the oid of the table, the
/// condition and its PostgreSQL SQL. None when it is not valid. The
/// condition is the tree that the PostgreSQL parser reads from the SQL, in
/// the form that the engine applies, with no types: each statement that
/// applies the policy binds and types it.
fn parse_stored_condition(text: &str) -> Option<(i64, ast::Expr, String)> {
    let stored: StoredCondition = serde_json::from_str(text).ok()?;
    let expr = turso_pg_parser::translator::PostgreSQLTranslator::new()
        .translate_policy_condition(&stored.sql)
        .ok()?;
    Some((stored.rel, expr, stored.sql))
}

/// `pg_policy.polcmd`: the letter of `command`, as PostgreSQL prints a
/// `"char"`.
fn command_letter(command: ast::PolicyCommand) -> char {
    match command {
        ast::PolicyCommand::All => '*',
        ast::PolicyCommand::Select => 'r',
        ast::PolicyCommand::Insert => 'a',
        ast::PolicyCommand::Update => 'w',
        ast::PolicyCommand::Delete => 'd',
    }
}

fn command_of_letter(letter: &str) -> Option<ast::PolicyCommand> {
    Some(match letter {
        "*" => ast::PolicyCommand::All,
        "r" => ast::PolicyCommand::Select,
        "a" => ast::PolicyCommand::Insert,
        "w" => ast::PolicyCommand::Update,
        "d" => ast::PolicyCommand::Delete,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(roles: &str, using: Value) -> Vec<Value> {
        vec![
            Value::from_i64(16390),
            Value::build_text("p"),
            Value::from_i64(16384),
            Value::build_text("w"),
            Value::from_i64(0),
            Value::build_text(roles.to_string()),
            using,
            Value::Null,
        ]
    }

    /// The condition has an operator, a role keyword, a cast and a call of
    /// a function that takes any number of arguments. The parser of the
    /// engine reads none of them as PostgreSQL does.
    #[test]
    fn a_row_reads_back_as_the_policy_that_was_written() {
        let sql = "x + 1 > 2 AND owner = CURRENT_USER AND x::text <> '{\"sql\":1}' AND GREATEST(x, 0) IN (1, 2)";
        let roles = [RoleId::SUPERUSER, RoleId::from_stored(3)];
        let stored = stored_condition(16384, sql);
        let (_, expr, _) = parse_stored_condition(&stored).unwrap();

        let (table_oid, details, policy) =
            policy_from_row(&row(&stored_roles(&roles), Value::build_text(stored))).unwrap();

        assert_eq!(table_oid, 16384);
        assert_eq!(details.oid, 16390);
        assert_eq!(details.using_sql.as_deref(), Some(sql));
        assert_eq!(details.check_sql, None);
        assert_eq!(policy.name, "p");
        assert!(!policy.permissive);
        assert_eq!(policy.command, ast::PolicyCommand::Update);
        assert_eq!(policy.roles, roles);
        assert_eq!(policy.using_expr, Some(expr));
        assert_eq!(policy.check_expr, None);
    }

    #[test]
    fn a_policy_that_names_public_applies_to_public_alone() {
        let roles = policy_roles(vec![RoleId::from_stored(3), RoleId::PUBLIC]);

        assert_eq!(roles, [RoleId::PUBLIC]);
        assert_eq!(stored_roles(&roles), "{0}");
        assert_eq!(parse_roles("{0}").unwrap(), [RoleId::PUBLIC]);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let condition = |sql: &str| Value::build_text(format!(r#"{{"rel":16384,"sql":"{sql}"}}"#));
        for invalid in [
            row("0", Value::Null),
            row("{-1}", Value::Null),
            row("{x}", Value::Null),
            row("{0}", Value::from_i64(1)),
            row("{0}", Value::build_text("not json")),
            row("{0}", Value::build_text(r#"{"sql":"1"}"#)),
            row("{0}", Value::build_text(r#"{"rel":1,"sql":"x"}"#)),
            // The form that an older version wrote: the condition as SQL of
            // the engine, beside the PostgreSQL text.
            row(
                "{0}",
                Value::build_text(r#"{"rel":16384,"expr":"1","sql":"1"}"#),
            ),
            row("{0}", condition("1 +")),
            row("{0}", condition("1 FROM t")),
            row("{0}", condition("1; DELETE FROM t")),
        ] {
            assert!(
                matches!(policy_from_row(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        assert!(policy_from_row(&row("{0}", condition("1"))).is_ok());
        let mut bad_command = row("{0}", Value::Null);
        bad_command[COMMAND_COLUMN] = Value::build_text("x");
        let mut no_oid = row("{0}", Value::Null);
        no_oid[0] = Value::from_i64(0);
        assert!(policy_from_row(&bad_command).is_err());
        assert!(policy_from_row(&no_oid).is_err());
    }
}
