//! Row-level security policies: the rows of `pg_policy`.
//!
//! `pg_policy` is a catalog of [`crate::catalog_table`]. `CREATE POLICY`
//! inserts a row in its stored table with the next oid of the database,
//! `DROP POLICY` deletes the row, and a statement that drops a table deletes
//! the rows of its policies. The load of the schema state reads the rows and
//! gives each table its policies.
//!
//! `polroles` holds the oids of the roles as an array, and the oid 0 alone
//! for a policy that applies to `PUBLIC`. `polcmd` holds the letter of the
//! command as a `"char"` stores it.
//!
//! `polqual` and `polwithcheck` are of the type `pg_node_tree` in
//! PostgreSQL: a form of the condition that only the server reads, and that
//! `pg_get_expr` prints. Here the stored form is a JSON object with these
//! keys:
//!
//! | key     | value                                                  |
//! |---------|--------------------------------------------------------|
//! | `rel`   | the oid of the table of the policy                     |
//! | `expr`  | the condition as engine SQL                            |
//! | `reads` | the tables and columns that the condition reads        |
//! | `sql`   | the condition as PostgreSQL SQL, as `CREATE POLICY` wrote it |
//!
//! `expr` is what the engine compiled `CREATE POLICY` into, in the form of
//! [`turso_core::schema::stored_query`], written out as SQL and read back
//! with the parser of the engine. `sql` is what the catalogs show when they
//! cannot print the compiled form as PostgreSQL does.
//!
//! `reads` has one entry for each table that the condition reads, such as
//! `{"rel":16384,"columns":["id","owner"]}`. It has the oid of the table, so
//! it stays true after the table is renamed. A column has no number that
//! stays the same when another column is dropped, so it has its name.
//!
//! FIXME(pg-depend): PostgreSQL records these reads as rows of `pg_depend`,
//! where each statement that drops or changes an object looks for them.
//! `pg_depend` replaces `reads`.

use serde::{Deserialize, Serialize};
use turso_core::ast;
use turso_core::schema::Schema;
use turso_core::security::policy::RowPolicy;
use turso_core::security::roles::RoleId;
use turso_core::{
    ArrayValue, CmdContext, Insn, LimboError, Numeric, ProgramBuilder, Result, Value,
};
use turso_parser::parser::Parser;
use turso_pg_catalog::{CatalogTable, PgPolicy};

use crate::catalog::{role_id_from_oid, role_oid};
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;

const NAME_COLUMN: usize = 1;
const TABLE_COLUMN: usize = 2;
const COMMAND_COLUMN: usize = 3;
const PERMISSIVE_COLUMN: usize = 4;
const ROLES_COLUMN: usize = 5;
const USING_COLUMN: usize = 6;
const CHECK_COLUMN: usize = 7;

/// The stored form of a condition of a policy.
#[derive(Serialize, Deserialize)]
struct StoredCondition {
    /// The oid of the table of the policy, which has the columns that the
    /// condition names.
    rel: i64,
    expr: String,
    reads: Vec<ColumnReads>,
    sql: String,
}

/// The columns that a condition reads of one table. There can be none, as in
/// `EXISTS (SELECT 1 FROM t)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ColumnReads {
    /// The oid of the table.
    pub(crate) rel: i64,
    pub(crate) columns: Vec<String>,
}

/// What the catalog keeps of a condition beside the condition that the engine
/// applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConditionDetails {
    /// The condition as PostgreSQL SQL, as `CREATE POLICY` wrote it.
    pub(crate) sql: String,
    /// What the condition reads, with one entry for each table.
    pub(crate) reads: Vec<ColumnReads>,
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
    /// The details of the `USING` condition.
    pub(crate) using: Option<ConditionDetails>,
    /// The details of the `WITH CHECK` condition.
    pub(crate) check: Option<ConditionDetails>,
}

impl PolicyDetails {
    /// Whether a condition reads column `column` of the table with the oid
    /// `table_oid`.
    pub(crate) fn reads_column(&self, table_oid: i64, column: &str) -> bool {
        self.reads()
            .any(|read| read.rel == table_oid && read.columns.iter().any(|name| name == column))
    }

    /// What the conditions read. A table that both read has two entries.
    pub(crate) fn reads(&self) -> impl Iterator<Item = &ColumnReads> {
        [&self.using, &self.check]
            .into_iter()
            .flatten()
            .flat_map(|condition| &condition.reads)
    }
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
    let [Value::Numeric(Numeric::Integer(oid)), Value::Text(name), Value::Numeric(Numeric::Integer(table_oid)), Value::Numeric(Numeric::Integer(command)), Value::Numeric(Numeric::Integer(permissive @ (0 | 1))), Value::Text(roles), using, check] =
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
            let (rel, expr, details) = parse_stored_condition(text.as_str())?;
            (rel == *table_oid).then_some((Some(expr), Some(details)))
        }
        _ => None,
    };
    let (using_expr, using) = condition(using).ok_or_else(corrupt)?;
    let (check_expr, check) = condition(check).ok_or_else(corrupt)?;
    let policy = RowPolicy {
        name: name.as_str().to_string(),
        permissive: *permissive == 1,
        command: command_of_letter(*command).ok_or_else(corrupt)?,
        roles: parse_roles(roles.as_str()).ok_or_else(corrupt)?,
        using_expr,
        check_expr,
    };
    let details = PolicyDetails {
        oid: *oid,
        using,
        check,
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
    using: Option<&ConditionDetails>,
    check: Option<&ConditionDetails>,
) -> Result<usize> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgPolicy>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::String8 {
        value: policy.name.clone(),
        dest: row.column(NAME_COLUMN),
    });
    program.emit_int(table_oid, row.column(TABLE_COLUMN));
    program.emit_int(
        i64::from(command_letter(policy.command)),
        row.column(COMMAND_COLUMN),
    );
    program.emit_int(i64::from(policy.permissive), row.column(PERMISSIVE_COLUMN));
    program.emit_insn(Insn::Blob {
        value: stored_roles(&policy.roles),
        dest: row.column(ROLES_COLUMN),
    });
    let conditions = [
        (USING_COLUMN, &mut policy.using_expr, using),
        (CHECK_COLUMN, &mut policy.check_expr, check),
    ];
    for (column, expr, details) in conditions {
        let (expr, details) = match (expr, details) {
            (Some(expr), Some(details)) => (expr, details),
            (None, None) => continue,
            _ => unreachable!("a condition has details, and only a condition has them"),
        };
        let stored = stored_condition(table_oid, expr, details);
        let Some((_, read_back, _)) = parse_stored_condition(&stored) else {
            return Err(crate::error::not_supported(format!(
                "storing the conditions of policy \"{}\"",
                policy.name
            )));
        };
        // The stored text can parse to a tree that is not the tree the
        // statement compiled. The session uses the tree that a later load
        // of the schema reads, so the policy does not change at a reopen.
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
/// `polqual` or `polwithcheck` of a policy. None when `stored` is not the
/// stored form of a condition.
pub(crate) fn stored_condition_text(conn: &turso_core::Connection, stored: &str) -> Option<String> {
    let (table_oid, expr, ConditionDetails { sql, .. }) = parse_stored_condition(stored)?;
    let schema = conn.current_schema();
    let table = crate::classes::class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(table_oid))
        .and_then(|class| schema.get_btree_table(class.relnamespace, &class.relname));
    Some(match table {
        Some(table) => condition_text(conn, &expr, &sql, &table),
        None => sql,
    })
}

/// PostgreSQL's text of the condition `expr` of a policy on `table`, which
/// `CREATE POLICY` wrote as `sql`. A condition that the printer cannot
/// print as pg_get_expr does is shown as `sql`, which PostgreSQL also reads.
pub(crate) fn condition_text(
    conn: &turso_core::Connection,
    expr: &ast::Expr,
    sql: &str,
    table: &turso_core::schema::BTreeTable,
) -> String {
    crate::deparse::condition_text(conn, expr, table).unwrap_or_else(|| sql.to_string())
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

/// `pg_policy.polroles`: the oids of `roles` as core stores an array.
fn stored_roles(roles: &[RoleId]) -> turso_core::ValueBlob {
    let oids = roles
        .iter()
        .map(|role| Value::from_i64(role_oid(*role)))
        .collect();
    match ArrayValue::new(oids).encode() {
        Ok(Value::Blob(blob)) => blob,
        other => unreachable!("an array of integers is stored as a blob: {other:?}"),
    }
}

/// The roles of `text`, the text of `polroles` that the engine gives a
/// query for the array that [`stored_roles`] wrote. None when it is not
/// valid.
fn parse_roles(text: &str) -> Option<Vec<RoleId>> {
    turso_core::parse_text_array_value(text)?
        .elements
        .iter()
        .map(|oid| role_id_from_oid(oid.as_int()?))
        .collect()
}

/// The stored form of the condition `expr` of a policy on the table with
/// the oid `table_oid`.
fn stored_condition(table_oid: i64, expr: &ast::Expr, details: &ConditionDetails) -> String {
    serde_json::to_string(&StoredCondition {
        rel: table_oid,
        expr: expr.to_string(),
        reads: details.reads.clone(),
        sql: details.sql.clone(),
    })
    .expect("a condition serializes")
}

/// Reads back what [`stored_condition`] wrote: the oid of the table, the
/// condition and its details. None when it is not valid.
fn parse_stored_condition(text: &str) -> Option<(i64, ast::Expr, ConditionDetails)> {
    let stored: StoredCondition = serde_json::from_str(text).ok()?;
    let details = ConditionDetails {
        sql: stored.sql,
        reads: stored.reads,
    };
    Some((stored.rel, parse_condition(&stored.expr)?, details))
}

/// `pg_policy.polcmd`: the letter of `command`, as a `"char"` stores it.
fn command_letter(command: ast::PolicyCommand) -> u8 {
    match command {
        ast::PolicyCommand::All => b'*',
        ast::PolicyCommand::Select => b'r',
        ast::PolicyCommand::Insert => b'a',
        ast::PolicyCommand::Update => b'w',
        ast::PolicyCommand::Delete => b'd',
    }
}

fn command_of_letter(letter: i64) -> Option<ast::PolicyCommand> {
    Some(match u8::try_from(letter).ok()? {
        b'*' => ast::PolicyCommand::All,
        b'r' => ast::PolicyCommand::Select,
        b'a' => ast::PolicyCommand::Insert,
        b'w' => ast::PolicyCommand::Update,
        b'd' => ast::PolicyCommand::Delete,
        _ => return None,
    })
}

/// Reads a condition that is written as engine SQL.
pub(crate) fn parse_condition(sql: &str) -> Option<ast::Expr> {
    let select_sql = format!("SELECT {sql}");
    let mut parser = Parser::new(select_sql.as_bytes());
    let Ok(Some(ast::Cmd::Stmt(ast::Stmt::Select(select)))) = parser.next_cmd() else {
        return None;
    };
    if !matches!(parser.next_cmd(), Ok(None)) {
        return None;
    }
    let ast::OneSelect::Select {
        mut columns,
        from: None,
        where_clause: None,
        group_by: None,
        ..
    } = select.body.select
    else {
        return None;
    };
    if columns.len() != 1 || !select.body.compounds.is_empty() {
        return None;
    }
    match columns.remove(0) {
        ast::ResultColumn::Expr(mut expr, None | Some(ast::As::ImplicitColumnName(_))) => {
            crate::role_keywords::restore_in_expr(&mut expr).ok()?;
            Some(*expr)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use turso_core::namespace::NamespaceId;
    use turso_core::schema::stored_query::{bind_stored_condition, FoundTable};
    use turso_core::schema::BTreeTable;
    use turso_pg_catalog::errcodes::{
        ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_DUPLICATE_ALIAS, ERRCODE_UNDEFINED_COLUMN,
        ERRCODE_UNDEFINED_TABLE,
    };

    use super::*;

    fn row(roles: &str, using: Value) -> Vec<Value> {
        vec![
            Value::from_i64(16390),
            Value::build_text("p"),
            Value::from_i64(16384),
            Value::from_i64(i64::from(b'w')),
            Value::from_i64(0),
            Value::build_text(roles.to_string()),
            using,
            Value::Null,
        ]
    }

    #[test]
    fn a_row_reads_back_as_the_policy_that_was_written() {
        let expr = parse_condition("\"x\" = '{\"expr\":1}' OR \"x\" IN (1, 2)").unwrap();
        let roles = [RoleId::SUPERUSER, RoleId::from_stored(3)];
        let oids: Vec<String> = roles
            .iter()
            .map(|role| role_oid(*role).to_string())
            .collect();
        let details_of_using = ConditionDetails {
            sql: "(x = 1)".to_string(),
            reads: vec![ColumnReads {
                rel: 16384,
                columns: vec!["x".to_string()],
            }],
        };
        let stored = stored_condition(16384, &expr, &details_of_using);

        let (table_oid, details, policy) = policy_from_row(&row(
            &format!("{{{}}}", oids.join(",")),
            Value::build_text(stored),
        ))
        .unwrap();

        assert_eq!(table_oid, 16384);
        assert_eq!(details.oid, 16390);
        assert_eq!(details.using, Some(details_of_using));
        assert_eq!(details.check, None);
        assert!(details.reads_column(16384, "x"));
        assert!(!details.reads_column(16384, "y"));
        assert!(!details.reads_column(16385, "x"));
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
        let stored = ArrayValue::decode(&stored_roles(&roles)).unwrap();
        assert_eq!(stored.elements, [Value::from_i64(0)]);
        assert_eq!(parse_roles("{0}").unwrap(), [RoleId::PUBLIC]);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let condition = |expr: &str| {
            Value::build_text(format!(
                r#"{{"rel":16384,"expr":"{expr}","reads":[],"sql":"x"}}"#
            ))
        };
        for invalid in [
            row("0", Value::Null),
            row("{-1}", Value::Null),
            row("{x}", Value::Null),
            row("{0}", Value::from_i64(1)),
            row("{0}", Value::build_text("not json")),
            row("{0}", Value::build_text(r#"{"expr":"1"}"#)),
            row(
                "{0}",
                Value::build_text(r#"{"rel":1,"expr":"1","reads":[],"sql":"x"}"#),
            ),
            row(
                "{0}",
                Value::build_text(r#"{"rel":16384,"expr":"1","sql":"x"}"#),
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
        bad_command[COMMAND_COLUMN] = Value::from_i64(i64::from(b'x'));
        let mut no_oid = row("{0}", Value::Null);
        no_oid[0] = Value::from_i64(0);
        assert!(policy_from_row(&bad_command).is_err());
        assert!(policy_from_row(&no_oid).is_err());
    }

    const DOCS: &str = "CREATE TABLE docs (id int4, owner text, team_id int4)";
    const MEMBERS: &str = "CREATE TABLE members (team_id int4, name text)";
    const ROLES: &str = "CREATE TABLE roles (name text, level int4)";

    /// Binds `condition`, which is PostgreSQL SQL, as a condition of a policy
    /// on `public.docs`. `tables` are the other tables: the schema and the
    /// definition of each, in the order in which the search path finds them.
    /// Returns the stored text and what it reads, one `table(columns)` for
    /// each table.
    fn bind(condition: &str, tables: &[(&str, &str)]) -> Result<(String, String)> {
        let found = |schema: &str, definition: &str| FoundTable {
            namespace: NamespaceId::new(if schema == "public" { 1 } else { 2 }),
            namespace_name: schema.to_string(),
            table: Arc::new(
                BTreeTable::from_stored_sql(
                    &crate::catalog::PostgresDialect::default(),
                    definition,
                    2,
                    false,
                )
                .unwrap(),
            ),
        };
        let tables: Vec<FoundTable> = [("public", DOCS)]
            .iter()
            .chain(tables)
            .map(|(schema, definition)| found(schema, definition))
            .collect();
        let find_table = |name: &ast::QualifiedName| {
            tables
                .iter()
                .find(|table| {
                    table.table.name.as_str() == name.name.as_str()
                        && name
                            .namespace
                            .as_ref()
                            .is_none_or(|schema| schema.as_str() == table.namespace_name)
                })
                .cloned()
                .ok_or_else(|| LimboError::ParseError("no such table".to_string()))
        };
        let sql = format!("CREATE POLICY p ON docs USING ({condition})");
        let parsed = turso_pg_parser::parse(&sql).unwrap();
        let ast::Stmt::CreatePolicy(policy) =
            turso_pg_parser::translator::PostgreSQLTranslator::new()
                .with_source_text(&sql)
                .translate(&parsed)
                .unwrap()
        else {
            panic!("expected CREATE POLICY");
        };
        let mut expr = *policy.using_expr.unwrap();
        let reads = bind_stored_condition(&mut expr, found("public", DOCS), &find_table)?;

        let stored = expr.to_string();
        let read_back = parse_condition(&stored).expect("the stored text is valid");
        assert_eq!(read_back.to_string(), stored, "the stored text reads back");
        let reads: Vec<String> = reads
            .iter()
            .map(|read| {
                let columns: Vec<&str> = read.columns.iter().map(String::as_str).collect();
                format!("{}({})", read.table, columns.join(","))
            })
            .collect();
        Ok((stored, reads.join(" ")))
    }

    #[test]
    fn stored_conditions_name_each_table_and_column_in_full() {
        for (condition, stored, reads) in [
            // The columns of the row, in each way to write them.
            (
                "id = 1 AND docs.owner = 'a' AND public.docs.team_id = 2",
                r#"("$row"."id" = 1) AND ("$row"."owner" = 'a') AND ("$row"."team_id" = 2)"#,
                "docs(id,owner,team_id)",
            ),
            (
                "owner = (SELECT current_user)",
                r#""$row"."owner" = (SELECT `CURRENT_USER` current_user)"#,
                "docs(owner)",
            ),
            // A column without a qualifier is of the innermost query that has
            // it: name is of members, and owner is of the row.
            (
                "EXISTS (SELECT 1 FROM members WHERE members.team_id = docs.team_id AND name = owner)",
                r#"EXISTS (SELECT 1 FROM "public"."members" AS "members" WHERE ("members"."team_id" = "$row"."team_id") AND ("members"."name" = "$row"."owner"))"#,
                "members(name,team_id) docs(owner,team_id)",
            ),
            (
                "team_id IN (SELECT team_id FROM members AS m WHERE m.name = current_user)",
                r#""$row"."team_id" IN (SELECT "m"."team_id" FROM "public"."members" AS "m" WHERE "m"."name" = `CURRENT_USER`)"#,
                "members(name,team_id) docs(team_id)",
            ),
            // A subquery on the table of the policy hides the row, so both
            // sides are the inner table, as in PostgreSQL.
            (
                "id = (SELECT max(id) FROM docs WHERE owner = docs.owner)",
                r#""$row"."id" = (SELECT max ("docs"."id") max FROM "public"."docs" AS "docs" WHERE "docs"."owner" = "docs"."owner")"#,
                "docs(id,owner)",
            ),
            // No two tables have the same alias, also in separate queries.
            (
                "EXISTS (SELECT 1 FROM members WHERE EXISTS (SELECT 1 FROM members WHERE name = owner))",
                r#"EXISTS (SELECT 1 FROM "public"."members" AS "members" WHERE EXISTS (SELECT 1 FROM "public"."members" AS "members_1" WHERE "members_1"."name" = "$row"."owner"))"#,
                "members(name) docs(owner)",
            ),
            (
                "EXISTS (SELECT 1 FROM members AS \"$row\" WHERE \"$row\".name = owner)",
                r#"EXISTS (SELECT 1 FROM "public"."members" AS "$row_1" WHERE "$row_1"."name" = "$row"."owner")"#,
                "members(name) docs(owner)",
            ),
            (
                "EXISTS (SELECT * FROM members AS m JOIN roles AS r ON m.name = r.name WHERE level > 1)",
                r#"EXISTS (SELECT "m"."team_id", "m"."name", "r"."name", "r"."level" FROM "public"."members" AS "m" INNER JOIN "public"."roles" AS "r" ON "m"."name" = "r"."name" WHERE "r"."level" > 1)"#,
                "members(name,team_id) roles(level,name)",
            ),
            (
                "EXISTS (SELECT r.* FROM members AS m, roles AS r)",
                r#"EXISTS (SELECT "r"."name", "r"."level" FROM "public"."members" AS "m", "public"."roles" AS "r")"#,
                "members() roles(level,name)",
            ),
            // After a comma, ON does not see the tables before it, so
            // team_id is of the row and not of members.
            (
                "EXISTS (SELECT 1 FROM members, roles AS a JOIN roles AS b ON a.level = team_id)",
                r#"EXISTS (SELECT 1 FROM "public"."members" AS "members", "public"."roles" AS "a" INNER JOIN "public"."roles" AS "b" ON "a"."level" = "$row"."team_id")"#,
                "members() roles(level) docs(team_id)",
            ),
            // ORDER BY name means the result column, and GROUP BY name means
            // the column of the table.
            (
                "id = (SELECT level AS name FROM roles ORDER BY name DESC LIMIT 1)",
                r#""$row"."id" = (SELECT "roles"."level" name FROM "public"."roles" AS "roles" ORDER BY 1 DESC NULLS FIRST LIMIT 1)"#,
                "docs(id) roles(level)",
            ),
            (
                "id IN (SELECT max(level) AS name FROM roles GROUP BY name HAVING count(*) > 1)",
                r#""$row"."id" IN (SELECT max ("roles"."level") name FROM "public"."roles" AS "roles" GROUP BY "roles"."name" HAVING count (*) > 1)"#,
                "roles(level,name) docs(id)",
            ),
            (
                "id IN (SELECT level + 1 AS n FROM roles GROUP BY n)",
                r#""$row"."id" IN (SELECT "roles"."level" + 1 n FROM "public"."roles" AS "roles" GROUP BY 1)"#,
                "roles(level) docs(id)",
            ),
            // ANY takes a query too.
            (
                "id = ANY (SELECT team_id FROM members)",
                r#""$row"."id" IN (SELECT "members"."team_id" FROM "public"."members" AS "members")"#,
                "members(team_id) docs(id)",
            ),
            (
                "id IN (SELECT level FROM roles UNION SELECT team_id FROM members)",
                r#""$row"."id" IN (SELECT "roles"."level" FROM "public"."roles" AS "roles" UNION SELECT "members"."team_id" FROM "public"."members" AS "members")"#,
                "roles(level) members(team_id) docs(id)",
            ),
        ] {
            let bound = bind(condition, &[("public", MEMBERS), ("public", ROLES)]).unwrap();
            assert_eq!(bound.0, stored, "{condition}");
            assert_eq!(bound.1, reads, "{condition}");
        }
    }

    /// A table has the schema that the search path finds it in when the
    /// statement creates the policy.
    #[test]
    fn stored_conditions_keep_the_schema_of_a_table() {
        let tables = [("app", MEMBERS), ("public", MEMBERS)];

        let (by_path, _) = bind("EXISTS (SELECT 1 FROM members)", &tables).unwrap();
        let (by_name, _) = bind(
            "EXISTS (SELECT 1 FROM public.members WHERE public.members.name = 'a')",
            &tables,
        )
        .unwrap();

        assert_eq!(
            by_path,
            r#"EXISTS (SELECT 1 FROM "app"."members" AS "members")"#
        );
        assert_eq!(
            by_name,
            r#"EXISTS (SELECT 1 FROM "public"."members" AS "members" WHERE "members"."name" = 'a')"#
        );
    }

    /// Two tables with the same name in different schemas need no alias, but
    /// the name alone then means neither of them.
    #[test]
    fn stored_conditions_tell_apart_tables_with_the_same_name() {
        let tables = [("app", MEMBERS), ("public", MEMBERS)];

        let (stored, _) = bind(
            "EXISTS (SELECT 1 FROM app.members, public.members WHERE app.members.name = public.members.name)",
            &tables,
        )
        .unwrap();
        let ambiguous = bind(
            "EXISTS (SELECT 1 FROM app.members, public.members WHERE members.name = 'a')",
            &tables,
        );

        assert_eq!(
            stored,
            r#"EXISTS (SELECT 1 FROM "app"."members" AS "members", "public"."members" AS "members_1" WHERE "members"."name" = "members_1"."name")"#
        );
        let Err(LimboError::AmbiguousAlias(message)) = ambiguous else {
            panic!("{ambiguous:?}");
        };
        assert_eq!(message, r#"table reference "members" is ambiguous"#);
    }

    /// The stored form says which table each column is of. The text as written
    /// does not: after `members` gets a column `owner`, the same text compares
    /// `name` with that column, and a policy that kept the text shows other
    /// rows.
    #[test]
    fn stored_conditions_name_the_table_of_a_column_without_a_qualifier() {
        let condition = "EXISTS (SELECT 1 FROM members WHERE name = owner)";
        let with_owner = "CREATE TABLE members (team_id int4, name text, owner text)";

        let (before, _) = bind(condition, &[("public", MEMBERS)]).unwrap();
        let (after, _) = bind(condition, &[("public", with_owner)]).unwrap();

        assert!(
            before.contains(r#""members"."name" = "$row"."owner""#),
            "{before}"
        );
        assert!(
            after.contains(r#""members"."name" = "members"."owner""#),
            "{after}"
        );
    }

    #[test]
    fn names_that_are_missing_or_ambiguous_are_errors() {
        for (condition, error, code) in [
            ("missing = 1", r#"column "missing" does not exist"#, ERRCODE_UNDEFINED_COLUMN),
            ("ctid IS NOT NULL", r#"column "ctid" does not exist"#, ERRCODE_UNDEFINED_COLUMN),
            ("rowid = 1", r#"column "rowid" does not exist"#, ERRCODE_UNDEFINED_COLUMN),
            (
                "members.name = 'a'",
                r#"missing FROM-clause entry for table "members""#,
                ERRCODE_UNDEFINED_TABLE,
            ),
            (
                "app.docs.id = 1",
                r#"missing FROM-clause entry for table "docs""#,
                ERRCODE_UNDEFINED_TABLE,
            ),
            (
                "EXISTS (SELECT 1 FROM members WHERE members.owner = 'a')",
                r#"column "owner" does not exist"#,
                ERRCODE_UNDEFINED_COLUMN,
            ),
            (
                "EXISTS (SELECT 1 FROM members AS m WHERE members.name = 'a')",
                r#"missing FROM-clause entry for table "members""#,
                ERRCODE_UNDEFINED_TABLE,
            ),
            (
                "EXISTS (SELECT 1 FROM members AS m WHERE public.m.name = 'a')",
                r#"missing FROM-clause entry for table "m""#,
                ERRCODE_UNDEFINED_TABLE,
            ),
            (
                "EXISTS (SELECT 1 FROM members, roles WHERE name = 'a')",
                r#"column reference "name" is ambiguous"#,
                ERRCODE_AMBIGUOUS_COLUMN,
            ),
            (
                "EXISTS (SELECT 1 FROM members, members)",
                r#"table name "members" specified more than once"#,
                ERRCODE_DUPLICATE_ALIAS,
            ),
            (
                "EXISTS (SELECT 1 FROM members JOIN roles AS a ON a.name = b.name JOIN roles AS b ON true)",
                r#"missing FROM-clause entry for table "b""#,
                ERRCODE_UNDEFINED_TABLE,
            ),
            (
                "id IN (SELECT level AS a FROM roles WHERE a > 1)",
                r#"column "a" does not exist"#,
                ERRCODE_UNDEFINED_COLUMN,
            ),
            (
                "EXISTS (SELECT level AS a, name AS a FROM roles ORDER BY a)",
                r#"column reference "a" is ambiguous"#,
                ERRCODE_AMBIGUOUS_COLUMN,
            ),
        ] {
            let result = bind(condition, &[("public", MEMBERS), ("public", ROLES)]);
            let Err(raised) = result else {
                panic!("{condition}: {result:?}");
            };
            assert_eq!(raised.to_string(), error, "{condition}");
            assert_eq!(crate::error::sqlstate(&raised), code, "{condition}");
        }
    }

    /// A clause whose stored form is not worked out is refused, so that no
    /// policy has a condition that can change its meaning.
    #[test]
    fn clauses_without_a_stored_form_are_not_supported() {
        for (condition, what) in [
            ("EXISTS (WITH m AS (SELECT 1) SELECT 1 FROM m)", "WITH"),
            (
                "EXISTS (SELECT 1 FROM members NATURAL JOIN roles)",
                "NATURAL JOIN",
            ),
            (
                "EXISTS (SELECT 1 FROM members JOIN roles USING (name))",
                "JOIN ... USING",
            ),
            (
                "EXISTS (SELECT 1 FROM (SELECT 1 AS a) AS s)",
                "a subquery or a function in FROM",
            ),
            (
                "EXISTS (SELECT 1 FROM generate_series(1, 2))",
                "a subquery or a function in FROM",
            ),
            (
                "id IN (SELECT level FROM roles UNION SELECT 1 ORDER BY 1)",
                "ORDER BY on a UNION, INTERSECT or EXCEPT",
            ),
        ] {
            let result = bind(condition, &[("public", MEMBERS), ("public", ROLES)]);
            let Err(LimboError::NotSupported(message)) = result else {
                panic!("{condition}: {result:?}");
            };
            assert_eq!(message, format!("{what} is not supported in a policy"));
        }
    }
}
