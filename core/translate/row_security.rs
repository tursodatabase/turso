//! Row-level security limits which rows of a table a role may access.
//!
//! The statements that read and write rows call the hooks of this module,
//! which decide which rows of a table the role may access from whether the
//! table has row-level security, [`crate::Dialect::table_rls_enabled`], and
//! who owns it, and limit the statement to those rows. The role is the one
//! the statement is compiled for, [`Resolver::row_security_role`].
//!
//! Which tables have row-level security, and their policies, are the
//! dialect's schema state, like the owner of a table. The module compiles the
//! statements that change them into an [`AccessStatement`] for the dialect to
//! record.

use std::borrow::Cow;
use std::sync::Arc;

use crate::ast::{self, TableInternalId};

use crate::{
    bail_parse_error,
    dialect::{AccessStatement, CmdContext},
    namespace::{NamespaceId, NamespaceRef},
    schema::{BTreeTable, Column, Schema, Table},
    security::permission::{Action, Object, PermissionDenied},
    security::policy::{Command, Policy, RowPolicy},
    security::roles::RoleId,
    translate::{
        emitter::{with_columns_in_registers, Resolver},
        expr::{
            bind_policy_subquery_value, bind_self_reference, translate_expr_no_constant_opt,
            walk_expr, walk_expr_mut, NoConstantOptReason, SelfReference, WalkControl,
        },
        expression_index::single_table_column_usage,
        plan::{JoinInfo, JoinOrigin, JoinedTable, TableReferences, WhereTerm, WhereTermOrigin},
        planner::break_predicate_at_and_boundaries,
        roles,
        schema::emit_schema_cookie,
        stored_names::statement_with_call_schemas,
    },
    util::normalize_ident,
    vdbe::{builder::ProgramBuilder, insn::Insn},
    vtab::{VirtualTable, VirtualTableType},
    Connection, Dialect, LimboError, Result, MAIN_DB_ID,
};

/// Limits the rows of the tables in `table_references` that the statement
/// reads, updates or deletes to the rows the role may access. The policies of
/// `commands` decide: SELECT for a read, and UPDATE or DELETE for the table a
/// statement writes, with SELECT too when the statement reads the table's
/// columns, as in PostgreSQL.
///
/// Each such table gets the condition its rows must pass as
/// [`JoinedTable::row_filter`], which the loop over the table checks before
/// any other condition, so no expression of the statement sees a row the
/// role may not access. On the right side of a LEFT JOIN a row that fails it
/// reads as NULLs, like a row that does not exist.
///
pub(super) fn filter_rows(
    commands: &[Command],
    table_references: &mut TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    for index in 0..table_references.joined_tables().len() {
        let table = &table_references.joined_tables()[index];
        let Table::BTree(btree) = &table.table else {
            continue;
        };
        let mut conditions = Vec::new();
        for command in commands {
            match policy(resolver, table.namespace, btree.name.as_str(), *command) {
                Policy::Allow => break,
                Policy::Apply(policies) => {
                    conditions.extend(conditions_of(&policies, using_condition));
                }
            }
        }
        let Some(filter) = conditions
            .into_iter()
            .map(|condition| condition.expr)
            .reduce(|all, expr| combine(Some(all), ast::Operator::And, expr))
        else {
            continue;
        };
        let filter = bind_policy_expr(&filter, table, resolver)?;
        let used_columns = columns_of_table(&filter, table.internal_id)?;
        let table = &mut table_references.joined_tables_mut()[index];
        for column in used_columns {
            table.mark_column_used(column);
        }
        table.row_filter = Some(Box::new(filter));
    }
    Ok(())
}

/// The parts of the condition are also added to `where_clause` so that the
/// optimizer can use them, for example to seek an index on the column a
/// policy compares with the role. Rows that fail them were already skipped.
/// They are not added for a table that a RIGHT or FULL JOIN can extend with
/// NULLs, because there they would also remove the NULL-extended rows that the
/// join keeps.
pub(super) fn plan_filters(
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    where_clause: &mut Vec<WhereTerm>,
    resolver: &Resolver,
) -> Result<()> {
    let mut terms = Vec::new();
    for index in 0..table_references.joined_tables().len() {
        let table = &mut table_references.joined_tables_mut()[index];
        let Some(filter) = table.row_filter.as_deref_mut() else {
            continue;
        };
        // The scan and the index predicate share the same scalar results.
        compute_scalar_selects_once(filter, program, resolver)?;
        let table = &table_references.joined_tables()[index];
        let filter = table.row_filter.as_deref().unwrap();
        let join_info = table.join_info.as_ref();
        let extended_with_nulls_by_right_join = join_info.is_some_and(JoinInfo::keeps_right_rows)
            || table_references.is_left_of_right_or_full_join(table.internal_id);
        if !extended_with_nulls_by_right_join {
            let origin = if join_info.is_some_and(JoinInfo::is_outer) {
                WhereTermOrigin::Join(JoinOrigin::Outer(table.internal_id))
            } else {
                WhereTermOrigin::Where
            };
            let mut parts: Vec<ast::Expr> = Vec::new();
            break_predicate_at_and_boundaries(filter.clone(), &mut parts);
            terms.extend(parts.into_iter().map(|expr| WhereTerm {
                expr,
                origin,
                consumed: false,
            }));
        }
    }
    where_clause.splice(0..0, terms);
    Ok(())
}

/// A check that each row a statement writes must pass, or the statement
/// fails.
#[derive(Debug, Clone)]
pub(crate) struct RowCheck {
    condition: Condition,
    /// The condition is a USING condition checked on the existing row.
    using_condition: bool,
}

/// The checks that the new rows `command` writes to `table_name` of
/// `namespace` must pass for the role, as in PostgreSQL: the WITH CHECK
/// conditions of the command's policies, or their USING conditions where
/// they have none, and the USING conditions of the SELECT policies when the
/// statement reads the table's columns, so that a role never writes a row it
/// could not read back that way.
pub(crate) fn new_row_checks(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    command: Command,
    reads_columns: bool,
) -> Vec<RowCheck> {
    let Policy::Apply(policies) = policy(resolver, namespace, table_name, command) else {
        return Vec::new();
    };
    let mut conditions = conditions_of(&policies, with_check_condition);
    if reads_columns {
        let Policy::Apply(select_policies) =
            policy(resolver, namespace, table_name, Command::Select)
        else {
            unreachable!("row-level security limits every command of a role or none");
        };
        conditions.extend(conditions_of(&select_policies, using_condition));
    }
    conditions
        .into_iter()
        .map(|condition| RowCheck {
            condition,
            using_condition: false,
        })
        .collect()
}

/// The checks of row-level security for `INSERT ... ON CONFLICT DO UPDATE`
/// into `table_name` of `namespace`.
#[derive(Debug, Clone, Default)]
pub(crate) struct UpsertRowChecks {
    /// The checks of the existing row that conflicts, before it is updated:
    /// the USING conditions of the UPDATE and SELECT policies. Unlike a
    /// plain UPDATE, a row that fails them is an error, not skipped, so that
    /// the row the role proposed is never dropped without a word.
    pub(crate) conflicting_row: Vec<RowCheck>,
    /// The checks of the row the update writes, as for a plain UPDATE that
    /// reads the table's columns.
    pub(crate) updated_row: Vec<RowCheck>,
}

/// The checks of `INSERT ... ON CONFLICT DO UPDATE` into `table_name` of
/// `namespace` for the role, as in PostgreSQL.
pub(crate) fn upsert_row_checks(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> UpsertRowChecks {
    let Policy::Apply(update_policies) = policy(resolver, namespace, table_name, Command::Update)
    else {
        return UpsertRowChecks::default();
    };
    let Policy::Apply(select_policies) = policy(resolver, namespace, table_name, Command::Select)
    else {
        unreachable!("row-level security limits every command of a role or none");
    };
    let conflicting_row = conditions_of(&update_policies, using_condition)
        .into_iter()
        .chain(conditions_of(&select_policies, using_condition))
        .map(|condition| RowCheck {
            condition,
            using_condition: true,
        })
        .collect();
    UpsertRowChecks {
        conflicting_row,
        updated_row: new_row_checks(resolver, namespace, table_name, Command::Update, true),
    }
}

/// Each check sees the target alone, including for an ON CONFLICT arm.
pub(super) fn bind_checks<'a>(
    checks: impl IntoIterator<Item = &'a mut RowCheck>,
    table: &JoinedTable,
    resolver: &Resolver,
) -> Result<()> {
    for check in checks {
        check.condition.expr = bind_policy_expr(&check.condition.expr, table, resolver)?;
    }
    Ok(())
}

/// Emits `checks` on a row that the statement writes to the first table of
/// `table_references`, whose rowid is in `rowid_reg` and whose columns are in
/// the registers `columns` gives. The statement fails at the first check that
/// the row does not pass; a condition that is NULL fails too, as in
/// PostgreSQL.
pub(crate) fn emit_row_checks<'a>(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    checks: &[RowCheck],
    table_references: &TableReferences,
    rowid_reg: usize,
    columns: impl Iterator<Item = (&'a Column, usize)>,
) -> Result<()> {
    if checks.is_empty() {
        return Ok(());
    }
    let table = &table_references.joined_tables()[0];
    let btree = table
        .btree()
        .expect("row-level security checks rows of B-tree tables");
    with_columns_in_registers(
        program,
        resolver,
        rowid_reg,
        columns,
        table,
        |program, resolver, _| {
            for check in checks {
                let mut expr = check.condition.expr.clone();
                compute_scalar_selects_once(&mut expr, program, resolver)?;
                let result = program.alloc_register();
                translate_expr_no_constant_opt(
                    program,
                    Some(table_references),
                    &expr,
                    result,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                let passed = program.allocate_label();
                program.emit_insn(Insn::If {
                    reg: result,
                    target_pc: passed,
                    jump_if_null: false,
                });
                program.emit_insn(Insn::RowSecurityViolation {
                    denial: Box::new(PermissionDenied::policy(
                        Object::Table(btree.name.as_str().to_string()),
                        check.condition.policy.clone(),
                        check.using_condition,
                    )),
                });
                program.preassign_label_to_next_insn(passed);
            }
            Ok(())
        },
    )
}

/// Checks that the role may read the virtual table. A virtual table that
/// shows the database file would show the rows that row-level security
/// hides, so only a superuser may read it, like a PRAGMA.
pub(crate) fn check_virtual_table(table: &VirtualTable, resolver: &Resolver) -> Result<()> {
    let superuser_only = matches!(
        &table.vtab_type,
        VirtualTableType::Internal(internal) if internal.read().superuser_only()
    );
    if superuser_only && resolver.role_is_not_superuser {
        return Err(LimboError::PermissionDenied(Box::new(
            PermissionDenied::privilege(Action::Read, Object::Table(table.name.clone())),
        )));
    }
    Ok(())
}

/// Checks that the current role may open a BLOB handle on a row of `table`
/// of the root namespace, which reads and writes the row without a
/// statement, so without the conditions of policies.
pub(crate) fn check_blob_open(
    connection: &Arc<Connection>,
    table_name: &str,
    read_write: bool,
) -> Result<()> {
    let (command, action) = if read_write {
        (Command::Update, Action::Write)
    } else {
        (Command::Select, Action::Read)
    };
    let dialect = connection.dialect();
    let role = connection.current_role();
    let policy = connection.with_schema(MAIN_DB_ID, |schema| {
        policy_for(
            dialect.as_ref(),
            schema,
            &|other| dialect.role_has_privileges_of(schema, role, other),
            dialect.role_bypass_rls(schema, role),
            NamespaceId::ROOT,
            table_name,
            command,
        )
    });
    match policy {
        Policy::Allow => Ok(()),
        Policy::Apply(_) => Err(LimboError::PermissionDenied(Box::new(
            PermissionDenied::privilege(action, Object::Table(table_name.to_string())),
        ))),
    }
}

/// Which rows of table `table_name` of `namespace` the role may access for
/// `command`. Inside a view, the view's owner reads the table, as for
/// privileges. Whether the table has row-level security is a question for
/// the table's own database, so a table of an attached database with
/// row-level security is limited too. The roles are those of the main
/// database, which the role was set from.
fn policy(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    command: Command,
) -> Policy {
    let dialect = resolver.catalog.dialect.as_ref();
    let is_superuser = |role| dialect.role_is_superuser(resolver.schema(), role);
    // A statement the engine compiles as the superuser stays unlimited
    // inside a view.
    let role = if is_superuser(resolver.row_security_role) {
        resolver.row_security_role
    } else {
        roles::table_reader(resolver, resolver.row_security_role)
    };
    let main_schema = resolver.schema();
    let bypass_rls = dialect.role_bypass_rls(main_schema, role);
    let has_privileges_of = |other| dialect.role_has_privileges_of(main_schema, role, other);
    resolver.with_schema(namespace.database_id, |schema| {
        policy_for(
            dialect,
            schema,
            &has_privileges_of,
            bypass_rls,
            namespace.id,
            table_name,
            command,
        )
    })
}

/// Whether row-level security limits the rows of table `table_name` of
/// `namespace` in `schema` that a role may access for `command`, and the
/// policies that then decide. `has_privileges_of` says whether the role has
/// the privileges of another role. As in PostgreSQL, row-level security does
/// not limit a role that bypasses it, such as a superuser, or a role with
/// the privileges of the table's owner, and a policy applies to the roles
/// with the privileges of its roles. What the role bypasses and whose
/// privileges it has come from the main database, which the role was set
/// from, and `schema` may be another one.
fn policy_for(
    dialect: &dyn Dialect,
    schema: &Schema,
    has_privileges_of: &dyn Fn(RoleId) -> bool,
    bypass_rls: bool,
    namespace: NamespaceId,
    table_name: &str,
    command: Command,
) -> Policy {
    let table_name = schema.ident_rules().key(table_name);
    if bypass_rls
        || !dialect.table_rls_enabled(schema, namespace, &table_name)
        || dialect
            .relation_owner(schema, namespace, &table_name)
            .is_some_and(has_privileges_of)
    {
        return Policy::Allow;
    }
    // As in PostgreSQL, row-level security does not apply to TRUNCATE.
    if command == Command::Truncate {
        return Policy::Allow;
    }
    Policy::Apply(
        dialect
            .row_security_policies(schema, namespace, &table_name)
            .iter()
            .filter(|policy| policy.applies_to(command, has_privileges_of))
            .cloned()
            .collect(),
    )
}

/// A condition of a table's policies that rows must pass.
#[derive(Debug, Clone)]
struct Condition {
    expr: ast::Expr,
    /// The restrictive policy that the condition comes from, which an error
    /// names. The permissive policies are checked together, without a name.
    policy: Option<String>,
}

/// The conditions that `policies`, the policies of one command that apply
/// to a role, put on rows, as PostgreSQL builds them: the conditions of the
/// permissive policies combined with OR, and the condition of each
/// restrictive policy, in the order of the policies' names, so that a row
/// that fails several restrictive policies names the same one in its error.
/// Without a permissive policy that has a condition, no row passes.
/// `condition_of` gives a policy's condition, if it has one.
fn conditions_of(
    policies: &[RowPolicy],
    condition_of: fn(&RowPolicy) -> Option<&ast::Expr>,
) -> Vec<Condition> {
    let permissive = policies
        .iter()
        .filter(|policy| policy.permissive)
        .filter_map(condition_of)
        .cloned()
        .reduce(|any, expr| combine(Some(any), ast::Operator::Or, expr));
    let Some(permissive) = permissive else {
        return vec![Condition {
            expr: no_rows(),
            policy: None,
        }];
    };
    let mut restrictive: Vec<&RowPolicy> = policies
        .iter()
        .filter(|policy| !policy.permissive)
        .collect();
    restrictive.sort_by(|left, right| left.name.cmp(&right.name));
    let restrictive = restrictive.into_iter().filter_map(|policy| {
        condition_of(policy).map(|expr| Condition {
            expr: expr.clone(),
            policy: Some(policy.name.clone()),
        })
    });
    std::iter::once(Condition {
        expr: permissive,
        policy: None,
    })
    .chain(restrictive)
    .collect()
}

/// Which existing rows a policy lets a role access.
fn using_condition(policy: &RowPolicy) -> Option<&ast::Expr> {
    policy.using_expr.as_ref()
}

/// Which new rows a policy lets a role write: its WITH CHECK condition, or
/// its USING condition when it has none.
fn with_check_condition(policy: &RowPolicy) -> Option<&ast::Expr> {
    policy.check_expr.as_ref().or(policy.using_expr.as_ref())
}

fn combine(left: Option<ast::Expr>, operator: ast::Operator, right: ast::Expr) -> ast::Expr {
    match left {
        None => right,
        Some(left) => ast::Expr::Binary(
            Box::new(parenthesized(left)),
            operator,
            Box::new(parenthesized(right)),
        ),
    }
}

/// Binds a policy condition to `table`, the table it protects. The condition
/// sees only that table, whatever the statement around it has in scope. As
/// in PostgreSQL, which keeps the objects that a policy names, the condition
/// needs no USAGE on the namespaces of those objects.
fn bind_policy_expr(
    expr: &ast::Expr,
    table: &JoinedTable,
    resolver: &Resolver,
) -> Result<ast::Expr> {
    let mut expr = expr.clone();
    resolver.catalog.without_usage_checks(|| {
        let mut typed_selects = Vec::new();
        bind_scalar_selects(&mut expr, table, resolver, &mut typed_selects)?;
        bind_self_reference(
            &mut expr,
            &table.table,
            table.internal_id,
            table.namespace,
            SelfReference::RowSecurityPolicy,
            resolver,
        )?;
        put_back_scalar_selects(&mut expr, typed_selects, 0)
    })?;
    Ok(expr)
}

/// Binds the value of each `(SELECT value)` of `expr`, a part of a policy
/// condition of `table`, as the one column of a query. A value that reads a
/// column of the row takes the place of its subquery, because it is computed
/// for every row.
///
/// In a dialect that types, the typer of the expression around a subquery
/// must know the type of the subquery, and it reads no subquery. So an
/// [ast::Typed::ExecParam] of the type of the value stands in for the
/// subquery while the expression around it is bound. Its register is the
/// position of the subquery in `typed_selects`.
/// [put_back_scalar_selects] puts the subquery back.
fn bind_scalar_selects(
    expr: &mut ast::Expr,
    table: &JoinedTable,
    resolver: &Resolver,
    typed_selects: &mut Vec<ast::Expr>,
) -> Result<()> {
    walk_expr_mut(expr, &mut |node| {
        let ast::Expr::Subquery(select) = node else {
            return Ok(WalkControl::Continue);
        };
        let value = single_value_of_mut(select).expect("CREATE POLICY stores only scalar SELECTs");
        let first_nested = typed_selects.len();
        bind_scalar_selects(value, table, resolver, typed_selects)?;
        let value_type = bind_policy_subquery_value(
            value,
            &table.table,
            table.internal_id,
            table.namespace,
            resolver,
        )?;
        if reads_a_column(value)? {
            // The stand-ins in the value stay until the expression around
            // the value is bound.
            *node = parenthesized(value.clone());
            return Ok(WalkControl::SkipChildren);
        }
        let nested = typed_selects.split_off(first_nested);
        put_back_scalar_selects(value, nested, first_nested)?;
        if let Some(value_type) = value_type {
            let stand_in = ast::Expr::Typed(Box::new(ast::Typed::ExecParam {
                register: typed_selects.len(),
                ty: value_type.ty,
                collation: value_type.collation,
            }));
            typed_selects.push(std::mem::replace(node, stand_in));
        }
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// Puts each subquery of `typed_selects` back in the place of its stand-in
/// in `expr`, which is bound now (see [bind_scalar_selects]). The stand-in
/// of the subquery at position `i` has the register `first + i`. The typer
/// can copy an operand, so a subquery can have more than one stand-in.
fn put_back_scalar_selects(
    expr: &mut ast::Expr,
    typed_selects: Vec<ast::Expr>,
    first: usize,
) -> Result<()> {
    if typed_selects.is_empty() {
        return Ok(());
    }
    walk_expr_mut(expr, &mut |node| {
        let ast::Expr::Typed(typed) = node else {
            return Ok(WalkControl::Continue);
        };
        let ast::Typed::ExecParam { register, .. } = &**typed else {
            return Ok(WalkControl::Continue);
        };
        let select = register
            .checked_sub(first)
            .and_then(|position| typed_selects.get(position))
            .expect("a bound policy condition has no register of the statement");
        *node = select.clone();
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// Replaces each `(SELECT <expr>)` of a policy condition by the register that
/// holds its value, computed once when the statement starts, as PostgreSQL
/// computes such a subquery once per query. A function in `<expr>` is then
/// called once instead of for every row. A `<expr>` that reads a column of the row is
/// computed for every row, as in PostgreSQL.
fn compute_scalar_selects_once(
    expr: &mut ast::Expr,
    program: &mut ProgramBuilder,
    resolver: &Resolver,
) -> Result<()> {
    walk_expr_mut(expr, &mut |expr| {
        let ast::Expr::Subquery(select) = expr else {
            return Ok(WalkControl::Continue);
        };
        let value = single_value_of_mut(select).expect("bound policy scalar SELECT");
        compute_scalar_selects_once(value, program, resolver)?;
        let value_type = resolver.typing.bound_value_type(value, None, || None)?;
        let register = program.alloc_register();
        resolver.catalog.without_usage_checks(|| {
            program.emit_once_per_statement(|program| {
                super::expr::translate_expr(program, None, value, register, resolver)
            })
        })?;
        // In a dialect that types, the condition reads the register as a
        // typed node, which keeps the type of the value.
        *expr = match value_type {
            Some(value_type) => ast::Expr::Typed(Box::new(ast::Typed::ExecParam {
                register,
                ty: value_type.ty,
                collation: value_type.collation,
            })),
            None => ast::Expr::Register { register },
        };
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

fn reads_a_column(expr: &ast::Expr) -> Result<bool> {
    let mut reads_column = false;
    walk_expr(expr, &mut |expr| {
        if matches!(
            expr,
            ast::Expr::Id(_)
                | ast::Expr::Qualified(..)
                | ast::Expr::DoublyQualified(..)
                | ast::Expr::Column { .. }
                | ast::Expr::RowId { .. }
        ) {
            reads_column = true;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(reads_column)
}

/// The columns of the table `internal_id` that the bound `expr` reads.
fn columns_of_table(expr: &ast::Expr, internal_id: ast::TableInternalId) -> Result<Vec<usize>> {
    let mut columns = Vec::new();
    walk_expr(expr, &mut |expr| {
        if let ast::Expr::Column { table, column, .. } = expr {
            if *table == internal_id {
                columns.push(*column);
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(columns)
}

/// A condition that no row passes: a boolean false, as PostgreSQL's
/// add_security_quals adds when no permissive policy applies.
fn no_rows() -> ast::Expr {
    ast::Expr::Literal(ast::Literal::False)
}

/// ALTER TABLE ... ENABLE ROW LEVEL SECURITY, or DISABLE when `enabled` is
/// false. The dialect records it with the table, so it follows the table
/// when the table is renamed and goes away when the table is dropped.
/// [`crate::translate::roles::check_statement_privileges`] lets the table's
/// owner and superusers run it.
pub(crate) fn translate_set_row_security(
    qualified_name: &ast::QualifiedName,
    enabled: bool,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let (namespace, table) = row_security_table(qualified_name, resolver)?;
    translate_access_statement(
        &AccessStatement::SetRowSecurity {
            namespace: namespace.id,
            name: &table.name.key(),
            enabled,
        },
        resolver,
        program,
        connection,
    )
}

/// CREATE POLICY. The dialect stores the policy with the table, so it
/// follows the table when the table is renamed and goes away when the table
/// is dropped.
///
/// The conditions may refer to the columns of the table, written as `column`
/// or `table.column`, call scalar functions, and use `(SELECT <expr>)`
/// without FROM, which Supabase recommends for function calls because
/// PostgreSQL computes it once per query. The conditions are stored with
/// unqualified column names.
/// [`crate::translate::roles::check_statement_privileges`] lets the table's
/// owner and superusers run it.
pub(super) fn translate_create_policy(
    policy: &ast::CreatePolicy,
    input: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let (namespace, table) = row_security_table(&policy.tbl_name, resolver)?;
    if policy.check_expr.is_some()
        && matches!(
            policy.command,
            ast::PolicyCommand::Select | ast::PolicyCommand::Delete
        )
    {
        // FIXME(pg-engine-errors): 42601 by the default rule; a typed Refusal replaces it.
        bail_parse_error!("WITH CHECK cannot be applied to SELECT or DELETE");
    }
    if policy.using_expr.is_some() && policy.command == ast::PolicyCommand::Insert {
        // FIXME(pg-engine-errors): 42601 by the default rule; a typed Refusal replaces it.
        bail_parse_error!("only WITH CHECK expression allowed for INSERT");
    }
    // The policy name is kept as the parser gives it, as in PostgreSQL,
    // where a quoted name keeps its case, so "Own" and own are two policies.
    let mut stored = policy.clone();
    for expr in [&mut stored.using_expr, &mut stored.check_expr]
        .into_iter()
        .flatten()
    {
        prepare_policy_expr(expr, namespace, &table, resolver)?;
    }
    // PostgreSQL analyzes a policy condition when CREATE POLICY runs, so an
    // error in the condition, such as a function that does not exist, is
    // an error of CREATE POLICY. The analysis also chooses the function of
    // each call, and the stored text of a condition keeps that choice.
    resolver.typing.keep_written_calls();
    let self_table = Table::BTree(table.clone());
    for expr in [&stored.using_expr, &stored.check_expr]
        .into_iter()
        .flatten()
    {
        let mut expr = expr.clone();
        replace_scalar_selects(&mut expr);
        bind_self_reference(
            &mut expr,
            &self_table,
            TableInternalId::SELF_TABLE,
            namespace,
            SelfReference::RowSecurityPolicy,
            resolver,
        )?;
    }
    // A later statement reads the text of a condition with its own search
    // path, so the text names each function of a user with its schema. The
    // dialect writes the text of the conditions when it parses a statement.
    if let Cow::Owned(statement) = statement_with_call_schemas(input, resolver)? {
        let (Some(ast::Cmd::Stmt(ast::Stmt::CreatePolicy(named))), _) =
            resolver.catalog.dialect.parse(&statement)?
        else {
            unreachable!("a CREATE POLICY statement with a schema before a name is one");
        };
        stored.using_sql = named.using_sql;
        stored.check_sql = named.check_sql;
    }
    translate_access_statement(
        &AccessStatement::CreatePolicy {
            namespace: namespace.id,
            name: &table.name.key(),
            policy: &stored,
        },
        resolver,
        program,
        connection,
    )
}

/// DROP POLICY. With IF EXISTS, a missing table or policy is not an error,
/// as in PostgreSQL.
pub(crate) fn translate_drop_policy(
    policy_name: &ast::Name,
    tbl_name: &ast::QualifiedName,
    if_exists: bool,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let table_exists = resolver
        .resolve_existing_table(tbl_name)
        .is_ok_and(|namespace| {
            resolver.with_schema(namespace.database_id, |schema| {
                schema
                    .get_table(namespace.id, tbl_name.name.as_str())
                    .is_some()
            })
        });
    if if_exists && !table_exists {
        return Ok(());
    }
    let (namespace, table) = row_security_table(tbl_name, resolver)?;
    translate_access_statement(
        &AccessStatement::DropPolicy {
            namespace: namespace.id,
            name: &table.name.key(),
            policy_name: policy_name.as_str(),
            if_exists,
        },
        resolver,
        program,
        connection,
    )
}

/// Policies refer to the columns of their table by name, so a column that a
/// policy uses cannot be renamed, dropped or redefined.
pub(crate) fn reject_change_of_policy_column(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    column_name: &str,
) -> Result<()> {
    if namespace.database_id != MAIN_DB_ID {
        return Ok(());
    }
    let table_name = normalize_ident(resolver.schema().ident_rules(), table_name);
    let column_name = normalize_ident(resolver.schema().ident_rules(), column_name);
    let schema = resolver.schema();
    let Some(table) = schema.get_btree_table(namespace.id, &table_name) else {
        return Ok(());
    };
    let Some((column, _)) = table.get_column(&column_name) else {
        return Ok(());
    };
    let table = Table::BTree(table);
    let dialect = &resolver.catalog.dialect;
    for policy in dialect.row_security_policies(schema, namespace.id, &table_name) {
        for expr in [&policy.using_expr, &policy.check_expr]
            .into_iter()
            .flatten()
        {
            let mut expr = expr.clone();
            replace_scalar_selects(&mut expr);
            bind_self_reference(
                &mut expr,
                &table,
                TableInternalId::SELF_TABLE,
                namespace,
                SelfReference::RowSecurityPolicy,
                resolver,
            )?;
            if single_table_column_usage(&expr).is_some_and(|(_, columns)| columns.get(column)) {
                // FIXME(pg-engine-errors): 2BP01 from this text; a typed Refusal replaces it.
                bail_parse_error!(
                    "cannot change column \"{column_name}\" of table \"{table_name}\" because policy \"{}\" uses it",
                    policy.name
                );
            }
        }
    }
    Ok(())
}

/// The table of the main database that row-level security statements name.
/// Views, materialized views and the engine's own tables cannot have
/// row-level security.
fn row_security_table(
    qualified_name: &ast::QualifiedName,
    resolver: &Resolver,
) -> Result<(NamespaceRef, Arc<BTreeTable>)> {
    let namespace = resolver.resolve_existing_table(qualified_name)?;
    let table_name = normalize_ident(
        resolver.schema().ident_rules(),
        qualified_name.name.as_str(),
    );
    if namespace.database_id != MAIN_DB_ID {
        bail_parse_error!("row-level security is only supported for tables in the main database");
    }
    let schema = resolver.schema();
    let is_view = schema.get_view(namespace.id, &table_name).is_some()
        || schema
            .get_materialized_view(namespace.id, &table_name)
            .is_some();
    if is_view {
        // FIXME(pg-engine-errors): 42809 from this text; a typed Refusal replaces it.
        bail_parse_error!("\"{table_name}\" is not a table");
    }
    match schema.get_btree_table(namespace.id, &table_name) {
        Some(table) => Ok((namespace, table)),
        None if schema.get_table(namespace.id, &table_name).is_some() => {
            // FIXME(pg-engine-errors): 42809 from this text; a typed Refusal replaces it.
            bail_parse_error!("\"{table_name}\" is not a table")
        }
        // FIXME(pg-engine-errors): 42P01 from this text; a typed Refusal replaces it.
        None => bail_parse_error!(
            "relation \"{}\" does not exist",
            crate::util::table_name_for_error(qualified_name)
        ),
    }
}

/// Has the dialect's catalog store what `statement` changes, in a write
/// transaction that bumps the schema cookie so that other connections load
/// what it stored.
pub(crate) fn translate_access_statement(
    statement: &AccessStatement<'_>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    program.begin_write_on_database(MAIN_DB_ID, resolver)?;
    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    resolver
        .catalog
        .dialect
        .catalog()
        .emit_access(program, &cmd_context, statement)?;
    emit_schema_cookie(resolver, program);
    Ok(())
}

/// Checks a policy condition of `table` of `namespace` and puts it in the
/// form it is stored in: columns lose their schema and table names, so the
/// condition still holds after the table is renamed, and are quoted, so a
/// column named like a keyword, such as `true`, is still read as the column.
/// `(SELECT <expr>)` without FROM stays, because it is computed once per
/// statement.
fn prepare_policy_expr(
    expr: &mut ast::Expr,
    namespace: NamespaceRef,
    table: &BTreeTable,
    resolver: &Resolver,
) -> Result<()> {
    let table_name = table.name.key();
    walk_expr_mut(expr, &mut |expr: &mut ast::Expr| {
        match expr {
            ast::Expr::Subquery(select) => {
                let Some(value) = single_value_of_mut(select) else {
                    // FIXME(pg-engine-errors): 0A000 from this text;
                    // NotSupported or a Refusal replaces it.
                    bail_parse_error!("subqueries in policies are not supported")
                };
                prepare_policy_expr(value, namespace, table, resolver)?;
                return Ok(WalkControl::SkipChildren);
            }
            ast::Expr::Exists(_) | ast::Expr::InSelect { .. } => {
                // FIXME(pg-engine-errors): 0A000 from this text;
                // NotSupported or a Refusal replaces it.
                bail_parse_error!("subqueries in policies are not supported")
            }
            ast::Expr::Qualified(qualifier, name) => {
                if !crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    qualifier.as_str(),
                    &table_name,
                ) {
                    bail_parse_error!(
                        "a policy of table \"{table_name}\" can only refer to the columns of that table"
                    );
                }
                *expr = policy_column(name, table)?;
            }
            ast::Expr::DoublyQualified(schema, qualifier, name) => {
                if resolver.namespace_named(&normalize_ident(
                    resolver.schema().ident_rules(),
                    schema.as_str(),
                )) != Some(namespace)
                    || !crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        qualifier.as_str(),
                        &table_name,
                    )
                {
                    bail_parse_error!(
                        "a policy of table \"{table_name}\" can only refer to the columns of that table"
                    );
                }
                *expr = policy_column(name, table)?;
            }
            ast::Expr::Id(name) => {
                *expr = policy_column(name, table)?;
            }
            ast::Expr::Parameter(_) => {
                // FIXME(pg-engine-errors): 42P02 from this text; a typed Refusal replaces it.
                bail_parse_error!("there is no parameter $1")
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Column `name` of `table` as a policy stores it: unqualified and quoted.
fn policy_column(name: &ast::Name, table: &BTreeTable) -> Result<ast::Expr> {
    let Some((_, column)) = table.get_column(name.as_str()) else {
        // FIXME(pg-engine-errors): 42703 from this text; a typed Refusal replaces it.
        bail_parse_error!("column \"{}\" does not exist", name.as_str());
    };
    if column.is_virtual_generated() {
        bail_parse_error!("policies cannot use generated column \"{}\"", name.as_str());
    }
    Ok(ast::Expr::Id(ast::Name::from_string(format!(
        "\"{}\"",
        name.as_str().replace('"', "\"\"")
    ))))
}

/// Replaces each `(SELECT <expr>)` without FROM or any other clause by
/// `(<expr>)`.
fn replace_scalar_selects(expr: &mut ast::Expr) {
    walk_expr_mut(expr, &mut |expr: &mut ast::Expr| {
        if let ast::Expr::Subquery(select) = expr {
            if let Some(value) = single_value_of(select) {
                *expr = parenthesized(value.clone());
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("the walk never fails");
}

fn parenthesized(expr: ast::Expr) -> ast::Expr {
    ast::Expr::Parenthesized(vec![Box::new(expr)])
}

/// The expression of `SELECT <expr>` without FROM or any other clause.
fn single_value_of(select: &ast::Select) -> Option<&ast::Expr> {
    if select.with.is_some()
        || !select.body.compounds.is_empty()
        || !select.order_by.is_empty()
        || select.limit.is_some()
    {
        return None;
    }
    match &select.body.select {
        ast::OneSelect::Select {
            distinctness: None,
            columns,
            from: None,
            where_clause: None,
            group_by: None,
            window_clause,
        } if window_clause.is_empty() => match columns.as_slice() {
            [ast::ResultColumn::Expr(expr, _)] => Some(expr),
            _ => None,
        },
        _ => None,
    }
}

/// [`single_value_of`], to change the expression.
fn single_value_of_mut(select: &mut ast::Select) -> Option<&mut ast::Expr> {
    single_value_of(select)?;
    match &mut select.body.select {
        ast::OneSelect::Select { columns, .. } => match columns.as_mut_slice() {
            [ast::ResultColumn::Expr(expr, _)] => Some(expr),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::ast;
    use rustc_hash::FxHashMap;

    use super::{
        conditions_of, policy, using_condition, with_check_condition, Command, Condition, Policy,
    };
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::dialect::Dialect;
    use crate::namespace::{NamespaceId, NamespaceRef};
    use crate::schema::Schema;
    use crate::security::policy::RowPolicy;
    use crate::security::roles::RoleId;
    use crate::translate::emitter::{DoubleQuotedDml, Resolver};
    use crate::{DatabaseCatalog, Qualifiers, RwLock, SymbolTable};

    /// A dialect in which every table of a schema with dialect schema state
    /// has row-level security, and table `documents` has a policy that lets
    /// every role access every row. It cannot parse SQL.
    struct RowSecurityInSchemasWithState;

    static ACCESS_EVERY_ROW: std::sync::LazyLock<Vec<RowPolicy>> = std::sync::LazyLock::new(|| {
        vec![RowPolicy {
            name: "everything".to_string(),
            permissive: true,
            command: ast::PolicyCommand::All,
            roles: vec![RoleId::PUBLIC],
            using_expr: Some(ast::Expr::Literal(ast::Literal::True)),
            check_expr: Some(ast::Expr::Literal(ast::Literal::True)),
        }]
    });

    #[turso_macros::delegate(to = DialectThatCannotParse)]
    impl Dialect for RowSecurityInSchemasWithState {
        fn name(&self) -> &'static str {
            "row-security-in-schemas-with-state"
        }

        fn table_rls_enabled(&self, schema: &Schema, _namespace: NamespaceId, _name: &str) -> bool {
            schema.dialect_schema.is_some()
        }

        fn row_security_policies<'a>(
            &self,
            _schema: &'a Schema,
            _namespace: NamespaceId,
            name: &str,
        ) -> &'a [RowPolicy] {
            if name == "documents" {
                &ACCESS_EVERY_ROW
            } else {
                &[]
            }
        }
    }

    /// The permissive policies' conditions are one condition, combined with
    /// OR, and each restrictive policy's condition is one more, named after
    /// the policy, as in PostgreSQL.
    #[test]
    fn conditions_combine_permissive_policies_and_keep_restrictive_ones_apart() {
        let policies = [
            row_policy("a", true, Some(equals("a", 1)), None),
            row_policy("b", true, Some(equals("b", 1)), Some(equals("b", 2))),
            row_policy("r", false, Some(equals("r", 1)), None),
        ];

        assert_eq!(
            texts(&conditions_of(&policies, using_condition)),
            vec![
                (None, "(a = 1) OR (b = 1)".to_string()),
                (Some("r".to_string()), "r = 1".to_string()),
            ]
        );
        assert_eq!(
            texts(&conditions_of(&policies, with_check_condition)),
            vec![
                (None, "(a = 1) OR (b = 2)".to_string()),
                (Some("r".to_string()), "r = 1".to_string()),
            ]
        );
    }

    /// Without a permissive policy that has the condition, no row passes,
    /// whatever the restrictive policies say.
    #[test]
    fn conditions_without_a_permissive_policy_pass_no_row() {
        let policies = [
            row_policy("insert_only", true, None, Some(equals("a", 1))),
            row_policy("r", false, Some(equals("r", 1)), None),
        ];

        assert_eq!(
            texts(&conditions_of(&policies, using_condition)),
            vec![(None, "FALSE".to_string())]
        );
        assert_eq!(
            texts(&conditions_of(&[], with_check_condition)),
            vec![(None, "FALSE".to_string())]
        );
    }

    fn row_policy(
        name: &str,
        permissive: bool,
        using_expr: Option<ast::Expr>,
        check_expr: Option<ast::Expr>,
    ) -> RowPolicy {
        RowPolicy {
            name: name.to_string(),
            permissive,
            command: ast::PolicyCommand::All,
            roles: vec![RoleId::PUBLIC],
            using_expr,
            check_expr,
        }
    }

    /// `<column> = <value>`
    fn equals(column: &str, value: i64) -> ast::Expr {
        ast::Expr::Binary(
            Box::new(ast::Expr::Id(ast::Name::exact(column.to_string()))),
            ast::Operator::Equals,
            Box::new(ast::Expr::Literal(ast::Literal::Numeric(value.to_string()))),
        )
    }

    fn texts(conditions: &[Condition]) -> Vec<(Option<String>, String)> {
        conditions
            .iter()
            .map(|condition| (condition.policy.clone(), condition.expr.to_string()))
            .collect()
    }

    /// Foreign-key actions see every row, as in PostgreSQL, so a cascading
    /// delete also removes the rows that row-level security hides.
    #[test]
    fn row_security_limits_nothing_compiled_as_superuser() {
        let (main, alice) = main_schema_with_role_alice();
        with_resolver(&main, FxHashMap::default(), alice, |resolver| {
            let root = NamespaceRef::root_of(crate::MAIN_DB_ID);

            let inside = resolver
                .as_superuser(|resolver| policy(resolver, root, "documents", Command::Delete));

            assert_eq!(inside, Policy::Allow);
            assert_eq!(
                policy(resolver, root, "documents", Command::Delete),
                Policy::Apply(ACCESS_EVERY_ROW.clone())
            );
        });
    }

    /// Whether a table of an attached database has row-level security is a
    /// question for the attached database, not for the main database.
    #[test]
    fn table_of_an_attached_database_with_row_security_denies_a_role() {
        let (mut main, alice) = main_schema_with_role_alice();
        main.dialect_schema = None;
        let mut attached = Schema::default();
        attached.dialect_schema = Some(Arc::new(()));
        let attached_database_id = 2;
        let mut database_schemas = FxHashMap::default();
        database_schemas.insert(attached_database_id, Arc::new(attached));

        let policy = with_resolver(&main, database_schemas, alice, |resolver| {
            policy(
                resolver,
                NamespaceRef::root_of(attached_database_id),
                "t",
                Command::Select,
            )
        });

        assert_eq!(policy, Policy::Apply(Vec::new()));
    }

    /// A main database whose tables have row-level security, and the role
    /// alice, who is not a superuser.
    fn main_schema_with_role_alice() -> (Schema, RoleId) {
        let alice = RoleId::from_stored(1);
        let mut main = Schema::default();
        main.dialect_schema = Some(Arc::new(()));
        (main, alice)
    }

    /// Calls `f` with a resolver that compiles statements for `role` under
    /// [`RowSecurityInSchemasWithState`].
    fn with_resolver<T>(
        main: &Schema,
        attached_schemas: FxHashMap<usize, Arc<Schema>>,
        role: RoleId,
        f: impl FnOnce(&mut Resolver) -> T,
    ) -> T {
        let database_schemas = RwLock::new(attached_schemas);
        let temp_database = RwLock::new(None);
        let attached_databases = RwLock::new(DatabaseCatalog::new());
        let qualifiers = Qualifiers::default();
        let syms = SymbolTable::new();
        let mut resolver = Resolver::new(
            main,
            &database_schemas,
            &temp_database,
            &attached_databases,
            &qualifiers,
            &syms,
            DoubleQuotedDml::Enabled,
            Arc::new(RowSecurityInSchemasWithState),
            None,
            role,
            crate::statement::StatementOrigin::InternalHelper,
        );
        f(&mut resolver)
    }
}
