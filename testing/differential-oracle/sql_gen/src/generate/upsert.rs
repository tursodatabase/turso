//! Upsert generation: the `ON CONFLICT` clause of an INSERT.

use crate::SqlGen;
use crate::ast::{BinOp, Expr, UpsertAction, UpsertClause};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::error::GenError;
use crate::generate::foreign_key::{
    generate_column_value, generate_plain_value, passes_type_check, with_checked_type,
};
use crate::generate::stmt::sqlite_may_keep_orphan;
use crate::generate::typed::stored_literal_table_key;
use crate::known_gap::KnownGap;
use crate::schema::{ColumnDef, Table};
use crate::trace::Origin;
use sql_gen_macros::trace_gen;

/// Generate an `ON CONFLICT` clause for an INSERT of the rows `values` into
/// `table` that sets `columns`. The conflict target is one of the table's
/// keys. Returns `None` when the table has no key. While the policy avoids
/// [`KnownGap::ReplaceOrUpsertSkipsCheckInSqlite`], the action is DO
/// NOTHING on a table where SQLite may keep an orphan that DO UPDATE writes.
/// While the policy avoids
/// [`KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite`], it returns
/// `None` instead of a DO UPDATE for two or more rows in a transaction.
/// While the policy avoids
/// [`KnownGap::RowidDoUpdateSkipsTypeCheckInBundledSqlite`], the action is DO
/// NOTHING on a rowid conflict of a STRICT table when a value can fail its
/// type check.
#[trace_gen(Origin::Upsert)]
pub(super) fn generate_upsert<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    columns: &[String],
    values: &[Vec<Expr>],
) -> Result<Option<UpsertClause>, GenError> {
    let policy = generator.policy();
    let config = &policy.insert_config;
    let keys = generator.schema().candidate_keys(table);
    let Some(target) = ctx.choose(&keys).cloned() else {
        return Ok(None);
    };
    let settable: Vec<ColumnDef> = table.columns.clone();
    if settable.is_empty() || ctx.gen_bool_with_prob(config.upsert_do_nothing_probability) {
        return Ok(Some(UpsertClause {
            target,
            action: UpsertAction::Nothing,
        }));
    }
    let gap = KnownGap::ReplaceOrUpsertSkipsCheckInSqlite;
    if policy.avoids(gap) && sqlite_may_keep_orphan(generator.schema(), table) {
        ctx.record_avoided_gap(gap);
        return Ok(Some(UpsertClause {
            target,
            action: UpsertAction::Nothing,
        }));
    }
    let gap = KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite;
    if policy.avoids(gap) && values.len() > 1 && ctx.transaction().is_open() {
        ctx.record_avoided_gap(gap);
        return Ok(None);
    }
    let gap = KnownGap::RowidDoUpdateSkipsTypeCheckInBundledSqlite;
    let targets_rowid = table
        .rowid_alias()
        .is_some_and(|rowid| target == [rowid.name.as_str()]);
    if policy.avoids(gap)
        && table.strict
        && targets_rowid
        && !rows_pass_type_checks(table, columns, values)
    {
        ctx.record_avoided_gap(gap);
        return Ok(Some(UpsertClause {
            target,
            action: UpsertAction::Nothing,
        }));
    }
    let picked = ctx.subsequence(&settable, 1..=config.upsert_max_set_clauses.max(1));
    // `excluded` holds values that passed the type checks of the columns.
    let mut sets = Vec::with_capacity(picked.len());
    for column in &picked {
        let value = if columns.contains(&column.name)
            && ctx.gen_bool_with_prob(config.upsert_excluded_probability)
        {
            Expr::column_ref(ctx, Some("excluded".to_string()), column.name.clone())
        } else {
            let lit = generate_column_value(generator, ctx, table, column);
            let lit = with_checked_type(ctx, policy, table, column, lit);
            ctx.remember_stored_literal(
                &stored_literal_table_key(generator.policy(), table),
                &column.name,
                &lit,
            );
            Expr::literal(ctx, lit)
        };
        sets.push((column.name.clone(), value));
    }
    let where_clause = if ctx.gen_bool_with_prob(config.upsert_where_probability) {
        generate_upsert_condition(generator, ctx, table)
    } else {
        None
    };
    Ok(Some(UpsertClause {
        target,
        action: UpsertAction::Update { sets, where_clause },
    }))
}

/// Whether every value of the rows `values`, written to `columns` of `table`,
/// always passes the type check of its column.
fn rows_pass_type_checks(table: &Table, columns: &[String], values: &[Vec<Expr>]) -> bool {
    values
        .iter()
        .flat_map(|row| columns.iter().zip(row))
        .all(|(name, value)| {
            let column = table
                .columns
                .iter()
                .find(|column| &column.name == name)
                .expect("an INSERT names only columns of its table");
            passes_type_check(table, column, value)
        })
}

/// A WHERE clause for `DO UPDATE`: a test of the existing row or of the
/// proposed row. The existing row is qualified with the table name, because
/// PostgreSQL finds an unqualified column ambiguous next to `excluded`.
fn generate_upsert_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> Option<Expr> {
    let filterable: Vec<ColumnDef> = table.filterable_columns().cloned().collect();
    let column = ctx.choose(&filterable)?.clone();
    let existing = Expr::column_ref(ctx, Some(table.name.clone()), column.name.clone());
    Some(match ctx.gen_range(3) {
        0 => Expr::is_null(ctx, existing, true),
        1 => {
            let policy = generator.policy();
            let table_key = stored_literal_table_key(policy, table);
            let lit = match ctx.choose_stored_literal(&table_key, &column.name) {
                Some(lit) => lit,
                None => generate_plain_value(ctx, policy, table, &column),
            };
            let lit = Expr::literal(ctx, lit);
            Expr::binary_op(ctx, existing, BinOp::Eq, lit)
        }
        _ => {
            let proposed = Expr::column_ref(ctx, Some("excluded".to_string()), column.name);
            let negated = ctx.gen_bool();
            Expr::is_null(ctx, proposed, negated)
        }
    })
}
