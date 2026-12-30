//! Finds an existing B-tree for the test `x IN (SELECT column FROM table)`.
//!
//! The test usually copies the rows of the subquery into a temporary index and searches `x` there.
//! If the table has an index that starts with the column, the test can search this index. If the
//! column is the rowid, the test can search the table. Then nothing is copied, and the subquery does
//! not run.
//!
//! SQLite does the same in sqlite3FindInIndex().

use crate::{
    ast::{self, SubqueryType},
    schema::{Index, Table},
    translate::{
        emitter::Resolver,
        expr::get_expr_affinity,
        expr_context::ExprContext,
        plan::{
            is_schema_table, Distinctness, NonFromClauseSubquery, Plan, QueryDestination,
            SelectPlan, TableReferences,
        },
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, ProgramBuilder},
    },
    Result,
};

/// The B-tree that the tests of `subquery` search, because it has all rows of `plan`. None if the
/// program must copy the rows. `tables` are the tables of the query that has the tests.
pub(in crate::translate) fn find_existing_btree(
    program: &ProgramBuilder,
    resolver: &Resolver,
    subquery: &NonFromClauseSubquery,
    plan: &Plan,
    tables: Option<&TableReferences>,
) -> Result<Option<CursorType>> {
    let SubqueryType::In {
        cursor_id,
        tests,
        scan: false,
        ..
    } = &subquery.query_type
    else {
        return Ok(None);
    };
    let can_search = program.in_rows_are_constant(*cursor_id)
        // An operator that a typer chose can compare in another way than the index of the table.
        && tests.is_empty()
        // The statement can change the table between two tests.
        && !program.flags.runs_again_after_write();
    if !can_search {
        return Ok(None);
    }
    // In MVCC mode, a search in an index of a table takes up to five times as long as a search in a
    // temporary index. For a few rows, it is still faster than the copy.
    let index_is_slow =
        program.is_mvcc_enabled() && tables.is_some_and(TableReferences::scans_a_table);
    Ok(existing_btree(plan, resolver)?
        .filter(|btree| !index_is_slow || matches!(btree, CursorType::BTreeTable(_))))
}

/// The index that starts with the columns of `plan`, or the table if `plan` reads only its rowid.
/// None if `plan` does not return all rows of one table, or if the values of the index are not equal
/// to the values that the test compares with.
fn existing_btree(plan: &Plan, resolver: &Resolver) -> Result<Option<CursorType>> {
    let Plan::Select(plan) = plan else {
        return Ok(None);
    };
    // Lists every field, so that a new clause of SELECT must be decided here.
    let SelectPlan {
        table_references,
        result_columns,
        query_destination,
        where_clause,
        group_by,
        aggregates,
        limit,
        offset,
        contains_constant_false_condition,
        distinctness,
        values,
        window,
        codegen_error,
        // The test does not depend on the order of the rows.
        order_by: _,
        join_order: _,
        // Only the clauses above can use these.
        non_from_clause_subqueries: _,
        simple_aggregate: _,
        bound_clauses: _,
        input_cardinality_hint: _,
        estimated_output_rows: _,
        estimated_cost: _,
    } = plan.as_ref();
    // DISTINCT ON returns only some of the rows. DISTINCT too: it can remove a value that is not
    // equal for the test, because it compares with the collation of the column.
    let returns_each_row = matches!(distinctness, Distinctness::NonDistinct)
        && where_clause.is_empty()
        && group_by.is_none()
        && aggregates.is_empty()
        && limit.is_none()
        && offset.is_none()
        && !contains_constant_false_condition
        && values.is_empty()
        && window.is_none()
        && codegen_error.is_none();
    let ([table], true) = (table_references.joined_tables(), returns_each_row) else {
        return Ok(None);
    };
    // In a database without pages, the schema table allows a scan, but not a search.
    if table.row_filter.is_some() || is_schema_table(&table.table) {
        return Ok(None);
    }
    let Table::BTree(btree) = &table.table else {
        return Ok(None);
    };
    let is_materialized_view = resolver.with_schema(table.namespace.database_id, |schema| {
        schema
            .get_materialized_view(table.namespace.id, btree.name.as_str())
            .is_some()
    });
    if is_materialized_view {
        return Ok(None);
    }

    let is_rowid = |expr: &ast::Expr| {
        matches!(
            expr,
            ast::Expr::RowId { .. }
                | ast::Expr::Column {
                    is_rowid_alias: true,
                    ..
                }
        )
    };
    if matches!(result_columns.as_slice(), [rowid] if is_rowid(&rowid.expr)) {
        return Ok(Some(CursorType::BTreeTable(btree.clone())));
    }
    let mut columns = Vec::with_capacity(result_columns.len());
    for result_column in result_columns {
        let ast::Expr::Column { column, .. } = &result_column.expr else {
            return Ok(None);
        };
        columns.push(*column);
    }

    let QueryDestination::EphemeralIndex {
        index: temporary_index,
        affinity_str: Some(affinities),
        ..
    } = query_destination
    else {
        unreachable!("an IN subquery writes its rows to a temporary index");
    };
    // The temporary index has the values after the conversion for the comparison. The index of the
    // table has the stored values.
    let context = ExprContext::new(Some(table_references), resolver);
    let conversion_changes_no_value =
        affinities
            .chars()
            .zip(result_columns)
            .all(|(comparison, result_column)| {
                let stored = get_expr_affinity(&result_column.expr, &context);
                match Affinity::from_char(comparison) {
                    Affinity::Blob | Affinity::None => true,
                    Affinity::Text => stored == Affinity::Text,
                    Affinity::Numeric | Affinity::Integer | Affinity::Real => stored.is_numeric(),
                }
            });
    if !conversion_changes_no_value {
        return Ok(None);
    }
    let starts_with_columns = |index: &Index| {
        index.columns.len() >= columns.len()
            && index
                .columns
                .iter()
                .zip(&columns)
                .zip(&temporary_index.columns)
                .all(|((key, column), temporary_key)| {
                    key.expr.is_none()
                        && key.pos_in_table == *column
                        && key.collation == temporary_key.collation
                })
    };
    Ok(resolver.with_schema(table.namespace.database_id, |schema| {
        schema
            .get_indices(table.namespace.id, btree.name.as_str())
            .find(|index| {
                index.where_clause.is_none()
                    && index.index_method.is_none()
                    && starts_with_columns(index)
            })
            .map(|index| CursorType::BTreeIndex(index.clone()))
    }))
}
