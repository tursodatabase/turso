use crate::alloc::{TursoFromIterator, TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::ast::{self, TableInternalId};
use crate::dialect::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, CatalogCmd,
    ChangeColumn, CmdContext, ConstraintIndexName, DropColumn, DropOfColumnReason, NewOwner,
    Refusal, RenameColumn, RenameTable, RewrittenTrigger, RewrittenView, StoredNames, TableChange,
    TempTriggerOfRenamedTable,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::ident::IdentRules;
use crate::schema::RelationKind;
use crate::sync::Arc;
use crate::translate::row_security;
use crate::translate::stored_names::statement_with_call_schemas;
use crate::types::StrictType;
use crate::{turso_assert, turso_assert_eq, turso_assert_ne};
use compact_str::CompactString;

use super::{
    index::emit_refill_index,
    planner::ROWID_STRS,
    schema::{self, validate_default_expr},
};
use crate::{
    schema::alter_table::{
        check_merged_name, check_name_of_new_column, check_renamed_name, find_from_item,
        is_error_after_rename, item_qualifier, names_column_merged_in_group, names_trigger_row,
        normalized_names, on_clause_names_renamed_table, order_by_term_looks_up_names,
        quote_fix_name, rename_identifiers, result_alias_item, rewrite_trigger_table_refs,
        rewrite_views_in_schemas, FoundFromItem, NewNameChecks, RenameFromItem, RenamedName,
        TableWithOldName, TablesWithOldName, TriggerRowColumns,
    },
    schema::{
        collect_column_dependencies_of_expr, BTreeTable, CheckConstraint, Column, ColumnLayout,
        ConstraintPlacement, ForeignKey, FromDefinitionFlags, Index, Table, UniqueSet,
        EXPR_INDEX_SENTINEL,
    },
    storage::pager::CreateBTreeFlags,
    translate::{
        emitter::{emit_check_constraints, gencol::compute_virtual_columns, Resolver},
        expr::{
            bind_generated_column, bind_self_reference, emit_stored_column,
            skip_parens_and_collate, translate_expr_no_constant_opt, unwrap_parens, walk_expr,
            walk_expr_mut, NoConstantOptReason, SelfReference, WalkControl,
        },
        expression_index::single_table_column_usage,
        fkeys::{emit_fk_restrict_halt, fk_constraint_info},
        foreign_key_check::emit_check_of_child,
        index::{check_index_key_column_type, check_typed_index_key},
        plan::{ColumnMask, ColumnUsedMask, JoinedTable, Operation, TableReferences},
        trigger::create_trigger_to_sql,
    },
    util::{
        normalize_ident, parse_negated_numeric_literal, parse_numeric_literal,
        PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX,
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, DmlColumnContext, ProgramBuilder},
        insn::{
            to_u32, AddConstraintData, Cookie, DropColumnData, Insn, RegisterOrLiteral,
            SetColumnData,
        },
    },
    vtab::VirtualTable,
    LimboError, Numeric, Result, Value, ValueRef,
};
use either::Either;
use rustc_hash::FxHashSet as HashSet;

fn validate(
    alter_table: &ast::AlterTableBody,
    table_name: &str,
    supports_namespaces: bool,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    // Only the engine's own statements, which run nested, may alter a system
    // table, as a frontend does to add a column to its catalog table.
    if !connection.is_nested_stmt()
        && !connection.is_mvcc_bootstrap_connection()
        && crate::schema::is_system_table(table_name)
    {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    if let ast::AlterTableBody::RenameTo(new_table_name) = alter_table {
        let normalized_new_name =
            normalize_ident(connection.ident_rules(), new_table_name.as_str());
        if crate::namespace::is_reserved_object_name(supports_namespaces, &normalized_new_name) {
            return Err(connection.dialect().refusal_error(
                crate::dialect::Refusal::ReservedObjectName {
                    name: &new_table_name.to_string(),
                },
            ));
        }
    }

    Ok(())
}

#[derive(Clone)]
struct SchemaTriggerEntry {
    namespace: NamespaceRef,
    trigger: Arc<crate::schema::Trigger>,
}

pub(super) fn database_uses_mvcc(connection: &Arc<crate::Connection>, database_id: usize) -> bool {
    connection.mv_store_for_db(database_id).is_some()
}

fn collect_triggers_for_alter_target(
    resolver: &Resolver,
    target: NamespaceRef,
) -> Vec<SchemaTriggerEntry> {
    let mut namespaces = vec![target];
    if target.database_id != crate::TEMP_DB_ID {
        namespaces.push(NamespaceRef::root_of(crate::TEMP_DB_ID));
    }

    let mut triggers = Vec::new();
    for namespace in namespaces {
        let schema_triggers = resolver.with_schema(namespace.database_id, |schema| {
            schema.triggers(namespace.id).cloned().collect::<Vec<_>>()
        });
        triggers.extend(
            schema_triggers
                .into_iter()
                .map(|trigger| SchemaTriggerEntry { namespace, trigger }),
        );
    }
    triggers
}

/// Whether ALTER TABLE ADD COLUMN leaves `default` out of the rows that the
/// table has. Such a row does not store the column, and a statement that
/// reads the column computes the default. For any other default, ADD COLUMN
/// needs an empty table or writes the value into each row, so every row
/// stores the column.
pub(super) fn add_column_leaves_default_unstored(default: &ast::Expr) -> bool {
    is_strict_constant_default(default) && !default_requires_empty_table(default)
}

/// Check if an expression is a valid "constant" default for ALTER TABLE ADD COLUMN.
/// SQLite is very strict here - it only allows:
/// - Literals (numbers, strings, blobs, NULL, CURRENT_TIME/DATE/TIMESTAMP)
/// - Bare identifiers (treated as string literals, e.g., `DEFAULT hello` → "hello")
/// - Signed literals (+5, -5, +NULL, -NULL)
/// - Parenthesized versions of the above
///
/// It does NOT allow:
/// - Binary operations like (5 + 3)
/// - Function calls like COALESCE(NULL, 5)
/// - Comparisons, CASE expressions, CAST, etc.
///
/// Note: CURRENT_TIME/DATE/TIMESTAMP are allowed here but will be rejected at
/// runtime if the table has existing rows (see `default_requires_empty_table`).
fn is_strict_constant_default(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Literal(_) => true,
        // Bare identifiers are treated as string literals in DEFAULT clause
        ast::Expr::Id(_) => true,
        ast::Expr::Unary(ast::UnaryOperator::Positive | ast::UnaryOperator::Negative, inner) => {
            // Only allow unary +/- on literals
            matches!(inner.as_ref(), ast::Expr::Literal(_))
        }
        ast::Expr::Parenthesized(exprs) => {
            // Parenthesized expression with a single inner expression
            exprs.len() == 1 && is_strict_constant_default(&exprs[0])
        }
        _ => false,
    }
}

/// Check if a default expression requires the table to be empty (non-deterministic defaults).
/// CURRENT_TIME, CURRENT_DATE, CURRENT_TIMESTAMP and a keyword of the dialect cannot be
/// used to backfill existing rows.
fn default_requires_empty_table(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Literal(literal) => literal.varies_between_statements(),
        ast::Expr::Parenthesized(exprs) => {
            exprs.len() == 1 && default_requires_empty_table(&exprs[0])
        }
        _ => false,
    }
}

pub fn literal_default_value(literal: &ast::Literal) -> Result<Value> {
    match literal {
        ast::Literal::Numeric(val) => parse_numeric_literal(val),
        ast::Literal::String(s) => Ok(Value::from_text(crate::translate::expr::sanitize_string(s))),
        ast::Literal::Blob(s) => Ok(Value::Blob(ast::blob_literal_bytes(s).try_collect()?)),
        ast::Literal::Null => Ok(Value::Null),
        ast::Literal::True(_) => Ok(Value::from_i64(1)),
        ast::Literal::False(_) => Ok(Value::from_i64(0)),
        ast::Literal::CurrentDate => Ok(Value::from_text("CURRENT_DATE")),
        ast::Literal::CurrentTime => Ok(Value::from_text("CURRENT_TIME")),
        ast::Literal::CurrentTimestamp => Ok(Value::from_text("CURRENT_TIMESTAMP")),
        // As for CURRENT_DATE, the text of the keyword stands for a value
        // that is computed when a row is written.
        ast::Literal::Keyword(word) => Ok(Value::from_text(word.clone())),
    }
}

pub(crate) fn eval_constant_default_value(expr: &ast::Expr) -> Result<Value> {
    match expr {
        ast::Expr::Literal(literal) => literal_default_value(literal),
        ast::Expr::Id(name) => Ok(Value::from_text(name.as_str().to_string())),
        ast::Expr::Unary(op, inner) => {
            if let (ast::UnaryOperator::Negative, ast::Expr::Literal(ast::Literal::Numeric(text))) =
                (op, inner.as_ref())
            {
                if !text.starts_with("0x") && !text.starts_with("0X") {
                    return parse_negated_numeric_literal(text);
                }
            }
            let value = eval_constant_default_value(inner)?;
            match (op, value) {
                (ast::UnaryOperator::Positive, value) => Ok(value),
                (ast::UnaryOperator::Negative, Value::Numeric(Numeric::Integer(i))) => {
                    // Hex literals like 0x8000000000000000 parse to i64::MIN, whose
                    // negation does not fit in an i64. Match SQLite's valueFromExpr,
                    // which promotes -(i64::MIN) to the REAL value 2^63.
                    match i.checked_neg() {
                        Some(negated) => Ok(Value::from_i64(negated)),
                        None => Ok(Value::from_f64(-(i64::MIN as f64))),
                    }
                }
                (ast::UnaryOperator::Negative, Value::Numeric(Numeric::Float(f))) => {
                    Ok(Value::from_f64(-f64::from(f)))
                }
                (ast::UnaryOperator::Negative, Value::Null) => Ok(Value::Null),
                (_, value) => Ok(value),
            }
        }
        ast::Expr::Parenthesized(exprs) => {
            if exprs.len() == 1 {
                eval_constant_default_value(&exprs[0])
            } else {
                Err(LimboError::ParseError(
                    "Cannot add a column with non-constant default".to_string(),
                ))
            }
        }
        _ => Err(LimboError::ParseError(
            "Cannot add a column with non-constant default".to_string(),
        )),
    }
}

fn apply_affinity_to_value(value: &mut Value, affinity: Affinity) {
    if let Some(converted) = affinity.convert(value) {
        *value = match converted {
            Either::Left(ValueRef::Numeric(numeric)) => Value::from(numeric),
            Either::Left(_) => {
                unreachable!("affinity conversion returned an unexpected borrowed value")
            }
            Either::Right(val) => val,
        };
    }
}

fn strict_default_type_mismatch(column: &Column) -> Result<bool> {
    let Some(default_expr) = column.default.as_ref() else {
        return Ok(false);
    };

    // Non-constant defaults cannot be evaluated here; they are only legal on
    // an empty table (enforced at runtime), where no backfill value is needed.
    if !is_strict_constant_default(default_expr) {
        return Ok(false);
    }

    let mut value = eval_constant_default_value(default_expr)?;
    if matches!(value, Value::Null) {
        return Ok(false);
    }

    apply_affinity_to_value(&mut value, column.affinity());

    let ty = column.ty_str.as_str();
    if ty.eq_ignore_ascii_case("ANY") {
        return Ok(false);
    };

    let ok = if ty.eq_ignore_ascii_case("INT") || ty.eq_ignore_ascii_case("INTEGER") {
        match value {
            Value::Numeric(Numeric::Integer(_)) => true,
            Value::Numeric(Numeric::Float(f)) => {
                let f = f64::from(f);
                let i = f as i64;
                (i as f64) == f
            }
            _ => false,
        }
    } else if ty.eq_ignore_ascii_case("REAL") {
        matches!(value, Value::Numeric(Numeric::Float(_)))
    } else if ty.eq_ignore_ascii_case("TEXT") {
        matches!(value, Value::Text(_))
    } else if ty.eq_ignore_ascii_case("BLOB") {
        matches!(value, Value::Blob(_))
    } else {
        true
    };

    Ok(!ok)
}

/// Fails the ALTER with `message` when the table has rows.
fn emit_halt_if_table_has_rows(
    program: &mut ProgramBuilder,
    original_btree: &Arc<BTreeTable>,
    database_id: usize,
    message: &str,
) -> Result<()> {
    emit_if_table_has_rows(program, original_btree, database_id, |program| {
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: 1,
            description: message.into(),
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });
        Ok(())
    })
}

/// Emits `body` so that it runs only when the table has at least one row.
fn emit_if_table_has_rows(
    program: &mut ProgramBuilder,
    original_btree: &Arc<BTreeTable>,
    database_id: usize,
    body: impl FnOnce(&mut ProgramBuilder) -> Result<()>,
) -> Result<()> {
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(original_btree.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id,
        root_page: original_btree.root_page,
        db: database_id,
    });
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id,
        pc_if_empty: skip_label,
    });
    body(program)?;
    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// Validate NOT NULL and CHECK constraints for a new or altered column by
/// scanning each existing row, computing virtual generated columns as needed.
/// - `null_is_constraint_error`: a NULL in a NOT NULL column fails with the NOT NULL
///   constraint error that names the table and the column. Otherwise it fails with SQLite's
///   plain "NOT NULL constraint failed" of ADD COLUMN.
#[expect(clippy::too_many_arguments)]
fn emit_column_constraints_validation(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    column: &Column,
    constraints: &[ast::NamedColumnConstraint],
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    null_is_constraint_error: bool,
) -> Result<()> {
    let database_id = namespace.database_id;
    let has_notnull = column.notnull();
    let check_constraints = column_checks(column, constraints);

    // The kind that a value of the virtual column must have, as in a STRICT
    // column of a plain type.
    let virtual_column_check = if table.is_strict && column.is_virtual_generated() {
        match column.strict_type(&table.name)? {
            StrictType::Stores(storage_class) => Some(storage_class.value_type()),
            StrictType::Any => None,
        }
    } else {
        None
    };

    if !has_notnull && check_constraints.is_empty() && virtual_column_check.is_none() {
        return Ok(());
    }

    let mut resolved_table = table.clone();
    resolved_table.prepare_generated_columns()?;
    resolved_table.bind_expressions(namespace, resolver)?;
    let new_column_name = column.name.as_str();
    let (new_column_idx, _) = resolved_table.get_column(new_column_name).ok_or_else(|| {
        LimboError::ParseError(format!(
            "new generated column unexpectedly missing from table {}",
            resolved_table.name.key()
        ))
    })?;

    let resolved_table = Arc::new(resolved_table);
    let check_constraints =
        bind_column_checks(&resolved_table, check_constraints, namespace, resolver)?;
    emit_loop_over_table_rows(
        program,
        &resolved_table,
        resolver,
        database_id,
        |program, dml_ctx, rowid_reg| {
            let result_reg = dml_ctx.to_column_reg(new_column_idx);

            if let Some(value_type) = virtual_column_check {
                let type_passed = program.allocate_label();
                program.emit_insn(Insn::IsType {
                    reg: result_reg,
                    column: None,
                    target_pc: type_passed,
                    value_type,
                });
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: 1,
                    description: CompactString::const_new("type mismatch on DEFAULT"),
                    on_error: crate::vdbe::insn::HaltAction::ABORT,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(type_passed);
            }

            if !check_constraints.is_empty() {
                emit_check_of_row(
                    program,
                    &check_constraints,
                    &resolved_table,
                    dml_ctx,
                    rowid_reg,
                    resolver,
                    connection,
                    namespace,
                )?;
            }

            if has_notnull && null_is_constraint_error {
                program.emit_insn(Insn::HaltIfNull {
                    constraint_info: Some(Box::new(crate::vdbe::insn::ConstraintInfo::not_null(
                        &table.name.key(),
                        column.name.as_str(),
                    ))),
                    target_reg: result_reg,
                    err_code: crate::error::SQLITE_CONSTRAINT_NOTNULL,
                    description: compact_str::format_compact!(
                        "{}.{}",
                        table.name.key(),
                        column.name
                    ),
                    on_error: crate::error::ErrorAction::Abort,
                });
            } else if has_notnull {
                let notnull_passed = program.allocate_label();
                program.emit_insn(Insn::NotNull {
                    reg: result_reg,
                    target_pc: notnull_passed,
                });
                program.emit_insn(Insn::Halt {
                    constraint_info: None,
                    err_code: 1,
                    description: CompactString::const_new("NOT NULL constraint failed"),
                    on_error: crate::vdbe::insn::HaltAction::ABORT,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(notnull_passed);
            }
            Ok(())
        },
    )
}

pub(super) fn translate_alter_table(
    alter: ast::AlterTable,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    input: &str,
    stored_names: StoredNames,
) -> Result<()> {
    let ast::AlterTable {
        name: qualified_name,
        body: alter_table,
    } = alter;
    if let ast::AlterTableBody::OwnerTo {
        kind,
        role,
        if_exists,
    } = &alter_table
    {
        return translate_alter_owner(
            &qualified_name,
            *kind,
            role,
            *if_exists,
            resolver,
            program,
            connection,
        );
    }
    match alter_table {
        ast::AlterTableBody::EnableRowSecurity => {
            return row_security::translate_set_row_security(
                &qualified_name,
                true,
                resolver,
                program,
                connection,
            );
        }
        ast::AlterTableBody::DisableRowSecurity => {
            return row_security::translate_set_row_security(
                &qualified_name,
                false,
                resolver,
                program,
                connection,
            );
        }
        _ => {}
    }
    let namespace = resolver.resolve_existing_table(&qualified_name)?;
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;
    program.begin_write_operation()?;
    let table_name = qualified_name.name.as_str();
    let mangled_table_name = resolver.mangle_name(
        namespace,
        &normalize_ident(resolver.schema().ident_rules(), table_name),
    );
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    validate(
        &alter_table,
        table_name,
        resolver.facts().schema.supports_namespaces,
        connection,
    )?;
    reject_alter_of_view(&alter_table, table_name, resolver, namespace)?;

    let table_indexes = resolver.with_schema(database_id, |s| {
        s.get_indices(namespace.id, table_name)
            .cloned()
            .collect::<Vec<_>>()
    });

    let Some(table) = resolver.with_schema(database_id, |s| s.get_table(namespace.id, table_name))
    else {
        return Err(LimboError::UndefinedTable(format!(
            "no such table: {}",
            crate::util::table_name_for_error(&qualified_name)
        )));
    };
    if let Some(tbl) = table.virtual_table() {
        if let ast::AlterTableBody::RenameTo(new_name) = &alter_table {
            // Only a table that CREATE VIRTUAL TABLE made has a module that
            // VRename can ask. SQLite gives this error for the virtual
            // tables that every database has.
            if !tbl.is_droppable {
                crate::bail_parse_error!("table {} may not be altered", table_name);
            }
            return translate_rename_virtual_table(
                program, tbl, table_name, new_name, resolver, connection, namespace, input,
            );
        }
    }
    let Some(original_btree) = table.btree() else {
        crate::bail_parse_error!("ALTER TABLE is only supported for BTree tables");
    };
    // Check if this table has dependent materialized views
    let dependent_views = resolver.with_schema(database_id, |s| {
        s.get_dependent_materialized_views(namespace.id, table_name)
    });
    if !dependent_views.is_empty() {
        return Err(LimboError::ParseError(format!(
            "cannot alter table \"{table_name}\": it has dependent materialized view(s): {}",
            dependent_views.join(", ")
        )));
    }

    let mut btree = (*original_btree).clone();

    match alter_table {
        ast::AlterTableBody::OwnerTo { .. }
        | ast::AlterTableBody::EnableRowSecurity
        | ast::AlterTableBody::DisableRowSecurity => {
            unreachable!(
                "OWNER TO and row-level security are translated before the table is resolved"
            )
        }
        ast::AlterTableBody::AddConstraint(constraint) => {
            translate_add_constraint(
                program,
                resolver,
                connection,
                namespace,
                btree,
                &table_indexes,
                constraint,
                input,
                stored_names,
                schema_version,
            )?;
        }
        ast::AlterTableBody::ChangeColumn { column, change } => {
            translate_change_column(
                program,
                resolver,
                connection,
                namespace,
                btree,
                column.as_str(),
                change,
                input,
                stored_names,
                schema_version,
            )?;
        }
        ast::AlterTableBody::DropColumn(column_name) => {
            let column_name = column_name.as_str();

            // Tables always have at least one column.
            turso_assert_ne!(btree.columns().len(), 0);

            let (dropped_index, column) = btree.get_column(column_name).ok_or_else(|| {
                LimboError::UndefinedColumn(format!("no such column: \"{column_name}\""))
            })?;

            // The objects that depend on the column give the error of PostgreSQL, which names
            // all of them: a foreign key of another table, a generated column and a policy.
            // This check must come before the refusals below, which have another error for
            // the same column.
            let table_name_norm = normalize_ident(resolver.schema().ident_rules(), table_name);
            let col_normalized = normalize_ident(resolver.schema().ident_rules(), column_name);
            let owned_sequences = if database_id == crate::MAIN_DB_ID {
                resolver.catalog.dialect.owned_sequences(
                    resolver.schema(),
                    namespace.id,
                    &table_name_norm,
                    Some(&col_normalized),
                )
            } else {
                Vec::new()
            };
            let dropped = crate::dialect::DroppedRelation::Column {
                table: &table_name_norm,
                column: &col_normalized,
            };
            connection.dialect().checks().check_drop_of_used_relation(
                connection,
                namespace,
                dropped,
                &|| {
                    let sequences = &owned_sequences;
                    schema::refuse_drop_of_used_sequences(
                        resolver, connection, namespace, sequences, dropped,
                    )
                },
            )?;

            // PostgreSQL can drop the only column of a table, but the dialect can refuse to
            // drop a column that a foreign key references. That refusal must come before the
            // refusal below.
            resolver.with_schema(database_id, |schema| {
                connection.dialect().checks().check_column_removal(
                    connection,
                    schema,
                    namespace.id,
                    &btree,
                    dropped_index,
                )
            })?;

            // Core's error for a column that it cannot remove from the table.
            let refuse_drop = |reason: DropOfColumnReason<'_>| {
                connection.dialect().refusal_error(Refusal::DropOfColumn {
                    table: table_name,
                    column: column_name,
                    reason,
                })
            };

            if btree.columns().len() == 1 {
                return Err(refuse_drop(DropOfColumnReason::OnlyColumn));
            }

            // Column cannot be dropped if:
            // - The column is a PRIMARY KEY or part of one.
            // - The column has a UNIQUE constraint.
            // - The column is indexed.
            // - The column is referenced in an expression index.
            // - The column is named in the WHERE clause of a partial index.
            // - The column is named in a table or column CHECK constraint not
            //   associated with the column being dropped.
            // - The column is named in a table-level foreign key constraint.
            // - The column is used in the expression of a generated column.
            // - The column appears in a trigger or view.

            if column.primary_key() {
                return Err(refuse_drop(DropOfColumnReason::PrimaryKey));
            }

            if column.unique()
                || btree.unique_sets.iter().any(|set| {
                    set.columns.iter().any(|c| {
                        c.name == normalize_ident(resolver.schema().ident_rules(), column_name)
                    })
                })
            {
                return Err(refuse_drop(DropOfColumnReason::Unique));
            }

            // Whether `expr`, a bound expression of the table, reads the dropped column.
            let reads_dropped_column = |expr: &ast::Expr| {
                single_table_column_usage(expr)
                    .is_some_and(|(_, columns)| columns.get(dropped_index))
            };
            for index in table_indexes.iter() {
                // Referenced in regular index
                let maybe_indexed_col = index
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, col)| col.pos_in_table == dropped_index);
                if let Some((pos_in_index, indexed_col)) = maybe_indexed_col {
                    return Err(refuse_drop(DropOfColumnReason::IndexKey {
                        index: index.name.as_str(),
                        position: pos_in_index,
                        table_position: indexed_col.pos_in_table,
                    }));
                }
                // Referenced in expression index
                for pos in 0..index.columns.len() {
                    if let Some(expr) = index.index_column_expr(pos, btree.columns()) {
                        if reads_dropped_column(expr) {
                            return Err(refuse_drop(DropOfColumnReason::IndexExpression {
                                index: index.name.as_str(),
                            }));
                        }
                    }
                }
                // Referenced in partial index
                if let Some(where_clause) = index.bound_where_clause() {
                    if reads_dropped_column(where_clause) {
                        return Err(refuse_drop(DropOfColumnReason::PartialIndexWhere {
                            index: index.name.as_str(),
                        }));
                    }
                }
            }

            // SQLite finds the errors below when it parses the changed CREATE TABLE
            // statement, and the order of the checks here gives the same error.
            // A foreign key error stops the parse, so SQLite reports it first. The
            // other errors come at the end of the statement, where the last error
            // replaces the earlier ones. Thus "must have at least one non-generated
            // column" replaces the errors for CHECK constraints and generated columns.

            // A REFERENCES clause of the dropped column goes away with the
            // column. A FOREIGN KEY table constraint on it refuses the drop or
            // goes away too, as the dialect says.
            let foreign_key_column = btree
                .foreign_keys
                .iter()
                .filter(|fk| fk.placement == ConstraintPlacement::Table)
                .flat_map(|fk| &fk.child_columns)
                .find(|c| {
                    crate::schema::ident::same(resolver.schema().ident_rules(), c, column_name)
                });
            if let Some(column) = foreign_key_column {
                resolver
                    .catalog
                    .dialect
                    .checks()
                    .check_drop_of_foreign_key_column(table_name, column)?;
            }
            btree.drop_foreign_keys_of_column(column_name);

            // Must have at least one non-generated column after the drop
            {
                let remaining_non_generated = btree
                    .columns()
                    .iter()
                    .enumerate()
                    .filter(|(idx, col)| *idx != dropped_index && !col.is_generated())
                    .count();
                if remaining_non_generated == 0 {
                    return Err(refuse_drop(DropOfColumnReason::OnlyGeneratedColumnsLeft));
                }
            }

            // Handle CHECK constraints as SQLite does:
            // - CHECK constraints on the dropped column are removed with the column.
            // - Any other CHECK constraint, table-level or on another column, that
            //   references the dropped column causes an error.
            // If the dropped column is named rowid, oid or _rowid_ and the table has a
            // rowid, the name refers to the rowid after the drop. Then a CHECK constraint
            // that uses the name stays valid, and SQLite allows the drop.
            let name_means_rowid_after_drop = btree.has_rowid
                && crate::translate::planner::names_row_id(
                    &*resolver.catalog.dialect,
                    &col_normalized,
                );
            for check in &btree.check_constraints {
                if check.column.as_ref().is_some_and(|col| {
                    crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        col,
                        &col_normalized,
                    )
                }) {
                    // Constraint on the dropped column: removed below
                    continue;
                }
                if !name_means_rowid_after_drop && reads_dropped_column(check.bound_expr()) {
                    return Err(refuse_drop(DropOfColumnReason::Check));
                }
            }
            // Remove column-level CHECK constraints for the dropped column
            btree.check_constraints.retain(|c| {
                c.column.as_ref().is_none_or(|col| {
                    !crate::schema::ident::same(resolver.schema().ident_rules(), col, column_name)
                })
            });

            // Check if any generated column depends on the dropped column
            {
                let affected = btree.columns_affected_by_update([dropped_index])?;
                for idx in &affected {
                    if idx != dropped_index && btree.columns()[idx].is_generated() {
                        return Err(LimboError::ParseError(format!(
                            "error in table {table_name} after drop column: no such column: {column_name}"
                        )));
                    }
                }
            }

            // References in VIEWs are checked in the VDBE layer op_drop_column instruction.

            // Like SQLite, re-validate ALL triggers after the drop. Any trigger whose
            // body references a nonexistent column (in the altered table or any other
            // table) causes the DROP to fail. This catches cross-table references to
            // the dropped column as well as pre-existing errors that would surface at
            // trigger execution time.
            let post_drop_btree = {
                let mut t = btree.clone();
                t.columns_mut().remove(dropped_index);
                t
            };
            for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
                if let Some(missing_table) = validate_trigger_table_refs_after_rename(
                    &trigger_entry.trigger,
                    &table_name_norm,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::UndefinedTable(format!(
                        "error in trigger {}: no such table: {}",
                        trigger_entry.trigger.name, missing_table
                    )));
                }
                if let Some(error) = validate_trigger_columns_after_drop(
                    &trigger_entry.trigger,
                    &original_btree,
                    &btree,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::UndefinedColumn(format!(
                        "error in trigger {}: {error}",
                        trigger_entry.trigger.name
                    )));
                }
                if let Some(error) = validate_trigger_columns_after_drop(
                    &trigger_entry.trigger,
                    &original_btree,
                    &post_drop_btree,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::UndefinedColumn(format!(
                        "error in trigger {} after drop column: {error}",
                        trigger_entry.trigger.name
                    )));
                }
            }

            btree.columns_mut().remove(dropped_index);

            let rewrite_rows = if !original_btree.columns()[dropped_index].is_virtual_generated() {
                let source_column_by_schema_idx: Vec<Option<usize>> = btree
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(new_idx, column)| {
                        if column.is_virtual_generated() {
                            None
                        } else if new_idx < dropped_index {
                            Some(new_idx)
                        } else {
                            Some(new_idx + 1)
                        }
                    })
                    .collect();
                Some((source_column_by_schema_idx, btree.column_layout()?))
            } else {
                None
            };

            // The dialect removes the column from its own stored text.
            let stored_change = TableChange::Alter {
                statement: input,
                names: stored_names,
            };
            change_table_definition(&mut btree, resolver, database_id, &stored_change)?;
            let cmd_context = CmdContext::new(connection, resolver, database_id);
            resolver.catalog.dialect.catalog().emit(
                program,
                &cmd_context,
                &CatalogCmd::DropColumn(DropColumn {
                    namespace: namespace.id,
                    name: &table_name_norm,
                    table: &btree,
                    column_index: dropped_index,
                    statement: input,
                }),
            )?;
            if let Some((source_column_by_schema_idx, layout)) = &rewrite_rows {
                emit_rewrite_table_rows(
                    program,
                    original_btree.clone(),
                    &btree,
                    source_column_by_schema_idx,
                    layout,
                    None,
                    resolver,
                    connection,
                    database_id,
                )?;
            }
            for sequence in &owned_sequences {
                crate::translate::sequence::emit_drop_sequence(
                    program, resolver, connection, namespace, sequence,
                )?;
            }

            program.emit_insn(Insn::SetCookie {
                db: database_id,
                cookie: Cookie::SchemaVersion,
                value: schema_version as i32 + 1,
                p5: 0,
            });

            program.emit_insn(Insn::DropColumn {
                data: Box::new(DropColumnData {
                    db: database_id,
                    namespace: namespace.id,
                    table: btree.name.key(),
                    column_index: dropped_index,
                    stored_definition: btree.stored_definition.clone(),
                    schema_version,
                }),
            });
        }
        ast::AlterTableBody::AddColumn(col_def) => {
            // The stored text qualifies each function that the DEFAULT or a CHECK calls.
            // Example: `DEFAULT f()` is stored as `DEFAULT app.f()`.
            resolver.typing.keep_written_calls();
            let is_generated = col_def
                .constraints
                .iter()
                .any(|c| matches!(c.constraint, ast::ColumnConstraint::Generated { .. }));
            let is_stored = col_def.constraints.iter().any(|c| {
                matches!(
                    c.constraint,
                    ast::ColumnConstraint::Generated {
                        typ: Some(ast::GeneratedColumnType::Stored),
                        ..
                    }
                )
            });
            if is_generated {
                for c in &col_def.constraints {
                    if let ast::ColumnConstraint::Default(_) = &c.constraint {
                        return Err(LimboError::ParseError(format!(
                            "generated column \"{}\" cannot have a DEFAULT value",
                            col_def.col_name
                        )));
                    }
                }
            }
            for c in &col_def.constraints {
                if let ast::ColumnConstraint::Default(expr) = &c.constraint {
                    validate_default_expr(expr, &col_def)?;
                }
            }
            let constraints = col_def.constraints.clone();
            let typing = crate::schema::ColumnTyping {
                typer: resolver.catalog.typer_if_any(),
                search_order: resolver.catalog.search_order(),
                usage_role: resolver.catalog.usage_role(),
            };
            let mut column = Column::from_definition(
                &col_def,
                FromDefinitionFlags::empty()
                    .with(FromDefinitionFlags::InStrictTable, btree.is_strict),
                typing,
            )?;

            if btree.columns().len() >= crate::types::MAX_COLUMN {
                return Err(LimboError::ParseError(format!(
                    "too many columns on {}",
                    btree.name.key()
                )));
            }

            let new_column_name = column.name.clone();
            if btree.get_column(&new_column_name).is_some() {
                return Err(LimboError::DuplicateColumn(format!(
                    "duplicate column name: {new_column_name}"
                )));
            }

            resolver.catalog.dialect.checks().check_column_type(
                &col_def,
                table_name,
                btree.is_strict,
            )?;
            column.bind_default(resolver)?;
            let default_type_mismatch = btree.is_strict && strict_default_type_mismatch(&column)?;

            // TODO: All quoted ids will be quoted with `[]`, we should store some info from the parsed AST
            btree.columns_mut().push(column.clone());
            let self_table = Table::BTree(Arc::new(btree.clone()));
            let new_column = btree.columns().len() - 1;
            for constraint in &constraints {
                match &constraint.constraint {
                    ast::ColumnConstraint::Check { expr, .. } => bind_self_reference(
                        &mut expr.as_ref().clone(),
                        &self_table,
                        TableInternalId::SELF_TABLE,
                        namespace,
                        SelfReference::Check,
                        resolver,
                    )?,
                    ast::ColumnConstraint::Generated { expr, .. } => bind_generated_column(
                        &mut expr.as_ref().clone(),
                        &self_table,
                        new_column,
                        TableInternalId::SELF_TABLE,
                        namespace,
                        resolver,
                    )?,
                    _ => {}
                }
            }

            btree.replace_column_foreign_keys(
                &new_column_name,
                &constraints,
                resolver.facts().schema.supports_namespaces,
            )?;

            for constraint in &constraints {
                if let ast::ColumnConstraint::Check { expr, source } = &constraint.constraint {
                    btree.check_constraints.push(CheckConstraint::new(
                        constraint.name.as_ref(),
                        expr,
                        source.as_deref(),
                        Some(&new_column_name),
                    ));
                }
            }
            if is_stored {
                if column.value_type().is_some() {
                    // FIXME(pg-table-rewrite): PostgreSQL computes the stored column for
                    // each existing row. This rewrite only copies old values. A rewrite
                    // that computes generated columns would replace this refusal.
                    emit_if_table_has_rows(program, &original_btree, database_id, |program| {
                        program.emit_insn(Insn::NotSupported {
                            message: "ADD COLUMN of a stored generated column on a table \
                                      that has rows is not supported"
                                .to_string(),
                        });
                        Ok(())
                    })?;
                } else {
                    emit_halt_if_table_has_rows(
                        program,
                        &original_btree,
                        database_id,
                        "cannot add a STORED column",
                    )?;
                }
            }

            let mut computes_default_for_existing_rows = false;
            if !is_generated {
                // Check if we need to verify the table is empty at runtime.
                let effective_default = column.bound_default()?;

                // SQLite is very strict about what constitutes a "constant" default
                // for ALTER TABLE ADD COLUMN: only literals, signed literals, and
                // bare identifiers qualify. Anything else — (5 + 3), random(),
                // CURRENT_TIMESTAMP — is permitted only if the table is empty,
                // checked at runtime (mirroring SQLite's sqlite3ErrorIfNotEmpty).
                // A typed column takes any default, and each existing row stores it (below).
                let has_non_constant_default = column
                    .default
                    .as_ref()
                    .is_some_and(|default| !add_column_leaves_default_unstored(default));
                // As PostgreSQL: existing rows get the domain's DEFAULT, else NULL, cast to the
                // column's domain, so the domain constraints run. `ADD COLUMN c d` fails when d
                // is NOT NULL and has no DEFAULT.
                let domain_without_default = column.default.is_none()
                    && matches!(
                        resolver.typing.type_default(&column, resolver)?,
                        Some(ast::Expr::Typed(typed))
                            if matches!(*typed, ast::Typed::CoerceToDomain { .. })
                    );
                // FIXME(pg-attmissingval): older rows have no value for the new column, and
                // core cannot store a typed value for them as PostgreSQL's attmissingval does.
                // So each row gets the typed default, which costs a table rewrite.
                // As PostgreSQL: `ADD COLUMN c int NOT NULL` fails when the table has rows.
                computes_default_for_existing_rows = column.value_type().is_some()
                    && (column.default.is_some() || domain_without_default || column.notnull());
                // A default computed for each row is checked for NULL row by row
                // in emit_column_constraints_validation.
                let needs_notnull_check = column.notnull()
                    && !computes_default_for_existing_rows
                    && effective_default
                        .is_none_or(|default| crate::util::expr_contains_null(&default));

                let (needs_empty_table_check, error_message) = if needs_notnull_check {
                    (true, "Cannot add a NOT NULL column with default value NULL")
                } else if has_non_constant_default && !computes_default_for_existing_rows {
                    (true, "Cannot add a column with non-constant default")
                } else {
                    (false, "")
                };

                if needs_empty_table_check {
                    emit_halt_if_table_has_rows(
                        program,
                        &original_btree,
                        database_id,
                        error_message,
                    )?;
                }

                if default_type_mismatch && !computes_default_for_existing_rows {
                    emit_halt_if_table_has_rows(
                        program,
                        &original_btree,
                        database_id,
                        "type mismatch on DEFAULT",
                    )?;
                }
            }

            if computes_default_for_existing_rows {
                let added_column = btree.columns().len() - 1;
                let source_column_by_schema_idx: Vec<Option<usize>> = btree
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(idx, column)| {
                        (idx != added_column && !column.is_virtual_generated()).then_some(idx)
                    })
                    .collect();
                emit_rewrite_table_rows(
                    program,
                    original_btree.clone(),
                    &btree,
                    &source_column_by_schema_idx,
                    &btree.column_layout()?,
                    Some(added_column),
                    resolver,
                    connection,
                    database_id,
                )?;
            }

            if computes_default_for_existing_rows {
                // Report errors as errors of existing rows, as PostgreSQL's "check
                // constraint ... is violated by some row".
                program.flags.set_checks_existing_rows(true);
            }
            emit_column_constraints_validation(
                program,
                &btree,
                &column,
                &constraints,
                resolver,
                connection,
                namespace,
                computes_default_for_existing_rows,
            )?;

            // The dialect adds the column to its stored text, with the schema of each
            // function that the binds above chose.
            let statement = statement_with_call_schemas(input, resolver)?;
            let stored_change = TableChange::Alter {
                statement: &statement,
                names: stored_names,
            };
            if let Some(read) =
                change_table_definition(&mut btree, resolver, database_id, &stored_change)?
            {
                // Use the DEFAULT as a reload of the new text reads it, so that the schema
                // binds the same expression now and after a reload.
                let read_default = read
                    .columns()
                    .last()
                    .expect("the new text has the new column")
                    .default
                    .clone();
                column.default.clone_from(&read_default);
                // Leave the DEFAULT unbound, so the schema binds it as a load does, without
                // the session's search path. The statement fails if that bind fails.
                column.default_bound = None;
                btree
                    .columns_mut()
                    .last_mut()
                    .expect("the table has the new column")
                    .default = read_default;
            }
            let cmd_context = CmdContext::new(connection, resolver, database_id);
            resolver.catalog.dialect.catalog().emit(
                program,
                &cmd_context,
                &CatalogCmd::AddColumn(AddColumn {
                    namespace: namespace.id,
                    name: &normalize_ident(resolver.schema().ident_rules(), table_name),
                    table: &btree,
                    definition: &col_def,
                    statement: input,
                }),
            )?;
            program.emit_insn(Insn::SetCookie {
                db: database_id,
                cookie: Cookie::SchemaVersion,
                value: schema_version as i32 + 1,
                p5: 0,
            });
            program.emit_insn(Insn::SetColumn {
                data: Box::new(SetColumnData {
                    db: database_id,
                    namespace: namespace.id,
                    table: table_name.to_owned(),
                    column_index: btree.columns().len() - 1,
                    column,
                    check_constraints: btree.check_constraints.to_vec(),
                    foreign_keys: btree.foreign_keys.to_vec(),
                    stored_definition: btree.stored_definition.clone(),
                }),
            });
        }
        ast::AlterTableBody::RenameTo(new_name) => {
            let new_name = new_name.as_str();
            let normalized_old_name = normalize_ident(resolver.schema().ident_rules(), table_name);
            let normalized_new_name = normalize_ident(resolver.schema().ident_rules(), new_name);

            // Under a dialect whose relation names are unique across kinds,
            // a name any relation has is taken, as for CREATE.
            schema::relation_name_is_taken(resolver, namespace, &normalized_new_name, false)?;
            // Views whose SQL failed to load are absent from the schema maps
            // but their rows are still in sqlite_schema, so the name is taken.
            let new_name_taken = resolver.with_schema(database_id, |s| {
                s.get_object_type(namespace.id, &normalized_new_name)
                    .is_some()
                    || s.is_broken_view(namespace.id, &normalized_new_name)
                    || s.is_incompatible_view(namespace.id, &normalized_new_name)
            });
            if new_name_taken {
                return Err(LimboError::ParseError(format!(
                    "there is already another table or index with this name: {new_name}"
                )));
            }

            let temp_changes = temp_changes_of_renamed_table(
                program, resolver, connection, namespace, table_name, new_name,
            )?;

            let mangled_new_name = resolver.mangle_name(namespace, &normalized_new_name);
            let cmd_context = CmdContext::new(connection, resolver, database_id);
            resolver.catalog.dialect.catalog().emit(
                program,
                &cmd_context,
                &CatalogCmd::RenameTable(RenameTable {
                    namespace: namespace.id,
                    old_name: &normalized_old_name,
                    new_name: &normalized_new_name,
                    written_old_name: table_name,
                    written_new_name: new_name,
                    is_virtual: false,
                    indexes: &table_indexes,
                    constraint_index_name: btree.constraint_index_name,
                    stored_old_name: &mangled_table_name,
                    stored_new_name: &mangled_new_name,
                    temp_triggers: &temp_changes.triggers,
                    temp_views: &temp_changes.views,
                    statement: input,
                }),
            )?;

            if let Some(temp_schema_version) = temp_changes.temp_schema_version {
                program.emit_insn(Insn::SetCookie {
                    db: crate::TEMP_DB_ID,
                    cookie: Cookie::SchemaVersion,
                    value: temp_schema_version as i32 + 1,
                    p5: 0,
                });
            }

            program.emit_insn(Insn::SetCookie {
                db: database_id,
                cookie: Cookie::SchemaVersion,
                value: schema_version as i32 + 1,
                p5: 0,
            });

            program.emit_insn(Insn::RenameTable {
                data: Box::new(crate::vdbe::insn::RenameTableData {
                    db: database_id,
                    namespace: namespace.id,
                    from: table_name.to_owned(),
                    to: new_name.to_owned(),
                    unqualified_temp_names_table: temp_changes.unqualified_temp_names_table,
                }),
            });
        }
        body @ (ast::AlterTableBody::AlterColumn { .. }
        | ast::AlterTableBody::RenameColumn { .. }) => {
            let from;
            let definition;
            let col_name;
            let rename;

            match body {
                ast::AlterTableBody::AlterColumn { old, new } => {
                    if btree.stored_definition.is_dialect_text() {
                        return Err(LimboError::NotSupported(
                            "ALTER COLUMN of a table that the dialect stores in its own syntax"
                                .to_string(),
                        ));
                    }
                    from = old;
                    definition = new;
                    col_name = definition.col_name.clone();
                    rename = false;
                }
                ast::AlterTableBody::RenameColumn { old, new } => {
                    from = old;
                    definition = ast::ColumnDefinition {
                        col_name: new.clone(),
                        col_type: None,
                        constraints: vec![],
                    };
                    col_name = new;
                    rename = true;
                }
                _ => unreachable!(),
            }

            let from = from.as_str();
            let col_name = col_name.as_str();
            row_security::reject_change_of_policy_column(resolver, namespace, table_name, from)?;

            let Some((column_index, _)) = btree.get_column(from) else {
                return Err(LimboError::UndefinedColumn(format!(
                    "no such column: \"{from}\""
                )));
            };

            if !crate::schema::ident::same(resolver.schema().ident_rules(), col_name, from)
                && btree.get_column(col_name).is_some()
            {
                return Err(LimboError::DuplicateColumn(format!(
                    "duplicate column name: \"{col_name}\""
                )));
            };

            // Built here so a name an index method cannot use fails before anything is written
            let old_column_name = btree.columns()[column_index].name.as_str();
            let mut renamed_index_methods = Vec::new();
            for index in &table_indexes {
                let Some(index_method) = &index.index_method else {
                    continue;
                };
                if let Some(attachment) = index_method.rename_column(
                    connection.dialect().as_ref(),
                    old_column_name,
                    col_name,
                )? {
                    renamed_index_methods.push((index.name.as_str().to_string(), attachment));
                }
            }

            if definition
                .constraints
                .iter()
                .any(|c| matches!(c.constraint, ast::ColumnConstraint::PrimaryKey { .. }))
            {
                return Err(LimboError::ParseError(
                    "PRIMARY KEY constraint cannot be altered".to_string(),
                ));
            }

            if definition
                .constraints
                .iter()
                .any(|c| matches!(c.constraint, ast::ColumnConstraint::Unique { .. }))
            {
                return Err(LimboError::ParseError(
                    "UNIQUE constraint cannot be altered".to_string(),
                ));
            }

            // The new definition replaces the old one in the stored CREATE TABLE and
            // cannot have a PRIMARY KEY or UNIQUE, so one written in the old column,
            // including an INTEGER PRIMARY KEY, would be lost.
            if !rename {
                let old_column = &btree.columns()[column_index];
                if old_column.primary_key()
                    && btree.primary_key_placement == Some(ConstraintPlacement::Column)
                {
                    return Err(LimboError::ParseError(
                        "PRIMARY KEY constraint cannot be altered".to_string(),
                    ));
                }
                if old_column.unique() {
                    return Err(LimboError::ParseError(
                        "UNIQUE constraint cannot be altered".to_string(),
                    ));
                }
            }

            if !rename {
                let affected = btree.columns_affected_by_update([column_index])?;
                if (&affected)
                    .into_iter()
                    .any(|idx| btree.columns()[idx].is_stored_generated())
                {
                    return Err(LimboError::ParseError(
                        "cannot alter a STORED column or a column that a STORED column uses"
                            .to_string(),
                    ));
                }
            }

            let (rewrites_physical_layout, virtual_generated_values_may_change, replacement_column) =
                match rename {
                    true => (false, false, None),
                    false => {
                        resolver.catalog.dialect.checks().check_column_type(
                            &definition,
                            table_name,
                            btree.is_strict,
                        )?;
                        let typing = crate::schema::ColumnTyping {
                            typer: resolver.catalog.typer_if_any(),
                            search_order: resolver.catalog.search_order(),
                            usage_role: resolver.catalog.usage_role(),
                        };
                        let replacement_column =
                            btree.column_for_alter(column_index, &definition, typing)?;
                        let old_column = &btree.columns()[column_index];
                        // Switching between a rowid alias and a key with an automatic
                        // index would need that index created or dropped.
                        if old_column.primary_key()
                            && btree.primary_key_placement != Some(ConstraintPlacement::Column)
                            && old_column.is_rowid_alias() != replacement_column.is_rowid_alias()
                        {
                            return Err(LimboError::ParseError(
                                "PRIMARY KEY constraint cannot be altered".to_string(),
                            ));
                        }
                        // The column cannot start or stop being the rowid: the new definition
                        // has no PRIMARY KEY, a column with an inline one was rejected above,
                        // and a table-level one was checked just now.
                        turso_assert_eq!(
                            old_column.is_rowid_alias(),
                            replacement_column.is_rowid_alias()
                        );
                        let becomes_generated =
                            !old_column.is_generated() && replacement_column.is_generated();
                        // Toggling the virtual-generated bit changes whether the column
                        // occupies a stored slot, so the on-disk row layout shifts even
                        // if neither side is "becomes_generated" (e.g. virtual -> regular).
                        // Without rewriting, post-ALTER reads use the new schema's column
                        // indexes against rows that still hold the pre-ALTER layout, and
                        // values land in the wrong logical columns. See issue #6624.
                        let virtuality_changed = old_column.is_virtual_generated()
                            != replacement_column.is_virtual_generated();
                        // A change of declared type can change the column's affinity, in
                        // which case existing on-disk values must be coerced to match the
                        // new affinity. Without this, the row payload retains the old
                        // serial type and SQLite's `PRAGMA integrity_check` reports the
                        // file as corrupt (e.g. "NUMERIC value in <table>.<col>" when
                        // changing NUMERIC -> TEXT). See issue #3706.
                        let affinity_changed =
                            old_column.affinity() != replacement_column.affinity();
                        // In a STRICT table, existing values must also pass the type check
                        // of the new type, even when the affinity stays the same.
                        let strict_type_changed = btree.is_strict
                            && strict_column_type_changed(old_column, &replacement_column);
                        let rewrites_physical_layout = becomes_generated
                            || virtuality_changed
                            || affinity_changed
                            || strict_type_changed;
                        (
                            rewrites_physical_layout,
                            old_column.is_virtual_generated()
                                || replacement_column.is_virtual_generated(),
                            Some(replacement_column),
                        )
                    }
                };
            let is_making_column_generated = definition
                .constraints
                .iter()
                .any(|c| matches!(c.constraint, ast::ColumnConstraint::Generated { .. }));

            if is_making_column_generated {
                let is_stored = definition.constraints.iter().any(|c| {
                    matches!(
                        c.constraint,
                        ast::ColumnConstraint::Generated {
                            typ: Some(ast::GeneratedColumnType::Stored),
                            ..
                        }
                    )
                });
                if is_stored {
                    return Err(LimboError::ParseError(
                        "cannot add a STORED column".to_string(),
                    ));
                }

                let non_generated_count = btree
                    .columns()
                    .iter()
                    .enumerate()
                    .filter(|(idx, col)| *idx != column_index && !col.is_generated())
                    .count();

                if non_generated_count == 0 {
                    return Err(LimboError::ParseError(
                        "must have at least one non-generated column".to_string(),
                    ));
                }
            }

            let altered_table = if let Some(replacement_column) = &replacement_column {
                let mut table = btree.clone();
                table.rename_column_in_keys(
                    &btree.columns()[column_index].name,
                    &replacement_column.name,
                );
                table.columns_mut()[column_index] = replacement_column.clone();
                // The REFERENCES clauses of the new definition replace those
                // of the old one, so `is_key_column` below sees the keys that
                // the stored SQL has.
                table.replace_column_foreign_keys(
                    col_name,
                    &definition.constraints,
                    resolver.facts().schema.supports_namespaces,
                )?;
                table.prepare_generated_columns()?;
                table.bind_expressions(namespace, resolver)?;
                // Bind the new CHECK constraints now, so that their errors come
                // before the key and index errors below.
                bind_column_checks(
                    &table,
                    column_checks(replacement_column, &definition.constraints),
                    namespace,
                    resolver,
                )?;
                Some(table)
            } else {
                None
            };

            if let Some(altered_table) = &altered_table {
                reject_change_of_indexed_column_order(
                    &original_btree,
                    altered_table,
                    &table_indexes,
                    column_index,
                    namespace,
                    resolver,
                )?;
            }

            let indexes_to_rewrite = if let Some(altered_table) = &altered_table {
                if !rewrites_physical_layout && !virtual_generated_values_may_change {
                    Vec::new()
                } else {
                    let indexes = indexes_affected_by_column_rewrite(
                        &original_btree,
                        altered_table,
                        &table_indexes,
                        column_index,
                        resolver.catalog.dialect.facts().names.row_id_names,
                    )?;
                    validate_indexes_can_be_rewritten(&indexes, from, connection, database_id)?;
                    indexes
                }
            } else {
                Vec::new()
            };

            // If renaming, rewrite trigger SQL for all triggers that reference this column
            // We'll collect the triggers to rewrite and update them in sqlite_schema
            let mut triggers_to_rewrite: Vec<(NamespaceRef, String, String)> = Vec::new();
            let mut views_to_rewrite: Vec<RewrittenView> = Vec::new();
            if rename {
                // Try to rewrite every trigger's SQL for the column rename.
                // If the rewritten SQL differs from the original, include it
                // in the update list. This matches SQLite's approach and avoids
                // incomplete detection heuristics that miss expression-level refs
                // (e.g., `SELECT b FROM src` in a trigger on a different table).
                let target_table_name =
                    normalize_ident(resolver.schema().ident_rules(), table_name);
                for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
                    if let Some(missing_table) = validate_trigger_table_refs_after_rename(
                        &trigger_entry.trigger,
                        &target_table_name,
                        resolver,
                        trigger_entry.namespace.database_id,
                        database_id,
                    )? {
                        return Err(LimboError::UndefinedTable(format!(
                            "error in trigger {}: no such table: {}",
                            trigger_entry.trigger.name, missing_table
                        )));
                    }
                    match rewrite_trigger_sql_for_column_rename(
                        connection.dialect().as_ref(),
                        &trigger_entry.trigger.sql,
                        table_name,
                        from,
                        col_name,
                        trigger_entry.namespace.database_id,
                        database_id,
                        resolver,
                    ) {
                        Ok(new_sql) => {
                            if new_sql != trigger_entry.trigger.sql {
                                triggers_to_rewrite.push((
                                    trigger_entry.namespace,
                                    trigger_entry.trigger.name.clone(),
                                    new_sql,
                                ));
                            }
                        }
                        Err(LimboError::UndefinedColumn(message)) => {
                            let error = if is_error_after_rename(&message) {
                                format!(
                                    "error in trigger {} after rename: {message}",
                                    trigger_entry.trigger.name
                                )
                            } else {
                                format!(
                                    "error in trigger {} after rename column: {}",
                                    trigger_entry.trigger.name, message
                                )
                            };
                            return Err(LimboError::UndefinedColumn(error));
                        }
                        Err(LimboError::UndefinedTable(message)) => {
                            return Err(LimboError::UndefinedTable(format!(
                                "error in trigger {} after rename column: {message}",
                                trigger_entry.trigger.name
                            )));
                        }
                        Err(e) => {
                            // If we can't rewrite the trigger, fail the ALTER TABLE operation
                            return Err(LimboError::ParseError(format!(
                                "error in trigger {} after rename column: {}",
                                trigger_entry.trigger.name, e
                            )));
                        }
                    }
                }
                let target_db_name = resolver.namespace_name(database_id).ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "unknown database id {database_id} during ALTER TABLE"
                    ))
                })?;
                // The views of `view_namespace`, a namespace of the database
                // `view_database`, that the rename changes.
                let rewrite_views_of = |view_namespace: NamespaceRef, view_database: &str| {
                    with_source_schemas(
                        resolver,
                        view_namespace.database_id,
                        |schemas| -> Result<Vec<RewrittenView>> {
                            Ok(rewrite_views_in_schemas(
                                connection.dialect().as_ref(),
                                schemas,
                                view_namespace.id,
                                view_database,
                                table_name,
                                &target_db_name,
                                from,
                                col_name,
                                resolver.dqs_dml.is_enabled(),
                            )?
                            .into_iter()
                            .map(|(name, rewritten)| RewrittenView {
                                namespace: view_namespace,
                                name,
                                sql: rewritten.sql,
                            })
                            .collect())
                        },
                    )
                };
                views_to_rewrite = rewrite_views_of(namespace, &target_db_name)?;
                // The TEMP views too, since a TEMP view can read a table of
                // any database.
                if database_id != crate::TEMP_DB_ID {
                    views_to_rewrite.extend(rewrite_views_of(
                        NamespaceRef::root_of(crate::TEMP_DB_ID),
                        "temp",
                    )?);
                }
            }
            let has_temp_rewrites = triggers_to_rewrite
                .iter()
                .any(|(namespace, _, _)| namespace.database_id == crate::TEMP_DB_ID)
                || views_to_rewrite
                    .iter()
                    .any(|view| view.namespace.database_id == crate::TEMP_DB_ID);
            let temp_schema_version = if has_temp_rewrites {
                Some(program.begin_write_on_database(crate::TEMP_DB_ID, resolver)?)
            } else {
                None
            };

            let rewritten_triggers: Vec<RewrittenTrigger> = triggers_to_rewrite
                .iter()
                .map(|(namespace, name, sql)| RewrittenTrigger {
                    namespace: *namespace,
                    name: name.clone(),
                    sql: sql.clone(),
                })
                .collect();
            let cmd_context = CmdContext::new(connection, resolver, database_id);
            let normalized_table_name =
                normalize_ident(resolver.schema().ident_rules(), table_name);
            let catalog_cmd = if rename {
                CatalogCmd::RenameColumn(RenameColumn {
                    namespace: namespace.id,
                    table: &normalized_table_name,
                    written_table_name: table_name,
                    old_name: old_column_name,
                    written_old_name: from,
                    new_name: &definition.col_name,
                    triggers: &rewritten_triggers,
                    views: &views_to_rewrite,
                    statement: input,
                })
            } else {
                CatalogCmd::AlterColumn(AlterColumn {
                    namespace: namespace.id,
                    table: &normalized_table_name,
                    written_table_name: table_name,
                    old_name: old_column_name,
                    written_old_name: from,
                    definition: &definition,
                })
            };
            resolver
                .catalog
                .dialect
                .catalog()
                .emit(program, &cmd_context, &catalog_cmd)?;

            if let Some(temp_schema_version) = temp_schema_version {
                program.emit_insn(Insn::SetCookie {
                    db: crate::TEMP_DB_ID,
                    cookie: Cookie::SchemaVersion,
                    value: temp_schema_version as i32 + 1,
                    p5: 0,
                });
            }

            if let Some(altered_table) = altered_table {
                let altered_table = Arc::new(altered_table);
                emit_column_constraints_validation(
                    program,
                    &altered_table,
                    &altered_table.columns()[column_index],
                    &definition.constraints,
                    resolver,
                    connection,
                    namespace,
                    false,
                )?;
                if rewrites_physical_layout {
                    let original_columns = original_btree.columns();
                    let source_column_by_schema_idx: Vec<Option<usize>> = altered_table
                        .columns()
                        .iter()
                        .enumerate()
                        .map(|(idx, column)| {
                            if column.is_virtual_generated() {
                                // Virtual columns don't occupy a slot in the rewritten record.
                                None
                            } else if original_columns
                                .get(idx)
                                .is_some_and(|c| c.is_virtual_generated())
                            {
                                // Newly-stored slot (the original column was virtual): no
                                // source value exists on the old row image — leave NULL.
                                None
                            } else {
                                // The cursor is opened on the original btree, so the logical
                                // index passed here is mapped to the original physical slot
                                // by `emit_column_or_rowid` via the original's logical-to-
                                // physical map. Schema order is preserved by ALTER COLUMN,
                                // so the rewritten schema_idx also identifies the same
                                // logical column in the original.
                                Some(idx)
                            }
                        })
                        .collect();
                    let layout = altered_table.column_layout()?;
                    let converted_column =
                        source_column_by_schema_idx[column_index].map(|_| column_index);
                    emit_rewrite_table_rows(
                        program,
                        original_btree.clone(),
                        &altered_table,
                        &source_column_by_schema_idx,
                        &layout,
                        converted_column,
                        resolver,
                        connection,
                        database_id,
                    )?;
                }
                emit_rewrite_table_indexes(
                    program,
                    resolver,
                    namespace,
                    &altered_table,
                    &indexes_to_rewrite,
                )?;
            }

            program.emit_insn(Insn::SetCookie {
                db: database_id,
                cookie: Cookie::SchemaVersion,
                value: schema_version as i32 + 1,
                p5: 0,
            });
            program.emit_insn(Insn::AlterColumn {
                data: Box::new(crate::vdbe::insn::AlterColumnData {
                    db: database_id,
                    namespace: namespace.id,
                    table: table_name.to_owned(),
                    column_index,
                    definition,
                    rename,
                    rewritten_triggers: triggers_to_rewrite,
                    renamed_index_methods,
                    schema_version,
                    temp_schema_version,
                }),
            });
        }
    };

    Ok(())
}

/// Applies `change` to the definition that the catalog keeps for `btree`. When the
/// catalog keeps one, also reads the new definition as a reopen would, and fails the
/// statement if that fails.
fn change_table_definition(
    btree: &mut BTreeTable,
    resolver: &Resolver,
    database_id: usize,
    change: &TableChange<'_>,
) -> Result<Option<BTreeTable>> {
    let dialect = resolver.catalog.dialect.as_ref();
    let catalog = dialect.catalog();
    catalog.change_table_definition(dialect, btree, change)?;
    resolver.with_schema(database_id, |schema| {
        catalog.own_definition_as_loaded(dialect, schema, btree)
    })
}

/// Translates `ALTER COLUMN ... SET/DROP DEFAULT` and `SET/DROP NOT NULL`. SET NOT NULL
/// first reads the rows of the table, and fails if one has a NULL in the column.
#[expect(clippy::too_many_arguments)]
fn translate_change_column(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    mut btree: BTreeTable,
    column_name: &str,
    change: ast::ColumnChange,
    input: &str,
    stored_names: StoredNames,
    schema_version: u32,
) -> Result<()> {
    let database_id = namespace.database_id;
    let dialect = &resolver.catalog.dialect;
    dialect
        .checks()
        .check_column_change(&btree, column_name, &change)?;
    let Some((column_index, old)) = btree.get_column(column_name) else {
        return Err(LimboError::UndefinedColumn(format!(
            "no such column: \"{column_name}\""
        )));
    };
    if matches!(change, ast::ColumnChange::SetNotNull) && old.notnull() {
        return Ok(());
    }
    // The stored text gets the schema of each function that the DEFAULT calls.
    resolver.typing.keep_written_calls();
    if let ast::ColumnChange::SetDefault(default) = &change {
        let mut column = old.clone();
        column.default = Some(default.clone());
        column.default_bound = None;
        column.bind_default(resolver)?;
    }
    let statement = statement_with_call_schemas(input, resolver)?;
    let stored_change = TableChange::Alter {
        statement: &statement,
        names: stored_names,
    };
    let Some(read) = change_table_definition(&mut btree, resolver, database_id, &stored_change)?
    else {
        return Err(LimboError::NotSupported(
            "ALTER COLUMN of a table that has no stored text of the dialect".to_string(),
        ));
    };
    let column = read.columns()[column_index].clone();
    btree.columns_mut()[column_index] = column.clone();
    if matches!(change, ast::ColumnChange::SetNotNull) {
        program.flags.set_checks_existing_rows(true);
        emit_column_constraints_validation(
            program,
            &btree,
            &column,
            &[],
            resolver,
            connection,
            namespace,
            true,
        )?;
    }

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::ChangeColumn(ChangeColumn {
            namespace: namespace.id,
            name: &btree.name.key(),
            table: &btree,
            column_index,
            change: &change,
            statement: input,
        }),
    )?;
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });
    program.emit_insn(Insn::SetColumn {
        data: Box::new(SetColumnData {
            db: database_id,
            namespace: namespace.id,
            table: btree.name.as_str().to_owned(),
            column_index,
            column,
            check_constraints: btree.check_constraints.to_vec(),
            foreign_keys: btree.foreign_keys.to_vec(),
            stored_definition: btree.stored_definition,
        }),
    });
    Ok(())
}

/// Translates `ALTER TABLE ... ADD CONSTRAINT` of a UNIQUE, FOREIGN KEY or
/// CHECK constraint. First, the statement checks the rows of the table. A row
/// that breaks the constraint causes an error, and the table does not change.
/// Then `Insn::AddConstraint` gives the table in the schema the constraints
/// that a load of the new table SQL reads. For a UNIQUE constraint, it also
/// adds the automatic index.
///
/// ParseSchema of the new schema rows cannot do this last step. A load pairs
/// the automatic indexes of a table with its UNIQUE constraints only when it
/// reads all of them.
#[expect(clippy::too_many_arguments)]
fn translate_add_constraint(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    mut btree: BTreeTable,
    table_indexes: &[Arc<Index>],
    constraint: ast::NamedTableConstraint,
    input: &str,
    stored_names: StoredNames,
    schema_version: u32,
) -> Result<()> {
    program.flags.set_checks_existing_rows(true);
    let database_id = namespace.database_id;
    // The stored text qualifies each function that a CHECK calls.
    resolver.typing.keep_written_calls();
    let mut automatic_index = None;
    let mut automatic_index_data = None;
    // The position in `btree.unique_sets` of the set of a new UNIQUE
    // constraint.
    let mut new_set_position = None;
    match &constraint.constraint {
        ast::TableConstraint::Unique { .. } => {
            let set = UniqueSet::from_table_constraint(&constraint)?;
            let (index, automatic) = emit_unique_index_of_added_set(
                program,
                resolver,
                namespace,
                &btree,
                &set,
                table_indexes,
            )?;
            new_set_position = Some(btree.unique_sets.len());
            btree.unique_sets.push(set);
            automatic_index_data = Some((index, automatic.root_reg));
            automatic_index = Some(automatic);
        }
        ast::TableConstraint::ForeignKey { columns, .. } => {
            schema::check_foreign_key_columns_exist(&btree, columns)?;
            let dialect = &resolver.catalog.dialect;
            let fk = Arc::new(ForeignKey::from_table_constraint(
                btree.name.as_str(),
                &constraint,
                next_foreign_key_decl_order(&btree),
                dialect.facts().schema.supports_namespaces,
                btree.name.rules(),
                dialect.facts().foreign_keys.column_count_check,
            )?);
            // As for CREATE TABLE, the dialect decides what to do with a
            // foreign key if its parent table or columns cannot be its key.
            dialect.checks().check_foreign_key_target(&|| {
                schema::foreign_key_target_problem(&fk, &btree, false, namespace, resolver)
            })?;
            schema::check_references_privilege(&fk, database_id, resolver, connection)?;
            // PostgreSQL checks the privilege before the types.
            resolver.with_schema(database_id, |s| {
                let typer = dialect.typer(Some(s));
                let Some(parent) = s.get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
                else {
                    return Ok(());
                };
                schema::check_foreign_key_column_types(typer, &fk, &btree, &parent)
            })?;
            // The check uses a copy of the table with only the new foreign key,
            // so that it finds the parent rows of that key only. The statement
            // checks the rows also when writes do not check foreign keys. A row
            // without a parent breaks the constraint that the statement adds.
            let mut child = btree.clone();
            child.foreign_keys = crate::alloc::try_vec![fk.clone()]?;
            let child = Arc::new(child);
            let items = resolver.with_schema(database_id, |s| {
                s.resolved_fks_for_check(namespace.id, &child)
            })?;
            emit_check_of_child(
                program,
                resolver,
                database_id,
                &child,
                &items,
                |program, item, columns, _| {
                    let regs = item
                        .child_pos
                        .iter()
                        .map(|&pos| columns.to_column_reg(pos))
                        .collect();
                    let info = fk_constraint_info(program, resolver, &child, &fk, regs)?;
                    emit_fk_restrict_halt(program, Some(Box::new(info)))
                },
            )?;
            btree.foreign_keys.push(fk);
        }
        ast::TableConstraint::Check { expr, source } => {
            let mut resolved_table = btree.clone();
            resolved_table.prepare_generated_columns()?;
            let resolved_table = Arc::new(resolved_table);
            // As in CREATE TABLE, `bind_self_reference` refuses what a CHECK
            // cannot have, such as a name that is not a column of the table.
            let mut bound_expr = expr.as_ref().clone();
            bind_self_reference(
                &mut bound_expr,
                &Table::BTree(resolved_table.clone()),
                TableInternalId::SELF_TABLE,
                namespace,
                SelfReference::Check,
                resolver,
            )?;
            // CREATE TABLE compares the types of the two sides of each
            // comparison in a CHECK of a STRICT table. Only the PostgreSQL
            // translator makes ADD CONSTRAINT, and a dialect with a typer has
            // no STRICT tables. A dialect that can add a CHECK to a STRICT
            // table must add the check here.
            turso_assert!(
                !btree.is_strict,
                "ADD CHECK does not compare the types in a CHECK of a STRICT table"
            );
            let mut check =
                CheckConstraint::new(constraint.name.as_ref(), expr, source.as_deref(), None);
            // The constraint is not in the schema yet, so the check of the
            // rows uses the expression that this statement bound.
            check.bound = Some(bound_expr);
            emit_loop_over_table_rows(
                program,
                &resolved_table,
                resolver,
                database_id,
                |program, columns, rowid_reg| {
                    emit_check_of_row(
                        program,
                        std::slice::from_ref(&check),
                        &resolved_table,
                        columns,
                        rowid_reg,
                        resolver,
                        connection,
                        namespace,
                    )
                },
            )?;
            btree.check_constraints.push(check);
        }
        // The frontend refuses ADD PRIMARY KEY before core gets the statement.
        ast::TableConstraint::PrimaryKey { .. } => {
            crate::bail_parse_error!("ALTER TABLE ADD PRIMARY KEY is not supported")
        }
    }
    // The schema gets the constraints as a load of the new table SQL reads them
    // (`Catalog::add_stored_row`). Then the schema does not change at the
    // next load. The load parses the SQL and then resolves the types. When it
    // resolves the types, it drops the UNIQUE set of a PRIMARY KEY that becomes
    // the rowid.
    let statement = statement_with_call_schemas(input, resolver)?;
    let stored_change = TableChange::Alter {
        statement: &statement,
        names: stored_names,
    };
    let dialect = resolver.catalog.dialect.as_ref();
    let catalog = dialect.catalog();
    catalog.change_table_definition(dialect, &mut btree, &stored_change)?;
    let stored_table_name = resolver.mangle_name(namespace, btree.name.as_str());
    let loaded = resolver.with_schema(database_id, |schema| {
        catalog.table_as_loaded(dialect, schema, &btree, &stored_table_name)
    })?;

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::AddConstraint(AddConstraint {
            namespace: namespace.id,
            name: &btree.name.key(),
            table: &btree,
            constraint_name: constraint.name.as_ref().map(|name| name.as_str()),
            automatic_index: automatic_index.as_ref(),
            unique_set: new_set_position.map(|position| &btree.unique_sets[position]),
            statement: input,
        }),
    )?;
    cmd_context.close_sqlite_schema_cursor(program);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });
    program.emit_insn(Insn::AddConstraint {
        data: Box::new(AddConstraintData {
            db: database_id,
            namespace: namespace.id,
            table: btree.name.as_str().to_owned(),
            unique_sets: loaded.unique_sets,
            foreign_keys: loaded.foreign_keys,
            check_constraints: loaded.check_constraints,
            automatic_index: automatic_index_data,
            stored_definition: btree.stored_definition,
        }),
    });
    Ok(())
}

/// Creates the automatic index of the UNIQUE constraint `set` that ALTER
/// TABLE adds to `table`, and fills it from the rows of the table. Two rows
/// with the same key fail the statement. Returns the index, without its
/// root page, and the name and root page register of the index.
fn emit_unique_index_of_added_set(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &BTreeTable,
    set: &UniqueSet,
    table_indexes: &[Arc<Index>],
) -> Result<(Arc<Index>, AutomaticIndex)> {
    if !table.has_rowid {
        crate::bail_parse_error!(
            "ALTER TABLE ADD CONSTRAINT UNIQUE on a WITHOUT ROWID table is not supported"
        );
    }
    let schema = resolver.schema();
    // For ALTER TABLE, PostgreSQL's transformIndexConstraint does not look
    // for the keys in the table. It compares each key with the earlier keys,
    // and DefineIndex looks for the keys later. So `ADD UNIQUE (zz, zz)`
    // without a column `zz` fails for the repeated name.
    let checks = resolver.catalog.dialect.checks();
    for (position, key) in set.columns.iter().enumerate() {
        if set.names_before(position, table.name.rules()) {
            checks.check_repeated_key_column(&key.name, set.is_primary_key)?;
        }
    }
    let mut columns = crate::alloc::Vec::try_with_capacity_ext(set.columns.len())?;
    for key in &set.columns {
        let Some((position, column)) = table.get_column(&key.name) else {
            crate::bail_error!(UndefinedColumn, "no such column: {}", key.name);
        };
        // The automatic index is an index like the index of CREATE INDEX, so it
        // accepts the same columns.
        check_index_key_column_type(column, resolver, program.is_mvcc_enabled())?;
        columns.try_push((position, key.sort_order))?;
    }
    // A load of the table text keeps only the first of two UNIQUE or PRIMARY
    // KEY constraints with the same columns. If the table has two such
    // constraints, the second constraint loses its index at the next load. For
    // this reason, the code compares the new set with the constraints as the
    // load reads them. In that list, a PRIMARY KEY that becomes the rowid
    // because of its type is still a constraint.
    let stored_table_name = resolver.mangle_name(namespace, table.name.as_str());
    let dialect = resolver.catalog.dialect.as_ref();
    let loaded = dialect
        .catalog()
        .table_as_loaded(dialect, schema, table, &stored_table_name)?;
    if loaded
        .unique_sets
        .iter()
        .any(|other| other.has_same_columns(set, table.name.rules()))
    {
        crate::bail_error!(
            NotSupported,
            "a UNIQUE constraint with the columns of another UNIQUE or PRIMARY KEY constraint of the table is not supported"
        );
    }

    let mangled_table_name = resolver.mangle_name(namespace, &table.name.key());
    // The name of the index in the schema, and its name for the catalog
    // command, which writes the schema row.
    let (index_name, automatic_index_name) = match table.constraint_index_name {
        ConstraintIndexName::TableAndNumber => {
            // SQLite numbers the automatic indexes of a table from 1, in the
            // order of its UNIQUE and PRIMARY KEY constraints. The new
            // constraint is the last one, so its index gets the next number.
            let mut number = table_indexes
                .iter()
                .filter(|index| index.enforces_constraint())
                .count()
                + 1;
            let row_name = |number: usize| {
                format!("{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{stored_table_name}_{number}")
            };
            while resolver.with_schema(namespace.database_id, |s| {
                s.get_object_type(namespace.id, &row_name(number)).is_some()
            }) {
                number += 1;
            }
            (
                row_name(number),
                format!("{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{mangled_table_name}_{number}"),
            )
        }
        ConstraintIndexName::OfConstraint => {
            (set.index_name().to_owned(), set.index_name().to_owned())
        }
    };

    let root_reg = program.alloc_register();
    program.emit_insn(Insn::CreateBtree {
        db: namespace.database_id,
        root: root_reg,
        flags: CreateBTreeFlags::new_index(),
    });
    let index = Arc::new(Index::automatic_from_unique(
        table,
        (index_name, 0),
        columns,
        set.conflict_clause,
        &set.columns,
        set.constraint_name.clone(),
        resolver.catalog.dialect.typer(Some(resolver.schema())),
    )?);
    let index_cursor_id = program.alloc_cursor_index(None, &index)?;
    emit_refill_index(
        program,
        resolver,
        namespace,
        &Arc::new(table.clone()),
        &index,
        index_cursor_id,
        RegisterOrLiteral::Register(root_reg),
        None,
    )?;
    Ok((
        index,
        AutomaticIndex {
            name: automatic_index_name,
            root_reg,
        },
    ))
}

/// The CHECK constraints in `constraints`, the definition of `column`.
fn column_checks(
    column: &Column,
    constraints: &[ast::NamedColumnConstraint],
) -> Vec<CheckConstraint> {
    constraints
        .iter()
        .filter_map(|c| {
            if let ast::ColumnConstraint::Check { expr, source } = &c.constraint {
                Some(CheckConstraint::new(
                    c.name.as_ref(),
                    expr,
                    source.as_deref(),
                    Some(column.name.as_str()),
                ))
            } else {
                None
            }
        })
        .collect()
}

/// Binds `checks`, the CHECK constraints of a column that ALTER TABLE adds or
/// changes, to `table`. They are not in the schema yet, so this statement
/// binds them with the binder of a table copy.
fn bind_column_checks(
    table: &BTreeTable,
    checks: Vec<CheckConstraint>,
    namespace: NamespaceRef,
    resolver: &Resolver,
) -> Result<crate::alloc::Vec<CheckConstraint>> {
    let mut table = table.clone();
    table.check_constraints.clear();
    table.check_constraints.try_extend(checks)?;
    table.bind_expressions(namespace, resolver)?;
    Ok(table.check_constraints)
}

/// Emits a loop over the rows of `table`. For each row, the loop reads the
/// columns, computes the virtual generated columns, and then runs the bytecode
/// that `body` emits. `body` gets the registers of the columns of the row and
/// the register of its rowid.
fn emit_loop_over_table_rows(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    resolver: &Resolver,
    database_id: usize,
    body: impl FnOnce(&mut ProgramBuilder, &DmlColumnContext, usize) -> Result<()>,
) -> Result<()> {
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(table.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id,
        root_page: table.root_page,
        db: database_id,
    });

    // This loop does not use `ProgramBuilder::cursor_loop`, because that loop
    // ends at a row with a NULL rowid. A row of a WITHOUT ROWID table has no
    // rowid.
    let skip_label = program.allocate_label();
    let loop_start = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id,
        pc_if_empty: skip_label,
    });
    program.preassign_label_to_next_insn(loop_start);

    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::RowId {
        cursor_id,
        dest: rowid_reg,
    });

    let layout = table.column_layout()?;
    let base_dest_reg = program.alloc_registers(layout.column_count());
    for (idx, table_column) in table.columns().iter().enumerate() {
        if table_column.is_virtual_generated() || table_column.is_rowid_alias() {
            continue;
        }
        emit_stored_column(
            program,
            cursor_id,
            idx,
            layout.to_register(base_dest_reg, idx),
        );
    }

    let dml_ctx = DmlColumnContext::layout(table.columns(), base_dest_reg, rowid_reg, layout);
    compute_virtual_columns(
        program,
        &table.columns_topo_sort()?,
        &dml_ctx,
        resolver,
        table,
    )?;
    body(program, &dml_ctx, rowid_reg)?;

    program.emit_insn(Insn::Next {
        cursor_id,
        pc_if_next: loop_start,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// Emits the CHECK constraints `checks` of `table` for one row. `columns` gives
/// the registers of the columns of the row. A CHECK that fails stops the
/// statement, as for an INSERT with ABORT.
#[expect(clippy::too_many_arguments)]
fn emit_check_of_row(
    program: &mut ProgramBuilder,
    checks: &[CheckConstraint],
    table: &Arc<BTreeTable>,
    columns: &DmlColumnContext,
    rowid_reg: usize,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
) -> Result<()> {
    let joined_table = Table::BTree(table.clone());
    let table_references = TableReferences::new(
        vec![JoinedTable {
            op: Operation::default_scan_for(&joined_table),
            unmatched_right_rows_plan: None,
            table: joined_table,
            identifier: table.name.compact_key(),
            has_alias: false,
            internal_id: program.table_reference_counter.next(),
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace,
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        }],
        vec![],
    );
    let mut check_resolver = resolver.fork();
    let skip_row_label = program.allocate_label();
    emit_check_constraints(
        program,
        checks,
        &mut check_resolver,
        table,
        rowid_reg,
        table
            .columns()
            .iter()
            .enumerate()
            .map(|(idx, col)| (col, columns.to_column_reg(idx))),
        connection,
        ast::ResolveType::Abort,
        skip_row_label,
        &table_references,
    )
}

/// Translates `ALTER TABLE name OWNER TO role`, and the same for the other
/// relation kinds: the dialect records the new owner in its own schema
/// state, and moves what the relation owns with it, such as the sequences
/// of a table's serial columns. As in PostgreSQL, a table's indexes change
/// owner with the table, because they belong to it, and `ALTER INDEX ...
/// OWNER TO` changes nothing, because an index is owned by its table.
/// `ALTER TABLE` accepts every relation kind; the other forms refuse a
/// relation of another kind.
///
/// [`crate::translate::roles::check_statement_privileges`] lets a superuser
/// run it, and the owner when it names a role it may set.
fn translate_alter_owner(
    qualified_name: &ast::QualifiedName,
    kind: RelationKind,
    role: &ast::RoleSpec,
    if_exists: bool,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let normalized_name = normalize_ident(
        resolver.schema().ident_rules(),
        qualified_name.name.as_str(),
    );
    let Some((namespace, existing_kind)) =
        owned_relation(resolver, qualified_name, &normalized_name)
    else {
        if if_exists {
            return Ok(());
        }
        crate::bail_error!(
            UndefinedTable,
            "relation \"{normalized_name}\" does not exist"
        );
    };
    if namespace.database_id != crate::MAIN_DB_ID {
        crate::bail_parse_error!("permission denied: \"{normalized_name}\" is a system catalog");
    }
    // ALTER TABLE accepts every relation kind, as in PostgreSQL; the other
    // forms want their own.
    if kind != RelationKind::Table && existing_kind != kind {
        crate::bail_parse_error!("\"{normalized_name}\" is not {}", kind.with_article());
    }
    // The dialect decides what goes with the relation, such as a table's
    // indexes, and whose an index's owner is.
    let owner = NewOwner::Role(role.clone());
    let statement = AccessStatement::ChangeOwner {
        namespace: namespace.id,
        name: &normalized_name,
        owner: &owner,
    };

    program.begin_write_on_database(crate::MAIN_DB_ID, resolver)?;
    let cmd_context = CmdContext::new(connection, resolver, namespace.database_id);
    resolver
        .catalog
        .dialect
        .catalog()
        .emit_access(program, &cmd_context, &statement)?;
    schema::emit_schema_cookie(resolver, program);
    Ok(())
}

/// The namespace and kind of the relation `qualified_name` names: a table,
/// view, materialized view, sequence or index, whichever exists. None when
/// none does.
pub(super) fn owned_relation(
    resolver: &Resolver,
    qualified_name: &ast::QualifiedName,
    normalized_name: &str,
) -> Option<(NamespaceRef, RelationKind)> {
    let namespace = if qualified_name.namespace.is_some() {
        resolver.resolve_namespace(qualified_name).ok()?
    } else {
        resolver
            .find_existing_table(qualified_name)
            .ok()
            .flatten()
            .or_else(|| resolver.find_existing_index(qualified_name).ok().flatten())
            .or_else(|| resolver.find_existing_sequence(normalized_name))?
    };
    resolver
        .with_schema(namespace.database_id, |schema| {
            schema.relation_kind(namespace.id, normalized_name)
        })
        .map(|kind| (namespace, kind))
}

/// The declaration order of the foreign key that ALTER TABLE ADD CONSTRAINT
/// adds to `table`. The new key comes after the keys that the table has. The
/// stored SQL writes it after the other FOREIGN KEY table constraints, so a
/// load of the SQL gives it the same place.
fn next_foreign_key_decl_order(table: &BTreeTable) -> usize {
    table
        .foreign_keys
        .iter()
        .map(|fk| fk.decl_order)
        .max()
        .map_or(0, |order| order + 1)
}

/// Reject ALTER TABLE on a plain or materialized view with SQLite's messages
/// (sqlite3AlterRenameTable, sqlite3AlterBeginAddColumn and isRealTable in
/// alter.c). ALTER COLUMN has no SQLite equivalent and uses the RENAME TO
/// message.
fn reject_alter_of_view(
    alter_table: &ast::AlterTableBody,
    table_name: &str,
    resolver: &Resolver,
    namespace: NamespaceRef,
) -> Result<()> {
    let is_view = resolver.with_schema(namespace.database_id, |s| {
        s.get_view(namespace.id, table_name).is_some()
            || s.materialized_view_exists(namespace.id, table_name)
    });
    if !is_view {
        return Ok(());
    }
    let view_name = normalize_ident(resolver.schema().ident_rules(), table_name);
    match alter_table {
        ast::AlterTableBody::RenameTo(_)
        | ast::AlterTableBody::AlterColumn { .. }
        | ast::AlterTableBody::ChangeColumn { .. } => {
            crate::bail_parse_error!("view {view_name} may not be altered")
        }
        ast::AlterTableBody::AddColumn(_) => {
            crate::bail_parse_error!("Cannot add a column to a view")
        }
        ast::AlterTableBody::RenameColumn { .. } => {
            crate::bail_parse_error!("cannot rename columns of view \"{view_name}\"")
        }
        ast::AlterTableBody::DropColumn(_) => {
            crate::bail_parse_error!("cannot drop column from view \"{view_name}\"")
        }
        // SQLite has no ADD CONSTRAINT. The message is the one that ENABLE
        // ROW LEVEL SECURITY gives for a view.
        ast::AlterTableBody::AddConstraint(_) => {
            crate::bail_parse_error!("\"{view_name}\" is not a table")
        }
        // These are translated before this check runs.
        ast::AlterTableBody::OwnerTo { .. }
        | ast::AlterTableBody::EnableRowSecurity
        | ast::AlterTableBody::DisableRowSecurity => Ok(()),
    }
}

/// Refuse an ALTER COLUMN that changes how an indexed column sorts, such as
/// `blob` to `numeric` or `COLLATE NOCASE` to no collation. An index keeps
/// the order it was created with until the schema is read again, so the
/// rows written in between would be in a different order from the one the
/// index is read in after a reopen.
fn reject_change_of_indexed_column_order(
    original_table: &BTreeTable,
    rewritten_table: &BTreeTable,
    indexes: &[Arc<Index>],
    column_index: usize,
    namespace: NamespaceRef,
    resolver: &Resolver,
) -> Result<()> {
    let schema = resolver.schema();
    let dialect = resolver.catalog.dialect.as_ref();
    let column_name = original_table.columns()[column_index].name.as_str();
    let new_column = &rewritten_table.columns()[column_index];
    // Bind a key expression over a typed column to the new table, so it gets the new type.
    let typed_table = new_column
        .value_type()
        .is_some()
        .then(|| Table::BTree(Arc::new(rewritten_table.clone())));
    for index in indexes {
        for index_column in index.columns.iter() {
            let order_changes = if index_column.pos_in_table == column_index {
                // After a reopen the index column takes the new column's order. A COLLATE that
                // the index names stays.
                index_column.collation
                    != crate::translate::index::column_key_collation(
                        new_column,
                        index_column.explicit_collation(),
                        dialect.typer(Some(schema)),
                        Some(&resolver.catalog),
                    )?
            } else if let (Some(key), Some(table)) = (index_column.expression(), &typed_table) {
                // Only a key that sorts by its stored value is accepted, so the order does not
                // change.
                let mut key = key.clone();
                bind_self_reference(
                    &mut key,
                    table,
                    TableInternalId::SELF_TABLE,
                    namespace,
                    SelfReference::IndexExpression,
                    resolver,
                )?;
                check_typed_index_key(index_column, Some(&key), rewritten_table, resolver)?;
                false
            } else {
                false
            };
            if order_changes {
                return Err(LimboError::ParseError(format!(
                    "cannot ALTER COLUMN \"{column_name}\": it changes how the column sorts, and index {} is sorted by it",
                    index.name.as_str()
                )));
            }
        }
    }
    Ok(())
}

// Return the indexes whose persisted entries may become stale after ALTER COLUMN,
// rewritten to match the post-ALTER table metadata. We consider both the old and
// new generated-column dependency graphs so direct indexes, expression indexes,
// partial-index WHERE clauses, and indexes on dependent generated columns are
// rebuilt when their computed keys can change.
// Example: `x NUMERIC -> y TEXT` requires rebuilding `INDEX ON t(x)` with TEXT
// keys; `g AS ('old:' || a) -> g AS ('new:' || a)` requires rebuilding
// `INDEX ON t(g)` even though `g` is virtual and table rows are not rewritten.
// `row_id_names` are the names of a row id of the dialect.
fn indexes_affected_by_column_rewrite(
    original_table: &BTreeTable,
    rewritten_table: &BTreeTable,
    indexes: &[Arc<Index>],
    column_index: usize,
    row_id_names: &[&str],
) -> Result<Vec<Arc<Index>>> {
    let mut affected_columns = original_table.columns_affected_by_update([column_index])?;
    affected_columns.union_with(&rewritten_table.columns_affected_by_update([column_index])?)?;
    let affected_names = affected_column_names(original_table, rewritten_table, &affected_columns);
    let old_column_name = original_table.columns()[column_index].name.as_str();
    let new_column_name = rewritten_table.columns()[column_index].name.as_str();

    Ok(indexes
        .iter()
        .filter(|index| {
            index_references_rewritten_column(index.as_ref(), &affected_columns, &affected_names)
        })
        .map(|index| {
            rewrite_index_for_column_rewrite(
                index.as_ref(),
                rewritten_table,
                old_column_name,
                new_column_name,
                row_id_names,
            )
        })
        .collect())
}

fn affected_column_names(
    original_table: &BTreeTable,
    rewritten_table: &BTreeTable,
    affected_columns: &ColumnMask,
) -> HashSet<String> {
    let mut names = HashSet::default();
    for table in [original_table, rewritten_table] {
        for (idx, column) in table.columns().iter().enumerate() {
            if affected_columns.get(idx) {
                names.insert(normalize_ident(original_table.name.rules(), &column.name));
            }
        }
    }
    names
}

// Return true if this index observes any column whose value may change under the
// rewritten table schema. Direct index columns are checked by column position,
// while expression-index terms and partial-index WHERE clauses are checked by
// resolving their column dependencies.
// Example: `INDEX ON t(z) WHERE typeof(x) = 'text'` must be rebuilt when
// `x NUMERIC -> y TEXT`, even though `x` is not part of the stored index key.
fn index_references_rewritten_column(
    index: &Index,
    affected_columns: &ColumnMask,
    affected_names: &HashSet<String>,
) -> bool {
    for column in &index.columns {
        if column.pos_in_table != EXPR_INDEX_SENTINEL && affected_columns.get(column.pos_in_table) {
            return true;
        }
        if let Some(expr) = &column.expr {
            if expr_references_any_affected_column(index.name.rules(), expr, affected_names) {
                return true;
            }
        }
    }

    index.where_clause.as_ref().is_some_and(|expr| {
        expr_references_any_affected_column(index.name.rules(), expr, affected_names)
    })
}

fn expr_references_any_affected_column(
    rules: &dyn crate::schema::ident::IdentRules,
    expr: &ast::Expr,
    affected_names: &HashSet<String>,
) -> bool {
    collect_column_dependencies_of_expr(rules, expr)
        .iter()
        .any(|name| affected_names.contains(name))
}

// Build the post-ALTER index metadata used when refilling an affected index.
// Expression-index terms and partial-index WHERE clauses need identifier
// rewrites, while direct index columns need to be refreshed from the rewritten
// table so renamed columns and generated-column expressions stay in sync.
// Example: after `x NUMERIC -> y TEXT`, `INDEX ON t(typeof(x)) WHERE x IS NOT NULL`
// must be refilled as `INDEX ON t(typeof(y)) WHERE y IS NOT NULL`.
// `row_id_names` are the names of a row id of the dialect.
fn rewrite_index_for_column_rewrite(
    index: &Index,
    rewritten_table: &BTreeTable,
    old_column_name: &str,
    new_column_name: &str,
    row_id_names: &[&str],
) -> Arc<Index> {
    // A name of the row id in double quotes is no string in the WHERE clause
    // when the table has a row id, see [rename_identifiers]. An index
    // expression cannot read the row id, so there such a name is a string.
    let row_id_names = if rewritten_table.has_rowid {
        row_id_names
    } else {
        &[]
    };
    let mut rewritten_index = index.clone();
    for column in &mut rewritten_index.columns {
        if let Some(expr) = &mut column.expr {
            rename_identifiers(
                rewritten_table.name.rules(),
                expr.as_mut(),
                old_column_name,
                new_column_name,
                &[],
            );
            if column.pos_in_table == EXPR_INDEX_SENTINEL {
                column.name = expr.to_string();
            }
        }

        if column.pos_in_table != EXPR_INDEX_SENTINEL {
            let table_column = &rewritten_table.columns()[column.pos_in_table];
            column.name = normalize_ident(rewritten_table.name.rules(), &table_column.name);
            column.default.clone_from(&table_column.default);
            column.expr = table_column
                .generated_expr()
                .map(|expr| Box::new(expr.clone()));
        }
    }

    if let Some(where_clause) = &mut rewritten_index.where_clause {
        rename_identifiers(
            rewritten_table.name.rules(),
            where_clause,
            old_column_name,
            new_column_name,
            row_id_names,
        );
    }

    Arc::new(rewritten_index)
}

fn validate_indexes_can_be_rewritten(
    indexes: &[Arc<Index>],
    column_name: &str,
    connection: &Arc<crate::Connection>,
    database_id: usize,
) -> Result<()> {
    if !indexes.is_empty() && database_uses_mvcc(connection, database_id) {
        return Err(LimboError::ParseError(format!(
            "cannot ALTER COLUMN \"{column_name}\": rebuilding affected indexes is not supported in MVCC mode"
        )));
    }

    for index in indexes {
        if !index.has_rowid {
            return Err(LimboError::ParseError(format!(
                "cannot ALTER COLUMN \"{column_name}\": rebuilding affected indexes is not supported for WITHOUT ROWID tables"
            )));
        }
        if index
            .index_method
            .as_ref()
            .is_some_and(|method| !method.definition().backing_btree)
        {
            return Err(LimboError::ParseError(format!(
                "cannot ALTER COLUMN \"{column_name}\": rebuilding affected custom index {} is not supported",
                index.name.as_str()
            )));
        }
    }
    Ok(())
}

fn strict_column_type_changed(old: &Column, new: &Column) -> bool {
    match (
        StrictType::named(&old.ty_str),
        StrictType::named(&new.ty_str),
    ) {
        (Some(old_type), Some(new_type)) => old_type != new_type,
        // Rewriting re-checks every row, so a name that is not a STRICT type never skips
        // the check.
        (None, _) | (_, None) => true,
    }
}

fn emit_rewrite_table_indexes(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    rewritten_table: &Arc<BTreeTable>,
    indexes: &[Arc<Index>],
) -> Result<()> {
    for index in indexes {
        let index_cursor_id = program.alloc_cursor_index(None, index)?;
        emit_refill_index(
            program,
            resolver,
            namespace,
            rewritten_table,
            index,
            index_cursor_id,
            RegisterOrLiteral::Literal(index.root_page),
            Some(index.root_page),
        )?;
    }
    Ok(())
}

/// Rewrite every row in `original_btree` into the physical layout of `rewritten_table`.
///
/// `source_column_by_schema_idx` is indexed by the rewritten table's schema order. Each
/// entry is either the physical column index to read from the old row image or `None`
/// for virtual generated columns, which are omitted from the stored record entirely.
///
/// `converted_column` is checked and encoded for its type the way INSERT does it. If it
/// has no source column (a column added by ADD COLUMN), its default is stored instead.
#[expect(clippy::too_many_arguments)]
fn emit_rewrite_table_rows(
    program: &mut ProgramBuilder,
    original_btree: Arc<BTreeTable>,
    rewritten_table: &BTreeTable,
    source_column_by_schema_idx: &[Option<usize>],
    layout: &ColumnLayout,
    converted_column: Option<usize>,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    database_id: usize,
) -> Result<()> {
    turso_assert_eq!(
        source_column_by_schema_idx.len(),
        rewritten_table.columns().len()
    );

    let non_virtual_column_count = layout.num_non_virtual_cols();
    let root_page = rewritten_table.root_page;
    let table_name = rewritten_table.name.key();
    let affinity_str = non_virtual_affinity_str(rewritten_table);
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(original_btree));

    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: RegisterOrLiteral::Literal(root_page),
        db: database_id,
    });

    program.cursor_loop(cursor_id, |program, rowid| -> Result<()> {
        // Initialize all destination slots to NULL so that columns without a
        // source value (e.g. when a virtual generated column becomes stored,
        // there is no pre-existing value on the old row image) default to NULL.
        let base_dest_reg = program.alloc_registers_and_init_w_null(non_virtual_column_count);
        for (schema_idx, source_column_idx) in source_column_by_schema_idx.iter().enumerate() {
            let Some(source_column_idx) = source_column_idx else {
                continue;
            };

            emit_stored_column(
                program,
                cursor_id,
                *source_column_idx,
                layout.to_register(base_dest_reg, schema_idx),
            );
        }

        if let Some(column_index) = converted_column {
            // Computed again for each row, so that e.g. gen_random_uuid() gives
            // each row its own value. Not hoisted because the conversion below
            // rewrites the register in place.
            if source_column_by_schema_idx[column_index].is_none() {
                let default = crate::translate::insert::bound_column_default(
                    &rewritten_table.columns()[column_index],
                    resolver,
                )?
                .expect("a rewritten column without a source value must have a default");
                let default = default.as_ref();
                translate_expr_no_constant_opt(
                    program,
                    None,
                    default,
                    layout.to_register(base_dest_reg, column_index),
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
            }
            if rewritten_table.is_strict {
                emit_strict_column_conversion(
                    program,
                    resolver,
                    rewritten_table,
                    base_dest_reg,
                    layout,
                )?;
            }
        }

        let record = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(base_dest_reg),
            count: to_u32(non_virtual_column_count),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: Some(affinity_str.clone()),
        });

        if database_uses_mvcc(connection, database_id) {
            program.emit_insn(Insn::Delete {
                cursor_id,
                table_name: table_name.as_str().into(),
                is_part_of_update: true,
            });
        }

        program.emit_insn(Insn::Insert {
            cursor: cursor_id,
            key_reg: rowid,
            record_reg: record,
            flag: crate::vdbe::insn::InsertFlags(0),
            table_name: table_name.as_str().into(),
        });
        Ok(())
    })
}

/// Convert the stored value of the altered column the same way INSERT
/// converts a new value: check it against the new type.
fn emit_strict_column_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    rewritten_table: &BTreeTable,
    start_reg: usize,
    layout: &ColumnLayout,
) -> Result<()> {
    let rewritten_table = Arc::new(rewritten_table.clone());

    crate::translate::emitter::new_values::emit_input_conversion(
        program,
        resolver,
        &rewritten_table,
        start_reg,
        layout,
        crate::translate::emitter::new_values::StatementValues::Part,
    )?;
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: layout.num_non_virtual_cols(),
        check_generated: false,
        table_reference: rewritten_table,
    });
    Ok(())
}

fn non_virtual_affinity_str(table: &BTreeTable) -> CompactString {
    table
        .columns()
        .iter()
        .filter(|col| !col.is_virtual_generated())
        .map(|col| col.affinity().aff_mask())
        .collect()
}

#[expect(clippy::too_many_arguments)]
fn translate_rename_virtual_table(
    program: &mut ProgramBuilder,
    vtab: Arc<VirtualTable>,
    old_name: &str,
    new_name: &ast::Name,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    input: &str,
) -> Result<()> {
    let new_name_norm = normalize_ident(resolver.schema().ident_rules(), new_name.as_str());
    let database_id = namespace.database_id;
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_operation()?;
    let vtab_cur = program.alloc_cursor_id(CursorType::VirtualTable(vtab));
    program.emit_insn(Insn::VOpen {
        cursor_id: vtab_cur,
    });

    let new_name_reg = program.emit_string8_new_reg(new_name_norm.clone());
    program.emit_insn(Insn::VRename {
        cursor_id: vtab_cur,
        new_name_reg,
    });
    let old_name_norm = normalize_ident(resolver.schema().ident_rules(), old_name);
    // As in SQLite, the TEMP triggers and views that name the table get the
    // new name too, and a trigger that names a missing table stops the
    // rename, as for a table.
    let temp_changes = temp_changes_of_renamed_table(
        program,
        resolver,
        connection,
        namespace,
        old_name,
        new_name.as_str(),
    )?;
    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::RenameTable(RenameTable {
            namespace: namespace.id,
            old_name: &old_name_norm,
            new_name: &new_name_norm,
            written_old_name: old_name,
            written_new_name: new_name.as_str(),
            is_virtual: true,
            indexes: &[],
            // A virtual table has no index of a constraint.
            constraint_index_name: ConstraintIndexName::TableAndNumber,
            stored_old_name: &old_name_norm,
            stored_new_name: &new_name_norm,
            temp_triggers: &temp_changes.triggers,
            temp_views: &temp_changes.views,
            statement: input,
        }),
    )?;
    let schema_cur = cmd_context.sqlite_schema_cursor(program);

    if let Some(temp_schema_version) = temp_changes.temp_schema_version {
        program.emit_insn(Insn::SetCookie {
            db: crate::TEMP_DB_ID,
            cookie: Cookie::SchemaVersion,
            value: temp_schema_version as i32 + 1,
            p5: 0,
        });
    }

    // Bump schema cookie
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });

    program.emit_insn(Insn::RenameTable {
        data: Box::new(crate::vdbe::insn::RenameTableData {
            db: database_id,
            namespace: namespace.id,
            from: old_name.to_owned(),
            to: new_name_norm,
            unqualified_temp_names_table: temp_changes.unqualified_temp_names_table,
        }),
    });

    program.emit_insn(Insn::Close {
        cursor_id: schema_cur,
    });
    program.emit_insn(Insn::Close {
        cursor_id: vtab_cur,
    });

    Ok(())
}

/// What RENAME TO of a table changes in temp, see
/// [temp_changes_of_renamed_table].
struct TempChangesOfRenamedTable {
    /// Whether a TEMP view or trigger that names the table without a
    /// database name names this table, see [unqualified_temp_name_finds].
    unqualified_temp_names_table: bool,
    /// The TEMP triggers that name the table, with their new text.
    triggers: Vec<TempTriggerOfRenamedTable>,
    /// The TEMP views that read the table, with their new text.
    views: Vec<RewrittenView>,
    /// The schema version of temp, when the rename writes temp.
    temp_schema_version: Option<u32>,
}

/// The changes in temp of RENAME TO of the table `old_name` of `namespace`
/// to `new_name`, for a table and for a virtual table. As in SQLite, it
/// first refuses the rename when a trigger names a table that does not
/// exist. When a TEMP trigger or view changes, `program` starts a write of
/// temp.
fn temp_changes_of_renamed_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &crate::Connection,
    namespace: NamespaceRef,
    old_name: &str,
    new_name: &str,
) -> Result<TempChangesOfRenamedTable> {
    let old_name_norm = normalize_ident(resolver.schema().ident_rules(), old_name);
    for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
        if let Some(missing_table) = validate_trigger_table_refs_after_rename(
            &trigger_entry.trigger,
            &old_name_norm,
            resolver,
            trigger_entry.namespace.database_id,
            namespace.database_id,
        )? {
            return Err(LimboError::UndefinedTable(format!(
                "error in trigger {}: no such table: {}",
                trigger_entry.trigger.name, missing_table
            )));
        }
    }
    let unqualified_temp_names_table =
        unqualified_temp_name_finds(resolver, &old_name_norm, namespace);
    let triggers = temp_triggers_of_renamed_table(
        resolver,
        connection,
        namespace,
        old_name,
        new_name,
        unqualified_temp_names_table,
    )?;
    // As in SQLite, a TEMP view that reads the table gets the new name too.
    let views = temp_views_of_renamed_table(
        resolver,
        connection,
        namespace.database_id,
        &old_name_norm,
        new_name,
        unqualified_temp_names_table,
    )?;
    let temp_schema_version = if triggers.is_empty() && views.is_empty() {
        None
    } else {
        Some(program.begin_write_on_database(crate::TEMP_DB_ID, resolver)?)
    };
    Ok(TempChangesOfRenamedTable {
        unqualified_temp_names_table,
        triggers,
        views,
        temp_schema_version,
    })
}

/// Whether a TEMP view or trigger that writes `table_name` without a
/// database name names the table of `namespace`. As in SQLite, the search of such a name
/// goes through temp, then main, then the attached databases, so it can
/// find a table of another database first.
fn unqualified_temp_name_finds(
    resolver: &Resolver,
    table_name: &str,
    namespace: NamespaceRef,
) -> bool {
    trigger_table_namespace(resolver, crate::TEMP_DB_ID, table_name, None) == Some(namespace)
}

/* Triggers must be rewritten when a column is renamed, and DROP COLUMN on table T must be forbidden if any trigger on T references the column.
Here are some helpers related to that: */

/// The TEMP triggers whose text names the table `table_name` of
/// `namespace`, with their new text after RENAME TO gives the table the name
/// `new_name`, see [rewrite_trigger_sql_for_table_rename].
fn temp_triggers_of_renamed_table(
    resolver: &Resolver,
    connection: &crate::Connection,
    namespace: NamespaceRef,
    table_name: &str,
    new_name: &str,
    unqualified_names_table: bool,
) -> Result<Vec<TempTriggerOfRenamedTable>> {
    let dialect = connection.dialect();
    let dialect = dialect.as_ref();
    // Pass the renamed database's NAME so the rewrite only touches triggers
    // whose `tbl_name.namespace` actually points at the db we are renaming
    // in (or is unqualified). Otherwise a temp trigger referencing `aux.t`
    // would be wrongly rewritten during `ALTER TABLE main.t RENAME TO ...`.
    let renamed_db_name = resolver
        .namespace_name(namespace.database_id)
        .unwrap_or_else(|| "main".to_string());
    // A connection without temp has no TEMP trigger.
    if !resolver.has_temp_database() {
        return Ok(Vec::new());
    }
    let tables = tables_with_old_name(
        resolver,
        connection,
        crate::TEMP_DB_ID,
        namespace,
        table_name,
    );
    let mut rewritten = Vec::new();
    for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
        if trigger_entry.namespace.database_id != crate::TEMP_DB_ID {
            continue;
        }
        let (sql, is_on_the_table) = rewrite_trigger_sql_for_table_rename(
            dialect,
            resolver,
            &trigger_entry.trigger.sql,
            table_name,
            new_name,
            &renamed_db_name,
            unqualified_names_table,
            &tables,
        )?;
        if sql != trigger_entry.trigger.sql {
            rewritten.push(TempTriggerOfRenamedTable {
                name: trigger_entry.trigger.name.clone(),
                sql,
                is_on_the_table,
            });
        }
    }
    Ok(rewritten)
}

/// The views of temp whose text names the table `old_name` of the database
/// `database_id`, with their new text after RENAME TO gives the table the
/// name `new_name`. As in SQLite, a TEMP view names the table with the name
/// of its database, or without a database name when
/// `unqualified_names_table`, see [unqualified_temp_name_finds]. For a table
/// of temp, the list is empty: the views of temp are rows of the table's own
/// database, which all get the new name.
fn temp_views_of_renamed_table(
    resolver: &Resolver,
    connection: &crate::Connection,
    database_id: usize,
    old_name: &str,
    new_name: &str,
    unqualified_names_table: bool,
) -> Result<Vec<RewrittenView>> {
    if database_id == crate::TEMP_DB_ID || !resolver.has_temp_database() {
        return Ok(Vec::new());
    }
    let dialect = connection.dialect();
    let dialect = dialect.as_ref();
    let Some(database_name) = resolver.namespace_name(database_id) else {
        return Ok(Vec::new());
    };
    let table_qualifiers = [normalize_ident(dialect.ident_rules(), &database_name)];
    let tables = tables_with_old_name(
        resolver,
        connection,
        crate::TEMP_DB_ID,
        NamespaceRef::root_of(database_id),
        old_name,
    );
    let views = resolver.with_schema(crate::TEMP_DB_ID, |schema| {
        schema
            .views(NamespaceId::ROOT)
            .map(|(name, view)| (name.to_string(), view.sql.clone()))
            .collect::<Vec<_>>()
    });
    let mut rewritten = Vec::new();
    for (name, sql) in views {
        let Ok(Some(ast::Cmd::Stmt(view @ ast::Stmt::CreateView { .. }))) =
            crate::dialect::parse_statement(dialect, &sql)
        else {
            continue;
        };
        if let Some((sql, _)) = crate::schema::alter_table::rewrite_view_for_table_rename(
            dialect.ident_rules(),
            view,
            old_name,
            new_name,
            unqualified_names_table,
            Some(&table_qualifiers),
            Some(&tables),
        ) {
            rewritten.push(RewrittenView {
                namespace: NamespaceRef::root_of(crate::TEMP_DB_ID),
                name,
                sql,
            });
        }
    }
    Ok(rewritten)
}

/// Rewrites the SQL of a TEMP trigger after RENAME TO of the table
/// `old_table_name` of the database `renamed_db_name` (e.g. `"main"` or an
/// attached alias). A name of the table with a database name changes only
/// when that name is `renamed_db_name`, so `ON aux.t` keeps its name during
/// `ALTER TABLE main.t RENAME TO ...`. A name without a database name
/// changes only when `unqualified_names_table`: when the search of such a
/// name, in temp, then in main, then in the attached databases, finds the
/// renamed table. As in SQLite, the table that a command changes is an
/// exception: it changes when it has the old name. `tables` are the tables
/// and views with the old name that a TEMP trigger can read, see
/// [rewrite_trigger_table_refs]. Also returns whether the ON clause names the
/// renamed table.
#[expect(clippy::too_many_arguments)]
fn rewrite_trigger_sql_for_table_rename(
    dialect: &dyn crate::dialect::Dialect,
    resolver: &Resolver,
    trigger_sql: &str,
    old_table_name: &str,
    new_table_name: &str,
    renamed_db_name: &str,
    unqualified_names_table: bool,
    tables: &TablesWithOldName,
) -> Result<(String, bool)> {
    let cmd = crate::dialect::parse_statement(dialect, trigger_sql)
        .map_err(|e| LimboError::ParseError(format!("failed to parse trigger SQL: {e}")))?;
    let Some(ast::Cmd::Stmt(ast::Stmt::CreateTrigger {
        temporary,
        if_not_exists,
        trigger_name,
        time,
        event,
        tbl_name,
        for_each_row,
        mut when_clause,
        mut commands,
    })) = cmd
    else {
        return Err(LimboError::ParseError(format!(
            "failed to parse trigger SQL: {trigger_sql}"
        )));
    };

    let table_qualifiers = [normalize_ident(dialect.ident_rules(), renamed_db_name)];
    // A qualifier `new` or `old` of a trigger can name the renamed table or
    // the row of the trigger, see [TriggerRowColumns].
    let names_row = names_trigger_row(dialect.ident_rules(), old_table_name);
    let trigger_table_columns = names_row.then_some(()).and_then(|_| {
        trigger_row_column_names(
            resolver,
            crate::TEMP_DB_ID,
            &normalize_ident(dialect.ident_rules(), tbl_name.name.as_str()),
            tbl_name
                .namespace
                .as_ref()
                .map(|database| database.as_str()),
        )
    });
    // The change of the schema in memory decides with the same rule.
    let on_the_table = on_clause_names_renamed_table(
        dialect.ident_rules(),
        &tbl_name,
        old_table_name,
        unqualified_names_table,
        Some(&table_qualifiers),
    );
    let new_tbl_name = if on_the_table {
        ast::QualifiedName {
            namespace: tbl_name.namespace,
            name: ast::Name::exact(new_table_name.to_string()),
            alias: None,
        }
    } else {
        tbl_name
    };

    // A TEMP trigger can read a table of another database with the same
    // name, as `main.t`, or as `t` when temp has a table `t`. As in SQLite,
    // the table that a command changes, and a FROM item of an UPDATE, get the
    // new name by their name, and SQLite refuses the rename when a column
    // name of the command then names no table, or such an item names a table
    // that does not exist.
    if let Some(error) = rewrite_trigger_table_refs(
        dialect.ident_rules(),
        when_clause.as_deref_mut(),
        &mut commands,
        old_table_name,
        new_table_name,
        unqualified_names_table,
        true,
        Some(&table_qualifiers),
        Some(TriggerRowColumns {
            event: &event,
            trigger_table: trigger_table_columns.as_deref(),
        }),
        Some(tables),
    ) {
        return Err(LimboError::UndefinedColumn(format!(
            "error in trigger {} after rename: {error}",
            trigger_name.name.as_str()
        )));
    }

    let new_sql = ast::Stmt::CreateTrigger {
        temporary,
        if_not_exists,
        trigger_name,
        time,
        event,
        tbl_name: new_tbl_name,
        for_each_row,
        when_clause,
        commands,
    }
    .to_string();
    Ok((new_sql, on_the_table))
}

/// The tables and views with the name `name` that a view or a trigger of the
/// database `view_database_id` can read, when RENAME TO renames the table
/// `name` of `table`, see [TablesWithOldName]. As in SQLite, a TEMP view or
/// trigger finds a name without a database name in temp, else in main, else
/// in the first attached database that has it. A view or a trigger of
/// another database reads only its own database, the database of the table.
pub(crate) fn tables_with_old_name(
    resolver: &Resolver,
    connection: &crate::Connection,
    view_database_id: usize,
    table: NamespaceRef,
    name: &str,
) -> TablesWithOldName {
    let rules = resolver.schema().ident_rules();
    let name = normalize_ident(rules, name);
    let database_name = |database_id: usize| {
        resolver
            .namespace_name(database_id)
            .map(|database| normalize_ident(rules, &database))
    };
    let table_database = database_name(table.database_id);
    let with_old_name =
        |schemas: crate::schema::view::SourceSchemas, namespace: NamespaceId, database: String| {
            let schema = schemas.schema();
            let renamed = table_database.as_deref() == Some(database.as_str());
            if let Some(found) = schema.get_table(namespace, &name) {
                return Some(TableWithOldName {
                    renamed,
                    columns: Some(
                        found
                            .columns()
                            .iter()
                            .map(|column| normalize_ident(rules, &column.name))
                            .collect(),
                    ),
                    row_id: found.has_rowid(),
                    database,
                });
            }
            schema
                .get_view(namespace, &name)
                .map(|view| TableWithOldName {
                    database,
                    renamed: false,
                    columns: Some(
                        view_column_names(namespace, &view, schemas)
                            .iter()
                            .map(|column| normalize_ident(rules, column))
                            .collect(),
                    ),
                    row_id: false,
                })
        };
    let namespace_of = |database_id: usize| {
        if database_id == table.database_id {
            table.id
        } else {
            NamespaceId::ROOT
        }
    };
    let mut tables = Vec::new();
    let databases = if view_database_id == crate::TEMP_DB_ID {
        vec![crate::TEMP_DB_ID, crate::MAIN_DB_ID]
    } else {
        vec![view_database_id]
    };
    for database_id in databases {
        let Some(database) = database_name(database_id) else {
            continue;
        };
        tables.extend(with_source_schemas(resolver, database_id, |schemas| {
            with_old_name(schemas, namespace_of(database_id), database)
        }));
    }
    if view_database_id == crate::TEMP_DB_ID {
        for (database, schema) in resolver.catalog.attached_schemas() {
            tables.extend(with_old_name(
                crate::schema::view::SourceSchemas::of(&schema),
                NamespaceId::ROOT,
                database,
            ));
        }
    }
    TablesWithOldName {
        tables,
        schemas: database_name(view_database_id).map(|database| {
            crate::schema::alter_table::RenameSchemas::of(connection, view_database_id, database)
        }),
    }
}

/// The names that `NEW.x` and `OLD.x` of a trigger of the database
/// `trigger_database_id` can read in the table or view `table_name` that the
/// trigger fires on, which its ON clause names with the database name
/// `written_db`: the normalized names of its columns, and for a table with a
/// rowid, the names of the rowid, as SQLite's lookupName finds them. None
/// when there is no such table or view.
pub(crate) fn trigger_row_column_names(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name: &str,
    written_db: Option<&str>,
) -> Option<Vec<String>> {
    let (namespace, columns, _) =
        trigger_from_table(resolver, trigger_database_id, table_name, written_db)?;
    let table = resolver.with_schema(namespace.database_id, |schema| {
        schema.get_btree_table(namespace.id, table_name)
    });
    Some(match table {
        Some(table) => referenceable_column_names(&table),
        None => {
            let rules = resolver.schema().ident_rules();
            columns
                .iter()
                .map(|column| normalize_ident(rules, column))
                .collect()
        }
    })
}

/// Check if a trigger contains qualified references to a specific column in its owning table.
/// Rewrite trigger SQL to replace old column name with new column name.
/// This handles old.x, new.x, and unqualified x references.
#[expect(clippy::too_many_arguments)]
fn rewrite_trigger_sql_for_column_rename(
    dialect: &dyn crate::dialect::Dialect,
    trigger_sql: &str,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
    trigger_database_id: usize,
    target_database_id: usize,
    resolver: &Resolver,
) -> Result<String> {
    // Parse the trigger SQL
    let cmd = crate::dialect::parse_statement(dialect, trigger_sql)
        .map_err(|e| LimboError::ParseError(format!("failed to parse trigger SQL: {e}")))?;
    let Some(ast::Cmd::Stmt(ast::Stmt::CreateTrigger {
        temporary,
        if_not_exists,
        trigger_name,
        time,
        event,
        tbl_name,
        for_each_row,
        when_clause,
        commands,
    })) = cmd
    else {
        return Err(LimboError::ParseError(format!(
            "failed to parse trigger SQL: {trigger_sql}"
        )));
    };

    let old_col_norm = normalize_ident(resolver.schema().ident_rules(), old_column_name);
    let new_col_norm = normalize_ident(resolver.schema().ident_rules(), new_column_name);

    // Get the trigger's owning table to check unqualified column references
    let trigger_table_name_raw = tbl_name.name.as_str();
    let trigger_table_name =
        normalize_ident(resolver.schema().ident_rules(), trigger_table_name_raw);
    // A TEMP trigger can be on a table in another database (`ON main.t`, or an
    // unqualified name that is not a temp table), so look the table up where
    // the trigger's table lives, not in the trigger's own schema.
    let trigger_table_namespace = trigger_table_namespace(
        resolver,
        trigger_database_id,
        &trigger_table_name,
        tbl_name.namespace.as_ref().map(|db| db.as_str()),
    );
    let trigger_table = trigger_table_namespace
        .and_then(|namespace| {
            resolver.with_schema(namespace.database_id, |schema| {
                schema.get_btree_table(namespace.id, &trigger_table_name)
            })
        })
        .ok_or_else(|| {
            LimboError::UndefinedTable(format!("trigger table not found: {trigger_table_name}"))
        })?;

    // Check if this trigger references the column being renamed
    // We need to check if the column exists in the table being renamed
    let target_table_name = normalize_ident(resolver.schema().ident_rules(), table_name);
    if resolver
        .with_schema(target_database_id, |schema| {
            schema.get_btree_table(NamespaceId::ROOT, &target_table_name)
        })
        .is_none()
    {
        return Err(LimboError::UndefinedTable(format!(
            "target table not found: {target_table_name}"
        )));
    }

    // Rewrite UPDATE OF column list if renaming a column in the trigger's owning table
    let is_renaming_trigger_table = trigger_table_name == target_table_name
        && trigger_table_namespace.is_some_and(|ns| ns.database_id == target_database_id);
    let new_event = if is_renaming_trigger_table {
        match event {
            ast::TriggerEvent::UpdateOf(mut cols) => {
                // Rewrite column names in UPDATE OF list
                for col in &mut cols {
                    if crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        col.as_str(),
                        &old_col_norm,
                    ) {
                        *col = ast::Name::from_string(new_col_norm.clone());
                    }
                }
                ast::TriggerEvent::UpdateOf(cols)
            }
            other => other,
        }
    } else {
        event
    };

    // As in SQLite, a name outside the subqueries of a WHEN clause needs the
    // qualifier NEW or OLD. A bare name of the old column names no column,
    // so the rename fails. With double-quoted strings on, such a name in
    // double quotes is a string, as `"b"` in `WHEN "b" = 'b'`.
    if let Some(when_expr) = &when_clause {
        let mut has_bare_old_col = false;
        walk_expr(when_expr, &mut |ex: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::Id(name) | ast::Expr::Name(name) = ex {
                let is_string = name.quoted_with('"') && resolver.dqs_dml.is_enabled();
                if !is_string
                    && crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        name.as_str(),
                        &old_col_norm,
                    )
                {
                    has_bare_old_col = true;
                }
            }
            Ok(WalkControl::Continue)
        })?;
        if has_bare_old_col {
            return Err(LimboError::UndefinedColumn(format!(
                "error in trigger {}: no such column: {}",
                trigger_name.name.as_str(),
                old_col_norm
            )));
        }
    }

    let new_name_checks = NewNameChecks::default();
    let rename = TriggerColumnRename {
        mode: ColumnRenameMode::Rewrite {
            new_col_norm: &new_col_norm,
        },
        trigger_table: &trigger_table,
        trigger_table_name: trigger_table_name_raw,
        is_renaming_trigger_table,
        names_without_item_read_trigger_table: true,
        target_table_name: &target_table_name,
        target_database_id,
        old_col_norm: &old_col_norm,
        database_id: trigger_database_id,
        resolver,
        new_name_checks: &new_name_checks,
        checks_new_names: true,
    };
    // The rename changes `NEW.a` and `OLD.a` in the WHEN clause, also in
    // its subqueries, and the names of the FROM items of its subqueries.
    // Another name of the column names no column, so the rename keeps it, and
    // validate_trigger refuses it, as SQLite refuses the rename.
    let when_rename = TriggerColumnRename {
        names_without_item_read_trigger_table: false,
        ..rename
    };
    // As SQLite before the rename (renameFixQuotes), a first walk writes the
    // strings with the new name in single quotes, see
    // [ColumnRenameMode::QuoteFix]. A rename that changes only the case of
    // the name gives no string another meaning. The WHEN clause names no
    // column outside its subqueries without the qualifier NEW or OLD, so
    // each name in double quotes there is a string.
    let mut when_clause = when_clause;
    let mut commands = commands;
    if resolver.dqs_dml.is_enabled() {
        let quote_fix = !crate::schema::ident::same(
            resolver.schema().ident_rules(),
            &old_col_norm,
            &new_col_norm,
        );
        if let Some(when_expr) = when_clause.as_deref_mut() {
            crate::schema::alter_table::write_strings_in_single_quotes(when_expr)?;
            if quote_fix {
                when_rename
                    .quote_fix()
                    .expr(when_expr, None, &TargetQualifiers::default())?;
            }
        }
        if quote_fix {
            for cmd in &mut commands {
                rename.quote_fix().trigger_cmd(cmd)?;
            }
        }
    }
    let new_when_clause = when_clause
        .map(|mut when_expr| {
            when_rename.expr(&mut when_expr, None, &TargetQualifiers::default())?;
            Ok::<_, LimboError>(when_expr)
        })
        .transpose()?;
    let mut new_commands = Vec::new();
    for mut cmd in commands {
        rename.trigger_cmd(&mut cmd)?;
        new_commands.push(cmd);
    }
    new_name_checks.check()?;

    rename.validate_trigger(&new_event, new_when_clause.as_deref(), &new_commands)?;

    // Reconstruct the SQL
    let new_sql = create_trigger_to_sql(
        temporary,
        if_not_exists,
        &trigger_name,
        time,
        &new_event,
        &tbl_name,
        for_each_row,
        new_when_clause.as_deref(),
        &new_commands,
    );

    // Validate the rewritten trigger against the renamed table.
    //
    // For temp-schema triggers the `UPDATE sqlite_schema` recompile
    // backstop never runs (temp rows are rewritten in-place), so we
    // need an explicit validation pass here. We only run it when the
    // trigger's owning table IS the altered table — i.e. when the
    // rename actually changes columns the trigger's NEW/OLD refs
    // bind against. Cross-table references inside the trigger body
    // (e.g. `SELECT other_col FROM other_table` where the rename is
    // on `other_table`) are already handled by the per-expression
    // rewrite above and don't need the extra pass; `validate_trigger_
    // columns_after_drop` only resolves against the trigger's owning
    // table and would false-positive on such cross-table refs.
    //
    // The old guard was `trigger_db == TEMP && target_db == TEMP`
    // which silently skipped TEMP-trigger-on-MAIN (case C:
    // `CREATE TEMP TRIGGER tr ON main.t`); adding
    // `is_renaming_trigger_table` restores that coverage without
    // breaking cross-table body refs.
    if trigger_database_id == crate::TEMP_DB_ID && is_renaming_trigger_table {
        let rewritten_trigger = crate::schema::Trigger::new(
            trigger_name.name.as_str().to_string(),
            new_sql.clone(),
            tbl_name.name.as_str().to_string(),
            time,
            new_event,
            for_each_row,
            new_when_clause.as_deref().cloned(),
            new_commands.clone(),
            temporary,
            Some(target_database_id),
        );
        // The rewritten trigger reads the table with the new name of the
        // column, so a reference that the rename changed resolves. But when
        // the renamed table is a TEMP table, SQLite rewrites the triggers of
        // temp a second time, with the table from before the rename. So
        // SQLite refuses the rename when such a trigger reads the column, and
        // the check reads the table from before the rename too.
        let renamed_table;
        let checked_table = if target_database_id == crate::TEMP_DB_ID {
            trigger_table.as_ref()
        } else {
            let mut table = trigger_table.as_ref().clone();
            for column in table.columns_mut().iter_mut() {
                if crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    &column.name,
                    &old_col_norm,
                ) {
                    column.name = new_column_name.to_string();
                }
            }
            renamed_table = table;
            &renamed_table
        };
        if let Some(error) = validate_trigger_columns_after_drop(
            &rewritten_trigger,
            &trigger_table,
            checked_table,
            resolver,
            trigger_database_id,
            target_database_id,
        )? {
            return Err(LimboError::UndefinedColumn(format!(
                "error in trigger {}: {error}",
                trigger_name.name.as_str()
            )));
        }
    }

    Ok(new_sql)
}

#[derive(Clone, Copy)]
enum ColumnRenameMode<'a> {
    Validate,
    /// As SQLite before the rename (renameFixQuotes), only write each string
    /// in double quotes with the new name in single quotes, and rename and
    /// check nothing. The rename of a trigger walks it so first, and then
    /// renames the column in the trigger that this walk wrote, so that the
    /// rename finds no such string. A string with another name keeps its
    /// quotes, because the rename cannot change what it reads.
    QuoteFix {
        new_col_norm: &'a str,
    },
    Rewrite {
        new_col_norm: &'a str,
    },
}

impl<'a> ColumnRenameMode<'a> {
    fn rewritten_name(self) -> Option<&'a str> {
        match self {
            Self::Validate | Self::QuoteFix { .. } => None,
            Self::Rewrite { new_col_norm } => Some(new_col_norm),
        }
    }

    /// The new name, when the walk only writes the strings with it.
    fn quote_fix_name(self) -> Option<&'a str> {
        match self {
            Self::QuoteFix { new_col_norm } => Some(new_col_norm),
            Self::Validate | Self::Rewrite { .. } => None,
        }
    }
}

#[derive(Clone, Default)]
struct TargetQualifiers {
    /// The FROM items in scope: those of each SELECT around the expressions,
    /// the outer SELECT first. The table of an UPDATE or DELETE, and
    /// `excluded` of an upsert, come before the SELECTs inside the
    /// statement, as SQLite finds them after the FROM items of those
    /// SELECTs.
    scopes: Vec<Vec<RenameFromItem>>,
    ctes: rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
}

impl TargetQualifiers {
    /// [Self::with_from_items] with the FROM items that `from`, with only its
    /// first `joins` joins, puts in scope.
    fn with_from_clause(
        &self,
        from: &ast::FromClause,
        joins: usize,
        rename: &TriggerColumnRename,
    ) -> Result<Self> {
        let items = rename.items_in_scope(&[], from, joins, &self.ctes)?;
        Ok(self.with_from_items(&items))
    }

    /// These qualifiers with the result aliases of a SELECT with the result
    /// columns `columns` as the innermost scope, see [result_alias_item]. For
    /// a clause of the SELECT where a name can name an alias, the FROM items
    /// of the SELECT come before them.
    fn with_result_aliases(&self, rules: &dyn IdentRules, columns: &[ast::ResultColumn]) -> Self {
        let mut qualifiers = self.clone();
        qualifiers
            .scopes
            .extend(result_alias_item(rules, columns).map(|item| vec![item]));
        qualifiers
    }

    /// The qualifiers of a SELECT with the FROM items `items`, inside the
    /// SELECTs that these qualifiers are of.
    fn with_from_items(&self, items: &[RenameFromItem]) -> Self {
        let mut scopes = self.scopes.clone();
        scopes.push(items.to_vec());
        Self {
            scopes,
            ctes: self.ctes.clone(),
        }
    }

    /// What a name of the column `column`, with the table qualifier
    /// `qualifier` and the database qualifier `database`, names among the
    /// FROM items in scope, see [find_from_item].
    fn find(
        &self,
        rules: &dyn IdentRules,
        database: Option<&str>,
        qualifier: Option<&str>,
        column: &str,
    ) -> FoundFromItem<'_> {
        find_from_item(rules, self.lookup_scopes(), database, qualifier, column)
    }

    /// The FROM items in scope in the order of a lookup: the items of the
    /// innermost SELECT first.
    fn lookup_scopes(&self) -> Vec<&[RenameFromItem]> {
        self.scopes.iter().rev().map(Vec::as_slice).collect()
    }

    /// Whether `qualifier`, with the database qualifier `database`, names a
    /// FROM item in scope that the rename knows has no column `column`.
    fn names_item_without_column(
        &self,
        database: Option<&str>,
        qualifier: &str,
        column: &str,
    ) -> bool {
        self.scopes
            .iter()
            .flatten()
            .any(|item| item.is_named_without_column(database, qualifier, column))
    }
}

/// The table or view `table_name`, with the database qualifier
/// `written_db`, that a statement of a trigger of the database
/// `trigger_database_id` reads: its namespace, the names of its columns, and
/// whether it has a row id ([RenameFromItem::row_id]). None when there is no
/// such table or view.
fn trigger_from_table(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name: &str,
    written_db: Option<&str>,
) -> Option<(NamespaceRef, Vec<String>, bool)> {
    let namespace = trigger_table_namespace(resolver, trigger_database_id, table_name, written_db)?;
    let names = |columns: &[crate::schema::Column]| {
        columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<String>>()
    };
    let (columns, row_id) = with_source_schemas(resolver, namespace.database_id, |schemas| {
        let schema = schemas.schema();
        if let Some(table) = schema.get_table(namespace.id, table_name) {
            return Some((names(table.columns()), table.has_rowid()));
        }
        schema
            .get_view(namespace.id, table_name)
            .map(|view| (view_column_names(namespace.id, &view, schemas), false))
    })?;
    Some((namespace, columns, row_id))
}

/// The names of the columns of `view`, a view of `namespace` that finds its
/// tables in `schemas`, as its body gives them, also for a TEMP view that
/// reads a table of main, which has none of them in `view.columns`. A view
/// whose body has no columns keeps those.
fn view_column_names(
    namespace: NamespaceId,
    view: &crate::schema::View,
    schemas: crate::schema::view::SourceSchemas,
) -> Vec<String> {
    let names = |columns: &[crate::schema::Column]| {
        columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<String>>()
    };
    crate::schema::view::columns_of_view(namespace, view, schemas)
        .map_or_else(|_| names(&view.columns), |columns| names(&columns))
}

fn no_such_column_error(column_ref: &str) -> LimboError {
    LimboError::UndefinedColumn(format!("no such column: {column_ref}"))
}

/// The trigger and the column that a walk of a trigger's commands renames, or
/// checks for references that no longer resolve after the rename.
#[derive(Clone, Copy)]
struct TriggerColumnRename<'a> {
    mode: ColumnRenameMode<'a>,
    trigger_table: &'a BTreeTable,
    trigger_table_name: &'a str,
    is_renaming_trigger_table: bool,
    /// Whether a name that no FROM item has names a column of the table of
    /// the trigger: `a`, or `t.a` for the table `t` of the trigger. The
    /// rename reads the statements of a trigger so, as main does. In a WHEN
    /// clause only `NEW.a` and `OLD.a` name such a column, as in SQLite.
    names_without_item_read_trigger_table: bool,
    target_table_name: &'a str,
    /// The database of the table whose column the rename changes.
    target_database_id: usize,
    old_col_norm: &'a str,
    database_id: usize,
    resolver: &'a Resolver<'a>,
    /// The checks of the names of the trigger.
    new_name_checks: &'a NewNameChecks,
    /// Whether a name of the new name is checked, see
    /// [check_name_of_new_column]. SQLite does not look up the name of some
    /// ORDER BY terms, see [order_by_term_looks_up_names].
    checks_new_names: bool,
}

impl TriggerColumnRename<'_> {
    /// This rename as the walk that writes the strings with the new name, see
    /// [ColumnRenameMode::QuoteFix].
    fn quote_fix(self) -> Self {
        let Some(new_col_norm) = self.mode.rewritten_name() else {
            return self;
        };
        Self {
            mode: ColumnRenameMode::QuoteFix { new_col_norm },
            checks_new_names: false,
            ..self
        }
    }

    /// Checks, in `ColumnRenameMode::Validate`, that the rewritten trigger has
    /// no reference left to the old column name.
    fn validate_trigger(
        &self,
        event: &ast::TriggerEvent,
        when_clause: Option<&ast::Expr>,
        commands: &[ast::TriggerCmd],
    ) -> Result<()> {
        // A rename that changes only the case of the name, as `a` to `A`,
        // keeps the normalized name, so a reference to it is a reference to
        // the renamed column.
        if self.mode.rewritten_name() == Some(self.old_col_norm) {
            return Ok(());
        }
        let validate = Self {
            mode: ColumnRenameMode::Validate,
            ..*self
        };
        let old_col_norm = self.old_col_norm;
        let mut event = event.clone();
        if self.is_renaming_trigger_table {
            if let ast::TriggerEvent::UpdateOf(cols) = &mut event {
                for col in cols {
                    if crate::schema::ident::same(
                        self.resolver.schema().ident_rules(),
                        col.as_str(),
                        old_col_norm,
                    ) {
                        return Err(no_such_column_error(old_col_norm));
                    }
                }
            }
        }

        if let Some(when_expr) = when_clause {
            let mut when_expr = when_expr.clone();
            validate.expr(&mut when_expr, None, &TargetQualifiers::default())?;
        }

        for cmd in commands {
            let mut cmd = cmd.clone();
            validate.trigger_cmd(&mut cmd)?;
        }
        Ok(())
    }

    fn trigger_cmd(&self, cmd: &mut ast::TriggerCmd) -> Result<()> {
        let old_col_norm = self.old_col_norm;
        match cmd {
            ast::TriggerCmd::Update {
                tbl_name,
                sets,
                from,
                where_clause,
                ..
            } => {
                // The table of a statement of the trigger has no database
                // qualifier, so a TEMP trigger finds it in temp before main.
                let is_renaming_update_table =
                    self.names_renamed_table(self.database_id, tbl_name.as_str(), None);
                let changed_table_qualifiers = self.changed_table_qualifiers(tbl_name.as_str());
                // As in SQLite (sqlite3TriggerStepSrc), the table of an UPDATE
                // with a FROM clause is the first item of the FROM list of that
                // clause. So a name can name a column of the table or of a FROM
                // item, and the rename looks its names up among all of them:
                // a name is ambiguous when two of them have its column.
                let (from_target_qualifiers, context_table) = match from {
                    Some(from) => (
                        TargetQualifiers {
                            scopes: vec![self.items_in_scope(
                                &changed_table_qualifiers.scopes[0],
                                from,
                                from.joins.len(),
                                &changed_table_qualifiers.ctes,
                            )?],
                            ..changed_table_qualifiers
                        },
                        None,
                    ),
                    None => (
                        changed_table_qualifiers.with_from_items(&[]),
                        Some(tbl_name.as_str()),
                    ),
                };

                if is_renaming_update_table {
                    for set in sets.iter_mut() {
                        for col_name in &mut set.col_names {
                            if crate::schema::ident::same(
                                self.resolver.schema().ident_rules(),
                                col_name.as_str(),
                                old_col_norm,
                            ) {
                                self.rename_listed_column(col_name)?;
                            }
                        }
                    }
                }

                for set in sets.iter_mut() {
                    self.expr(&mut set.expr, context_table, &from_target_qualifiers)?;
                }

                if let Some(where_expr) = where_clause {
                    self.expr(where_expr, context_table, &from_target_qualifiers)?;
                }

                if let Some(from_clause) = from {
                    self.joined_tables(
                        from_clause,
                        &TargetQualifiers::default(),
                        &TargetQualifiers::default(),
                    )?;
                }
            }
            ast::TriggerCmd::Insert {
                tbl_name,
                col_names,
                select,
                upsert,
                ..
            } => {
                if self.names_renamed_table(self.database_id, tbl_name.as_str(), None) {
                    for col_name in col_names.iter_mut() {
                        if crate::schema::ident::same(
                            self.resolver.schema().ident_rules(),
                            col_name.as_str(),
                            old_col_norm,
                        ) {
                            self.rename_listed_column(col_name)?;
                        }
                    }
                }

                self.select(select, &TargetQualifiers::default())?;

                if let Some(upsert) = upsert {
                    self.upsert(upsert, tbl_name.as_str())?;
                }
            }
            ast::TriggerCmd::Delete {
                tbl_name,
                where_clause,
            } => {
                if let Some(where_expr) = where_clause {
                    self.expr(
                        where_expr,
                        Some(tbl_name.as_str()),
                        &self.changed_table_qualifiers(tbl_name.as_str()),
                    )?;
                }
            }
            ast::TriggerCmd::Select(select) => {
                self.select(select, &TargetQualifiers::default())?;
            }
        }

        Ok(())
    }

    fn upsert(&self, upsert: &mut ast::Upsert, insert_table_name: &str) -> Result<()> {
        let mode = self.mode;
        let old_col_norm = self.old_col_norm;
        let insert_targets_renamed_table =
            self.names_renamed_table(self.database_id, insert_table_name, None);
        // The DO UPDATE is an UPDATE of the table of the INSERT, so a
        // subquery in it can name a column of that table as an outer column,
        // and `excluded` names a row of that table too.
        let mut update_qualifiers = self.changed_table_qualifiers(insert_table_name);
        // SQLite finds `excluded` only by its name and after the table, so it
        // is a FROM item around the table.
        if let Some(table) = update_qualifiers
            .scopes
            .first()
            .map(|scope| scope[0].clone())
        {
            let excluded = RenameFromItem {
                qualifier: Some("excluded".to_string()),
                databases: Vec::new(),
                ..table
            };
            update_qualifiers.scopes.insert(0, vec![excluded]);
        }

        if let Some(index) = &mut upsert.index {
            for target in &mut index.targets {
                self.expr(
                    &mut target.expr,
                    Some(insert_table_name),
                    &TargetQualifiers::default(),
                )?;
                if insert_targets_renamed_table {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        rename_excluded_column_refs(
                            self.trigger_table.name.rules(),
                            &mut target.expr,
                            old_col_norm,
                            new_col_norm,
                        )?;
                    }
                }
            }
            if let Some(where_clause) = &mut index.where_clause {
                self.expr(
                    where_clause,
                    Some(insert_table_name),
                    &TargetQualifiers::default(),
                )?;
                if insert_targets_renamed_table {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        rename_excluded_column_refs(
                            self.trigger_table.name.rules(),
                            where_clause,
                            old_col_norm,
                            new_col_norm,
                        )?;
                    }
                }
            }
        }

        if let ast::UpsertDo::Set { sets, where_clause } = &mut upsert.do_clause {
            for set in sets {
                if insert_targets_renamed_table {
                    for col_name in &mut set.col_names {
                        if crate::schema::ident::same(
                            self.resolver.schema().ident_rules(),
                            col_name.as_str(),
                            old_col_norm,
                        ) {
                            self.rename_listed_column(col_name)?;
                        }
                    }
                }
                self.expr(&mut set.expr, Some(insert_table_name), &update_qualifiers)?;
            }
            if let Some(expr) = where_clause {
                self.expr(expr, Some(insert_table_name), &update_qualifiers)?;
            }
        }

        if let Some(next) = &mut upsert.next {
            self.upsert(next, insert_table_name)?;
        }

        Ok(())
    }

    /// Gives `name`, a name of the old column in a column list of a command,
    /// the new name. The validation refuses such a name, and the walk that
    /// writes the strings keeps it.
    fn rename_listed_column(&self, name: &mut ast::Name) -> Result<()> {
        match self.mode {
            ColumnRenameMode::Rewrite { new_col_norm } => {
                *name = ast::Name::from_string(new_col_norm);
                Ok(())
            }
            ColumnRenameMode::Validate => Err(no_such_column_error(self.old_col_norm)),
            ColumnRenameMode::QuoteFix { .. } => Ok(()),
        }
    }

    /// The qualifiers that the expressions of an UPDATE or DELETE of the
    /// table `tbl_name`, or of the DO UPDATE of an upsert into it, start
    /// with. A subquery in them can name a column of that table as an outer
    /// column. Such a reference takes the new name when it is the renamed
    /// table, and else keeps its name, also when the table of the trigger
    /// has a column with that name.
    fn changed_table_qualifiers(&self, tbl_name: &str) -> TargetQualifiers {
        let found = trigger_from_table(self.resolver, self.database_id, tbl_name, None);
        let renames_column = self.names_renamed_table(self.database_id, tbl_name, None);
        let table = RenameFromItem {
            qualifier: Some(self.normalize(tbl_name)),
            databases: self.database_names(found.as_ref().map(|(namespace, _, _)| *namespace)),
            row_id: found.as_ref().is_some_and(|(_, _, row_id)| *row_id),
            columns: found.map(|(_, columns, _)| {
                normalized_names(self.resolver.schema().ident_rules(), &columns)
            }),
            renames_column,
            gains_new_name: renames_column,
            renames_through_query: false,
            string_with_new_name: false,
            natural: false,
            join_info: None,
            nested: Vec::new(),
            star: false,
            renamed_table: crate::schema::alter_table::ReadsRenamedTable::No,
        };
        TargetQualifiers {
            scopes: vec![vec![table]],
            ..TargetQualifiers::default()
        }
    }

    fn select(
        &self,
        select: &mut ast::Select,
        outer_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let outer_target_qualifiers = &TargetQualifiers {
            ctes: with_source_schemas(self.resolver, self.database_id, |schemas| {
                crate::schema::view::extract_cte_columns(
                    NamespaceId::ROOT,
                    select,
                    schemas,
                    &outer_target_qualifiers.ctes,
                )
            })?,
            ..outer_target_qualifiers.clone()
        };
        // The FROM items of each SELECT of the compound, in order, from before
        // the rename below changes the subqueries in them. None for a VALUES.
        let select_items = crate::schema::alter_table::one_selects(&select.body)
            .map(|one_select| match one_select {
                ast::OneSelect::Select {
                    from: Some(from), ..
                } => self
                    .items_in_scope(&[], from, from.joins.len(), &outer_target_qualifiers.ctes)
                    .map(Some),
                ast::OneSelect::Select { from: None, .. } => Ok(Some(Vec::new())),
                ast::OneSelect::Values(_) => Ok(None),
            })
            .collect::<Result<Vec<_>>>()?;
        // The ORDER BY terms resolve with the result columns from before the
        // rename below changes them.
        let order_by_terms: Vec<Option<crate::schema::alter_table::OrderByTerm>> =
            if select.order_by.iter().any(|sorted_col| {
                crate::util::check_expr_references_column(&sorted_col.expr, self.old_col_norm)
            }) {
                select
                    .order_by
                    .iter()
                    .map(|sorted_col| {
                        crate::schema::alter_table::resolve_order_by_term(
                            self.trigger_table.name.rules(),
                            &select.body,
                            &select_items,
                            &sorted_col.expr,
                            self.old_col_norm,
                        )
                    })
                    .collect()
            } else {
                select.order_by.iter().map(|_| None).collect()
            };

        // The qualifiers of the expressions of each SELECT of the compound.
        let select_target_qualifiers: Vec<TargetQualifiers> = select_items
            .iter()
            .map(|items| match items {
                Some(items) => outer_target_qualifiers.with_from_items(items),
                None => outer_target_qualifiers.clone(),
            })
            .collect();
        // The qualifiers of each SELECT of the compound with its result
        // aliases, without its FROM items, see [result_alias_item].
        let rules = self.resolver.schema().ident_rules();
        let select_alias_qualifiers: Vec<TargetQualifiers> =
            crate::schema::alter_table::one_selects(&select.body)
                .map(|one_select| match one_select {
                    ast::OneSelect::Select { columns, .. } => {
                        outer_target_qualifiers.with_result_aliases(rules, columns)
                    }
                    ast::OneSelect::Values(_) => outer_target_qualifiers.clone(),
                })
                .collect();
        // The qualifiers of the clauses of each SELECT of the compound after
        // its result columns, where a name can also name a result alias.
        let select_clause_qualifiers: Vec<TargetQualifiers> = select_items
            .iter()
            .zip(&select_alias_qualifiers)
            .map(|(items, alias_qualifiers)| match items {
                Some(items) => alias_qualifiers.with_from_items(items),
                None => outer_target_qualifiers.clone(),
            })
            .collect();
        // The qualifiers of the ORDER BY and GROUP BY terms of each SELECT of
        // the compound. As in SQLite, whose resolveSelectStep resolves them
        // without the outer name contexts, such a term can name a result alias
        // or a FROM item of its SELECT, but no FROM item of a SELECT around
        // it. So a name in double quotes that no FROM item of its SELECT has
        // is a string when double-quoted strings are on.
        let select_sort_qualifiers: Vec<TargetQualifiers> = select_items
            .iter()
            .zip(crate::schema::alter_table::one_selects(&select.body))
            .map(|(items, one_select)| {
                let without_outer = TargetQualifiers {
                    scopes: Vec::new(),
                    ctes: outer_target_qualifiers.ctes.clone(),
                };
                match (items, one_select) {
                    (Some(items), ast::OneSelect::Select { columns, .. }) => without_outer
                        .with_result_aliases(rules, columns)
                        .with_from_items(items),
                    _ => without_outer,
                }
            })
            .collect();

        if let Some(with_clause) = &select.with {
            let read = crate::schema::view::read_ctes(rules, select, with_clause);
            let with_clause = select.with.as_mut().expect("the SELECT has a WITH clause");
            for (cte, is_read) in with_clause.ctes.iter_mut().zip(read) {
                // SQLite's test after the rename does not resolve the names
                // of a CTE that no SELECT reads, so the rename checks none of
                // them, see [NewNameChecks::in_unread_cte]. It still renames
                // them, so the validation, which only checks, and the walk
                // that writes the strings, which keeps them, skip the CTE.
                if !is_read && self.mode.rewritten_name().is_none() {
                    continue;
                }
                let outer = self.new_name_checks.enter_cte(is_read);
                let renamed = self.select(&mut cte.select, outer_target_qualifiers);
                self.new_name_checks.leave_cte(outer);
                renamed?;
            }
        }

        for (index, one_select) in
            crate::schema::alter_table::one_selects_mut(&mut select.body).enumerate()
        {
            self.one_select(
                one_select,
                outer_target_qualifiers,
                &select_alias_qualifiers[index],
                &select_target_qualifiers[index],
                &select_clause_qualifiers[index],
                &select_sort_qualifiers[index],
            )?;
        }

        for (sorted_col, term) in select.order_by.iter_mut().zip(order_by_terms) {
            if let Some(new_col_norm) = self.mode.quote_fix_name() {
                if crate::schema::alter_table::compound_order_by_term_is_string(
                    rules,
                    &select.body,
                    &select_items,
                    &sorted_col.expr,
                    self.old_col_norm,
                    new_col_norm,
                    self.resolver.catalog.dialect.facts().names.row_id_names,
                ) {
                    crate::schema::alter_table::write_strings_in_single_quotes(
                        &mut sorted_col.expr,
                    )?;
                    continue;
                }
            }
            let index = match term {
                Some(crate::schema::alter_table::OrderByTerm::Kept) => continue,
                // Such a term names a column of a `*`, so it is no string.
                Some(crate::schema::alter_table::OrderByTerm::NewName)
                    if self.mode.quote_fix_name().is_some() =>
                {
                    continue
                }
                Some(crate::schema::alter_table::OrderByTerm::NewName) => {
                    let Some(new_col_norm) = self.mode.rewritten_name() else {
                        return Err(no_such_column_error(self.old_col_norm));
                    };
                    let written = crate::schema::alter_table::rename_order_by_name(
                        &mut sorted_col.expr,
                        ast::Name::from_string(new_col_norm),
                    );
                    // SQLite keeps such a term, see [NewNameChecks::check].
                    self.new_name_checks
                        .note_name_sqlite_keeps(written.as_str());
                    continue;
                }
                Some(crate::schema::alter_table::OrderByTerm::Select(index)) => index,
                None => 0,
            };
            let rename = Self {
                checks_new_names: self.checks_new_names
                    && self.mode.rewritten_name().is_none_or(|new_col_norm| {
                        order_by_term_looks_up_names(
                            rules,
                            &select.body,
                            select_items[index].as_deref().unwrap_or_default(),
                            &sorted_col.expr,
                            self.old_col_norm,
                            new_col_norm,
                            self.new_name_checks,
                        )
                    }),
                ..*self
            };
            // As in SQLite, a name of the term can name a result alias of its
            // SELECT.
            rename.expr(&mut sorted_col.expr, None, &select_sort_qualifiers[index])?;
        }

        // As in SQLite, LIMIT and OFFSET name no column, also in a subquery:
        // resolveSelectStep resolves them with an empty NameContext. So a
        // name in double quotes there is a string when double-quoted strings
        // are on. A subquery in them reads the CTEs.
        if let Some(ref mut limit) = select.limit {
            let limit_target_qualifiers = TargetQualifiers {
                scopes: Vec::new(),
                ctes: outer_target_qualifiers.ctes.clone(),
            };
            for expr in std::iter::once(&mut limit.expr).chain(limit.offset.as_mut()) {
                if self.mode.quote_fix_name().is_some() {
                    crate::schema::alter_table::write_strings_in_single_quotes(expr)?;
                }
                self.expr(expr, None, &limit_target_qualifiers)?;
            }
        }

        Ok(())
    }

    /// The FROM items that `from`, the FROM clause of a SELECT where the CTEs
    /// `ctes` are visible, with only its first `joins` joins, puts in scope,
    /// after the items `left`, which its joins have on their left, as the
    /// table of an UPDATE.
    fn items_in_scope(
        &self,
        left: &[RenameFromItem],
        from: &ast::FromClause,
        joins: usize,
        ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
    ) -> Result<Vec<RenameFromItem>> {
        let rules = self.resolver.schema().ident_rules();
        let mut items: Vec<RenameFromItem> = left.to_vec();
        for (select_table, join) in super::expand::from_scope_items(from, joins) {
            let select_table: &ast::SelectTable = &select_table;
            let (databases, columns, row_id, string_with_new_name) =
                match (select_table, schema_table_of(select_table, ctes, rules)) {
                    (_, Some(name)) => {
                        let written_db = name.namespace.as_ref().map(|db| db.as_str());
                        match trigger_from_table(
                            self.resolver,
                            self.database_id,
                            name.name.as_str(),
                            written_db,
                        ) {
                            Some((namespace, columns, row_id)) => (
                                self.database_names(Some(namespace)),
                                Some(columns),
                                row_id,
                                false,
                            ),
                            None => (
                                written_db
                                    .map(|db| self.normalize(db))
                                    .into_iter()
                                    .collect(),
                                None,
                                false,
                                false,
                            ),
                        }
                    }
                    // A table-valued function has the columns of its table
                    // in the schema, as `value` of json_each.
                    (ast::SelectTable::TableCall(name, _, _, _), None) => {
                        match trigger_from_table(
                            self.resolver,
                            self.database_id,
                            name.name.as_str(),
                            name.namespace.as_ref().map(|db| db.as_str()),
                        ) {
                            Some((_, columns, row_id)) => {
                                (Vec::new(), Some(columns), row_id, false)
                            }
                            None => (Vec::new(), None, false, false),
                        }
                    }
                    // A subquery, a CTE or a group in parentheses. The walk
                    // that writes the strings reads its string column with
                    // the new name, see [RenameFromItem::string_with_new_name].
                    _ => {
                        let names =
                            with_source_schemas(self.resolver, self.database_id, |schemas| {
                                crate::schema::view::select_table_column_names(
                                    NamespaceId::ROOT,
                                    select_table,
                                    schemas,
                                    ctes,
                                )
                            })?;
                        let string_with_new_name =
                            self.mode.quote_fix_name().is_some_and(|new_col_norm| {
                                crate::schema::alter_table::names_string_with_new_name(
                                    rules,
                                    &names,
                                    new_col_norm,
                                )
                            });
                        (
                            Vec::new(),
                            Some(crate::schema::alter_table::subquery_column_names(&names)),
                            false,
                            string_with_new_name,
                        )
                    }
                };
            let (name, alias) = match select_table {
                ast::SelectTable::Table(name, alias, _)
                | ast::SelectTable::TableCall(name, _, alias, _) => (Some(name), alias),
                ast::SelectTable::Select { alias, .. } | ast::SelectTable::Sub(_, alias) => {
                    (None, alias)
                }
            };
            let renames_column = self.renames_column_of(select_table, ctes)?;
            let gains_new_name = match self.mode.rewritten_name() {
                Some(new_col_norm) => {
                    renames_column || self.gains_new_name_of(select_table, ctes, new_col_norm)?
                }
                None => false,
            };
            // Whether the item is the renamed table itself, and not a view, a
            // subquery or a CTE that reads it.
            let reads_renamed_table = schema_table_of(select_table, ctes, rules)
                .is_some_and(|name| self.is_renamed_table(name));
            // The items of a group in parentheses that the list reads as one
            // item, which a name with a table qualifier can name.
            let nested = match select_table {
                ast::SelectTable::Sub(group, _) => {
                    self.items_in_scope(&[], group, group.joins.len(), ctes)?
                }
                _ => Vec::new(),
            };
            let mut item = RenameFromItem {
                qualifier: item_qualifier(
                    rules,
                    alias,
                    name.map(|name| self.normalize(name.name.as_str()))
                        .as_deref(),
                ),
                databases,
                columns: columns.map(|columns| {
                    normalized_names(self.resolver.schema().ident_rules(), &columns)
                }),
                row_id,
                renames_column,
                gains_new_name,
                renames_through_query: renames_column && !reads_renamed_table,
                string_with_new_name,
                natural: false,
                join_info: None,
                nested,
                star: false,
                renamed_table: crate::schema::alter_table::ReadsRenamedTable::No,
            };
            if let Some(join) = join {
                item.set_join(rules, join, &items);
            }
            items.push(item);
        }
        if let Some(new_col_norm) = self.mode.rewritten_name() {
            crate::schema::alter_table::note_join_changes(
                rules,
                &items,
                self.old_col_norm,
                new_col_norm,
                self.new_name_checks,
            )?;
        }
        Ok(items)
    }

    /// The names that a database qualifier gives to the database of
    /// `namespace`, as [RenameFromItem::databases] has them. None has no
    /// name.
    fn database_names(&self, namespace: Option<NamespaceRef>) -> Vec<String> {
        namespace
            .and_then(|namespace| self.resolver.name_of_namespace(namespace))
            .map(|name| self.normalize(&name))
            .into_iter()
            .collect()
    }

    fn normalize(&self, name: &str) -> String {
        normalize_ident(self.resolver.schema().ident_rules(), name)
    }

    /// Whether the column of `select_table`, a FROM item of a SELECT where
    /// the CTEs `ctes` are visible, that has the name of the renamed column
    /// takes the new name: the renamed column itself, or a column of a view or
    /// subquery that reads it.
    fn renames_column_of(
        &self,
        select_table: &ast::SelectTable,
        ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
    ) -> Result<bool> {
        let rules = self.resolver.schema().ident_rules();
        if schema_table_of(select_table, ctes, rules)
            .is_some_and(|name| self.is_renamed_table(name))
        {
            return Ok(true);
        }
        self.in_item_schemas(select_table, ctes, |namespace, schemas, is_target| {
            crate::schema::view::select_table_takes_renamed_column(
                namespace,
                select_table,
                schemas,
                ctes,
                self.old_col_norm,
                is_target,
            )
        })
    }

    /// Whether the rename gives `select_table`, a FROM item of a SELECT where
    /// the CTEs `ctes` are visible, a column with the new name `new_col_norm`
    /// that it did not have, see [RenameFromItem::gains_new_name].
    fn gains_new_name_of(
        &self,
        select_table: &ast::SelectTable,
        ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
        new_col_norm: &str,
    ) -> Result<bool> {
        self.in_item_schemas(select_table, ctes, |namespace, schemas, is_target| {
            crate::schema::view::select_table_gains_new_name(
                namespace,
                select_table,
                schemas,
                ctes,
                self.old_col_norm,
                new_col_norm,
                is_target,
            )
        })
    }

    /// `f` of the namespace and the schemas where the trigger finds the table
    /// or view of `select_table`, a FROM item of a SELECT where the CTEs
    /// `ctes` are visible, or of those of the trigger for another item, and
    /// of a function that tells whether a table that the item reads there is
    /// the renamed table. False for a table that the trigger does not find.
    fn in_item_schemas(
        &self,
        select_table: &ast::SelectTable,
        ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
        f: impl FnOnce(
            NamespaceId,
            crate::schema::view::SourceSchemas,
            &dyn Fn(&crate::schema::view::ViewTable) -> bool,
        ) -> Result<bool>,
    ) -> Result<bool> {
        let rules = self.resolver.schema().ident_rules();
        // A table or view is in the database where the trigger finds it, such
        // as main for a TEMP trigger that reads a view of main.
        let namespace = match schema_table_of(select_table, ctes, rules) {
            Some(name) => trigger_table_namespace(
                self.resolver,
                self.database_id,
                name.name.as_str(),
                name.namespace.as_ref().map(|db| db.as_str()),
            ),
            None => Some(NamespaceRef::root_of(self.database_id)),
        };
        let Some(namespace) = namespace else {
            return Ok(false);
        };
        with_source_schemas(self.resolver, namespace.database_id, |schemas| {
            f(namespace.id, schemas, &|table| {
                self.names_renamed_table(
                    namespace.database_id,
                    &table.name,
                    table.db_name.as_deref(),
                )
            })
        })
    }

    /// Whether `name`, a table that a FROM clause of the trigger reads, is
    /// the table whose column the rename changes.
    fn is_renamed_table(&self, name: &ast::QualifiedName) -> bool {
        self.names_renamed_table(
            self.database_id,
            name.name.as_str(),
            name.namespace.as_ref().map(|db| db.as_str()),
        )
    }

    /// Whether the table `table_name`, with the database qualifier `db_name`,
    /// that an object of the database `database_id` reads, is the table whose
    /// column the rename changes: the name is the same, and the object finds
    /// the table in the database of that table. A TEMP trigger or view finds
    /// a table without a qualifier in temp before main.
    fn names_renamed_table(
        &self,
        database_id: usize,
        table_name: &str,
        db_name: Option<&str>,
    ) -> bool {
        crate::schema::ident::same(
            self.resolver.schema().ident_rules(),
            table_name,
            self.target_table_name,
        ) && trigger_table_namespace(self.resolver, database_id, table_name, db_name)
            .is_some_and(|namespace| namespace.database_id == self.target_database_id)
    }

    /// Renames the references in `one_select`, a SELECT inside the SELECTs
    /// with the qualifiers `outer_target_qualifiers`.
    /// `alias_target_qualifiers` has these with its result aliases, for its
    /// ON terms and the arguments of its table-valued functions.
    /// `visible_target_qualifiers` has the qualifiers of its result columns,
    /// with its FROM items too, and `clause_target_qualifiers` those of the
    /// clauses after them, where a name can also name a result alias, as in
    /// SQLite's lookupName, see [result_alias_item].
    /// `sort_target_qualifiers` has those of its GROUP BY terms, without the
    /// FROM items of the SELECTs around it.
    fn one_select(
        &self,
        one_select: &mut ast::OneSelect,
        outer_target_qualifiers: &TargetQualifiers,
        alias_target_qualifiers: &TargetQualifiers,
        visible_target_qualifiers: &TargetQualifiers,
        clause_target_qualifiers: &TargetQualifiers,
        sort_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        match one_select {
            ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
                distinctness,
            } => {
                for col in columns {
                    if let ast::ResultColumn::Expr(expr, _) = col {
                        self.expr(expr, None, visible_target_qualifiers)?;
                    }
                }

                if let Some(ref mut from_clause) = from {
                    self.joined_tables(
                        from_clause,
                        outer_target_qualifiers,
                        alias_target_qualifiers,
                    )?;
                }

                if let Some(ref mut where_expr) = where_clause {
                    self.expr(where_expr, None, clause_target_qualifiers)?;
                }

                for expr in distinctness
                    .iter_mut()
                    .flat_map(|distinctness| distinctness.exprs_mut())
                {
                    self.expr(expr, None, visible_target_qualifiers)?;
                }

                if let Some(ref mut group_by) = group_by {
                    for expr in &mut group_by.exprs {
                        self.expr(expr, None, sort_target_qualifiers)?;
                    }
                    if let Some(ref mut having_expr) = group_by.having {
                        self.expr(having_expr, None, clause_target_qualifiers)?;
                    }
                }

                for window_def in window_clause {
                    self.window(&mut window_def.window, clause_target_qualifiers)?;
                }
            }
            ast::OneSelect::Values(values) => {
                for row in values {
                    for expr in row {
                        self.expr(expr, None, outer_target_qualifiers)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Renames the references in `from_clause`, a FROM clause of a SELECT
    /// inside the SELECTs with the qualifiers `visible_target_qualifiers`.
    /// Its ON terms and the arguments of its table-valued functions read
    /// `alias_target_qualifiers`, which can also have the result aliases of
    /// the SELECT, as in SQLite, which reads an ON term as a part of the
    /// WHERE clause. So an ON term can also name each item of the list, also
    /// an item after its join.
    fn joined_tables(
        &self,
        from_clause: &mut ast::FromClause,
        visible_target_qualifiers: &TargetQualifiers,
        alias_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        // The names of each ON term resolve with the FROM items from before
        // the rename below changes the subqueries in them, as the result
        // columns of the SELECT do. So in `FROM (SELECT a FROM t) AS k JOIN u
        // ON k.a < u.c`, `k.a` takes the new name with the column of `k`.
        let on_target_qualifiers =
            alias_target_qualifiers.with_from_clause(from_clause, from_clause.joins.len(), self)?;
        self.list_items(
            from_clause,
            visible_target_qualifiers,
            alias_target_qualifiers,
            &on_target_qualifiers,
        )
    }

    /// [Self::joined_tables] for `from_clause`, a FROM list, or a group in
    /// parentheses that is a part of one ([FromGroup::PartOfList]). The ON
    /// terms read `on_target_qualifiers`, the qualifiers of that list.
    fn list_items(
        &self,
        from_clause: &mut ast::FromClause,
        visible_target_qualifiers: &TargetQualifiers,
        alias_target_qualifiers: &TargetQualifiers,
        on_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        // The names of each LATERAL subquery or table-valued function resolve
        // with the FROM items on its left from before the rename, as the ON
        // terms do.
        let mut join_target_qualifiers = Vec::with_capacity(from_clause.joins.len());
        for (join_index, join) in from_clause.joins.iter().enumerate() {
            self.check_using_columns(from_clause, join_index, visible_target_qualifiers)?;
            let table_target_qualifiers = match join.table.as_ref() {
                ast::SelectTable::Select { lateral: true, .. } => Some(
                    visible_target_qualifiers.with_from_clause(from_clause, join_index, self)?,
                ),
                ast::SelectTable::TableCall(..) => {
                    Some(alias_target_qualifiers.with_from_clause(from_clause, join_index, self)?)
                }
                _ => None,
            };
            join_target_qualifiers.push(table_target_qualifiers);
        }
        match (
            super::expand::from_group(&from_clause.select, true),
            from_clause.select.as_mut(),
        ) {
            (Some(super::expand::FromGroup::PartOfList), ast::SelectTable::Sub(group, _)) => {
                self.list_items(
                    group,
                    visible_target_qualifiers,
                    alias_target_qualifiers,
                    on_target_qualifiers,
                )?;
            }
            (_, first @ ast::SelectTable::TableCall(..)) => {
                self.select_table(first, alias_target_qualifiers)?;
            }
            (_, first) => self.select_table(first, visible_target_qualifiers)?,
        }
        for (join, table_target_qualifiers) in
            from_clause.joins.iter_mut().zip(join_target_qualifiers)
        {
            self.select_table(
                &mut join.table,
                table_target_qualifiers
                    .as_ref()
                    .unwrap_or(visible_target_qualifiers),
            )?;
            if let Some(ast::JoinConstraint::On(expr)) = &mut join.constraint {
                self.expr(expr, None, on_target_qualifiers)?;
            }
        }
        if let Some(new_col_norm) = self.mode.rewritten_name() {
            let items = self.items_in_scope(
                &[],
                from_clause,
                from_clause.joins.len(),
                &visible_target_qualifiers.ctes,
            )?;
            crate::schema::alter_table::check_using_columns_of_groups(
                self.resolver.schema().ident_rules(),
                &items,
                self.old_col_norm,
                new_col_norm,
                self.new_name_checks,
            )?;
        }
        Ok(())
    }

    /// Refuses the rename when the USING clause of the join of `from_clause`
    /// at `join_index` names the renamed column of a FROM item on one of its
    /// sides. The rename keeps the names of a USING clause, so after it, that
    /// side would not have the column. SQLite refuses such a rename too.
    fn check_using_columns(
        &self,
        from_clause: &ast::FromClause,
        join_index: usize,
        visible_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let rules = self.resolver.schema().ident_rules();
        let Some(ast::JoinConstraint::Using(names)) = &from_clause.joins[join_index].constraint
        else {
            return Ok(());
        };
        if self.mode.quote_fix_name().is_some() {
            return Ok(());
        }
        if !names
            .iter()
            .any(|name| crate::schema::ident::same(rules, name.as_str(), self.old_col_norm))
        {
            return Ok(());
        }
        let items = self.items_in_scope(
            &[],
            from_clause,
            join_index + 1,
            &visible_target_qualifiers.ctes,
        )?;
        crate::schema::alter_table::check_using_columns(
            rules,
            names,
            &items,
            self.old_col_norm,
            self.mode.rewritten_name(),
            self.new_name_checks,
        )
    }

    fn select_table(
        &self,
        select_table: &mut ast::SelectTable,
        outer_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        match select_table {
            ast::SelectTable::Select { select, .. } => {
                self.select(select, outer_target_qualifiers)?;
            }
            // A group in parentheses is a SELECT of its own, which does not
            // see the result aliases of the SELECT around it.
            ast::SelectTable::Sub(from_clause, _) => {
                self.joined_tables(
                    from_clause,
                    outer_target_qualifiers,
                    outer_target_qualifiers,
                )?;
            }
            ast::SelectTable::TableCall(_, args, _, _) => {
                for arg in args {
                    self.expr(arg, None, outer_target_qualifiers)?;
                }
            }
            ast::SelectTable::Table(_, _, _) => {}
        }

        Ok(())
    }

    fn window(
        &self,
        window: &mut ast::Window,
        visible_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        for expr in &mut window.partition_by {
            self.expr(expr, None, visible_target_qualifiers)?;
        }

        for sorted_col in &mut window.order_by {
            self.expr(&mut sorted_col.expr, None, visible_target_qualifiers)?;
        }

        Ok(())
    }

    fn expr(
        &self,
        expr: &mut ast::Expr,
        context_table_name: Option<&str>,
        from_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let context_table_info: Option<(Arc<BTreeTable>, String, bool)> =
            if let Some(ctx_name) = context_table_name {
                let ctx_name_norm = normalize_ident(self.resolver.schema().ident_rules(), ctx_name);
                let is_renaming = self.names_renamed_table(self.database_id, ctx_name, None);
                let table = resolve_trigger_command_table_for_alter(
                    self.resolver,
                    self.database_id,
                    &ctx_name_norm,
                )
                .ok_or_else(|| {
                    LimboError::UndefinedTable(format!("context table not found: {ctx_name_norm}"))
                })?;
                Some((table, ctx_name_norm, is_renaming))
            } else {
                None
            };

        walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
            match e {
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    self.select(select, from_target_qualifiers)?;
                }
                ast::Expr::InSelect {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                } => {
                    self.select(rhs, from_target_qualifiers)?;
                }
                _ => {
                    self.column_ref(
                        e,
                        context_table_info
                            .as_ref()
                            .map(|(table, name, is_renaming)| {
                                (table.as_ref(), name.as_str(), *is_renaming)
                            }),
                        from_target_qualifiers,
                    )?;
                }
            }
            Ok(WalkControl::Continue)
        })?;

        Ok(())
    }

    fn column_ref(
        &self,
        e: &mut ast::Expr,
        context_table: Option<(&BTreeTable, &str, bool)>,
        from_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let TriggerColumnRename {
            mode,
            trigger_table,
            trigger_table_name,
            is_renaming_trigger_table,
            names_without_item_read_trigger_table,
            old_col_norm,
            ..
        } = *self;
        if let Some(new_col_norm) = mode.quote_fix_name() {
            quote_fix_name(
                self.resolver.schema().ident_rules(),
                self.resolver.catalog.dialect.facts().names.row_id_names,
                &from_target_qualifiers.lookup_scopes(),
                e,
                new_col_norm,
                self.new_name_checks,
            )?;
            return Ok(());
        }
        let rules = self.resolver.schema().ident_rules();
        match e {
            ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..) => {
                let (db, ns, col) = match e {
                    ast::Expr::Qualified(ns, col) => (None, &*ns, col),
                    ast::Expr::DoublyQualified(db, ns, col) => (Some(&*db), &*ns, col),
                    _ => unreachable!("outer match arm only admits (Doubly)Qualified"),
                };
                if !crate::schema::ident::same(rules, col.as_str(), old_col_norm) {
                    return self.check_new_column_name(db, Some(ns), col, from_target_qualifiers);
                }
                let ns_norm = normalize_ident(rules, ns.as_str());

                // SQLite reports unresolvable references as written in the
                // original expression (e.g. "no such column: t.b"), so keep
                // the qualifier(s) when building validation error messages.
                let error_column_ref = match db {
                    Some(db) => format!("{}.{}.{}", db.as_str(), ns.as_str(), col.as_str()),
                    None => format!("{}.{}", ns.as_str(), col.as_str()),
                };

                if crate::schema::ident::same(rules, &ns_norm, "new")
                    || crate::schema::ident::same(rules, &ns_norm, "old")
                {
                    if is_renaming_trigger_table && trigger_table.get_column(col.as_str()).is_some()
                    {
                        if let Some(new_col_norm) = mode.rewritten_name() {
                            *col = ast::Name::from_string(new_col_norm);
                        } else {
                            return Err(no_such_column_error(&error_column_ref));
                        }
                    }
                    return Ok(());
                }

                // A FROM item that the name can name decides, as SQLite's
                // lookupName finds a name. So with `FROM u AS t`, `t.a` names
                // a column of `u`, and not of the table of the trigger or of
                // an UPDATE or DELETE.
                let database = db.map(|db| normalize_ident(rules, db.as_str()));
                match from_target_qualifiers.find(
                    rules,
                    database.as_deref(),
                    Some(&ns_norm),
                    old_col_norm,
                ) {
                    FoundFromItem::Item(item) => {
                        if item.renames_column {
                            if let Some(new_col_norm) = mode.rewritten_name() {
                                if check_renamed_name(
                                    rules,
                                    &from_target_qualifiers.lookup_scopes(),
                                    item,
                                    &RenamedName {
                                        database: database.as_deref(),
                                        qualifier: Some(&ns_norm),
                                        written: &error_column_ref,
                                    },
                                    old_col_norm,
                                    new_col_norm,
                                    self.new_name_checks,
                                )? {
                                    *col = ast::Name::from_string(new_col_norm);
                                }
                            } else {
                                return Err(no_such_column_error(&error_column_ref));
                            }
                        }
                        return Ok(());
                    }
                    FoundFromItem::Ambiguous => {
                        if let Some(new_col_norm) = mode.rewritten_name() {
                            check_merged_name(
                                rules,
                                &from_target_qualifiers.lookup_scopes(),
                                &RenamedName {
                                    database: database.as_deref(),
                                    qualifier: Some(&ns_norm),
                                    written: &error_column_ref,
                                },
                                old_col_norm,
                                new_col_norm,
                                self.new_name_checks,
                            )?;
                        }
                        return Ok(());
                    }
                    FoundFromItem::NotFound => {}
                }

                // These branches are mutually exclusive: a qualifier that no
                // FROM item has can name the rewrite context table or the
                // bare trigger table name. An `else if` chain makes the
                // mutual exclusion explicit, so that a context table and a
                // trigger table with the same name do not rewrite `col`
                // twice.
                if context_table.is_some_and(|(_, ctx_name_norm, is_renaming_ctx)| {
                    is_renaming_ctx && ns_norm == ctx_name_norm
                }) {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        *col = ast::Name::from_string(new_col_norm);
                    } else {
                        return Err(no_such_column_error(&error_column_ref));
                    }
                } else if names_without_item_read_trigger_table
                    && is_renaming_trigger_table
                    && crate::schema::ident::same(rules, &ns_norm, trigger_table_name)
                    && trigger_table.get_column(col.as_str()).is_some()
                {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        let ctx_is_different_table =
                            context_table.as_ref().is_some_and(|(_, ctx_name, _)| {
                                !crate::schema::ident::same(rules, ctx_name, trigger_table_name)
                            });
                        if ctx_is_different_table {
                            return Err(no_such_column_error(&error_column_ref));
                        }
                        *col = ast::Name::from_string(new_col_norm);
                    } else {
                        return Err(no_such_column_error(&error_column_ref));
                    }
                } else if mode.rewritten_name().is_none()
                    && from_target_qualifiers.names_item_without_column(
                        database.as_deref(),
                        &ns_norm,
                        old_col_norm,
                    )
                {
                    // A column of a FROM subquery can take its name from a
                    // name that the rename changed, as `new.a` in
                    // `(SELECT new.a) AS s`. Then a name of the old column
                    // through that subquery, as `s.a`, names no column in
                    // the rewritten trigger, and SQLite refuses the rename.
                    return Err(no_such_column_error(&error_column_ref));
                }
            }
            ast::Expr::Id(col) => {
                if !crate::schema::ident::same(rules, col.as_str(), old_col_norm) {
                    return self.check_new_column_name(None, None, col, from_target_qualifiers);
                }

                if let Some((ctx_table, _, is_renaming_ctx)) = context_table {
                    if ctx_table.get_column(col.as_str()).is_some() {
                        if is_renaming_ctx {
                            if let Some(new_col_norm) = mode.rewritten_name() {
                                *e = ast::Expr::Id(ast::Name::from_string(new_col_norm));
                            } else {
                                return Err(no_such_column_error(old_col_norm));
                            }
                        }
                        return Ok(());
                    }
                }

                // A FROM item that has the column decides, as SQLite's
                // lookupName finds a name. A name that two FROM items of one
                // SELECT have names neither, so it keeps its name, unless a
                // USING clause or a NATURAL join merges the two columns. A
                // name that no FROM item has can name a column of the table
                // of the trigger, see names_without_item_read_trigger_table.
                let renames = match from_target_qualifiers.find(rules, None, None, old_col_norm) {
                    FoundFromItem::Item(item) => match mode.rewritten_name() {
                        Some(new_col_norm) => check_renamed_name(
                            rules,
                            &from_target_qualifiers.lookup_scopes(),
                            item,
                            &RenamedName {
                                database: None,
                                qualifier: None,
                                written: col.as_str(),
                            },
                            old_col_norm,
                            new_col_norm,
                            self.new_name_checks,
                        )?,
                        // The rewrite kept a name of a column that a group in
                        // parentheses merges, see check_renamed_name.
                        None => {
                            item.renames_column
                                && !names_column_merged_in_group(rules, item, old_col_norm)
                        }
                    },
                    FoundFromItem::Ambiguous => {
                        if let Some(new_col_norm) = mode.rewritten_name() {
                            check_merged_name(
                                rules,
                                &from_target_qualifiers.lookup_scopes(),
                                &RenamedName {
                                    database: None,
                                    qualifier: None,
                                    written: col.as_str(),
                                },
                                old_col_norm,
                                new_col_norm,
                                self.new_name_checks,
                            )?;
                        }
                        false
                    }
                    FoundFromItem::NotFound => {
                        // With double-quoted strings on, a name in double
                        // quotes that no FROM item has is a string when the
                        // trigger runs, as in SQLite, so it keeps its text.
                        let is_string = col.quoted_with('"') && self.resolver.dqs_dml.is_enabled();
                        names_without_item_read_trigger_table
                            && is_renaming_trigger_table
                            && !is_string
                            && trigger_table.get_column(col.as_str()).is_some()
                    }
                };
                if renames {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        *e = ast::Expr::Id(ast::Name::from_string(new_col_norm));
                    } else {
                        return Err(no_such_column_error(old_col_norm));
                    }
                }
            }
            _ => {}
        }

        Ok(())
    }

    /// Checks the name `col`, with the database qualifier `db` and the table
    /// qualifier `ns`, when it is a name of the new name, see
    /// [check_name_of_new_column].
    fn check_new_column_name(
        &self,
        db: Option<&ast::Name>,
        ns: Option<&ast::Name>,
        col: &ast::Name,
        from_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let rules = self.resolver.schema().ident_rules();
        let Some(new_col_norm) = self.mode.rewritten_name() else {
            return Ok(());
        };
        if !self.checks_new_names || !crate::schema::ident::same(rules, col.as_str(), new_col_norm)
        {
            return Ok(());
        }
        let database = db.map(|db| normalize_ident(rules, db.as_str()));
        let qualifier = ns.map(|ns| normalize_ident(rules, ns.as_str()));
        let written = [db, ns, Some(col)]
            .into_iter()
            .flatten()
            .map(ast::Name::as_str)
            .collect::<Vec<_>>()
            .join(".");
        check_name_of_new_column(
            rules,
            &from_target_qualifiers.lookup_scopes(),
            &RenamedName {
                database: database.as_deref(),
                qualifier: qualifier.as_deref(),
                written: &written,
            },
            self.old_col_norm,
            new_col_norm,
            self.new_name_checks,
        )
    }
}

/// Calls `f` with the schemas where a SELECT of a view or trigger of the
/// database `database_id` finds the tables and views that it reads. As in
/// SQLite, a TEMP view or trigger finds them in temp, then in main, then in
/// the attached databases.
fn with_source_schemas<T>(
    resolver: &Resolver,
    database_id: usize,
    f: impl FnOnce(crate::schema::view::SourceSchemas) -> T,
) -> T {
    resolver.with_schema(database_id, |schema| {
        if database_id == crate::TEMP_DB_ID {
            let attached = resolver.catalog.attached_schemas();
            resolver.with_schema(crate::MAIN_DB_ID, |main| {
                let temp_views = crate::schema::view::ViewBodyColumns::default();
                f(crate::schema::view::SourceSchemas::of_temp(
                    schema,
                    main,
                    &attached,
                    &temp_views,
                ))
            })
        } else {
            f(crate::schema::view::SourceSchemas::of(schema))
        }
    })
}

/// The table or view of the schema that the FROM item `select_table` reads:
/// a table name that names no CTE of `ctes`. None for a CTE, a subquery or a
/// table-valued function.
fn schema_table_of<'a>(
    select_table: &'a ast::SelectTable,
    ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
    rules: &dyn crate::schema::ident::IdentRules,
) -> Option<&'a ast::QualifiedName> {
    match select_table {
        ast::SelectTable::Table(name, _, _)
            if name.namespace.is_some()
                || !ctes.contains_key(&normalize_ident(rules, name.name.as_str())) =>
        {
            Some(name)
        }
        _ => None,
    }
}

fn rename_excluded_column_refs(
    rules: &dyn crate::schema::ident::IdentRules,
    expr: &mut ast::Expr,
    old_col_norm: &str,
    new_col_norm: &str,
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Qualified(ns, col) | ast::Expr::DoublyQualified(_, ns, col) = e {
            if ns.as_str().eq_ignore_ascii_case("excluded")
                && crate::schema::ident::same(rules, col.as_str(), old_col_norm)
            {
                *col = ast::Name::from_string(new_col_norm);
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Validate all column references in a trigger after a DROP COLUMN operation.
/// Like SQLite, this re-validates the entire trigger — any unresolvable column
/// reference (whether related to the drop or pre-existing) causes the drop to fail.
///
/// Returns the error after `error in trigger ...: `, such as `no such column:
/// b`, if a bad column reference is found, `None` if all OK.
///
/// `table_in_schema` is the altered table as the schema has it. The check
/// reads it, also in the bodies of views, with the columns of
/// `post_drop_table`.
fn validate_trigger_columns_after_drop(
    trigger: &crate::schema::Trigger,
    table_in_schema: &BTreeTable,
    post_drop_table: &BTreeTable,
    resolver: &Resolver,
    trigger_database_id: usize,
    altered_database_id: usize,
) -> Result<Option<String>> {
    let altered_table_norm =
        &normalize_ident(table_in_schema.name.rules(), table_in_schema.name.as_str());
    // As in SQLite, the check finds the table of the trigger by the name in
    // its ON clause, not in the database where the trigger found it when it
    // was made. So a TEMP table made after a TEMP trigger hides the table of
    // main with the same name here.
    let written_qualifier = trigger.written_table_qualifier(resolver.catalog.dialect.as_ref());
    let trigger_table = trigger_table_namespace(
        resolver,
        trigger_database_id,
        &trigger.table_name,
        written_qualifier.as_ref().map(|name| name.as_str()),
    );
    let fires_on_altered_table = trigger_table
        .is_some_and(|namespace| namespace.database_id == altered_database_id)
        && crate::schema::ident::same(
            resolver.schema().ident_rules(),
            &trigger.table_name,
            altered_table_norm,
        );
    // A TEMP trigger on a table of another database is outside the database
    // of that table. As SQLite requires, it names the columns of the table
    // only with NEW and OLD.
    let is_temp_trigger_on_other_database = trigger_database_id == crate::TEMP_DB_ID
        && trigger_table.is_some_and(|namespace| namespace.database_id != crate::TEMP_DB_ID);
    let allow_bare_owning_columns = fires_on_altered_table && !is_temp_trigger_on_other_database;

    // Determine the trigger's owning table columns (post-drop if it's the altered table)
    let owning_table_columns: Option<Vec<String>> = if fires_on_altered_table {
        Some(referenceable_column_names(post_drop_table))
    } else {
        trigger_table.and_then(|namespace| {
            resolver.with_schema(namespace.database_id, |s| {
                s.get_table(namespace.id, &trigger.table_name)
                    .and_then(|t| t.btree().map(|bt| referenceable_column_names(&bt)))
            })
        })
    };
    let view_read_errors = std::cell::RefCell::default();
    let check = DropColumnCheck {
        owning_table_columns,
        ctes: std::cell::RefCell::new(Vec::new()),
        allow_bare_owning_columns,
        altered_table_norm,
        table_in_schema,
        post_drop_table,
        resolver,
        trigger_database_id,
        altered_database_id,
        view_read_errors: &view_read_errors,
    };

    // Validate WHEN clause — NEW/OLD refs resolve against the trigger's owning table
    if let Some(ref when_expr) = trigger.when_clause {
        if check.owning_table_columns.is_some() {
            if let Some(bad) = check.expr(when_expr, &[])? {
                return Ok(Some(bad));
            }
        }
    }

    for cmd in &trigger.commands {
        match cmd {
            ast::TriggerCmd::Update {
                tbl_name,
                sets,
                from,
                where_clause,
                ..
            } => {
                let mut visible_columns = check.command_table_visible_columns(tbl_name);
                if let Some(from_clause) = from {
                    let rowid_names = check.table_rowid_names(tbl_name.as_str(), None);
                    // As in SQLite's rename test (sqlite3TriggerStepSrc), the
                    // table of the UPDATE is on the left of the FROM items,
                    // also for a USING clause and for a name that two items
                    // have. So a subquery in FROM, which sees only the SELECTs
                    // around its SELECT, does not see it.
                    let from_visible_columns = check
                        .clause_scope(&[], &visible_columns, &rowid_names, Some(from_clause))
                        .names;
                    if let Some(bad) = check.joined_tables(
                        from_clause,
                        &[],
                        None,
                        &from_visible_columns,
                        &visible_columns,
                        &rowid_names,
                    )? {
                        return Ok(Some(bad));
                    }
                    visible_columns = from_visible_columns;
                }
                // Check expressions in SET values and WHERE. They can use the
                // table being updated, tables named by FROM, and NEW/OLD.
                // Note: SET target column names are NOT checked here — SQLite defers
                // that validation to trigger execution time.
                for set in sets {
                    if let Some(bad) = check.expr(&set.expr, &visible_columns)? {
                        return Ok(Some(bad));
                    }
                }
                if let Some(ref where_expr) = where_clause {
                    if let Some(bad) = check.expr(where_expr, &visible_columns)? {
                        return Ok(Some(bad));
                    }
                }
            }
            // Note: INSERT column lists are NOT checked — SQLite defers that
            // validation to trigger execution time. But expressions in
            // INSERT ... VALUES and INSERT ... SELECT are checked, and those of
            // the upserts.
            ast::TriggerCmd::Insert {
                tbl_name,
                select,
                upsert,
                ..
            } => {
                if let Some(bad) = check.select(select, &[])? {
                    return Ok(Some(bad));
                }
                // SQLite's rename test checks only the first ON CONFLICT
                // clause, so it drops a column that only a later clause
                // reads, and the trigger then fails each time it runs. This
                // check reads each clause, and refuses such a drop.
                let mut upsert = upsert.as_deref();
                while let Some(clause) = upsert {
                    if let Some(bad) = check.upsert(clause, tbl_name.as_str())? {
                        return Ok(Some(bad));
                    }
                    upsert = clause.next.as_deref();
                }
            }
            ast::TriggerCmd::Delete {
                tbl_name,
                where_clause,
                ..
            } => {
                if let Some(ref where_expr) = where_clause {
                    if let Some(bad) =
                        check.expr(where_expr, &check.command_table_visible_columns(tbl_name))?
                    {
                        return Ok(Some(bad));
                    }
                }
            }
            ast::TriggerCmd::Select(select) => {
                if let Some(bad) = check.select(select, &[])? {
                    return Ok(Some(bad));
                }
            }
        }
    }

    Ok(None)
}

fn validate_trigger_table_refs_after_rename(
    trigger: &crate::schema::Trigger,
    altered_table_norm: &str,
    resolver: &Resolver,
    trigger_database_id: usize,
    altered_database_id: usize,
) -> Result<Option<String>> {
    let mut check = RenameTableRefCheck {
        altered_table_norm,
        resolver,
        trigger_database_id,
        altered_database_id,
        ctes_in_scope: Vec::new(),
        missing: None,
    };
    crate::util::visit_trigger(trigger, &mut check)?;
    Ok(check.missing)
}

/// Walks a trigger in SQLite's name resolution order and remembers the first
/// table that would not resolve once the ALTER has run. It visits each FROM
/// clause before its SELECT list, skips named WINDOW frame bounds, and checks
/// the trigger's own table and the target of each command, which is what the
/// "no such table" error has to name to match SQLite.
struct RenameTableRefCheck<'a> {
    altered_table_norm: &'a str,
    resolver: &'a Resolver<'a>,
    trigger_database_id: usize,
    altered_database_id: usize,
    /// The names of the CTEs of each WITH clause around the walk.
    ctes_in_scope: Vec<Vec<String>>,
    missing: Option<String>,
}

impl crate::util::AstVisitor for RenameTableRefCheck<'_> {
    fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
        Ok(WalkControl::Continue)
    }

    // As in SQLite, a CTE that no SELECT reads does not stop ALTER TABLE,
    // also when it names a table that does not exist.
    fn ctes_to_visit(&mut self, select: &ast::Select, with: &ast::With) -> Option<Vec<bool>> {
        Some(crate::schema::view::read_ctes(
            self.resolver.schema().ident_rules(),
            select,
            with,
        ))
    }

    fn table(&mut self, name: &ast::QualifiedName) -> Result<()> {
        if self.missing.is_some() {
            return Ok(());
        }
        // As in SQLite, a name without a database name can name a CTE of a
        // WITH clause around it, which is not a table of the schema.
        let rules = self.resolver.schema().ident_rules();
        if name.namespace.is_none()
            && self
                .ctes_in_scope
                .iter()
                .flatten()
                .any(|cte| crate::schema::ident::same(rules, cte, name.name.as_str()))
        {
            return Ok(());
        }
        let exists = table_reference_exists_after_rename(
            name.name.as_str(),
            name.namespace.as_ref().map(|db| db.as_str()),
            self.altered_table_norm,
            self.resolver,
            self.trigger_database_id,
            self.altered_database_id,
        );
        if !exists {
            // As in SQLite, the error names the database of the name: its
            // database name, or the database of a trigger outside temp,
            // whose names SQLite reads in that database.
            let database = match &name.namespace {
                Some(database) => Some(database.as_str().to_string()),
                None if self.trigger_database_id == crate::TEMP_DB_ID => None,
                None => self.resolver.namespace_name(self.trigger_database_id),
            };
            self.missing = Some(match database {
                Some(database) => format!("{database}.{}", name.name.as_str()),
                None => name.name.as_str().to_string(),
            });
        }
        Ok(())
    }

    fn enter_with(&mut self, with: &ast::With) {
        self.ctes_in_scope.push(
            with.ctes
                .iter()
                .map(|cte| cte.tbl_name.as_str().to_string())
                .collect(),
        );
    }

    fn leave_with(&mut self) {
        self.ctes_in_scope.pop();
    }

    fn resolve_from_before_columns(&self) -> bool {
        true
    }

    fn enter_window_frame_bounds(&self) -> bool {
        false
    }

    fn report_target_tables(&self) -> bool {
        true
    }

    fn trigger_table(&mut self, trigger: &crate::schema::Trigger) -> Result<()> {
        // Name a TEMP trigger's own table with the `aux.` its `ON aux.s`
        // writes, so it is looked up in aux rather than in temp and main.
        // The qualifier is resolved by name, as SQLite does, so a database
        // that was detached and attached again is still found.
        let table_name = ast::Name::exact(trigger.table_name.clone());
        let name = match trigger.written_table_qualifier(self.resolver.catalog.dialect.as_ref()) {
            Some(db_name) => ast::QualifiedName::fullname(db_name, table_name),
            None => ast::QualifiedName::single(table_name),
        };
        self.table(&name)
    }
}

fn table_reference_exists_after_rename(
    table_name: &str,
    explicit_db_name: Option<&str>,
    altered_table_norm: &str,
    resolver: &Resolver,
    trigger_database_id: usize,
    altered_database_id: usize,
) -> bool {
    let Some(lookup_namespace) =
        trigger_table_namespace(resolver, trigger_database_id, table_name, explicit_db_name)
    else {
        return false;
    };

    if lookup_namespace.database_id == altered_database_id
        && crate::schema::ident::same(
            resolver.schema().ident_rules(),
            table_name,
            altered_table_norm,
        )
    {
        return true;
    }

    resolver.with_schema(lookup_namespace.database_id, |s| {
        s.get_table(lookup_namespace.id, table_name).is_some()
            || s.get_view(lookup_namespace.id, table_name).is_some()
            || s.get_materialized_view(lookup_namespace.id, table_name)
                .is_some()
    })
}

/// The CTEs of one WITH clause around a check of a trigger.
struct CteScope {
    /// The names of the CTEs of the clause, normalized.
    names: Vec<String>,
    /// The CTEs of the clause and of the clauses around it, as the view code
    /// reads them. None when it cannot read the CTEs of the clause.
    columns: Option<rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>>,
    /// For each CTE of `names`, the error of a FROM item that reads it, if
    /// any: a CTE with a column list has as many result columns as names,
    /// as SQLite's resolveFromTermToCte requires.
    read_errors: Vec<Option<String>>,
}

/// The result aliases of a SELECT, for a check of its clauses after the
/// result columns: the names that the SELECT gives after AS, also without
/// the AS, to which SQLite gives ENAME_NAME.
#[derive(Default)]
struct ClauseAliases<'a> {
    /// The aliases that WHERE, GROUP BY, HAVING, a WINDOW clause and an ON
    /// term can name, normalized.
    names: Vec<String>,
    /// The aliases of window functions, normalized and as written. As in
    /// SQLite, of the clauses after the result columns, only ORDER BY can
    /// name them.
    windows: Vec<(String, &'a ast::Name)>,
}

impl ClauseAliases<'_> {
    /// The aliases that ORDER BY can name: all of them, normalized.
    fn all_names(&self) -> Vec<String> {
        self.names
            .iter()
            .chain(self.windows.iter().map(|(name, _)| name))
            .cloned()
            .collect()
    }
}

/// The trigger and the altered table that a check of a trigger's column
/// references after DROP COLUMN reads.
struct DropColumnCheck<'a> {
    owning_table_columns: Option<Vec<String>>,
    /// The CTEs of each WITH clause around the check, from the outer clause
    /// in.
    ctes: std::cell::RefCell<Vec<CteScope>>,
    allow_bare_owning_columns: bool,
    altered_table_norm: &'a str,
    /// The altered table as the schema has it, which the check reads with
    /// the columns of `post_drop_table`.
    table_in_schema: &'a BTreeTable,
    post_drop_table: &'a BTreeTable,
    resolver: &'a Resolver<'a>,
    trigger_database_id: usize,
    altered_database_id: usize,
    /// The read error of each view that the check read, by the database and
    /// the name of the view, see [Self::read_error_of_view]. So the check
    /// reads each view one time. While the check reads a view, the view has
    /// no error here, so a view that reads itself through other views does
    /// not make the check loop.
    view_read_errors:
        &'a std::cell::RefCell<rustc_hash::FxHashMap<(usize, String), Option<String>>>,
}

impl DropColumnCheck<'_> {
    fn expr(&self, expr: &ast::Expr, visible_columns: &[VisibleColumn]) -> Result<Option<String>> {
        let mut bad = None;
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if bad.is_some() {
                return Ok(WalkControl::SkipChildren);
            }
            match e {
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    bad = self.select(select, visible_columns)?;
                    Ok(WalkControl::SkipChildren)
                }
                ast::Expr::InSelect {
                    lhs,
                    rhs,
                    not: _not,
                } => {
                    bad = self.expr(lhs, visible_columns)?;
                    if bad.is_none() {
                        bad = self.select(rhs, visible_columns)?;
                    }
                    Ok(WalkControl::SkipChildren)
                }
                _ => {
                    bad = self
                        .column_ref(e, visible_columns)
                        .map(|name| format!("no such column: {name}"));
                    if bad.is_some() {
                        Ok(WalkControl::SkipChildren)
                    } else {
                        Ok(WalkControl::Continue)
                    }
                }
            }
        })?;
        Ok(bad)
    }

    fn select(
        &self,
        select: &ast::Select,
        outer_visible_columns: &[VisibleColumn],
    ) -> Result<Option<String>> {
        let Some(with_clause) = &select.with else {
            return self.select_body(select, outer_visible_columns);
        };
        // As in SQLite, a name in the SELECT or in its CTEs can name a CTE of
        // the WITH clause. The SELECT of a CTE also reads the FROM items of
        // the SELECTs around the SELECT of the WITH clause, as a subquery in
        // a FROM clause does.
        self.push_ctes(select);
        // As SQLite's selectExpander, the FROM items of a SELECT read their
        // CTEs and views before the names resolve, so the error of a CTE or
        // view that a FROM item reads comes before an error of the SELECT of
        // a CTE.
        let read = crate::schema::view::read_ctes(
            self.resolver.schema().ident_rules(),
            select,
            with_clause,
        );
        let bad = self
            .read_error_in_from_items(&select.body)
            .and_then(|bad| match bad {
                Some(bad) => Ok(Some(bad)),
                None => with_clause
                    .ctes
                    .iter()
                    .zip(read)
                    .filter(|(_, read)| *read)
                    .try_fold(None, |bad, (cte, _)| match bad {
                        Some(bad) => Ok(Some(bad)),
                        None => self.select(&cte.select, outer_visible_columns),
                    })
                    .and_then(|bad| match bad {
                        Some(bad) => Ok(Some(bad)),
                        None => self.select_body(select, outer_visible_columns),
                    }),
            });
        self.ctes.borrow_mut().pop();
        bad
    }

    /// The error of a FROM item of `body`, or of a subquery or a group in
    /// parentheses among its FROM items, that reads a CTE or a view, see
    /// [Self::read_error_of_table]. A subquery with a WITH clause of its own
    /// is left to [Self::select].
    fn read_error_in_from_items(&self, body: &ast::SelectBody) -> Result<Option<String>> {
        for one_select in crate::schema::alter_table::one_selects(body) {
            if let ast::OneSelect::Select {
                from: Some(from), ..
            } = one_select
            {
                if let Some(bad) = self.read_error_in_from(from)? {
                    return Ok(Some(bad));
                }
            }
        }
        Ok(None)
    }

    /// [Self::read_error_in_from_items] for the FROM items of `from`.
    fn read_error_in_from(&self, from: &ast::FromClause) -> Result<Option<String>> {
        for item in std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|join| join.table.as_ref()))
        {
            let bad = match item {
                ast::SelectTable::Table(name, ..) => self.read_error_of_table(name)?,
                ast::SelectTable::Select { select, .. } if select.with.is_none() => {
                    self.read_error_in_from_items(&select.body)?
                }
                ast::SelectTable::Sub(from, _) => self.read_error_in_from(from)?,
                ast::SelectTable::Select { .. } | ast::SelectTable::TableCall(..) => None,
            };
            if bad.is_some() {
                return Ok(bad);
            }
        }
        Ok(None)
    }

    /// Makes the CTEs of the WITH clause of `select` the innermost scope of
    /// CTEs.
    /// Their columns are the columns that the view code finds for them, where
    /// the altered table has its columns after the drop. So a CTE has the
    /// columns that a view with its SELECT has, also for VALUES, for a `*`,
    /// and for a later CTE that its SELECT reads.
    fn push_ctes(&self, select: &ast::Select) {
        let Some(with_clause) = &select.with else {
            return;
        };
        let rules = self.resolver.schema().ident_rules();
        let outer = self.cte_map();
        let columns = self
            .with_altered_schemas(|schemas| {
                crate::schema::view::extract_cte_columns(NamespaceId::ROOT, select, schemas, &outer)
            })
            .ok();
        let names = with_clause
            .ctes
            .iter()
            .map(|cte| normalize_ident(rules, cte.tbl_name.as_str()))
            .collect();
        let read_errors = with_clause
            .ctes
            .iter()
            .map(|cte| self.cte_read_error(cte, columns.as_ref().unwrap_or(&outer)))
            .collect();
        self.ctes.borrow_mut().push(CteScope {
            names,
            columns,
            read_errors,
        });
    }

    /// The error of a FROM item that reads `cte`, where its SELECT reads the
    /// CTEs `ctes`: SQLite refuses a CTE with a column list whose SELECT has
    /// another number of result columns, as `k(x, y, z)` when a `*` of its
    /// SELECT reads a table that lost a column. None when the check does not
    /// know the number of result columns.
    fn cte_read_error(
        &self,
        cte: &ast::CommonTableExpr,
        ctes: &rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
    ) -> Option<String> {
        if cte.columns.is_empty() {
            return None;
        }
        let counts = self
            .with_altered_schemas(|schemas| {
                crate::schema::view::result_column_counts(
                    NamespaceId::ROOT,
                    &cte.select,
                    schemas,
                    ctes,
                )
            })
            .ok()
            .flatten()?;
        let values = *counts.first()?;
        (values != cte.columns.len()).then(|| {
            format!(
                "table {} has {values} values for {} columns",
                cte.tbl_name.as_str(),
                cte.columns.len()
            )
        })
    }

    /// The CTEs of the innermost scope that the view code could read, with
    /// the CTEs of the scopes around it.
    fn cte_map(&self) -> rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema> {
        self.ctes
            .borrow()
            .iter()
            .rev()
            .find_map(|scope| scope.columns.clone())
            .unwrap_or_default()
    }

    /// Runs `f` with the schemas of the trigger, where the altered table has
    /// its columns after the drop.
    fn with_altered_schemas<T>(
        &self,
        f: impl FnOnce(crate::schema::view::SourceSchemas) -> T,
    ) -> T {
        let views = crate::schema::view::ViewBodyColumns::default();
        with_source_schemas(self.resolver, self.trigger_database_id, |schemas| {
            f(schemas.with_altered_table(
                self.table_in_schema,
                self.post_drop_table.columns(),
                &views,
            ))
        })
    }

    /// The columns of the FROM item `select_table`, normalized, as the view
    /// code finds them. None when it cannot read them.
    fn select_table_column_names(&self, select_table: &ast::SelectTable) -> Option<Vec<String>> {
        let rules = self.resolver.schema().ident_rules();
        let ctes = self.cte_map();
        self.with_altered_schemas(|schemas| {
            crate::schema::view::select_table_column_names(
                NamespaceId::ROOT,
                select_table,
                schemas,
                &ctes,
            )
        })
        .ok()
        // A `*` that finds no table, as a table of an attached database
        // that the schemas of a TEMP trigger do not have, gives the column
        // `*`. The check then does not know the columns of the item, as on
        // main.
        .filter(|names| !names.iter().any(|name| name == "*"))
        .map(|names| {
            names
                .iter()
                .map(|name| normalize_ident(rules, name))
                .collect()
        })
    }

    /// [Self::select] without the CTEs of the WITH clause of `select`.
    fn select_body(
        &self,
        select: &ast::Select,
        outer_visible_columns: &[VisibleColumn],
    ) -> Result<Option<String>> {
        if let Some(bad) = self.one_select(&select.body.select, outer_visible_columns)? {
            return Ok(Some(bad));
        }

        for compound in &select.body.compounds {
            if let Some(bad) = self.one_select(&compound.select, outer_visible_columns)? {
                return Ok(Some(bad));
            }
        }
        if let Some(bad) = self.compound_column_count_error(select) {
            return Ok(Some(bad));
        }

        // As in SQLite, an ORDER BY term can name an alias of a result
        // column, and no column of a SELECT around it: resolveSelectStep
        // resolves ORDER BY and GROUP BY without the outer queries. A term
        // of a compound SELECT can match a result column of each SELECT of
        // the compound, so it can use the names of each one. SQLite tries the
        // term in each SELECT, and a lookup that fails only makes the term
        // match no column of that SELECT (resolveCompoundOrderBy), so a name
        // that two FROM items of a SELECT have does not stop the term.
        let order_by_visible_columns = match &select.body.select {
            ast::OneSelect::Select { columns, from, .. } if select.body.compounds.is_empty() => {
                self.clause_scope(&[], &[], &[], from.as_ref())
                    .with_aliases(&self.clause_aliases(columns)?.all_names())
            }
            _ => {
                let mut visible_columns = Vec::new();
                for one_select in crate::schema::alter_table::one_selects(&select.body) {
                    let ast::OneSelect::Select { columns, from, .. } = one_select else {
                        continue;
                    };
                    let from_columns = from
                        .as_ref()
                        .map(|from| self.columns_visible_in_from(from))
                        .unwrap_or_default();
                    let aliases: Vec<VisibleColumn> = self
                        .clause_aliases(columns)?
                        .all_names()
                        .into_iter()
                        .map(VisibleColumn::bare)
                        .collect();
                    visible_columns = merge_column_lists(
                        &merge_column_lists(&visible_columns, &from_columns),
                        &aliases,
                    );
                }
                visible_columns
            }
        };

        for sorted_col in &select.order_by {
            if self.names_output_column(&select.body, &sorted_col.expr) {
                continue;
            }
            if let Some(bad) = self.expr(&sorted_col.expr, &order_by_visible_columns)? {
                return Ok(Some(bad));
            }
        }

        // As in SQLite, LIMIT and OFFSET name no column, also in a subquery:
        // resolveSelectStep resolves them with an empty NameContext. NEW and
        // OLD stay visible.
        if let Some(limit) = &select.limit {
            if let Some(bad) = self.expr(&limit.expr, &[])? {
                return Ok(Some(bad));
            }
            if let Some(offset) = &limit.offset {
                if let Some(bad) = self.expr(offset, &[])? {
                    return Ok(Some(bad));
                }
            }
        }

        Ok(None)
    }

    /// The error of `select` when the SELECTs of its compound have different
    /// numbers of result columns, as when a `*` of one of them reads a table
    /// that lost a column. As SQLite's resolveSelectStep, the check compares
    /// each SELECT with the SELECT on its right, from the right, and the error
    /// names the operator between them. None when the check does not know
    /// the number of result columns.
    fn compound_column_count_error(&self, select: &ast::Select) -> Option<String> {
        if select.body.compounds.is_empty() {
            return None;
        }
        let ctes = self.cte_map();
        let counts = self
            .with_altered_schemas(|schemas| {
                crate::schema::view::result_column_counts(NamespaceId::ROOT, select, schemas, &ctes)
            })
            .ok()
            .flatten()?;
        let right = (1..counts.len())
            .rev()
            .find(|&right| counts[right - 1] != counts[right])?;
        Some(format!(
            "SELECTs to the left and right of {} do not have the same number of result columns",
            select.body.compounds[right - 1].operator
        ))
    }

    /// Whether `term`, a term of the ORDER BY of a SELECT that is no compound
    /// with the body `body`, is the name of an output column, which SQLite's
    /// resolveOrderGroupBy reads before it looks the name up among the FROM
    /// items (resolveAsName): a bare name, also in parentheses or with a
    /// COLLATE, of an alias of a result column, or of a column of a `*` or of
    /// a `t.*`. The term then names that column, also when two FROM items
    /// have the name.
    fn names_output_column(&self, body: &ast::SelectBody, term: &ast::Expr) -> bool {
        let (
            true,
            ast::OneSelect::Select { columns, from, .. },
            ast::Expr::Id(name) | ast::Expr::Name(name),
        ) = (
            body.compounds.is_empty(),
            &body.select,
            skip_parens_and_collate(term),
        )
        else {
            return false;
        };
        let rules = self.resolver.schema().ident_rules();
        let name = normalize_ident(rules, name.as_str());
        let from_columns = from
            .as_ref()
            .map(|from| self.columns_visible_in_from(from))
            .unwrap_or_default();
        columns.iter().any(|column| match column {
            ast::ResultColumn::Expr(_, Some(alias)) => {
                alias.is_explicit() && normalize_ident(rules, alias.name().as_str()) == name
            }
            ast::ResultColumn::Expr(_, None) => false,
            ast::ResultColumn::Star => from_columns.contains(&VisibleColumn::bare(name.clone())),
            ast::ResultColumn::TableStar(qualifier) => from_columns.contains(
                &VisibleColumn::qualified(&normalize_ident(rules, qualifier.as_str()), &name),
            ),
        })
    }

    /// The first name of `upsert`, an upsert of an INSERT into the table
    /// `table_name`, that names no column after the drop. As in SQLite, its
    /// conflict target and the SET and WHERE of its DO UPDATE read the
    /// columns of that table, the row `excluded`, which has these columns
    /// too, and NEW and OLD.
    fn upsert(&self, upsert: &ast::Upsert, table_name: &str) -> Result<Option<String>> {
        let rules = self.resolver.schema().ident_rules();
        let table_columns = self.table_columns(table_name, None).unwrap_or_default();
        let mut visible_columns: Vec<VisibleColumn> = table_columns
            .iter()
            .map(|column| VisibleColumn::qualified("excluded", column))
            .collect();
        visible_columns.extend(with_qualified_names(
            table_columns,
            &normalize_ident(rules, table_name),
        ));
        let target_exprs = upsert.index.iter().flat_map(|index| {
            index
                .targets
                .iter()
                .map(|target| target.expr.as_ref())
                .chain(index.where_clause.as_deref())
        });
        let update_exprs = match &upsert.do_clause {
            ast::UpsertDo::Set { sets, where_clause } => sets
                .iter()
                .map(|set| set.expr.as_ref())
                .chain(where_clause.as_deref())
                .collect(),
            ast::UpsertDo::Nothing => Vec::new(),
        };
        for expr in target_exprs.chain(update_exprs) {
            if let Some(bad) = self.expr(expr, &visible_columns)? {
                return Ok(Some(bad));
            }
        }
        Ok(None)
    }

    fn one_select(
        &self,
        one_select: &ast::OneSelect,
        outer_visible_columns: &[VisibleColumn],
    ) -> Result<Option<String>> {
        match one_select {
            ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
                distinctness,
            } => {
                let scope = self.clause_scope(outer_visible_columns, &[], &[], from.as_ref());
                // As in SQLite's lookupName, a name in the clauses after the
                // result columns that no FROM item has can name an alias of a
                // result column. A name in a result column cannot.
                let aliases = self.clause_aliases(columns)?;
                let alias_visible_columns = scope.with_aliases(&aliases.names);
                let local_visible_columns = scope.names;
                // As in SQLite's resolveSelectStep, a GROUP BY term names no
                // column of a SELECT around it.
                let group_by_visible_columns = self
                    .clause_scope(&[], &[], &[], from.as_ref())
                    .with_aliases(&aliases.names);

                if let Some(from_clause) = from {
                    if let Some(bad) = self.joined_tables(
                        from_clause,
                        outer_visible_columns,
                        Some(&aliases),
                        &alias_visible_columns,
                        &[],
                        &[],
                    )? {
                        return Ok(Some(bad));
                    }
                }

                for column in columns {
                    if let ast::ResultColumn::Expr(expr, _) = column {
                        if let Some(bad) = self.expr(expr, &local_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
                }

                if let Some(where_clause) = where_clause {
                    if let Some(bad) =
                        self.clause_expr(where_clause, &alias_visible_columns, &aliases)?
                    {
                        return Ok(Some(bad));
                    }
                }

                for expr in distinctness
                    .iter()
                    .flat_map(|distinctness| distinctness.exprs())
                {
                    if let Some(bad) = self.expr(expr, &local_visible_columns)? {
                        return Ok(Some(bad));
                    }
                }

                if let Some(group_by) = group_by {
                    for expr in &group_by.exprs {
                        if let Some(bad) =
                            self.clause_expr(expr, &group_by_visible_columns, &aliases)?
                        {
                            return Ok(Some(bad));
                        }
                    }
                    if let Some(having) = &group_by.having {
                        if let Some(bad) =
                            self.clause_expr(having, &alias_visible_columns, &aliases)?
                        {
                            return Ok(Some(bad));
                        }
                    }
                }

                for window in window_clause {
                    for partition in &window.window.partition_by {
                        if let Some(bad) =
                            self.clause_expr(partition, &alias_visible_columns, &aliases)?
                        {
                            return Ok(Some(bad));
                        }
                    }
                    for order in &window.window.order_by {
                        if let Some(bad) =
                            self.clause_expr(&order.expr, &alias_visible_columns, &aliases)?
                        {
                            return Ok(Some(bad));
                        }
                    }
                }

                if let Some(bad) = self.aggregate_alias_in_group_by(one_select)? {
                    return Ok(Some(bad));
                }
            }
            ast::OneSelect::Values(rows) => {
                for row in rows {
                    for expr in row {
                        if let Some(bad) = self.expr(expr, outer_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
                }
            }
        }

        Ok(None)
    }

    /// The result aliases of a SELECT with the result columns `columns`, for
    /// a check of its clauses after the result columns, see [ClauseAliases].
    fn clause_aliases<'c>(&self, columns: &'c [ast::ResultColumn]) -> Result<ClauseAliases<'c>> {
        let rules = self.resolver.schema().ident_rules();
        let mut aliases = ClauseAliases::default();
        for column in columns {
            let ast::ResultColumn::Expr(expr, Some(alias)) = column else {
                continue;
            };
            if !alias.is_explicit() {
                continue;
            }
            let name = normalize_ident(rules, alias.name().as_str());
            if has_window_function(expr)? {
                aliases.windows.push((name, alias.name()));
            } else {
                aliases.names.push(name);
            }
        }
        Ok(aliases)
    }

    /// [Self::expr] for a clause of a SELECT after its result columns, which
    /// can name the aliases `aliases.names` of the SELECT. As SQLite's
    /// lookupName finds a name that no FROM item of the SELECT has among its
    /// aliases, a name of an alias of a window function there, also in a
    /// subquery of the clause, is a misuse of the alias.
    fn clause_expr(
        &self,
        expr: &ast::Expr,
        visible_columns: &[VisibleColumn],
        aliases: &ClauseAliases,
    ) -> Result<Option<String>> {
        let rules = self.resolver.schema().ident_rules();
        let bad = self.expr(expr, visible_columns)?;
        let window = bad
            .as_deref()
            .and_then(|bad| bad.strip_prefix("no such column: "))
            .and_then(|name| {
                let name = normalize_ident(rules, name);
                aliases.windows.iter().find(|(window, _)| *window == name)
            });
        Ok(match window {
            Some((_, alias)) => Some(format!(
                "misuse of aliased window function {}",
                alias.as_str()
            )),
            None => bad,
        })
    }

    /// The error of a GROUP BY term of `one_select` that names the alias of
    /// an aggregate, as SQLite finds it: after it reads the alias, it
    /// refuses a term with an aggregate. A FROM item of the SELECT comes
    /// before the aliases, so the term names an alias only when no FROM item
    /// has the column. SQLite's parser drops the parentheses around the
    /// name, but not a COLLATE.
    fn aggregate_alias_in_group_by(&self, one_select: &ast::OneSelect) -> Result<Option<String>> {
        let ast::OneSelect::Select {
            columns,
            from,
            group_by: Some(group_by),
            ..
        } = one_select
        else {
            return Ok(None);
        };
        let rules = self.resolver.schema().ident_rules();
        let from_columns = from
            .as_ref()
            .map(|from| self.columns_visible_in_from(from))
            .unwrap_or_default();
        for term in &group_by.exprs {
            let (ast::Expr::Id(name) | ast::Expr::Name(name)) = unwrap_parens(term)? else {
                continue;
            };
            let name = normalize_ident(rules, name.as_str());
            if from_columns.contains(&VisibleColumn::bare(name.clone())) {
                continue;
            }
            // SQLite reads the first alias with the name.
            let aliased = columns.iter().find_map(|column| match column {
                ast::ResultColumn::Expr(expr, Some(alias))
                    if alias.is_explicit()
                        && crate::schema::ident::same(rules, alias.name().as_str(), &name) =>
                {
                    Some(expr)
                }
                _ => None,
            });
            if let Some(expr) = aliased {
                if self.has_aggregate(expr)? {
                    return Ok(Some(
                        "aggregate functions are not allowed in the GROUP BY clause".to_string(),
                    ));
                }
            }
        }
        Ok(None)
    }

    /// Whether `expr` calls an aggregate function outside its subqueries
    /// and window functions, so that SQLite gives it EP_Agg.
    fn has_aggregate(&self, expr: &ast::Expr) -> Result<bool> {
        let mut found = false;
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            let (name, arg_count, filter_over) = match e {
                ast::Expr::Exists(_) | ast::Expr::Subquery(_) => {
                    return Ok(WalkControl::SkipChildren)
                }
                ast::Expr::FunctionCall {
                    name,
                    distinctness: _distinctness,
                    args,
                    order_by: _order_by,
                    within_group: _within_group,
                    filter_over,
                    schema_expr: _schema_expr,
                } => (name, args.len(), filter_over),
                ast::Expr::FunctionCallStar {
                    name,
                    filter_over,
                    schema_expr: _schema_expr,
                } => (name, 0, filter_over),
                _ => return Ok(WalkControl::Continue),
            };
            if filter_over.over_clause.is_none()
                && self
                    .resolver
                    .resolve_function(name.as_str(), arg_count)
                    .ok()
                    .flatten()
                    .is_some_and(|func| func.is_aggregate())
            {
                found = true;
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(found)
    }

    /// Checks the FROM items of `from_clause`. Its subqueries and ON clauses
    /// see `outer_visible_columns`, the columns of the query around the
    /// SELECT of the clause. As SQLite reads an ON term as a part of the
    /// WHERE clause, the ON clauses also see the columns of each item of the
    /// list, also of an item after their join, without a name that two items
    /// have (see [Self::clause_scope]), and the result aliases `aliases` of the
    /// SELECT, if any. The arguments of its table-valued functions see
    /// `table_call_visible_columns`. The ON clauses and the USING clauses
    /// also read `left_of_first`, the columns of the items before the clause,
    /// as the table of an UPDATE, which its subqueries do not see.
    /// `left_rowid_names` are the names of `left_of_first` that name only a
    /// row id, see [Self::table_rowid_names].
    fn joined_tables(
        &self,
        from_clause: &ast::FromClause,
        outer_visible_columns: &[VisibleColumn],
        aliases: Option<&ClauseAliases>,
        table_call_visible_columns: &[VisibleColumn],
        left_of_first: &[VisibleColumn],
        left_rowid_names: &[&str],
    ) -> Result<Option<String>> {
        let on_scope = self.clause_scope(
            outer_visible_columns,
            left_of_first,
            left_rowid_names,
            Some(from_clause),
        );
        self.list_items(
            from_clause,
            outer_visible_columns,
            aliases,
            table_call_visible_columns,
            left_of_first,
            &on_scope,
        )
    }

    /// [Self::joined_tables] for `from_clause`, a FROM list, or a group in
    /// parentheses that is a part of one ([FromGroup::PartOfList]). The ON
    /// clauses see the names of `on_scope`, the scope of that list.
    fn list_items(
        &self,
        from_clause: &ast::FromClause,
        outer_visible_columns: &[VisibleColumn],
        aliases: Option<&ClauseAliases>,
        table_call_visible_columns: &[VisibleColumn],
        left_of_first: &[VisibleColumn],
        on_scope: &FromScope,
    ) -> Result<Option<String>> {
        let bad = match (
            super::expand::from_group(&from_clause.select, true),
            from_clause.select.as_ref(),
        ) {
            (Some(super::expand::FromGroup::PartOfList), ast::SelectTable::Sub(group, _)) => self
                .list_items(
                group,
                outer_visible_columns,
                aliases,
                table_call_visible_columns,
                left_of_first,
                on_scope,
            )?,
            (_, first) => {
                self.select_table(first, outer_visible_columns, table_call_visible_columns)?
            }
        };
        if let Some(bad) = bad {
            return Ok(Some(bad));
        }
        let first_columns = self.select_table_visible_columns(&from_clause.select);
        // The columns of the items on the left of each join, for its USING
        // clause. None when the check does not know the columns of one of
        // them: an item has at least one column.
        let mut left_columns =
            (!first_columns.is_empty()).then(|| merge_column_lists(left_of_first, &first_columns));

        for join in &from_clause.joins {
            if let Some(bad) = self.select_table(
                &join.table,
                outer_visible_columns,
                table_call_visible_columns,
            )? {
                return Ok(Some(bad));
            }
            let join_visible_columns = self.select_table_visible_columns(&join.table);
            if let (Some(ast::JoinConstraint::Using(names)), Some(left), false) = (
                &join.constraint,
                &left_columns,
                join_visible_columns.is_empty(),
            ) {
                if let Some(bad) = self.using_column_error(names, left, &join_visible_columns) {
                    return Ok(Some(bad));
                }
            }
            if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                let bad = match aliases {
                    Some(aliases) => {
                        self.clause_expr(expr, &on_scope.with_aliases(&aliases.names), aliases)?
                    }
                    None => self.expr(expr, &on_scope.names)?,
                };
                if let Some(bad) = bad {
                    return Ok(Some(bad));
                }
            }
            left_columns = left_columns
                .filter(|_| !join_visible_columns.is_empty())
                .map(|left| merge_column_lists(&left, &join_visible_columns));
        }

        Ok(None)
    }

    /// The error of a USING clause with the names `names` when the items on
    /// the left of the join, with the columns `left`, or the joined item,
    /// with the columns `right`, have no column of one of these names, as
    /// SQLite's sqlite3ProcessJoin finds it.
    fn using_column_error(
        &self,
        names: &[ast::Name],
        left: &[VisibleColumn],
        right: &[VisibleColumn],
    ) -> Option<String> {
        let rules = self.resolver.schema().ident_rules();
        names
            .iter()
            .find(|name| {
                let name = VisibleColumn::bare(normalize_ident(rules, name.as_str()));
                !left.contains(&name) || !right.contains(&name)
            })
            .map(|name| {
                format!(
                    "cannot join using column {} - column not present in both tables",
                    name.as_str()
                )
            })
    }

    fn select_table(
        &self,
        select_table: &ast::SelectTable,
        outer_visible_columns: &[VisibleColumn],
        table_call_visible_columns: &[VisibleColumn],
    ) -> Result<Option<String>> {
        match select_table {
            // As in SQLite, a subquery in FROM sees the columns of the query
            // around its SELECT, but not the other FROM items of that SELECT.
            ast::SelectTable::Select { select, .. } => self.select(select, outer_visible_columns),
            // A group in parentheses is a SELECT of its own, whose ON terms
            // do not see the result aliases of the SELECT around it.
            ast::SelectTable::Sub(from_clause, _) => self.joined_tables(
                from_clause,
                outer_visible_columns,
                None,
                table_call_visible_columns,
                &[],
                &[],
            ),
            // As in SQLite, the arguments of a table-valued function see the
            // FROM items of its SELECT and the aliases of its result columns.
            ast::SelectTable::TableCall(_, args, _, _) => {
                for arg in args {
                    if let Some(bad) = self.expr(arg, table_call_visible_columns)? {
                        return Ok(Some(bad));
                    }
                }
                Ok(None)
            }
            ast::SelectTable::Table(name, ..) => self.read_error_of_table(name),
        }
    }

    /// The error of a FROM item with the name `name`: the error of the CTE
    /// that it reads, see [Self::read_error_of_cte], else the error of the
    /// view that it reads, see [Self::read_error_of_view].
    fn read_error_of_table(&self, name: &ast::QualifiedName) -> Result<Option<String>> {
        match self.read_error_of_cte(name) {
            Some(bad) => Ok(Some(bad)),
            None => self.read_error_of_view(name),
        }
    }

    /// The error of a FROM item with the name `name` when it reads a CTE of a
    /// WITH clause around the check, see [CteScope::read_errors].
    fn read_error_of_cte(&self, name: &ast::QualifiedName) -> Option<String> {
        if name.namespace.is_some() {
            return None;
        }
        let name = normalize_ident(self.resolver.schema().ident_rules(), name.name.as_str());
        let ctes = self.ctes.borrow();
        let scope = ctes
            .iter()
            .rev()
            .find(|scope| scope.names.contains(&name))?;
        let index = scope.names.iter().position(|cte| *cte == name)?;
        scope.read_errors[index].clone()
    }

    /// The error of a FROM item with the name `name` when it reads a view
    /// whose body names a column that does not exist after the drop. As
    /// SQLite's sqlite3ViewGetColumnNames, a statement reads the body of each
    /// view that it reads, so it fails with the error of that body. So a
    /// TEMP trigger that reads a TEMP view that the drop breaks stops the
    /// drop, as on main. A CTE with the name hides the view.
    fn read_error_of_view(&self, name: &ast::QualifiedName) -> Result<Option<String>> {
        let table_name = name.name.as_str();
        let name_norm = normalize_ident(self.resolver.schema().ident_rules(), table_name);
        if name.namespace.is_none()
            && self
                .ctes
                .borrow()
                .iter()
                .any(|scope| scope.names.contains(&name_norm))
        {
            return Ok(None);
        }
        let Some(namespace) = trigger_table_namespace(
            self.resolver,
            self.trigger_database_id,
            table_name,
            name.namespace.as_ref().map(|db_name| db_name.as_str()),
        ) else {
            return Ok(None);
        };
        let Some(view) = self.resolver.with_schema(namespace.database_id, |schema| {
            schema.get_view(namespace.id, table_name)
        }) else {
            return Ok(None);
        };
        let key = (namespace.database_id, name_norm);
        if let Some(bad) = self.view_read_errors.borrow().get(&key) {
            return Ok(bad.clone());
        }
        self.view_read_errors.borrow_mut().insert(key.clone(), None);
        // The body of the view has no NEW or OLD, and finds the tables of
        // its names from the database of the view, as a trigger of that
        // database does.
        let body_check = DropColumnCheck {
            owning_table_columns: None,
            ctes: std::cell::RefCell::new(Vec::new()),
            allow_bare_owning_columns: false,
            altered_table_norm: self.altered_table_norm,
            table_in_schema: self.table_in_schema,
            post_drop_table: self.post_drop_table,
            resolver: self.resolver,
            trigger_database_id: namespace.database_id,
            altered_database_id: self.altered_database_id,
            view_read_errors: self.view_read_errors,
        };
        let bad = body_check.select(&view.select_stmt, &[])?;
        self.view_read_errors.borrow_mut().insert(key, bad.clone());
        Ok(bad)
    }

    /// The names that the clauses of a SELECT with the FROM clause `from`
    /// see, where the queries around it see `outer_visible_columns`.
    /// `left_of_first` are the names of an item on the left of the FROM
    /// items, as the table of an UPDATE, which is one of the FROM items here.
    /// `left_rowid_names` are those of its names that name only a row id,
    /// see [Self::table_rowid_names].
    fn clause_scope(
        &self,
        outer_visible_columns: &[VisibleColumn],
        left_of_first: &[VisibleColumn],
        left_rowid_names: &[&str],
        from: Option<&ast::FromClause>,
    ) -> FromScope {
        let ambiguous = from
            .map(|from| self.ambiguous_columns_in_from(from, left_of_first, left_rowid_names))
            .unwrap_or_default();
        let names = merge_column_lists(
            &merge_column_lists(outer_visible_columns, left_of_first),
            &from
                .map(|from| self.columns_visible_in_from(from))
                .unwrap_or_default(),
        )
        .into_iter()
        .filter(|name| {
            !name
                .bare_column()
                .is_some_and(|column| ambiguous.iter().any(|ambiguous| ambiguous == column))
        })
        .collect();
        FromScope { names, ambiguous }
    }

    /// The names that read the columns of the FROM items of `from_clause`,
    /// as the planner reads the groups in parentheses among them
    /// ([super::expand::from_scope_items]). So in `FROM x, (t) AS k`, `k.a`
    /// names the column `a` of `t`, and `t.a` names no column, as in SQLite.
    fn columns_visible_in_from(&self, from_clause: &ast::FromClause) -> Vec<VisibleColumn> {
        super::expand::from_scope_items(from_clause, from_clause.joins.len())
            .iter()
            .fold(Vec::new(), |visible, (item, _)| {
                merge_column_lists(&visible, &self.select_table_visible_columns(item))
            })
    }

    /// The names without a table name that two FROM items of `from_clause`
    /// have, as the planner reads the groups in parentheses among them, or
    /// an item and `left_of_first`, the names of an item on the left of the
    /// list. As in SQLite's lookupName, such a name is ambiguous in the
    /// SELECT of the clause, unless a USING clause or a NATURAL join merges
    /// the columns. A name of a row id (`left_rowid_names` for
    /// `left_of_first`, see [Self::table_rowid_names]) names a row id only
    /// when no item has a column of the name, as SQLite's lookupName finds a
    /// row id. So it is ambiguous only when two items have a row id and no
    /// item has such a column.
    fn ambiguous_columns_in_from(
        &self,
        from_clause: &ast::FromClause,
        left_of_first: &[VisibleColumn],
        left_rowid_names: &[&str],
    ) -> Vec<String> {
        let rules = self.resolver.schema().ident_rules();
        // A name with a table name, as `t.a`, is no name without one.
        let mut seen: Vec<String> = left_of_first
            .iter()
            .filter_map(VisibleColumn::bare_column)
            .filter(|column| !left_rowid_names.contains(column))
            .map(str::to_string)
            .collect();
        // The names of the row id of each item that has one.
        let mut rowid_names: Vec<&str> = left_rowid_names.to_vec();
        let mut ambiguous: Vec<String> = Vec::new();
        for (item, join) in super::expand::from_scope_items(from_clause, from_clause.joins.len()) {
            let item_rowid_names = self.item_rowid_names(&item);
            // The names of the columns of the item, without the names with a
            // table name that the check adds, as `t.a`.
            let columns: Vec<String> = self
                .select_table_visible_columns(&item)
                .iter()
                .filter_map(VisibleColumn::bare_column)
                .filter(|column| !item_rowid_names.contains(column))
                .map(str::to_string)
                .collect();
            rowid_names.extend(item_rowid_names);
            let natural = join.is_some_and(|join| {
                matches!(
                    join.operator,
                    ast::JoinOperator::TypedJoin(Some(join_type))
                        if join_type.contains(ast::JoinType::NATURAL)
                )
            });
            let using: Vec<String> = match join.and_then(|join| join.constraint.as_ref()) {
                Some(ast::JoinConstraint::Using(names)) => names
                    .iter()
                    .map(|name| normalize_ident(rules, name.as_str()))
                    .collect(),
                _ => Vec::new(),
            };
            for column in columns {
                if !seen.contains(&column) {
                    seen.push(column);
                } else if !natural && !using.contains(&column) && !ambiguous.contains(&column) {
                    ambiguous.push(column);
                }
            }
        }
        for name in ROWID_STRS {
            if !seen.iter().any(|column| column == name)
                && rowid_names
                    .iter()
                    .filter(|rowid_name| **rowid_name == name)
                    .count()
                    > 1
            {
                ambiguous.push(name.to_string());
            }
        }
        ambiguous
    }

    /// The names of the row id of the table that `item`, a FROM item, reads,
    /// see [Self::table_rowid_names]. Empty for a CTE, a subquery, a group in
    /// parentheses or a table-valued function.
    fn item_rowid_names(&self, item: &ast::SelectTable) -> Vec<&'static str> {
        match item {
            ast::SelectTable::Table(name, ..) if self.cte_columns(name).is_none() => self
                .table_rowid_names(
                    name.name.as_str(),
                    name.namespace.as_ref().map(|name| name.as_str()),
                ),
            _ => Vec::new(),
        }
    }

    /// The names of the row id of the table `table_name`, as
    /// [Self::table_columns] finds it, that name no column of it: rowid, oid
    /// and _rowid_ (see [implicit_rowid_names]). Empty for a table without a
    /// row id, a virtual table or a view.
    fn table_rowid_names(
        &self,
        table_name: &str,
        explicit_db_name: Option<&str>,
    ) -> Vec<&'static str> {
        let Some(namespace) = trigger_table_namespace(
            self.resolver,
            self.trigger_database_id,
            table_name,
            explicit_db_name,
        ) else {
            return Vec::new();
        };
        if namespace.database_id == self.altered_database_id
            && crate::schema::ident::same(
                self.resolver.schema().ident_rules(),
                table_name,
                self.altered_table_norm,
            )
        {
            return implicit_rowid_names(self.post_drop_table).collect();
        }
        self.resolver
            .with_schema(namespace.database_id, |schema| {
                schema
                    .get_table(namespace.id, table_name)
                    .and_then(|table| table.btree())
                    .map(|table| implicit_rowid_names(&table).collect())
            })
            .unwrap_or_default()
    }

    fn select_table_visible_columns(&self, select_table: &ast::SelectTable) -> Vec<VisibleColumn> {
        match select_table {
            ast::SelectTable::Table(qualified_name, alias, _) => {
                match self.cte_columns(qualified_name) {
                    Some(columns) => {
                        let rules = self.resolver.schema().ident_rules();
                        let qualifier = alias.as_ref().map_or_else(
                            || normalize_ident(rules, qualified_name.name.as_str()),
                            |alias| normalize_ident(rules, alias.name().as_str()),
                        );
                        with_qualified_names(columns, &qualifier)
                    }
                    None => self.qualified_table_visible_columns(qualified_name, alias.as_ref()),
                }
            }
            ast::SelectTable::TableCall(qualified_name, _, alias, _) => {
                self.qualified_table_visible_columns(qualified_name, alias.as_ref())
            }
            // As in SQLite, the alias of a subquery names its columns, also
            // when the alias is the name of a table, as `t` in `SELECT t.c
            // FROM (SELECT c FROM u) AS t`.
            ast::SelectTable::Select { alias, .. } => {
                let columns = self
                    .select_table_column_names(select_table)
                    .unwrap_or_default();
                match alias {
                    Some(alias) => with_qualified_names(
                        columns,
                        &normalize_ident(
                            self.resolver.schema().ident_rules(),
                            alias.name().as_str(),
                        ),
                    ),
                    None => columns.into_iter().map(VisibleColumn::bare).collect(),
                }
            }
            // A group of more items in parentheses keeps the names of its
            // items. As in SQLite, its alias also names its columns: in `(t
            // JOIN w) AS k`, `t.a` and `k.a` name the column `a` of `t`.
            ast::SelectTable::Sub(from_clause, alias) => {
                let columns = self.columns_visible_in_from(from_clause);
                match alias {
                    Some(alias) => {
                        let names = self
                            .select_table_column_names(select_table)
                            .unwrap_or_default();
                        let qualifier = normalize_ident(
                            self.resolver.schema().ident_rules(),
                            alias.name().as_str(),
                        );
                        merge_column_lists(&columns, &with_qualified_names(names, &qualifier))
                    }
                    None => columns,
                }
            }
        }
    }

    fn qualified_table_visible_columns(
        &self,
        qualified_name: &ast::QualifiedName,
        alias: Option<&ast::As>,
    ) -> Vec<VisibleColumn> {
        let columns = self
            .table_columns(
                qualified_name.name.as_str(),
                qualified_name.namespace.as_ref().map(|name| name.as_str()),
            )
            .unwrap_or_default();
        let qualifier = alias.map_or_else(
            || {
                normalize_ident(
                    self.resolver.schema().ident_rules(),
                    qualified_name.name.as_str(),
                )
            },
            |alias| normalize_ident(self.resolver.schema().ident_rules(), alias.name().as_str()),
        );
        let mut visible = with_qualified_names(columns.clone(), &qualifier);
        if alias.is_none() {
            if let Some(db_name) = &qualified_name.namespace {
                let database =
                    normalize_ident(self.resolver.schema().ident_rules(), db_name.as_str());
                // Without an alias, the qualifier is the name of the table.
                visible.extend(
                    columns.iter().map(|column| {
                        VisibleColumn::doubly_qualified(&database, &qualifier, column)
                    }),
                );
            }
        }
        visible
    }

    /// The columns of the CTE that `name` names, when a WITH clause around
    /// the check has a CTE with that name and `name` has no database name.
    /// None for a CTE whose columns the view code cannot read. The check then
    /// reads the name as the name of a table, as main did for each CTE.
    fn cte_columns(&self, name: &ast::QualifiedName) -> Option<Vec<String>> {
        if name.namespace.is_some() {
            return None;
        }
        let rules = self.resolver.schema().ident_rules();
        let name = normalize_ident(rules, name.name.as_str());
        let ctes = self.ctes.borrow();
        let scope = ctes
            .iter()
            .rev()
            .find(|scope| scope.names.contains(&name))?;
        let cte = scope.columns.as_ref()?.get(&name)?;
        Some(
            cte.columns
                .iter()
                .map(|column| normalize_ident(rules, &column.column.name))
                .collect(),
        )
    }

    /// Checks one expression node for a column reference that does not resolve
    /// after the DROP COLUMN, and returns that reference as written.
    fn column_ref(&self, e: &ast::Expr, valid_columns: &[VisibleColumn]) -> Option<String> {
        let owning_table_columns = &self.owning_table_columns;
        let allow_bare_owning_columns = self.allow_bare_owning_columns;
        match e {
            ast::Expr::Id(col) | ast::Expr::Name(col) => {
                let col_norm = normalize_ident(self.resolver.schema().ident_rules(), col.as_str());
                let is_visible = valid_columns.contains(&VisibleColumn::bare(col_norm.clone()))
                    || (allow_bare_owning_columns
                        && owning_table_columns
                            .as_ref()
                            .is_some_and(|cols| cols.contains(&col_norm)));
                // With double-quoted strings on, a name in double quotes that
                // names no column is a string, as when the trigger runs. SQLite
                // resolves the names of both checks with the setting of the
                // connection: renameTestFunc turns the setting off only while
                // it parses the schema after the change.
                let is_string = col.quoted_with('"') && self.resolver.dqs_dml.is_enabled();
                if !is_visible && !is_string {
                    return Some(col.to_string());
                }
            }
            ast::Expr::Qualified(ns, col) => {
                let ns_norm = normalize_ident(self.resolver.schema().ident_rules(), ns.as_str());
                let col_norm = normalize_ident(self.resolver.schema().ident_rules(), col.as_str());
                if crate::schema::ident::same(self.resolver.schema().ident_rules(), &ns_norm, "new")
                    || crate::schema::ident::same(
                        self.resolver.schema().ident_rules(),
                        &ns_norm,
                        "old",
                    )
                {
                    // NEW.col / OLD.col — validate against owning table columns
                    if let Some(ref cols) = owning_table_columns {
                        if !cols.contains(&col_norm) {
                            return Some(format!("{ns}.{col}"));
                        }
                    }
                } else {
                    if valid_columns.contains(&VisibleColumn::qualified(&ns_norm, &col_norm)) {
                        return None;
                    }
                    if valid_columns
                        .iter()
                        .any(|valid| valid.has_qualifier(None, &ns_norm))
                    {
                        return Some(format!("{ns}.{col}"));
                    }
                    // table.col — validate against that table's columns
                    let table_cols = self.table_columns(&ns_norm, None);
                    if let Some(cols) = table_cols {
                        if !cols.contains(&col_norm) {
                            return Some(format!("{ns}.{col}"));
                        }
                    }
                }
            }
            ast::Expr::DoublyQualified(db_name, table_name, col) => {
                let database_norm =
                    normalize_ident(self.resolver.schema().ident_rules(), db_name.as_str());
                let table_norm =
                    normalize_ident(self.resolver.schema().ident_rules(), table_name.as_str());
                let col_norm = normalize_ident(self.resolver.schema().ident_rules(), col.as_str());
                if valid_columns.contains(&VisibleColumn::doubly_qualified(
                    &database_norm,
                    &table_norm,
                    &col_norm,
                )) {
                    return None;
                }
                if valid_columns
                    .iter()
                    .any(|valid| valid.has_qualifier(Some(&database_norm), &table_norm))
                {
                    return Some(format!("{db_name}.{table_name}.{col}"));
                }
                let table_cols = self.table_columns(&table_norm, Some(db_name.as_str()));
                if let Some(cols) = table_cols {
                    if !cols.contains(&col_norm) {
                        return Some(format!("{db_name}.{table_name}.{col}"));
                    }
                }
            }
            _ => {}
        }
        None
    }

    /// The names that read the columns of `tbl_name`, the table of an UPDATE
    /// or DELETE of the trigger, as `a` and `t.a`. As in SQLite's
    /// lookupName, a name such as `t.a` in a subquery names the column of
    /// the table also when a FROM item of the subquery is named `t` and has
    /// no column `a`.
    fn command_table_visible_columns(&self, tbl_name: &ast::Name) -> Vec<VisibleColumn> {
        self.table_columns(tbl_name.as_str(), None)
            .map(|columns| {
                with_qualified_names(
                    columns,
                    &normalize_ident(self.resolver.schema().ident_rules(), tbl_name.as_str()),
                )
            })
            .unwrap_or_default()
    }

    /// Gets the column names of a table or view, from the post-drop table if
    /// it is the altered table, also in the bodies of views.
    fn table_columns(
        &self,
        table_name: &str,
        explicit_db_name: Option<&str>,
    ) -> Option<Vec<String>> {
        let DropColumnCheck {
            altered_table_norm,
            table_in_schema,
            post_drop_table,
            resolver,
            trigger_database_id,
            altered_database_id,
            ..
        } = *self;
        let lookup_namespace =
            trigger_table_namespace(resolver, trigger_database_id, table_name, explicit_db_name)?;

        if lookup_namespace.database_id == altered_database_id
            && crate::schema::ident::same(
                resolver.schema().ident_rules(),
                table_name,
                altered_table_norm,
            )
        {
            return Some(referenceable_column_names(post_drop_table));
        }
        let table_columns = resolver.with_schema(lookup_namespace.database_id, |s| {
            s.get_table(lookup_namespace.id, table_name)
                .map(|t| match t.btree() {
                    Some(bt) => referenceable_column_names(&bt),
                    // A virtual table, also a table-valued function such as
                    // json_each, gives all its columns, also the hidden ones,
                    // as in SQLite.
                    None => t
                        .columns()
                        .iter()
                        .map(|column| normalize_ident(s.ident_rules(), &column.name))
                        .collect(),
                })
        });
        // A view gives the columns of its body, where the altered table has
        // the columns after the drop, also through other views.
        table_columns.or_else(|| {
            let views = crate::schema::view::ViewBodyColumns::default();
            with_source_schemas(resolver, lookup_namespace.database_id, |schemas| {
                let schemas =
                    schemas.with_altered_table(table_in_schema, post_drop_table.columns(), &views);
                let view = schemas.schema().get_view(lookup_namespace.id, table_name)?;
                let names = |columns: &[crate::schema::Column]| {
                    columns
                        .iter()
                        .map(|column| {
                            normalize_ident(resolver.schema().ident_rules(), &column.name)
                        })
                        .collect()
                };
                // When the code cannot read the columns of the body, the
                // view keeps the columns that it has.
                Some(
                    crate::schema::view::columns_of_view(lookup_namespace.id, &view, schemas)
                        .map_or_else(|_| names(&view.columns), |columns| names(&columns)),
                )
            })
        })
    }
}

/// The names that the clauses of a SELECT, or of an UPDATE with a FROM
/// clause, see, as [DropColumnCheck::clause_scope] finds them.
struct FromScope {
    /// The names of the FROM items and of the queries around, without the
    /// names in `ambiguous`.
    names: Vec<VisibleColumn>,
    /// The names without a table name that two FROM items have. As in
    /// SQLite's lookupName, such a name is ambiguous in the SELECT and in its
    /// subqueries that do not have it, also when a query around them has it.
    /// So it names no column there.
    ambiguous: Vec<String>,
}

impl FromScope {
    /// The names that a clause that can name the result aliases `aliases`
    /// sees, as WHERE or an ON term. SQLite's lookupName reads an alias only
    /// for a name that no FROM item has, so an alias does not make an
    /// ambiguous name visible.
    fn with_aliases(&self, aliases: &[String]) -> Vec<VisibleColumn> {
        let aliases: Vec<VisibleColumn> = aliases
            .iter()
            .filter(|alias| !self.ambiguous.contains(alias))
            .cloned()
            .map(VisibleColumn::bare)
            .collect();
        merge_column_lists(&self.names, &aliases)
    }
}

/// A name that reads a column in the DROP COLUMN check of a trigger, with
/// its parts normalized: `a`, `t.a` or `main.t.a`. The parts stay apart, so
/// the name `[t.a]` of a column named `t.a` is not the name `t.a` of the
/// column `a` of the table `t`.
#[derive(Clone, PartialEq, Eq)]
struct VisibleColumn {
    /// The database name of a name such as `main.t.a`. Only a name with a
    /// table qualifier has one.
    database: Option<String>,
    /// The table qualifier of a name such as `t.a` or `main.t.a`.
    table: Option<String>,
    column: String,
}

impl VisibleColumn {
    fn bare(column: String) -> Self {
        Self {
            database: None,
            table: None,
            column,
        }
    }

    fn qualified(table: &str, column: &str) -> Self {
        Self {
            database: None,
            table: Some(table.to_string()),
            column: column.to_string(),
        }
    }

    fn doubly_qualified(database: &str, table: &str, column: &str) -> Self {
        Self {
            database: Some(database.to_string()),
            table: Some(table.to_string()),
            column: column.to_string(),
        }
    }

    /// The column name of a name without a table qualifier.
    fn bare_column(&self) -> Option<&str> {
        self.table.is_none().then_some(self.column.as_str())
    }

    /// Whether the name has the table qualifier `table`, and the database
    /// name `database`.
    fn has_qualifier(&self, database: Option<&str>, table: &str) -> bool {
        self.table.as_deref() == Some(table) && self.database.as_deref() == database
    }
}

/// `columns`, the names of the columns of a FROM item, and each of them with
/// the qualifier `qualifier`, as `t.a`: the names that read these columns.
fn with_qualified_names(columns: Vec<String>, qualifier: &str) -> Vec<VisibleColumn> {
    let qualified: Vec<VisibleColumn> = columns
        .iter()
        .map(|column| VisibleColumn::qualified(qualifier, column))
        .collect();
    columns
        .into_iter()
        .map(VisibleColumn::bare)
        .chain(qualified)
        .collect()
}

/// Names that an expression can use to refer to a column of `table`, including
/// the implicit rowid names when the table has a rowid.
fn referenceable_column_names(table: &BTreeTable) -> Vec<String> {
    let mut names: Vec<String> = table
        .columns()
        .iter()
        .map(|c| normalize_ident(table.name.rules(), &c.name))
        .collect();
    names.extend(implicit_rowid_names(table).map(str::to_string));
    names
}

/// The implicit names of the row id of `table`, when it has one: rowid, oid
/// and _rowid_, without the names of its columns.
fn implicit_rowid_names(table: &BTreeTable) -> impl Iterator<Item = &'static str> + '_ {
    ROWID_STRS.into_iter().filter(move |rowid_name| {
        table.has_rowid
            && !table
                .columns()
                .iter()
                .any(|column| normalize_ident(table.name.rules(), &column.name) == *rowid_name)
    })
}

fn resolve_trigger_command_table_for_alter(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name_norm: &str,
) -> Option<Arc<BTreeTable>> {
    // A statement of a trigger names its table without a database name.
    let namespace = trigger_table_namespace(resolver, trigger_database_id, table_name_norm, None)?;
    resolver.with_schema(namespace.database_id, |schema| {
        schema.get_btree_table(namespace.id, table_name_norm)
    })
}

/// The namespace where a trigger of the database `trigger_database_id` finds
/// the table or view `table_name`, which the trigger names with the database
/// name `explicit_db_name`. As in SQLite, a TEMP trigger finds a name without
/// a database name in temp, then in main, then in the attached databases.
fn trigger_table_namespace(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name: &str,
    explicit_db_name: Option<&str>,
) -> Option<NamespaceRef> {
    if let Some(db_name) = explicit_db_name {
        resolver
            .resolve_namespace(&ast::QualifiedName::fullname(
                ast::Name::exact(db_name.to_string()),
                ast::Name::exact(table_name.to_string()),
            ))
            .ok()
    } else if trigger_database_id == crate::TEMP_DB_ID {
        resolver
            .resolve_unqualified_existing(table_name, |schema, namespace, name| {
                schema.get_table(namespace, name).is_some()
                    || schema.get_view(namespace, name).is_some()
                    || schema.get_materialized_view(namespace, name).is_some()
            })
            .ok()
    } else {
        Some(NamespaceRef::root_of(trigger_database_id))
    }
}

/// Whether `expr` calls a window function outside its subqueries, so that
/// SQLite gives it EP_Win.
fn has_window_function(expr: &ast::Expr) -> Result<bool> {
    let mut found = false;
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        match e {
            ast::Expr::Exists(_) | ast::Expr::Subquery(_) => Ok(WalkControl::SkipChildren),
            ast::Expr::InSelect {
                lhs,
                not: _not,
                rhs: _rhs,
            } => {
                // The left side of IN is outside the subquery.
                found |= has_window_function(lhs)?;
                Ok(WalkControl::SkipChildren)
            }
            ast::Expr::FunctionCall { filter_over, .. }
            | ast::Expr::FunctionCallStar { filter_over, .. } => {
                found |= filter_over.over_clause.is_some();
                Ok(WalkControl::Continue)
            }
            _ => Ok(WalkControl::Continue),
        }
    })?;
    Ok(found)
}

fn merge_column_lists(left: &[VisibleColumn], right: &[VisibleColumn]) -> Vec<VisibleColumn> {
    let mut result = left.to_vec();
    for col in right {
        if !result.contains(col) {
            result.push(col.clone());
        }
    }
    result
}
