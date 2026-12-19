use crate::alloc::{TursoFromIterator, TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::ast::{self, TableInternalId};
use crate::dialect::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, CatalogCmd, CmdContext,
    Dialect, DropColumn, DropColumnInTableForeignKey, NewOwner, RenameColumn, RenameTable,
    RewrittenTrigger, RewrittenView, TempTriggerOfRenamedTable,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::ident::IdentRules;
use crate::schema::RelationKind;
use crate::sync::Arc;
use crate::translate::row_security;
use crate::types::StrictType;
use crate::util::EnclosingScopes;
use crate::{turso_assert, turso_assert_eq, turso_assert_ne, SymbolTable};
use compact_str::CompactString;

use super::{
    index::emit_refill_index,
    planner::ROWID_STRS,
    schema::{self, check_column_type, validate_default_expr},
    trigger_exec::{triggers_on_object, TriggerOnObject, TriggerRow},
};
use crate::{
    schema::alter_table::{
        rename_identifiers, rewrite_check_expr_table_refs, rewrite_trigger_cmd_table_refs,
        rewrite_view_sql_for_column_rename,
    },
    schema::{
        collect_column_dependencies_of_expr, BTreeTable, CheckConstraint, Column, ColumnLayout,
        ConstraintPlacement, ForeignKey, FromDefinitionFlags, Index, Schema, Table, UniqueSet,
        EXPR_INDEX_SENTINEL,
    },
    storage::pager::CreateBTreeFlags,
    translate::{
        collate::key_collation,
        emitter::{emit_check_constraints, gencol::compute_virtual_columns, Resolver},
        expr::{
            bind_self_reference, emit_stored_column, expr_type::column_type,
            translate_expr_no_constant_opt, walk_expr, walk_expr_mut, NoConstantOptReason,
            SelfReference, WalkControl,
        },
        expression_index::single_table_column_usage,
        fkeys::{emit_fk_restrict_halt, fk_constraint_info},
        foreign_key_check::emit_check_of_child,
        index::{check_index_key_column, expression_type_ordering},
        plan::{ColumnMask, ColumnUsedMask, JoinedTable, Operation, TableReferences},
        trigger::create_trigger_to_sql,
    },
    util::{
        normalize_ident, parse_negated_numeric_literal, parse_numeric_literal,
        PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX,
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, DmlColumnContext, DmlRowForm, ProgramBuilder},
        insn::{to_u32, AddColumnData, AddConstraintData, Cookie, Insn, RegisterOrLiteral},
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
            crate::bail_parse_error!("Object name reserved for internal use: {}", new_table_name);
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
        ast::Literal::True => Ok(Value::from_i64(1)),
        ast::Literal::False => Ok(Value::from_i64(0)),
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

/// Existing rows read the DEFAULT of a column added with a custom type as the
/// type stores it, so when the table has rows, encode the default once here
/// and discard it: a default the type can't store fails the ALTER instead of
/// every later read.
fn emit_add_column_custom_type_default_check(
    program: &mut ProgramBuilder,
    original_btree: &Arc<BTreeTable>,
    database_id: usize,
    column: &Column,
    resolver: &Resolver,
) -> Result<()> {
    // Without a DEFAULT existing rows read NULL, which no type encodes; a
    // plain type's DEFAULT is checked by default_type_mismatch.
    let custom_type = resolver
        .schema()
        .resolve_type(&column.ty_str, original_btree.is_strict)?;
    if let (Some(default_expr), Some(_)) = (column.bound_default(), custom_type) {
        emit_if_table_has_rows(program, original_btree, database_id, |program| {
            let default_reg = program.alloc_register();
            crate::translate::expr::emit_encoded_default(
                program,
                column,
                default_expr,
                &original_btree.name.key(),
                crate::translate::expr::DefaultTarget::Register(default_reg),
                resolver,
            )
        })?;
    }
    Ok(())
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
fn emit_column_constraints_validation(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    column: &Column,
    constraints: &[ast::NamedColumnConstraint],
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
) -> Result<()> {
    let database_id = namespace.database_id;
    let has_notnull = column.notnull();
    let mut check_constraints = column_checks(column, constraints);
    if table.is_strict {
        let (_, domain_checks) = resolver.with_schema(database_id, |schema| {
            schema.column_domain_constraints(column)
        })?;
        check_constraints.extend(domain_checks);
    }

    let virtual_column_check = if table.is_strict && column.is_virtual_generated() {
        let custom_type = resolver.with_schema(database_id, |schema| {
            schema.resolve_type(&column.ty_str, true)
        })?;
        if column.is_array() || custom_type.is_some() {
            Some(VirtualColumnCheck::Store)
        } else {
            match column.strict_type(&table.name)? {
                StrictType::Stores(storage_class) => {
                    Some(VirtualColumnCheck::Kind(storage_class.value_type()))
                }
                StrictType::Any => None,
            }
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

            match virtual_column_check {
                Some(VirtualColumnCheck::Kind(value_type)) => {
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
                Some(VirtualColumnCheck::Store) => {
                    // Store a copy, so the CHECK constraints below see the computed
                    // value as reads of the column do.
                    let store_reg = program.alloc_register();
                    program.emit_insn(Insn::Copy {
                        src_reg: result_reg,
                        dst_reg: store_reg,
                        extra_amount: 0,
                    });
                    crate::translate::expr::emit_custom_type_encode_columns(
                        program,
                        resolver,
                        std::slice::from_ref(column),
                        store_reg,
                        None,
                        &table.name.key(),
                        &ColumnLayout::Identity { column_count: 1 },
                    )?;
                }
                None => {}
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

            if has_notnull {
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
        resolver.catalog.dialect.supports_namespaces(),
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
        return Err(LimboError::ParseError(format!(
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
                schema_version,
            )?;
        }
        ast::AlterTableBody::DropColumn(column_name) => {
            let column_name = column_name.as_str();
            row_security::reject_change_of_policy_column(
                resolver,
                namespace,
                table_name,
                column_name,
            )?;

            // Tables always have at least one column.
            turso_assert_ne!(btree.columns().len(), 0);

            let (dropped_index, column) = btree.get_column(column_name).ok_or_else(|| {
                LimboError::ParseError(format!("no such column: \"{column_name}\""))
            })?;

            // PostgreSQL can drop the only column of a table, but it refuses
            // to drop a column that a foreign key references. That refusal
            // must come before the refusal below.
            resolver.with_schema(database_id, |schema| {
                connection.dialect().checks().check_column_removal(
                    connection,
                    schema,
                    namespace.id,
                    &btree,
                    dropped_index,
                )
            })?;

            if btree.columns().len() == 1 {
                return Err(LimboError::ParseError(format!(
                    "cannot drop column \"{column_name}\": no other columns exist"
                )));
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
                return Err(LimboError::ParseError(format!(
                    "cannot drop column \"{column_name}\": PRIMARY KEY"
                )));
            }

            if column.unique()
                || btree.unique_sets.iter().any(|set| {
                    set.columns.iter().any(|c| {
                        c.name == normalize_ident(resolver.schema().ident_rules(), column_name)
                    })
                })
            {
                return Err(LimboError::ParseError(format!(
                    "cannot drop column \"{column_name}\": UNIQUE"
                )));
            }

            let col_normalized = normalize_ident(resolver.schema().ident_rules(), column_name);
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
                    return Err(LimboError::ParseError(format!(
                        "cannot drop column \"{column_name}\": it is referenced in the index {}; position in index is {pos_in_index}, position in table is {}",
                        index.name.as_str(), indexed_col.pos_in_table
                    )));
                }
                // Referenced in expression index
                for pos in 0..index.columns.len() {
                    if let Some(expr) = index.index_column_expr(pos, btree.columns()) {
                        if reads_dropped_column(expr) {
                            return Err(LimboError::ParseError(format!(
                                "error in index {} after drop column: no such column: {column_name}",
                                index.name.as_str()
                            )));
                        }
                    }
                }
                // Referenced in partial index
                if let Some(where_clause) = index.bound_where_clause() {
                    if reads_dropped_column(where_clause) {
                        return Err(LimboError::ParseError(format!(
                            "cannot drop column \"{column_name}\": indexed"
                        )));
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
            match resolver.catalog.dialect.drop_column_in_table_foreign_key() {
                DropColumnInTableForeignKey::Refuse => {
                    if let Some(child) = btree
                        .foreign_keys
                        .iter()
                        .filter(|fk| fk.placement == ConstraintPlacement::Table)
                        .find_map(|fk| {
                            fk.child_columns.iter().find(|c| {
                                crate::schema::ident::same(
                                    resolver.schema().ident_rules(),
                                    c,
                                    column_name,
                                )
                            })
                        })
                    {
                        return Err(LimboError::UndefinedColumn(format!(
                            "error in table {table_name} after drop column: unknown column \"{child}\" in foreign key definition"
                        )));
                    }
                }
                DropColumnInTableForeignKey::DropConstraint => {}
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
                    return Err(LimboError::ParseError(format!(
                        "error in table {table_name} after drop column: must have at least one non-generated column"
                    )));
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
                && ROWID_STRS.iter().any(|name| {
                    crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        name,
                        &col_normalized,
                    )
                });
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
                    return Err(LimboError::ParseError(format!(
                        "error in table {table_name} after drop column: no such column: {column_name}"
                    )));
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
            let table_name_norm = normalize_ident(resolver.schema().ident_rules(), table_name);
            for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
                if let Some(missing_table) = validate_trigger_table_refs_after_rename(
                    &trigger_entry.trigger,
                    &table_name_norm,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::ParseError(format!(
                        "error in trigger {}: no such table: {}",
                        trigger_entry.trigger.name, missing_table
                    )));
                }
                if let Some(bad_col) = validate_trigger_columns_after_drop(
                    &trigger_entry.trigger,
                    &table_name_norm,
                    &btree,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::ParseError(format!(
                        "error in trigger {}: no such column: {}",
                        trigger_entry.trigger.name, bad_col
                    )));
                }
                if let Some(bad_col) = validate_trigger_columns_after_drop(
                    &trigger_entry.trigger,
                    &table_name_norm,
                    &post_drop_btree,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::ParseError(format!(
                        "error in trigger {} after drop column: no such column: {}",
                        trigger_entry.trigger.name, bad_col
                    )));
                }
            }
            check_view_triggers_after_alter(
                &ViewTriggerCheck {
                    resolver,
                    connection,
                    views: &[],
                    triggers: &[],
                    after: "after drop column",
                },
                namespace,
                post_drop_btree,
            )?;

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
            if let Some(usage) = schema::find_object_using_sequence(
                resolver,
                connection,
                namespace,
                &owned_sequences,
                schema::DroppedWithSequences::Column {
                    table: &table_name_norm,
                    column: &col_normalized,
                },
            )? {
                return Err(LimboError::dependent_objects(
                    format!(
                        "column {col_normalized} of table {}",
                        resolver.with_schema(database_id, |schema| {
                            connection.dialect().relation_name_in_messages(
                                connection,
                                schema,
                                namespace.id,
                                &table_name_norm,
                            )
                        })
                    ),
                    vec![usage],
                ));
            }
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
                db: database_id,
                namespace: namespace.id,
                table: btree.name.key(),
                column_index: dropped_index,
            });
        }
        ast::AlterTableBody::AddColumn(col_def) => {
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
            let rowid_alias_dialect = connection.dialect();
            let can_be_rowid_alias = col_def
                .col_type
                .as_ref()
                .is_some_and(|ty| rowid_alias_dialect.typing().can_be_rowid_alias(ty));
            let mut column = Column::from_definition(
                &col_def,
                FromDefinitionFlags::empty()
                    .with(FromDefinitionFlags::InStrictTable, btree.is_strict),
                can_be_rowid_alias,
            )?;

            if btree.columns().len() >= crate::types::MAX_COLUMN {
                return Err(LimboError::ParseError(format!(
                    "too many columns on {}",
                    btree.name.key()
                )));
            }

            let new_column_name = column.name.clone();
            if btree.get_column(&new_column_name).is_some() {
                return Err(LimboError::ParseError(
                    "duplicate column name: ".to_string() + &new_column_name,
                ));
            }

            check_column_type(&col_def, table_name, btree.is_strict, &resolver.catalog)?;
            column.bind_default(resolver)?;
            crate::translate::schema::check_default_type(&column, resolver)?;
            let default_type_mismatch = btree.is_strict && strict_default_type_mismatch(&column)?;
            if btree.is_strict {
                column.resolve_custom_type(resolver.schema())?;
                let ty = column_type(&column, true, resolver.schema());
                key_collation(column.text_collation(), &ty, resolver.schema())?;
            }

            // If a column has no explicit DEFAULT but its custom type defines
            // one, propagate the type-level DEFAULT to the column so that
            // existing rows get the type default instead of NULL.
            if column.default.is_none() {
                if let Ok(Some(resolved)) = resolver
                    .schema()
                    .resolve_type(&column.ty_str, btree.is_strict)
                {
                    if let Some(type_default) = resolved.default_expr() {
                        column.default = Some(Box::new(type_default.clone()));
                        column.bind_default(resolver)?;
                    }
                }
            }

            // TODO: All quoted ids will be quoted with `[]`, we should store some info from the parsed AST
            btree.columns_mut().push(column.clone());
            let self_table = Table::BTree(Arc::new(btree.clone()));
            for constraint in &constraints {
                let (expr, kind) = match &constraint.constraint {
                    ast::ColumnConstraint::Check { expr, .. } => (expr, SelfReference::Check),
                    ast::ColumnConstraint::Generated { expr, .. } => {
                        (expr, SelfReference::GeneratedColumn)
                    }
                    _ => continue,
                };
                bind_self_reference(
                    &mut expr.as_ref().clone(),
                    &self_table,
                    TableInternalId::SELF_TABLE,
                    namespace,
                    kind,
                    resolver,
                )?;
            }

            btree.replace_column_foreign_keys(
                &new_column_name,
                &constraints,
                resolver.catalog.dialect.supports_namespaces(),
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
            let new_column = btree
                .columns()
                .last()
                .expect("ADD COLUMN appended a column");
            if btree.is_key_column(new_column) {
                resolver
                    .schema()
                    .check_column_can_be_key(new_column, btree.is_strict)?;
            }

            // Propagate domain CHECK and NOT NULL constraints to the newly
            // added column. Without this, columns typed with a domain would
            // silently skip domain-level enforcement after ALTER TABLE.
            // The other columns already have the constraints of their
            // domains.
            let new_column_index = btree.columns().len() - 1;
            resolver.with_schema(database_id, |schema| {
                btree.propagate_domain_constraints_of_column(schema, new_column_index)
            })?;
            // Refresh local `column` from btree so that domain NOT NULL is
            // visible to the empty-table check below.
            column = btree.columns().last().unwrap().clone();

            if is_stored {
                btree.check_stored_columns_have_no_composite_types(resolver.schema())?;
                emit_halt_if_table_has_rows(
                    program,
                    &original_btree,
                    database_id,
                    "cannot add a STORED column",
                )?;
            }

            let mut computes_default_for_existing_rows = false;
            if !is_generated {
                // Check if we need to verify the table is empty at runtime.
                let type_default = resolver
                    .schema()
                    .resolve_type(&column.ty_str, btree.is_strict)
                    .ok()
                    .flatten()
                    .and_then(|r| r.default_expr().cloned());
                let effective_default = column.bound_default().or(type_default.as_ref());

                // SQLite is very strict about what constitutes a "constant" default
                // for ALTER TABLE ADD COLUMN: only literals, signed literals, and
                // bare identifiers qualify. Anything else — (5 + 3), random(),
                // CURRENT_TIMESTAMP — is permitted only if the table is empty,
                // checked at runtime (mirroring SQLite's sqlite3ErrorIfNotEmpty).
                // PostgreSQL instead writes the default into every existing row.
                let has_non_constant_default = column
                    .default
                    .as_ref()
                    .is_some_and(|default| !add_column_leaves_default_unstored(default));
                computes_default_for_existing_rows = (has_non_constant_default
                    || dialect_converts_default(&column, resolver)?)
                    && connection
                        .dialect()
                        .add_column_computes_default_for_existing_rows();
                // A default computed for each row is checked for NULL row by row
                // in emit_column_constraints_validation.
                let needs_notnull_check = column.notnull()
                    && !computes_default_for_existing_rows
                    && effective_default.is_none_or(crate::util::expr_contains_null);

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
                if btree.is_strict && !computes_default_for_existing_rows {
                    emit_add_column_custom_type_default_check(
                        program,
                        &original_btree,
                        database_id,
                        &column,
                        resolver,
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

            emit_column_constraints_validation(
                program,
                &btree,
                &column,
                &constraints,
                resolver,
                connection,
                namespace,
            )?;

            let cmd_context = CmdContext::new(connection, resolver, database_id);
            resolver.catalog.dialect.catalog().emit(
                program,
                &cmd_context,
                &CatalogCmd::AddColumn(AddColumn {
                    namespace: namespace.id,
                    name: &normalize_ident(resolver.schema().ident_rules(), table_name),
                    table: &btree,
                    statement: input,
                }),
            )?;
            program.emit_insn(Insn::SetCookie {
                db: database_id,
                cookie: Cookie::SchemaVersion,
                value: schema_version as i32 + 1,
                p5: 0,
            });
            program.emit_insn(Insn::AddColumn {
                data: Box::new(AddColumnData {
                    db: database_id,
                    namespace: namespace.id,
                    table: table_name.to_owned(),
                    column,
                    check_constraints: btree.check_constraints.to_vec(),
                    foreign_keys: btree.foreign_keys.to_vec(),
                }),
            });
        }
        ast::AlterTableBody::RenameTo(new_name) => {
            let new_name = new_name.as_str();
            let normalized_old_name = normalize_ident(resolver.schema().ident_rules(), table_name);
            let normalized_new_name = normalize_ident(resolver.schema().ident_rules(), new_name);
            let mut temp_triggers_to_rewrite: Vec<TempTriggerOfRenamedTable> = Vec::new();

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

            for trigger_entry in collect_triggers_for_alter_target(resolver, namespace) {
                if let Some(missing_table) = validate_trigger_table_refs_after_rename(
                    &trigger_entry.trigger,
                    &normalized_old_name,
                    resolver,
                    trigger_entry.namespace.database_id,
                    database_id,
                )? {
                    return Err(LimboError::ParseError(format!(
                        "error in trigger {}: no such table: {}",
                        trigger_entry.trigger.name, missing_table
                    )));
                }
                if trigger_entry.namespace.database_id == crate::TEMP_DB_ID {
                    let temp_trigger_targets_renamed_table = crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        &trigger_entry.trigger.table_name,
                        &normalized_old_name,
                    )
                        && super::trigger_exec::temp_trigger_is_on(
                            resolver,
                            &trigger_entry.trigger,
                            namespace,
                        );
                    // Pass the renamed database's NAME so the rewrite
                    // only touches triggers whose `tbl_name.namespace`
                    // actually points at the db we are renaming in
                    // (or is unqualified). Otherwise a temp trigger
                    // referencing `aux.t` would be wrongly rewritten
                    // during `ALTER TABLE main.t RENAME TO ...`.
                    let renamed_db_name = resolver
                        .namespace_name(database_id)
                        .unwrap_or_else(|| "main".to_string());
                    let new_sql = rewrite_trigger_sql_for_table_rename(
                        connection.dialect().as_ref(),
                        &trigger_entry.trigger.sql,
                        table_name,
                        new_name,
                        &renamed_db_name,
                    )?;
                    if new_sql != trigger_entry.trigger.sql {
                        temp_triggers_to_rewrite.push(TempTriggerOfRenamedTable {
                            name: trigger_entry.trigger.name.clone(),
                            sql: new_sql,
                            is_on_the_table: temp_trigger_targets_renamed_table,
                        });
                    }
                }
            }

            let temp_schema_version = if !temp_triggers_to_rewrite.is_empty() {
                Some(program.begin_write_on_database(crate::TEMP_DB_ID, resolver)?)
            } else {
                None
            };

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
                    stored_old_name: &mangled_table_name,
                    stored_new_name: &mangled_new_name,
                    temp_triggers: &temp_triggers_to_rewrite,
                    statement: input,
                }),
            )?;

            if let Some(temp_schema_version) = temp_schema_version {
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
                return Err(LimboError::ParseError(format!(
                    "no such column: \"{from}\""
                )));
            };

            if !crate::schema::ident::same(resolver.schema().ident_rules(), col_name, from)
                && btree.get_column(col_name).is_some()
            {
                return Err(LimboError::ParseError(format!(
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
                        check_column_type(
                            &definition,
                            table_name,
                            btree.is_strict,
                            &resolver.catalog,
                        )?;
                        let replacement_column = btree.column_for_alter(
                            column_index,
                            &definition,
                            resolver.schema(),
                            &*connection.dialect(),
                        )?;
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
                        // of the new type and go through its ENCODE, even when the
                        // affinity stays the same (e.g. TEXT -> varchar(3)).
                        let strict_type_changed = btree.is_strict
                            && strict_column_type_changed(
                                old_column,
                                &replacement_column,
                                resolver.schema(),
                            );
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
                    resolver.catalog.dialect.supports_namespaces(),
                )?;
                let column = &table.columns()[column_index];
                let ty = column_type(column, table.is_strict, resolver.schema());
                key_collation(column.text_collation(), &ty, resolver.schema())?;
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
                let column = &altered_table.columns()[column_index];
                let is_index_column =
                    table_indexes
                        .iter()
                        .flat_map(|index| &index.columns)
                        .any(|index_column| {
                            index_column.expression().is_none()
                                && index_column.pos_in_table == column_index
                        });
                if is_index_column || altered_table.is_key_column(column) {
                    resolver
                        .schema()
                        .check_column_can_be_key(column, altered_table.is_strict)?;
                }
                reject_change_of_indexed_column_order(
                    &original_btree,
                    altered_table,
                    &table_indexes,
                    column_index,
                    resolver.schema(),
                    resolver.catalog.symbol_table,
                    resolver.catalog.dialect.as_ref(),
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
                        return Err(LimboError::ParseError(format!(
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
                        connection,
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
                        Err(LimboError::ParseError(message)) => {
                            let error =
                                if let Some(column) = message.strip_prefix("no such column: ") {
                                    format!(
                                        "error in trigger {} after rename: no such column: {}",
                                        trigger_entry.trigger.name, column
                                    )
                                } else {
                                    format!(
                                        "error in trigger {} after rename column: {}",
                                        trigger_entry.trigger.name, message
                                    )
                                };
                            return Err(LimboError::ParseError(error));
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
                views_to_rewrite = resolver.with_schema(database_id, |s| -> Result<_> {
                    let mut rewrites = Vec::new();
                    for (view_name, view) in s.views(namespace.id) {
                        if let Some(rewritten) = rewrite_view_sql_for_column_rename(
                            connection.dialect().as_ref(),
                            &view.sql,
                            s,
                            namespace.id,
                            table_name,
                            &target_db_name,
                            from,
                            col_name,
                        )? {
                            rewrites.push(RewrittenView {
                                namespace,
                                name: view_name.to_string(),
                                sql: rewritten.sql,
                            });
                        }
                    }
                    Ok(rewrites)
                })?;
                // Also search temp schema for views referencing the renamed column
                // (temp views can reference main/attached tables).
                if database_id != crate::TEMP_DB_ID {
                    let temp_rewrites =
                        resolver.with_schema(crate::TEMP_DB_ID, |s| -> Result<_> {
                            let mut rewrites = Vec::new();
                            for (view_name, view) in s.views(NamespaceId::ROOT) {
                                if let Some(rewritten) = rewrite_view_sql_for_column_rename(
                                    connection.dialect().as_ref(),
                                    &view.sql,
                                    s,
                                    NamespaceId::ROOT,
                                    table_name,
                                    &target_db_name,
                                    from,
                                    col_name,
                                )? {
                                    rewrites.push(RewrittenView {
                                        namespace: NamespaceRef::root_of(crate::TEMP_DB_ID),
                                        name: view_name.to_string(),
                                        sql: rewritten.sql,
                                    });
                                }
                            }
                            Ok(rewrites)
                        })?;
                    views_to_rewrite.extend(temp_rewrites);
                }
            }
            if rename {
                let mut renamed = btree.clone();
                renamed.rename_column_in_keys(old_column_name, col_name);
                renamed.columns_mut()[column_index].name = col_name.to_string();
                check_view_triggers_after_alter(
                    &ViewTriggerCheck {
                        resolver,
                        connection,
                        views: &views_to_rewrite,
                        triggers: &triggers_to_rewrite,
                        after: "after rename",
                    },
                    namespace,
                    renamed,
                )?;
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
                }),
            });
        }
    };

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
    schema_version: u32,
) -> Result<()> {
    program.flags.set_checks_existing_rows(true);
    let database_id = namespace.database_id;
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
                dialect.supports_namespaces(),
                btree.name.rules(),
                dialect.foreign_key_column_count_check(),
            )?);
            // As for CREATE TABLE, the dialect decides what to do with a
            // foreign key if its parent table or columns cannot be its key.
            dialect.checks().check_foreign_key_target(&|| {
                schema::foreign_key_target_problem(&fk, &btree, false, namespace, resolver)
            })?;
            schema::check_references_privilege(&fk, database_id, resolver, connection)?;
            // PostgreSQL checks the privilege before the types.
            resolver.with_schema(database_id, |s| {
                let Some(parent) = s.get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
                else {
                    return Ok(());
                };
                dialect
                    .checks()
                    .check_foreign_key_column_types(s, &fk, &btree, &parent)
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
            // CREATE TABLE can also compare the types of the two sides of each
            // comparison in a CHECK of a STRICT table. It does this only if the
            // dialect asks for it. Only the PostgreSQL translator makes ADD
            // CONSTRAINT, and the PostgreSQL dialect does not ask for this
            // check. A dialect that asks for it must add the check here.
            turso_assert!(
                !(btree.is_strict
                    && resolver
                        .catalog
                        .dialect
                        .core_checks_check_constraint_types()),
                "ADD CHECK does not compare the types in a CHECK of a STRICT table"
            );
            schema::check_check_constraint_type(expr, &bound_expr, &btree, &resolver.catalog)?;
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
    // (`Schema::handle_schema_row`). Then the schema does not change at the
    // next load. The load parses the SQL and then resolves the types. When it
    // resolves the types, it drops the UNIQUE set of a PRIMARY KEY that becomes
    // the rowid.
    let stored_table_name = resolver.mangle_name(namespace, btree.name.as_str());
    let mut loaded = resolver
        .catalog
        .dialect
        .parse_table_sql(&btree.to_sql_as(&stored_table_name), btree.root_page)?;
    resolver.with_schema(database_id, |schema| {
        loaded.resolve_types_and_domains(schema)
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
        }),
    });
    Ok(())
}

/// The error of ALTER TABLE ADD CONSTRAINT UNIQUE on the columns of another
/// UNIQUE or PRIMARY KEY constraint of the table. The PostgreSQL frontend
/// reports it as 0A000.
pub const REPEATED_UNIQUE_COLUMNS_NOT_SUPPORTED: &str = "a UNIQUE constraint with the columns of another UNIQUE or PRIMARY KEY constraint of the table is not supported";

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
    let mut columns = crate::alloc::Vec::try_with_capacity_ext(set.columns.len())?;
    for key in &set.columns {
        let Some((position, column)) = table.get_column(&key.name) else {
            crate::bail_parse_error!("no such column: {}", key.name);
        };
        let ty = column_type(column, table.is_strict, schema);
        key_collation(key.collation, &ty, schema)?;
        // The automatic index is an index like the index of CREATE INDEX, so it
        // accepts the same columns.
        check_index_key_column(column, &key.name, table, &resolver.catalog)?;
        columns.try_push((position, key.sort_order))?;
    }
    // A load of the table text keeps only the first of two UNIQUE or PRIMARY
    // KEY constraints with the same columns. If the table has two such
    // constraints, the second constraint loses its index at the next load. For
    // this reason, the code compares the new set with the constraints as the
    // load reads them. In that list, a PRIMARY KEY that becomes the rowid
    // because of its type is still a constraint.
    let stored_table_name = resolver.mangle_name(namespace, table.name.as_str());
    let loaded = resolver
        .catalog
        .dialect
        .parse_table_sql(&table.to_sql_as(&stored_table_name), table.root_page)?;
    if loaded
        .unique_sets
        .iter()
        .any(|other| other.has_same_columns(set, table.name.rules()))
    {
        crate::bail_parse_error!("{REPEATED_UNIQUE_COLUMNS_NOT_SUPPORTED}");
    }

    // SQLite numbers the automatic indexes of a table from 1, in the order
    // of its UNIQUE and PRIMARY KEY constraints. The new constraint is the
    // last one, so its index gets the next number.
    let mangled_table_name = resolver.mangle_name(namespace, &table.name.key());
    let mut number = table_indexes
        .iter()
        .filter(|index| {
            index
                .name
                .as_str()
                .starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
        })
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

    let root_reg = program.alloc_register();
    program.emit_insn(Insn::CreateBtree {
        db: namespace.database_id,
        root: root_reg,
        flags: CreateBTreeFlags::new_index(),
    });
    let index = Arc::new(Index::automatic_from_unique(
        table,
        (row_name(number), 0),
        columns,
        set.conflict_clause,
        &set.columns,
        set.constraint_name.clone(),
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
            name: format!("{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{mangled_table_name}_{number}"),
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

/// How ADD COLUMN checks a new virtual column of a STRICT table against the
/// rows already in the table.
enum VirtualColumnCheck {
    /// The value must have this kind, as in a STRICT column of a plain type.
    Kind(crate::types::ValueType),
    /// The value must store as the column's custom or array type does.
    Store,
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
            resolver,
        )?;
    }

    let dml_ctx = DmlColumnContext::layout(
        table.columns(),
        base_dest_reg,
        rowid_reg,
        layout,
        DmlRowForm::Stored,
    );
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

/// Whether the dialect's cast on assignment changes the DEFAULT of `column`
/// when a row stores it.
fn dialect_converts_default(column: &Column, resolver: &Resolver) -> Result<bool> {
    let Some(default) = column.bound_default() else {
        return Ok(false);
    };
    let source = || {
        crate::translate::expr::expr_type::cast_source_of(
            default,
            &crate::translate::expr::expr_type::TypeEnv::new(None, resolver),
            resolver.schema(),
        )
    };
    let converted =
        crate::translate::emitter::new_values::assignment_cast(default, &source, column, resolver)?;
    Ok(converted.is_some_and(|converted| converted != *default))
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
        crate::bail_parse_error!("relation \"{normalized_name}\" does not exist");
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
        ast::AlterTableBody::RenameTo(_) | ast::AlterTableBody::AlterColumn { .. } => {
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
    schema: &Schema,
    syms: &SymbolTable,
    dialect: &dyn Dialect,
) -> Result<()> {
    let column_name = original_table.columns()[column_index].name.as_str();
    let new_column = &rewritten_table.columns()[column_index];
    for index in indexes {
        for (pos, index_column) in index.columns.iter().enumerate() {
            let order_changes = if index_column.pos_in_table == column_index {
                // After a reopen the index column takes the new column's
                // order, unless the index names its own COLLATE, which a
                // type with its own order does not accept.
                match index_column.explicit_collation {
                    Some(_) if new_column.type_ordering().is_some() => {
                        return Err(LimboError::ParseError(format!(
                            "cannot ALTER COLUMN \"{column_name}\": index {} names a COLLATE for it, and the new type has its own order",
                            index.name.as_str()
                        )));
                    }
                    Some(_) => false,
                    None => index_column.collation != new_column.collation(),
                }
            } else if index_column.pos_in_table == EXPR_INDEX_SENTINEL {
                // An index expression sorts in the order of its type, which
                // the column's new type can change, as for `x * 2`. The bound
                // expression names columns by position, which ALTER COLUMN
                // does not change.
                let expr = index
                    .bound_key_expr(pos)
                    .expect("expression index column must have an expression");
                expression_type_ordering(expr, original_table, schema, syms, dialect)
                    != expression_type_ordering(expr, rewritten_table, schema, syms, dialect)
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
fn indexes_affected_by_column_rewrite(
    original_table: &BTreeTable,
    rewritten_table: &BTreeTable,
    indexes: &[Arc<Index>],
    column_index: usize,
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
fn rewrite_index_for_column_rewrite(
    index: &Index,
    rewritten_table: &BTreeTable,
    old_column_name: &str,
    new_column_name: &str,
) -> Arc<Index> {
    let mut rewritten_index = index.clone();
    for column in &mut rewritten_index.columns {
        if let Some(expr) = &mut column.expr {
            rename_identifiers(
                rewritten_table.name.rules(),
                expr.as_mut(),
                old_column_name,
                new_column_name,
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

fn strict_column_type_changed(old: &Column, new: &Column, schema: &Schema) -> bool {
    if old.array_dimensions() != new.array_dimensions() {
        return true;
    }
    match (
        schema.get_type_def(&old.ty_str, true),
        schema.get_type_def(&new.ty_str, true),
    ) {
        (None, None) => match (
            StrictType::named(&old.ty_str),
            StrictType::named(&new.ty_str),
        ) {
            (Some(old_type), Some(new_type)) => old_type != new_type,
            // Rewriting re-checks every row, so a name that isn't a STRICT
            // type never skips the check.
            (None, _) | (_, None) => true,
        },
        (Some(_), Some(_)) => !old.has_same_declared_type(new),
        _ => true,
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
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(original_btree.clone()));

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
                resolver,
            )?;
        }

        if let Some(column_index) = converted_column {
            // Computed again for each row, so that e.g. gen_random_uuid() gives
            // each row its own value. Not hoisted because the encode below
            // rewrites the register in place.
            let value_source = match source_column_by_schema_idx[column_index] {
                Some(source_column_idx) => {
                    crate::translate::expr::expr_type::cast_source_of_column_type(
                        &original_btree.columns()[source_column_idx],
                        resolver.schema(),
                    )
                }
                None => {
                    let default = rewritten_table.columns()[column_index]
                        .bound_default()
                        .expect("a rewritten column without a source value must have a default");
                    translate_expr_no_constant_opt(
                        program,
                        None,
                        default,
                        layout.to_register(base_dest_reg, column_index),
                        resolver,
                        NoConstantOptReason::CustomTypeEncode,
                    )?;
                    crate::translate::expr::expr_type::cast_source_of(
                        default,
                        &crate::translate::expr::expr_type::TypeEnv::new(None, resolver),
                        resolver.schema(),
                    )
                }
            };
            if rewritten_table.is_strict {
                emit_strict_column_conversion(
                    program,
                    resolver,
                    column_index,
                    value_source,
                    &original_btree,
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
                update_hook: false,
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
/// converts a new value: check it
/// against the new type, encode it with the new custom type (if any), and check
/// the encoded value against the storage type. `value_source` is the source of
/// the value before the conversion.
#[expect(clippy::too_many_arguments)]
fn emit_strict_column_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    column_index: usize,
    value_source: crate::dialect::CastSource,
    original_table: &BTreeTable,
    rewritten_table: &BTreeTable,
    start_reg: usize,
    layout: &ColumnLayout,
) -> Result<()> {
    let mut column_mask = ColumnMask::default();
    column_mask.set(column_index)?;
    let rewritten_table = Arc::new(rewritten_table.clone());

    // An array converted to a column that is not an array becomes its text,
    // such as `{1,2}`. A column added by ADD COLUMN is not in the original table.
    let original_column = original_table
        .columns()
        .get(column_index)
        .filter(|column| column.is_array());
    if let Some(column) = original_column {
        if !rewritten_table.columns()[column_index].is_array() {
            program.emit_insn(Insn::ArrayDecode {
                reg: layout.to_register(start_reg, column_index),
                element_output: crate::translate::expr::expr_type::column_type(
                    column,
                    original_table.is_strict,
                    resolver.schema(),
                )
                .element_output(resolver.schema()),
            });
        }
    }
    let mut sources = vec![crate::dialect::CastSource::Unnamed; rewritten_table.columns().len()];
    sources[column_index] = value_source;
    crate::translate::emitter::new_values::emit_input_conversion(
        program,
        resolver,
        &rewritten_table,
        start_reg,
        layout,
        crate::translate::emitter::new_values::StatementValues::Only(&column_mask),
        &sources,
    )?;
    crate::translate::expr::emit_custom_type_encode_columns(
        program,
        resolver,
        rewritten_table.columns(),
        start_reg,
        Some(&column_mask),
        &rewritten_table.name.key(),
        layout,
    )?;
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: layout.num_non_virtual_cols(),
        check_generated: false,
        table_reference: BTreeTable::type_check_table_ref(
            &rewritten_table,
            resolver.schema(),
            None,
        ),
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
            stored_old_name: &old_name_norm,
            stored_new_name: &new_name_norm,
            temp_triggers: &[],
            statement: input,
        }),
    )?;
    let schema_cur = cmd_context.sqlite_schema_cursor(program);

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

/* Triggers must be rewritten when a column is renamed, and DROP COLUMN on table T must be forbidden if any trigger on T references the column.
Here are some helpers related to that: */

/// Rewrite a trigger's SQL after the table it targets has been
/// renamed.
///
/// `renamed_db_name` is the name of the database whose table is being
/// renamed (e.g. `"main"` or an attached alias). It's used to make
/// sure we only rewrite triggers that actually target *this*
/// database's version of the table — previously we keyed only on the
/// unqualified table name, which incorrectly rewrote e.g.
/// `CREATE TEMP TRIGGER ... ON aux.t` during
/// `ALTER TABLE main.t RENAME TO ...`.
fn rewrite_trigger_sql_for_table_rename(
    dialect: &dyn crate::dialect::Dialect,
    trigger_sql: &str,
    old_table_name: &str,
    new_table_name: &str,
    renamed_db_name: &str,
) -> Result<String> {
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

    // Only rewrite when this trigger's `tbl_name` actually targets the
    // renamed database. An explicit qualifier that points elsewhere
    // (e.g. `ON aux.t`) must be left alone. An absent qualifier is
    // ambiguous — it may resolve to temp (if a shadow exists) or to
    // the parent schema — but treating "no qualifier + name match" as
    // targeting the renamed db matches what the previous
    // implementation did, and the caller already narrowed the
    // candidate set by iterating temp schema triggers for renames in
    // main only.
    let qualifier_matches = match tbl_name.namespace.as_ref() {
        Some(db) => crate::schema::ident::same(dialect.ident_rules(), db.as_str(), renamed_db_name),
        None => true,
    };
    let new_tbl_name = if qualifier_matches
        && crate::schema::ident::same(
            dialect.ident_rules(),
            tbl_name.name.as_str(),
            old_table_name,
        ) {
        ast::QualifiedName {
            namespace: tbl_name.namespace,
            name: ast::Name::exact(new_table_name.to_string()),
            alias: None,
        }
    } else {
        tbl_name
    };

    if let Some(ref mut when) = when_clause {
        rewrite_check_expr_table_refs(dialect.ident_rules(), when, old_table_name, new_table_name);
    }

    for cmd in &mut commands {
        rewrite_trigger_cmd_table_refs(dialect.ident_rules(), cmd, old_table_name, new_table_name);
    }

    Ok(ast::Stmt::CreateTrigger {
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
    .to_string())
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
    connection: &Arc<crate::Connection>,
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
    let trigger_table = match trigger_table_namespace {
        Some(namespace) => match resolver.with_schema(namespace.database_id, |schema| {
            schema.get_btree_table(namespace.id, &trigger_table_name)
        }) {
            Some(table) => Some(table),
            None => resolver
                .with_schema(namespace.database_id, |schema| {
                    schema.get_view(namespace.id, &trigger_table_name)
                })
                .map(|view| view_trigger_table(resolver, &view, namespace, connection))
                .transpose()?,
        },
        None => None,
    }
    .ok_or_else(|| {
        LimboError::ParseError(format!("trigger table not found: {trigger_table_name}"))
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
        return Err(LimboError::ParseError(format!(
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

    // Validate: if the WHEN clause contains a bare reference to the old column,
    // SQLite would error with "no such column". We must do the same.
    if let Some(when_expr) = &when_clause {
        let mut has_bare_old_col = false;
        walk_expr(when_expr, &mut |ex: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::Id(name) | ast::Expr::Name(name) = ex {
                if crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    name.as_str(),
                    &old_col_norm,
                ) {
                    has_bare_old_col = true;
                }
            }
            Ok(WalkControl::Continue)
        })?;
        if has_bare_old_col {
            return Err(LimboError::ParseError(format!(
                "error in trigger {}: no such column: {}",
                trigger_name.name.as_str(),
                old_col_norm
            )));
        }
    }

    let no_renamed_rows = HashSet::default();
    let rename = TriggerColumnRename {
        mode: ColumnRenameMode::Rewrite {
            new_col_norm: &new_col_norm,
        },
        trigger_table: &trigger_table,
        trigger_table_name: trigger_table_name_raw,
        is_renaming_trigger_table,
        target_table_name: &target_table_name,
        target_database_id,
        old_col_norm: &old_col_norm,
        database_id: trigger_database_id,
        resolver,
        renamed_rows: &no_renamed_rows,
    };
    let mut when_clause = when_clause;
    let mut commands = commands;
    let renamed_rows =
        rename.renamed_row_references(&new_event, when_clause.as_deref(), &commands)?;
    let rename = TriggerColumnRename {
        renamed_rows: &renamed_rows,
        ..rename
    };

    // The WHEN clause has no FROM clause, so a name in it outside of a
    // subquery can only be a column of NEW or OLD.
    if let Some(when_expr) = when_clause.as_deref_mut() {
        walk_expr_mut(when_expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
            match e {
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    rename.select(select, &TargetQualifiers::default())?;
                }
                ast::Expr::InSelect {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                } => {
                    rename.select(rhs, &TargetQualifiers::default())?;
                }
                _ => {
                    rename.row_reference(e)?;
                }
            }
            Ok(WalkControl::Continue)
        })?;
    }
    for cmd in &mut commands {
        rename.trigger_cmd(cmd)?;
    }

    rename.validate_trigger(&new_event, when_clause.as_deref(), &commands)?;

    // Reconstruct the SQL
    let new_sql = create_trigger_to_sql(
        temporary,
        if_not_exists,
        &trigger_name,
        time,
        &new_event,
        &tbl_name,
        for_each_row,
        when_clause.as_deref(),
        &commands,
    );

    // Validate the rewritten trigger against the dropped column.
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
            when_clause.as_deref().cloned(),
            commands.clone(),
            temporary,
            Some(target_database_id),
        );
        if let Some(bad_column) = validate_trigger_columns_after_drop(
            &rewritten_trigger,
            &target_table_name,
            trigger_table.as_ref(),
            resolver,
            trigger_database_id,
            target_database_id,
        )? {
            return Err(LimboError::ParseError(format!(
                "error in trigger {}: no such column: {}",
                trigger_name.name.as_str(),
                bad_column
            )));
        }
    }

    Ok(new_sql)
}

/// Refuses an ALTER TABLE that gives a table of `namespace` the columns of
/// `table_after`, when an INSTEAD OF trigger of a view whose columns the
/// change changes then reads a column of NEW or OLD that the view does not
/// have. SQLite reads each trigger before and after such a change
/// (renameTestSchema in alter.c). It fails with "error in trigger tr: no
/// such column: new.a" for a trigger that is wrong already, and with
/// "error in trigger tr after rename: no such column: new.a" for a trigger
/// that the change makes wrong.
///
/// The check reads the views of the database of the table, and the TEMP
/// views. A view can read the table through other views, and a view over
/// `*` reads all of its columns.
fn check_view_triggers_after_alter(
    check: &ViewTriggerCheck,
    namespace: NamespaceRef,
    table_after: BTreeTable,
) -> Result<()> {
    let temp = NamespaceRef::root_of(crate::TEMP_DB_ID);
    let views_with_triggers = check.views_with_triggers(namespace);
    let temp_views_with_triggers =
        if namespace.database_id != crate::TEMP_DB_ID && check.resolver.has_temp_database() {
            check.views_with_triggers(temp)
        } else {
            Vec::new()
        };
    if views_with_triggers.is_empty() && temp_views_with_triggers.is_empty() {
        return Ok(());
    }
    // The schema of the database before and after the change, where each
    // view has the columns that a statement on the view sees.
    let (schema_before, schema_after) =
        check
            .resolver
            .with_schema(namespace.database_id, |schema| -> Result<_> {
                let mut schema_before = crate::alloc::TryClone::try_clone(schema)?;
                let mut schema_after = crate::alloc::TryClone::try_clone(schema)?;
                schema_after.remove_table(namespace.id, table_after.name.as_str());
                schema_after.add_btree_table(namespace.id, Arc::new(table_after))?;
                check.set_rewritten_views(&mut schema_after, namespace);
                let names: Vec<String> = schema
                    .views(namespace.id)
                    .map(|(name, _)| name.to_string())
                    .collect();
                set_view_columns(&mut schema_before, namespace.id, &names)?;
                set_view_columns(&mut schema_after, namespace.id, &names)?;
                Ok((schema_before, schema_after))
            })?;
    check.triggers_of_views(
        namespace,
        &views_with_triggers,
        &schema_before,
        &schema_after,
    )?;
    if temp_views_with_triggers.is_empty() {
        return Ok(());
    }
    // A name without a database in a TEMP view finds an object of temp
    // first, then one of main, then one of an attached database
    // (sqlite3LocateTable). So the TEMP views read copies of the schemas of
    // the database of the table with the objects of main and temp over them.
    let mut temp_before = crate::alloc::TryClone::try_clone(&schema_before)?;
    let mut temp_after = crate::alloc::TryClone::try_clone(&schema_after)?;
    let databases_over: &[usize] = if namespace.database_id == crate::MAIN_DB_ID {
        &[crate::TEMP_DB_ID]
    } else {
        &[crate::MAIN_DB_ID, crate::TEMP_DB_ID]
    };
    for database_id in databases_over {
        check
            .resolver
            .with_schema(*database_id, |schema| -> Result<()> {
                temp_before.put_relations_of(schema)?;
                temp_after.put_relations_of(schema)
            })?;
    }
    check.set_rewritten_views(&mut temp_after, temp);
    let names: Vec<String> = check.resolver.with_schema(crate::TEMP_DB_ID, |schema| {
        schema
            .views(NamespaceId::ROOT)
            .map(|(name, _)| name.to_string())
            .collect()
    });
    set_view_columns(&mut temp_before, NamespaceId::ROOT, &names)?;
    set_view_columns(&mut temp_after, NamespaceId::ROOT, &names)?;
    check.triggers_of_views(temp, &temp_views_with_triggers, &temp_before, &temp_after)
}

/// What [check_view_triggers_after_alter] reads of an ALTER TABLE, besides
/// the new columns of the table.
struct ViewTriggerCheck<'a> {
    resolver: &'a Resolver<'a>,
    connection: &'a Arc<crate::Connection>,
    /// The views whose text a RENAME COLUMN rewrites. The check reads them
    /// with their new text, and reads their triggers also when the names of
    /// their columns stay.
    views: &'a [RewrittenView],
    /// The namespace, the name and the new text of each trigger that a
    /// RENAME COLUMN rewrites. The check reads such a trigger after the
    /// change with its new text.
    triggers: &'a [(NamespaceRef, String, String)],
    /// The words of the error for a trigger that the change makes wrong,
    /// such as "after rename".
    after: &'a str,
}

impl ViewTriggerCheck<'_> {
    /// The views of `namespace` that have INSTEAD OF triggers, with these
    /// triggers as DROP VIEW finds them, TEMP triggers included.
    fn views_with_triggers(&self, namespace: NamespaceRef) -> Vec<(String, Vec<TriggerOnObject>)> {
        self.resolver
            .with_schema(namespace.database_id, |schema| {
                schema
                    .views(namespace.id)
                    .map(|(name, _)| name.to_string())
                    .collect::<Vec<_>>()
            })
            .into_iter()
            .map(|name| {
                let view_triggers = triggers_on_object(self.resolver, namespace, &name, true);
                (name, view_triggers)
            })
            .filter(|(_, view_triggers)| !view_triggers.is_empty())
            .collect()
    }

    /// Gives each view of `namespace` in `schema` the text that a RENAME
    /// COLUMN gives it.
    fn set_rewritten_views(&self, schema: &mut crate::schema::Schema, namespace: NamespaceRef) {
        for view in self.views.iter().filter(|view| view.namespace == namespace) {
            let Ok(Some(ast::Cmd::Stmt(ast::Stmt::CreateView { select, .. }))) =
                crate::dialect::parse_statement(self.connection.dialect().as_ref(), &view.sql)
            else {
                continue;
            };
            if let Some(stored) = schema.view_mut(namespace.id, &view.name) {
                let stored = Arc::make_mut(stored);
                stored.sql.clone_from(&view.sql);
                stored.select_stmt = select;
            }
        }
    }

    /// Checks the triggers of each view of `views_with_triggers`, the views
    /// of `namespace` with their triggers, when the change changes the
    /// columns of the view or rewrites the view. `schema_before` and
    /// `schema_after` have the columns of the views before and after the
    /// change, and the FROM items of the triggers find their tables there.
    fn triggers_of_views(
        &self,
        namespace: NamespaceRef,
        views_with_triggers: &[(String, Vec<TriggerOnObject>)],
        schema_before: &crate::schema::Schema,
        schema_after: &crate::schema::Schema,
    ) -> Result<()> {
        let rules = schema_after.ident_rules();
        for (name, view_triggers) in views_with_triggers {
            let (Some(view_before), Some(view_after)) = (
                schema_before.get_view(namespace.id, name),
                schema_after.get_view(namespace.id, name),
            ) else {
                continue;
            };
            let rewritten = self
                .views
                .iter()
                .any(|view| view.namespace == namespace && view.name == *name);
            if !rewritten
                && crate::schema::alter_table::columns_equivalent(
                    rules,
                    &view_before.columns,
                    &view_after.columns,
                )
            {
                continue;
            }
            // The columns of a view that the extraction cannot find, such as
            // the columns of a VALUES view, are empty: the check skips such
            // a view.
            if view_after.columns.is_empty() {
                continue;
            }
            // The columns of the view before the change, as a statement on
            // the view sees them now.
            let table_before = self
                .resolver
                .with_schema(namespace.database_id, |schema| {
                    schema.get_view(namespace.id, name)
                })
                .map(|view| view_trigger_table(self.resolver, &view, namespace, self.connection))
                .transpose()?;
            for TriggerOnObject {
                database_id,
                trigger,
                ..
            } in view_triggers
            {
                // SQLite reads each trigger before the change too, and reports
                // a trigger that is wrong already without "after rename".
                if let Some(table_before) = &table_before {
                    if let Some(missing) =
                        missing_row_column(trigger, table_before.columns(), schema_before)?
                    {
                        return Err(LimboError::ParseError(format!(
                            "error in trigger {}: no such column: {missing}",
                            trigger.name
                        )));
                    }
                }
                let rewritten = rewritten_trigger(
                    self.connection.dialect().as_ref(),
                    self.triggers,
                    *database_id,
                    trigger,
                );
                let trigger_after = rewritten.as_ref().unwrap_or(trigger);
                if let Some(missing) =
                    missing_row_column(trigger_after, &view_after.columns, schema_after)?
                {
                    return Err(LimboError::ParseError(format!(
                        "error in trigger {} {}: no such column: {missing}",
                        trigger.name, self.after
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Sets the stored columns of the views `names` of `namespace` in `schema`
/// from the SELECT of each view, as a statement on the view sees them. A
/// view takes the stored columns of the views that it reads, so this repeats
/// until no view changes. Each round sets the columns of at least one more
/// view of a chain of views, so there are not more rounds than views. A view
/// that the extraction cannot read keeps its columns.
fn set_view_columns(
    schema: &mut crate::schema::Schema,
    namespace: NamespaceId,
    names: &[String],
) -> Result<()> {
    for _ in 0..=names.len() {
        let mut changed = false;
        for name in names {
            let view = schema
                .get_view(namespace, name)
                .expect("the schema has the views to set");
            let Ok(columns) =
                crate::schema::view::extract_view_columns(namespace, &view.select_stmt, schema)
            else {
                continue;
            };
            let mut columns = columns.flat_columns()?;
            // A view with a column list has one column for each name of the
            // list, whatever the number of columns of its SELECT
            // (sqlite3ViewGetColumnNames).
            if !view.explicit_columns.is_empty() {
                columns.truncate(view.explicit_columns.len());
                for (index, name) in view.explicit_columns.iter().enumerate() {
                    match columns.get_mut(index) {
                        Some(column) => column.name.clone_from(name),
                        None => columns.try_push(crate::schema::Column::new_default_text(
                            name.clone(),
                            String::new(),
                            None,
                        ))?,
                    }
                }
            }
            if crate::schema::alter_table::columns_equivalent(
                schema.ident_rules(),
                &view.columns,
                &columns,
            ) {
                continue;
            }
            let stored = schema
                .view_mut(namespace, name)
                .expect("the schema has the views to set");
            Arc::make_mut(stored).columns = columns;
            changed = true;
        }
        if !changed {
            break;
        }
    }
    Ok(())
}

/// `trigger` of the database `database_id` with the text that `triggers`
/// gives it, or None when `triggers` does not have it.
fn rewritten_trigger(
    dialect: &dyn crate::dialect::Dialect,
    triggers: &[(NamespaceRef, String, String)],
    database_id: usize,
    trigger: &crate::schema::Trigger,
) -> Option<crate::schema::Trigger> {
    let (_, _, sql) = triggers.iter().find(|(namespace, name, _)| {
        namespace.database_id == database_id && *name == trigger.name
    })?;
    let Ok(Some(ast::Cmd::Stmt(ast::Stmt::CreateTrigger {
        event,
        when_clause,
        commands,
        ..
    }))) = crate::dialect::parse_statement(dialect, sql)
    else {
        unreachable!("the text that ALTER TABLE writes for a trigger parses");
    };
    Some(crate::schema::Trigger {
        sql: sql.clone(),
        event,
        when_clause: when_clause.map(|when_clause| *when_clause),
        commands,
        ..trigger.clone()
    })
}

/// The first reference of `trigger` to a column of NEW or OLD, such as
/// `new.a`, that names no column when the rows of the trigger have
/// `columns`, as the trigger writes it. The FROM items of the trigger find
/// their tables in `schema`.
fn missing_row_column(
    trigger: &crate::schema::Trigger,
    columns: &[crate::schema::Column],
    schema: &crate::schema::Schema,
) -> Result<Option<String>> {
    let mut missing = None;
    crate::util::visit_trigger(
        trigger,
        &mut RowReferenceWalk::new(
            schema,
            columns,
            &trigger.event,
            None,
            |expr: &ast::Expr, reference: RowReference| {
                if missing.is_none() && reference == RowReference::Missing {
                    if let ast::Expr::Qualified(row, column) = expr {
                        missing = Some(format!("{}.{}", row.as_str(), column.as_str()));
                    }
                }
            },
        ),
    )?;
    Ok(missing)
}

/// The view `view` of `namespace` as the table of its INSTEAD OF triggers,
/// with the columns of the view as a statement on the view sees them now
/// (see [crate::translate::view_dml::bind_view_table]). ALTER TABLE cannot
/// change a view, so the rewrite of such a trigger and the check after the
/// rename only read the names of these columns.
fn view_trigger_table(
    resolver: &Resolver,
    view: &crate::schema::View,
    namespace: NamespaceRef,
    connection: &Arc<crate::Connection>,
) -> Result<Arc<BTreeTable>> {
    let mut ids = crate::vdbe::builder::TableRefIdCounter::new();
    let mut next_cte = 0;
    let mut binder = crate::translate::bind::BindContext::new(
        resolver.schema().ident_rules(),
        &mut ids,
        &mut next_cte,
        false,
    );
    crate::translate::view_dml::bind_view_table(view, namespace, resolver, &mut binder, connection)
}

#[derive(Clone, Copy)]
enum ColumnRenameMode<'a> {
    Validate,
    Rewrite { new_col_norm: &'a str },
}

impl<'a> ColumnRenameMode<'a> {
    fn rewritten_name(self) -> Option<&'a str> {
        match self {
            Self::Validate => None,
            Self::Rewrite { new_col_norm } => Some(new_col_norm),
        }
    }
}

#[derive(Clone, Default)]
struct TargetQualifiers {
    names: Vec<String>,
    unqualified_column_is_from_other_table: bool,
    ctes: rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>,
}

impl TargetQualifiers {
    fn with_from_tables<'a>(
        &self,
        from_tables: impl IntoIterator<Item = &'a ast::SelectTable>,
        rename: &TriggerColumnRename,
    ) -> Result<Self> {
        let TriggerColumnRename {
            target_table_name,
            old_col_norm,
            database_id,
            resolver,
            ..
        } = *rename;
        let mut names = self.names.clone();
        let mut from_has_target_table = false;
        let mut other_table_has_column = false;
        for select_table in from_tables {
            let is_cte = matches!(
                select_table,
                ast::SelectTable::Table(name, _, _)
                    if name.namespace.is_none()
                        && self.ctes.contains_key(&normalize_ident(
                            resolver.schema().ident_rules(),
                            name.name.as_str()
                        ))
            );
            match select_table {
                ast::SelectTable::Table(name, alias, _)
                    if !is_cte
                        && crate::schema::ident::same(
                            resolver.schema().ident_rules(),
                            name.name.as_str(),
                            target_table_name,
                        ) =>
                {
                    from_has_target_table = true;
                    let alias = alias.as_ref().map(|alias| {
                        normalize_ident(resolver.schema().ident_rules(), alias.name().as_str())
                    });
                    for qualifier in std::iter::once(target_table_name.to_string()).chain(alias) {
                        if !names.contains(&qualifier) {
                            names.push(qualifier);
                        }
                    }
                }
                ast::SelectTable::Table(name, _, _) | ast::SelectTable::TableCall(name, _, _)
                    if !is_cte =>
                {
                    other_table_has_column |=
                        trigger_from_table_has_column(resolver, database_id, name, old_col_norm);
                }
                _ => {
                    other_table_has_column |= resolver
                        .with_schema(database_id, |schema| {
                            crate::schema::view::select_table_column_names(
                                NamespaceId::ROOT,
                                select_table,
                                schema,
                                &self.ctes,
                            )
                        })?
                        .iter()
                        .any(|column| {
                            crate::schema::ident::same(
                                resolver.schema().ident_rules(),
                                column,
                                old_col_norm,
                            )
                        });
                }
            }
        }
        Ok(Self {
            names,
            unqualified_column_is_from_other_table: !from_has_target_table
                && (other_table_has_column || self.unqualified_column_is_from_other_table),
            ctes: self.ctes.clone(),
        })
    }
}

fn trigger_from_table_has_column(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name: &ast::QualifiedName,
    col_norm: &str,
) -> bool {
    let Some(namespace) = trigger_table_namespace(
        resolver,
        trigger_database_id,
        table_name.name.as_str(),
        table_name.namespace.as_ref().map(|db| db.as_str()),
    ) else {
        return false;
    };
    resolver.with_schema(namespace.database_id, |schema| {
        if let Some(table) = schema.get_table(namespace.id, table_name.name.as_str()) {
            return table.get_column_by_name(col_norm).is_some();
        }
        schema
            .get_view(namespace.id, table_name.name.as_str())
            .is_some_and(|view| {
                view.columns.iter().any(|column| {
                    crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        &column.name,
                        col_norm,
                    )
                })
            })
    })
}

#[derive(Clone, Copy)]
enum ColumnRenameExprTraversal {
    Normal,
    RewriteResultExpr,
}

fn no_such_column_error(column_ref: &str) -> LimboError {
    LimboError::ParseError(format!("no such column: {column_ref}"))
}

/// The trigger and the column that a walk of a trigger's commands renames, or
/// checks for references that no longer resolve after the rename.
#[derive(Clone, Copy)]
struct TriggerColumnRename<'a> {
    mode: ColumnRenameMode<'a>,
    trigger_table: &'a BTreeTable,
    trigger_table_name: &'a str,
    is_renaming_trigger_table: bool,
    target_table_name: &'a str,
    /// The database of the renamed table.
    target_database_id: usize,
    old_col_norm: &'a str,
    database_id: usize,
    resolver: &'a Resolver<'a>,
    /// The references `new.x` and `old.x` of the walked commands that name
    /// the renamed column (see [Self::renamed_row_references]).
    renamed_rows: &'a HashSet<*const ast::Expr>,
}

impl TriggerColumnRename<'_> {
    /// Checks, in `ColumnRenameMode::Validate`, that the rewritten trigger has
    /// no reference left to the old column name.
    fn validate_trigger(
        &self,
        event: &ast::TriggerEvent,
        when_clause: Option<&ast::Expr>,
        commands: &[ast::TriggerCmd],
    ) -> Result<()> {
        let mut when_clause = when_clause.cloned();
        let mut commands = commands.to_vec();
        let renamed_rows = self.renamed_row_references(event, when_clause.as_ref(), &commands)?;
        let validate = TriggerColumnRename {
            mode: ColumnRenameMode::Validate,
            renamed_rows: &renamed_rows,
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

        if let Some(when_expr) = &mut when_clause {
            validate.expr(
                when_expr,
                ColumnRenameExprTraversal::Normal,
                None,
                &TargetQualifiers::default(),
            )?;
        }

        for cmd in &mut commands {
            validate.trigger_cmd(cmd)?;
        }
        Ok(())
    }

    /// The references `new.x` and `old.x` in `when_clause` and `commands` of
    /// the trigger, whose event is `event`, that name the renamed column, as
    /// SQLite resolves them (see [RowReferenceWalk]): a reference to a FROM
    /// item that is the renamed table, or to the row of a trigger on the
    /// renamed table. A FROM item named new hides the row of the trigger when
    /// the item has the column, so `new.x` is not always a column of the row.
    /// The set holds the addresses of the expressions, which
    /// [Self::row_reference] looks up when the rename walks the same
    /// expressions. They do not move in between: the rename changes names in
    /// place.
    fn renamed_row_references(
        &self,
        event: &ast::TriggerEvent,
        when_clause: Option<&ast::Expr>,
        commands: &[ast::TriggerCmd],
    ) -> Result<HashSet<*const ast::Expr>> {
        let rules = self.resolver.schema().ident_rules();
        let altered_table = AlteredTable {
            resolver: self.resolver,
            trigger_database_id: self.database_id,
            namespace: NamespaceRef::root_of(self.target_database_id),
            name: self.target_table_name,
        };
        let mut references = HashSet::default();
        self.resolver
            .with_schema(self.target_database_id, |schema| {
                crate::util::visit_trigger_body(
                    when_clause,
                    commands,
                    &mut RowReferenceWalk::new(
                        schema,
                        self.trigger_table.columns(),
                        event,
                        Some(altered_table),
                        |expr: &ast::Expr, reference: RowReference| {
                            let renamed = match reference {
                                RowReference::FromItem { altered } => altered,
                                RowReference::TriggerRow => self.is_renaming_trigger_table,
                                RowReference::Missing => false,
                            };
                            if let ast::Expr::Qualified(_, column) = expr {
                                if renamed
                                    && crate::schema::ident::same(
                                        rules,
                                        column.as_str(),
                                        self.old_col_norm,
                                    )
                                {
                                    references.insert(std::ptr::from_ref(expr));
                                }
                            }
                        },
                    ),
                )
            })?;
        Ok(references)
    }

    fn trigger_cmd(&self, cmd: &mut ast::TriggerCmd) -> Result<()> {
        let mode = self.mode;
        let target_table_name = self.target_table_name;
        let old_col_norm = self.old_col_norm;
        match cmd {
            ast::TriggerCmd::Update {
                tbl_name,
                sets,
                from,
                where_clause,
                ..
            } => {
                let is_renaming_update_table = crate::schema::ident::same(
                    self.resolver.schema().ident_rules(),
                    tbl_name.as_str(),
                    target_table_name,
                );
                let from_target_qualifiers = TargetQualifiers::default()
                    .with_from_tables(from_clause_tables(from.as_ref()), self)?;

                if is_renaming_update_table {
                    for set in sets.iter_mut() {
                        for col_name in &mut set.col_names {
                            if crate::schema::ident::same(
                                self.resolver.schema().ident_rules(),
                                col_name.as_str(),
                                old_col_norm,
                            ) {
                                if let Some(new_col_norm) = mode.rewritten_name() {
                                    *col_name = ast::Name::from_string(new_col_norm);
                                } else {
                                    return Err(no_such_column_error(old_col_norm));
                                }
                            }
                        }
                    }
                }

                for set in sets.iter_mut() {
                    self.expr(
                        &mut set.expr,
                        ColumnRenameExprTraversal::Normal,
                        Some(tbl_name.as_str()),
                        &from_target_qualifiers,
                    )?;
                }

                if let Some(where_expr) = where_clause {
                    self.expr(
                        where_expr,
                        ColumnRenameExprTraversal::Normal,
                        Some(tbl_name.as_str()),
                        &from_target_qualifiers,
                    )?;
                }

                if let Some(from_clause) = from {
                    self.joined_tables(from_clause, &TargetQualifiers::default())?;
                }
            }
            ast::TriggerCmd::Insert {
                tbl_name,
                col_names,
                select,
                upsert,
                ..
            } => {
                if crate::schema::ident::same(
                    self.resolver.schema().ident_rules(),
                    tbl_name.as_str(),
                    target_table_name,
                ) {
                    for col_name in col_names.iter_mut() {
                        if crate::schema::ident::same(
                            self.resolver.schema().ident_rules(),
                            col_name.as_str(),
                            old_col_norm,
                        ) {
                            if let Some(new_col_norm) = mode.rewritten_name() {
                                *col_name = ast::Name::from_string(new_col_norm);
                            } else {
                                return Err(no_such_column_error(old_col_norm));
                            }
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
                        ColumnRenameExprTraversal::Normal,
                        Some(tbl_name.as_str()),
                        &TargetQualifiers::default(),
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
        let insert_targets_renamed_table = crate::schema::ident::same(
            self.resolver.schema().ident_rules(),
            insert_table_name,
            self.target_table_name,
        );

        if let Some(index) = &mut upsert.index {
            for target in &mut index.targets {
                self.expr(
                    &mut target.expr,
                    ColumnRenameExprTraversal::Normal,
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
                    ColumnRenameExprTraversal::Normal,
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
                            if let Some(new_col_norm) = mode.rewritten_name() {
                                *col_name = ast::Name::from_string(new_col_norm);
                            } else {
                                return Err(no_such_column_error(old_col_norm));
                            }
                        }
                    }
                }
                self.expr(
                    &mut set.expr,
                    ColumnRenameExprTraversal::Normal,
                    Some(insert_table_name),
                    &TargetQualifiers::default(),
                )?;
                if insert_targets_renamed_table {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        rename_excluded_column_refs(
                            self.trigger_table.name.rules(),
                            &mut set.expr,
                            old_col_norm,
                            new_col_norm,
                        )?;
                    }
                }
            }
            if let Some(expr) = where_clause {
                self.expr(
                    expr,
                    ColumnRenameExprTraversal::Normal,
                    Some(insert_table_name),
                    &TargetQualifiers::default(),
                )?;
                if insert_targets_renamed_table {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        rename_excluded_column_refs(
                            self.trigger_table.name.rules(),
                            expr,
                            old_col_norm,
                            new_col_norm,
                        )?;
                    }
                }
            }
        }

        if let Some(next) = &mut upsert.next {
            self.upsert(next, insert_table_name)?;
        }

        Ok(())
    }

    fn select(
        &self,
        select: &mut ast::Select,
        outer_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let outer_target_qualifiers = &TargetQualifiers {
            ctes: self.resolver.with_schema(self.database_id, |schema| {
                crate::schema::view::extract_cte_columns(
                    NamespaceId::ROOT,
                    select.with.as_ref(),
                    schema,
                    &outer_target_qualifiers.ctes,
                )
            })?,
            ..outer_target_qualifiers.clone()
        };
        if let Some(ref mut with_clause) = select.with {
            for cte in &mut with_clause.ctes {
                self.select(&mut cte.select, outer_target_qualifiers)?;
            }
        }

        self.one_select(&mut select.body.select, outer_target_qualifiers)?;

        for compound in &mut select.body.compounds {
            self.one_select(&mut compound.select, outer_target_qualifiers)?;
        }

        let body_target_qualifiers = match &select.body.select {
            ast::OneSelect::Select { from, .. } => {
                outer_target_qualifiers.with_from_tables(from_clause_tables(from.as_ref()), self)?
            }
            ast::OneSelect::Values(_) => outer_target_qualifiers.clone(),
        };

        // Per SQLite's ORDER BY resolution rules, a bare identifier that matches
        // an output column alias refers to that alias, not to a column in the
        // FROM clause. Such a reference must not be rewritten — its identity is
        // the alias label, which is independent of the renamed table column.
        let body = &select.body;
        for sorted_col in &mut select.order_by {
            if crate::schema::alter_table::is_order_by_alias_ref(
                self.trigger_table.name.rules(),
                body,
                &sorted_col.expr,
                self.old_col_norm,
            ) {
                continue;
            }
            self.expr(
                &mut sorted_col.expr,
                ColumnRenameExprTraversal::Normal,
                None,
                &body_target_qualifiers,
            )?;
        }

        if let Some(ref mut limit) = select.limit {
            self.expr(
                &mut limit.expr,
                ColumnRenameExprTraversal::Normal,
                None,
                &body_target_qualifiers,
            )?;
            if let Some(ref mut offset) = limit.offset {
                self.expr(
                    offset,
                    ColumnRenameExprTraversal::Normal,
                    None,
                    &body_target_qualifiers,
                )?;
            }
        }

        Ok(())
    }

    fn one_select(
        &self,
        one_select: &mut ast::OneSelect,
        outer_target_qualifiers: &TargetQualifiers,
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
                let visible_target_qualifiers = outer_target_qualifiers
                    .with_from_tables(from_clause_tables(from.as_ref()), self)?;

                for col in columns {
                    if let ast::ResultColumn::Expr(expr, _) = col {
                        self.result_expr(expr, &visible_target_qualifiers)?;
                    }
                }

                if let Some(ref mut from_clause) = from {
                    self.joined_tables(from_clause, outer_target_qualifiers)?;
                }

                if let Some(ref mut where_expr) = where_clause {
                    self.expr(
                        where_expr,
                        ColumnRenameExprTraversal::Normal,
                        None,
                        &visible_target_qualifiers,
                    )?;
                }

                for expr in distinctness
                    .iter_mut()
                    .flat_map(|distinctness| distinctness.exprs_mut())
                {
                    self.expr(
                        expr,
                        ColumnRenameExprTraversal::Normal,
                        None,
                        &visible_target_qualifiers,
                    )?;
                }

                if let Some(ref mut group_by) = group_by {
                    for expr in &mut group_by.exprs {
                        self.expr(
                            expr,
                            ColumnRenameExprTraversal::Normal,
                            None,
                            &visible_target_qualifiers,
                        )?;
                    }
                    if let Some(ref mut having_expr) = group_by.having {
                        self.expr(
                            having_expr,
                            ColumnRenameExprTraversal::Normal,
                            None,
                            &visible_target_qualifiers,
                        )?;
                    }
                }

                for window_def in window_clause {
                    self.window(&mut window_def.window, &visible_target_qualifiers)?;
                }
            }
            ast::OneSelect::Values(values) => {
                for row in values {
                    for expr in row {
                        self.expr(
                            expr,
                            ColumnRenameExprTraversal::Normal,
                            None,
                            outer_target_qualifiers,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn joined_tables(
        &self,
        from_clause: &mut ast::FromClause,
        visible_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        self.select_table(&mut from_clause.select, visible_target_qualifiers)?;
        for join_index in 0..from_clause.joins.len() {
            let lateral_target_qualifiers;
            let table_target_qualifiers = if matches!(
                from_clause.joins[join_index].table.as_ref(),
                ast::SelectTable::Select { lateral: true, .. } | ast::SelectTable::TableCall(..)
            ) {
                let left_tables = std::iter::once(from_clause.select.as_ref()).chain(
                    from_clause.joins[..join_index]
                        .iter()
                        .map(|join| join.table.as_ref()),
                );
                lateral_target_qualifiers =
                    visible_target_qualifiers.with_from_tables(left_tables, self)?;
                &lateral_target_qualifiers
            } else {
                visible_target_qualifiers
            };
            let on_tables = std::iter::once(from_clause.select.as_ref()).chain(
                from_clause.joins[..=join_index]
                    .iter()
                    .map(|join| join.table.as_ref()),
            );
            let on_target_qualifiers =
                visible_target_qualifiers.with_from_tables(on_tables, self)?;
            let join = &mut from_clause.joins[join_index];
            self.select_table(&mut join.table, table_target_qualifiers)?;
            if let Some(ast::JoinConstraint::On(expr)) = &mut join.constraint {
                self.expr(
                    expr,
                    ColumnRenameExprTraversal::Normal,
                    None,
                    &on_target_qualifiers,
                )?;
            }
        }
        Ok(())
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
            ast::SelectTable::Sub(from_clause, _) => {
                self.joined_tables(from_clause, outer_target_qualifiers)?;
            }
            ast::SelectTable::TableCall(_, args, _) => {
                for arg in args {
                    self.expr(
                        arg,
                        ColumnRenameExprTraversal::Normal,
                        None,
                        outer_target_qualifiers,
                    )?;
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
            self.expr(
                expr,
                ColumnRenameExprTraversal::Normal,
                None,
                visible_target_qualifiers,
            )?;
        }

        for sorted_col in &mut window.order_by {
            self.expr(
                &mut sorted_col.expr,
                ColumnRenameExprTraversal::Normal,
                None,
                visible_target_qualifiers,
            )?;
        }

        Ok(())
    }

    fn result_expr(
        &self,
        expr: &mut ast::Expr,
        visible_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let traversal = match self.mode {
            ColumnRenameMode::Validate => ColumnRenameExprTraversal::Normal,
            ColumnRenameMode::Rewrite { .. } => ColumnRenameExprTraversal::RewriteResultExpr,
        };
        self.expr(expr, traversal, None, visible_target_qualifiers)
    }

    fn expr(
        &self,
        expr: &mut ast::Expr,
        traversal: ColumnRenameExprTraversal,
        context_table_name: Option<&str>,
        from_target_qualifiers: &TargetQualifiers,
    ) -> Result<()> {
        let context_table_info: Option<(Arc<BTreeTable>, String, bool)> =
            if let Some(ctx_name) = context_table_name {
                let ctx_name_norm = normalize_ident(self.resolver.schema().ident_rules(), ctx_name);
                let is_renaming = ctx_name_norm == *self.target_table_name;
                let table = resolve_trigger_command_table_for_alter(
                    self.resolver,
                    self.database_id,
                    &ctx_name_norm,
                )
                .ok_or_else(|| {
                    LimboError::ParseError(format!("context table not found: {ctx_name_norm}"))
                })?;
                Some((table, ctx_name_norm, is_renaming))
            } else {
                None
            };

        walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
            if matches!(traversal, ColumnRenameExprTraversal::RewriteResultExpr)
                && matches!(e, ast::Expr::Exists(_))
            {
                // The rewrite leaves the other names in such a subquery to the
                // check after it. It renames the references to NEW and OLD,
                // as SQLite does.
                crate::util::visit_expr_with_subqueries_mut(e, &mut |e: &mut ast::Expr| {
                    self.row_reference(e).map(|_| ())
                })?;
                return Ok(WalkControl::SkipChildren);
            }
            match e {
                ast::Expr::Exists(select) => {
                    self.select(select, from_target_qualifiers)?;
                }
                ast::Expr::Subquery(select) => {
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
            old_col_norm,
            ..
        } = *self;
        if self.row_reference(e)? {
            return Ok(());
        }
        match e {
            ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..) => {
                let (db, ns, col) = match e {
                    ast::Expr::Qualified(ns, col) => (None, &*ns, col),
                    ast::Expr::DoublyQualified(db, ns, col) => (Some(&*db), &*ns, col),
                    _ => unreachable!("outer match arm only admits (Doubly)Qualified"),
                };
                let rules = self.resolver.schema().ident_rules();
                let ns_norm = normalize_ident(rules, ns.as_str());

                if !crate::schema::ident::same(rules, col.as_str(), old_col_norm) {
                    return Ok(());
                }

                // SQLite reports unresolvable references as written in the
                // original expression (e.g. "no such column: t.b"), so keep
                // the qualifier(s) when building validation error messages.
                let error_column_ref = match db {
                    Some(db) => format!("{}.{}.{}", db.as_str(), ns.as_str(), col.as_str()),
                    None => format!("{}.{}", ns.as_str(), col.as_str()),
                };

                // These branches are mutually exclusive — a qualifier can
                // match at most one of: the rewrite context table, the bare
                // trigger table name, or a target qualifier from the FROM
                // clause. Using an `else if` chain makes the mutual exclusion
                // explicit; the previous sequence of independent `if`s could
                // double-rewrite if the context table and the trigger
                // table shared a name, because two branches both issued
                // a rewrite on the same `col` node. `row_reference` above
                // decides the references to NEW and OLD.
                if let Some((_, ctx_name_norm, is_renaming_ctx)) =
                    context_table
                        .as_ref()
                        .filter(|(_, ctx_name_norm, is_renaming_ctx)| {
                            *is_renaming_ctx && ns_norm == **ctx_name_norm
                        })
                {
                    let _ = (ctx_name_norm, is_renaming_ctx);
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        *col = ast::Name::from_string(new_col_norm);
                    } else {
                        return Err(no_such_column_error(&error_column_ref));
                    }
                } else if is_renaming_trigger_table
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
                } else if from_target_qualifiers.names.contains(&ns_norm) {
                    if let Some(new_col_norm) = mode.rewritten_name() {
                        *col = ast::Name::from_string(new_col_norm);
                    } else {
                        return Err(no_such_column_error(&error_column_ref));
                    }
                }
            }
            ast::Expr::Id(col) => {
                if !crate::schema::ident::same(
                    self.resolver.schema().ident_rules(),
                    col.as_str(),
                    old_col_norm,
                ) {
                    return Ok(());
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

                // TODO: ambiguous-join correctness. A bare `old_col`
                // reference inside a trigger body that contains e.g.
                // `JOIN other USING (old_col)` can legitimately bind
                // to `other.old_col` rather than the trigger table's
                // column. SQLite rewrites the post-resolution bound AST,
                // so it never has to guess. We walk the unresolved AST,
                // so "in a FROM that mentions a rename target" is the
                // best proxy we have — which mis-rewrites a USING-joined
                // reference when both sides happen to use the same
                // pre-rename column name.
                if !from_target_qualifiers.unqualified_column_is_from_other_table
                    && ((is_renaming_trigger_table
                        && trigger_table.get_column(col.as_str()).is_some())
                        || !from_target_qualifiers.names.is_empty())
                {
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

    /// Renames `e`, or reports it in `ColumnRenameMode::Validate`, when it is
    /// a reference `new.x` or `old.x` that names the renamed column (see
    /// [Self::renamed_row_references]). Returns whether `e` is a reference
    /// to a column of `new` or `old`.
    fn row_reference(&self, e: &mut ast::Expr) -> Result<bool> {
        let address = std::ptr::from_ref::<ast::Expr>(e);
        let (renamed, column, written) = match e {
            ast::Expr::Qualified(row, column)
                if TriggerRow::from_qualifier(row.as_str()).is_some() =>
            {
                let written = format!("{}.{}", row.as_str(), column.as_str());
                (self.renamed_rows.contains(&address), column, written)
            }
            // SQLite finds a row of the trigger only for a name without a
            // database (lookupName), but Turso also reads `main.new.x` as a
            // column of the row NEW. Such a name names the renamed column
            // when the trigger is on the renamed table.
            ast::Expr::DoublyQualified(database, row, column)
                if TriggerRow::from_qualifier(row.as_str()).is_some() =>
            {
                let renamed = self.is_renaming_trigger_table
                    && crate::schema::ident::same(
                        self.resolver.schema().ident_rules(),
                        column.as_str(),
                        self.old_col_norm,
                    )
                    && self.trigger_table.get_column(column.as_str()).is_some();
                let written = format!("{}.{}.{}", database.as_str(), row.as_str(), column.as_str());
                (renamed, column, written)
            }
            _ => return Ok(false),
        };
        if renamed {
            match self.mode.rewritten_name() {
                Some(new_col_norm) => *column = ast::Name::from_string(new_col_norm),
                None => return Err(no_such_column_error(&written)),
            }
        }
        Ok(true)
    }
}

/// What a reference `new.x` or `old.x` of a trigger names, as SQLite's
/// lookupName (resolve.c) finds it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RowReference {
    /// A column of a FROM item named `new` or `old`. `altered` tells whether
    /// the item is the table that the ALTER TABLE changes.
    FromItem { altered: bool },
    /// A column of the row NEW or OLD of the trigger.
    TriggerRow,
    /// No column. The trigger fails with "no such column".
    Missing,
}

/// Walks a trigger and gives each reference `new.x` or `old.x` to
/// `on_reference`, with what the reference names. SQLite's lookupName
/// (resolve.c) looks for the qualifier in the FROM items of the query of the
/// reference, and then in the rows of the trigger. If neither has the
/// column, it does the same in the enclosing query, and so on outward. So a
/// FROM item named new hides the row NEW in its query and in the subqueries
/// of the query, when the item has the column. And the row NEW hides the
/// FROM items of the enclosing queries, when the row has the column.
struct RowReferenceWalk<'a, F> {
    /// The schema where a FROM item finds its table.
    schema: &'a crate::schema::Schema,
    /// The columns of the rows of the trigger.
    row_columns: &'a [crate::schema::Column],
    /// The event of the trigger, which tells which rows the trigger has.
    event: &'a ast::TriggerEvent,
    /// The table that [RowReference::FromItem] tells about, if any.
    altered_table: Option<AlteredTable<'a>>,
    /// The columns of the CTEs of each enclosing WITH clause, with the CTEs of
    /// the outer clauses, or None when the walk cannot find them.
    ctes: Vec<Option<rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>>>,
    /// The FROM scopes around the expression that the walk visits, innermost
    /// last (see [crate::util::AstVisitor::enter_from_scope]).
    scopes: Vec<RowItemScope>,
    on_reference: F,
}

impl<'a, F: FnMut(&ast::Expr, RowReference)> RowReferenceWalk<'a, F> {
    fn new(
        schema: &'a crate::schema::Schema,
        row_columns: &'a [crate::schema::Column],
        event: &'a ast::TriggerEvent,
        altered_table: Option<AlteredTable<'a>>,
        on_reference: F,
    ) -> Self {
        Self {
            schema,
            row_columns,
            event,
            altered_table,
            ctes: Vec::new(),
            scopes: Vec::new(),
            on_reference,
        }
    }
}

impl<F: FnMut(&ast::Expr, RowReference)> crate::util::AstVisitor for RowReferenceWalk<'_, F> {
    fn expr(&mut self, expr: &ast::Expr) -> Result<WalkControl> {
        if let ast::Expr::Qualified(row, column) = expr {
            if let Some(reference) = self.resolve(row.as_str(), column.as_str()) {
                (self.on_reference)(expr, reference);
            }
        }
        Ok(WalkControl::Continue)
    }

    fn enter_with(&mut self, with: &ast::With) {
        let no_ctes = Default::default();
        let outer = match self.ctes.last() {
            Some(None) => None,
            Some(Some(ctes)) => Some(ctes),
            None => Some(&no_ctes),
        };
        let ctes = outer.and_then(|outer| {
            crate::schema::view::extract_cte_columns(
                NamespaceId::ROOT,
                Some(with),
                self.schema,
                outer,
            )
            .ok()
        });
        self.ctes.push(ctes);
    }

    fn leave_with(&mut self) {
        self.ctes.pop();
    }

    fn enter_from_scope(&mut self, from: Option<&ast::FromClause>, enclosing: EnclosingScopes) {
        let items = from
            .map(crate::util::sqlite_from_items)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|item| {
                let name = match (item.alias, item.table) {
                    (Some(alias), _) => alias.as_str(),
                    (
                        None,
                        ast::SelectTable::Table(table, ..) | ast::SelectTable::TableCall(table, ..),
                    ) => table.name.as_str(),
                    (None, ast::SelectTable::Select { .. } | ast::SelectTable::Sub(..)) => {
                        return None
                    }
                };
                TriggerRow::from_qualifier(name)?;
                Some(RowItem {
                    name: name.to_owned(),
                    columns: self.item_columns(item.table),
                    altered: self.is_altered_table(item.table),
                })
            })
            .collect();
        self.scopes.push(RowItemScope { items, enclosing });
    }

    fn leave_from_scope(&mut self) {
        self.scopes.pop();
    }
}

impl<F> RowReferenceWalk<'_, F> {
    /// What `row.column` names where the walk is, or None when `row` is not
    /// `new` or `old`. An item whose columns the walk cannot list has every
    /// column, so that the walk does not miss a column that exists.
    fn resolve(&self, row: &str, column: &str) -> Option<RowReference> {
        let trigger_row = TriggerRow::from_qualifier(row)?;
        let rules = self.schema.ident_rules();
        let has_column = |columns: &[String]| {
            columns
                .iter()
                .any(|name| crate::schema::ident::same(rules, name, column))
        };
        let row_has_column = trigger_row.exists_for(self.event)
            && self
                .row_columns
                .iter()
                .any(|candidate| crate::schema::ident::same(rules, &candidate.name, column));
        let visible = self
            .scopes
            .iter()
            .rposition(|scope| scope.enclosing == EnclosingScopes::Hidden)
            .unwrap_or(0);
        for scope in self.scopes[visible..].iter().rev() {
            let item = scope.items.iter().find(|item| {
                crate::schema::ident::same(rules, &item.name, row)
                    && item.columns.as_deref().is_none_or(has_column)
            });
            if let Some(item) = item {
                return Some(RowReference::FromItem {
                    altered: item.altered,
                });
            }
            if row_has_column {
                return Some(RowReference::TriggerRow);
            }
        }
        Some(if row_has_column {
            RowReference::TriggerRow
        } else {
            RowReference::Missing
        })
    }

    /// The names of the columns of `item`, a FROM item, which can be a table,
    /// a view, a subquery or a CTE. None when the walk cannot list them: a
    /// table that the schema does not have, such as a table of another
    /// database, or a CTE of a WITH clause whose columns it cannot find.
    fn item_columns(&self, item: &ast::SelectTable) -> Option<Vec<String>> {
        let no_ctes = Default::default();
        let ctes = match self.ctes.last() {
            Some(None) => return None,
            Some(Some(ctes)) => ctes,
            None => &no_ctes,
        };
        let columns = crate::schema::view::select_table_column_names(
            NamespaceId::ROOT,
            item,
            self.schema,
            ctes,
        )
        .ok()?;
        // A table that the schema does not have gives no column.
        (!columns.is_empty()).then_some(columns)
    }

    /// Whether `item`, a FROM item, is the table that the ALTER TABLE
    /// changes. A CTE hides a table of the same name.
    fn is_altered_table(&self, item: &ast::SelectTable) -> bool {
        let (Some(altered_table), ast::SelectTable::Table(table, ..)) = (&self.altered_table, item)
        else {
            return false;
        };
        let is_cte = table.namespace.is_none()
            && match self.ctes.last() {
                // The walk cannot tell, so it takes the item to be a CTE.
                Some(None) => true,
                Some(Some(ctes)) => ctes.contains_key(&normalize_ident(
                    self.schema.ident_rules(),
                    table.name.as_str(),
                )),
                None => false,
            };
        !is_cte && altered_table.is_named_by(table)
    }
}

/// A FROM item named `new` or `old` (see [RowReferenceWalk]).
struct RowItem {
    name: String,
    /// The names of the columns of the item, or None where the walk cannot
    /// list them, such as for a table of another database.
    columns: Option<Vec<String>>,
    /// Whether the item is the table that the ALTER TABLE changes.
    altered: bool,
}

/// The FROM items named `new` or `old` of a scope of [RowReferenceWalk].
struct RowItemScope {
    items: Vec<RowItem>,
    enclosing: EnclosingScopes,
}

/// The table that an ALTER TABLE changes, as a FROM item of a trigger can
/// name it.
#[derive(Clone, Copy)]
struct AlteredTable<'a> {
    resolver: &'a Resolver<'a>,
    /// The database of the trigger, which tells where a name finds its table.
    trigger_database_id: usize,
    namespace: NamespaceRef,
    /// The normalized name of the table.
    name: &'a str,
}

impl AlteredTable<'_> {
    /// Whether `table`, a table that a FROM clause of the trigger names, is
    /// this table.
    fn is_named_by(&self, table: &ast::QualifiedName) -> bool {
        crate::schema::ident::same(
            self.resolver.schema().ident_rules(),
            table.name.as_str(),
            self.name,
        ) && trigger_table_namespace(
            self.resolver,
            self.trigger_database_id,
            table.name.as_str(),
            table.namespace.as_ref().map(|db| db.as_str()),
        ) == Some(self.namespace)
    }
}

fn from_clause_tables(from: Option<&ast::FromClause>) -> impl Iterator<Item = &ast::SelectTable> {
    from.into_iter().flat_map(|from| {
        std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|join| join.table.as_ref()))
    })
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
/// Returns `Some(column_name)` if a bad column reference is found, `None` if all OK.
fn validate_trigger_columns_after_drop(
    trigger: &crate::schema::Trigger,
    altered_table_norm: &str,
    post_drop_table: &BTreeTable,
    resolver: &Resolver,
    trigger_database_id: usize,
    altered_database_id: usize,
) -> Result<Option<String>> {
    let allow_bare_owning_columns = trigger_database_id == altered_database_id
        && crate::schema::ident::same(
            resolver.schema().ident_rules(),
            &trigger.table_name,
            altered_table_norm,
        );

    // Determine the trigger's owning table columns (post-drop if it's the altered table)
    let owning_table_columns: Option<Vec<String>> = if allow_bare_owning_columns {
        Some(referenceable_column_names(post_drop_table))
    } else {
        resolver.with_schema(trigger_database_id, |s| {
            s.get_table(NamespaceId::ROOT, &trigger.table_name)
                .and_then(|t| t.btree().map(|bt| referenceable_column_names(&bt)))
        })
    };
    let check = DropColumnCheck {
        owning_table_columns,
        allow_bare_owning_columns,
        altered_table_norm,
        post_drop_table,
        resolver,
        trigger_database_id,
        altered_database_id,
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
                let cmd_table_cols = check.table_columns(tbl_name.as_str(), None);
                let mut visible_columns = cmd_table_cols.clone().unwrap_or_default();
                if let Some(from_clause) = from {
                    if let Some(bad) = check.joined_tables(from_clause, &visible_columns)? {
                        return Ok(Some(bad));
                    }
                    visible_columns = merge_column_lists(
                        &visible_columns,
                        &check.columns_visible_in_from(from_clause),
                    );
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
            // INSERT ... VALUES and INSERT ... SELECT are checked.
            ast::TriggerCmd::Insert { select, .. } => {
                if let Some(bad) = check.select(select, &[])? {
                    return Ok(Some(bad));
                }
            }
            ast::TriggerCmd::Delete {
                tbl_name,
                where_clause,
                ..
            } => {
                let cmd_table_cols = check.table_columns(tbl_name.as_str(), None);
                if let Some(ref where_expr) = where_clause {
                    if let Some(bad) =
                        check.expr(where_expr, cmd_table_cols.as_deref().unwrap_or(&[]))?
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
    missing: Option<String>,
}

impl crate::util::AstVisitor for RenameTableRefCheck<'_> {
    fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
        Ok(WalkControl::Continue)
    }

    fn table(&mut self, name: &ast::QualifiedName) -> Result<()> {
        if self.missing.is_some() {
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
            self.missing = Some(name.name.as_str().to_string());
        }
        Ok(())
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

/// The trigger and the altered table that a check of a trigger's column
/// references after DROP COLUMN reads.
struct DropColumnCheck<'a> {
    owning_table_columns: Option<Vec<String>>,
    allow_bare_owning_columns: bool,
    altered_table_norm: &'a str,
    post_drop_table: &'a BTreeTable,
    resolver: &'a Resolver<'a>,
    trigger_database_id: usize,
    altered_database_id: usize,
}

impl DropColumnCheck<'_> {
    fn expr(&self, expr: &ast::Expr, visible_columns: &[String]) -> Result<Option<String>> {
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
                    bad = self.column_ref(e, visible_columns);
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
        outer_visible_columns: &[String],
    ) -> Result<Option<String>> {
        if let Some(with_clause) = &select.with {
            for cte in &with_clause.ctes {
                if let Some(bad) = self.select(&cte.select, &[])? {
                    return Ok(Some(bad));
                }
            }
        }

        if let Some(bad) = self.one_select(&select.body.select, outer_visible_columns)? {
            return Ok(Some(bad));
        }

        for compound in &select.body.compounds {
            if let Some(bad) = self.one_select(&compound.select, outer_visible_columns)? {
                return Ok(Some(bad));
            }
        }

        let body_visible_columns = match &select.body.select {
            ast::OneSelect::Select { from, .. } => merge_column_lists(
                outer_visible_columns,
                &from
                    .as_ref()
                    .map(|from| self.columns_visible_in_from(from))
                    .unwrap_or_default(),
            ),
            ast::OneSelect::Values(_) => outer_visible_columns.to_vec(),
        };

        for sorted_col in &select.order_by {
            if let Some(bad) = self.expr(&sorted_col.expr, &body_visible_columns)? {
                return Ok(Some(bad));
            }
        }

        if let Some(limit) = &select.limit {
            if let Some(bad) = self.expr(&limit.expr, &body_visible_columns)? {
                return Ok(Some(bad));
            }
            if let Some(offset) = &limit.offset {
                if let Some(bad) = self.expr(offset, &body_visible_columns)? {
                    return Ok(Some(bad));
                }
            }
        }

        Ok(None)
    }

    fn one_select(
        &self,
        one_select: &ast::OneSelect,
        outer_visible_columns: &[String],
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
                let local_visible_columns = merge_column_lists(
                    outer_visible_columns,
                    &from
                        .as_ref()
                        .map(|from| self.columns_visible_in_from(from))
                        .unwrap_or_default(),
                );

                if let Some(from_clause) = from {
                    if let Some(bad) = self.joined_tables(from_clause, outer_visible_columns)? {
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
                    if let Some(bad) = self.expr(where_clause, &local_visible_columns)? {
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
                        if let Some(bad) = self.expr(expr, &local_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
                    if let Some(having) = &group_by.having {
                        if let Some(bad) = self.expr(having, &local_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
                }

                for window in window_clause {
                    for partition in &window.window.partition_by {
                        if let Some(bad) = self.expr(partition, &local_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
                    for order in &window.window.order_by {
                        if let Some(bad) = self.expr(&order.expr, &local_visible_columns)? {
                            return Ok(Some(bad));
                        }
                    }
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

    fn joined_tables(
        &self,
        from_clause: &ast::FromClause,
        outer_visible_columns: &[String],
    ) -> Result<Option<String>> {
        let mut visible_columns = outer_visible_columns.to_vec();

        if let Some(bad) = self.select_table(&from_clause.select)? {
            return Ok(Some(bad));
        }
        visible_columns = merge_column_lists(
            &visible_columns,
            &self.select_table_visible_columns(&from_clause.select),
        );

        for join in &from_clause.joins {
            if let Some(bad) = self.select_table(&join.table)? {
                return Ok(Some(bad));
            }
            let join_visible_columns = self.select_table_visible_columns(&join.table);
            let on_visible_columns = merge_column_lists(&visible_columns, &join_visible_columns);
            if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                if let Some(bad) = self.expr(expr, &on_visible_columns)? {
                    return Ok(Some(bad));
                }
            }
            visible_columns = on_visible_columns;
        }

        Ok(None)
    }

    fn select_table(&self, select_table: &ast::SelectTable) -> Result<Option<String>> {
        match select_table {
            ast::SelectTable::Select { select, .. } => self.select(select, &[]),
            ast::SelectTable::Sub(from_clause, _) => self.joined_tables(from_clause, &[]),
            ast::SelectTable::TableCall(_, args, _) => {
                for arg in args {
                    if let Some(bad) = self.expr(arg, &[])? {
                        return Ok(Some(bad));
                    }
                }
                Ok(None)
            }
            ast::SelectTable::Table(..) => Ok(None),
        }
    }

    fn columns_visible_in_from(&self, from_clause: &ast::FromClause) -> Vec<String> {
        let mut visible_columns = self.select_table_visible_columns(&from_clause.select);
        for join in &from_clause.joins {
            visible_columns = merge_column_lists(
                &visible_columns,
                &self.select_table_visible_columns(&join.table),
            );
        }
        visible_columns
    }

    fn select_table_visible_columns(&self, select_table: &ast::SelectTable) -> Vec<String> {
        match select_table {
            ast::SelectTable::Table(qualified_name, alias, _) => {
                self.qualified_table_visible_columns(qualified_name, alias.as_ref())
            }
            ast::SelectTable::TableCall(qualified_name, _, alias) => {
                self.qualified_table_visible_columns(qualified_name, alias.as_ref())
            }
            ast::SelectTable::Select { select, .. } => {
                collect_select_output_columns(self.resolver.schema().ident_rules(), select)
            }
            ast::SelectTable::Sub(from_clause, _) => collect_from_clause_output_columns(
                self.resolver.schema().ident_rules(),
                from_clause,
            ),
        }
    }

    fn qualified_table_visible_columns(
        &self,
        qualified_name: &ast::QualifiedName,
        alias: Option<&ast::As>,
    ) -> Vec<String> {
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
        let mut visible = columns.clone();
        visible.extend(columns.iter().map(|column| format!("{qualifier}.{column}")));
        if alias.is_none() {
            if let Some(db_name) = &qualified_name.namespace {
                let database =
                    normalize_ident(self.resolver.schema().ident_rules(), db_name.as_str());
                // Without an alias, the qualifier is the name of the table.
                visible.extend(
                    columns
                        .iter()
                        .map(|column| format!("{database}.{qualifier}.{column}")),
                );
            }
        }
        visible
    }

    /// Checks one expression node for a column reference that does not resolve
    /// after the DROP COLUMN, and returns that reference as written.
    fn column_ref(&self, e: &ast::Expr, valid_columns: &[String]) -> Option<String> {
        let owning_table_columns = &self.owning_table_columns;
        let allow_bare_owning_columns = self.allow_bare_owning_columns;
        match e {
            ast::Expr::Id(col) | ast::Expr::Name(col) => {
                let col_norm = normalize_ident(self.resolver.schema().ident_rules(), col.as_str());
                let is_visible = valid_columns.contains(&col_norm)
                    || (allow_bare_owning_columns
                        && owning_table_columns
                            .as_ref()
                            .is_some_and(|cols| cols.contains(&col_norm)));
                if !is_visible {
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
                    let qualified_col = format!("{ns_norm}.{col_norm}");
                    if valid_columns.contains(&qualified_col) {
                        return None;
                    }
                    let qualifier_prefix = format!("{ns_norm}.");
                    if valid_columns
                        .iter()
                        .any(|valid| valid.starts_with(&qualifier_prefix))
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
                let qualifier_prefix = format!("{database_norm}.{table_norm}.");
                let qualified_col = format!("{qualifier_prefix}{col_norm}");
                if valid_columns.contains(&qualified_col) {
                    return None;
                }
                if valid_columns
                    .iter()
                    .any(|valid| valid.starts_with(&qualifier_prefix))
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

    /// Gets the column names of a table, from the post-drop table if it is the
    /// altered table.
    fn table_columns(
        &self,
        table_name: &str,
        explicit_db_name: Option<&str>,
    ) -> Option<Vec<String>> {
        let DropColumnCheck {
            altered_table_norm,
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
            Some(referenceable_column_names(post_drop_table))
        } else {
            resolver.with_schema(lookup_namespace.database_id, |s| {
                s.get_table(lookup_namespace.id, table_name)
                    .and_then(|t| t.btree().map(|bt| referenceable_column_names(&bt)))
            })
        }
    }
}

fn collect_select_output_columns(rules: &dyn IdentRules, select: &ast::Select) -> Vec<String> {
    collect_one_select_output_columns(rules, &select.body.select)
}

fn collect_from_clause_output_columns(
    rules: &dyn IdentRules,
    from_clause: &ast::FromClause,
) -> Vec<String> {
    collect_select_table_visible_columns_from_output(rules, &from_clause.select)
}

fn collect_select_table_visible_columns_from_output(
    rules: &dyn IdentRules,
    select_table: &ast::SelectTable,
) -> Vec<String> {
    match select_table {
        ast::SelectTable::Table(..) | ast::SelectTable::TableCall(..) => Vec::new(),
        ast::SelectTable::Select { select, .. } => collect_select_output_columns(rules, select),
        ast::SelectTable::Sub(from_clause, _) => {
            collect_from_clause_output_columns(rules, from_clause)
        }
    }
}

fn collect_one_select_output_columns(
    rules: &dyn IdentRules,
    one_select: &ast::OneSelect,
) -> Vec<String> {
    crate::schema::alter_table::output_column_aliases(rules, one_select)
}

/// The namespace where a trigger of the database `trigger_database_id`
/// finds the table `table_name`, which `explicit_db_name` qualifies if the
/// trigger writes a database, as SQLite finds it when ALTER TABLE reads the
/// trigger again. A trigger of a database finds its tables there. A TEMP
/// trigger finds an unqualified name as a statement does, in the search
/// order with the temp schema first, the rule of
/// [super::trigger_exec::temp_trigger_is_on] for a trigger whose database is
/// not known. A qualified name is found by the name of its database, so a
/// database that was detached and attached again is found.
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
        resolver.catalog.find_unqualified_table(table_name)
    } else {
        Some(NamespaceRef::root_of(trigger_database_id))
    }
}

/// Names that an expression can use to refer to a column of `table`, including
/// the implicit rowid names when the table has a rowid.
fn referenceable_column_names(table: &BTreeTable) -> Vec<String> {
    let mut names: Vec<String> = table
        .columns()
        .iter()
        .map(|c| normalize_ident(table.name.rules(), &c.name))
        .collect();
    if table.has_rowid {
        for rowid_name in ROWID_STRS {
            if !names.iter().any(|name| name == rowid_name) {
                names.push(rowid_name.to_string());
            }
        }
    }
    names
}

fn resolve_trigger_command_table_for_alter(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name_norm: &str,
) -> Option<Arc<BTreeTable>> {
    if trigger_database_id == crate::TEMP_DB_ID {
        resolver
            .with_schema(crate::TEMP_DB_ID, |schema| {
                schema.get_btree_table(NamespaceId::ROOT, table_name_norm)
            })
            .or_else(|| {
                resolver.with_schema(crate::MAIN_DB_ID, |schema| {
                    schema.get_btree_table(NamespaceId::ROOT, table_name_norm)
                })
            })
    } else {
        resolver.with_schema(trigger_database_id, |schema| {
            schema.get_btree_table(NamespaceId::ROOT, table_name_norm)
        })
    }
}

fn merge_column_lists(left: &[String], right: &[String]) -> Vec<String> {
    let mut result = left.to_vec();
    for col in right {
        if !result.contains(col) {
            result.push(col.clone());
        }
    }
    result
}
