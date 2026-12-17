use crate::alloc::{TryClone, TursoIteratorExt, TursoVecExt};
use crate::ast::{self, Expr, QualifiedName, SortOrder, SortedColumn, TableInternalId};
use crate::dialect::{CatalogCmd, CmdContext, CreateIndex, Dialect, DropIndex};
use crate::error::SQLITE_CONSTRAINT_UNIQUE;
use crate::index_method::IndexMethodConfiguration;
use crate::namespace::{is_reserved_object_name, NamespaceRef};
use crate::numeric::Numeric;
use crate::schema::ident::Ident;
use crate::schema::{
    Column, GeneratedType, Schema, Table, EXPR_INDEX_SENTINEL, RESERVED_TABLE_PREFIXES,
};
use crate::sync::Arc;
use crate::translate::{
    catalog::CatalogContext,
    collate::{key_collation, CollationSeq, TextCollation},
    emitter::Resolver,
    expr::emit_constraint_values_output,
    expr::expr_type::{column_type, column_type_refs, type_of, type_ordering, ExprType, TypeEnv},
    expr::{
        bind_self_reference, bound_to_table, emit_stored_column, emit_table_column,
        translate_condition_expr, translate_expr, unwrap_parens, walk_expr_mut, ConditionMetadata,
        SelfReference, WalkControl,
    },
    insert::format_unique_violation_desc,
    plan::{ColumnUsedMask, IterationDirection, JoinedTable, Operation, Scan, TableReferences},
};
use crate::type_ordering::TypeOrdering;
use crate::util::escape_sql_string_literal;
use crate::vdbe::builder::{CursorKey, ProgramBuilderOpts, SelfTableContext};
use crate::vdbe::insn::{to_u32, ClearBtreeCount, ConstraintInfo, Cookie};
use crate::{bail_parse_error, LimboError, SymbolTable, MAIN_DB_ID, TEMP_DB_ID};
use crate::{
    schema::{
        BTreeTable, BoundIndexExpressions, Index, IndexColumn, PseudoCursorType, SchemaObjectType,
    },
    storage::pager::CreateBTreeFlags,
    util::{normalize_ident, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX},
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{IdxInsertFlags, Insn, RegisterOrLiteral, SorterOpenData},
    },
};
use rustc_hash::FxHashMap as HashMap;

use super::schema;

pub(super) fn canonical_create_index_sql(
    stmt: &ast::Stmt,
    idx_name_in_sql: ast::Name,
    tbl_name_in_sql: ast::Name,
) -> String {
    let mut canonical_stmt = stmt.clone();
    let ast::Stmt::CreateIndex {
        idx_name, tbl_name, ..
    } = &mut canonical_stmt
    else {
        unreachable!("canonical_create_index_sql requires a CREATE INDEX statement");
    };
    // Attached db's index names may have a connection-local schema alias like `aux.idx1`.
    // Strip that qualifier before storing SQL in sqlite_schema so the schema text remains valid
    // when the same database is reopened or attached under a different alias.
    // e.g. CREATE INDEX aux.idx1 ON t1 (name) -> CREATE INDEX idx1 ON t1 (name)
    idx_name.namespace = None;
    idx_name.name = idx_name_in_sql;
    *tbl_name = tbl_name_in_sql;
    canonical_stmt.to_string()
}

fn validate(
    tbl_name: &str,
    idx_name: &str,
    original_idx_name: &QualifiedName,
    using: &Option<ast::Name>,
    with_clause: &[(ast::Name, Box<Expr>)],
    connection: &Arc<crate::Connection>,
) -> crate::Result<()> {
    if !connection.experimental_index_method_enabled()
        && (using.is_some() || !with_clause.is_empty())
    {
        bail_parse_error!(
            "index method is an experimental feature. Enable with --experimental-index-method flag"
        )
    }
    if tbl_name.eq_ignore_ascii_case("sqlite_sequence") {
        crate::bail_parse_error!("table sqlite_sequence may not be indexed");
    }
    if (is_reserved_object_name(connection.dialect().supports_namespaces(), idx_name)
        || RESERVED_TABLE_PREFIXES
            .iter()
            .any(|prefix| tbl_name.starts_with(prefix)))
        && !connection.is_nested_stmt()
    {
        bail_parse_error!(
            "Object name reserved for internal use: {}",
            original_idx_name
        );
    }
    Ok(())
}

pub fn translate_create_index(
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    stmt: ast::Stmt,
) -> crate::Result<()> {
    program.flags.set_checks_existing_rows(true);
    let written_stmt = stmt.clone();
    let ast::Stmt::CreateIndex {
        unique,
        if_not_exists,
        idx_name,
        tbl_name,
        columns,
        where_clause,
        with_clause,
        using,
    } = stmt
    else {
        panic!("translate_create_index must be called with CreateIndex AST node");
    };

    let mut original_idx_name = idx_name;
    let mut original_tbl_name = tbl_name;
    let namespace = match stored_index_of_namespace(
        connection,
        resolver,
        &original_idx_name,
        &original_tbl_name,
    ) {
        Some((namespace, bare_idx_name, bare_tbl_name)) => {
            original_idx_name.name = bare_idx_name;
            original_tbl_name = bare_tbl_name;
            namespace
        }
        None if original_idx_name.namespace.is_some() => {
            resolver.resolve_namespace(&original_idx_name)?
        }
        None => resolver.resolve_existing_table_named(original_tbl_name.as_str())?,
    };
    let database_id = namespace.database_id;
    let idx_name = normalize_ident(
        resolver.schema().ident_rules(),
        original_idx_name.name.as_str(),
    );
    let tbl_name = normalize_ident(resolver.schema().ident_rules(), original_tbl_name.as_str());

    validate(
        &tbl_name,
        &idx_name,
        &original_idx_name,
        &using,
        &with_clause,
        connection,
    )?;
    let opts = ProgramBuilderOpts::new(5, 40, 5);
    program.extend(&opts);

    program.begin_write_on_database(database_id, resolver)?;

    if schema::relation_name_is_taken(resolver, namespace, &idx_name, if_not_exists)? {
        return Ok(());
    }
    // Check if the index is being created on a valid btree table and
    // the name is globally unique in the schema.
    let schema_unique = resolver.with_schema(database_id, |s| {
        s.is_unique_idx_name(namespace.id, &idx_name)
    });
    if !schema_unique {
        // If IF NOT EXISTS is specified, silently return without error
        if if_not_exists {
            return Ok(());
        }
        crate::bail_parse_error!("index {} already exists", original_idx_name.name.as_str());
    }
    // Materialized views store their rows in a real table btree (so plain
    // reads can use get_table() below like any other table), but writes to
    // that btree go through the DBSP maintenance path (sink.rs), which emits
    // raw Insert/Delete and has no notion of secondary indexes. An index
    // created here would never be kept up to date by later changes to the
    // view, silently going stale. Reject it the same way a plain view is
    // rejected, rather than letting the engine look up a corrupt stale
    // index on later reads.
    if resolver.with_schema(database_id, |s| {
        s.get_view(namespace.id, &tbl_name).is_some()
            || s.is_materialized_view(namespace.id, &tbl_name)
    }) {
        crate::bail_parse_error!("views may not be indexed");
    }
    let db_name = resolver
        .namespace_name(database_id)
        .unwrap_or_else(|| "main".to_string());
    let table = resolver.with_schema(database_id, |s| s.get_table(namespace.id, &tbl_name));
    let Some(table) = table else {
        // The index's target table always lives in the index's own database,
        // so SQLite qualifies the missing table with that database name.
        crate::bail_parse_error!("no such table: {}.{}", db_name, original_tbl_name.as_str());
    };
    let Some(tbl) = table.btree() else {
        crate::bail_parse_error!("virtual tables may not be indexed");
    };
    if !tbl.has_rowid {
        bail_parse_error!("CREATE INDEX on WITHOUT ROWID tables is not supported");
    }
    // As in SQLite's sqlite3CreateIndex, the WHERE clause is checked before the
    // indexed terms. The terms are not checked when a nested statement such as
    // VACUUM replays the stored schema, so databases where older Turso versions
    // stored an index with a qualified column keep working.
    let bind = |expr: &Expr, kind: SelfReference| {
        let mut expr = expr.clone();
        bind_self_reference(
            &mut expr,
            &table,
            TableInternalId::SELF_TABLE,
            namespace,
            kind,
            resolver,
        )
        .map(|()| expr)
    };
    let bound_where_clause = where_clause
        .as_deref()
        .map(|expr| bind(expr, SelfReference::PartialIndexWhere))
        .transpose()?;
    let mut bound_terms = Vec::new();
    for term in columns.iter().filter(|_| !connection.is_nested_stmt()) {
        let (_, base_expr) = extract_collation(&term.expr, Some(&resolver.catalog))?;
        // SQLite's sqlite3StringToId: a string alone names a column.
        let mut expr = match base_expr {
            Expr::Literal(ast::Literal::String(name)) => {
                Expr::Id(ast::Name::exact(crate::util::dequote(name)))
            }
            _ => term.expr.as_ref().clone(),
        };
        bind_self_reference(
            &mut expr,
            &table,
            TableInternalId::SELF_TABLE,
            namespace,
            SelfReference::IndexExpression,
            resolver,
        )?;
        bound_terms.push(expr);
    }
    // FIXME(pg-catalog): HACK. See refuse_timestamp_timestamptz_comparison_in_schema_expr.
    // As in PostgreSQL's DefineIndex, the WHERE clause is checked first, and
    // both are checked only when all the names are bound.
    let predicate = bound_where_clause
        .iter()
        .map(|expr| (expr, SelfReference::PartialIndexWhere));
    let terms = bound_terms
        .iter()
        .map(|expr| (expr, SelfReference::IndexExpression));
    for (expr, kind) in predicate.chain(terms) {
        if resolver.typing.is_typed() {
            crate::translate::collate::check_schema_expr_is_immutable(expr, kind, resolver)?;
        } else {
            crate::translate::collate::refuse_timestamp_timestamptz_comparison_in_schema_expr(
                expr, &tbl, kind, resolver,
            )?;
        }
    }
    let columns = resolver.with_schema(database_id, |schema| {
        resolve_sorted_columns_with_catalog(
            &tbl,
            &columns,
            Some(&resolver.catalog),
            schema,
            resolver.catalog.symbol_table,
            resolver.catalog.dialect.as_ref(),
        )
    })?;

    // Block CREATE INDEX on STRUCT/UNION columns, on types that can't be sorted
    // and on lossy types
    for (position, col) in columns.iter().enumerate() {
        check_typed_index_key(col, bound_terms.get(position), &tbl, resolver)?;
        // A table column, including a virtual generated column. `col.expr` also
        // holds a virtual generated column's expression, so it cannot tell.
        if col.expression().is_none() {
            if let Some(column) = tbl.columns().get(col.pos_in_table) {
                check_index_key_column(
                    column,
                    &col.name,
                    &tbl,
                    resolver,
                    program.is_mvcc_enabled(),
                )?;
            }
        }
    }

    if !with_clause.is_empty() && using.is_none() {
        crate::bail_parse_error!(
            "Error: additional parameters are allowed only for custom module indices: '{idx_name}' is not custom module index"
        );
    }

    let mut index_method = None;
    if let Some(using) = &using {
        let index_modules = &resolver.catalog.symbol_table.index_methods;
        let using = using.as_str();
        let index_module = index_modules.get(using);
        if index_module.is_none() {
            crate::bail_parse_error!("Error: unknown module name '{}'", using);
        }
        if let Some(index_module) = index_module {
            let parameters = resolve_index_method_parameters(with_clause)?;
            index_method = Some(index_module.attach(
                connection.dialect().as_ref(),
                &IndexMethodConfiguration {
                    table_name: tbl.name.key(),
                    index_name: idx_name.clone(),
                    columns: columns.try_clone()?,
                    parameters,
                },
            )?);
        }
    }
    let bound = BoundIndexExpressions {
        keys: columns
            .iter()
            .map(|c| {
                c.expression()
                    .map(|expr| bind(expr, SelfReference::IndexExpression))
                    .transpose()
            })
            .try_collect::<crate::Result<_>>()??,
        where_clause: bound_where_clause,
    };
    let idx = Arc::new(Index {
        // The name as the statement wrote it, as in SQLite.
        name: Ident::with_rules(
            original_idx_name.name.as_str().to_string(),
            tbl.name.rules(),
        ),
        table_name: tbl.name.key(),
        root_page: 0, //  we dont have access till its created, after we parse the schema table
        columns,
        unique,
        ephemeral: false,
        has_rowid: tbl.has_rowid,
        // store the *original* where clause, because we need to rewrite it
        // before translating, and it cannot reference a table alias
        where_clause,
        prefilter: None,
        index_method: index_method.clone(),
        on_conflict: None,
        constraint_name: None,
        bound: Some(bound),
    });

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    cmd_context.alloc_sqlite_schema_cursor(program);

    // Create a new B-Tree and store the root page index in a register
    let root_page_reg = program.alloc_register();
    let index_cursor_id = program.alloc_cursor_index(None, &idx)?;
    if idx.index_method.is_some() && !idx.is_backing_btree_index() {
        program.emit_insn(Insn::IndexMethodCreate {
            db: database_id,
            cursor_id: index_cursor_id,
        });
        // index method sqlite_schema row always has root_page equals to zero in the schema (same as virtual tables)
        program.emit_int(0, root_page_reg);
    } else {
        program.emit_insn(Insn::CreateBtree {
            db: database_id,
            root: root_page_reg,
            flags: CreateBTreeFlags::new_index(),
        });
    }

    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateIndex(CreateIndex {
            namespace: namespace.id,
            name: &idx_name,
            written_name: &original_idx_name.name,
            table: &tbl_name,
            written_table: &original_tbl_name,
            declared_table: tbl.name.as_str(),
            statement: &written_stmt,
            index: &idx,
            root_reg: root_page_reg,
        }),
    )?;

    emit_refill_index(
        program,
        resolver,
        namespace,
        &tbl,
        &idx,
        index_cursor_id,
        RegisterOrLiteral::Register(root_page_reg),
        None,
    )?;

    let current_schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: current_schema_version as i32 + 1,
        p5: 0,
    });
    // Parse the schema table to get the index root page and add new index to Schema
    // The row of the index has the name as the statement wrote it.
    let escaped_idx_name = escape_sql_string_literal(
        &resolver.mangle_name(namespace, original_idx_name.name.as_str()),
    );
    let parse_schema_where_clause = format!("name = '{escaped_idx_name}' AND type = 'index'");
    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(parse_schema_where_clause),
        trigger_target_database_id: None,
    });
    cmd_context.close_sqlite_schema_cursor(program);

    Ok(())
}

/// Fails when the engine cannot order the key column `key` of an index of
/// `table` as a dialect that types does. `bound` is the bound expression of
/// the key. CREATE INDEX calls this for a new index, and the schema calls it
/// when it binds the expressions of a stored index, because the key of an
/// index that passes is in the engine's order
/// ([resolve_sorted_columns_with_catalog]).
// FIXME(pg-opfamily): an expression key is in the order in which the engine
// compares the stored values. PostgreSQL orders it with the comparison
// function of the default btree operator class of its type (pg_opclass,
// pg_amproc), as it orders a column key. The index would have to keep the
// type of the expression, which only a bound statement has.
pub(crate) fn check_typed_index_key(
    key: &IndexColumn,
    bound: Option<&Expr>,
    table: &BTreeTable,
    resolver: &Resolver,
) -> crate::Result<()> {
    if key.expression().is_none() {
        // check_index_key_column checks the type of the column.
        return Ok(());
    }
    // An engine statement, such as the copy of a schema, binds no key. The
    // schema binds and checks the key when it reads the copy.
    let Some(bound) = bound else {
        return Ok(());
    };
    let context =
        crate::translate::expr_context::ExprContext::over_schema_table(table, resolver, false);
    // A key with no type of a dialect is in the order of the engine's rules.
    let Some(ty) = context.dialect_type(bound)? else {
        return Ok(());
    };
    crate::translate::collate::engine_order_collation(
        resolver.catalog.typer(),
        ty,
        crate::dialect::KeyNeed::Order,
    )?;
    Ok(())
}

/// Fails when the table column `column`, named `name`, cannot be a column of an
/// index key. These columns cannot be key columns:
/// - a column of a type that the dialect does not index (see
///   [check_index_key_column_type])
/// - a STRUCT or UNION column
/// - a column of a type that has no order
/// - a column that `Schema::check_column_can_be_key` refuses
///
/// CREATE INDEX and ALTER TABLE ADD CONSTRAINT UNIQUE call this function, so
/// that they accept the same columns. `mvcc` is as in
/// [check_index_key_column_type].
pub(super) fn check_index_key_column(
    column: &Column,
    name: &str,
    table: &BTreeTable,
    resolver: &Resolver,
    mvcc: bool,
) -> crate::Result<()> {
    // This check comes first, so that a type that the dialect does not index
    // gets the error of the dialect, not the order error below.
    check_index_key_column_type(column, table, resolver, mvcc)?;
    if column.value_type().is_some() {
        // The checks below are for a type of the type registry of the
        // engine.
        return Ok(());
    }
    let schema = resolver.schema();
    if let Some(type_def) = schema.get_type_def(&column.ty_str, table.is_strict) {
        if type_def.is_struct() || type_def.is_union() {
            bail_parse_error!("cannot create index on STRUCT/UNION column '{}'", name);
        }
        if column.type_ordering().is_none() && !schema.type_is_sortable(type_def) {
            bail_parse_error!(
                "cannot create index on column '{}' of type '{}': type has no order",
                name,
                type_def.display_name()
            );
        }
    }
    schema.check_column_can_be_key(column, table.is_strict)
}

/// Fails when the dialect does not index values of the type of the table
/// column `column`, or when the index of the database cannot keep keys in
/// the order of the type. CREATE TABLE calls this for the columns of its
/// UNIQUE and PRIMARY KEY constraints, because each of these constraints
/// gets an index. `mvcc` says that the database is in the MVCC journal mode.
pub(super) fn check_index_key_column_type(
    column: &Column,
    table: &BTreeTable,
    resolver: &Resolver,
    mvcc: bool,
) -> crate::Result<()> {
    if column.value_type().is_none() {
        // The engine orders the key of such a column by its stored values.
        // Only a table of the engine has such a column in a database of a
        // dialect that types, and no statement of the dialect can name one
        // as the table of an index or of a constraint.
        resolver.typing.assert_untyped(
            "a statement with a typer makes an index key only on a column with a type of its dialect",
        );
        // A column without a declared type holds values of any type.
        let Some((column_type, base_type)) =
            column_type_refs(column, table.is_strict, resolver.schema())
        else {
            return Ok(());
        };
        return resolver
            .catalog
            .dialect
            .checks()
            .check_index_key_type(&column_type, &base_type);
    }
    // An index orders the keys of a column with a type of the dialect as
    // PostgreSQL does: with the comparison function of the default btree
    // operator class of the type (pg_opclass, pg_amproc), which
    // [crate::dialect::DialectTyper::key_order] gives. A type with no such
    // function cannot be a key.
    let order = column.key_collation(
        resolver.catalog.typer_if_any(),
        crate::dialect::KeyNeed::Order,
    )?;
    // FIXME(pg-opfamily): the MVCC store keeps the new keys of an index in a
    // list whose comparison cannot fail, so it takes a key of a dialect only
    // when the dialect calls its comparison function total
    // ([crate::dialect::ComparisonCode::total]). The store refuses each
    // other key when a statement makes it. This check refuses the key when
    // the statement defines it, so that no table accepts a constraint and
    // then refuses each row. PostgreSQL indexes each type that has a btree
    // operator class, because its btree gives the error of a comparison to
    // the statement. A list of index keys whose comparison can fail
    // replaces both checks.
    if mvcc && matches!(&order, CollationSeq::Dialect(ordering) if !ordering.is_total()) {
        return Err(crate::translate::collate::engine_cannot_compare());
    }
    Ok(())
}

/// The namespace of the index that `idx_name` and `tbl_name` name by their
/// mangled names, with their bare names. The stored text of an index of a
/// table of a namespace names both so, and the engine runs that text again,
/// as VACUUM does when it copies a database.
fn stored_index_of_namespace(
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    idx_name: &QualifiedName,
    tbl_name: &ast::Name,
) -> Option<(NamespaceRef, ast::Name, ast::Name)> {
    if !connection.is_nested_stmt() || idx_name.namespace.is_some() {
        return None;
    }
    resolver.with_schema(crate::MAIN_DB_ID, |schema| {
        let (id, bare_tbl_name) = schema.demangle_name(tbl_name.as_str());
        if id.is_root() {
            return None;
        }
        let (_, bare_idx_name) = schema.demangle_name(idx_name.name.as_str());
        Some((
            NamespaceRef {
                database_id: crate::MAIN_DB_ID,
                id,
            },
            ast::Name::exact(bare_idx_name.to_string()),
            ast::Name::exact(bare_tbl_name.to_string()),
        ))
    })
}

/// Emits the bytecode that rebuilds `idx` from a full scan of `tbl`.
///
/// `CREATE INDEX` calls this with a newly allocated root page. `REINDEX` calls it with
/// `clear_existing_root` so the existing b-tree is emptied only after all replacement
/// records have been collected and sorted. Statement journaling is therefore required
/// around REINDEX callers so any later refill error restores the original index b-tree.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_refill_index(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    tbl: &Arc<BTreeTable>,
    idx: &Arc<Index>,
    index_cursor_id: usize,
    index_root_page: RegisterOrLiteral<i64>,
    clear_existing_root: Option<i64>,
) -> crate::Result<()> {
    let table_ref = program.table_reference_counter.next();
    let table_cursor_id = program.alloc_cursor_id_keyed(
        CursorKey::table(table_ref),
        CursorType::BTreeTable(tbl.clone()),
    );
    let sorter_cursor_id = program.alloc_cursor_id(CursorType::Sorter);
    let pseudo_cursor_id = program.alloc_cursor_id(CursorType::Pseudo(PseudoCursorType {
        column_count: tbl.columns().len(),
    }));
    let columns = &idx.columns;
    let tbl_name = tbl.name.key();

    let mut table_references = TableReferences::new(
        vec![JoinedTable {
            op: Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            table: Table::BTree(tbl.clone()),
            identifier: tbl_name,
            has_alias: false,
            internal_id: table_ref,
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
    let where_clause = idx
        .bound_where_clause()
        .map(|where_clause| bound_to_table(where_clause, table_ref));

    if idx
        .index_method
        .as_ref()
        .is_some_and(|m| !m.definition().backing_btree)
    {
        program.emit_insn(Insn::OpenRead {
            cursor_id: table_cursor_id,
            root_page: tbl.root_page,
            db: namespace.database_id,
        });

        program.emit_insn(Insn::OpenWrite {
            cursor_id: index_cursor_id,
            root_page: index_root_page,
            db: namespace.database_id,
        });

        let loop_start_label = program.allocate_label();
        let loop_end_label = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: table_cursor_id,
            pc_if_empty: loop_end_label,
        });
        program.preassign_label_to_next_insn(loop_start_label);

        let mut skip_row_label = None;
        if let Some(where_clause) = where_clause {
            let label = program.allocate_label();
            let condition_true_label = program.allocate_label();
            translate_condition_expr(
                program,
                &table_references,
                &where_clause,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_false: label,
                    jump_target_when_true: condition_true_label,
                    jump_target_when_null: label,
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(condition_true_label);
            skip_row_label = Some(label);
        }

        let start_reg = program.alloc_registers(columns.len() + 1);
        for i in 0..columns.len() {
            emit_index_column_value_from_cursor(
                program,
                resolver,
                &mut table_references,
                table_cursor_id,
                tbl,
                idx,
                i,
                start_reg + i,
            )?;
        }
        let rowid_reg = start_reg + columns.len();
        program.emit_insn(Insn::RowId {
            cursor_id: table_cursor_id,
            dest: rowid_reg,
        });
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(start_reg),
            count: to_u32(columns.len() + 1),
            dest_reg: to_u32(record_reg),
            index_name: Some(idx.name.as_str().to_string()),
            affinity_str: None,
        });

        program.emit_insn(Insn::IdxInsert {
            cursor_id: index_cursor_id,
            record_reg,
            unpacked_start: Some(start_reg),
            unpacked_count: Some((columns.len() + 1) as u32),
            flags: IdxInsertFlags::new().use_seek(false),
        });

        if let Some(skip_row_label) = skip_row_label {
            program.preassign_label_to_next_insn(skip_row_label);
        }
        program.emit_insn(Insn::Next {
            cursor_id: table_cursor_id,
            pc_if_next: loop_start_label,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end_label);
    } else {
        let order_collations_nulls = idx
            .columns
            .iter()
            .map(|c| (c.order, c.collation.clone(), c.nulls_order))
            .try_collect()?;
        program.emit_insn(Insn::SorterOpen {
            data: Box::new(SorterOpenData {
                cursor_id: sorter_cursor_id,
                columns: columns.len(),
                order_collations_nulls,
            }),
        });
        // SorterData moves each sorted record into the pseudo cursor's
        // content register; the two must name the same register.
        let content_reg = program.alloc_register();
        program.emit_insn(Insn::OpenPseudo {
            cursor_id: pseudo_cursor_id,
            content_reg,
            num_fields: columns.len() + 1,
        });

        program.emit_insn(Insn::OpenRead {
            cursor_id: table_cursor_id,
            root_page: tbl.root_page,
            db: namespace.database_id,
        });

        let loop_start_label = program.allocate_label();
        let loop_end_label = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: table_cursor_id,
            pc_if_empty: loop_end_label,
        });
        program.preassign_label_to_next_insn(loop_start_label);

        let mut skip_row_label = None;
        if let Some(where_clause) = where_clause {
            let label = program.allocate_label();
            let condition_true_label = program.allocate_label();
            translate_condition_expr(
                program,
                &table_references,
                &where_clause,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_false: label,
                    jump_target_when_true: condition_true_label,
                    jump_target_when_null: label,
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(condition_true_label);
            skip_row_label = Some(label);
        }

        let start_reg = program.alloc_registers(columns.len() + 1);
        for i in 0..columns.len() {
            emit_index_column_value_from_cursor(
                program,
                resolver,
                &mut table_references,
                table_cursor_id,
                tbl,
                idx,
                i,
                start_reg + i,
            )?;
        }
        let rowid_reg = start_reg + columns.len();
        program.emit_insn(Insn::RowId {
            cursor_id: table_cursor_id,
            dest: rowid_reg,
        });
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(start_reg),
            count: to_u32(columns.len() + 1),
            dest_reg: to_u32(record_reg),
            index_name: Some(idx.name.as_str().to_string()),
            affinity_str: None,
        });
        program.emit_insn(Insn::SorterInsert {
            cursor_id: sorter_cursor_id,
            record_reg,
        });

        if let Some(skip_row_label) = skip_row_label {
            program.preassign_label_to_next_insn(skip_row_label);
        }
        program.emit_insn(Insn::Next {
            cursor_id: table_cursor_id,
            pc_if_next: loop_start_label,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end_label);

        if let Some(root) = clear_existing_root {
            program.emit_insn(Insn::ClearBtree {
                db: namespace.database_id,
                root,
                count: ClearBtreeCount::Nothing,
            });
        }
        program.emit_insn(Insn::OpenWrite {
            cursor_id: index_cursor_id,
            root_page: index_root_page,
            db: namespace.database_id,
        });

        let sorted_loop_start = program.allocate_label();
        let sorted_loop_end = program.allocate_label();

        program.emit_insn(Insn::SorterSort {
            cursor_id: sorter_cursor_id,
            pc_if_empty: sorted_loop_end,
        });

        if idx.unique {
            let goto_label = program.allocate_label();
            let label_after_sorter_compare = program.allocate_label();
            program.preassign_label_to_next_insn(goto_label);
            program.emit_insn(Insn::Goto {
                target_pc: label_after_sorter_compare,
            });
            program.preassign_label_to_next_insn(sorted_loop_start);
            program.emit_insn(Insn::SorterCompare {
                cursor_id: sorter_cursor_id,
                sorted_record_reg: content_reg,
                num_regs: columns.len(),
                pc_when_nonequal: goto_label,
            });
            // SQLite's message names only the columns, so the program reads the
            // key only for a dialect that shows the values.
            let constraint_info = if resolver.catalog.dialect.constraint_errors_show_values() {
                // The pseudo cursor still reads the previous record, which has
                // the same key as the current record.
                let key_start = program.alloc_registers(columns.len());
                for i in 0..columns.len() {
                    program.emit_column_or_rowid(pseudo_cursor_id, i, key_start + i);
                }
                let mut info =
                    ConstraintInfo::unique_index(tbl, idx, key_start..key_start + columns.len());
                emit_constraint_values_output(program, resolver, tbl, &mut info, &[])?;
                Some(Box::new(info))
            } else {
                None
            };
            program.emit_insn(Insn::Halt {
                constraint_info,
                err_code: SQLITE_CONSTRAINT_UNIQUE,
                description: format_unique_violation_desc(tbl, idx),
                on_error: crate::vdbe::insn::HaltAction::ABORT,
                description_reg: None,
            });
            program.preassign_label_to_next_insn(label_after_sorter_compare);
        } else {
            program.preassign_label_to_next_insn(sorted_loop_start);
        }

        program.emit_insn(Insn::SorterData {
            pseudo_cursor: pseudo_cursor_id,
            cursor_id: sorter_cursor_id,
            dest_reg: content_reg,
        });

        program.emit_insn(Insn::SeekEnd {
            cursor_id: index_cursor_id,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: index_cursor_id,
            record_reg: content_reg,
            unpacked_start: None,
            unpacked_count: None,
            flags: IdxInsertFlags::new().use_seek(false),
        });
        program.emit_insn(Insn::SorterNext {
            cursor_id: sorter_cursor_id,
            pc_if_next: sorted_loop_start,
        });
        program.preassign_label_to_next_insn(sorted_loop_end);
    }

    program.close_cursors(&[sorter_cursor_id, table_cursor_id, index_cursor_id]);
    Ok(())
}

type ReindexTarget = (NamespaceRef, Arc<BTreeTable>, Arc<Index>);

/// Translates a SQLite-compatible `REINDEX` statement into bytecode.
///
/// The supported scope is rowid b-tree indexes in non-MVCC mode. Target
/// resolution accepts SQLite's all-index, collation-name, table-name, and
/// index-name forms, then emits a destructive clear-plus-refill program for
/// each resolved index.
pub fn translate_reindex(
    name: Option<QualifiedName>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> crate::Result<()> {
    if connection.mvcc_enabled() {
        bail_parse_error!("REINDEX is not supported in MVCC mode");
    }
    program.flags.set_checks_existing_rows(true);

    let opts = ProgramBuilderOpts::new(5, 40, 5);
    program.extend(&opts);

    let targets = resolve_reindex_targets(name.as_ref(), &resolver.catalog, connection)?;
    if targets.is_empty() {
        return Ok(());
    }
    if connection.get_query_only() {
        bail_parse_error!("Cannot execute write statement in query_only mode");
    }

    let mut write_databases = Vec::new();
    for (namespace, _, _) in &targets {
        if !write_databases.contains(&namespace.database_id) {
            program.begin_write_on_database(namespace.database_id, resolver)?;
            write_databases.push(namespace.database_id);
        }
    }

    for (namespace, table, index) in targets {
        if index
            .index_method
            .as_ref()
            .is_some_and(|m| !m.definition().backing_btree)
        {
            bail_parse_error!(
                "REINDEX is not supported for custom index methods without a backing btree"
            );
        }
        if !table.has_rowid {
            bail_parse_error!("REINDEX on WITHOUT ROWID tables is not supported");
        }
        let index_cursor_id = program.alloc_cursor_index(None, &index)?;
        emit_refill_index(
            program,
            resolver,
            namespace,
            &table,
            &index,
            index_cursor_id,
            RegisterOrLiteral::Literal(index.root_page),
            Some(index.root_page),
        )?;
    }

    Ok(())
}

/// Resolves the optional `REINDEX` target name to concrete `(namespace, table, index)` triples.
///
/// SQLite resolves unqualified targets as collation, then table, then index. Qualified
/// names are schema-local and can only refer to a table or index in that database.
fn resolve_reindex_targets(
    name: Option<&QualifiedName>,
    resolver: &CatalogContext,
    connection: &Arc<crate::Connection>,
) -> crate::Result<Vec<ReindexTarget>> {
    let Some(name) = name else {
        return Ok(collect_all_reindex_targets(resolver, connection));
    };

    let normalized_name = normalize_ident(connection.ident_rules(), name.name.as_str());
    if name.namespace.is_none() {
        let collation = CollationSeq::new(&normalized_name).ok();
        if let Some(collation) = &collation {
            let targets = collect_reindex_targets_by_collation(resolver, connection, collation);
            if !targets.is_empty()
                || !matches!(collation, CollationSeq::Text(TextCollation::Locale(_)))
            {
                return Ok(targets);
            }
        }
        if let Some(targets) = find_reindex_table(&normalized_name, resolver, connection) {
            return Ok(targets);
        }
        if let Some(target) = find_reindex_index(&normalized_name, resolver, connection) {
            return Ok(vec![target]);
        }
        if collation.is_some() {
            return Ok(Vec::new());
        }
        bail_parse_error!("unable to identify the object to be reindexed");
    }

    let namespace = resolver.resolve_namespace(name)?;
    if let Some(targets) = find_reindex_table_in_namespace(&normalized_name, namespace, resolver) {
        return Ok(targets);
    }
    if let Some(target) =
        find_reindex_index_in_db(&normalized_name, namespace.database_id, resolver)
    {
        return Ok(vec![target]);
    }
    bail_parse_error!("unable to identify the object to be reindexed");
}

/// Returns every reindexable index across temp, main, and attached databases.
fn collect_all_reindex_targets(
    resolver: &CatalogContext,
    connection: &Arc<crate::Connection>,
) -> Vec<ReindexTarget> {
    let mut targets = Vec::new();
    for (database_id, _, _) in connection.list_all_databases() {
        targets.extend(collect_all_reindex_targets_in_db(database_id, resolver));
    }
    targets
}

/// Returns every index across all schemas that contains at least one column using `collation`.
fn collect_reindex_targets_by_collation(
    resolver: &CatalogContext,
    connection: &Arc<crate::Connection>,
    collation: &CollationSeq,
) -> Vec<ReindexTarget> {
    let mut targets = Vec::new();
    for (database_id, _, _) in connection.list_all_databases() {
        targets.extend(
            collect_all_reindex_targets_in_db(database_id, resolver)
                .into_iter()
                .filter(|(_, _, index)| index_matches_collation(index, collation)),
        );
    }
    targets
}

/// Returns every reindexable index in one schema database.
fn collect_all_reindex_targets_in_db(
    database_id: usize,
    resolver: &CatalogContext,
) -> Vec<ReindexTarget> {
    resolver.with_schema(database_id, |schema| {
        schema
            .namespace_ids()
            .flat_map(|namespace| {
                schema
                    .indexes(namespace)
                    .map(move |index| (namespace, index))
            })
            .filter_map(|(namespace, index)| {
                schema
                    .get_btree_table(namespace, &index.table_name)
                    .map(|table| {
                        (
                            NamespaceRef {
                                database_id,
                                id: namespace,
                            },
                            table,
                            index.clone(),
                        )
                    })
            })
            .collect()
    })
}

/// Finds the first table matching an unqualified `REINDEX table_name` target.
///
/// Search order follows SQLite name resolution for unqualified schema objects:
/// temp first, main second, then attached databases by numeric database id.
fn find_reindex_table(
    table_name: &str,
    resolver: &CatalogContext,
    connection: &Arc<crate::Connection>,
) -> Option<Vec<ReindexTarget>> {
    for database_id in reindex_unqualified_search_database_ids(connection) {
        if let Some(targets) = find_reindex_table_in_namespace(
            table_name,
            NamespaceRef::root_of(database_id),
            resolver,
        ) {
            return Some(targets);
        }
    }
    None
}

/// Returns all indexes belonging to `table_name` inside a single database.
///
/// A table or view without indexes is still a valid REINDEX target, so this
/// returns an empty vector wrapped in `Some` when the object exists.
fn find_reindex_table_in_namespace(
    table_name: &str,
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Option<Vec<ReindexTarget>> {
    resolver.with_schema(namespace.database_id, |schema| {
        let object_type = schema.get_object_type(namespace.id, table_name)?;
        if object_type == SchemaObjectType::View {
            return Some(Vec::new());
        }
        let SchemaObjectType::Table = object_type else {
            return None;
        };
        let Some(table) = schema.get_btree_table(namespace.id, table_name) else {
            return Some(Vec::new());
        };
        Some(
            schema
                .indices_including_backing(namespace.id, &table.name.key())
                .cloned()
                .map(|index| (namespace, table.clone(), index))
                .collect(),
        )
    })
}

/// Finds the first index matching an unqualified `REINDEX index_name` target.
///
/// This is tried only after collation and table lookup fail.
fn find_reindex_index(
    index_name: &str,
    resolver: &CatalogContext,
    connection: &Arc<crate::Connection>,
) -> Option<ReindexTarget> {
    for database_id in reindex_unqualified_search_database_ids(connection) {
        if let Some(target) = find_reindex_index_in_db(index_name, database_id, resolver) {
            return Some(target);
        }
    }
    None
}

/// Finds one index by name inside a single database and returns its owning table.
fn find_reindex_index_in_db(
    index_name: &str,
    database_id: usize,
    resolver: &CatalogContext,
) -> Option<ReindexTarget> {
    resolver.with_schema(database_id, |schema| {
        for namespace in schema.namespace_ids() {
            if let Some(index) = schema.get_index_by_name(namespace, index_name) {
                let table = schema.get_btree_table(namespace, &index.table_name)?;
                return Some((
                    NamespaceRef {
                        database_id,
                        id: namespace,
                    },
                    table,
                    index.clone(),
                ));
            }
        }
        None
    })
}

/// Returns database ids in SQLite's unqualified REINDEX search order.
fn reindex_unqualified_search_database_ids(connection: &Arc<crate::Connection>) -> Vec<usize> {
    let mut database_ids: Vec<_> = connection
        .list_all_databases()
        .into_iter()
        .map(|(database_id, _, _)| database_id)
        .collect();
    database_ids.sort_by_key(|database_id| match *database_id {
        TEMP_DB_ID => 0,
        MAIN_DB_ID => 1,
        _ => *database_id,
    });
    database_ids
}

/// Returns whether any indexed term explicitly uses `collation`.
fn index_matches_collation(index: &Index, collation: &CollationSeq) -> bool {
    index
        .columns
        .iter()
        .any(|column| column.collation == *collation)
}

pub fn resolve_sorted_columns(
    table: &BTreeTable,
    cols: &[SortedColumn],
    schema: &Schema,
    syms: &SymbolTable,
    dialect: &dyn Dialect,
) -> crate::Result<crate::alloc::Vec<IndexColumn>> {
    resolve_sorted_columns_with_catalog(table, cols, None, schema, syms, dialect)
}

pub fn reject_explicit_nulls(cols: &[SortedColumn]) -> crate::Result<()> {
    for sc in cols {
        if let Some(nulls) = sc.nulls {
            crate::bail_parse_error!("unsupported use of {}", nulls);
        }
    }
    Ok(())
}

/// The index columns of `cols`. A column, or an expression, whose type has an
/// order is kept in that order, so the index is in the order comparisons on
/// it use; an explicit COLLATE on it is an error.
///
fn resolve_sorted_columns_with_catalog(
    table: &BTreeTable,
    cols: &[SortedColumn],
    resolver: Option<&CatalogContext>,
    schema: &Schema,
    syms: &SymbolTable,
    dialect: &dyn Dialect,
) -> crate::Result<crate::alloc::Vec<IndexColumn>> {
    let mut resolved =
        <crate::alloc::Vec<_> as crate::alloc::TursoTryWithCapacityExt>::try_with_capacity_ext(
            cols.len(),
        )?;
    for sc in cols {
        let order = sc.order.unwrap_or(SortOrder::Asc);
        let nulls = sc.nulls;
        let (explicit_collation, base_expr) = extract_collation(sc.expr.as_ref(), resolver)?;
        // Unwrap parentheses for column resolution (SQLite treats (('col')) same as 'col')
        let unwrapped_expr = unwrap_parens(base_expr)?;
        let table_column = resolve_index_column(unwrapped_expr, table);
        let index_column = if let Some((pos, column_name, column)) = table_column {
            let ty = column_type(column, table.is_strict, schema);
            let collation = match column.value_type() {
                Some(_) => column
                    .key_collation(dialect.typer(Some(schema)), crate::dialect::KeyNeed::Order)?,
                None => key_collation(explicit_collation, &ty, schema)?
                    .unwrap_or_else(|| column.collation()),
            };
            let expr = match column.generated_type() {
                GeneratedType::Virtual { expr, .. } => Some(expr.clone()),
                GeneratedType::Stored { .. } | GeneratedType::NotGenerated => None,
            };
            if resolver.is_some() && expr.is_some() {
                if let ExprType::Custom { type_def, .. } = &ty {
                    if schema.type_is_enum(type_def) {
                        crate::bail_parse_error!(
                            "cannot index the virtual column {} of enum type {}: the index would sort its ids as integers, not in the order of the enum",
                            column_name,
                            type_def.display_name()
                        );
                    }
                }
            }
            IndexColumn {
                name: column_name,
                order,
                nulls_order: nulls,
                pos_in_table: pos,
                collation,
                explicit_collation,
                default: column.default.clone(),
                expr,
            }
        } else {
            let collation = if dialect.typer(Some(schema)).is_some() {
                // Only the typer knows the type of an expression of a dialect
                // that types, and it types a bound expression. Each place
                // that binds the key ([check_typed_index_key]) accepts only a
                // type whose order is the engine's order of the stored
                // values, so that is the order of the key.
                CollationSeq::BINARY
            } else {
                let ty = expression_type(
                    &*without_table_qualifiers(unwrapped_expr)?,
                    table,
                    schema,
                    syms,
                    dialect,
                );
                if resolver.is_some() {
                    if let ExprType::Custom { type_def, .. } = &ty {
                        if schema.type_is_enum(type_def) {
                            crate::bail_parse_error!(
                                "cannot index an expression of enum type {}: the index would sort its ids as integers, not in the order of the enum",
                                type_def.display_name()
                            );
                        }
                    }
                }
                key_collation(explicit_collation, &ty, schema)?.unwrap_or(CollationSeq::BINARY)
            };
            let expr = without_table_qualifiers(&sc.expr)?;
            IndexColumn {
                name: expr.to_string(),
                order,
                nulls_order: nulls,
                pos_in_table: EXPR_INDEX_SENTINEL,
                collation,
                explicit_collation,
                default: None,
                expr: Some(expr),
            }
        };
        resolved
            .push_within_capacity(index_column)
            .expect("resolved index columns vector was preallocated to cols.len()");
    }
    Ok(resolved)
}

/// `expr` with each qualified column name written as the bare column name.
/// An index expression can only name columns of its own table, and a
/// statement on the table can give the table another name (`DELETE FROM t AS x`), so the stored expression must
/// not depend on the table's name. PostgreSQL stores index expressions the
/// same way.
fn without_table_qualifiers(expr: &Expr) -> crate::Result<Box<Expr>> {
    let mut expr = Box::new(expr.clone());
    walk_expr_mut(
        &mut expr,
        &mut |e: &mut Expr| -> crate::Result<WalkControl> {
            if let Expr::Qualified(_, column) | Expr::DoublyQualified(_, _, column) = e {
                *e = Expr::Id(column.clone());
            }
            Ok(WalkControl::Continue)
        },
    )?;
    Ok(expr)
}

/// The order of the type of an index expression over `table`'s columns, such
/// as numeric's order for `n * 2` when n is numeric. The columns of `expr` are
/// bound to [TableInternalId::SELF_TABLE].
pub(crate) fn expression_type_ordering(
    expr: &Expr,
    table: &BTreeTable,
    schema: &Schema,
    syms: &SymbolTable,
    dialect: &dyn Dialect,
) -> Option<TypeOrdering> {
    type_ordering(&expression_type(expr, table, schema, syms, dialect), schema)
}

/// The type of `expr`, an expression over `table`'s columns such as an
/// index expression or a CHECK constraint.
pub(crate) fn expression_type(
    expr: &Expr,
    table: &BTreeTable,
    schema: &Schema,
    syms: &SymbolTable,
    dialect: &dyn Dialect,
) -> ExprType {
    type_of(expr, &TypeEnv::over_table(table, schema, syms, dialect))
}

/// Extracts collation sequence from an expression if it is a Collate expression.
/// Given the example: `col1 COLLATE NOCASE` / Expr::Collation(Expr::Id(col1), CollationSeq)
/// returns (Some(CollationSeq), Expr::Id(col1))
fn extract_collation<'a>(
    expr: &'a Expr,
    resolver: Option<&CatalogContext>,
) -> crate::Result<(Option<TextCollation>, &'a Expr)> {
    let mut current = expr;
    let mut coll = None;
    loop {
        current = unwrap_parens(current)?;
        match current {
            Expr::Collate(inner, seq) => {
                if coll.is_none() {
                    let collation = match resolver {
                        Some(resolver) => resolver.resolve_collation(seq.as_str())?,
                        None => TextCollation::new(seq.as_str())?,
                    };
                    if collation.is_custom() {
                        crate::bail_parse_error!("custom collations are not supported in indexes");
                    }
                    coll = Some(collation);
                }
                current = inner.as_ref();
            }
            _ => return Ok((coll, current)),
        }
    }
}

/// For a given Index Expression, attempts to resolve it to a column position in the table.
/// Returning (position_in_table, column_name, column_reference).
/// This is needed to support Collated indexes, where the ast node is not simply the column name,
/// but isn't treated like an arbitrary expression either.
fn resolve_index_column<'a>(
    expr: &'a Expr,
    table: &'a BTreeTable,
) -> Option<(usize, String, &'a Column)> {
    let (pos, column) = match expr {
        Expr::Id(col_name) | Expr::Name(col_name) => table.get_column(col_name.as_str())?,
        // SQLite interprets single-quoted strings as column names in index expressions
        // (backwards compatibility quirk). We do the same. The string includes quotes.
        Expr::Literal(ast::Literal::String(col_name)) => {
            let unquoted = col_name.trim_matches('\'');
            table.get_column(unquoted)?
        }
        Expr::Qualified(_, col) | Expr::DoublyQualified(_, _, col) => {
            table.get_column(col.as_str())?
        }
        Expr::RowId {
            database: _database,
            table: _table,
        } => table.get_rowid_alias_column()?,
        _ => return None,
    };
    let column_name = column.name.clone();
    Some((pos, column_name, column))
}

#[expect(clippy::too_many_arguments)]
fn emit_index_column_value_from_cursor(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_references: &mut TableReferences,
    table_cursor_id: usize,
    table: &BTreeTable,
    index: &Index,
    pos: usize,
    dest_reg: usize,
) -> crate::Result<()> {
    let table_ref_id = table_references
        .joined_tables()
        .first()
        .expect("CREATE INDEX reads one table")
        .internal_id;
    let idx_col = &index.columns[pos];
    if let Some(expr) = index.bound_key_expr(pos) {
        let expr = bound_to_table(expr, table_ref_id);
        let self_table_context = SelfTableContext::ForSelect {
            table_ref_id,
            referenced_tables: table_references.clone(),
        };
        resolver.with_self_table_context(program, Some(&self_table_context), |program, _| {
            translate_expr(program, Some(table_references), &expr, dest_reg, resolver)?;
            Ok(())
        })?;
    } else if table.columns()[idx_col.pos_in_table].is_virtual_generated() {
        emit_table_column(
            program,
            table_cursor_id,
            table_ref_id,
            table_references,
            &table.columns()[idx_col.pos_in_table],
            idx_col.pos_in_table,
            dest_reg,
            resolver,
        )?;
    } else {
        emit_stored_column(
            program,
            table_cursor_id,
            idx_col.pos_in_table,
            dest_reg,
            resolver,
        )?;
    }
    Ok(())
}

pub fn resolve_index_method_parameters(
    parameters: Vec<(crate::ast::Name, Box<Expr>)>,
) -> crate::Result<HashMap<String, crate::Value>> {
    let mut resolved = HashMap::default();
    for (key, value) in parameters {
        let value = match *value {
            Expr::Literal(literal) => match literal {
                ast::Literal::Numeric(s) => match Numeric::from(s) {
                    Numeric::Integer(v) => crate::Value::Numeric(Numeric::Integer(v)),
                    Numeric::Float(v) => crate::Value::Numeric(Numeric::Float(v)),
                },
                ast::Literal::Null => crate::Value::Null,
                ast::Literal::String(s) => crate::Value::Text(s.into()),
                ast::Literal::Blob(b) => {
                    crate::Value::Blob(ast::blob_literal_bytes(&b).try_collect()?)
                }
                _ => bail_parse_error!("parameters must be constant literals"),
            },
            _ => bail_parse_error!("parameters must be constant literals"),
        };
        resolved.insert(key.as_str().to_string(), value);
    }
    Ok(resolved)
}

pub fn translate_drop_index(
    qualified_name: &QualifiedName,
    resolver: &Resolver,
    if_exists: bool,
    connection: &Arc<crate::Connection>,
    program: &mut ProgramBuilder,
) -> crate::Result<()> {
    let idx_name = normalize_ident(
        resolver.schema().ident_rules(),
        qualified_name.name.as_str(),
    );
    let opts = ProgramBuilderOpts::new(5, 40, 5);
    program.extend(&opts);

    let Some(namespace) = resolver.find_existing_index(qualified_name)? else {
        if if_exists {
            return Ok(());
        }
        return Err(crate::error::LimboError::InvalidArgument(format!(
            "No such index: {}",
            &idx_name
        )));
    };
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;

    // Find the index in Schema
    let maybe_index = resolver.with_schema(database_id, |s| {
        s.get_index_by_name(namespace.id, &idx_name).cloned()
    });

    // If there's no index if_exist is true,
    // then return normaly, otherwise show an error.
    if maybe_index.is_none() {
        if if_exists {
            return Ok(());
        } else {
            return Err(crate::error::LimboError::InvalidArgument(format!(
                "No such index: {}",
                &idx_name
            )));
        }
    }
    // Return an error if the index is an auto-generated constraint-backing index.
    // User-created UNIQUE indexes (via CREATE UNIQUE INDEX) are allowed to be dropped.
    if let Some(ref idx) = maybe_index {
        if idx
            .name
            .as_str()
            .starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
        {
            return Err(crate::error::LimboError::InvalidArgument(
                "index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped"
                    .to_string(),
            ));
        }

        resolver.with_schema(database_id, |schema| {
            connection
                .dialect()
                .checks()
                .check_index_removal(connection, schema, namespace.id, idx)
        })?;
    }

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropIndex(DropIndex {
            namespace: namespace.id,
            name: &idx_name,
        }),
    )?;

    let current_schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: current_schema_version as i32 + 1,
        p5: 0,
    });

    let index = maybe_index.unwrap();
    if index.index_method.is_some() && !index.is_backing_btree_index() {
        let cursor_id = program.alloc_cursor_index(None, &index)?;
        program.emit_insn(Insn::IndexMethodDestroy {
            db: database_id,
            cursor_id,
        });
    } else {
        // Destroy index btree
        program.emit_insn(Insn::Destroy {
            db: database_id,
            root: index.root_page,
            former_root_reg: 0,
            is_temp: 0,
        });
    }

    // Remove from the Schema any mention of the index
    program.emit_insn(Insn::DropIndex {
        index: index.clone(),
        db: database_id,
        namespace: namespace.id,
    });

    Ok(())
}

/// Translate `OPTIMIZE INDEX [idx_name]` statement.
/// If idx_name is provided, optimize that specific index.
/// If idx_name is None, optimize all index method indexes.
pub fn translate_optimize(
    idx_name: Option<ast::QualifiedName>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> crate::Result<()> {
    if !connection.experimental_index_method_enabled() {
        crate::bail_parse_error!(
            "OPTIMIZE INDEX requires experimental index method feature. Enable with --experimental-index-method flag"
        )
    }

    let opts = ProgramBuilderOpts::new(5, 20, 2);
    program.extend(&opts);

    let mut indexes_to_optimize = Vec::new();

    if let Some(name) = idx_name {
        // Optimize a specific index
        let idx_name = normalize_ident(resolver.schema().ident_rules(), name.name.as_str());
        let namespace = resolver.resolve_existing_index(&name)?;
        let database_id = namespace.database_id;
        let mut found = false;

        resolver.with_schema(database_id, |schema| {
            if let Some(idx) = schema.get_index_by_name(namespace.id, &idx_name) {
                if idx.index_method.is_some() && !idx.is_backing_btree_index() {
                    indexes_to_optimize.push((database_id, idx.clone()));
                } else {
                    // Not an index method index - nothing to optimize
                    tracing::debug!(
                        "OPTIMIZE INDEX: {} is not an index method index, nothing to optimize",
                        idx_name
                    );
                }
                found = true;
            }
        });

        if !found {
            return Err(LimboError::InvalidArgument(format!(
                "No such index: {idx_name}"
            )));
        }
    } else {
        // Optimize all index method indexes across all visible databases.
        for (database_id, _, _) in connection.list_all_databases() {
            resolver.with_schema(database_id, |schema| {
                for namespace in schema.namespace_ids() {
                    for idx in schema.indexes(namespace) {
                        if idx.index_method.is_some() && !idx.is_backing_btree_index() {
                            indexes_to_optimize.push((database_id, idx.clone()));
                        }
                    }
                }
            });
        }

        if indexes_to_optimize.is_empty() {
            tracing::debug!("OPTIMIZE INDEX: no index method indexes found to optimize");
            return Ok(());
        }
    }

    // Emit optimize instructions for each index method index
    for (database_id, idx) in &indexes_to_optimize {
        let cursor_id = program.alloc_cursor_index(None, idx)?;
        program.emit_insn(Insn::IndexMethodOptimize {
            db: *database_id,
            cursor_id,
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::canonical_create_index_sql;
    use crate::ast;

    #[test]
    fn canonical_create_index_sql_drops_schema_qualifier_from_index_name_only() {
        let name = |name: &str| ast::Name::exact(name.to_string());
        // CREATE INDEX aux.idx1 ON t1(name)
        let stmt = ast::Stmt::CreateIndex {
            unique: false,
            if_not_exists: false,
            idx_name: ast::QualifiedName {
                namespace: Some(name("aux")),
                name: name("idx1"),
                alias: None,
            },
            tbl_name: name("t1"),
            using: None,
            columns: vec![ast::SortedColumn {
                expr: Box::new(ast::Expr::Id(name("name"))),
                order: None,
                nulls: None,
            }],
            with_clause: vec![],
            where_clause: None,
        };

        let canonical_sql = canonical_create_index_sql(&stmt, name("idx1"), name("t1"));
        assert_eq!(canonical_sql, "CREATE INDEX idx1 ON t1 (name)");
        let stored_sql = canonical_create_index_sql(
            &stmt,
            ast::Name::exact("__turso_ns3_idx1".to_string()),
            ast::Name::exact("__turso_ns3_t1".to_string()),
        );
        assert_eq!(
            stored_sql,
            "CREATE INDEX __turso_ns3_idx1 ON __turso_ns3_t1 (name)"
        );
    }
}
