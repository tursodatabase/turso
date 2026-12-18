use crate::ast;
use crate::dialect::{
    CatalogCmd, CmdContext, CreateMaterializedView, CreateView, Dependent, DependentObject,
    DropView,
};
use crate::namespace::is_reserved_object_name;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::alter_table::qualify_select_table_refs;
use crate::schema::view::{extract_view_columns, referenced_tables};
use crate::schema::{BTreeCharacteristics, BTreeTable, Schema, SchemaObjectType};
use crate::storage::pager::CreateBTreeFlags;
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::translate::expr::{check_sequence_namespace_usage, WalkControl};
use crate::translate::{
    emitter::Resolver,
    schema::{self, emit_schema_entry, SchemaEntryType},
};
use crate::util::{
    escape_sql_string_literal, normalize_ident, visit_select, AstVisitor,
    PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX,
};
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{CmpInsFlags, Cookie, Insn, RegisterOrLiteral};
use crate::{bail_parse_error, Connection, Result};

fn validate_materialized(
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    resolver: &Resolver,
    normalized_view_name: &str,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Check if experimental views are enabled
    if !connection.experimental_views_enabled() {
        return Err(crate::LimboError::ParseError(
            "CREATE MATERIALIZED VIEW is an experimental feature. Enable with --experimental-views flag"
                .to_string(),
        ));
    }
    // Compiled maintenance programs currently bind every persistent cursor to
    // the main pager/schema. Block attached databases until those handles
    // carry a database id.
    if database_id != crate::MAIN_DB_ID {
        crate::bail_parse_error!("materialized views are not supported on attached databases");
    }
    if is_reserved_object_name(
        resolver.catalog.dialect.supports_namespaces(),
        normalized_view_name,
    ) && !connection.is_nested_stmt()
    {
        bail_parse_error!("Object name reserved for internal use: {normalized_view_name}",);
    }

    // Check if view already exists (including broken sqlite_schema rows,
    // which must be dropped before the name can be reused)
    if resolver.with_schema(database_id, |s| {
        s.materialized_view_exists(namespace.id, normalized_view_name)
            || s.is_broken_view(namespace.id, normalized_view_name)
    }) {
        return Err(crate::LimboError::ParseError(format!(
            "View {normalized_view_name} already exists"
        )));
    }
    Ok(())
}

pub(super) fn translate_create_materialized_view(
    view_name: &ast::QualifiedName,
    resolver: &Resolver,
    select_stmt: &ast::Select,
    columns: &[ast::IndexedColumn],
    if_not_exists: bool,
    connection: Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    if connection.mvcc_enabled() {
        bail_parse_error!("Materialized views are not supported in MVCC mode");
    }
    let namespace = resolver.resolve_namespace_for_create(view_name)?;
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;
    let normalized_view_name =
        normalize_ident(resolver.schema().ident_rules(), view_name.name.as_str());

    if schema::relation_name_is_taken(resolver, namespace, &normalized_view_name, if_not_exists)? {
        return Ok(());
    }
    if if_not_exists
        && resolver.with_schema(database_id, |s| {
            s.get_view(namespace.id, &normalized_view_name).is_some()
                || s.materialized_view_exists(namespace.id, &normalized_view_name)
                || s.is_broken_view(namespace.id, &normalized_view_name)
        })
    {
        return Ok(());
    }

    // Validate the view can be created and extract its columns
    // This validation happens before updating sqlite_master to prevent
    // storing invalid view definitions
    validate_materialized(&connection, namespace, resolver, &normalized_view_name)?;

    // Check for cross-database table references first
    crate::util::validate_select_for_views(select_stmt, resolver, database_id)?;
    check_usage_of_view_names(select_stmt, resolver)?;

    let mut view_column_schema = resolver.with_schema(database_id, |s| {
        extract_view_columns(namespace.id, select_stmt, s)
    })?;
    // The parser checks the column count when it can count the SELECT's
    // columns; a `*` is only expanded here.
    if !columns.is_empty() && columns.len() != view_column_schema.columns.len() {
        bail_parse_error!(
            "expected {} columns for {} but got {}",
            columns.len(),
            view_name,
            view_column_schema.columns.len()
        );
    }
    view_column_schema.rename_columns(columns);
    let view_columns = view_column_schema.flat_columns()?;

    // One plan owns validation, the executable operator DAG, and the hidden
    // storage derived from that DAG. CREATE must not independently classify
    // the SQL and guess which tables codegen will later open.
    //
    // A materialized view's unqualified table names must resolve within its
    // own database, the same way SQLite pins a plain view's unqualified
    // names to the database it was created in rather than searching temp
    // first (#9456): a TEMP table that happens to share a source table's
    // name must not shadow it here.
    // The maintenance machinery knows the view by its key, the stored
    // name, which also names its hidden state tables in the root namespace.
    let view_key = resolver.mangle_name(namespace, &normalized_view_name);
    let maintenance_plan =
        resolver.with_view_scope(namespace, normalized_view_name.clone(), || {
            resolver.with_schema(database_id, |_| {
                crate::incremental::vdbe_maintenance::plan_view(
                    &view_key,
                    select_stmt,
                    resolver,
                    &connection,
                )
            })
        })?;
    if maintenance_plan.output_arity() != view_columns.len() {
        return Err(crate::LimboError::InternalError(format!(
            "materialized view result schema has {} columns but its maintenance DAG emits {}",
            view_columns.len(),
            maintenance_plan.output_arity(),
        )));
    }
    let hidden_tables = maintenance_plan
        .hidden_tables()
        .cloned()
        .collect::<Vec<_>>();

    // Create a btree for storing the materialized view state
    // This btree will hold the materialized rows (row_id -> values)
    let view_root_reg = program.alloc_register();

    program.emit_insn(Insn::CreateBtree {
        db: database_id,
        root: view_root_reg,
        flags: CreateBTreeFlags::new_table(),
    });

    // Create a proper BTreeTable for the cursor with the actual view columns
    let view_table = Arc::new(BTreeTable::new(
        resolver.schema().ident_rules(),
        0, // root_page, will be set to actual root page after creation
        normalized_view_name.clone(),
        crate::alloc::vec![], // primary_key_columns — materialized views use implicit rowid
        view_columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));

    // Allocate a cursor for writing to the view's btree during population
    let view_cursor_id =
        program.alloc_cursor_id(crate::vdbe::builder::CursorType::BTreeTable(view_table));

    // Open the cursor to the view's btree
    program.emit_insn(Insn::OpenWrite {
        cursor_id: view_cursor_id,
        root_page: RegisterOrLiteral::Register(view_root_reg),
        db: database_id,
    });

    // Clear any existing data in the btree
    // This is important because if we're reusing a page that previously held
    // a materialized view, there might be old data still there
    // We need to start with a clean slate
    let clear_loop_label = program.allocate_label();
    let clear_done_label = program.allocate_label();

    // Rewind to the beginning of the btree
    program.emit_insn(Insn::Rewind {
        cursor_id: view_cursor_id,
        pc_if_empty: clear_done_label,
    });

    // Loop to delete all rows
    program.preassign_label_to_next_insn(clear_loop_label);
    program.emit_insn(Insn::Delete {
        cursor_id: view_cursor_id,
        table_name: normalized_view_name.as_str().into(),
        is_part_of_update: false,
        update_hook: false,
    });
    program.emit_insn(Insn::Next {
        cursor_id: view_cursor_id,
        pc_if_next: clear_loop_label,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(clear_done_label);

    let cmd_context = CmdContext::new(&connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateMaterializedView(CreateMaterializedView {
            namespace: namespace.id,
            name: &normalized_view_name,
            written_name: &view_name.name,
            columns,
            select: select_stmt,
            root_reg: view_root_reg,
        }),
    )?;

    // Create the version marker and node-owned operator storage described by
    // the maintenance plan. Stateful tables expose a primary-key index used by
    // codegen; the marker only persists compatibility metadata. They are
    // engine tables, so their sqlite_schema rows are written here and not by
    // the catalog.
    let sqlite_schema_cursor_id = cmd_context.sqlite_schema_cursor(program);
    // The row of the view has the name as the statement wrote it.
    let mut parse_schema_names = vec![escape_sql_string_literal(
        &resolver.mangle_name(namespace, view_name.name.as_str()),
    )];
    for hidden in &hidden_tables {
        let table_root_reg = program.alloc_register();
        program.emit_insn(Insn::CreateBtree {
            db: database_id,
            root: table_root_reg,
            flags: CreateBTreeFlags::new_table(),
        });
        emit_schema_entry(
            program,
            resolver,
            sqlite_schema_cursor_id,
            None,
            SchemaEntryType::Table,
            &hidden.table_name,
            &hidden.table_name,
            table_root_reg,
            Some(hidden.create_sql.clone()),
        )?;

        parse_schema_names.push(escape_sql_string_literal(&hidden.table_name));
        if hidden.primary_key_index {
            let index_root_reg = program.alloc_register();
            program.emit_insn(Insn::CreateBtree {
                db: database_id,
                root: index_root_reg,
                flags: CreateBTreeFlags::new_index(),
            });
            let index_name = format!(
                "{}{}_1",
                PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX, &hidden.table_name
            );
            emit_schema_entry(
                program,
                resolver,
                sqlite_schema_cursor_id,
                None,
                SchemaEntryType::Index,
                &index_name,
                &hidden.table_name,
                index_root_reg,
                None,
            )?;
            parse_schema_names.push(escape_sql_string_literal(&index_name));
        }
    }

    // Parse schema to load the new view (and its state table, if any)
    let where_clause = parse_schema_names
        .iter()
        .map(|name| format!("name = '{name}'"))
        .collect::<Vec<_>>()
        .join(" OR ");
    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(where_clause),
        trigger_target_database_id: None,
    });

    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: (schema_version + 1) as i32,
        p5: 0,
    });

    // Populate the materialized view
    let cursor_info = vec![(view_key, view_cursor_id)];
    program.emit_insn(Insn::PopulateMaterializedViews {
        cursors: cursor_info,
    });

    program.epilogue(resolver.schema());
    Ok(())
}

fn validate_create_view(
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    namespace: NamespaceRef,
    view_name: &ast::Name,
    normalized_view_name: &str,
) -> Result<()> {
    // Check if view already exists. A broken view (unparseable sqlite_schema
    // row) also counts: creating over it would produce a duplicate row, so
    // the user must DROP VIEW it first.
    if resolver.with_schema(namespace.database_id, |s| {
        s.get_view(namespace.id, normalized_view_name).is_some()
            || s.materialized_view_exists(namespace.id, normalized_view_name)
            || s.is_broken_view(namespace.id, normalized_view_name)
    }) {
        return Err(crate::LimboError::ParseError(format!(
            "view {} already exists",
            crate::util::identifier_token_for_error(view_name)
        )));
    }
    if is_reserved_object_name(
        resolver.catalog.dialect.supports_namespaces(),
        normalized_view_name,
    ) && !connection.is_nested_stmt()
    {
        bail_parse_error!("Object name reserved for internal use: {normalized_view_name}",);
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub(super) fn translate_create_view(
    view_name: &ast::QualifiedName,
    resolver: &Resolver,
    select_stmt: &ast::Select,
    columns: &[ast::IndexedColumn],
    temporary: bool,
    if_not_exists: bool,
    connection: &Arc<crate::Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // TEMP views always live in the temp schema. The parser rejects
    // CREATE TEMP VIEW with a database name other than "temp".
    let namespace = if temporary {
        NamespaceRef::root_of(crate::TEMP_DB_ID)
    } else {
        resolver.resolve_namespace_for_create(view_name)?
    };
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;
    let normalized_view_name =
        normalize_ident(resolver.schema().ident_rules(), view_name.name.as_str());

    if schema::relation_name_is_taken(resolver, namespace, &normalized_view_name, if_not_exists)? {
        return Ok(());
    }
    if if_not_exists
        && resolver.with_schema(database_id, |s| {
            s.get_view(namespace.id, &normalized_view_name).is_some()
                || s.materialized_view_exists(namespace.id, &normalized_view_name)
                || s.is_broken_view(namespace.id, &normalized_view_name)
        })
    {
        return Ok(());
    }

    validate_create_view(
        connection,
        resolver,
        namespace,
        &view_name.name,
        &normalized_view_name,
    )?;

    // Check for name conflicts with existing schema objects
    if let Some(object_type) = resolver.with_schema(database_id, |s| {
        s.get_object_type(namespace.id, &normalized_view_name)
    }) {
        // IF NOT EXISTS suppresses errors for table/view conflicts, matching
        // CREATE TABLE IF NOT EXISTS behavior
        if if_not_exists
            && matches!(
                object_type,
                SchemaObjectType::Table | SchemaObjectType::View
            )
        {
            return Ok(());
        }
        // SQLite echoes the new view's name token as written, except when the
        // name clashes with an index, which gets its own message shape.
        let token = crate::util::identifier_token_for_error(&view_name.name);
        return Err(crate::LimboError::ParseError(match object_type {
            SchemaObjectType::Table => format!("table {token} already exists"),
            SchemaObjectType::View => format!("view {token} already exists"),
            SchemaObjectType::Index => format!(
                "there is already an index named {}",
                view_name.name.as_str()
            ),
        }));
    }

    crate::util::validate_select_for_views(select_stmt, resolver, database_id)?;

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateView(CreateView {
            namespace: namespace.id,
            name: &normalized_view_name,
            written_name: &view_name.name,
            columns,
            select: select_stmt,
        }),
    )?;

    // Parse schema to load the new view
    // The row of the view has the name as the statement wrote it.
    let escaped_view_name =
        escape_sql_string_literal(&resolver.mangle_name(namespace, view_name.name.as_str()));
    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(format!("name = '{escaped_view_name}'")),
        trigger_target_database_id: None,
    });

    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: (schema_version + 1) as i32,
        p5: 0,
    });

    Ok(())
}

/// Fails when the role of the statement lacks USAGE on a namespace that a
/// qualified name in `select`, the query of a materialized view that the
/// statement creates, names. PostgreSQL looks the names up when it creates
/// the materialized view. The query is compiled here as a stored definition,
/// with no USAGE checks, so the statement that creates it checks them.
fn check_usage_of_view_names(select: &ast::Select, resolver: &Resolver) -> Result<()> {
    visit_select(select, &mut ViewNameUsage { resolver })
}

/// Checks the USAGE that each qualified name of the query of a materialized
/// view needs.
struct ViewNameUsage<'r, 'a> {
    resolver: &'r Resolver<'a>,
}

impl AstVisitor for ViewNameUsage<'_, '_> {
    fn expr(&mut self, expr: &ast::Expr) -> Result<WalkControl> {
        if let ast::Expr::FunctionCall { name, args, .. } = expr {
            check_sequence_namespace_usage(expr, self.resolver)?;
            let catalog = &self.resolver.catalog;
            if let Some(role) = catalog.lookup_usage_role() {
                catalog.resolve_sql_function_as(name.as_str(), args.len(), Some(role))?;
            }
        }
        Ok(WalkControl::Continue)
    }

    fn table(&mut self, name: &ast::QualifiedName) -> Result<()> {
        if name.namespace.is_some() {
            self.resolver.resolve_namespace(name)?;
        }
        Ok(())
    }

    fn table_function(&mut self, name: &ast::QualifiedName) -> Result<()> {
        self.table(name)
    }
}

pub(super) fn translate_drop_view(
    resolver: &Resolver,
    view_name: &ast::QualifiedName,
    if_exists: bool,
    connection: &Arc<crate::Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // Unqualified names search the temp schema first, then main, then
    // attached databases, so DROP VIEW finds temp views like SQLite does.
    let normalized_view_name =
        normalize_ident(resolver.schema().ident_rules(), view_name.name.as_str());
    let Some(namespace) = resolver.find_existing_table(view_name)? else {
        if if_exists {
            return Ok(());
        }
        return Err(crate::LimboError::ParseError(format!(
            "no such view: {normalized_view_name}"
        )));
    };
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;

    // Check if view exists: regular, materialized, or a broken sqlite_schema
    // row whose stored SQL failed to parse at load time. Broken views have no
    // in-memory representation, but DROP VIEW must still delete their row so
    // affected databases can be cleaned up.
    let (is_regular_view, is_materialized_view, is_broken_view) =
        resolver.with_schema(database_id, |s| {
            (
                s.get_view(namespace.id, &normalized_view_name).is_some(),
                s.materialized_view_exists(namespace.id, &normalized_view_name),
                s.is_broken_view(namespace.id, &normalized_view_name),
            )
        });
    let view_exists = is_regular_view || is_materialized_view || is_broken_view;

    if !view_exists && !if_exists {
        return Err(crate::LimboError::ParseError(format!(
            "no such view: {normalized_view_name}"
        )));
    }

    if !view_exists && if_exists {
        // View doesn't exist but IF EXISTS was specified, nothing to do
        return Ok(());
    }

    if is_materialized_view || is_regular_view {
        let dependent_views = resolver.with_schema(database_id, |s| {
            s.get_dependent_materialized_views(namespace.id, &normalized_view_name)
        });
        if !dependent_views.is_empty() {
            let kind = if is_materialized_view {
                "materialized view"
            } else {
                "view"
            };
            return Err(crate::LimboError::ParseError(format!(
                "cannot drop {kind} \"{normalized_view_name}\": it has dependent materialized view(s): {}",
                dependent_views.join(", ")
            )));
        }
    }

    if is_materialized_view || is_regular_view {
        let kind = if is_materialized_view {
            "materialized view"
        } else {
            "view"
        };
        let dependents =
            dependents_blocking_drop(resolver, connection, namespace, &normalized_view_name);
        if !dependents.is_empty() {
            let shown_name = resolver.with_schema(database_id, |schema| {
                connection.dialect().relation_name_in_messages(
                    connection,
                    schema,
                    namespace.id,
                    &normalized_view_name,
                )
            });
            return Err(crate::LimboError::dependent_objects(
                format!("{kind} {shown_name}"),
                dependents,
            ));
        }
    }

    // If this is a materialized view, we need to destroy its btree as well
    // and also clean up its internal tables (aggregate state, MIN/MAX
    // multiset) — those that exist for its shape.
    let internal_table_names: Vec<String> = if is_materialized_view {
        if let Some(table) = resolver.with_schema(database_id, |s| {
            s.get_table(namespace.id, &normalized_view_name)
        }) {
            if let Some(btree_table) = table.btree() {
                // Destroy the btree for the materialized view
                program.emit_insn(Insn::Destroy {
                    db: database_id,
                    root: btree_table.root_page,
                    former_root_reg: 0, // No autovacuum
                    is_temp: 0,
                });
            }
        } else if let Some(root_page) = resolver.with_schema(database_id, |s| {
            s.incompatible_materialized_view_root(namespace.id, &normalized_view_name)
        }) {
            program.emit_insn(Insn::Destroy {
                db: database_id,
                root: root_page,
                former_root_reg: 0,
                is_temp: 0,
            });
        }

        // Every node-owned hidden state/multiset table of this view, including
        // incompatible older storage versions. They are tables of the root
        // namespace named after the view's key. Ownership parses the complete
        // node/branch suffix so similarly prefixed view names cannot steal
        // each other's state.
        let view_key = resolver.mangle_name(namespace, &normalized_view_name);
        resolver.with_schema(database_id, |s| {
            s.table_names(NamespaceId::ROOT)
                .filter(|table_name| {
                    crate::incremental::view::state_table_belongs_to_view(table_name, &view_key)
                })
                .map(str::to_string)
                .collect::<Vec<String>>()
        })
    } else {
        Vec::new()
    };

    // Destroy the internal tables' btrees and indexes (those that exist).
    for internal_table_name in &internal_table_names {
        let internal_indexes: Vec<_> = resolver.with_schema(database_id, |s| {
            s.get_indices(NamespaceId::ROOT, internal_table_name)
                .cloned()
                .collect()
        });
        for index in &internal_indexes {
            program.emit_insn(Insn::Destroy {
                db: database_id,
                root: index.root_page,
                former_root_reg: 0, // No autovacuum
                is_temp: 0,
            });
        }

        if let Some(internal_table) = resolver.with_schema(database_id, |s| {
            s.get_table(NamespaceId::ROOT, internal_table_name)
        }) {
            if let Some(internal_btree) = internal_table.btree() {
                program.emit_insn(Insn::Destroy {
                    db: database_id,
                    root: internal_btree.root_page,
                    former_root_reg: 0, // No autovacuum
                    is_temp: 0,
                });
            }
        }
    }

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropView(DropView {
            namespace: namespace.id,
            name: &normalized_view_name,
        }),
    )?;

    // The tables with the state of a materialized view are engine tables,
    // so their sqlite_schema rows are deleted here and not by the catalog.
    let sqlite_schema_cursor_id = cmd_context.sqlite_schema_cursor(program);
    let rowid_reg = cmd_context.sqlite_schema_rowid_reg(program);

    // Delete internal table and index entries, one loop per internal table.
    // We do this in separate loops to ensure we catch all entries even if
    // they come in different orders in sqlite_schema.
    for dbsp_table_name in &internal_table_names {
        // Set up registers for the table name and types (outside the loop for efficiency)
        let dbsp_table_name_reg_2 = program.alloc_register();
        program.emit_insn(Insn::String8 {
            dest: dbsp_table_name_reg_2,
            value: dbsp_table_name.clone(),
        });
        let table_type_reg_2 = program.alloc_register();
        program.emit_insn(Insn::String8 {
            dest: table_type_reg_2,
            value: "table".to_string(),
        });
        let index_type_reg_2 = program.alloc_register();
        program.emit_insn(Insn::String8 {
            dest: index_type_reg_2,
            value: "index".to_string(),
        });
        let dbsp_index_name_reg_2 = program.alloc_register();
        let dbsp_index_name_2 =
            format!("{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{dbsp_table_name}_1");
        program.emit_insn(Insn::String8 {
            dest: dbsp_index_name_reg_2,
            value: dbsp_index_name_2,
        });

        // Allocate column registers once (outside the loop)
        let dbsp_col0_reg = program.alloc_register();
        let dbsp_col1_reg = program.alloc_register();

        // Second pass: delete DBSP table and index entries
        let dbsp_end_loop_label = program.allocate_label();
        let dbsp_loop_start_label = program.allocate_label();

        program.emit_insn(Insn::Rewind {
            cursor_id: sqlite_schema_cursor_id,
            pc_if_empty: dbsp_end_loop_label,
        });
        program.preassign_label_to_next_insn(dbsp_loop_start_label);

        // Read columns for this row (reusing the same registers)
        program.emit_column_or_rowid(sqlite_schema_cursor_id, 0, dbsp_col0_reg);
        program.emit_column_or_rowid(sqlite_schema_cursor_id, 1, dbsp_col1_reg);

        let dbsp_skip_delete_label = program.allocate_label();

        // Check if this is the DBSP table entry (type='table' and name=dbsp_table_name)
        let check_dbsp_index_label = program.allocate_label();
        program.emit_insn(Insn::Ne {
            lhs: dbsp_col0_reg,
            rhs: table_type_reg_2,
            target_pc: check_dbsp_index_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Ne {
            lhs: dbsp_col1_reg,
            rhs: dbsp_table_name_reg_2,
            target_pc: check_dbsp_index_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        // Matches DBSP table - delete it
        program.emit_insn(Insn::RowId {
            cursor_id: sqlite_schema_cursor_id,
            dest: rowid_reg,
        });
        program.emit_insn(Insn::Delete {
            cursor_id: sqlite_schema_cursor_id,
            table_name: "sqlite_schema".into(),
            is_part_of_update: false,
            update_hook: false,
        });
        program.emit_insn(Insn::Goto {
            target_pc: dbsp_skip_delete_label,
        });

        // Check if this is the DBSP index entry (type='index' and name=dbsp_index_name)
        program.preassign_label_to_next_insn(check_dbsp_index_label);
        program.emit_insn(Insn::Ne {
            lhs: dbsp_col0_reg,
            rhs: index_type_reg_2,
            target_pc: dbsp_skip_delete_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Ne {
            lhs: dbsp_col1_reg,
            rhs: dbsp_index_name_reg_2,
            target_pc: dbsp_skip_delete_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        // Matches DBSP index - delete it
        program.emit_insn(Insn::RowId {
            cursor_id: sqlite_schema_cursor_id,
            dest: rowid_reg,
        });
        program.emit_insn(Insn::Delete {
            cursor_id: sqlite_schema_cursor_id,
            table_name: "sqlite_schema".into(),
            is_part_of_update: false,
            update_hook: false,
        });

        program.preassign_label_to_next_insn(dbsp_skip_delete_label);

        // Move to next row
        program.emit_insn(Insn::Next {
            cursor_id: sqlite_schema_cursor_id,
            pc_if_next: dbsp_loop_start_label,
            fullscan: false,
            is_index: false,
        });

        program.preassign_label_to_next_insn(dbsp_end_loop_label);
    }

    // The triggers of the view go with it, as in SQLite's sqlite3CodeDropTable.
    // The catalog deleted their rows above.
    for trigger in triggers_of_view(resolver, namespace, &normalized_view_name) {
        program.emit_insn(Insn::DropTrigger {
            db: trigger.database_id,
            namespace: trigger.namespace,
            trigger_name: trigger.name,
        });
    }

    // Remove the view from the in-memory schema
    program.emit_insn(Insn::DropView {
        db: database_id,
        namespace: namespace.id,
        view_name: normalized_view_name,
    });

    // Update schema version (increment schema cookie)
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    let schema_version_reg = program.alloc_register();
    program.emit_insn(Insn::Integer {
        dest: schema_version_reg,
        value: (schema_version + 1) as i64,
    });
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: (schema_version + 1) as i32,
        p5: 1, // update version
    });

    // The caller emits the epilogue. A second epilogue would move the
    // constant instructions of the statement again, which the first one
    // already moved.
    Ok(())
}

/// A trigger that DROP VIEW drops with its view.
pub(super) struct TriggerOfView {
    pub(super) database_id: usize,
    namespace: NamespaceId,
    /// The name of the trigger, normalized.
    pub(super) name: String,
}

/// The triggers on the view `view_name` of `namespace`, which DROP VIEW drops
/// with the view, as SQLite's sqlite3TriggerList (trigger.c) finds them: the
/// triggers of the database of the view, and the TEMP triggers on the view.
/// A TEMP trigger on a table or view with the same name in another database
/// stays.
pub(super) fn triggers_of_view(
    resolver: &Resolver,
    namespace: NamespaceRef,
    view_name: &str,
) -> Vec<TriggerOfView> {
    let database_id = namespace.database_id;
    // An unqualified TEMP trigger is on the object that its name finds: the
    // object of the temp database if it has one, else this view if the name
    // finds it.
    let finds_this_view = |schema: &Schema| {
        let has_temp_object = schema.get_table(NamespaceId::ROOT, view_name).is_some()
            || schema.get_view(NamespaceId::ROOT, view_name).is_some();
        if database_id == crate::TEMP_DB_ID {
            return has_temp_object;
        }
        let unqualified = ast::QualifiedName::single(ast::Name::exact(view_name.to_string()));
        !has_temp_object
            && resolver
                .find_existing_table(&unqualified)
                .ok()
                .flatten()
                .is_some_and(|found| found == namespace)
    };
    let mut triggers: Vec<TriggerOfView> = resolver.with_schema(database_id, |schema| {
        schema
            .get_triggers_for_table(namespace.id, view_name)
            .filter(|trigger| {
                database_id != crate::TEMP_DB_ID
                    || match trigger.target_database_id {
                        Some(target) => target == crate::TEMP_DB_ID,
                        None => finds_this_view(schema),
                    }
            })
            .map(|trigger| TriggerOfView {
                database_id,
                namespace: namespace.id,
                name: trigger.name.clone(),
            })
            .collect()
    });
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        resolver.with_schema(crate::TEMP_DB_ID, |schema| {
            triggers.extend(
                schema
                    .get_triggers_for_table(NamespaceId::ROOT, view_name)
                    .filter(|trigger| match trigger.target_database_id {
                        Some(target) => target == database_id,
                        None => finds_this_view(schema),
                    })
                    .map(|trigger| TriggerOfView {
                        database_id: crate::TEMP_DB_ID,
                        namespace: NamespaceId::ROOT,
                        name: trigger.name.clone(),
                    }),
            )
        });
    }
    triggers
}

/// A description of each object that depends on the table or view `name` of
/// `namespace` and that stops a DROP of it without CASCADE (see
/// [dependents_outside_removal]). `name` is normalized.
pub(super) fn dependents_blocking_drop(
    resolver: &Resolver,
    connection: &Connection,
    namespace: NamespaceRef,
    name: &str,
) -> Vec<String> {
    let dependents = dependents_outside_removal(resolver, connection, namespace, name);

    resolver.with_schema(namespace.database_id, |schema| {
        dependents
            .iter()
            .map(|dependent| describe_dependent(connection, schema, dependent))
            .collect()
    })
}

/// The objects that depend on the table or view `name` of `namespace`,
/// directly or through other objects, nearest first. An object in the
/// connection's removal scope does not count, because the statement removes
/// it too. `name` is normalized.
pub(super) fn dependents_outside_removal(
    resolver: &Resolver,
    connection: &Connection,
    namespace: NamespaceRef,
    name: &str,
) -> Vec<Dependent> {
    if namespace.database_id != crate::MAIN_DB_ID {
        return Vec::new();
    }

    let removal_scope = connection.removal_scope();
    let removed = |namespace: NamespaceId, relation: &str| {
        removal_scope
            .as_ref()
            .is_some_and(|scope| scope.removes(namespace, relation))
    };
    let mut dependents = resolver.with_schema(namespace.database_id, |schema| {
        resolver
            .catalog
            .dialect
            .relation_dependents(schema, namespace.id, name)
    });
    dependents.retain(|dependent| match &dependent.object {
        DependentObject::View { namespace, name } => !removed(*namespace, name),
        DependentObject::ForeignKey {
            namespace, table, ..
        } => !removed(*namespace, table),
    });
    dependents.reverse();
    dependents
}

/// A dependent object as PostgreSQL describes it, such as
/// `view v depends on table t`.
pub(crate) fn describe_dependent(
    connection: &Connection,
    schema: &Schema,
    dependent: &Dependent,
) -> String {
    let (depends_on_namespace, depends_on) = &dependent.depends_on;
    let depends_on_kind = if schema.get_view(*depends_on_namespace, depends_on).is_some() {
        "view"
    } else if schema.is_materialized_view(*depends_on_namespace, depends_on) {
        "materialized view"
    } else {
        "table"
    };
    let dialect = connection.dialect();
    let depends_on =
        dialect.relation_name_in_messages(connection, schema, *depends_on_namespace, depends_on);
    match &dependent.object {
        DependentObject::View { namespace, name } => format!(
            "view {} depends on {depends_on_kind} {depends_on}",
            dialect.relation_name_in_messages(connection, schema, *namespace, name)
        ),
        DependentObject::ForeignKey {
            namespace,
            table,
            constraint,
        } => format!(
            "constraint {constraint} on table {} depends on {depends_on_kind} {depends_on}",
            dialect.relation_name_in_messages(connection, schema, *namespace, table)
        ),
    }
}

/// Writes, in front of each table that the body of a new view names without
/// a schema, the schema the name is found in now, so that the view keeps
/// reading that table when the search path changes. A name that no schema
/// has a table for is left as written.
pub(super) fn bind_table_names(select: &mut ast::Select, resolver: &Resolver) {
    for (qualifier, table) in referenced_tables(resolver.schema().ident_rules(), select) {
        if qualifier.is_some() {
            continue;
        }
        if let Some(schema_name) = schema_with_table(resolver, &table) {
            qualify_select_table_refs(
                resolver.schema().ident_rules(),
                select,
                &table,
                &schema_name,
            );
        }
    }
}

/// The name of the schema of the main database that a statement finds the
/// table or view `table` in when it names it without a schema.
fn schema_with_table(resolver: &Resolver, table: &str) -> Option<String> {
    let unqualified = ast::QualifiedName::single(ast::Name::exact(table.to_string()));
    let namespace = resolver.find_existing_table(&unqualified).ok()??;
    if namespace.database_id != crate::MAIN_DB_ID {
        return None;
    }
    resolver.with_schema(namespace.database_id, |schema| {
        let has_relation = schema.get_table(namespace.id, table).is_some()
            || schema.get_view(namespace.id, table).is_some();
        has_relation
            .then(|| schema.namespace_name(namespace.id).map(str::to_string))
            .flatten()
    })
}
