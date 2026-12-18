//! The VDBE bytecode code generator.
//!
//! This module is responsible for translating the SQL AST into a sequence of
//! instructions for the VDBE. The VDBE is a register-based virtual machine that
//! executes bytecode instructions. This code generator is responsible for taking
//! the SQL AST and generating the corresponding VDBE instructions. For example,
//! a SELECT statement will be translated into a sequence of instructions that
//! will read rows from the database and filter them according to a WHERE clause.

pub(crate) mod aggregation;
pub(crate) mod alter;
pub(crate) mod analyze;
pub(crate) mod bind;
pub(crate) mod catalog;
pub(crate) mod collate;
mod compound_select;
mod delete;
pub(crate) mod display;
pub(crate) mod emitter;
pub mod eqp;
pub(crate) mod expand;
pub(crate) mod expr;
pub(crate) mod expr_context;
mod expression_index;
mod fkeys;
mod foreign_key_check;
pub(crate) mod group_by;
pub(crate) mod index;
pub(crate) mod insert;
pub(crate) mod integrity_check;
pub(crate) mod main_loop;
pub(crate) mod optimizer;
mod order_by;
pub(crate) mod plan;
pub(crate) mod planner;
pub(crate) mod pragma;
mod recursive_cte;
mod result_column_types;
pub(crate) mod result_row;
pub(crate) mod roles;
mod rollback;
pub(crate) mod row_security;
pub(crate) mod schema;
pub(crate) mod select;
pub(crate) mod sequence;
mod stmt_journal;
mod stored_names;
mod subprogram;
mod subquery;
mod transaction;
pub(crate) mod trigger;
pub(crate) mod trigger_exec;
pub(crate) mod typing;
mod update;
mod upsert;
mod user_function;
mod vacuum;
mod values;
pub(crate) mod view;
mod window;

use crate::alloc::{DynBox, StatementAllocationSite, TursoBoxExt};
use crate::ast;
use crate::dialect::{CatalogCmd, CreateFunctionTrigger, DropFunctionTrigger};
use crate::namespace::NamespaceRef;
use crate::schema::Schema;
use crate::security::permission::{Action, Object, PermissionDenied};
use crate::storage::pager::Pager;
use crate::sync::Arc;
use crate::translate::emitter::emit_program;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{BindScope, WalkControl};
use crate::translate::stored_names::{bind_names_in_stored_expressions, StoredNames};
use crate::util::walk_stmt_expressions;
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts, QueryMode};
use crate::vdbe::Program;
use crate::{bail_parse_error, Connection, Result, SymbolTable};
use alter::translate_alter_table;
use analyze::translate_analyze;
use index::{translate_create_index, translate_drop_index, translate_optimize, translate_reindex};
use rollback::{translate_release, translate_rollback, translate_savepoint};
use schema::{translate_create_table, translate_create_virtual_table, translate_drop_table};
use tracing::{instrument, Level};
use transaction::{translate_tx_begin, translate_tx_commit};

#[instrument(skip_all, level = Level::DEBUG)]
#[turso_macros::trace_stack]
#[expect(clippy::too_many_arguments)]
pub fn translate(
    schema: &Schema,
    stmt: ast::Stmt,
    pager: Arc<Pager>,
    connection: Arc<Connection>,
    syms: &SymbolTable,
    query_mode: QueryMode,
    input: &str,
    origin: crate::statement::StatementOrigin,
) -> Result<Program> {
    tracing::trace!("querying {}", input);
    let change_cnt_on = matches!(
        stmt,
        ast::Stmt::Delete { .. } | ast::Stmt::Insert { .. } | ast::Stmt::Update { .. }
    );

    let qualifiers = connection.qualifiers(schema);
    let AnalyzedStatement {
        stmt,
        mut resolver,
        parameters,
        ids,
        next_cte,
    } = analyze_top_level(
        schema,
        &connection,
        &qualifiers,
        syms,
        stmt,
        query_mode,
        origin,
    )?;

    let capture_data_changes_info = if connection.is_mvcc_bootstrap_connection() {
        None
    } else {
        connection.get_capture_data_changes_info().clone()
    };
    let mut program =
        new_program_builder(&connection, StatementAllocationSite::ProgramBuilder, || {
            ProgramBuilder::new(
                query_mode,
                schema.ident_rules(),
                capture_data_changes_info,
                // The translation of each statement extends these options.
                // Room for 16 labels, because the list of labels of a simple
                // INSERT grew two times from room for 2. The builder drops the
                // list when it builds the program, so the program does not keep
                // this room.
                ProgramBuilderOpts::new(1, 32, 16),
            )
        })?;
    program.set_mvcc_enabled(connection.mvcc_enabled());
    program.flags.set_reads_stored_values(matches!(
        origin,
        crate::statement::StatementOrigin::InternalHelper
    ));
    program
        .flags
        .set_writes_stored_values(connection.writes_stored_values());

    program.table_reference_counter = ids;
    program.next_cte_id = next_cte;
    program.parameters = parameters;
    program.prologue();
    resolver
        .fork_shared
        .trigger_bodies
        .compile_for(&connection, &program);
    match stmt {
        Statement::Other { stmt, .. } if matches!(*stmt, ast::Stmt::Pragma { .. }) => {
            let ast::Stmt::Pragma { name, body } = *stmt else {
                unreachable!()
            };
            pragma::translate_pragma(
                &resolver,
                &name,
                body,
                pager,
                connection.clone(),
                &mut program,
            )?;
        }
        stmt => translate_statement(stmt, &mut resolver, &mut program, &connection, input)?,
    }

    // Everything is typed now, so each parameter has the type of its first use.
    resolver.typing.finish_statement(&mut program.parameters)?;

    let required_permissions = resolver.required_permissions.take();
    if !matches!(query_mode, QueryMode::Normal) {
        // EXPLAIN does not run the statement, so the statement cannot check
        // its privileges when it starts. As in PostgreSQL, a role may only
        // explain a statement that it may run.
        for relation in &required_permissions {
            roles::check_relation_permissions(&connection, relation)?;
        }
    }
    program.require_permissions(required_permissions);
    program.epilogue(schema);

    build_program(program, &connection, change_cnt_on, input)
}

/// Whether CREATE TABLE IF NOT EXISTS of `tbl_name`, a table that is not
/// temporary, does nothing because a relation already has the name. The
/// checks of a write statement come first, in the order of PostgreSQL, and
/// an error is the error of the first check that fails: a read-only
/// connection or transaction, the namespace, a read-only database, the
/// privileges of the current role, the name. The PostgreSQL frontend asks
/// this before it resolves the other names of the statement, because
/// PostgreSQL skips the statement before it resolves them.
pub(crate) fn create_table_if_not_exists_is_noop(
    connection: &Arc<Connection>,
    tbl_name: &ast::QualifiedName,
) -> Result<bool> {
    check_query_only(connection)?;
    check_tx_read_only(connection)?;
    let schema = connection.schema.read().clone();
    let syms = connection.syms.read();
    let qualifiers = connection.qualifiers(&schema);
    let origin = crate::statement::StatementOrigin::Root;
    let mut resolver = new_resolver(&schema, connection, &qualifiers, &syms, origin);
    let namespace = resolver.resolve_namespace_for_create(tbl_name)?;
    // A real CREATE TABLE gets this check in its Transaction instruction. The
    // skip starts no transaction, so it checks here.
    if connection.is_readonly(namespace.database_id) {
        return Err(crate::LimboError::ReadOnly);
    }
    if set_role_is_not_superuser(&mut resolver, connection) {
        roles::check_create_in_schema(&resolver, tbl_name)?;
    }
    let normalized_tbl_name =
        crate::util::normalize_ident(resolver.schema().ident_rules(), tbl_name.name.as_str());
    let if_not_exists = true;
    schema::table_name_is_taken(
        tbl_name,
        namespace,
        &normalized_tbl_name,
        if_not_exists,
        &resolver,
        connection,
    )
}

/// Fails as DROP TABLE or DROP VIEW fails when the current role may not act
/// as the owner of relation `name` of `namespace`. `object` names the
/// relation in the refusal. The PostgreSQL frontend asks this for each
/// relation of a DROP of several relations before any of them is dropped,
/// as PostgreSQL checks them while it resolves the names.
pub(crate) fn check_drop_privilege(
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
    object: Object,
) -> Result<()> {
    let schema = connection.schema.read().clone();
    let syms = connection.syms.read();
    let qualifiers = connection.qualifiers(&schema);
    let origin = crate::statement::StatementOrigin::Root;
    let mut resolver = new_resolver(&schema, connection, &qualifiers, &syms, origin);

    if !set_role_is_not_superuser(&mut resolver, connection)
        || roles::may_act_as_owner(&resolver, connection, Some(namespace), name)
    {
        return Ok(());
    }

    Err(crate::LimboError::PermissionDenied(Box::new(
        PermissionDenied::owner(Action::Drop, object),
    )))
}

/// Fails as TRUNCATE fails when the current role has no TRUNCATE privilege
/// on table `name` of `namespace`. The PostgreSQL frontend asks this for
/// each table of a TRUNCATE of several tables before any of them is
/// truncated.
pub(crate) fn check_truncate_privilege(
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
) -> Result<()> {
    let schema = connection.schema.read().clone();
    let syms = connection.syms.read();
    let qualifiers = connection.qualifiers(&schema);
    let origin = crate::statement::StatementOrigin::Root;
    let mut resolver = new_resolver(&schema, connection, &qualifiers, &syms, origin);
    set_role_is_not_superuser(&mut resolver, connection);

    roles::check_privilege(
        &resolver,
        connection,
        namespace,
        name,
        ast::Privilege::Truncate,
        || Object::Table(name.to_string()),
    )
}

#[cfg(feature = "test_helper")]
impl Connection {
    /// Inspect the output of binding without planning or emitting a program.
    /// The binder records parameter slots but does not yet infer their types.
    pub fn analyze_query(
        self: &Arc<Self>,
        stmt: ast::Stmt,
    ) -> Result<(Vec<Option<ast::DialectType>>, usize)> {
        self.maybe_update_schema();
        let schema = self.current_schema();
        let syms = self.syms.read();
        let qualifiers = self.qualifiers(&schema);
        let AnalyzedStatement {
            stmt,
            resolver,
            parameters,
            ..
        } = analyze_top_level(
            &schema,
            self,
            &qualifiers,
            &syms,
            stmt,
            QueryMode::Normal,
            crate::statement::StatementOrigin::Root,
        )?;
        let returning = |output: &subquery::BoundReturning, tables: &plan::TableReferences| {
            output
                .columns
                .iter()
                .map(|column| expr::expr_dialect_type(&column.expr, Some(tables), &resolver))
                .collect()
        };
        let columns = match stmt {
            Statement::Query(BoundStatement::Select(query)) => {
                plan::query_dialect_column_types(&query.plan, &resolver)?
                    .into_iter()
                    .collect()
            }
            Statement::Query(BoundStatement::Insert(insert)) => {
                returning(&insert.returning, &insert.table_references)
            }
            Statement::Query(BoundStatement::Update(update)) => update
                .returning
                .as_ref()
                .map(|(tables, output)| returning(output, tables))
                .unwrap_or_default(),
            Statement::Query(BoundStatement::Delete(delete)) => {
                returning(&delete.returning, &delete.tables)
            }
            Statement::Other { .. } => bail_parse_error!("expected a query"),
        };
        Ok((columns, parameters.count()))
    }
}

/// Compilation continues with the resolver and identifiers used during binding.
struct AnalyzedStatement<'a> {
    stmt: Statement,
    resolver: Resolver<'a>,
    parameters: crate::parameters::Parameters,
    ids: crate::vdbe::builder::TableRefIdCounter,
    next_cte: usize,
}

/// Nested programs inherit their resolver and counters from the caller.
fn analyze_top_level<'a>(
    schema: &'a Schema,
    connection: &'a Arc<Connection>,
    qualifiers: &'a crate::Qualifiers,
    syms: &'a SymbolTable,
    stmt: ast::Stmt,
    query_mode: QueryMode,
    origin: crate::statement::StatementOrigin,
) -> Result<AnalyzedStatement<'a>> {
    let mut resolver = new_resolver(schema, connection, qualifiers, syms, origin);

    let mut parameters = crate::parameters::Parameters::new();
    walk_stmt_expressions(&stmt, &mut |expr| {
        if let ast::Expr::Parameter(parameter) = expr {
            parameters.register_parameter(parameter)?;
        }
        Ok(WalkControl::Continue)
    })?;

    // PostgreSQL refuses DROP TABLE, TRUNCATE, DROP INDEX and ALTER TABLE in
    // a read-only transaction when the command starts, before it looks up
    // the relation, checks privileges or looks at what depends on it. Other
    // writes are refused after translation, so that their name errors come
    // first.
    let refuses_read_only_first = matches!(
        stmt,
        ast::Stmt::DropTable { .. }
            | ast::Stmt::Delete { truncate: true, .. }
            | ast::Stmt::DropIndex { .. }
            | ast::Stmt::AlterTable { .. }
    );

    if refuses_read_only_first && matches!(query_mode, QueryMode::Normal) {
        check_tx_read_only(connection)?;
    }

    if matches!(origin, crate::statement::StatementOrigin::Root) {
        check_privileges(&stmt, &mut resolver, connection)?;
    }

    let mut ids = crate::vdbe::builder::TableRefIdCounter::new();
    let mut next_cte = 0;
    let mut binder = bind::BindContext::new(schema.ident_rules(), &mut ids, &mut next_cte, false);
    let stmt = analyze_statement(
        Box::new(stmt),
        &resolver,
        &mut binder,
        connection,
        &BindScope::default(),
    )?;

    Ok(AnalyzedStatement {
        stmt,
        resolver,
        parameters,
        ids,
        next_cte,
    })
}

/// The resolver that compiles a statement of `origin` on `connection`.
fn new_resolver<'a>(
    schema: &'a Schema,
    connection: &'a Arc<Connection>,
    qualifiers: &'a crate::Qualifiers,
    syms: &'a SymbolTable,
    origin: crate::statement::StatementOrigin,
) -> Resolver<'a> {
    // Engine-generated statements, helpers and reads of the engine's own
    // metadata, are always SQLite text and must resolve functions with
    // SQLite semantics regardless of the database's dialect — the same
    // invariant as unmarked schema rows. They look names up in every
    // database, like SQLite does, whatever the connection's search path
    // says.
    let is_engine_statement = origin.is_engine();
    let search_path = if is_engine_statement {
        None
    } else {
        connection.search_path()
    };
    // Only a statement of the connection's user is limited by row-level
    // security. The engine's own statements read every row.
    let row_security_role = if matches!(origin, crate::statement::StatementOrigin::Root) {
        connection.current_role()
    } else {
        crate::security::roles::RoleId::SUPERUSER
    };
    let mut resolver = Resolver::new(
        schema,
        connection.database_schemas(),
        &connection.temp.database,
        connection.attached_databases(),
        qualifiers,
        syms,
        connection.experimental_custom_types_enabled(),
        connection.get_dqs_dml().into(),
        if is_engine_statement {
            connection.dialect().get_internal_dialect()
        } else {
            connection.dialect()
        },
        search_path.as_deref(),
        row_security_role,
        origin,
    );
    // As in PostgreSQL, a role that is not a superuser looks names up only
    // in the namespaces it has USAGE on. The engine's statements look names
    // up in every namespace.
    if matches!(origin, crate::statement::StatementOrigin::Root)
        && !resolver
            .catalog
            .dialect
            .role_is_superuser(schema, connection.current_role())
    {
        resolver.require_usage_for(connection.current_role());
    }
    resolver.automatic_index = connection.automatic_index();
    resolver.defer_foreign_keys = connection.defer_foreign_keys();
    #[cfg(feature = "simulator")]
    resolver.set_subquery_unnesting_mode(connection.subquery_unnesting_mode());
    resolver
}

/// Checks that the current role may run `stmt`, a statement of the
/// connection's user. A superuser may run every statement.
fn check_privileges(
    stmt: &ast::Stmt,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    if !set_role_is_not_superuser(resolver, connection) {
        return Ok(());
    }
    roles::check_statement_privileges(stmt, resolver, connection)
}

/// Records in `resolver` whether the current role is not a superuser, which
/// its privilege checks read. Returns that value. Only a role that is not a
/// superuser needs privileges, so only then does the resolver start to record
/// the privileges that the statement needs.
fn set_role_is_not_superuser(resolver: &mut Resolver, connection: &Arc<Connection>) -> bool {
    let is_superuser = resolver
        .catalog
        .dialect
        .role_is_superuser(resolver.schema(), connection.current_role());
    resolver.role_is_not_superuser = !is_superuser;
    if !is_superuser {
        resolver.required_permissions.start_recording();
    }
    !is_superuser
}

/// Makes a program builder with `new`, in memory from the statement allocator
/// of the database. The allocation is at `site`. Rust makes the builder on the
/// stack and then copies it into the box. This function is not inlined, so
/// that the builder is in the stack frame of this function, and not in the
/// frame of its caller.
#[inline(never)]
pub(crate) fn new_program_builder(
    connection: &Connection,
    site: StatementAllocationSite,
    new: impl FnOnce() -> ProgramBuilder,
) -> Result<DynBox<ProgramBuilder>> {
    let builder = new();
    let alloc = connection.db.allocators.statement.clone();
    #[cfg(feature = "allocation_metric")]
    let _site_guard = crate::alloc::enter_allocation_site(site);
    #[cfg(not(feature = "allocation_metric"))]
    let _ = site;
    Ok(DynBox::try_new_in(builder, alloc)?)
}

/// Builds the program of a builder in memory from the statement allocator.
/// [ProgramBuilder::build] takes the builder as a value, so the builder leaves
/// its box here. This function is not inlined, so that the builder is in the
/// stack frame of this function, and not in the frame of its caller. The
/// compilation of nested triggers recurses one time for each level, so the
/// builder must not be in the frame of the code that recurses.
#[inline(never)]
pub(crate) fn build_program(
    builder: DynBox<ProgramBuilder>,
    connection: &Arc<Connection>,
    change_cnt_on: bool,
    input: &str,
) -> Result<Program> {
    TursoBoxExt::into_inner(builder).build(connection, change_cnt_on, input)
}

// TODO: for now leaving the return value as a Program. But ideally to support nested parsing of arbitraty
// statements, we would have to return a program builder instead
/// Translate SQL statement into bytecode program.
///
/// A trigger body and a foreign key action are nested programs. Their
/// compilation recurses through this function one time for each level of nested
/// triggers or foreign key actions, up to the trigger depth limit, and each level
/// uses stack. Thus, the functions on this recursive path keep their large values
/// in a [Box], or in functions that are not inlined. The statement is in a [Box]
/// for the same reason.
///
/// `root` is the scope that the statement starts from.
#[turso_macros::trace_stack(detail = stmt_kind(&stmt))]
fn translate_inner(
    stmt: Box<ast::Stmt>,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
    root: &BindScope,
) -> Result<()> {
    // Subqueries are numbered per program, and a trigger body or foreign-key
    // action is compiled into a program of its own with the resolver of the
    // statement that fires it. So the same number can name a subquery of
    // each, and the statement's row-value and IN subqueries are set aside while
    // another statement is compiled. Only such a subprogram has a caller. The
    // resolver of each other statement is new and has nothing to set aside.
    let callers_subqueries = program
        .flags
        .is_subprogram()
        .then(|| std::mem::take(&mut resolver.subqueries));
    // A trigger body that the statement fires is a program one level deeper.
    // The closure borrows the resolver, so the call goes through a clone of
    // the state that the resolver shares with its forks.
    let shared = std::rc::Rc::clone(&resolver.fork_shared);
    let result = shared.trigger_bodies.with_program_depth(
        program.subprogram_depth(),
        #[inline(always)]
        || {
            analyze_statement(stmt, resolver, &mut program.binding(), connection, root)
                .and_then(|stmt| translate_statement(stmt, resolver, program, connection, input))
        },
    );
    if let Some(subqueries) = callers_subqueries {
        resolver.subqueries = subqueries;
    }
    result
}

/// Only queries and DML have a separate binding pass. Utility statements
/// keep their existing translation path.
enum Statement {
    Query(BoundStatement),
    Other {
        stmt: Box<ast::Stmt>,
        stored_names: StoredNames,
        is_write: bool,
    },
}

#[inline(never)]
fn analyze_statement(
    mut stmt: Box<ast::Stmt>,
    resolver: &Resolver,
    binder: &mut bind::BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
) -> Result<Statement> {
    let is_write = matches!(
        *stmt,
        ast::Stmt::AlterTable { .. }
            | ast::Stmt::AlterType { .. }
            | ast::Stmt::Analyze { .. }
            | ast::Stmt::CreateIndex { .. }
            | ast::Stmt::CreateTable { .. }
            | ast::Stmt::CreateTrigger { .. }
            | ast::Stmt::CreateView { .. }
            | ast::Stmt::CreateMaterializedView { .. }
            | ast::Stmt::CreateVirtualTable(..)
            | ast::Stmt::CreateType { .. }
            | ast::Stmt::CreateDomain { .. }
            | ast::Stmt::CreateRole { .. }
            | ast::Stmt::DropRole { .. }
            | ast::Stmt::Grant(_)
            | ast::Stmt::CreateFunction { .. }
            | ast::Stmt::DropFunction { .. }
            | ast::Stmt::CreateFunctionTrigger { .. }
            | ast::Stmt::DropFunctionTrigger { .. }
            | ast::Stmt::Delete { .. }
            | ast::Stmt::DropIndex { .. }
            | ast::Stmt::DropTable { .. }
            | ast::Stmt::DropTrigger { .. }
            | ast::Stmt::DropType { .. }
            | ast::Stmt::DropDomain { .. }
            | ast::Stmt::DropView { .. }
            | ast::Stmt::Optimize { .. }
            | ast::Stmt::Update { .. }
            | ast::Stmt::Insert { .. }
            | ast::Stmt::CreateSequence { .. }
            | ast::Stmt::DropSequence { .. }
            | ast::Stmt::AlterSequenceOwnedBy { .. }
            | ast::Stmt::CreateSchema { .. }
            | ast::Stmt::DropSchema { .. }
            | ast::Stmt::CreatePolicy(_)
            | ast::Stmt::DropPolicy { .. }
    );
    let is_vacuum = matches!(*stmt, ast::Stmt::Vacuum { .. });

    if is_vacuum && connection.get_query_only() {
        bail_parse_error!("Cannot execute VACUUM in query_only mode")
    }

    if is_write {
        check_query_only(connection)?;
    }

    if matches!(
        *stmt,
        ast::Stmt::Select(_)
            | ast::Stmt::Insert { .. }
            | ast::Stmt::Update(_)
            | ast::Stmt::Delete { .. }
    ) {
        return bind_statement(stmt, resolver, binder, connection, root).map(Statement::Query);
    }
    let stored_names = bind_names_in_stored_expressions(&mut stmt, resolver)?;
    if resolver.catalog.dialect.binds_names_at_create() {
        if let ast::Stmt::CreateView { select, .. } = &mut *stmt {
            view::bind_table_names(select, resolver);
        }
    }

    Ok(Statement::Other {
        stmt,
        stored_names,
        is_write,
    })
}

#[inline(always)]
fn translate_statement(
    stmt: Statement,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
) -> Result<()> {
    let is_select = matches!(stmt, Statement::Query(BoundStatement::Select(_)));
    let is_dml = matches!(stmt, Statement::Query(_)) && !is_select;
    let is_write = is_dml || matches!(stmt, Statement::Other { is_write: true, .. });
    let count_changes_column = if connection.get_count_changes()
        && !connection.is_nested_stmt()
        && !program.flags.is_subprogram()
    {
        match &stmt {
            Statement::Query(BoundStatement::Insert(_)) => Some("rows inserted"),
            Statement::Query(BoundStatement::Update(_)) => Some("rows updated"),
            Statement::Query(BoundStatement::Delete(_)) => Some("rows deleted"),
            _ => None,
        }
    } else {
        None
    };
    match stmt {
        Statement::Query(bound) => compile_statement(bound, resolver, program, connection)?,
        Statement::Other {
            stmt, stored_names, ..
        } => translate_other_statement(stmt, resolver, program, connection, input, stored_names)?,
    }

    if is_write {
        if is_dml {
            // DML translators register their actual write database. Keep a
            // main read transaction to coordinate connection-level autocommit,
            // without upgrading an unrelated main snapshot for attached-only
            // writes.
            program.begin_read_operation()?;
        } else {
            program.begin_write_operation()?;
        }
    }

    // Indicate read operations so that in the epilogue we can emit the correct type of transaction
    if is_select && !program.table_references.is_empty() {
        program.begin_read_operation()?;
    }

    // A statement with RETURNING already produces rows, so it never also returns
    // a count row (same as SQLite).
    if let Some(column_name) = count_changes_column {
        if program.result_columns.is_empty() {
            let reg = program.alloc_register();
            program.emit_insn(crate::vdbe::insn::Insn::ChangeCount { dest: reg });
            program.emit_result_row(reg, 1);
            program.add_pragma_result_column(column_name.to_string());
        }
    }

    match plan::result_value_types(&program.result_columns) {
        // Typed result columns leave in their type's stored form, and the frontend converts them
        // for the client. Core does not decode their arrays.
        Some(types) => {
            program.result_column_types =
                Some(result_column_types::typed_result_column_types(&types));
        }
        None => {
            resolver
                .typing
                .assert_no_untyped_result_columns(&program.result_columns);
            if !program.flags.reads_stored_values() {
                // Only a compound SELECT has branches.
                program.result_array_decode = if program.result_column_branches.is_empty() {
                    result_row::array_decode_for_results(
                        &[program.result_columns.as_slice()],
                        &program.table_references,
                        resolver,
                    )
                } else {
                    let branches: Vec<&[plan::ResultSetColumn]> = program
                        .result_column_branches
                        .iter()
                        .map(Vec::as_slice)
                        .collect();
                    result_row::array_decode_for_results(
                        &branches,
                        &program.table_references,
                        resolver,
                    )
                };
            }
            if connection.experimental_custom_types_enabled() {
                program.result_column_types = Some(result_column_types::result_column_types(
                    &program.result_columns,
                    &program.table_references,
                    resolver,
                ));
            }
        }
    }

    // After translation so that name resolution errors come first, as in
    // PostgreSQL, which rejects read-only violations when the command starts
    // executing.
    if is_write && matches!(program.get_query_mode(), QueryMode::Normal) {
        check_tx_read_only(connection)?;
    }

    Ok(())
}

/// Refuses a write statement on a connection in query_only mode.
fn check_query_only(connection: &Connection) -> Result<()> {
    if connection.get_query_only() {
        bail_parse_error!("Cannot execute write statement in query_only mode")
    }
    Ok(())
}

/// Refuses a write statement in a read-only transaction.
fn check_tx_read_only(connection: &Connection) -> Result<()> {
    if connection.is_tx_read_only() {
        return Err(crate::LimboError::ReadOnly);
    }
    Ok(())
}

/// Each variant owns all clauses of one statement. Keep large values off the
/// stack because a trigger can recursively compile another statement.
enum BoundStatement {
    Select(Box<select::BoundQuery>),
    Insert(Box<insert::BoundInsert>),
    Update(Box<update::BoundUpdate>),
    Delete(Box<delete::BoundDelete>),
}

#[inline(never)]
fn bind_statement(
    stmt: Box<ast::Stmt>,
    resolver: &Resolver,
    binder: &mut bind::BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
) -> Result<BoundStatement> {
    Ok(match *stmt {
        ast::Stmt::Select(select) => BoundStatement::Select(Box::new(select::bind_query(
            select,
            resolver,
            binder,
            plan::QueryDestination::ResultRows,
            connection,
            root,
            false,
        )?)),
        ast::Stmt::Insert {
            with,
            or_conflict,
            tbl_name,
            columns,
            body,
            returning,
            overriding_system_value,
            default_columns,
        } => BoundStatement::Insert(Box::new(insert::bind_insert_statement(
            resolver,
            or_conflict,
            tbl_name,
            columns,
            default_columns,
            body,
            returning,
            with,
            overriding_system_value,
            binder,
            connection,
            root,
        )?)),
        ast::Stmt::Update(update) => {
            if update.where_clause.is_none() && connection.get_dml_require_where() {
                bail_parse_error!("UPDATE without a WHERE clause is not allowed when require_where (or i_am_a_dummy) is enabled");
            }
            BoundStatement::Update(Box::new(update::bind_update(
                binder, resolver, update, connection, false, root,
            )?))
        }
        ast::Stmt::Delete {
            tbl_name,
            where_clause,
            returning,
            indexed,
            with,
            truncate,
        } => {
            if where_clause.is_none() && connection.get_dml_require_where() {
                bail_parse_error!("DELETE without a WHERE clause is not allowed when require_where (or i_am_a_dummy) is enabled");
            }
            BoundStatement::Delete(Box::new(delete::bind_delete(
                &tbl_name,
                resolver,
                where_clause,
                returning,
                indexed,
                with,
                truncate,
                binder,
                connection,
                root,
            )?))
        }
        _ => unreachable!("only SELECT and DML have a bound statement"),
    })
}

#[inline(never)]
fn compile_statement(
    stmt: BoundStatement,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    match stmt {
        BoundStatement::Select(query) => {
            select::compile_query(*query, resolver, program, connection)?;
            Ok(())
        }
        BoundStatement::Insert(insert) => {
            insert::compile_insert(*insert, resolver, program, connection)
        }
        BoundStatement::Update(update) => {
            let plan = update::plan_update(*update, resolver, program, connection)?;
            emit_program(connection, resolver, program, plan)
        }
        BoundStatement::Delete(delete) => {
            let plan = delete::plan_delete(*delete, resolver, program, connection)?;
            emit_program(connection, resolver, program, plan)
        }
    }
}

/// Translates the statements that are not a DELETE, an INSERT, an UPDATE or
/// a SELECT, for [translate_statement]. This function is not inlined, so that
/// the values of these statements are not in the stack frame of
/// [translate_statement].
#[inline(never)]
fn translate_other_statement(
    stmt: Box<ast::Stmt>,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
    stored_names: StoredNames,
) -> Result<()> {
    match *stmt {
        ast::Stmt::AlterTable(alter) => {
            translate_alter_table(alter, resolver, program, connection, input)?;
        }
        ast::Stmt::AlterType { type_name, body } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types are not supported in SQLite mode");
            }
            schema::translate_alter_type(&type_name, &body, resolver, connection, program)?
        }
        ast::Stmt::Analyze { name } => translate_analyze(name, resolver, program)?,
        ast::Stmt::Attach { expr, db_name, key } => {
            crate::attach::translate_attach(
                &expr,
                resolver,
                &db_name,
                &key,
                program,
                connection.clone(),
            )?;
        }
        ast::Stmt::Begin {
            typ,
            name,
            access_mode,
        } => translate_tx_begin(typ, name, access_mode, resolver, program)?,
        ast::Stmt::Commit { name } => {
            translate_tx_commit(name, resolver.schema(), resolver, program)?
        }
        ast::Stmt::CreateIndex { .. } => {
            translate_create_index(program, connection, resolver, *stmt)?;
        }
        ast::Stmt::CreateTable {
            temporary,
            if_not_exists,
            tbl_name,
            body,
        } => translate_create_table(
            tbl_name,
            resolver,
            temporary,
            if_not_exists,
            body,
            program,
            connection,
            input,
            stored_names,
        )?,
        ast::Stmt::CreateTrigger {
            temporary,
            if_not_exists,
            trigger_name,
            time,
            event,
            tbl_name,
            for_each_row,
            when_clause,
            commands,
        } => trigger::translate_create_trigger(
            trigger_name,
            resolver,
            temporary,
            if_not_exists,
            time,
            &event,
            tbl_name,
            for_each_row,
            connection,
            program,
            &commands,
            when_clause.as_deref(),
        )?,
        ast::Stmt::CreateView {
            view_name,
            select,
            columns,
            if_not_exists,
            temporary,
        } => view::translate_create_view(
            &view_name,
            resolver,
            &select,
            &columns,
            temporary,
            if_not_exists,
            connection,
            program,
        )?,
        ast::Stmt::CreateMaterializedView {
            view_name,
            select,
            columns,
            if_not_exists,
        } => view::translate_create_materialized_view(
            &view_name,
            resolver,
            &select,
            &columns,
            if_not_exists,
            connection.clone(),
            program,
        )?,
        ast::Stmt::CreateVirtualTable(vtab) => {
            translate_create_virtual_table(vtab, resolver, program, connection)?
        }
        ast::Stmt::Detach { name } => {
            crate::attach::translate_detach(&name, resolver, program, connection.clone())?
        }
        ast::Stmt::DropIndex {
            if_exists,
            idx_name,
        } => translate_drop_index(&idx_name, resolver, if_exists, connection, program)?,
        ast::Stmt::DropTable {
            if_exists,
            tbl_name,
        } => translate_drop_table(tbl_name, resolver, if_exists, program, connection)?,
        ast::Stmt::DropTrigger {
            if_exists,
            trigger_name,
        } => trigger::translate_drop_trigger(
            resolver,
            &trigger_name,
            if_exists,
            connection,
            program,
        )?,
        ast::Stmt::DropView {
            if_exists,
            view_name,
        } => view::translate_drop_view(resolver, &view_name, if_exists, connection, program)?,
        ast::Stmt::CreateRole { role_name, options } => {
            roles::translate_create_role(role_name, options, resolver, program, connection)?
        }
        ast::Stmt::DropRole { if_exists, roles } => {
            roles::translate_drop_role(if_exists, roles, resolver, program, connection)?
        }
        ast::Stmt::Grant(grant) => roles::translate_grant(&grant, resolver, program, connection)?,
        ast::Stmt::CreateFunction {
            or_replace,
            name,
            argument_count,
            inlined_expression,
            types,
            sql,
        } => user_function::translate_create_function(
            or_replace,
            &name,
            argument_count,
            inlined_expression.as_deref(),
            types.as_ref(),
            &sql,
            resolver,
            program,
            connection,
        )?,
        ast::Stmt::DropFunction {
            if_exists,
            functions,
        } => user_function::translate_drop_function(
            if_exists, &functions, resolver, program, connection,
        )?,
        ast::Stmt::CreateFunctionTrigger {
            trigger_name,
            time,
            event,
            tbl_name,
            function,
            arguments,
        } => {
            let cmd = CatalogCmd::CreateFunctionTrigger(CreateFunctionTrigger {
                name: &trigger_name,
                time,
                event: &event,
                table: &tbl_name,
                function: &function,
                arguments: &arguments,
            });
            user_function::translate_function_cmd(&cmd, resolver, program, connection)?
        }
        ast::Stmt::DropFunctionTrigger {
            trigger_name,
            tbl_name,
        } => {
            let cmd = CatalogCmd::DropFunctionTrigger(DropFunctionTrigger {
                name: &trigger_name,
                table: &tbl_name,
            });
            user_function::translate_function_cmd(&cmd, resolver, program, connection)?
        }
        ast::Stmt::CreateType {
            if_not_exists,
            type_name,
            body,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types are not supported in SQLite mode");
            }
            schema::translate_create_type(
                &type_name,
                &body,
                if_not_exists,
                resolver,
                connection,
                program,
            )?
        }
        ast::Stmt::CreateDomain {
            if_not_exists,
            domain_name,
            base_type,
            default,
            not_null,
            constraints,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types are not supported in SQLite mode");
            }
            schema::translate_create_domain(
                &domain_name,
                &base_type,
                not_null,
                &constraints,
                default,
                if_not_exists,
                resolver,
                connection,
                program,
            )?
        }
        ast::Stmt::DropType {
            if_exists,
            type_name,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types are not supported in SQLite mode");
            }
            schema::translate_drop_type(
                &type_name, if_exists, false, resolver, connection, program,
            )?
        }
        ast::Stmt::DropDomain {
            if_exists,
            domain_name,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types are not supported in SQLite mode");
            }
            schema::translate_drop_type(
                &domain_name,
                if_exists,
                true,
                resolver,
                connection,
                program,
            )?
        }
        ast::Stmt::Pragma { .. } => {
            bail_parse_error!("PRAGMA statement cannot be evaluated in a nested context")
        }
        ast::Stmt::Reindex { name } => translate_reindex(name, resolver, program, connection)?,
        ast::Stmt::Optimize { idx_name } => {
            translate_optimize(idx_name, resolver, program, connection)?
        }
        ast::Stmt::Release { name } => translate_release(program, name)?,
        ast::Stmt::Rollback {
            tx_name,
            savepoint_name,
        } => translate_rollback(program, tx_name, savepoint_name)?,
        ast::Stmt::Savepoint { name } => translate_savepoint(program, name)?,
        ast::Stmt::Vacuum { name, into } => vacuum::translate_vacuum(
            program,
            resolver,
            name.as_ref(),
            into.as_deref(),
            connection.clone(),
        )?,
        ast::Stmt::CreateSequence {
            if_not_exists,
            seq_name,
            start,
            increment,
            min_value,
            max_value,
            cycle,
            data_type,
        } => {
            sequence::translate_create_sequence(
                &seq_name,
                if_not_exists,
                &start,
                &increment,
                &min_value,
                &max_value,
                cycle,
                data_type.as_ref(),
                resolver,
                connection,
                program,
            )?;
        }
        ast::Stmt::DropSequence {
            if_exists,
            seq_name,
        } => {
            sequence::translate_drop_sequence(&seq_name, if_exists, resolver, connection, program)?;
        }
        ast::Stmt::AlterSequenceOwnedBy { seq_name, owner } => {
            sequence::translate_alter_sequence_owned_by(
                &seq_name,
                owner.as_ref(),
                resolver,
                connection,
                program,
            )?;
        }
        ast::Stmt::CreateSchema { name } => {
            schema::translate_create_schema(&name, resolver, connection, program)?;
        }
        ast::Stmt::DropSchema { name } => {
            schema::translate_drop_schema(&name, resolver, connection, program)?;
        }
        ast::Stmt::CreatePolicy(policy) => {
            row_security::translate_create_policy(&policy, resolver, program, connection)?;
        }
        ast::Stmt::DropPolicy {
            if_exists,
            policy_name,
            tbl_name,
        } => {
            row_security::translate_drop_policy(
                &policy_name,
                &tbl_name,
                if_exists,
                resolver,
                program,
                connection,
            )?;
        }
        ast::Stmt::Delete { .. }
        | ast::Stmt::Insert { .. }
        | ast::Stmt::Update(_)
        | ast::Stmt::Select(_) => {
            unreachable!("translate_statement translates DELETE, INSERT, UPDATE and SELECT")
        }
    };
    Ok(())
}

fn stmt_kind(stmt: &ast::Stmt) -> &'static str {
    match stmt {
        ast::Stmt::AlterTable(_) => "alter_table",
        ast::Stmt::AlterType { .. } => "alter_type",
        ast::Stmt::Analyze { .. } => "analyze",
        ast::Stmt::Attach { .. } => "attach",
        ast::Stmt::Begin { .. } => "begin",
        ast::Stmt::Commit { .. } => "commit",
        ast::Stmt::CreateIndex { .. } => "create_index",
        ast::Stmt::CreateTable { .. } => "create_table",
        ast::Stmt::CreateTrigger { .. } => "create_trigger",
        ast::Stmt::CreateView { .. } => "create_view",
        ast::Stmt::CreateMaterializedView { .. } => "create_materialized_view",
        ast::Stmt::CreateVirtualTable(_) => "create_virtual_table",
        ast::Stmt::CreateType { .. } => "create_type",
        ast::Stmt::CreateDomain { .. } => "create_domain",
        ast::Stmt::CreateRole { .. } => "create_role",
        ast::Stmt::DropRole { .. } => "drop_role",
        ast::Stmt::Grant(_) => "grant",
        ast::Stmt::CreateFunction { .. } => "create_function",
        ast::Stmt::DropFunction { .. } => "drop_function",
        ast::Stmt::CreateFunctionTrigger { .. } => "create_function_trigger",
        ast::Stmt::DropFunctionTrigger { .. } => "drop_function_trigger",
        ast::Stmt::Delete { .. } => "delete",
        ast::Stmt::Detach { .. } => "detach",
        ast::Stmt::DropIndex { .. } => "drop_index",
        ast::Stmt::DropTable { .. } => "drop_table",
        ast::Stmt::DropType { .. } => "drop_type",
        ast::Stmt::DropDomain { .. } => "drop_domain",
        ast::Stmt::DropTrigger { .. } => "drop_trigger",
        ast::Stmt::DropView { .. } => "drop_view",
        ast::Stmt::Insert { .. } => "insert",
        ast::Stmt::Pragma { .. } => "pragma",
        ast::Stmt::Reindex { .. } => "reindex",
        ast::Stmt::Release { .. } => "release",
        ast::Stmt::Rollback { .. } => "rollback",
        ast::Stmt::Savepoint { .. } => "savepoint",
        ast::Stmt::Select { .. } => "select",
        ast::Stmt::Update(_) => "update",
        ast::Stmt::Vacuum { .. } => "vacuum",
        ast::Stmt::Optimize { .. } => "optimize",
        ast::Stmt::CreateSequence { .. } => "create_sequence",
        ast::Stmt::DropSequence { .. } => "drop_sequence",
        ast::Stmt::AlterSequenceOwnedBy { .. } => "alter_sequence_owned_by",
        ast::Stmt::CreateSchema { .. } => "create_schema",
        ast::Stmt::DropSchema { .. } => "drop_schema",
        ast::Stmt::CreatePolicy(_) => "create_policy",
        ast::Stmt::DropPolicy { .. } => "drop_policy",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alloc::TryClone;
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::io::MemoryIO;
    use crate::namespace::NamespaceId;
    use crate::schema::{
        BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Table, Type,
        SQLITE_SEQUENCE_TABLE_NAME,
    };
    use crate::security::roles::SessionRole;
    use crate::ConnectOpts;
    use crate::Database;

    #[test]
    fn bind_nested_select_before_planning() {
        let (db, conn) = open_database();
        let schema = db.schema.lock().clone();
        let qualifiers = conn.qualifiers(&schema);
        let syms = SymbolTable::new();
        let resolver = new_resolver(
            &schema,
            &conn,
            &qualifiers,
            &syms,
            crate::statement::StatementOrigin::Root,
        );
        let select = |expr| ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(Box::new(expr), None)],
                    from: None,
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![],
                },
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        };
        let query = select(ast::Expr::Subquery(Box::new(select(text("x")))));
        let mut ids = crate::vdbe::builder::TableRefIdCounter::new();
        let mut next_cte = 0;
        let mut binder =
            bind::BindContext::new(schema.ident_rules(), &mut ids, &mut next_cte, false);
        let mut bound = select::bind_select(
            query,
            &resolver,
            &mut binder,
            &[],
            &BindScope::default(),
            plan::QueryDestination::ResultRows,
            &conn,
        )
        .unwrap();

        let plan::Plan::Select(outer) = &bound else {
            unreachable!()
        };
        assert!(outer.bound_clauses.is_some());
        let plan::SubqueryState::Unevaluated { plan: Some(inner) } =
            &outer.non_from_clause_subqueries[0].state
        else {
            unreachable!()
        };
        assert!(matches!(inner.as_ref(), plan::Plan::Select(arm) if arm.bound_clauses.is_some()));
        let mut program = ProgramBuilder::new(
            QueryMode::Normal,
            schema.ident_rules(),
            None,
            ProgramBuilderOpts::new(0, 0, 0),
        );
        let first_register = program.peek_next_register();
        subquery::plan_bound_query(&mut program, &mut bound, &resolver).unwrap();
        let plan::Plan::Select(outer) = &bound else {
            unreachable!()
        };
        assert!(outer.bound_clauses.is_none());
        assert!(
            matches!(outer.result_columns[0].expr, ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::RowValue { result_reg_start, .. }, ..
        } if result_reg_start == first_register)
        );
    }

    #[test]
    fn bind_writes_without_a_program() {
        let (db, conn) = open_database();
        let mut schema = db.schema.lock().as_ref().try_clone().unwrap();
        schema
            .add_btree_table(NamespaceId::ROOT, Arc::new(autoincrement_table_t()))
            .unwrap();
        let qualifiers = conn.qualifiers(&schema);
        let syms = SymbolTable::new();
        let resolver = new_resolver(
            &schema,
            &conn,
            &qualifiers,
            &syms,
            crate::statement::StatementOrigin::Root,
        );
        let mut ids = crate::vdbe::builder::TableRefIdCounter::new();
        let mut next_cte = 0;
        let mut binder =
            bind::BindContext::new(schema.ident_rules(), &mut ids, &mut next_cte, false);
        let mut bind = |stmt| {
            bind_statement(
                Box::new(stmt),
                &resolver,
                &mut binder,
                &conn,
                &BindScope::default(),
            )
        };
        let name = |s: &str| ast::Name::exact(s.to_string());
        let table = || ast::QualifiedName::single(name("t"));
        let column = |s| Box::new(ast::Expr::Id(name(s)));
        let returning = |s| vec![ast::ResultColumn::Expr(column(s), None)];
        // The backing sqlite_sequence table is absent. Only compilation needs it.
        let mut insert = insert_into_t();
        let ast::Stmt::Insert {
            returning: result, ..
        } = &mut insert
        else {
            unreachable!()
        };
        *result = returning("v");
        assert!(matches!(
            bind(insert.clone()),
            Ok(BoundStatement::Insert(_))
        ));
        let ast::Stmt::Insert { columns, .. } = &mut insert else {
            unreachable!()
        };
        columns[0] = name("missing");
        assert!(bind(insert)
            .err()
            .unwrap()
            .to_string()
            .contains("no column named missing"));
        let update = |target| {
            ast::Stmt::Update(ast::Update {
                with: None,
                or_conflict: None,
                tbl_name: table(),
                indexed: None,
                sets: vec![ast::Set {
                    col_names: vec![name(target)],
                    expr: column("v"),
                }],
                from: None,
                where_clause: Some(column("id")),
                returning: returning("v"),
            })
        };
        assert!(matches!(bind(update("v")), Ok(BoundStatement::Update(_))));
        assert!(bind(update("missing")).is_err());
        let delete = |result| ast::Stmt::Delete {
            with: None,
            tbl_name: table(),
            indexed: None,
            where_clause: Some(column("id")),
            returning: returning(result),
            truncate: false,
        };
        assert!(matches!(bind(delete("v")), Ok(BoundStatement::Delete(_))));
        assert!(bind(delete("missing")).is_err());
    }

    #[test]
    fn view_expansion_restores_context_after_errors() {
        let mut ids = crate::vdbe::builder::TableRefIdCounter::new();
        let mut next_cte = 0;
        let mut binder = bind::BindContext::new(
            crate::schema::ident::SqliteIdentRules::get(),
            &mut ids,
            &mut next_cte,
            false,
        );
        let result = binder.with_view_expansion(0, "v", |binder| {
            // The same view name in another schema is not a circular reference.
            binder.with_view_expansion(1, "v", |_| Ok(()))?;

            // An indirect circular reference must unwind both expansion scopes.
            binder.with_view_expansion(0, "nested", |binder| {
                binder.with_view_expansion(0, "v", |_| -> crate::Result<()> {
                    panic!("a circular view must not be expanded")
                })?;
                Ok(())
            })?;
            Ok(())
        });
        assert!(
            matches!(result, Err(crate::LimboError::ParseError(ref message))
            if message == "view v is circularly defined")
        );

        // Both names can be expanded again after the failed expansion.
        binder
            .with_view_expansion(0, "v", |binder| {
                binder.with_view_expansion(0, "nested", |_| Ok(()))
            })
            .unwrap();
    }

    /// Verify that REGEXP produces the correct error when no regexp function is registered.
    #[test]
    fn test_regexp_no_function_registered() {
        let (db, conn) = open_database();
        let schema = db.schema.lock().clone();
        let pager = conn.pager.load().clone();

        // Use an empty SymbolTable so regexp() is not available.
        let empty_syms = SymbolTable::new();
        // SELECT 'x' REGEXP 'y'
        let regexp = ast::Expr::Like {
            lhs: Box::new(text("x")),
            not: false,
            op: ast::LikeOperator::Regexp,
            rhs: Box::new(text("y")),
            escape: None,
        };
        let stmt = ast::Stmt::Select(ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(Box::new(regexp), None)],
                    from: None,
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![],
                },
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        });
        let result = translate(
            &schema,
            stmt,
            pager,
            conn,
            &empty_syms,
            QueryMode::Normal,
            "",
            crate::statement::StatementOrigin::Root,
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("no such function: regexp"),
            "expected 'no such function: regexp', got: {err}"
        );
    }

    #[test]
    fn test_insert_autoincrement_with_malformed_sqlite_sequence_is_corrupt() {
        let (db, conn) = open_database();
        let mut schema = db.schema.lock().as_ref().try_clone().unwrap();
        schema
            .add_btree_table(NamespaceId::ROOT, Arc::new(autoincrement_table_t()))
            .unwrap();
        // CREATE TABLE sqlite_sequence(name)
        let malformed_seq = BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            3,
            SQLITE_SEQUENCE_TABLE_NAME.to_string(),
            crate::alloc::vec![],
            crate::alloc::vec![Column::new(
                "name".to_string(),
                String::new(),
                None,
                None,
                Type::Null,
                None,
                ColDef::default(),
            )],
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        );
        schema.insert_table(
            NamespaceId::ROOT,
            SQLITE_SEQUENCE_TABLE_NAME.to_string(),
            Arc::new(Table::BTree(Arc::new(malformed_seq))),
        );

        let pager = conn.pager.load().clone();
        let syms = SymbolTable::new();

        let err = translate(
            &schema,
            insert_into_t(),
            pager,
            conn,
            &syms,
            QueryMode::Normal,
            "",
            crate::statement::StatementOrigin::Root,
        )
        .expect_err("translation should fail with malformed sqlite_sequence");
        match err {
            crate::LimboError::Corrupt(msg) => {
                assert!(
                    msg.contains("sqlite_sequence"),
                    "expected sqlite_sequence corruption error, got: {msg}"
                );
            }
            other => panic!("expected LimboError::Corrupt, got: {other}"),
        }
    }

    #[test]
    fn test_insert_autoincrement_with_missing_sqlite_sequence_is_corrupt() {
        let (db, conn) = open_database();
        let mut schema = db.schema.lock().as_ref().try_clone().unwrap();
        schema
            .add_btree_table(NamespaceId::ROOT, Arc::new(autoincrement_table_t()))
            .unwrap();
        assert!(schema
            .get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
            .is_none());

        let pager = conn.pager.load().clone();
        let syms = SymbolTable::new();

        let err = translate(
            &schema,
            insert_into_t(),
            pager,
            conn,
            &syms,
            QueryMode::Normal,
            "",
            crate::statement::StatementOrigin::Root,
        )
        .expect_err("translation should fail with missing sqlite_sequence");
        match err {
            crate::LimboError::Corrupt(msg) => {
                assert!(
                    msg.contains("missing sqlite_sequence"),
                    "expected missing sqlite_sequence error, got: {msg}"
                );
            }
            other => panic!("expected LimboError::Corrupt, got: {other}"),
        }
    }

    fn open_database() -> (Arc<Database>, Arc<crate::Connection>) {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (db, conn)
    }

    /// `CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)`
    fn autoincrement_table_t() -> BTreeTable {
        let id = Column::new(
            "id".to_string(),
            "INTEGER".to_string(),
            None,
            None,
            Type::Integer,
            None,
            ColDef {
                flags: ColDefFlags::PrimaryKey | ColDefFlags::RowIdAlias,
                ..Default::default()
            },
        );
        let v = Column::new_default_text("v".to_string(), "TEXT".to_string(), None);
        BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            2,
            "t".to_string(),
            crate::alloc::vec![("id".to_string(), ast::SortOrder::Asc)],
            crate::alloc::vec![id, v],
            BTreeCharacteristics::HAS_ROWID | BTreeCharacteristics::HAS_AUTOINCREMENT,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        )
    }

    /// `INSERT INTO t(v) VALUES('x')`
    fn insert_into_t() -> ast::Stmt {
        ast::Stmt::Insert {
            with: None,
            or_conflict: None,
            tbl_name: ast::QualifiedName::single(ast::Name::exact("t".to_string())),
            columns: vec![ast::Name::exact("v".to_string())],
            body: ast::InsertBody::Select(
                ast::Select {
                    with: None,
                    body: ast::SelectBody {
                        select: ast::OneSelect::Values(vec![vec![Box::new(text("x"))]]),
                        compounds: vec![],
                    },
                    order_by: vec![],
                    limit: None,
                },
                None,
            ),
            returning: vec![],
            overriding_system_value: false,
            default_columns: vec![],
        }
    }

    fn text(value: &str) -> ast::Expr {
        ast::Expr::Literal(ast::Literal::String(format!("'{value}'")))
    }
}
