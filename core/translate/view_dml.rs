//! INSERT, UPDATE and DELETE on a view.
//!
//! A view has no rows of its own, so the statement writes nothing itself. For
//! each row that it would write, it fires the INSTEAD OF triggers of the view,
//! which write the tables of the view. This is how SQLite runs these
//! statements on a view (the `isView` paths of sqlite3Insert, sqlite3Update and
//! sqlite3DeleteFrom). A statement on a view that has no INSTEAD OF trigger for
//! it fails.
//!
//! The triggers read the NEW and OLD rows of the view through a table that has
//! the columns of the view and no rowid (see [ViewTarget::bind]). The code of
//! the statement fires them with the same machinery as for a table (see
//! [crate::translate::trigger_exec]).

use crate::ast::{self, InsertBody, QualifiedName, ResolveType, ResultColumn, TriggerEvent, With};
use crate::namespace::NamespaceRef;
use crate::schema::{BTreeCharacteristics, BTreeTable, ColDef, Column, ColumnLayout, Table, View};
use crate::sync::Arc;
use crate::translate::bind::BindContext;
use crate::translate::compound_select::set_select_plan_destination;
use crate::translate::emitter::Resolver;
use crate::translate::expand::CteScope;
use crate::translate::expr::{emit_returning_scan_back, BindScope, ReturningBufferCtx};
use crate::translate::insert::emit_insert_returning_row;
use crate::translate::plan::{
    ColumnUsedMask, EphemeralRowidMode, JoinedTable, Operation, QueryDestination, ResultSetColumn,
    TableReferences,
};
use crate::translate::planner::ROWID_STRS;
use crate::translate::select::{bind_query, compile_query, BoundQuery};
use crate::translate::subquery::{bind_returning, BoundReturning};
use crate::translate::trigger_exec::{
    fire_triggers, has_triggers_including_temp, FiringEvent, FiringRow, FiringStatement,
};
use crate::util::normalize_ident;
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::Insn;
use crate::{bail_parse_error, Connection, Result};

/// The view that an INSERT, UPDATE or DELETE names.
pub(super) struct ViewTarget {
    view: Arc<View>,
    namespace: NamespaceRef,
}

impl ViewTarget {
    /// The view that `name`, the table of an INSERT, UPDATE or DELETE, finds,
    /// if the name finds a view. A name that finds no view gets the errors
    /// of a table.
    pub(super) fn find(resolver: &Resolver, name: &QualifiedName) -> Option<Self> {
        let namespace = resolver.resolve_queried_table(name).ok()?;
        let view = resolver.with_schema(namespace.database_id, |schema| {
            schema.get_view(namespace.id, name.name.as_str())
        })?;
        Some(Self { view, namespace })
    }

    /// The view as a table, which the triggers of the view and the clauses
    /// of the statement read: a table with the columns of the view, as a
    /// query that reads the view sees them, and with no rowid, because the
    /// rows of a view have none (SQLite's sqlite3ViewGetColumnNames). Only
    /// the names, the affinities and the collations of the columns are kept:
    /// a column of a view has no constraint and no default.
    fn bind(
        &self,
        resolver: &Resolver,
        binder: &mut BindContext<'_>,
        connection: &Arc<Connection>,
    ) -> Result<Arc<BTreeTable>> {
        let columns = crate::translate::expand::view_columns(
            resolver,
            binder,
            &self.view,
            self.namespace,
            connection,
        )?
        .iter()
        .map(|column| {
            let mut plain = Column::new(
                column.name.clone(),
                column.ty_str.clone(),
                None,
                None,
                column.ty(),
                column.text_collation(),
                ColDef::default(),
            );
            if plain.affinity() != column.affinity() {
                plain.override_affinity(column.affinity());
            }
            plain
        })
        .collect();
        Ok(Arc::new(BTreeTable::new(
            resolver.schema().ident_rules(),
            0,
            self.view.name.clone(),
            vec![],
            columns,
            BTreeCharacteristics::empty(),
            vec![],
            vec![],
            vec![],
            None,
        )))
    }
}

/// An INSERT, UPDATE or DELETE on a view, with its clauses bound.
pub(super) struct BoundViewWrite {
    /// The view as a table (see [ViewTarget::bind]).
    table: Arc<BTreeTable>,
    namespace: NamespaceRef,
    /// The conflict resolution of the OR clause, which the statements of the
    /// triggers take in place of their own, as in SQLite.
    or_conflict: Option<ResolveType>,
    rows: ViewRows,
    /// The RETURNING clause, if the statement has one, or the error of its
    /// binding. SQLite runs RETURNING as an AFTER trigger, which it compiles
    /// after the INSTEAD OF triggers. So the errors of the bodies of the
    /// triggers come first, and the statement reports this error after them.
    returning: Result<Option<(TableReferences, BoundReturning)>>,
}

impl BoundViewWrite {
    /// The RETURNING clause of the statement, if it has one.
    #[cfg(feature = "test_helper")]
    pub(super) fn returning(&self) -> Result<Option<&(TableReferences, BoundReturning)>> {
        self.returning
            .as_ref()
            .map(Option::as_ref)
            .map_err(Clone::clone)
    }
}

/// The rows for which an INSERT, UPDATE or DELETE on a view fires the
/// triggers of the view.
enum ViewRows {
    /// The rows of an INSERT.
    Insert(ViewInsert),
}

/// The rows of an INSERT on a view.
struct ViewInsert {
    source: InsertSource,
    /// For each column of the view, the position of its value in a row of
    /// the source, or None when the INSERT gives no value for the column,
    /// which then is NULL.
    column_values: Vec<Option<usize>>,
    /// The position of the value that the column list gives to the rowid,
    /// if it names the rowid. The triggers cannot read the rowid of a view,
    /// but SQLite checks that the value is an integer.
    rowid_value: Option<usize>,
}

enum InsertSource {
    /// DEFAULT VALUES: one row without values.
    DefaultValues,
    /// The rows of a SELECT or of VALUES.
    Query(Box<BoundQuery>),
}

/// Binds `INSERT INTO view ...`, as SQLite's sqlite3Insert does for a view.
/// The checks come in the order of sqlite3Insert, so that a statement with
/// several errors reports the same error.
#[expect(clippy::too_many_arguments)]
pub(super) fn bind_insert(
    target: ViewTarget,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
    with: Option<With>,
    or_conflict: Option<ResolveType>,
    tbl_name: &QualifiedName,
    columns: Vec<ast::Name>,
    body: InsertBody,
    mut returning: Vec<ResultColumn>,
) -> Result<BoundViewWrite> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_view_write("INSERT", &target.view.name)?;
    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let table = target.bind(resolver, binder, connection)?;
    check_writable(
        resolver,
        &target,
        &table,
        TriggerEvent::Insert,
        None,
        connection,
    )?;
    let (column_values, rowid_value) = bind_insert_columns(&table, &columns)?;
    // The number of names of the column list, None without a list.
    let value_count = (!columns.is_empty()).then_some(columns.len());
    let (source, upsert) = match body {
        InsertBody::DefaultValues => (InsertSource::DefaultValues, None),
        InsertBody::Select(mut select, upsert) => {
            // A view has no DEFAULT, so DEFAULT in VALUES gives NULL.
            if let ast::OneSelect::Values(rows) = &mut select.body.select {
                if select.body.compounds.is_empty() {
                    for value in rows.iter_mut().flatten() {
                        if matches!(**value, ast::Expr::Default) {
                            **value = ast::Expr::Literal(ast::Literal::Null);
                        }
                    }
                }
            }
            let query = bind_query(
                select,
                resolver,
                binder,
                QueryDestination::Unset,
                connection,
                &scope,
                true,
            )?;
            (InsertSource::Query(Box::new(query)), upsert)
        }
    };
    let supplied = match &source {
        InsertSource::DefaultValues => 0,
        InsertSource::Query(query) => query.plan.select_result_columns().len(),
    };
    match value_count {
        None if supplied != 0 && supplied != table.columns().len() => bail_parse_error!(
            "table {} has {} columns but {} values were supplied",
            tbl_name.name.as_str(),
            table.columns().len(),
            supplied
        ),
        Some(named) if named != supplied => {
            bail_parse_error!("{supplied} values for {named} columns")
        }
        _ => {}
    }
    if upsert.is_some() {
        bail_parse_error!("cannot UPSERT a view");
    }
    let returning = bind_view_returning(
        resolver,
        binder,
        connection,
        &scope,
        &table,
        target.namespace,
        &mut returning,
    );
    Ok(BoundViewWrite {
        table,
        namespace: target.namespace,
        or_conflict,
        rows: ViewRows::Insert(ViewInsert {
            source,
            column_values,
            rowid_value,
        }),
        returning,
    })
}

/// Refuses the statement when the view has no INSTEAD OF trigger for
/// `event`, as SQLite's sqlite3IsReadOnly does. A RETURNING clause does not
/// count as a trigger here.
fn check_writable(
    resolver: &Resolver,
    target: &ViewTarget,
    table: &BTreeTable,
    event: TriggerEvent,
    set_columns: Option<crate::translate::trigger_exec::UpdatedColumns<'_>>,
    connection: &Connection,
) -> Result<()> {
    if !has_triggers_including_temp(
        resolver,
        target.namespace,
        event,
        set_columns,
        table,
        connection,
    ) {
        bail_parse_error!(
            "cannot modify {} because it is a view",
            target.view.name.as_str()
        );
    }
    Ok(())
}

/// The position in a source row of the value of each column of the view, and
/// the position of the value of the rowid, for the column list `names`. A
/// name that is in the list twice takes the first value, as in SQLite.
fn bind_insert_columns(
    table: &BTreeTable,
    names: &[ast::Name],
) -> Result<(Vec<Option<usize>>, Option<usize>)> {
    if names.is_empty() {
        return Ok(((0..table.columns().len()).map(Some).collect(), None));
    }
    let mut column_values = vec![None; table.columns().len()];
    let mut rowid_value = None;
    let rules = table.name.rules();
    for (position, name) in names.iter().enumerate() {
        if let Some((index, _)) = table.get_column(name.as_str()) {
            column_values[index].get_or_insert(position);
        } else if ROWID_STRS
            .iter()
            .any(|rowid| crate::schema::ident::same(rules, rowid, name.as_str()))
        {
            rowid_value.get_or_insert(position);
        } else {
            bail_parse_error!(
                "table {} has no column named {}",
                table.name.as_str(),
                name.as_str()
            );
        }
    }
    Ok((column_values, rowid_value))
}

/// Binds the RETURNING clause of a statement on a view against the columns
/// of the view, as RETURNING on a table binds against the table.
fn bind_view_returning(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    scope: &BindScope,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    returning: &mut [ResultColumn],
) -> Result<Option<(TableReferences, BoundReturning)>> {
    if returning.is_empty() {
        return Ok(None);
    }
    let table = Table::BTree(table.clone());
    let mut table_references = TableReferences::new(
        vec![JoinedTable {
            identifier: normalize_ident(resolver.schema().ident_rules(), table.name()).into(),
            has_alias: false,
            internal_id: binder.table_reference_counter.next(),
            op: Operation::default_scan_for(&table),
            table,
            unmatched_right_rows_plan: None,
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
    let bound = bind_returning(
        binder,
        &mut table_references,
        returning,
        scope,
        resolver,
        connection,
    )?;
    Ok(Some((table_references, bound)))
}

/// Compiles an INSERT, UPDATE or DELETE on a view.
pub(super) fn compile(
    bound: BoundViewWrite,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let BoundViewWrite {
        table,
        namespace,
        or_conflict,
        rows,
        returning,
    } = bound;
    // As in SQLite, the statement writes the database of the view, also
    // when its triggers write other databases.
    program.begin_write_on_database(namespace.database_id, resolver)?;
    match rows {
        ViewRows::Insert(insert) => compile_insert(
            program,
            resolver,
            connection,
            &table,
            namespace,
            or_conflict,
            insert,
            returning,
        ),
    }
}

/// What a statement on a view does for each row after the triggers: it
/// counts the row and adds the row of its RETURNING clause.
struct RowEnd {
    /// The register that counts the rows for PRAGMA count_changes.
    count_reg: Option<usize>,
    returning: Option<ViewReturning>,
    /// The error of the binding of RETURNING, which the statement reports
    /// after the errors of the bodies of the triggers (see
    /// [BoundViewWrite::returning]).
    returning_error: Option<crate::LimboError>,
}

struct ViewReturning {
    table_references: TableReferences,
    columns: Vec<ResultSetColumn>,
    subqueries: Vec<crate::translate::plan::NonFromClauseSubquery>,
    buffer: ReturningBufferCtx,
}

impl RowEnd {
    /// Starts the code of a statement on `table`, which returns the rows of
    /// `returning`, or the number of rows for PRAGMA count_changes.
    fn start(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        connection: &Connection,
        table: &BTreeTable,
        returning: Result<Option<(TableReferences, BoundReturning)>>,
    ) -> Result<Self> {
        let (returning, returning_error) = match returning {
            Ok(returning) => (returning, None),
            Err(error) => (None, Some(error)),
        };
        let returning = match returning {
            Some((mut table_references, mut bound)) => {
                bound.plan(program, &mut table_references, resolver)?;
                let buffer = ReturningBufferCtx::open(
                    program,
                    &table.name.key(),
                    &bound.columns,
                    &table_references,
                )?;
                program.result_columns.clone_from(&bound.columns);
                Some(ViewReturning {
                    table_references,
                    columns: bound.columns,
                    subqueries: bound.subqueries,
                    buffer,
                })
            }
            None => None,
        };
        // As in SQLite, a statement in a trigger or with RETURNING has no count.
        let counts_rows = returning.is_none()
            && returning_error.is_none()
            && connection.get_count_changes()
            && !connection.is_nested_stmt()
            && !program.flags.is_subprogram();
        let count_reg = counts_rows.then(|| {
            let reg = program.alloc_register();
            program.emit_insn(Insn::Integer {
                value: 0,
                dest: reg,
            });
            reg
        });
        Ok(Self {
            count_reg,
            returning,
            returning_error,
        })
    }

    /// Emits the end of a row whose triggers fired: the count of the row and
    /// the row of RETURNING, which reads the columns of the view from
    /// `row_start`, NEW for INSERT and UPDATE and OLD for DELETE.
    fn emit_row(
        &mut self,
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
        table: &BTreeTable,
        row_start: usize,
        rowid_reg: usize,
    ) -> Result<()> {
        if let Some(error) = self.returning_error.take() {
            return Err(error);
        }
        if let Some(count_reg) = self.count_reg {
            program.emit_insn(Insn::AddImm {
                register: count_reg,
                value: 1,
            });
        }
        if let Some(returning) = &mut self.returning {
            emit_insert_returning_row(
                program,
                resolver,
                &returning.table_references,
                &returning.columns,
                &mut returning.subqueries,
                row_start,
                rowid_reg,
                Some(&returning.buffer),
                &ColumnLayout::from_btree(table)?,
            )?;
        }
        Ok(())
    }

    /// Emits the end of the statement: the rows of RETURNING, or the number
    /// of rows for PRAGMA count_changes.
    fn finish(self, program: &mut ProgramBuilder, column_name: &str) {
        // The queries that the statement compiled, such as the SELECT of an
        // INSERT, set the result columns of the program.
        program.result_columns.clear();
        if let Some(returning) = self.returning {
            // A violation of a foreign key that the triggers left fails the
            // statement before it returns a row, as for a table.
            program.emit_insn(Insn::FkCheck { deferred: false });
            emit_returning_scan_back(program, &returning.buffer);
            program.result_columns = returning.columns;
            program.table_references.extend(returning.table_references);
        }
        if let Some(count_reg) = self.count_reg {
            program.emit_result_row(count_reg, 1);
            program.add_pragma_result_column(column_name.to_string());
        }
    }
}

/// Compiles `INSERT INTO view ...`: for each row of the source, the values
/// of the columns of the view are NEW, and the INSTEAD OF INSERT triggers
/// fire. As in SQLite, the values keep their types, because a column of a
/// view has no affinity to apply here.
#[expect(clippy::too_many_arguments)]
fn compile_insert(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    or_conflict: Option<ResolveType>,
    insert: ViewInsert,
    returning: Result<Option<(TableReferences, BoundReturning)>>,
) -> Result<()> {
    let ViewInsert {
        source,
        column_values,
        rowid_value,
    } = insert;
    let firing = FiringStatement {
        table,
        namespace,
        event: FiringEvent::Insert,
        conflict_override: program.trigger_conflict_override.or(or_conflict),
    };
    let triggers = resolver
        .triggers()
        .of(&firing, ast::TriggerTime::InsteadOf)?;
    let column_count = table.columns().len();
    // NEW: one register for each column, then one for the rowid.
    let new_start = program.alloc_registers(column_count + 1);
    let rowid_reg = new_start + column_count;
    let end_label = program.allocate_label();
    // The source rows go to a table first, so that the triggers do not
    // change the rows that the source reads (SQLite's useTempTable).
    let source_rows = match source {
        InsertSource::DefaultValues => None,
        InsertSource::Query(query) => Some(emit_rows_into_table(
            program, resolver, connection, *query, table,
        )?),
    };
    let mut row_end = RowEnd::start(program, resolver, connection, table, returning)?;
    let row_done = program.allocate_label();
    let loop_start = program.allocate_label();
    if let Some(rows) = &source_rows {
        program.emit_insn(Insn::Rewind {
            cursor_id: *rows,
            pc_if_empty: end_label,
        });
        program.preassign_label_to_next_insn(loop_start);
    }
    for (index, value) in column_values.iter().enumerate() {
        match (value, &source_rows) {
            (Some(position), Some(rows)) => {
                program.emit_column_or_rowid(*rows, *position, new_start + index)
            }
            _ => program.emit_null(new_start + index, None),
        }
    }
    // SQLite gives NEW.rowid -1 or the rowid of the column list, and checks
    // that the rowid is an integer, although the triggers of a view cannot
    // read it.
    program.emit_insn(Insn::Integer {
        value: -1,
        dest: rowid_reg,
    });
    if let (Some(position), Some(rows)) = (rowid_value, &source_rows) {
        let given = program.alloc_register();
        program.emit_column_or_rowid(*rows, position, given);
        let not_given = program.allocate_label();
        program.emit_insn(Insn::IsNull {
            reg: given,
            target_pc: not_given,
        });
        program.emit_insn(Insn::Copy {
            src_reg: given,
            dst_reg: rowid_reg,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: rowid_reg,
            target_pc: None,
        });
        program.preassign_label_to_next_insn(not_given);
    }
    let row = FiringRow::new(Some((new_start..=rowid_reg).collect()), None, row_done);
    fire_triggers(program, resolver, &firing, &triggers, &row)?;
    row_end.emit_row(program, resolver, table, new_start, rowid_reg)?;
    program.preassign_label_to_next_insn(row_done);
    if let Some(rows) = &source_rows {
        program.emit_insn(Insn::Next {
            cursor_id: *rows,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
    }
    program.preassign_label_to_next_insn(end_label);
    row_end.finish(program, "rows inserted");
    Ok(())
}

/// Emits `query`, which writes its rows into a new ephemeral table, and
/// returns the cursor of the table. A statement on the view `view` reads its
/// rows from there.
fn emit_rows_into_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    mut query: BoundQuery,
    view: &BTreeTable,
) -> Result<usize> {
    let columns = (0..query.plan.select_result_columns().len())
        .map(|index| Column::new_default_text(format!("value{}", index + 1), String::new(), None))
        .collect();
    let rows_table = Arc::new(BTreeTable::new(
        view.name.rules(),
        0,
        view.name.key(),
        vec![],
        columns,
        BTreeCharacteristics::HAS_ROWID,
        vec![],
        vec![],
        vec![],
        None,
    ));
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(rows_table.clone()));
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: true,
    });
    set_select_plan_destination(
        &mut query.plan,
        &QueryDestination::EphemeralTable {
            cursor_id,
            table: rows_table,
            rowid_mode: EphemeralRowidMode::Auto,
        },
    );
    program.nested(|program| compile_query(query, resolver, program, connection))?;
    Ok(cursor_id)
}
