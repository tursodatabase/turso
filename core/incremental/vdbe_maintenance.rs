//! VDBE bytecode maintenance for materialized views.
//!
//! This is the execution half of the IVM engine rewrite: the DBSP circuit
//! remains the logical description of a view, but all row-level evaluation is
//! compiled to a VDBE program so that view maintenance shares the exact
//! expression, comparison, affinity, and NULL semantics of regular query
//! execution instead of re-implementing them.
//!
//! A maintenance program emits each node of the view's operator DAG once, in
//! topological order. Every node reads its inputs' deltas (rows of identity,
//! values and a signed weight) and writes its own delta to an ephemeral
//! table. The program ends by merging the root's delta into the view's btree,
//! whose records are the row values followed by the row's weight.
//!
//! A delta is an unordered z-set. Before a delta is merged into any state
//! (the view, aggregate state, set-operation counts, or an arrangement), it
//! is consolidated: equal rows are summed and rows whose weights cancel are
//! dropped (see `consolidate_delta`). So no merge depends on the order in which
//! the transaction captured its changes.
//!
//! Programs are built with [`ProgramBuilder::new_for_subprogram`], so they
//! emit no transaction instructions and their `Halt` does not commit: they
//! always run inside an already-open write transaction — at statement
//! completion (or before an in-statement view read), or inside the CREATE
//! MATERIALIZED VIEW statement for initial population.

use crate::alloc::StatementAllocationSite;
use crate::ast;
use crate::namespace::NamespaceRef;
use rustc_hash::FxHashMap;

use crate::incremental::dag;
use crate::namespace::NamespaceId;
use crate::namespace::Qualifiers;
use crate::schema::{BTreeTable, Index, Schema};
use crate::security::roles::RoleId;
use crate::sync::Arc;
use crate::translate::emitter::Resolver;
use crate::translate::{build_program, new_program_builder};
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts};
use crate::vdbe::{PreparedProgram, Program};
use crate::{Connection, LimboError, QueryMode, Result, SymbolTable};

mod stream;

mod consolidate;
use consolidate::consolidate_delta;

mod binding;

mod sink;
use sink::{emit_terminal_delta, ViewSink};

mod output;
use output::{MaintenanceNode, NodeOutput};

mod source;
use source::{materialize_node_output, scan_node_output};

mod join;
use join::{emit_inner_join, emit_semi_or_anti_join, JoinContract};

mod aggregate;
use aggregate::emit_group_aggregate;

mod set_op;
use set_op::emit_set_op;

mod plan;
pub(crate) use plan::{plan_view, MaintenancePlan};

mod delta_cursor;
pub use delta_cursor::DeltaCursor;

mod linear;
use linear::{emit_alias, emit_filter, emit_pad, emit_project};

mod members;

mod arrangement;
use arrangement::publish_node_output;

/// What the maintenance program reads as its input relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MaintenanceInput {
    /// The transaction's captured delta for the view's base table:
    /// rows are (rowid, base column values..., weight).
    TransactionDelta,
    /// A full scan of the base table with an implicit weight of +1 per row.
    /// Used for initial population at CREATE MATERIALIZED VIEW time.
    BaseTable,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MaintenanceProgramCacheKey {
    view_name: String,
    schema_version: u32,
    root_page: i64,
    num_columns: usize,
    input: MaintenanceInput,
}

/// The prepared maintenance programs of a connection, by their cache key.
type MaintenancePrograms = FxHashMap<MaintenanceProgramCacheKey, Arc<PreparedProgram>>;

/// Per-connection prepared maintenance programs, invalidated by the schema
/// cookie and normal prepared-statement context generation.
pub(crate) struct MaintenanceProgramCache {
    /// Made at the first insert, because only a connection that maintains
    /// a materialized view uses the cache.
    entries: crate::sync::RwLock<Option<Box<MaintenancePrograms>>>,
}

impl MaintenanceProgramCache {
    pub(crate) fn new() -> Self {
        Self {
            entries: crate::sync::RwLock::new(None),
        }
    }

    fn get(
        &self,
        key: &MaintenanceProgramCacheKey,
        connection: &Connection,
    ) -> Option<Arc<PreparedProgram>> {
        self.entries
            .read()
            .as_deref()?
            .get(key)
            .filter(|program| program.is_compatible_with(connection))
            .cloned()
    }

    fn insert(&self, key: MaintenanceProgramCacheKey, program: Arc<PreparedProgram>) {
        let mut entries = self.entries.write();
        let entries = entries.get_or_insert_with(Box::default);
        entries.retain(|existing, _| existing.schema_version == key.schema_version);
        entries.insert(key, program);
    }
}

enum Destination<'a> {
    Stored(&'a ViewSink),
    #[cfg(feature = "live-queries")]
    Live,
}

pub(crate) fn compile_maintenance_program(
    view_name: &str,
    select: &ast::Select,
    view_root_page: i64,
    num_view_columns: usize,
    input: MaintenanceInput,
    schema: &Schema,
    connection: &Arc<Connection>,
) -> Result<Program> {
    let key = MaintenanceProgramCacheKey {
        view_name: view_name.to_string(),
        schema_version: schema.schema_version,
        root_page: view_root_page,
        num_columns: num_view_columns,
        input,
    };
    if let Some(prepared) = connection.maintenance_program_cache.get(&key, connection) {
        return Ok(Program::from_prepared(prepared));
    }
    let compiler = MaintenanceCompiler {
        view_name,
        schema,
        connection,
    };
    let plan = compiler.build_plan(select)?;
    let program = compiler.compile_plan(
        &plan,
        input,
        Destination::Stored(&ViewSink {
            root_page: view_root_page,
            num_columns: num_view_columns,
        }),
    )?;
    connection
        .maintenance_program_cache
        .insert(key, program.prepared().clone());
    Ok(program)
}

#[cfg(feature = "test_helper")]
impl Connection {
    /// For each column of materialized view `view_name`: the name of the
    /// collation under which maintenance chose the value the column shows
    /// among several values that compare equal, or `None` when the value is
    /// exact.
    ///
    /// SQL leaves that choice open: under NOCASE, a GROUP BY key or a MIN may
    /// show 'a' or 'A', and a fresh query shows whichever its plan meets
    /// first. A view shows the smallest under BINARY instead. A tool that
    /// checks a view against a fresh run of its definition may accept, in
    /// such a column only, any value equal to the expected one under the
    /// named collation.
    pub fn materialized_view_chosen_value_collations(
        self: &Arc<Self>,
        view_name: &str,
    ) -> Result<Vec<Option<String>>> {
        let schema = self.schema.read().clone();
        let (namespace, name) = schema.demangle_name(view_name);
        let view = schema
            .get_materialized_view(namespace, name)
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!("no such materialized view: {view_name}"))
            })?;
        let select = view.lock().select_stmt.clone();
        let plan = MaintenanceCompiler {
            view_name,
            schema: &schema,
            connection: self,
        }
        .build_plan(&select)?;
        Ok(plan
            .chosen_value_collations()
            .into_iter()
            .map(|collation| collation.map(|collation| collation.name()))
            .collect())
    }
}

/// The compiler of the maintenance programs of one materialized view: the
/// view, and the schema and the connection that the programs compile
/// against.
struct MaintenanceCompiler<'a> {
    view_name: &'a str,
    schema: &'a Schema,
    connection: &'a Arc<Connection>,
}

impl MaintenanceCompiler<'_> {
    /// Build the bound maintenance plan with a transient connection resolver.
    fn build_plan(&self, select: &ast::Select) -> Result<MaintenancePlan> {
        let syms = self.connection.syms.read();
        let qualifiers = self.connection.qualifiers(self.schema);
        let resolver = self.resolver(&qualifiers, &syms);
        // Re-planning for maintenance must resolve the view's unqualified table
        // names the same way CREATE did: within the view's own database, never
        // through a TEMP table that happens to share a source table's name
        // (#9456). Materialized views always live in main.
        let (namespace, name) = self.schema.demangle_name(self.view_name);
        resolver.with_view_scope(
            NamespaceRef {
                database_id: crate::MAIN_DB_ID,
                id: namespace,
            },
            name.to_string(),
            || plan_view(self.view_name, select, &resolver, self.connection),
        )
    }

    /// Compiles the program that applies `input` to the view with `plan` and
    /// writes the change of the view into `sink`.
    fn compile_plan(
        &self,
        plan: &MaintenancePlan,
        input: MaintenanceInput,
        sink: Destination<'_>,
    ) -> Result<Program> {
        let mut program = new_program_builder(
            self.connection,
            StatementAllocationSite::ProgramBuilder,
            || {
                ProgramBuilder::new_for_subprogram(
                    QueryMode::Normal,
                    self.schema.ident_rules(),
                    None,
                    ProgramBuilderOpts {
                        num_cursors: 13,
                        approx_num_insns: 128 + 64 * plan.output_arity(),
                        approx_num_labels: 48,
                    },
                    self.connection.mvcc_enabled(),
                    0,
                )
            },
        )?;
        program.prologue();
        self.emit_plan_to_sink(&mut program, plan, input, sink)?;
        program.epilogue(self.schema);
        build_program(
            program,
            self.connection,
            false,
            "materialized view DAG maintenance",
        )
    }

    /// Emits the nodes of `plan`, and writes the change of the root node
    /// into `sink`.
    fn emit_plan_to_sink(
        &self,
        program: &mut ProgramBuilder,
        plan: &MaintenancePlan,
        input: MaintenanceInput,
        sink: Destination<'_>,
    ) -> Result<()> {
        let view_name = self.view_name;
        let node_output = self.emit_plan_nodes(program, plan, input)?;
        let root = plan.dag().root;
        let stream = materialize_node_output(program, view_name, root, &node_output, input)?;
        match sink {
            Destination::Stored(table) => {
                let stream =
                    consolidate_delta(program, &format!("{view_name}_sink_input"), &stream)?;
                emit_terminal_delta(program, view_name, &stream, table)
            }
            #[cfg(feature = "live-queries")]
            Destination::Live => sink::emit_live_rows(program, &stream),
        }
    }

    /// Emit every node once in DAG topological order.
    ///
    /// The output table is keyed by [`dag::NodeId`], making fan-out explicit:
    /// downstream nodes consume the already-compiled [`NodeOutput`] of each
    /// declared input rather than recursively re-emitting its subtree.
    fn emit_plan_nodes(
        &self,
        program: &mut ProgramBuilder,
        plan: &MaintenancePlan,
        input: MaintenanceInput,
    ) -> Result<NodeOutput> {
        let dag = plan.dag();
        let operator_states = plan.operator_states();
        let Self {
            view_name,
            schema,
            connection,
        } = *self;
        let syms = connection.syms.read();
        let qualifiers = connection.qualifiers(schema);
        // Each operator gets its own resolver, so its expression cache starts empty.
        let new_resolver = || self.resolver(&qualifiers, &syms);
        let mut outputs: Vec<Option<NodeOutput>> = vec![None; dag.nodes.len()];
        for node_id in 0..dag.nodes.len() {
            let node = MaintenanceNode {
                view_name,
                state: operator_states.for_node(node_id)?,
            };
            // The delta stream of input `upstream_id` of a node of kind `kind`.
            let input_stream = |program: &mut ProgramBuilder, kind: &str, upstream_id| {
                let upstream = compiled_input(&outputs, kind, node_id, upstream_id)?;
                materialize_node_output(program, view_name, upstream_id, upstream, input)
            };
            let output = match &dag.nodes[node_id] {
                dag::OpNode::Scan { .. } => scan_node_output(dag, node, schema)?,
                dag::OpNode::Filter {
                    input: upstream,
                    predicate,
                } => {
                    let upstream = input_stream(program, "filter", *upstream)?;
                    emit_filter(program, node, &upstream, predicate, &mut new_resolver())?
                }
                dag::OpNode::Project {
                    input: upstream,
                    projections,
                } => {
                    let upstream = input_stream(program, "project", *upstream)?;
                    emit_project(program, node, &upstream, projections, &mut new_resolver())?
                }
                dag::OpNode::Alias {
                    input: upstream, ..
                } => {
                    let upstream = input_stream(program, "alias", *upstream)?;
                    emit_alias(program, node, &upstream)?
                }
                dag::OpNode::Join { inputs, on, kind } => {
                    let declared_inputs = [
                        compiled_input(&outputs, "join", node_id, inputs[0])?,
                        compiled_input(&outputs, "join", node_id, inputs[1])?,
                    ];
                    let contract = JoinContract::from_outputs(declared_inputs, on)?;
                    match kind {
                        dag::JoinKind::Inner => {
                            emit_inner_join(program, node, &contract, input, &mut new_resolver())?
                        }
                        dag::JoinKind::Semi | dag::JoinKind::Anti => emit_semi_or_anti_join(
                            program,
                            node,
                            *kind,
                            &contract,
                            input,
                            schema,
                            &mut new_resolver(),
                        )?,
                    }
                }
                dag::OpNode::Pad {
                    input: upstream,
                    before,
                    ..
                } => {
                    let upstream = input_stream(program, "pad", *upstream)?;
                    emit_pad(program, node, &upstream, before)?
                }
                dag::OpNode::SetOp {
                    inputs: set_inputs,
                    operators,
                    prefix_len,
                    key_columns,
                    ..
                } => {
                    let mut channels = Vec::with_capacity(set_inputs.len());
                    for upstream_id in set_inputs {
                        channels.push(input_stream(program, "set-op", *upstream_id)?);
                    }
                    emit_set_op(
                        program,
                        node,
                        &channels,
                        operators,
                        *prefix_len,
                        key_columns,
                        schema,
                    )?
                }
                dag::OpNode::Aggregate {
                    input: upstream,
                    group_exprs,
                    group_keys,
                    aggregates,
                    multiset_keys,
                    scalar,
                    ..
                } => {
                    let upstream = input_stream(program, "aggregate", *upstream)?;
                    emit_group_aggregate(
                        program,
                        node,
                        &upstream,
                        group_exprs,
                        group_keys,
                        aggregates,
                        multiset_keys,
                        *scalar,
                        input,
                        schema,
                        &mut new_resolver(),
                    )?
                }
            };
            let output = publish_node_output(program, node, output, input, schema)?;
            outputs[node_id] = Some(output);
        }

        outputs[dag.root].take().ok_or_else(|| {
            LimboError::InternalError(format!(
                "maintenance DAG root node {} was not compiled",
                dag.root
            ))
        })
    }

    /// A resolver for the expressions of a maintenance program: the
    /// connection's catalog, the internal dialect, and the rights of the
    /// superuser.
    fn resolver<'r>(&'r self, qualifiers: &'r Qualifiers, syms: &'r SymbolTable) -> Resolver<'r> {
        let connection = self.connection;
        Resolver::new(
            self.schema,
            connection.database_schemas(),
            &connection.temp.database,
            connection.attached_databases(),
            qualifiers,
            syms,
            connection.get_dqs_dml().into(),
            connection.dialect().get_internal_dialect(),
            None,
            RoleId::SUPERUSER,
            crate::statement::StatementOrigin::InternalHelper,
        )
    }
}

/// The output of input `upstream_id` of DAG node `node_id`, a node of kind
/// `kind`. Inputs have smaller ids than the node, so the loop of
/// [`MaintenanceCompiler::emit_plan_nodes`] has compiled them already.
fn compiled_input<'o>(
    outputs: &'o [Option<NodeOutput>],
    kind: &str,
    node_id: dag::NodeId,
    upstream_id: dag::NodeId,
) -> Result<&'o NodeOutput> {
    outputs[upstream_id].as_ref().ok_or_else(|| {
        LimboError::InternalError(format!(
            "{kind} DAG node {node_id} input {upstream_id} was not compiled"
        ))
    })
}

/// The hidden table `table_name` of view `view_name` and its index. `kind`
/// names the table in the errors, such as "state table".
fn operator_table_and_index(
    schema: &Schema,
    kind: &str,
    table_name: &str,
    view_name: &str,
) -> Result<(Arc<BTreeTable>, Arc<Index>)> {
    let table = schema
        .get_btree_table(NamespaceId::ROOT, table_name)
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "{kind} {table_name} of materialized view {view_name} not found"
            ))
        })?;
    let index = schema
        .get_indices(NamespaceId::ROOT, table_name)
        .next()
        .cloned()
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "{kind} {table_name} of materialized view {view_name} has no index"
            ))
        })?;
    Ok((table, index))
}

#[cfg(feature = "live-queries")]
pub(crate) struct LivePlan {
    pub(crate) tables: Vec<Arc<BTreeTable>>,
    pub(crate) code: Program,
    pub(crate) stateful: bool,
}

#[cfg(feature = "live-queries")]
/// Bind source columns against main. Compile the resulting DAG against the
/// private operator store. Only delta cursors may read from a source.
pub(crate) fn compile_live(
    source: &Arc<Connection>,
    worker: &Arc<Connection>,
    select: &ast::Select,
) -> Result<LivePlan> {
    let view_name = "live";
    let plan = {
        let schema = source.schema.read().clone();
        let compiler = MaintenanceCompiler {
            view_name,
            schema: &schema,
            connection: source,
        };
        let syms = source.syms.read();
        let qualifiers = source.qualifiers(&schema);
        let resolver = compiler.resolver(&qualifiers, &syms);
        // Avoid reserved names. The schema loader associates those tables and
        // their primary key indexes with a persistent view.
        plan::plan_bound_view(
            view_name,
            select,
            &resolver,
            source,
            plan::ViewStorage::Live,
        )?
    };
    let mut tables = Vec::new();
    let mut joined = false;
    for node in &plan.dag().nodes {
        match node {
            dag::OpNode::Scan { table, .. } if tables.len() < 2 => tables.push(table.clone()),
            dag::OpNode::Join { kind: dag::JoinKind::Inner, .. } if !joined => joined = true,
            dag::OpNode::Filter { .. }
            | dag::OpNode::Project { .. }
            | dag::OpNode::Aggregate { scalar: false, .. } => (),
            _ => {
                return Err(LimboError::NotSupported(
                    "live: expected at most one inner join, filters, projections and grouped aggregates".into(),
                ))
            }
        }
    }
    if tables.len() != 1 + usize::from(joined) {
        return Err(LimboError::NotSupported(
            "live: unexpected source count".into(),
        ));
    }
    // Skip the storage-version marker. This store lives exactly as long as the watch.
    let mut stateful = false;
    for def in plan.operator_states().hidden_tables() {
        worker.execute(&def.create_sql)?;
        stateful = true;
    }
    let schema = worker.schema.read().clone();
    let compiler = MaintenanceCompiler {
        view_name,
        schema: &schema,
        connection: worker,
    };
    let program =
        compiler.compile_plan(&plan, MaintenanceInput::TransactionDelta, Destination::Live)?;
    Ok(LivePlan {
        tables,
        code: program,
        stateful,
    })
}
