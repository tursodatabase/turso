mod codec;
mod graph;

use std::collections::VecDeque;

use crate::{
    ast,
    index_method::{
        parse_patterns, BackingSchema, BackingStoreOp, IndexMethod, IndexMethodAttachment,
        IndexMethodConfiguration, IndexMethodContext, IndexMethodCostContext,
        IndexMethodCostEstimate, IndexMethodCursor, IndexMethodDefinition, IndexMethodMvccSupport,
    },
    namespace::NamespaceId,
    numeric::Numeric,
    storage::btree::CursorTrait,
    sync::Arc,
    types::{IOResult, IOResultOr, ValueType},
    util::{cast_real_to_integer, checked_cast_text_to_numeric, quote_identifier},
    vdbe::Register,
    vector::parse_vector,
    LimboError, Result, Value,
};

use codec::{backing_schema, validate_dense_vector, DiskAnnMetric, DiskAnnParams};
use graph::{DeleteState, InsertState, OptimizeState, QueryState};

/// Name identifier for the DiskANN vector index method (`CREATE INDEX ... USING diskann`).
pub(super) const DISKANN_INDEX_METHOD_NAME: &str = "diskann";

/// Persistent Vamana/DiskANN approximate nearest neighbor index method for dense vectors.
///
/// Example:
/// ```sql
/// CREATE INDEX docs_emb_idx ON docs USING diskann (embedding)
///     WITH (metric = 'cosine', max_degree = 32, search_list_size = 64, alpha = 1.2);
/// ```
#[derive(Debug)]
pub(crate) struct DiskAnnIndexMethod;

#[derive(Debug)]
struct DiskAnnIndexAttachment {
    configuration: IndexMethodConfiguration,
    params: DiskAnnParams,
    patterns: Vec<ast::Select>,
}

struct DiskAnnIndexCursor {
    configuration: IndexMethodConfiguration,
    params: DiskAnnParams,
    schema: BackingSchema,
    meta_cursor: Option<Box<dyn CursorTrait>>,
    nodes_cursor: Option<Box<dyn CursorTrait>>,
    main_btree: Option<Box<dyn CursorTrait>>,
    rerank_physical_column: Option<usize>,
    pending_store_ops: VecDeque<BackingStoreOp>,
    insert_state: Option<InsertState>,
    delete_state: Option<DeleteState>,
    search_state: Option<QueryState>,
    optimize_state: Option<OptimizeState>,
    search_result: VecDeque<(i64, f64)>,
}

impl IndexMethod for DiskAnnIndexMethod {
    fn attach(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        configuration: &IndexMethodConfiguration,
    ) -> Result<Arc<dyn IndexMethodAttachment>> {
        if configuration.columns.len() != 1 {
            return Err(LimboError::InvalidArgument(
                "diskann index requires exactly one vector column".to_string(),
            ));
        }
        if configuration.columns[0].expr.is_some() {
            return Err(LimboError::InvalidArgument(
                "diskann index does not support expression or virtual generated columns"
                    .to_string(),
            ));
        }
        let params = DiskAnnParams::parse(&configuration.parameters)?;
        let patterns = build_patterns(
            dialect,
            &configuration.table_name,
            &configuration.columns[0].name,
            params.metric,
        )?;
        Ok(Arc::new(DiskAnnIndexAttachment {
            configuration: configuration.clone(),
            params,
            patterns,
        }))
    }
}

impl IndexMethodAttachment for DiskAnnIndexAttachment {
    fn definition<'a>(&'a self) -> IndexMethodDefinition<'a> {
        IndexMethodDefinition {
            method_name: DISKANN_INDEX_METHOD_NAME,
            table_name: &self.configuration.table_name,
            index_name: &self.configuration.index_name,
            patterns: self.patterns.as_slice(),
            backing_btree: false,
            results_materialized: true,
            mvcc_support: IndexMethodMvccSupport::TransactionalBackingStore,
        }
    }

    fn init(&self) -> Result<Box<dyn IndexMethodCursor>> {
        Ok(Box::new(DiskAnnIndexCursor::new(
            self.configuration.clone(),
            self.params,
        )))
    }

    fn backing_schema(&self) -> BackingSchema {
        backing_schema(&self.configuration.index_name)
    }

    fn rename_column(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        from: &str,
        to: &str,
    ) -> Result<Option<Arc<dyn IndexMethodAttachment>>> {
        if !self.configuration.columns[0]
            .name
            .eq_ignore_ascii_case(from)
        {
            return Ok(None);
        }
        let mut updated = self.configuration.clone();
        updated.columns[0].name = to.to_string();
        let patterns = build_patterns(
            dialect,
            &updated.table_name,
            &updated.columns[0].name,
            self.params.metric,
        )?;
        Ok(Some(Arc::new(DiskAnnIndexAttachment {
            configuration: updated,
            params: self.params,
            patterns,
        })))
    }
}

impl IndexMethodCursor for DiskAnnIndexCursor {
    fn create(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending_store_ops.is_empty() {
            let _ = self.resolve_rerank_physical_column(context)?;
            self.pending_store_ops
                .push_back(context.create_backing_schema(&self.schema)?);
        }
        self.drive_pending_store_ops()
    }

    fn destroy(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending_store_ops.is_empty() {
            self.pending_store_ops
                .push_back(context.drop_backing_schema(&self.schema)?);
        }
        self.drive_pending_store_ops()
    }

    fn open_read(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        self.open_store_cursors(context)?;
        self.rerank_physical_column = self.resolve_rerank_physical_column(context)?;
        self.main_btree = Some(context.open_table_cursor(&self.configuration.table_name)?);
        Ok(IOResult::Done(()))
    }

    fn open_write(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        self.open_store_cursors(context)?;
        Ok(IOResult::Done(()))
    }

    fn abort_statement(&mut self, _context: &IndexMethodContext) {
        self.clear_in_flight_states();
    }

    fn close(&mut self, _context: &IndexMethodContext) {
        self.clear_in_flight_states();
        self.meta_cursor = None;
        self.nodes_cursor = None;
        self.main_btree = None;
        self.rerank_physical_column = None;
    }

    fn insert(&mut self, values: &[Register]) -> IOResultOr<()> {
        let Some(meta_cursor) = &mut self.meta_cursor else {
            return Err(LimboError::InternalError(
                "diskann meta cursor must be opened".to_string(),
            )
            .into());
        };
        let Some(nodes_cursor) = &mut self.nodes_cursor else {
            return Err(LimboError::InternalError(
                "diskann nodes cursor must be opened".to_string(),
            )
            .into());
        };
        if self.insert_state.is_none() {
            if values.len() < 2 {
                return Err(LimboError::InternalError(
                    "diskann insert requires vector and rowid registers".to_string(),
                )
                .into());
            }
            let value = values[0].get_value();
            if value.value_type() == ValueType::Null {
                return Ok(IOResult::Done(()));
            }
            let vector = parse_vector(value, None)?;
            validate_dense_vector(&vector, self.params.metric)?;
            let Some(rowid) = values[1].get_value().as_int() else {
                return Err(
                    LimboError::InternalError("diskann rowid must be integer".to_string()).into(),
                );
            };
            let dims = u32::try_from(vector.dims).map_err(|_| {
                LimboError::InvalidArgument("diskann vector dimensions exceed u32::MAX".to_string())
            })?;
            let graph_blob = self.params.compress.encode_for_graph(&vector)?;
            self.insert_state = Some(InsertState::new(
                rowid,
                dims,
                vector.vector_type,
                graph_blob,
            ));
        }
        let state = self.insert_state.as_mut().expect("initialized above");
        match state.step(&self.params, meta_cursor, nodes_cursor) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => {
                self.insert_state = None;
                Ok(IOResult::Done(()))
            }
            Err(err) => {
                self.insert_state = None;
                Err(err)
            }
        }
    }

    fn delete(&mut self, values: &[Register]) -> IOResultOr<()> {
        let Some(meta_cursor) = &mut self.meta_cursor else {
            return Err(LimboError::InternalError(
                "diskann meta cursor must be opened".to_string(),
            )
            .into());
        };
        let Some(nodes_cursor) = &mut self.nodes_cursor else {
            return Err(LimboError::InternalError(
                "diskann nodes cursor must be opened".to_string(),
            )
            .into());
        };
        if self.delete_state.is_none() {
            if values.len() < 2 {
                return Err(LimboError::InternalError(
                    "diskann delete requires vector and rowid registers".to_string(),
                )
                .into());
            }
            if values[0].get_value().value_type() == ValueType::Null {
                return Ok(IOResult::Done(()));
            }
            let Some(rowid) = values[1].get_value().as_int() else {
                return Err(
                    LimboError::InternalError("diskann rowid must be integer".to_string()).into(),
                );
            };
            self.delete_state = Some(DeleteState::new(rowid));
        }
        let state = self.delete_state.as_mut().expect("initialized above");
        match state.step(meta_cursor, nodes_cursor) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => {
                self.delete_state = None;
                Ok(IOResult::Done(()))
            }
            Err(err) => {
                self.delete_state = None;
                Err(err)
            }
        }
    }

    fn query_start(&mut self, values: &[Register]) -> IOResultOr<bool> {
        let Some(meta_cursor) = &mut self.meta_cursor else {
            return Err(LimboError::InternalError(
                "diskann meta cursor must be opened".to_string(),
            )
            .into());
        };
        let Some(nodes_cursor) = &mut self.nodes_cursor else {
            return Err(LimboError::InternalError(
                "diskann nodes cursor must be opened".to_string(),
            )
            .into());
        };
        let Some(main_cursor) = &mut self.main_btree else {
            return Err(LimboError::InternalError(
                "diskann main table cursor must be opened".to_string(),
            )
            .into());
        };
        if self.search_state.is_none() {
            if values.len() < 3 {
                return Err(LimboError::InternalError(
                    "diskann query requires pattern, vector, and limit registers".to_string(),
                )
                .into());
            }
            let raw_limit = parse_limit_param(values[2].get_value())?;
            if raw_limit == 0 {
                self.search_result.clear();
                return Ok(IOResult::Done(false));
            }
            let limit = if raw_limit < 0 {
                usize::MAX
            } else {
                usize::try_from(raw_limit).unwrap_or(usize::MAX)
            };
            self.search_state = Some(QueryState::new(values[1].get_value().clone(), limit));
        }
        let state = self.search_state.as_mut().expect("initialized above");
        match state.step(
            &self.params,
            self.rerank_physical_column,
            meta_cursor,
            nodes_cursor,
            main_cursor,
        ) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(results)) => {
                self.search_result = results;
                // Reset search_state so correlated subqueries can reuse this cursor.
                self.search_state = None;
                Ok(IOResult::Done(!self.search_result.is_empty()))
            }
            Err(err) => {
                self.search_state = None;
                self.search_result.clear();
                Err(err)
            }
        }
    }

    fn query_rowid(&mut self) -> IOResultOr<Option<i64>> {
        let Some(result) = self.search_result.front() else {
            return Err(LimboError::InternalError(
                "diskann search_result must not be empty when query_rowid is called".to_string(),
            )
            .into());
        };
        Ok(IOResult::Done(Some(result.0)))
    }

    fn query_column(&mut self, idx: usize) -> IOResultOr<Value> {
        if idx != 0 {
            return Err(LimboError::InternalError(format!(
                "diskann query provides only column 0, got {idx}"
            ))
            .into());
        }
        let Some(result) = self.search_result.front() else {
            return Err(LimboError::InternalError(
                "diskann search_result must not be empty when query_column is called".to_string(),
            )
            .into());
        };
        let value = if result.1.is_nan() {
            Value::Null
        } else {
            Value::from_f64(result.1)
        };
        Ok(IOResult::Done(value))
    }

    fn query_next(&mut self) -> IOResultOr<bool> {
        let _ = self.search_result.pop_front();
        Ok(IOResult::Done(!self.search_result.is_empty()))
    }

    fn optimize(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.meta_cursor.is_none() || self.nodes_cursor.is_none() {
            self.open_store_cursors(context)?;
        }
        let Some(meta_cursor) = &mut self.meta_cursor else {
            return Err(LimboError::InternalError(
                "diskann meta cursor must be opened".to_string(),
            )
            .into());
        };
        let Some(nodes_cursor) = &mut self.nodes_cursor else {
            return Err(LimboError::InternalError(
                "diskann nodes cursor must be opened".to_string(),
            )
            .into());
        };
        if self.optimize_state.is_none() {
            self.optimize_state = Some(OptimizeState::new());
        }
        let state = self.optimize_state.as_mut().expect("initialized above");
        match state.step(&self.params, meta_cursor, nodes_cursor) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => {
                self.optimize_state = None;
                Ok(IOResult::Done(()))
            }
            Err(err) => {
                self.optimize_state = None;
                Err(err)
            }
        }
    }

    fn estimate_cost(
        &self,
        context: &IndexMethodCostContext<'_>,
    ) -> Option<IndexMethodCostEstimate> {
        let table_rows = context.base_table_rows.max(0.0);
        let literal_limit = context.arguments.get(1).and_then(constant_integer_expr);
        let (estimated_rows, visited) = match literal_limit {
            Some(0) => (0, 1.0),
            Some(limit) if limit < 0 => {
                let all_rows = table_rows.max(1.0);
                (all_rows.ceil() as u64, all_rows)
            }
            Some(limit) => {
                let rows = (limit as u64).min(table_rows.ceil() as u64);
                let eff = (self.params.search_list_size as f64)
                    .max(limit as f64)
                    .min(table_rows.max(1.0));
                (rows, eff)
            }
            None => {
                let rows =
                    (self.params.search_list_size as u64).min(table_rows.max(1.0).ceil() as u64);
                let eff = (self.params.search_list_size as f64).min(table_rows.max(1.0));
                (rows, eff)
            }
        };
        // Beam traversal visits O(visited * log N) nodes rather than scanning all N rows.
        let estimated_cost = visited * table_rows.max(2.0).ln() * 0.05;
        Some(IndexMethodCostEstimate {
            estimated_cost,
            estimated_rows,
        })
    }
}

impl DiskAnnIndexCursor {
    fn new(configuration: IndexMethodConfiguration, params: DiskAnnParams) -> Self {
        let schema = backing_schema(&configuration.index_name);
        Self {
            configuration,
            params,
            schema,
            meta_cursor: None,
            nodes_cursor: None,
            main_btree: None,
            rerank_physical_column: None,
            pending_store_ops: VecDeque::new(),
            insert_state: None,
            delete_state: None,
            search_state: None,
            optimize_state: None,
            search_result: VecDeque::new(),
        }
    }

    fn drive_pending_store_ops(&mut self) -> IOResultOr<()> {
        while let Some(op) = self.pending_store_ops.front_mut() {
            match op.step() {
                Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                Ok(IOResult::Done(())) => {
                    self.pending_store_ops.pop_front();
                }
                Err(err) => {
                    self.pending_store_ops.clear();
                    return Err(err);
                }
            }
        }
        Ok(IOResult::Done(()))
    }

    fn open_store_cursors(&mut self, context: &IndexMethodContext) -> Result<()> {
        self.meta_cursor = Some(context.open_table_cursor(&self.schema.tables[0].table_name())?);
        self.nodes_cursor = Some(context.open_table_cursor(&self.schema.tables[1].table_name())?);
        Ok(())
    }

    /// Maps the indexed logical column to its physical offset inside table records.
    /// Rejects lossy compression on virtual generated columns because they have no
    /// stored record slot for exact reranking.
    fn resolve_rerank_physical_column(
        &self,
        context: &IndexMethodContext,
    ) -> Result<Option<usize>> {
        let connection = context.connection()?;
        let logical_pos = self.configuration.columns[0].pos_in_table;
        let resolved = connection.with_schema(context.database().id, |schema| {
            let table =
                schema.get_btree_table(NamespaceId::ROOT, &self.configuration.table_name)?;
            let column = table.columns().get(logical_pos)?;
            if column.is_virtual_generated() {
                Some(None)
            } else {
                Some(Some(table.logical_to_physical_column(logical_pos)))
            }
        });
        match resolved {
            Some(Some(physical_pos)) => Ok(Some(physical_pos)),
            Some(None) if self.params.compress.is_lossy() => Err(LimboError::InvalidArgument(
                "diskann compressed index does not support virtual generated columns".to_string(),
            )),
            Some(None) => Ok(None),
            None => Err(LimboError::InternalError(format!(
                "diskann table '{}' column {logical_pos} not found in schema",
                self.configuration.table_name
            ))),
        }
    }

    fn clear_in_flight_states(&mut self) {
        self.pending_store_ops.clear();
        self.insert_state = None;
        self.delete_state = None;
        self.search_state = None;
        self.optimize_state = None;
    }
}

fn build_patterns(
    dialect: &dyn crate::dialect::Dialect,
    table_name: &str,
    column_name: &str,
    metric: DiskAnnMetric,
) -> Result<Vec<ast::Select>> {
    let dist_fn = metric.sql_function();
    let table = quote_identifier(table_name);
    let col = quote_identifier(column_name);
    let pattern_col_first =
        format!("SELECT {dist_fn}({col}, ?) as distance FROM {table} ORDER BY distance LIMIT ?");
    let pattern_arg_first =
        format!("SELECT {dist_fn}(?, {col}) as distance FROM {table} ORDER BY distance LIMIT ?");
    parse_patterns(dialect, &[&pattern_col_first, &pattern_arg_first])
}

/// Coerces a captured `LIMIT` expression value to `i64` using SQLite's `MustBeInt` rules.
fn parse_limit_param(value: &Value) -> Result<i64> {
    let converted = match value {
        Value::Numeric(Numeric::Integer(n)) => Some(*n),
        Value::Numeric(Numeric::Float(f)) => cast_real_to_integer(f64::from(*f)).ok(),
        Value::Text(text) => match checked_cast_text_to_numeric(text.as_str(), true) {
            Ok(Value::Numeric(Numeric::Integer(n))) => Some(n),
            Ok(Value::Numeric(Numeric::Float(f))) => cast_real_to_integer(f64::from(f)).ok(),
            _ => None,
        },
        _ => None,
    };
    converted.ok_or_else(|| LimboError::InvalidArgument("datatype mismatch".to_string()))
}

fn constant_integer_expr(expr: &ast::Expr) -> Option<i64> {
    match expr {
        ast::Expr::Literal(ast::Literal::Numeric(raw)) => raw.parse::<i64>().ok(),
        ast::Expr::Unary(ast::UnaryOperator::Negative, inner) => {
            constant_integer_expr(inner).and_then(i64::checked_neg)
        }
        ast::Expr::Parenthesized(inner) if inner.len() == 1 => constant_integer_expr(&inner[0]),
        _ => None,
    }
}
