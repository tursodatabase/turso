use std::collections::{BTreeSet, HashSet, VecDeque};

use crate::ast::{self, SortOrder};
use crate::types::IOResultOr;

use crate::numeric::Numeric;
use crate::{
    index_method::{
        parse_patterns, BackingIndex, BackingSchema, BackingStoreOp, IndexMethod,
        IndexMethodAttachment, IndexMethodConfiguration, IndexMethodContext, IndexMethodCursor,
        IndexMethodDefinition, TOY_VECTOR_SPARSE_IVF_INDEX_METHOD_NAME,
    },
    return_if_io,
    storage::btree::{BTreeKey, CursorTrait},
    sync::Arc,
    translate::collate::CollationSeq,
    types::{IOResult, ImmutableRecord, KeyInfo, SeekKey, SeekOp, SeekResult},
    vdbe::Register,
    vector::{
        operations,
        vector_types::{Vector, VectorType},
    },
    LimboError, Result, Value, ValueRef,
};

/// Simple inverted index for sparse vectors
/// > CREATE INDEX t_idx ON t USING toy_vector_sparse_ivf (embedding)
///
/// It accept single column which must contain vector encoded in sparse format (e.g. vector32_sparse(...))
/// It can handle jaccard similarity scoring queries like the following:
/// > SELECT vector_distance_jaccard(embedding, ?) as d FROM t ORDER BY d LIMIT ?
#[derive(Debug)]
pub struct VectorSparseInvertedIndexMethod;

#[derive(Debug)]
pub struct VectorSparseInvertedIndexMethodAttachment {
    configuration: IndexMethodConfiguration,
    patterns: Vec<ast::Select>,
}

/// Whether a [`RowWrite`] adds a row to the backing indexes or removes it.
#[derive(Debug, Clone, Copy)]
enum RowWriteKind {
    Insert,
    Delete,
}

/// An insert or a delete of one row in the backing indexes. It writes the
/// inverted index row and the stats row of one component of the row's sparse
/// vector at a time.
#[derive(Debug)]
struct RowWrite {
    vector: Vector<'static>,
    /// The sum of the components of `vector`.
    sum: f64,
    rowid: i64,
    /// The index in `vector` of the component that the write is at.
    idx: usize,
    /// The key or row that `step` seeks or writes.
    key: ImmutableRecord,
    step: RowWriteStep,
}

#[derive(Debug, Clone, Copy)]
enum RowWriteStep {
    /// Seek `key` in the inverted index.
    SeekInverted,
    /// Insert `key` into the inverted index.
    InsertInverted,
    /// Move to the next inverted index row, which is the row to delete.
    NextInverted,
    /// Delete the inverted index row at the cursor.
    DeleteInverted,
    /// Seek `key` in the stats index.
    SeekStats,
    /// Read the stats row at the cursor and make the changed row.
    ReadStats,
    /// Write the stats row `key` and move to the next component.
    UpdateStats,
}

#[derive(Debug, PartialEq)]
struct FloatOrd(f64);

impl Eq for FloatOrd {}
impl PartialOrd for FloatOrd {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for FloatOrd {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Debug)]
struct ComponentStat {
    position: u32,
    cnt: i64,
    min: f64,
    max: f64,
}

fn parse_stat_row(record: Option<&ImmutableRecord>) -> Result<ComponentStat> {
    let Some(record) = record else {
        return Err(LimboError::Corrupt(
            "stats index corrupted: expected row".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Integer(position)) = record.get_value(0)? else {
        return Err(LimboError::Corrupt(
            "stats index corrupted: expected integer".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Integer(cnt)) = record.get_value(1)? else {
        return Err(LimboError::Corrupt(
            "stats index corrupted: expected integer".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Float(min)) = record.get_value(2)? else {
        return Err(LimboError::Corrupt(
            "stats index corrupted: expected float".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Float(max)) = record.get_value(3)? else {
        return Err(LimboError::Corrupt(
            "stats index corrupted: expected float".to_string(),
        ));
    };
    Ok(ComponentStat {
        position: position as u32,
        cnt,
        min: f64::from(min),
        max: f64::from(max),
    })
}
#[derive(Debug)]
struct ComponentRow {
    position: u32,
    sum: f64,
    rowid: i64,
}

fn parse_inverted_index_row(record: Option<&ImmutableRecord>) -> Result<ComponentRow> {
    let Some(record) = record else {
        return Err(LimboError::Corrupt(
            "inverted index corrupted: expected row".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Integer(position)) = record.get_value(0)? else {
        return Err(LimboError::Corrupt(
            "inverted index corrupted: expected integer".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Float(sum)) = record.get_value(1)? else {
        return Err(LimboError::Corrupt(
            "inverted index corrupted: expected float".to_string(),
        ));
    };
    let ValueRef::Numeric(Numeric::Integer(rowid)) = record.get_value(2)? else {
        return Err(LimboError::Corrupt(
            "inverted index corrupted: expected integer".to_string(),
        ));
    };
    Ok(ComponentRow {
        position: position as u32,
        sum: f64::from(sum),
        rowid,
    })
}

/// A search that `query_start` runs.
#[derive(Debug)]
struct Search {
    /// The query vector.
    vector: Vector<'static>,
    /// The sum of the components of `vector`.
    sum: f64,
    limit: i64,
    /// The stats rows of the query components found so far, with the value
    /// of each component in the query.
    query_components: Vec<(ComponentStat, f32)>,
    /// The components whose inverted index rows are not read yet, in the
    /// order of the scan.
    components: VecDeque<ComponentStat>,
    /// The rowids found in the inverted index.
    collected: HashSet<i64>,
    /// The smallest distances found, at most `limit` of them, with their rowids.
    distances: BTreeSet<(FloatOrd, i64)>,
    /// The rowids found in the rows of the current component, whose
    /// distance is not computed yet.
    current: VecDeque<i64>,
    step: SearchStep,
}

#[derive(Debug)]
enum SearchStep {
    /// Make the stats key of query component `idx`.
    CollectComponent { idx: usize },
    /// Seek `key`, the stats key of query component `idx`.
    SeekComponentStats { idx: usize, key: ImmutableRecord },
    /// Read the stats row of query component `idx` at the cursor.
    ReadComponentStats { idx: usize },
    /// Start the read of the inverted index rows of the next component.
    NextComponent,
    /// Seek `key`, the first inverted index key of `component`.
    SeekComponent {
        key: ImmutableRecord,
        component: u32,
        sum_threshold: Option<f64>,
    },
    /// Read the inverted index row at the cursor.
    ReadRow {
        component: u32,
        sum_threshold: Option<f64>,
    },
    /// Move to the next inverted index row.
    NextRow {
        component: u32,
        sum_threshold: Option<f64>,
    },
    /// Start the distance computation for the next rowid in `current`.
    NextCandidate,
    /// Seek `rowid` in the table.
    SeekCandidate { rowid: i64 },
    /// Compute the distance of the table row at the cursor.
    ReadCandidate { rowid: i64 },
}

#[derive(Debug, PartialEq)]
pub enum ScanOrder {
    DatasetFrequencyAsc,
    QueryWeightDesc,
}

pub struct VectorSparseInvertedIndexMethodCursor {
    configuration: IndexMethodConfiguration,
    delta: f64,
    scan_portion: f64,
    scan_order: ScanOrder,
    schema: BackingSchema,
    inverted_index_cursor: Option<Box<dyn CursorTrait>>,
    stats_cursor: Option<Box<dyn CursorTrait>>,
    main_btree: Option<Box<dyn CursorTrait>>,
    pending_store_ops: VecDeque<BackingStoreOp>,
    insert_state: Option<RowWrite>,
    delete_state: Option<RowWrite>,
    search_state: Option<Search>,
    search_result: VecDeque<(i64, f64)>,
}

impl IndexMethod for VectorSparseInvertedIndexMethod {
    fn attach(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        configuration: &IndexMethodConfiguration,
    ) -> Result<Arc<dyn IndexMethodAttachment>> {
        let column = crate::util::quote_identifier(&configuration.columns[0].name);
        let table = crate::util::quote_identifier(&configuration.table_name);
        let query_pattern1 = format!(
            "SELECT vector_distance_jaccard({column}, ?) as distance FROM {table} ORDER BY distance LIMIT ?"
        );
        let query_pattern2 = format!(
            "SELECT vector_distance_jaccard(?, {column}) as distance FROM {table} ORDER BY distance LIMIT ?"
        );
        Ok(Arc::new(VectorSparseInvertedIndexMethodAttachment {
            configuration: configuration.clone(),
            patterns: parse_patterns(dialect, &[&query_pattern1, &query_pattern2])?,
        }))
    }
}

impl IndexMethodAttachment for VectorSparseInvertedIndexMethodAttachment {
    fn rename_table(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        to: &str,
    ) -> Result<Arc<dyn IndexMethodAttachment>> {
        let mut configuration = self.configuration.clone();
        configuration.table_name = to.to_string();
        VectorSparseInvertedIndexMethod.attach(dialect, &configuration)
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
        let mut configuration = self.configuration.clone();
        configuration.columns[0].name = to.to_string();
        VectorSparseInvertedIndexMethod
            .attach(dialect, &configuration)
            .map(Some)
    }

    fn definition<'a>(&'a self) -> IndexMethodDefinition<'a> {
        IndexMethodDefinition {
            method_name: TOY_VECTOR_SPARSE_IVF_INDEX_METHOD_NAME,
            table_name: &self.configuration.table_name,
            index_name: &self.configuration.index_name,
            patterns: self.patterns.as_slice(),
            backing_btree: false,
            results_materialized: true,
            mvcc_support: super::IndexMethodMvccSupport::TransactionalBackingStore,
        }
    }
    fn init(&self) -> Result<Box<dyn IndexMethodCursor>> {
        Ok(Box::new(VectorSparseInvertedIndexMethodCursor::new(
            self.configuration.clone(),
        )))
    }

    fn backing_schema(&self) -> BackingSchema {
        backing_schema(&self.configuration)
    }
}

impl VectorSparseInvertedIndexMethodCursor {
    pub fn new(configuration: IndexMethodConfiguration) -> Self {
        let schema = backing_schema(&configuration);
        let delta = match configuration.parameters.get("delta") {
            Some(&Value::Numeric(Numeric::Float(delta))) => f64::from(delta),
            _ => 0.0,
        };
        let scan_portion = match configuration.parameters.get("scan_portion") {
            Some(&Value::Numeric(Numeric::Float(scan_portion))) => f64::from(scan_portion),
            _ => 1.0,
        };
        let scan_order = match configuration.parameters.get("scan_order") {
            Some(Value::Text(scan_order)) if scan_order.as_str() == "dataset_frequency_asc" => {
                ScanOrder::DatasetFrequencyAsc
            }
            Some(Value::Text(scan_order)) if scan_order.as_str() == "query_weight_desc" => {
                ScanOrder::QueryWeightDesc
            }
            _ => ScanOrder::QueryWeightDesc,
        };
        Self {
            configuration,
            delta,
            scan_portion,
            scan_order,
            schema,
            inverted_index_cursor: None,
            stats_cursor: None,
            main_btree: None,
            pending_store_ops: VecDeque::new(),
            search_result: VecDeque::new(),
            insert_state: None,
            delete_state: None,
            search_state: None,
        }
    }

    fn drive_pending_store_ops(&mut self) -> IOResultOr<()> {
        while let Some(op) = self.pending_store_ops.front_mut() {
            return_if_io!(op.step());
            self.pending_store_ops.pop_front();
        }
        Ok(IOResult::Done(()))
    }

    fn open_store_cursors(&mut self, context: &IndexMethodContext) -> Result<()> {
        self.inverted_index_cursor = Some(open_store_cursor(context, &self.schema.indexes[0])?);
        self.stats_cursor = Some(open_store_cursor(context, &self.schema.indexes[1])?);
        Ok(())
    }
}

fn backing_schema(configuration: &IndexMethodConfiguration) -> BackingSchema {
    let columns = configuration
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    BackingSchema::new(
        Vec::new(),
        vec![
            BackingIndex::on_table(
                &configuration.table_name,
                format!("{}_inverted_index", configuration.index_name),
                columns.clone(),
                // component, length, rowid
                vec![key_info(), key_info(), key_info()],
            ),
            BackingIndex::on_table(
                &configuration.table_name,
                format!("{}_stats", configuration.index_name),
                columns,
                // component
                vec![key_info()],
            ),
        ],
    )
}

fn open_store_cursor(
    context: &IndexMethodContext,
    index: &BackingIndex,
) -> Result<Box<dyn CursorTrait>> {
    context
        .backing_store(index)?
        .ok_or_else(|| {
            LimboError::InternalError(format!("backing store {} not found", index.name))
        })?
        .open_cursor()
}

fn key_info() -> KeyInfo {
    KeyInfo {
        collation: CollationSeq::BINARY,
        sort_order: SortOrder::Asc,
        nulls_order: None,
    }
}

impl IndexMethodCursor for VectorSparseInvertedIndexMethodCursor {
    fn create(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending_store_ops.is_empty() {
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
        self.main_btree = Some(context.open_table_cursor(&self.configuration.table_name)?);
        Ok(IOResult::Done(()))
    }

    fn open_write(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        self.open_store_cursors(context)?;
        Ok(IOResult::Done(()))
    }

    fn stage_statement_commit(&mut self, _context: &IndexMethodContext) -> IOResultOr<()> {
        Ok(IOResult::Done(()))
    }

    fn abort_statement(&mut self, _context: &IndexMethodContext) {}

    fn on_transaction_committed(&mut self, _context: &IndexMethodContext) {}

    fn on_transaction_rolled_back(&mut self, _context: &IndexMethodContext) {}

    fn on_savepoint_rolled_back(&mut self, _context: &IndexMethodContext) {}

    fn close(&mut self, _context: &IndexMethodContext) {
        self.inverted_index_cursor = None;
        self.stats_cursor = None;
        self.main_btree = None;
    }

    fn insert(&mut self, values: &[Register]) -> IOResultOr<()> {
        let Some(inverted_cursor) = &mut self.inverted_index_cursor else {
            return Err(
                LimboError::InternalError("inverted cursor must be opened".to_string()).into(),
            );
        };
        let Some(stats_cursor) = &mut self.stats_cursor else {
            return Err(
                LimboError::InternalError("stats cursor must be opened".to_string()).into(),
            );
        };
        write_row(
            &mut self.insert_state,
            RowWriteKind::Insert,
            values,
            inverted_cursor,
            stats_cursor,
        )
    }

    fn delete(&mut self, values: &[Register]) -> IOResultOr<()> {
        let Some(cursor) = &mut self.inverted_index_cursor else {
            return Err(LimboError::InternalError("cursor must be opened".to_string()).into());
        };
        let Some(stats_cursor) = &mut self.stats_cursor else {
            return Err(
                LimboError::InternalError("stats cursor must be opened".to_string()).into(),
            );
        };
        write_row(
            &mut self.delete_state,
            RowWriteKind::Delete,
            values,
            cursor,
            stats_cursor,
        )
    }

    fn query_start(&mut self, values: &[Register]) -> IOResultOr<bool> {
        let Some(inverted) = &mut self.inverted_index_cursor else {
            return Err(LimboError::InternalError("cursor must be opened".to_string()).into());
        };
        let Some(stats) = &mut self.stats_cursor else {
            return Err(LimboError::InternalError("cursor must be opened".to_string()).into());
        };
        let Some(main) = &mut self.main_btree else {
            return Err(LimboError::InternalError("cursor must be opened".to_string()).into());
        };
        let search = match &mut self.search_state {
            Some(search) => search,
            search @ None => search.insert(Search::start(values)?),
        };
        loop {
            tracing::debug!("query_state: {:?}", search);
            match &search.step {
                SearchStep::CollectComponent { idx } => {
                    let idx = *idx;
                    let query = search.vector.as_f32_sparse();
                    if idx == query.idx.len() {
                        let mut components = std::mem::take(&mut search.query_components);
                        match self.scan_order {
                            ScanOrder::DatasetFrequencyAsc => {
                                // order by cnt ASC in order to check low-cardinality components first
                                components.sort_by_key(|(c, _)| c.cnt);
                            }
                            ScanOrder::QueryWeightDesc => {
                                // order by weight DESC in order to check high-impact components first
                                components
                                    .sort_by_key(|(_, w)| std::cmp::Reverse(FloatOrd(*w as f64)));
                            }
                        }
                        let take = (components.len() as f64 * self.scan_portion).ceil() as usize;
                        search.components =
                            components.into_iter().take(take).map(|(c, _)| c).collect();

                        tracing::debug!(
                            "query_start: components: {:?}, delta: {}, scan_portion: {}, scan_order: {:?}",
                            search.components,
                            self.delta,
                            self.scan_portion,
                            self.scan_order,
                        );
                        search.step = SearchStep::NextComponent;
                        continue;
                    }
                    let key =
                        ImmutableRecord::from_values(&[Value::from_i64(query.idx[idx] as i64)], 1)?;
                    search.step = SearchStep::SeekComponentStats { idx, key };
                }
                SearchStep::SeekComponentStats { idx, key } => {
                    let result = return_if_io!(stats.seek(
                        SeekKey::IndexKey(key.as_record_ref()),
                        SeekOp::GE { eq_only: true },
                    ));
                    search.step = match result {
                        SeekResult::Found => SearchStep::ReadComponentStats { idx: *idx },
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            SearchStep::CollectComponent { idx: *idx + 1 }
                        }
                    };
                }
                SearchStep::ReadComponentStats { idx } => {
                    let idx = *idx;
                    let record = return_if_io!(stats.record());
                    let value = search.vector.as_f32_sparse().values[idx];
                    let component = parse_stat_row(record)?;
                    search.query_components.push((component, value));
                    search.step = SearchStep::CollectComponent { idx: idx + 1 };
                }
                SearchStep::NextComponent => {
                    let Some(component) = search.components.front() else {
                        self.search_result =
                            search.distances.iter().map(|(d, i)| (*i, d.0)).collect();
                        // The next query_start on this cursor, for the next
                        // outer row of a correlated subquery, starts a new search.
                        self.search_state = None;
                        return Ok(IOResult::Done(!self.search_result.is_empty()));
                    };
                    let position = component.position;
                    // we estimate jaccard distance with the following approach:
                    // J = min(L, M1 + M2 + ... + Mr) / (Q + N - min(L, M1 + M2 + ... + Mr))
                    // so we want J > best + delta; define M1 + M2 + ... + Mr = M
                    // J = min(L, M) / (Q + L - min(L, M)) > best + delta
                    // we need to consider two cases:
                    // 1. L < M: J = L / (Q + L - L) > best + delta => L > (best + delta) * Q
                    // 2. L > M: J = M / (Q + L - M) > best + delta => M > (best + delta) * (Q + L - M) => L < M / (best + delta) - (Q - M)
                    // so we have two intervals: [(best + delta) * Q .. M] and [M .. M / (best + delta) - (Q - M)]
                    // to simplify code for now we will pick upper bound from second range if it is not degenerate, otherwise check first range
                    let m = search
                        .components
                        .iter()
                        .map(|c| c.max)
                        .sum::<f64>()
                        .min(search.sum);
                    let mut sum_threshold = None;
                    if search.distances.len() >= search.limit as usize {
                        if let Some((max_threshold, _)) = search.distances.last() {
                            let best = 1.0 - max_threshold.0;
                            let delta = self.delta;
                            let q = search.sum;

                            if best > 0.0 {
                                let first_range_l = (best + delta) * q;
                                let second_range_r = m / (best + delta) - (q - m);
                                if m <= second_range_r {
                                    sum_threshold = Some(second_range_r);
                                } else if first_range_l <= m {
                                    sum_threshold = Some(m);
                                } else {
                                    sum_threshold = Some(-1.0);
                                }
                                tracing::debug!(
                                    "sum_threshold={:?}, max_threshold={}, remained_sum={}, sum={}, components={:?}",
                                    sum_threshold,
                                    best,
                                    m,
                                    search.sum,
                                    search.components
                                );
                            }
                        }
                    }
                    search.components.pop_front();
                    let key = ImmutableRecord::from_values(&[Value::from_i64(position as i64)], 1)?;
                    search.step = SearchStep::SeekComponent {
                        key,
                        component: position,
                        sum_threshold,
                    };
                }
                SearchStep::SeekComponent {
                    key,
                    component,
                    sum_threshold,
                } => {
                    let result = return_if_io!(inverted.seek(
                        SeekKey::IndexKey(key.as_record_ref()),
                        SeekOp::GE { eq_only: false },
                    ));
                    let (component, sum_threshold) = (*component, *sum_threshold);
                    search.step = match result {
                        SeekResult::Found => SearchStep::ReadRow {
                            component,
                            sum_threshold,
                        },
                        SeekResult::TryAdvance | SeekResult::NotFound => SearchStep::NextRow {
                            component,
                            sum_threshold,
                        },
                    };
                }
                SearchStep::ReadRow {
                    component,
                    sum_threshold,
                } => {
                    let (component, sum_threshold) = (*component, *sum_threshold);
                    let record = return_if_io!(inverted.record());
                    let row = parse_inverted_index_row(record)?;
                    if row.position != component
                        || sum_threshold.is_some_and(|threshold| row.sum > threshold)
                    {
                        search.current.make_contiguous().sort_unstable();
                        search.step = SearchStep::NextCandidate;
                        continue;
                    }
                    if search.collected.insert(row.rowid) {
                        search.current.push_back(row.rowid);
                    }
                    search.step = SearchStep::NextRow {
                        component,
                        sum_threshold,
                    };
                }
                SearchStep::NextRow {
                    component,
                    sum_threshold,
                } => {
                    let (component, sum_threshold) = (*component, *sum_threshold);
                    return_if_io!(inverted.next());
                    if !inverted.has_record() {
                        search.current.make_contiguous().sort_unstable();
                        search.step = SearchStep::NextCandidate;
                    } else {
                        search.step = SearchStep::ReadRow {
                            component,
                            sum_threshold,
                        };
                    }
                }
                SearchStep::NextCandidate => {
                    search.step = match search.current.pop_front() {
                        Some(rowid) => SearchStep::SeekCandidate { rowid },
                        None => SearchStep::NextComponent,
                    };
                }
                SearchStep::SeekCandidate { rowid } => {
                    let rowid = *rowid;
                    let k = SeekKey::TableRowId(rowid);
                    let result = return_if_io!(main.seek(k, SeekOp::GE { eq_only: true }));
                    if !matches!(result, SeekResult::Found) {
                        return Err(LimboError::Corrupt(
                            "vector_sparse_ivf corrupted: unable to find rowid in main table"
                                .to_string(),
                        )
                        .into());
                    };
                    search.step = SearchStep::ReadCandidate { rowid };
                }
                SearchStep::ReadCandidate { rowid } => {
                    let rowid = *rowid;
                    let record = return_if_io!(main.record());
                    if let Some(record) = record {
                        let column_idx = self.configuration.columns[0].pos_in_table;
                        let ValueRef::Blob(data) = record.get_value(column_idx)? else {
                            return Err(LimboError::InternalError(
                                "table column value must be sparse vector".to_string(),
                            )
                            .into());
                        };
                        let data = Vector::from_slice_owned(data)?;
                        if !matches!(data.vector_type, VectorType::Float32Sparse) {
                            return Err(LimboError::InternalError(
                                "table column value must be sparse vector".to_string(),
                            )
                            .into());
                        }
                        let Some(arg) = values[1].get_value().to_blob() else {
                            return Err(LimboError::InternalError(
                                "first value must be sparse vector".to_string(),
                            )
                            .into());
                        };
                        let arg = Vector::from_slice_owned(arg)?;
                        if !matches!(arg.vector_type, VectorType::Float32Sparse) {
                            return Err(LimboError::InternalError(
                                "first value must be sparse vector".to_string(),
                            )
                            .into());
                        }
                        tracing::debug!(
                            "vector: {:?}, query: {:?}",
                            data.as_f32_sparse(),
                            arg.as_f32_sparse()
                        );
                        let distance = operations::jaccard::vector_distance_jaccard(&data, &arg)?;
                        search.distances.insert((FloatOrd(distance), rowid));
                        if search.distances.len() > search.limit as usize {
                            let _ = search.distances.pop_last();
                        }
                    }
                    search.step = SearchStep::NextCandidate;
                }
            }
        }
    }

    fn query_rowid(&mut self) -> IOResultOr<Option<i64>> {
        let Some(result) = self.search_result.front() else {
            return Err(LimboError::InternalError(
                "search_result must not be empty when query_rowid is called".to_string(),
            )
            .into());
        };
        Ok(IOResult::Done(Some(result.0)))
    }

    fn query_column(&mut self, _: usize) -> IOResultOr<Value> {
        let Some(result) = self.search_result.front() else {
            return Err(LimboError::InternalError(
                "search_result must not be empty when query_column is called".to_string(),
            )
            .into());
        };
        Ok(IOResult::Done(Value::from_f64(result.1)))
    }

    fn query_next(&mut self) -> IOResultOr<bool> {
        let _ = self.search_result.pop_front();
        Ok(IOResult::Done(!self.search_result.is_empty()))
    }
}

/// Writes the row in `values` (the sparse vector and the rowid) to the
/// backing indexes, or removes it, continuing the write in `state`.
fn write_row(
    state: &mut Option<RowWrite>,
    kind: RowWriteKind,
    values: &[Register],
    inverted_cursor: &mut Box<dyn CursorTrait>,
    stats_cursor: &mut Box<dyn CursorTrait>,
) -> IOResultOr<()> {
    if state.is_none() {
        *state = RowWrite::start(values, kind)?;
    }
    while let Some(write) = state {
        tracing::debug!("{:?}: {:?}", kind, write);
        match write.step {
            RowWriteStep::SeekInverted => {
                let result = return_if_io!(inverted_cursor.seek(
                    SeekKey::IndexKey(write.key.as_record_ref()),
                    SeekOp::GE { eq_only: true },
                ));
                write.step = match (kind, result) {
                    (RowWriteKind::Insert, _) => RowWriteStep::InsertInverted,
                    (RowWriteKind::Delete, SeekResult::Found) => RowWriteStep::DeleteInverted,
                    (RowWriteKind::Delete, SeekResult::TryAdvance) => RowWriteStep::NextInverted,
                    (RowWriteKind::Delete, SeekResult::NotFound) => {
                        return Err(
                            LimboError::Corrupt("inverted index corrupted".to_string()).into()
                        );
                    }
                };
            }
            RowWriteStep::InsertInverted => {
                return_if_io!(
                    inverted_cursor.insert(&BTreeKey::IndexKey(write.key.as_record_ref()))
                );
                write.key =
                    ImmutableRecord::from_values(&[Value::from_i64(write.position() as i64)], 1)?;
                write.step = RowWriteStep::SeekStats;
            }
            RowWriteStep::NextInverted => {
                return_if_io!(inverted_cursor.next());
                if !inverted_cursor.has_record() {
                    return Err(LimboError::Corrupt("inverted index corrupted".to_string()).into());
                }
                write.step = RowWriteStep::DeleteInverted;
            }
            RowWriteStep::DeleteInverted => {
                return_if_io!(inverted_cursor.delete());
                write.key =
                    ImmutableRecord::from_values(&[Value::from_i64(write.position() as i64)], 1)?;
                write.step = RowWriteStep::SeekStats;
            }
            RowWriteStep::SeekStats => {
                let result = return_if_io!(stats_cursor.seek(
                    SeekKey::IndexKey(write.key.as_record_ref()),
                    SeekOp::GE { eq_only: true },
                ));
                match (kind, result) {
                    (_, SeekResult::Found) => write.step = RowWriteStep::ReadStats,
                    (RowWriteKind::Insert, SeekResult::NotFound | SeekResult::TryAdvance) => {
                        let value = write.value();
                        write.key = write.stats_row(1, value, value)?;
                        write.step = RowWriteStep::UpdateStats;
                    }
                    (RowWriteKind::Delete, SeekResult::NotFound | SeekResult::TryAdvance) => {
                        return Err(LimboError::Corrupt(
                            "stats index corrupted: can't find component row".to_string(),
                        )
                        .into());
                    }
                }
            }
            RowWriteStep::ReadStats => {
                let record = return_if_io!(stats_cursor.record());
                let component = parse_stat_row(record)?;
                let value = write.value();
                write.key = match kind {
                    RowWriteKind::Insert => write.stats_row(
                        component.cnt + 1,
                        value.min(component.min),
                        value.max(component.max),
                    )?,
                    RowWriteKind::Delete => {
                        write.stats_row(component.cnt - 1, component.min, component.max)?
                    }
                };
                write.step = RowWriteStep::UpdateStats;
            }
            RowWriteStep::UpdateStats => {
                return_if_io!(stats_cursor.insert(&BTreeKey::IndexKey(write.key.as_record_ref())));
                write.idx += 1;
                match write.vector.as_f32_sparse().idx.get(write.idx) {
                    Some(&position) => {
                        write.key = inverted_index_key(position, write.sum, write.rowid)?;
                        write.step = RowWriteStep::SeekInverted;
                    }
                    None => *state = None,
                }
            }
        }
    }
    Ok(IOResult::Done(()))
}

impl RowWrite {
    /// Starts the write of the row in `values`. Returns `None` when the
    /// vector has no components, because then there is nothing to write.
    fn start(values: &[Register], kind: RowWriteKind) -> Result<Option<Self>> {
        let Some(vector) = values[0].get_value().to_blob() else {
            return Err(LimboError::InternalError(
                "first value must be sparse vector".to_string(),
            ));
        };
        let vector = Vector::from_slice_owned(vector)?;
        if !matches!(vector.vector_type, VectorType::Float32Sparse) {
            return Err(LimboError::InternalError(
                "first value must be sparse vector".to_string(),
            ));
        }
        let Some(rowid) = values[1].get_value().as_int() else {
            return Err(LimboError::InternalError(
                "second value must be i64 rowid".to_string(),
            ));
        };
        let sum = vector.as_f32_sparse().values.iter().sum::<f32>() as f64;
        if matches!(kind, RowWriteKind::Insert) && sum.is_nan() {
            return Err(LimboError::InvalidArgument(
                "sparse vector index: the sum of the components is NaN".to_string(),
            ));
        }
        let Some(&position) = vector.as_f32_sparse().idx.first() else {
            return Ok(None);
        };
        let key = inverted_index_key(position, sum, rowid)?;
        Ok(Some(Self {
            vector,
            sum,
            rowid,
            idx: 0,
            key,
            step: RowWriteStep::SeekInverted,
        }))
    }

    /// The position of the current component.
    fn position(&self) -> u32 {
        self.vector.as_f32_sparse().idx[self.idx]
    }

    /// The value of the current component.
    fn value(&self) -> f64 {
        self.vector.as_f32_sparse().values[self.idx] as f64
    }

    /// The stats row of the current component.
    fn stats_row(&self, cnt: i64, min: f64, max: f64) -> Result<ImmutableRecord> {
        tracing::debug!(
            "update stats: {} (cnt={}, min={}, max={})",
            self.position(),
            cnt,
            min,
            max,
        );
        ImmutableRecord::from_values(
            &[
                Value::from_i64(self.position() as i64),
                Value::from_i64(cnt),
                Value::from_f64(min),
                Value::from_f64(max),
            ],
            4,
        )
    }
}

/// The inverted index key of component `position` of the row `rowid`.
fn inverted_index_key(position: u32, sum: f64, rowid: i64) -> Result<ImmutableRecord> {
    ImmutableRecord::from_values(
        &[
            Value::from_i64(position as i64),
            Value::from_f64(sum),
            Value::from_i64(rowid),
        ],
        3,
    )
}

impl Search {
    /// Starts the search for the query in `values`: the sparse vector is
    /// `values[1]` and the limit is `values[2]`.
    fn start(values: &[Register]) -> Result<Self> {
        let Some(vector) = values[1].get_value().to_blob() else {
            return Err(LimboError::InternalError(
                "first value must be sparse vector".to_string(),
            ));
        };
        let Some(limit) = values[2].get_value().as_int() else {
            return Err(LimboError::InternalError(
                "second value must be i64 limit parameter".to_string(),
            ));
        };
        let vector = Vector::from_slice_owned(vector)?;
        if !matches!(vector.vector_type, VectorType::Float32Sparse) {
            return Err(LimboError::InternalError(
                "first value must be sparse vector".to_string(),
            ));
        }
        let sum = vector.as_f32_sparse().values.iter().sum::<f32>() as f64;
        Ok(Self {
            vector,
            sum,
            limit,
            query_components: Vec::new(),
            components: VecDeque::new(),
            collected: HashSet::default(),
            distances: BTreeSet::new(),
            current: VecDeque::new(),
            step: SearchStep::CollectComponent { idx: 0 },
        })
    }
}
