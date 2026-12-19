use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
};

use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};

use crate::{
    index_method::FloatOrd,
    return_if_io,
    storage::btree::{BTreeKey, CursorTrait},
    types::{IOResult, IOResultOr, ImmutableRecord, SeekKey, SeekOp, SeekResult},
    vector::{
        parse_vector,
        vector_types::{Vector, VectorType},
    },
    Result, ValueRef,
};

use super::codec::{
    validate_dense_vector, vector_from_blob, DiskAnnCompression, DiskAnnMeta, DiskAnnMetric,
    DiskAnnNode, DiskAnnParams, META_ROWID,
};

#[derive(Debug)]
pub(super) struct InsertState {
    rowid: i64,
    raw_dims: u32,
    raw_type: VectorType,
    graph_blob: Vec<u8>,
    meta: DiskAnnMeta,
    was_tombstoned: bool,
    was_live: bool,
    node_cache: HashMap<i64, DiskAnnNode>,
    new_neighbors: Vec<i64>,
    backlink_idx: usize,
    backlink_node: Option<(i64, DiskAnnNode)>,
    missing_neighbors: VecDeque<i64>,
    pending_record: Option<ImmutableRecord>,
    step: InsertStep,
}

#[derive(Debug)]
enum InsertStep {
    SeekMeta,
    ReadMeta,
    SeekExistingNode,
    ReadExistingNode,
    RunBeamSearch(Box<BeamSearchState>),
    SeekWriteNewNode,
    InsertNewNode,
    NextBacklink,
    SeekBacklinkNode(i64),
    ReadBacklinkNode(i64),
    PrepareBacklink,
    SeekMissingNeighbor(i64),
    ReadMissingNeighbor(i64),
    SeekWriteBacklink(i64),
    InsertBacklink(i64),
    SeekWriteMeta,
    InsertMeta,
}

impl InsertState {
    pub(super) fn new(
        rowid: i64,
        raw_dims: u32,
        raw_type: VectorType,
        graph_blob: Vec<u8>,
    ) -> Self {
        Self {
            rowid,
            raw_dims,
            raw_type,
            graph_blob,
            meta: DiskAnnMeta::default(),
            was_tombstoned: false,
            was_live: false,
            node_cache: HashMap::default(),
            new_neighbors: Vec::new(),
            backlink_idx: 0,
            backlink_node: None,
            missing_neighbors: VecDeque::new(),
            pending_record: None,
            step: InsertStep::SeekMeta,
        }
    }

    pub(super) fn step(
        &mut self,
        params: &DiskAnnParams,
        meta_cursor: &mut Box<dyn CursorTrait>,
        nodes_cursor: &mut Box<dyn CursorTrait>,
    ) -> IOResultOr<()> {
        loop {
            match &mut self.step {
                InsertStep::SeekMeta => {
                    let result = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = InsertStep::ReadMeta,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            self.meta = DiskAnnMeta {
                                dims: self.raw_dims,
                                vector_type: Some(self.raw_type),
                                entry_rowid: None,
                                live_count: 0,
                                tombstone_count: 0,
                            };
                            self.step = InsertStep::SeekExistingNode;
                        }
                    }
                }
                InsertStep::ReadMeta => {
                    let record = return_if_io!(meta_cursor.record());
                    self.meta = DiskAnnMeta::from_record(record)?;
                    if let Some(expected_type) = self.meta.vector_type {
                        if expected_type != self.raw_type {
                            return Err(crate::LimboError::ConversionError(
                                "diskann vectors must have the same type".to_string(),
                            )
                            .into());
                        }
                    } else {
                        self.meta.vector_type = Some(self.raw_type);
                    }
                    if self.meta.dims != 0 && self.meta.dims != self.raw_dims {
                        return Err(crate::LimboError::ConversionError(format!(
                            "diskann vector dimension mismatch: expected {}, got {}",
                            self.meta.dims, self.raw_dims
                        ))
                        .into());
                    }
                    self.meta.dims = self.raw_dims;
                    self.step = InsertStep::SeekExistingNode;
                }
                InsertStep::SeekExistingNode => {
                    let result = return_if_io!(nodes_cursor.seek(
                        SeekKey::TableRowId(self.rowid),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = InsertStep::ReadExistingNode,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            self.start_search_or_write(params)?;
                        }
                    }
                }
                InsertStep::ReadExistingNode => {
                    let record = return_if_io!(nodes_cursor.record());
                    let existing = DiskAnnNode::from_record(record)?;
                    if existing.is_deleted {
                        self.was_tombstoned = true;
                    } else {
                        self.was_live = true;
                    }
                    self.start_search_or_write(params)?;
                }
                InsertStep::RunBeamSearch(beam) => {
                    return_if_io!(beam.step(nodes_cursor));
                    let finished = match std::mem::replace(&mut self.step, InsertStep::NextBacklink)
                    {
                        InsertStep::RunBeamSearch(b) => b,
                        _ => unreachable!(),
                    };
                    self.node_cache = finished.node_cache;
                    let candidates: Vec<(i64, FloatOrd, &[u8])> = finished
                        .live_results
                        .iter()
                        .filter(|&&(_, id)| id != self.rowid)
                        .filter_map(|&(dist, id)| {
                            self.node_cache
                                .get(&id)
                                .map(|n| (id, dist, n.vector_blob.as_slice()))
                        })
                        .collect();
                    self.new_neighbors = robust_prune(
                        &self.graph_blob,
                        &candidates,
                        params.metric,
                        params.alpha,
                        params.max_degree,
                    )?;
                    let new_node = DiskAnnNode {
                        is_deleted: false,
                        vector_blob: self.graph_blob.clone(),
                        neighbors: self.new_neighbors.clone(),
                    };
                    self.pending_record = Some(new_node.to_record()?);
                    self.node_cache.insert(self.rowid, new_node);
                    self.step = InsertStep::SeekWriteNewNode;
                }
                InsertStep::SeekWriteNewNode => {
                    let _ = return_if_io!(nodes_cursor.seek(
                        SeekKey::TableRowId(self.rowid),
                        SeekOp::GE { eq_only: true },
                    ));
                    self.step = InsertStep::InsertNewNode;
                }
                InsertStep::InsertNewNode => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending new node record must exist");
                    return_if_io!(
                        nodes_cursor.insert(&BTreeKey::TableRowId((self.rowid, Some(record))))
                    );
                    self.pending_record = None;
                    self.step = InsertStep::NextBacklink;
                }
                InsertStep::NextBacklink => {
                    if self.backlink_idx >= self.new_neighbors.len() {
                        self.finalize_meta()?;
                        self.step = InsertStep::SeekWriteMeta;
                        continue;
                    }
                    let nb_id = self.new_neighbors[self.backlink_idx];
                    if let Some(cached) = self.node_cache.get(&nb_id).cloned() {
                        self.backlink_node = Some((nb_id, cached));
                        self.step = InsertStep::PrepareBacklink;
                    } else {
                        self.step = InsertStep::SeekBacklinkNode(nb_id);
                    }
                }
                InsertStep::SeekBacklinkNode(nb_id) => {
                    let nb_id = *nb_id;
                    let result =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(nb_id), SeekOp::GE { eq_only: true }));
                    match result {
                        SeekResult::Found => self.step = InsertStep::ReadBacklinkNode(nb_id),
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            self.backlink_idx += 1;
                            self.step = InsertStep::NextBacklink;
                        }
                    }
                }
                InsertStep::ReadBacklinkNode(nb_id) => {
                    let nb_id = *nb_id;
                    let record = return_if_io!(nodes_cursor.record());
                    let node = DiskAnnNode::from_record(record)?;
                    self.node_cache.insert(nb_id, node.clone());
                    self.backlink_node = Some((nb_id, node));
                    self.step = InsertStep::PrepareBacklink;
                }
                InsertStep::PrepareBacklink => {
                    let (nb_id, mut nb_node) = self
                        .backlink_node
                        .take()
                        .expect("backlink_node must be populated");
                    if nb_node.is_deleted || nb_node.neighbors.contains(&self.rowid) {
                        self.backlink_idx += 1;
                        self.step = InsertStep::NextBacklink;
                        continue;
                    }
                    nb_node.neighbors.push(self.rowid);
                    if nb_node.neighbors.len() <= params.max_degree {
                        self.pending_record = Some(nb_node.to_record()?);
                        self.node_cache.insert(nb_id, nb_node);
                        self.step = InsertStep::SeekWriteBacklink(nb_id);
                        continue;
                    }
                    self.missing_neighbors.clear();
                    let mut queued = HashSet::default();
                    for &n_id in &nb_node.neighbors {
                        if !self.node_cache.contains_key(&n_id) && queued.insert(n_id) {
                            self.missing_neighbors.push_back(n_id);
                        }
                    }
                    self.backlink_node = Some((nb_id, nb_node));
                    if let Some(missing) = self.missing_neighbors.pop_front() {
                        self.step = InsertStep::SeekMissingNeighbor(missing);
                    } else {
                        self.prune_and_stage_backlink(params)?;
                    }
                }
                InsertStep::SeekMissingNeighbor(id) => {
                    let id = *id;
                    let result =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(id), SeekOp::GE { eq_only: true }));
                    match result {
                        SeekResult::Found => self.step = InsertStep::ReadMissingNeighbor(id),
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            if let Some(next_id) = self.missing_neighbors.pop_front() {
                                self.step = InsertStep::SeekMissingNeighbor(next_id);
                            } else {
                                self.prune_and_stage_backlink(params)?;
                            }
                        }
                    }
                }
                InsertStep::ReadMissingNeighbor(id) => {
                    let id = *id;
                    let record = return_if_io!(nodes_cursor.record());
                    let node = DiskAnnNode::from_record(record)?;
                    self.node_cache.insert(id, node);
                    if let Some(next_id) = self.missing_neighbors.pop_front() {
                        self.step = InsertStep::SeekMissingNeighbor(next_id);
                    } else {
                        self.prune_and_stage_backlink(params)?;
                    }
                }
                InsertStep::SeekWriteBacklink(nb_id) => {
                    let nb_id = *nb_id;
                    let _ =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(nb_id), SeekOp::GE { eq_only: true }));
                    self.step = InsertStep::InsertBacklink(nb_id);
                }
                InsertStep::InsertBacklink(nb_id) => {
                    let nb_id = *nb_id;
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending backlink record must exist");
                    return_if_io!(nodes_cursor.insert(&BTreeKey::TableRowId((nb_id, Some(record)))));
                    self.pending_record = None;
                    self.backlink_idx += 1;
                    self.step = InsertStep::NextBacklink;
                }
                InsertStep::SeekWriteMeta => {
                    let _ = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    self.step = InsertStep::InsertMeta;
                }
                InsertStep::InsertMeta => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending meta record must exist");
                    return_if_io!(
                        meta_cursor.insert(&BTreeKey::TableRowId((META_ROWID, Some(record))))
                    );
                    self.pending_record = None;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    fn start_search_or_write(&mut self, params: &DiskAnnParams) -> Result<()> {
        let should_search = match self.meta.entry_rowid {
            None => false,
            Some(entry) if entry == self.rowid && self.meta.live_count == 0 => false,
            Some(_) => true,
        };
        if !should_search {
            self.meta.entry_rowid = Some(self.rowid);
            let new_node = DiskAnnNode {
                is_deleted: false,
                vector_blob: self.graph_blob.clone(),
                neighbors: Vec::new(),
            };
            self.pending_record = Some(new_node.to_record()?);
            self.step = InsertStep::SeekWriteNewNode;
            return Ok(());
        }
        let entry = self.meta.entry_rowid.expect("checked above");
        let beam_width = params.search_list_size.max(params.max_degree);
        let beam = BeamSearchState::new(
            self.graph_blob.clone(),
            entry,
            beam_width,
            params.metric,
            true,
        );
        self.step = InsertStep::RunBeamSearch(Box::new(beam));
        Ok(())
    }

    fn prune_and_stage_backlink(&mut self, params: &DiskAnnParams) -> Result<()> {
        let (nb_id, mut nb_node) = self
            .backlink_node
            .take()
            .expect("backlink_node must be set for pruning");
        let nb_vec = vector_from_blob(&nb_node.vector_blob)?;
        let mut candidates: Vec<(i64, FloatOrd, &[u8])> =
            Vec::with_capacity(nb_node.neighbors.len());
        let mut seen = HashSet::default();
        for &n_id in &nb_node.neighbors {
            if n_id == nb_id || !seen.insert(n_id) {
                continue;
            }
            if let Some(n_node) = self.node_cache.get(&n_id) {
                if n_node.is_deleted {
                    continue;
                }
                let n_vec = vector_from_blob(&n_node.vector_blob)?;
                let dist = FloatOrd(params.metric.distance(&nb_vec, &n_vec)?);
                candidates.push((n_id, dist, n_node.vector_blob.as_slice()));
            }
        }
        nb_node.neighbors = robust_prune(
            &nb_node.vector_blob,
            &candidates,
            params.metric,
            params.alpha,
            params.max_degree,
        )?;
        self.pending_record = Some(nb_node.to_record()?);
        self.node_cache.insert(nb_id, nb_node);
        self.step = InsertStep::SeekWriteBacklink(nb_id);
        Ok(())
    }

    fn finalize_meta(&mut self) -> Result<()> {
        if !self.was_live {
            self.meta.live_count = self.meta.live_count.saturating_add(1);
        }
        if self.was_tombstoned {
            self.meta.tombstone_count = self.meta.tombstone_count.saturating_sub(1);
        }
        let entry_is_deleted = self
            .meta
            .entry_rowid
            .and_then(|id| self.node_cache.get(&id))
            .is_some_and(|n| n.is_deleted);
        if self.meta.entry_rowid.is_none() || entry_is_deleted {
            self.meta.entry_rowid = Some(self.rowid);
        }
        self.pending_record = Some(self.meta.to_record()?);
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct DeleteState {
    rowid: i64,
    pending_record: Option<ImmutableRecord>,
    step: DeleteStep,
}

#[derive(Debug, Clone, Copy)]
enum DeleteStep {
    SeekNode,
    ReadNode,
    SeekWriteTombstone,
    InsertTombstone,
    SeekMeta,
    ReadMeta,
    SeekWriteMeta,
    InsertMeta,
}

impl DeleteState {
    pub(super) fn new(rowid: i64) -> Self {
        Self {
            rowid,
            pending_record: None,
            step: DeleteStep::SeekNode,
        }
    }

    pub(super) fn step(
        &mut self,
        meta_cursor: &mut Box<dyn CursorTrait>,
        nodes_cursor: &mut Box<dyn CursorTrait>,
    ) -> IOResultOr<()> {
        loop {
            match self.step {
                DeleteStep::SeekNode => {
                    let result = return_if_io!(nodes_cursor.seek(
                        SeekKey::TableRowId(self.rowid),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = DeleteStep::ReadNode,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            return Ok(IOResult::Done(()));
                        }
                    }
                }
                DeleteStep::ReadNode => {
                    let record = return_if_io!(nodes_cursor.record());
                    let mut node = DiskAnnNode::from_record(record)?;
                    if node.is_deleted {
                        return Ok(IOResult::Done(()));
                    }
                    node.is_deleted = true;
                    self.pending_record = Some(node.to_record()?);
                    self.step = DeleteStep::SeekWriteTombstone;
                }
                DeleteStep::SeekWriteTombstone => {
                    let _ = return_if_io!(nodes_cursor.seek(
                        SeekKey::TableRowId(self.rowid),
                        SeekOp::GE { eq_only: true },
                    ));
                    self.step = DeleteStep::InsertTombstone;
                }
                DeleteStep::InsertTombstone => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending tombstone record must exist");
                    return_if_io!(
                        nodes_cursor.insert(&BTreeKey::TableRowId((self.rowid, Some(record))))
                    );
                    self.pending_record = None;
                    self.step = DeleteStep::SeekMeta;
                }
                DeleteStep::SeekMeta => {
                    let result = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = DeleteStep::ReadMeta,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            return Ok(IOResult::Done(()));
                        }
                    }
                }
                DeleteStep::ReadMeta => {
                    let record = return_if_io!(meta_cursor.record());
                    let mut meta = DiskAnnMeta::from_record(record)?;
                    meta.live_count = meta.live_count.saturating_sub(1);
                    meta.tombstone_count = meta.tombstone_count.saturating_add(1);
                    self.pending_record = Some(meta.to_record()?);
                    self.step = DeleteStep::SeekWriteMeta;
                }
                DeleteStep::SeekWriteMeta => {
                    let _ = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    self.step = DeleteStep::InsertMeta;
                }
                DeleteStep::InsertMeta => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending meta record must exist");
                    return_if_io!(
                        meta_cursor.insert(&BTreeKey::TableRowId((META_ROWID, Some(record))))
                    );
                    self.pending_record = None;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct QueryState {
    query_value: crate::Value,
    exact_query_blob: Vec<u8>,
    graph_query_blob: Vec<u8>,
    limit: usize,
    meta: DiskAnnMeta,
    candidates: Vec<(FloatOrd, i64)>,
    seen_candidates: HashSet<i64>,
    rerank_queue: VecDeque<i64>,
    reranked: Vec<(FloatOrd, i64)>,
    step: QueryStep,
}

#[derive(Debug)]
enum QueryStep {
    SeekMeta,
    ReadMeta,
    RunBeamSearch(Box<BeamSearchState>),
    FallbackRewind,
    FallbackRowid,
    FallbackRead(i64),
    FallbackNext,
    RerankNext,
    RerankSeek(i64),
    RerankRead(i64),
}

impl QueryState {
    pub(super) fn new(query_value: crate::Value, limit: usize) -> Self {
        Self {
            query_value,
            exact_query_blob: Vec::new(),
            graph_query_blob: Vec::new(),
            limit,
            meta: DiskAnnMeta::default(),
            candidates: Vec::new(),
            seen_candidates: HashSet::default(),
            rerank_queue: VecDeque::new(),
            reranked: Vec::new(),
            step: QueryStep::SeekMeta,
        }
    }

    pub(super) fn step(
        &mut self,
        params: &DiskAnnParams,
        rerank_physical_column: Option<usize>,
        meta_cursor: &mut Box<dyn CursorTrait>,
        nodes_cursor: &mut Box<dyn CursorTrait>,
        main_cursor: &mut Box<dyn CursorTrait>,
    ) -> IOResultOr<VecDeque<(i64, f64)>> {
        loop {
            match &mut self.step {
                QueryStep::SeekMeta => {
                    if self.limit == 0 {
                        return Ok(IOResult::Done(VecDeque::new()));
                    }
                    let result = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = QueryStep::ReadMeta,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            return Ok(IOResult::Done(VecDeque::new()));
                        }
                    }
                }
                QueryStep::ReadMeta => {
                    let record = return_if_io!(meta_cursor.record());
                    self.meta = DiskAnnMeta::from_record(record)?;
                    if self.meta.live_count == 0 {
                        return Ok(IOResult::Done(VecDeque::new()));
                    }
                    let query_vec = parse_vector(&self.query_value, None)?;
                    validate_dense_vector(&query_vec, params.metric)?;
                    let query_dims = u32::try_from(query_vec.dims).map_err(|_| {
                        crate::LimboError::InvalidArgument(
                            "diskann vector dimensions exceed u32::MAX".to_string(),
                        )
                    })?;
                    if let Some(expected_type) = self.meta.vector_type {
                        if expected_type != query_vec.vector_type {
                            return Err(crate::LimboError::ConversionError(
                                "Vectors must be of the same type".to_string(),
                            )
                            .into());
                        }
                    }
                    if self.meta.dims != 0 && self.meta.dims != query_dims {
                        return Err(crate::LimboError::ConversionError(
                            "Vectors must have the same dimensions".to_string(),
                        )
                        .into());
                    }
                    let Some(entry_rowid) = self.meta.entry_rowid else {
                        return Ok(IOResult::Done(VecDeque::new()));
                    };
                    self.exact_query_blob =
                        DiskAnnCompression::None.encode_for_graph(&query_vec)?;
                    self.graph_query_blob = if params.compress.is_lossy() {
                        params.compress.encode_for_graph(&query_vec)?
                    } else {
                        self.exact_query_blob.clone()
                    };
                    let live_count = usize::try_from(self.meta.live_count).unwrap_or(usize::MAX);
                    let tombstone_count =
                        usize::try_from(self.meta.tombstone_count).unwrap_or(usize::MAX);
                    let target_k = self.limit.min(live_count);
                    let base_ef = params.search_list_size.max(target_k);
                    let ef = if tombstone_count > 0 {
                        let pad = base_ef.saturating_mul(tombstone_count) / live_count.max(1);
                        base_ef.saturating_add(pad).min(base_ef.saturating_mul(4))
                    } else {
                        base_ef
                    };
                    let beam = BeamSearchState::new(
                        self.graph_query_blob.clone(),
                        entry_rowid,
                        ef,
                        params.metric,
                        false,
                    );
                    self.step = QueryStep::RunBeamSearch(Box::new(beam));
                }
                QueryStep::RunBeamSearch(beam) => {
                    return_if_io!(beam.step(nodes_cursor));
                    let finished = match std::mem::replace(&mut self.step, QueryStep::RerankNext) {
                        QueryStep::RunBeamSearch(b) => b,
                        _ => unreachable!(),
                    };
                    self.candidates = finished.live_results;
                    self.seen_candidates = self.candidates.iter().map(|&(_, id)| id).collect();
                    let live_count = usize::try_from(self.meta.live_count).unwrap_or(usize::MAX);
                    let needed = self.limit.min(live_count);
                    if self.candidates.len() < needed {
                        self.step = QueryStep::FallbackRewind;
                    } else if let Some(done) = self.finish_or_start_rerank(params) {
                        return Ok(IOResult::Done(done));
                    }
                }
                QueryStep::FallbackRewind => {
                    return_if_io!(nodes_cursor.rewind());
                    if !nodes_cursor.has_record() {
                        if let Some(done) = self.finish_or_start_rerank(params) {
                            return Ok(IOResult::Done(done));
                        }
                    } else {
                        self.step = QueryStep::FallbackRowid;
                    }
                }
                QueryStep::FallbackRowid => {
                    let Some(rowid) = return_if_io!(nodes_cursor.rowid()) else {
                        self.step = QueryStep::FallbackNext;
                        continue;
                    };
                    if self.seen_candidates.contains(&rowid) {
                        self.step = QueryStep::FallbackNext;
                    } else {
                        self.step = QueryStep::FallbackRead(rowid);
                    }
                }
                QueryStep::FallbackRead(rowid) => {
                    let rowid = *rowid;
                    let record = return_if_io!(nodes_cursor.record());
                    let node = DiskAnnNode::from_record(record)?;
                    if !node.is_deleted {
                        let query_vec = vector_from_blob(&self.graph_query_blob)?;
                        let node_vec = vector_from_blob(&node.vector_blob)?;
                        let dist = FloatOrd(params.metric.distance(&query_vec, &node_vec)?);
                        self.candidates.push((dist, rowid));
                        self.seen_candidates.insert(rowid);
                    }
                    self.step = QueryStep::FallbackNext;
                }
                QueryStep::FallbackNext => {
                    return_if_io!(nodes_cursor.next());
                    if !nodes_cursor.has_record() {
                        if let Some(done) = self.finish_or_start_rerank(params) {
                            return Ok(IOResult::Done(done));
                        }
                    } else {
                        self.step = QueryStep::FallbackRowid;
                    }
                }
                QueryStep::RerankNext => match self.rerank_queue.pop_front() {
                    Some(rowid) => self.step = QueryStep::RerankSeek(rowid),
                    None => {
                        self.reranked
                            .sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                        self.reranked.truncate(self.limit);
                        let results = self
                            .reranked
                            .iter()
                            .map(|&(dist, rowid)| (rowid, dist.0))
                            .collect();
                        return Ok(IOResult::Done(results));
                    }
                },
                QueryStep::RerankSeek(rowid) => {
                    let rowid = *rowid;
                    let result =
                        return_if_io!(main_cursor
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }));
                    self.step = match result {
                        SeekResult::Found => QueryStep::RerankRead(rowid),
                        SeekResult::NotFound | SeekResult::TryAdvance => QueryStep::RerankNext,
                    };
                }
                QueryStep::RerankRead(rowid) => {
                    let rowid = *rowid;
                    let physical_column = rerank_physical_column.ok_or_else(|| {
                        crate::LimboError::InternalError(
                            "diskann reranking requires a stored physical column".to_string(),
                        )
                    })?;
                    let record = return_if_io!(main_cursor.record());
                    if let Some(record) = record {
                        if let Some(value) = record.get_value_opt(physical_column) {
                            if !matches!(value, ValueRef::Null) {
                                let row_vec = match &value {
                                    ValueRef::Blob(blob) => vector_from_blob(blob)?,
                                    other => parse_vector(other, None)?,
                                };
                                validate_dense_vector(&row_vec, params.metric)?;
                                let query_vec = vector_from_blob(&self.exact_query_blob)?;
                                let dist = FloatOrd(params.metric.distance(&row_vec, &query_vec)?);
                                self.reranked.push((dist, rowid));
                            }
                        }
                    }
                    self.step = QueryStep::RerankNext;
                }
            }
        }
    }

    fn finish_or_start_rerank(&mut self, params: &DiskAnnParams) -> Option<VecDeque<(i64, f64)>> {
        self.candidates
            .sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        if !params.compress.is_lossy() {
            self.candidates.truncate(self.limit);
            return Some(
                self.candidates
                    .iter()
                    .map(|&(dist, rowid)| (rowid, dist.0))
                    .collect(),
            );
        }
        let rerank_k = self
            .limit
            .saturating_mul(4)
            .max(params.search_list_size)
            .min(self.candidates.len());
        self.rerank_queue = self.candidates[..rerank_k]
            .iter()
            .map(|&(_, id)| id)
            .collect();
        self.step = QueryStep::RerankNext;
        None
    }
}

#[derive(Debug)]
pub(super) struct OptimizeState {
    meta: DiskAnnMeta,
    tombstones: HashMap<i64, Vec<i64>>,
    dirty_live_ids: VecDeque<i64>,
    delete_queue: VecDeque<i64>,
    first_live_rowid: Option<i64>,
    live_count: u64,
    pending_record: Option<ImmutableRecord>,
    step: OptimizeStep,
}

#[derive(Debug, Clone, Copy)]
enum OptimizeStep {
    SeekMeta,
    ReadMeta,
    CollectRewind,
    CollectRowid,
    CollectRead(i64),
    CollectNext,
    RepairNext,
    RepairSeek(i64),
    RepairRead(i64),
    RepairWriteSeek(i64),
    RepairWriteInsert(i64),
    DeleteNext,
    DeleteSeek(i64),
    DeleteRow,
    SeekWriteMeta,
    InsertMeta,
}

impl OptimizeState {
    pub(super) fn new() -> Self {
        Self {
            meta: DiskAnnMeta::default(),
            tombstones: HashMap::default(),
            dirty_live_ids: VecDeque::new(),
            delete_queue: VecDeque::new(),
            first_live_rowid: None,
            live_count: 0,
            pending_record: None,
            step: OptimizeStep::SeekMeta,
        }
    }

    pub(super) fn step(
        &mut self,
        params: &DiskAnnParams,
        meta_cursor: &mut Box<dyn CursorTrait>,
        nodes_cursor: &mut Box<dyn CursorTrait>,
    ) -> IOResultOr<()> {
        loop {
            match self.step {
                OptimizeStep::SeekMeta => {
                    let result = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    match result {
                        SeekResult::Found => self.step = OptimizeStep::ReadMeta,
                        SeekResult::NotFound | SeekResult::TryAdvance => {
                            return Ok(IOResult::Done(()));
                        }
                    }
                }
                OptimizeStep::ReadMeta => {
                    let record = return_if_io!(meta_cursor.record());
                    self.meta = DiskAnnMeta::from_record(record)?;
                    if self.meta.tombstone_count == 0 {
                        return Ok(IOResult::Done(()));
                    }
                    self.step = OptimizeStep::CollectRewind;
                }
                OptimizeStep::CollectRewind => {
                    return_if_io!(nodes_cursor.rewind());
                    if !nodes_cursor.has_record() {
                        self.prepare_meta_after_compact()?;
                        self.step = OptimizeStep::SeekWriteMeta;
                    } else {
                        self.step = OptimizeStep::CollectRowid;
                    }
                }
                OptimizeStep::CollectRowid => {
                    let Some(rowid) = return_if_io!(nodes_cursor.rowid()) else {
                        self.step = OptimizeStep::CollectNext;
                        continue;
                    };
                    self.step = OptimizeStep::CollectRead(rowid);
                }
                OptimizeStep::CollectRead(rowid) => {
                    let record = return_if_io!(nodes_cursor.record());
                    let node = DiskAnnNode::from_record(record)?;
                    if node.is_deleted {
                        self.tombstones.insert(rowid, node.neighbors);
                    } else {
                        self.live_count = self.live_count.saturating_add(1);
                        if self.first_live_rowid.is_none() {
                            self.first_live_rowid = Some(rowid);
                        }
                        self.dirty_live_ids.push_back(rowid);
                    }
                    self.step = OptimizeStep::CollectNext;
                }
                OptimizeStep::CollectNext => {
                    return_if_io!(nodes_cursor.next());
                    if !nodes_cursor.has_record() {
                        if self.tombstones.is_empty() {
                            self.prepare_meta_after_compact()?;
                            self.step = OptimizeStep::SeekWriteMeta;
                        } else {
                            self.delete_queue = self.tombstones.keys().copied().collect();
                            self.step = OptimizeStep::RepairNext;
                        }
                    } else {
                        self.step = OptimizeStep::CollectRowid;
                    }
                }
                OptimizeStep::RepairNext => match self.dirty_live_ids.pop_front() {
                    Some(rowid) => self.step = OptimizeStep::RepairSeek(rowid),
                    None => self.step = OptimizeStep::DeleteNext,
                },
                OptimizeStep::RepairSeek(rowid) => {
                    let result =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }));
                    self.step = match result {
                        SeekResult::Found => OptimizeStep::RepairRead(rowid),
                        SeekResult::NotFound | SeekResult::TryAdvance => OptimizeStep::RepairNext,
                    };
                }
                OptimizeStep::RepairRead(rowid) => {
                    let record = return_if_io!(nodes_cursor.record());
                    let mut node = DiskAnnNode::from_record(record)?;
                    if node.is_deleted
                        || !node
                            .neighbors
                            .iter()
                            .any(|nb| self.tombstones.contains_key(nb))
                    {
                        self.step = OptimizeStep::RepairNext;
                        continue;
                    }
                    node.neighbors = repair_neighbors_across_tombstones(
                        rowid,
                        &node.neighbors,
                        &self.tombstones,
                        params.max_degree,
                    );
                    self.pending_record = Some(node.to_record()?);
                    self.step = OptimizeStep::RepairWriteSeek(rowid);
                }
                OptimizeStep::RepairWriteSeek(rowid) => {
                    let _ =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }));
                    self.step = OptimizeStep::RepairWriteInsert(rowid);
                }
                OptimizeStep::RepairWriteInsert(rowid) => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending repaired node record must exist");
                    return_if_io!(nodes_cursor.insert(&BTreeKey::TableRowId((rowid, Some(record)))));
                    self.pending_record = None;
                    self.step = OptimizeStep::RepairNext;
                }
                OptimizeStep::DeleteNext => match self.delete_queue.pop_front() {
                    Some(rowid) => self.step = OptimizeStep::DeleteSeek(rowid),
                    None => {
                        self.prepare_meta_after_compact()?;
                        self.step = OptimizeStep::SeekWriteMeta;
                    }
                },
                OptimizeStep::DeleteSeek(rowid) => {
                    let result =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }));
                    self.step = match result {
                        SeekResult::Found => OptimizeStep::DeleteRow,
                        SeekResult::NotFound | SeekResult::TryAdvance => OptimizeStep::DeleteNext,
                    };
                }
                OptimizeStep::DeleteRow => {
                    return_if_io!(nodes_cursor.delete());
                    self.step = OptimizeStep::DeleteNext;
                }
                OptimizeStep::SeekWriteMeta => {
                    let _ = return_if_io!(meta_cursor.seek(
                        SeekKey::TableRowId(META_ROWID),
                        SeekOp::GE { eq_only: true },
                    ));
                    self.step = OptimizeStep::InsertMeta;
                }
                OptimizeStep::InsertMeta => {
                    let record = self
                        .pending_record
                        .as_ref()
                        .expect("pending compacted meta record must exist");
                    return_if_io!(
                        meta_cursor.insert(&BTreeKey::TableRowId((META_ROWID, Some(record))))
                    );
                    self.pending_record = None;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    fn prepare_meta_after_compact(&mut self) -> Result<()> {
        self.meta.live_count = self.live_count;
        self.meta.tombstone_count = 0;
        if self
            .meta
            .entry_rowid
            .is_some_and(|id| self.tombstones.contains_key(&id))
            || self.meta.live_count == 0
        {
            self.meta.entry_rowid = self.first_live_rowid;
        }
        self.pending_record = Some(self.meta.to_record()?);
        Ok(())
    }
}

#[derive(Debug)]
struct BeamSearchState {
    query_blob: Vec<u8>,
    beam_width: usize,
    metric: DiskAnnMetric,
    collect_cache: bool,
    candidates: BinaryHeap<Reverse<(FloatOrd, i64)>>,
    best: Vec<(FloatOrd, i64)>,
    live_results: Vec<(FloatOrd, i64)>,
    visited: HashSet<i64>,
    node_neighbors: HashMap<i64, Vec<i64>>,
    node_cache: HashMap<i64, DiskAnnNode>,
    pending_fetch: VecDeque<i64>,
    fetch_step: FetchStep,
}

#[derive(Debug, Clone, Copy)]
enum FetchStep {
    Idle,
    Seek(i64),
    Read(i64),
}

impl BeamSearchState {
    fn new(
        query_blob: Vec<u8>,
        entry_rowid: i64,
        beam_width: usize,
        metric: DiskAnnMetric,
        collect_cache: bool,
    ) -> Self {
        let mut visited = HashSet::default();
        visited.insert(entry_rowid);
        let mut pending_fetch = VecDeque::new();
        pending_fetch.push_back(entry_rowid);
        Self {
            query_blob,
            beam_width: beam_width.max(1),
            metric,
            collect_cache,
            candidates: BinaryHeap::new(),
            best: Vec::new(),
            live_results: Vec::new(),
            visited,
            node_neighbors: HashMap::default(),
            node_cache: HashMap::default(),
            pending_fetch,
            fetch_step: FetchStep::Idle,
        }
    }

    fn step(&mut self, nodes_cursor: &mut Box<dyn CursorTrait>) -> IOResultOr<()> {
        loop {
            match self.fetch_step {
                FetchStep::Idle => {
                    if let Some(rowid) = self.pending_fetch.pop_front() {
                        self.fetch_step = FetchStep::Seek(rowid);
                        continue;
                    }
                    let Some(Reverse((dist, rowid))) = self.candidates.pop() else {
                        return Ok(IOResult::Done(()));
                    };
                    if self.best.len() >= self.beam_width && dist > self.best[self.beam_width - 1].0
                    {
                        return Ok(IOResult::Done(()));
                    }
                    let neighbors = if self.collect_cache {
                        self.node_cache
                            .get(&rowid)
                            .map(|n| n.neighbors.clone())
                            .unwrap_or_default()
                    } else {
                        self.node_neighbors.remove(&rowid).unwrap_or_default()
                    };
                    for nb in neighbors {
                        if self.visited.insert(nb) {
                            self.pending_fetch.push_back(nb);
                        }
                    }
                }
                FetchStep::Seek(rowid) => {
                    let result =
                        return_if_io!(nodes_cursor
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }));
                    self.fetch_step = match result {
                        SeekResult::Found => FetchStep::Read(rowid),
                        SeekResult::NotFound | SeekResult::TryAdvance => FetchStep::Idle,
                    };
                }
                FetchStep::Read(rowid) => {
                    let record = return_if_io!(nodes_cursor.record());
                    let node = DiskAnnNode::from_record(record)?;
                    let query_vec = vector_from_blob(&self.query_blob)?;
                    let node_vec = vector_from_blob(&node.vector_blob)?;
                    let dist = FloatOrd(self.metric.distance(&query_vec, &node_vec)?);

                    self.candidates.push(Reverse((dist, rowid)));
                    insert_sorted_capped(&mut self.best, (dist, rowid), self.beam_width);
                    if !node.is_deleted {
                        self.live_results.push((dist, rowid));
                    }
                    if self.collect_cache {
                        self.node_cache.insert(rowid, node);
                    } else {
                        self.node_neighbors.insert(rowid, node.neighbors);
                    }
                    self.fetch_step = FetchStep::Idle;
                }
            }
        }
    }
}

/// Vamana RobustPrune: selects at most `max_degree` diverse neighbors for `center_blob`
/// from `candidates` using the alpha-occlusion rule.
///
/// Candidates are ordered by `metric`. For `Dot` (maximum inner product, which can be
/// negative and does not satisfy the triangle inequality), spatial occlusion uses a
/// non-negative metric (`L2` for float encodings, `Cosine` for 1-bit) against `center_blob`.
fn robust_prune(
    center_blob: &[u8],
    candidates: &[(i64, FloatOrd, &[u8])],
    metric: DiskAnnMetric,
    alpha: f64,
    max_degree: usize,
) -> Result<Vec<i64>> {
    if candidates.is_empty() || max_degree == 0 {
        return Ok(Vec::new());
    }
    let center_vec = if metric == DiskAnnMetric::Dot {
        Some(vector_from_blob(center_blob)?)
    } else {
        None
    };
    let spatial_metric = match (metric, center_vec.as_ref()) {
        (DiskAnnMetric::Dot, Some(v)) if v.vector_type == VectorType::Float1Bit => {
            DiskAnnMetric::Cosine
        }
        (DiskAnnMetric::Dot, _) => DiskAnnMetric::L2,
        (other, _) => other,
    };

    let mut ordered: Vec<(i64, FloatOrd, &[u8])> = candidates.to_vec();
    ordered.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));

    let mut selected: Vec<(i64, Vector<'_>)> = Vec::with_capacity(max_degree.min(ordered.len()));
    for (cand_id, cand_dist, cand_blob) in ordered {
        if selected.len() >= max_degree {
            break;
        }
        let cand_vec = vector_from_blob(cand_blob)?;
        let d_center_cand = match &center_vec {
            Some(cv) => spatial_metric.distance(cv, &cand_vec)?,
            None => cand_dist.0,
        };
        let mut occluded = false;
        if d_center_cand.is_finite() {
            for (_, sel_vec) in &selected {
                let d_sel_cand = spatial_metric.distance(sel_vec, &cand_vec)?;
                if d_sel_cand.is_finite() && alpha * d_sel_cand <= d_center_cand {
                    occluded = true;
                    break;
                }
            }
        }
        if !occluded {
            selected.push((cand_id, cand_vec));
        }
    }
    Ok(selected.into_iter().map(|(id, _)| id).collect())
}

/// Replaces tombstoned edges of `rowid` by running a breadth-first traversal
/// across consecutive tombstones until at most `max_degree` live neighbors are collected.
fn repair_neighbors_across_tombstones(
    rowid: i64,
    neighbors: &[i64],
    tombstones: &HashMap<i64, Vec<i64>>,
    max_degree: usize,
) -> Vec<i64> {
    let mut repaired = Vec::with_capacity(max_degree);
    let mut seen_live = HashSet::default();
    seen_live.insert(rowid);

    let mut tomb_queue = VecDeque::new();
    let mut seen_tomb = HashSet::default();

    for &nb in neighbors {
        if tombstones.contains_key(&nb) {
            if seen_tomb.insert(nb) {
                tomb_queue.push_back(nb);
            }
        } else if seen_live.insert(nb) {
            repaired.push(nb);
            if repaired.len() >= max_degree {
                return repaired;
            }
        }
    }

    while let Some(tomb_id) = tomb_queue.pop_front() {
        let Some(tomb_nbs) = tombstones.get(&tomb_id) else {
            continue;
        };
        for &hop in tomb_nbs {
            if tombstones.contains_key(&hop) {
                if seen_tomb.insert(hop) {
                    tomb_queue.push_back(hop);
                }
            } else if seen_live.insert(hop) {
                repaired.push(hop);
                if repaired.len() >= max_degree {
                    return repaired;
                }
            }
        }
    }

    repaired
}

fn insert_sorted_capped(list: &mut Vec<(FloatOrd, i64)>, item: (FloatOrd, i64), cap: usize) {
    let pos = list.partition_point(|existing| existing <= &item);
    if pos < cap {
        list.insert(pos, item);
        if list.len() > cap {
            list.pop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{vector::operations::serialize::vector_serialize, Value};

    #[test]
    fn robust_prune_respects_degree_and_diversity() {
        let center = f32_blob(&[0.0, 0.0]);
        // Two points along the positive x-axis (distance 1.0 and 2.0) and one along +y (distance 1.5).
        let near_x = f32_blob(&[1.0, 0.0]);
        let far_x = f32_blob(&[2.0, 0.0]);
        let near_y = f32_blob(&[0.0, 1.5]);
        let candidates = vec![
            (1, FloatOrd(1.0), near_x.as_slice()),
            (2, FloatOrd(2.0), far_x.as_slice()),
            (3, FloatOrd(1.5), near_y.as_slice()),
        ];
        // With alpha = 1.2, near_x (1.0) occludes far_x (d(near_x, far_x) = 1.0, 1.2 * 1.0 <= 2.0),
        // while near_y (d(near_x, near_y) = sqrt(3.25) = 1.80, 1.2 * 1.80 > 1.5) is kept.
        let selected = robust_prune(&center, &candidates, DiskAnnMetric::L2, 1.2, 2).unwrap();
        assert_eq!(selected, vec![1, 3]);
    }

    #[test]
    fn robust_prune_dot_metric_handles_negative_and_orthogonal_vectors() {
        let center = f32_blob(&[1.0, 0.0]);
        let far_x = f32_blob(&[12.0, 0.0]);
        let mid_x = f32_blob(&[10.0, 0.0]);
        let orth_y = f32_blob(&[0.0, 1.0]);
        let orth_neg_y = f32_blob(&[0.0, -1.0]);
        // Dot distances (-dot(center, cand)): far_x = -12, mid_x = -10, orth_y = 0, orth_neg_y = 0.
        // Spatial L2 occlusion prunes mid_x behind far_x (1.2 * 2.0 <= 9.0) while keeping
        // both orthogonal directions instead of letting a large negative dot product occlude them.
        let candidates = vec![
            (1, FloatOrd(-12.0), far_x.as_slice()),
            (2, FloatOrd(-10.0), mid_x.as_slice()),
            (3, FloatOrd(0.0), orth_y.as_slice()),
            (4, FloatOrd(0.0), orth_neg_y.as_slice()),
        ];
        let selected = robust_prune(&center, &candidates, DiskAnnMetric::Dot, 1.2, 4).unwrap();
        assert_eq!(selected, vec![1, 3, 4]);
    }

    #[test]
    fn repair_neighbors_bridges_multi_hop_tombstone_chains() {
        let mut tombstones = HashMap::default();
        tombstones.insert(2, vec![1, 3]);
        tombstones.insert(3, vec![2, 4]);
        let repaired = repair_neighbors_across_tombstones(1, &[2], &tombstones, 4);
        assert_eq!(repaired, vec![4]);
    }

    #[test]
    fn insert_sorted_capped_maintains_top_k_order() {
        let mut list = Vec::new();
        for (d, id) in [(3.0, 3), (1.0, 1), (4.0, 4), (2.0, 2), (0.5, 0)] {
            insert_sorted_capped(&mut list, (FloatOrd(d), id), 3);
        }
        assert_eq!(
            list,
            vec![(FloatOrd(0.5), 0), (FloatOrd(1.0), 1), (FloatOrd(2.0), 2)]
        );
    }

    fn f32_blob(values: &[f32]) -> Vec<u8> {
        let text = format!(
            "[{}]",
            values
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
        let vector =
            crate::vector::operations::text::vector_from_text(VectorType::Float32Dense, &text)
                .unwrap();
        let Value::Blob(blob) = vector_serialize(vector).unwrap() else {
            panic!("expected blob");
        };
        blob.as_slice().to_vec()
    }
}
