use rustc_hash::FxHashMap as HashMap;

use crate::{
    index_method::{BackingColumn, BackingSchema, BackingTable},
    numeric::Numeric,
    schema::Type,
    types::{value_blob_from_slice, ImmutableRecord},
    vector::{
        operations,
        vector_types::{Vector, VectorType},
    },
    LimboError, Result, Value, ValueRef,
};

pub(super) const META_ROWID: i64 = 1;

const META_MAGIC: [u8; 4] = *b"DANN";
const META_VERSION: u16 = 1;
const META_BYTE_LEN: usize = 36;

const NODE_FLAG_LIVE: i64 = 0;
const NODE_FLAG_DELETED: i64 = 1;

const DEFAULT_MAX_DEGREE: usize = 32;
const DEFAULT_SEARCH_LIST_SIZE: usize = 64;
const DEFAULT_ALPHA: f64 = 1.2;

const MIN_MAX_DEGREE: usize = 2;
const MAX_MAX_DEGREE: usize = 256;
const MAX_SEARCH_LIST_SIZE: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DiskAnnMetric {
    Cosine,
    L2,
    Dot,
}

impl DiskAnnMetric {
    pub(super) fn sql_function(self) -> &'static str {
        match self {
            Self::Cosine => "vector_distance_cos",
            Self::L2 => "vector_distance_l2",
            Self::Dot => "vector_distance_dot",
        }
    }

    pub(super) fn distance(self, v1: &Vector<'_>, v2: &Vector<'_>) -> Result<f64> {
        match self {
            Self::Cosine => operations::distance_cos::vector_distance_cos(v1, v2),
            Self::L2 => operations::distance_l2::vector_distance_l2(v1, v2),
            Self::Dot => operations::distance_dot::vector_distance_dot(v1, v2),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DiskAnnCompression {
    None,
    Float8,
    Float1Bit,
}

impl DiskAnnCompression {
    pub(super) fn is_lossy(self) -> bool {
        !matches!(self, Self::None)
    }

    /// Encodes a validated dense vector for storage inside the DiskANN graph.
    pub(super) fn encode_for_graph(self, v: &Vector<'_>) -> Result<Vec<u8>> {
        let target = match self {
            Self::None => v.vector_type,
            Self::Float8 => VectorType::Float8,
            Self::Float1Bit => VectorType::Float1Bit,
        };
        let owned = v.to_owned_vector()?;
        let converted = if owned.vector_type == target {
            owned
        } else {
            operations::convert::vector_convert(owned, target)?
        };
        if converted.vector_type == VectorType::Float8 {
            let (_, alpha, shift) = converted.as_f8_data();
            if !alpha.is_finite() || !shift.is_finite() {
                return Err(LimboError::InvalidArgument(
                    "diskann f8 quantization produced non-finite parameters".to_string(),
                ));
            }
        }
        let serialized = operations::serialize::vector_serialize(converted)?;
        match serialized {
            Value::Blob(blob) => Ok(blob.as_slice().to_vec()),
            _ => Err(LimboError::InternalError(
                "serialized vector must be a blob".to_string(),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct DiskAnnParams {
    pub(super) metric: DiskAnnMetric,
    pub(super) max_degree: usize,
    pub(super) search_list_size: usize,
    pub(super) alpha: f64,
    pub(super) compress: DiskAnnCompression,
}

impl DiskAnnParams {
    pub(super) fn parse(parameters: &HashMap<String, Value>) -> Result<Self> {
        let mut metric = DiskAnnMetric::Cosine;
        let mut max_degree = DEFAULT_MAX_DEGREE;
        let mut search_list_size = DEFAULT_SEARCH_LIST_SIZE;
        let mut alpha = DEFAULT_ALPHA;
        let mut compress = DiskAnnCompression::None;

        let mut seen_keys = rustc_hash::FxHashSet::default();
        for (raw_key, value) in parameters {
            let key = raw_key.to_ascii_lowercase();
            if !seen_keys.insert(key.clone()) {
                return Err(LimboError::InvalidArgument(format!(
                    "duplicate diskann parameter '{raw_key}'"
                )));
            }
            match key.as_str() {
                "metric" => {
                    let Value::Text(text) = value else {
                        return Err(LimboError::InvalidArgument(
                            "diskann parameter 'metric' must be text".to_string(),
                        ));
                    };
                    let unquoted = text.as_str().trim_matches(|c| c == '\'' || c == '"');
                    metric = match unquoted.to_ascii_lowercase().as_str() {
                        "cosine" | "cos" => DiskAnnMetric::Cosine,
                        "l2" | "euclidean" => DiskAnnMetric::L2,
                        "dot" | "inner_product" => DiskAnnMetric::Dot,
                        other => {
                            return Err(LimboError::InvalidArgument(format!(
                                "unsupported diskann metric '{other}'; expected 'cosine', 'l2', or 'dot'"
                            )));
                        }
                    };
                }
                "max_degree" => {
                    let parsed = parse_usize_param("max_degree", value)?;
                    if !(MIN_MAX_DEGREE..=MAX_MAX_DEGREE).contains(&parsed) {
                        return Err(LimboError::InvalidArgument(format!(
                            "diskann 'max_degree' must be between {MIN_MAX_DEGREE} and {MAX_MAX_DEGREE}"
                        )));
                    }
                    max_degree = parsed;
                }
                "search_list_size" => {
                    let parsed = parse_usize_param("search_list_size", value)?;
                    if !(1..=MAX_SEARCH_LIST_SIZE).contains(&parsed) {
                        return Err(LimboError::InvalidArgument(format!(
                            "diskann 'search_list_size' must be between 1 and {MAX_SEARCH_LIST_SIZE}"
                        )));
                    }
                    search_list_size = parsed;
                }
                "alpha" => {
                    let parsed = parse_f64_param("alpha", value)?;
                    if !parsed.is_finite() || !(1.0..=2.0).contains(&parsed) {
                        return Err(LimboError::InvalidArgument(
                            "diskann 'alpha' must be a finite number between 1.0 and 2.0"
                                .to_string(),
                        ));
                    }
                    alpha = parsed;
                }
                "compress" => {
                    let Value::Text(text) = value else {
                        return Err(LimboError::InvalidArgument(
                            "diskann parameter 'compress' must be text".to_string(),
                        ));
                    };
                    let unquoted = text.as_str().trim_matches(|c| c == '\'' || c == '"');
                    compress = match unquoted.to_ascii_lowercase().as_str() {
                        "none" => DiskAnnCompression::None,
                        "f8" | "float8" => DiskAnnCompression::Float8,
                        "1bit" | "float1bit" => DiskAnnCompression::Float1Bit,
                        other => {
                            return Err(LimboError::InvalidArgument(format!(
                                "unsupported diskann compression '{other}'; expected 'none', 'f8', or '1bit'"
                            )));
                        }
                    };
                }
                _ => {
                    return Err(LimboError::InvalidArgument(format!(
                        "unknown diskann parameter '{raw_key}'"
                    )));
                }
            }
        }

        if metric == DiskAnnMetric::L2 && compress == DiskAnnCompression::Float1Bit {
            return Err(LimboError::InvalidArgument(
                "diskann metric 'l2' cannot be combined with '1bit' compression".to_string(),
            ));
        }

        Ok(Self {
            metric,
            max_degree,
            search_list_size,
            alpha,
            compress,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(super) struct DiskAnnMeta {
    pub(super) dims: u32,
    pub(super) vector_type: Option<VectorType>,
    pub(super) entry_rowid: Option<i64>,
    pub(super) live_count: u64,
    pub(super) tombstone_count: u64,
}

impl DiskAnnMeta {
    pub(super) fn to_record(self) -> Result<ImmutableRecord> {
        ImmutableRecord::from_values(
            &[Value::from_blob(value_blob_from_slice(&self.encode())?)],
            1,
        )
    }

    pub(super) fn from_record(record: Option<&ImmutableRecord>) -> Result<Self> {
        let Some(record) = record else {
            return Err(LimboError::Corrupt(
                "diskann metadata row missing".to_string(),
            ));
        };
        let ValueRef::Blob(bytes) = record.get_value(0)? else {
            return Err(LimboError::Corrupt(
                "diskann metadata column must be blob".to_string(),
            ));
        };
        Self::decode(bytes)
    }

    fn encode(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(META_BYTE_LEN);
        out.extend_from_slice(&META_MAGIC);
        out.extend_from_slice(&META_VERSION.to_le_bytes());
        out.extend_from_slice(&self.dims.to_le_bytes());
        out.push(encode_vector_type(self.vector_type));
        match self.entry_rowid {
            Some(rowid) => {
                out.push(1);
                out.extend_from_slice(&rowid.to_le_bytes());
            }
            None => {
                out.push(0);
                out.extend_from_slice(&0i64.to_le_bytes());
            }
        }
        out.extend_from_slice(&self.live_count.to_le_bytes());
        out.extend_from_slice(&self.tombstone_count.to_le_bytes());
        debug_assert_eq!(out.len(), META_BYTE_LEN);
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != META_BYTE_LEN {
            return Err(LimboError::Corrupt(format!(
                "diskann metadata length mismatch: expected {META_BYTE_LEN}, got {}",
                bytes.len()
            )));
        }
        if bytes[0..4] != META_MAGIC {
            return Err(LimboError::Corrupt(
                "diskann metadata magic mismatch".to_string(),
            ));
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != META_VERSION {
            return Err(LimboError::Corrupt(format!(
                "unsupported diskann metadata version: {version}"
            )));
        }
        let dims = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]);
        let vector_type = decode_vector_type(bytes[10])?;
        let has_entry = bytes[11];
        let entry_raw = i64::from_le_bytes(bytes[12..20].try_into().expect("8-byte slice"));
        let entry_rowid = match has_entry {
            0 => None,
            1 => Some(entry_raw),
            other => {
                return Err(LimboError::Corrupt(format!(
                    "invalid diskann entry flag: {other}"
                )));
            }
        };
        let live_count = u64::from_le_bytes(bytes[20..28].try_into().expect("8-byte slice"));
        let tombstone_count = u64::from_le_bytes(bytes[28..36].try_into().expect("8-byte slice"));
        Ok(Self {
            dims,
            vector_type,
            entry_rowid,
            live_count,
            tombstone_count,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DiskAnnNode {
    pub(super) is_deleted: bool,
    pub(super) vector_blob: Vec<u8>,
    pub(super) neighbors: Vec<i64>,
}

impl DiskAnnNode {
    pub(super) fn to_record(&self) -> Result<ImmutableRecord> {
        let flags = if self.is_deleted {
            NODE_FLAG_DELETED
        } else {
            NODE_FLAG_LIVE
        };
        ImmutableRecord::from_values(
            &[
                Value::from_i64(flags),
                Value::from_blob(value_blob_from_slice(&self.vector_blob)?),
                Value::from_blob(value_blob_from_slice(&encode_neighbors(&self.neighbors))?),
            ],
            3,
        )
    }

    pub(super) fn from_record(record: Option<&ImmutableRecord>) -> Result<Self> {
        let Some(record) = record else {
            return Err(LimboError::Corrupt("diskann node row missing".to_string()));
        };
        let ValueRef::Numeric(Numeric::Integer(flags)) = record.get_value(0)? else {
            return Err(LimboError::Corrupt(
                "diskann node flags must be integer".to_string(),
            ));
        };
        let ValueRef::Blob(vector_blob) = record.get_value(1)? else {
            return Err(LimboError::Corrupt(
                "diskann node vector must be blob".to_string(),
            ));
        };
        let ValueRef::Blob(neighbors_blob) = record.get_value(2)? else {
            return Err(LimboError::Corrupt(
                "diskann node neighbors must be blob".to_string(),
            ));
        };
        Ok(Self {
            is_deleted: flags != NODE_FLAG_LIVE,
            vector_blob: vector_blob.to_vec(),
            neighbors: decode_neighbors(neighbors_blob)?,
        })
    }
}

pub(super) fn backing_schema(index_name: &str) -> BackingSchema {
    let meta_table = BackingTable::new(
        format!("diskann_meta_{index_name}"),
        vec![BackingColumn::new("meta", Type::Blob)],
    );
    let nodes_table = BackingTable::new(
        format!("diskann_nodes_{index_name}"),
        vec![
            BackingColumn::new("flags", Type::Integer),
            BackingColumn::new("vector", Type::Blob),
            BackingColumn::new("neighbors", Type::Blob),
        ],
    );
    BackingSchema::new(vec![meta_table, nodes_table], Vec::new())
}

/// Parses a serialized vector blob without copying when `blob` is already 8-byte aligned,
/// and copies into an aligned buffer when `blob` points into an unaligned B-tree page.
pub(super) fn vector_from_blob<'a>(blob: &'a [u8]) -> Result<Vector<'a>> {
    if blob.as_ptr().align_offset(std::mem::align_of::<f64>()) == 0 {
        Vector::from_slice(blob)
    } else {
        Vector::from_slice_owned(blob)
    }
}

/// Validates that `v` is a non-empty dense vector with finite components and
/// is compatible with `metric`.
pub(super) fn validate_dense_vector(v: &Vector<'_>, metric: DiskAnnMetric) -> Result<()> {
    if v.vector_type == VectorType::Float32Sparse {
        return Err(LimboError::InvalidArgument(
            "diskann index supports dense vectors only".to_string(),
        ));
    }
    if v.dims == 0 {
        return Err(LimboError::InvalidArgument(
            "diskann index requires non-empty vectors".to_string(),
        ));
    }
    if metric == DiskAnnMetric::L2 && v.vector_type == VectorType::Float1Bit {
        return Err(LimboError::InvalidArgument(
            "diskann metric 'l2' does not support 1-bit vectors".to_string(),
        ));
    }
    match v.vector_type {
        VectorType::Float32Dense => {
            if v.as_f32_slice().iter().any(|x| !x.is_finite()) {
                return Err(LimboError::InvalidArgument(
                    "diskann index does not accept NaN or infinite vector components".to_string(),
                ));
            }
        }
        VectorType::Float64Dense => {
            if v.as_f64_slice().iter().any(|x| !x.is_finite()) {
                return Err(LimboError::InvalidArgument(
                    "diskann index does not accept NaN or infinite vector components".to_string(),
                ));
            }
        }
        VectorType::Float8 => {
            let (_, alpha, shift) = v.as_f8_data();
            if !alpha.is_finite() || !shift.is_finite() {
                return Err(LimboError::InvalidArgument(
                    "diskann index does not accept NaN or infinite vector components".to_string(),
                ));
            }
        }
        VectorType::Float1Bit => {}
        VectorType::Float32Sparse => unreachable!("handled above"),
    }
    Ok(())
}

fn encode_neighbors(neighbors: &[i64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(neighbors.len() * 8);
    for &id in neighbors {
        out.extend_from_slice(&id.to_le_bytes());
    }
    out
}

fn decode_neighbors(bytes: &[u8]) -> Result<Vec<i64>> {
    if bytes.len() % 8 != 0 {
        return Err(LimboError::Corrupt(format!(
            "diskann neighbor list byte length {} is not a multiple of 8",
            bytes.len()
        )));
    }
    let mut out = Vec::with_capacity(bytes.len() / 8);
    for chunk in bytes.chunks_exact(8) {
        out.push(i64::from_le_bytes(chunk.try_into().expect("8-byte chunk")));
    }
    Ok(out)
}

fn parse_usize_param(name: &str, value: &Value) -> Result<usize> {
    match value {
        Value::Numeric(Numeric::Integer(n)) if *n >= 0 => usize::try_from(*n)
            .map_err(|_| LimboError::InvalidArgument(format!("diskann '{name}' is out of range"))),
        _ => Err(LimboError::InvalidArgument(format!(
            "diskann parameter '{name}' must be a non-negative integer"
        ))),
    }
}

fn parse_f64_param(name: &str, value: &Value) -> Result<f64> {
    match value {
        Value::Numeric(Numeric::Float(f)) => Ok(f64::from(*f)),
        Value::Numeric(Numeric::Integer(n)) => Ok(*n as f64),
        _ => Err(LimboError::InvalidArgument(format!(
            "diskann parameter '{name}' must be a number"
        ))),
    }
}

fn encode_vector_type(vector_type: Option<VectorType>) -> u8 {
    match vector_type {
        None => 0,
        Some(VectorType::Float32Dense) => 1,
        Some(VectorType::Float64Dense) => 2,
        Some(VectorType::Float1Bit) => 3,
        Some(VectorType::Float8) => 4,
        Some(VectorType::Float32Sparse) => 9,
    }
}

fn decode_vector_type(code: u8) -> Result<Option<VectorType>> {
    match code {
        0 => Ok(None),
        1 => Ok(Some(VectorType::Float32Dense)),
        2 => Ok(Some(VectorType::Float64Dense)),
        3 => Ok(Some(VectorType::Float1Bit)),
        4 => Ok(Some(VectorType::Float8)),
        other => Err(LimboError::Corrupt(format!(
            "unsupported diskann vector type code: {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_roundtrip_and_corruption_checks() {
        let empty = DiskAnnMeta::default();
        assert_eq!(DiskAnnMeta::decode(&empty.encode()).unwrap(), empty);

        let populated = DiskAnnMeta {
            dims: 1536,
            vector_type: Some(VectorType::Float32Dense),
            entry_rowid: Some(-42),
            live_count: 10_000,
            tombstone_count: 17,
        };
        let encoded = populated.encode();
        assert_eq!(encoded.len(), META_BYTE_LEN);
        assert_eq!(DiskAnnMeta::decode(&encoded).unwrap(), populated);

        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert!(DiskAnnMeta::decode(&bad_magic).is_err());

        assert!(DiskAnnMeta::decode(&encoded[..10]).is_err());
    }

    #[test]
    fn node_and_neighbors_roundtrip() {
        let node = DiskAnnNode {
            is_deleted: false,
            vector_blob: vec![1, 2, 3, 4],
            neighbors: vec![10, -5, 42, i64::MAX],
        };
        let record = node.to_record().unwrap();
        let decoded = DiskAnnNode::from_record(Some(&record)).unwrap();
        assert_eq!(decoded, node);

        assert!(decode_neighbors(&[1, 2, 3]).is_err());
    }

    #[test]
    fn params_parse_defaults_and_reject_invalid() {
        let defaults = DiskAnnParams::parse(&HashMap::default()).unwrap();
        assert_eq!(defaults.metric, DiskAnnMetric::Cosine);
        assert_eq!(defaults.max_degree, DEFAULT_MAX_DEGREE);
        assert_eq!(defaults.search_list_size, DEFAULT_SEARCH_LIST_SIZE);
        assert_eq!(defaults.alpha, DEFAULT_ALPHA);
        assert_eq!(defaults.compress, DiskAnnCompression::None);

        let mut custom = HashMap::default();
        custom.insert("METRIC".to_string(), Value::build_text("l2"));
        custom.insert("max_degree".to_string(), Value::from_i64(16));
        custom.insert("search_list_size".to_string(), Value::from_i64(48));
        custom.insert("alpha".to_string(), Value::from_f64(1.4));
        custom.insert("compress".to_string(), Value::build_text("f8"));
        let parsed = DiskAnnParams::parse(&custom).unwrap();
        assert_eq!(parsed.metric, DiskAnnMetric::L2);
        assert_eq!(parsed.max_degree, 16);
        assert_eq!(parsed.search_list_size, 48);
        assert_eq!(parsed.alpha, 1.4);
        assert_eq!(parsed.compress, DiskAnnCompression::Float8);

        let mut l2_1bit = HashMap::default();
        l2_1bit.insert("metric".to_string(), Value::build_text("l2"));
        l2_1bit.insert("compress".to_string(), Value::build_text("1bit"));
        assert!(DiskAnnParams::parse(&l2_1bit).is_err());

        let mut unknown = HashMap::default();
        unknown.insert("bogus".to_string(), Value::from_i64(1));
        assert!(DiskAnnParams::parse(&unknown).is_err());

        let mut bad_alpha = HashMap::default();
        bad_alpha.insert("alpha".to_string(), Value::from_f64(0.5));
        assert!(DiskAnnParams::parse(&bad_alpha).is_err());

        let mut dup_case = HashMap::default();
        dup_case.insert("metric".to_string(), Value::build_text("l2"));
        dup_case.insert("METRIC".to_string(), Value::build_text("cosine"));
        assert!(DiskAnnParams::parse(&dup_case).is_err());

        let mut bad_degree = HashMap::default();
        bad_degree.insert("max_degree".to_string(), Value::from_i64(1));
        assert!(DiskAnnParams::parse(&bad_degree).is_err());
    }

    #[test]
    fn validate_and_compress_reject_incompatible_and_extreme_vectors() {
        let one_bit = operations::text::vector_from_text(VectorType::Float1Bit, "[1, 0, 1]")
            .expect("1bit vector");
        assert!(validate_dense_vector(&one_bit, DiskAnnMetric::Cosine).is_ok());
        assert!(validate_dense_vector(&one_bit, DiskAnnMetric::Dot).is_ok());
        assert!(validate_dense_vector(&one_bit, DiskAnnMetric::L2).is_err());

        let extreme = operations::text::vector_from_text(VectorType::Float32Dense, "[2e38, -2e38]")
            .expect("f32 vector");
        assert!(validate_dense_vector(&extreme, DiskAnnMetric::L2).is_ok());
        assert!(DiskAnnCompression::Float8
            .encode_for_graph(&extreme)
            .is_err());
    }
}
