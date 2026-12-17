use crate::sync::Arc;
use std::fmt;
use std::fmt::{Debug, Display};
use strum::IntoEnumIterator;
use turso_ext::{
    ContextDestructor, FinalizeFunction, InitAggFunction, ScalarFunction, StepFunction,
    ValueDestructor,
};

use crate::translate::collate::{CollationSeq, TextCollation};
use crate::vdbe::array_value::MAX_DIMENSIONS;
use crate::LimboError;

pub type ContextCollationFunction = unsafe extern "C" fn(
    context: usize,
    left_ptr: *const u8,
    left_len: usize,
    right_ptr: *const u8,
    right_len: usize,
) -> i32;

pub trait Deterministic: std::fmt::Display {
    fn is_deterministic(&self) -> bool;
}

pub struct ExternalFunc {
    pub name: String,
    pub func: ExtFunc,
}

/// A collation that an application registered on a connection: a callback
/// that orders two texts.
pub struct ExternalCollation {
    /// The collation that calls this callback.
    pub collation: TextCollation,
    pub name: String,
    pub context: usize,
    pub callback: ContextCollationFunction,
    pub context_destructor: Option<ContextDestructor>,
}

impl ExternalCollation {
    pub fn new(
        name: String,
        context: usize,
        callback: ContextCollationFunction,
        context_destructor: Option<ContextDestructor>,
    ) -> Arc<Self> {
        TextCollation::new_custom(|collation| Self {
            collation,
            name,
            context,
            callback,
            context_destructor,
        })
    }

    pub fn compare(&self, left: &str, right: &str) -> std::cmp::Ordering {
        let result = unsafe {
            (self.callback)(
                self.context,
                left.as_ptr(),
                left.len(),
                right.as_ptr(),
                right.len(),
            )
        };
        result.cmp(&0)
    }
}

impl Drop for ExternalCollation {
    fn drop(&mut self) {
        self.collation.remove_custom();
        if let Some(destructor) = self.context_destructor {
            unsafe { destructor(self.context) };
        }
    }
}

impl Debug for ExternalCollation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalCollation")
            .field("name", &self.name)
            .finish()
    }
}

impl Deterministic for ExternalFunc {
    fn is_deterministic(&self) -> bool {
        match self.func {
            ExtFunc::Scalar { deterministic, .. } | ExtFunc::NativeScalar { deterministic, .. } => {
                deterministic
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ExtFunc {
    Scalar {
        context: usize,
        argc: i32,
        deterministic: bool,
        callback: ScalarFunction,
        context_destructor: Option<ContextDestructor>,
        value_destructor: Option<ValueDestructor>,
        context_owner: Arc<ExternalContext>,
        /// Only functions core registers know it; a loaded extension can't say.
        return_type: Option<ReturnType>,
    },
    Aggregate {
        context: usize,
        argc: i32,
        init: InitAggFunction,
        step: StepFunction,
        finalize: FinalizeFunction,
        context_destructor: Option<ContextDestructor>,
        aggregate_destructor: Option<ContextDestructor>,
        value_destructor: Option<ValueDestructor>,
        context_owner: Arc<ExternalContext>,
    },
    NativeScalar {
        arity: crate::native_ext::FunctionArity,
        deterministic: bool,
        return_type: Option<crate::native_ext::ReturnType>,
        /// Whether a call also gets the type name of each argument, such as
        /// `boolean[]`, as one more text argument per argument, after them.
        /// The type of a record argument has its fields:
        /// `record("id" integer, "s" text)`.
        receives_argument_types: bool,
        /// Whether an argument of a call can name the row of a table of the
        /// query. The argument is then a record of the columns of the row.
        takes_records: bool,
        /// FIXME(pg-catalog): HACK. Set only by
        /// `ExternalFunc::returning_argument_type`, for
        /// date_trunc. The index of the argument
        /// whose type the result has, instead of `return_type`.
        returns_argument_type: Option<usize>,
        function: Arc<dyn crate::native_ext::ScalarFactory>,
    },
    NativeAggregate {
        argc: i32,
        function: Arc<dyn crate::native_ext::AggregateFactory>,
    },
}

#[derive(Debug)]
pub struct ExternalContext {
    context: usize,
    destructor: Option<ContextDestructor>,
}

impl ExternalContext {
    fn new(context: usize, destructor: Option<ContextDestructor>) -> Arc<Self> {
        Arc::new(Self {
            context,
            destructor,
        })
    }
}

impl Drop for ExternalContext {
    fn drop(&mut self) {
        if let Some(destructor) = self.destructor {
            unsafe { destructor(self.context) };
        }
    }
}

impl ExtFunc {
    #[allow(clippy::result_unit_err)]
    pub fn agg_args(&self) -> Result<i32, ()> {
        if let ExtFunc::Aggregate { argc, .. } | ExtFunc::NativeAggregate { argc, .. } = self {
            return Ok(*argc);
        }
        Err(())
    }

    pub fn matches_arg_count(&self, arg_count: usize) -> bool {
        match self {
            Self::NativeScalar { arity, .. } => arity.accepts(arg_count),
            Self::Scalar { argc, .. }
            | Self::Aggregate { argc, .. }
            | Self::NativeAggregate { argc, .. } => *argc < 0 || *argc as usize == arg_count,
        }
    }

    pub fn arg_counts(&self) -> Vec<i32> {
        match self {
            Self::NativeScalar { arity, .. } => arity.arg_counts(),
            Self::Scalar { argc, .. }
            | Self::Aggregate { argc, .. }
            | Self::NativeAggregate { argc, .. } => vec![*argc],
        }
    }

    pub fn receives_argument_types(&self) -> bool {
        matches!(
            self,
            Self::NativeScalar {
                receives_argument_types: true,
                ..
            }
        )
    }

    pub fn takes_records(&self) -> bool {
        matches!(
            self,
            Self::NativeScalar {
                takes_records: true,
                ..
            }
        )
    }

    /// How the type of the function's result follows from its arguments.
    pub fn result_type(&self) -> ResultType {
        match self {
            Self::NativeScalar {
                returns_argument_type: Some(index),
                ..
            } => ResultType::Argument(*index),
            _ => match self.return_type() {
                Some(return_type) => ResultType::Declared(return_type),
                None => ResultType::Unknown,
            },
        }
    }

    pub fn return_type(&self) -> Option<crate::native_ext::ReturnType> {
        match self {
            Self::NativeScalar { return_type, .. } | Self::Scalar { return_type, .. } => {
                *return_type
            }
            Self::Aggregate { .. } | Self::NativeAggregate { .. } => None,
        }
    }

    pub fn is_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { .. } | Self::NativeAggregate { .. })
    }

    pub fn with_aggregate_arg_count(&self, arg_count: usize) -> Self {
        match self {
            Self::Aggregate {
                context,
                init,
                step,
                finalize,
                context_destructor,
                aggregate_destructor,
                value_destructor,
                context_owner,
                ..
            } => Self::Aggregate {
                context: *context,
                argc: arg_count as i32,
                init: *init,
                step: *step,
                finalize: *finalize,
                context_destructor: *context_destructor,
                aggregate_destructor: *aggregate_destructor,
                value_destructor: *value_destructor,
                context_owner: context_owner.clone(),
            },
            Self::NativeAggregate { function, .. } => Self::NativeAggregate {
                argc: arg_count as i32,
                function: function.clone(),
            },
            _ => self.clone(),
        }
    }
}

impl ExternalFunc {
    /// `return_type` is the kind of value the function returns, when it
    /// declares one, so that the type of a call to it is known.
    #[expect(clippy::too_many_arguments)]
    pub fn new_scalar(
        name: String,
        argc: i32,
        deterministic: bool,
        context: usize,
        callback: ScalarFunction,
        context_destructor: Option<ContextDestructor>,
        value_destructor: Option<ValueDestructor>,
        return_type: Option<ReturnType>,
    ) -> crate::Result<Self> {
        Self::validate_arg_count(argc)?;
        Ok(Self {
            name,
            func: ExtFunc::Scalar {
                context,
                argc,
                deterministic,
                callback,
                context_destructor,
                value_destructor,
                context_owner: ExternalContext::new(context, context_destructor),
                return_type,
            },
        })
    }

    pub fn new_aggregate(
        name: String,
        argc: i32,
        context: usize,
        func: (InitAggFunction, StepFunction, FinalizeFunction),
        context_destructor: Option<ContextDestructor>,
        aggregate_destructor: Option<ContextDestructor>,
        value_destructor: Option<ValueDestructor>,
    ) -> crate::Result<Self> {
        Self::validate_arg_count(argc)?;
        Ok(Self {
            name,
            func: ExtFunc::Aggregate {
                context,
                argc,
                init: func.0,
                step: func.1,
                finalize: func.2,
                context_destructor,
                aggregate_destructor,
                value_destructor,
                context_owner: ExternalContext::new(context, context_destructor),
            },
        })
    }

    pub(crate) fn validate_arg_count(argc: i32) -> crate::Result<()> {
        if argc < -1 {
            return Err(LimboError::InvalidArgument(
                "function argument count must be at least -1".into(),
            ));
        }
        Ok(())
    }
}

impl Debug for ExternalFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

impl Display for ExternalFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[cfg(feature = "json")]
#[derive(Debug, Clone, PartialEq, strum::EnumIter)]
pub enum JsonFunc {
    Json,
    Jsonb,
    JsonArray,
    JsonbArray,
    JsonArrayLength,
    JsonArrowExtract,
    JsonArrowShiftExtract,
    JsonExtract,
    JsonbExtract,
    JsonObject,
    JsonbObject,
    JsonType,
    JsonErrorPosition,
    JsonValid,
    JsonPatch,
    JsonbPatch,
    JsonRemove,
    JsonbRemove,
    JsonReplace,
    JsonbReplace,
    JsonInsert,
    JsonbInsert,
    JsonPretty,
    JsonSet,
    JsonbSet,
    JsonQuote,
}

#[cfg(feature = "json")]
impl Deterministic for JsonFunc {
    fn is_deterministic(&self) -> bool {
        true
    }
}

#[cfg(feature = "json")]
impl JsonFunc {
    pub fn return_type(&self) -> Option<ReturnType> {
        match self {
            Self::Json
            | Self::JsonArray
            | Self::JsonObject
            | Self::JsonPatch
            | Self::JsonRemove
            | Self::JsonReplace
            | Self::JsonInsert
            | Self::JsonSet
            | Self::JsonPretty
            | Self::JsonQuote
            | Self::JsonType => Some(ReturnType::Text),
            Self::Jsonb
            | Self::JsonbArray
            | Self::JsonbObject
            | Self::JsonbPatch
            | Self::JsonbRemove
            | Self::JsonbReplace
            | Self::JsonbInsert
            | Self::JsonbSet => Some(ReturnType::Blob),
            Self::JsonArrayLength | Self::JsonErrorPosition | Self::JsonValid => {
                Some(ReturnType::Integer)
            }
            // `->` returns the extracted value as JSON text.
            Self::JsonArrowExtract => Some(ReturnType::Text),
            // The extracted value, which may have any type.
            Self::JsonArrowShiftExtract | Self::JsonExtract | Self::JsonbExtract => None,
        }
    }
}

#[cfg(feature = "json")]
impl Display for JsonFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Json => "json",
                Self::Jsonb => "jsonb",
                Self::JsonArray => "json_array",
                Self::JsonbArray => "jsonb_array",
                Self::JsonExtract => "json_extract",
                Self::JsonbExtract => "jsonb_extract",
                Self::JsonArrayLength => "json_array_length",
                Self::JsonArrowExtract => "->",
                Self::JsonArrowShiftExtract => "->>",
                Self::JsonObject => "json_object",
                Self::JsonbObject => "jsonb_object",
                Self::JsonType => "json_type",
                Self::JsonErrorPosition => "json_error_position",
                Self::JsonValid => "json_valid",
                Self::JsonPatch => "json_patch",
                Self::JsonbPatch => "jsonb_patch",
                Self::JsonRemove => "json_remove",
                Self::JsonbRemove => "jsonb_remove",
                Self::JsonReplace => "json_replace",
                Self::JsonbReplace => "jsonb_replace",
                Self::JsonInsert => "json_insert",
                Self::JsonbInsert => "jsonb_insert",
                Self::JsonPretty => "json_pretty",
                Self::JsonSet => "json_set",
                Self::JsonbSet => "jsonb_set",
                Self::JsonQuote => "json_quote",
            }
        )
    }
}

#[cfg(feature = "json")]
impl JsonFunc {
    /// Returns true for operator-style entries that should not appear in PRAGMA function_list.
    pub fn is_internal(&self) -> bool {
        matches!(self, Self::JsonArrowExtract | Self::JsonArrowShiftExtract)
    }

    pub fn arities(&self) -> &'static [i32] {
        match self {
            Self::Json | Self::Jsonb | Self::JsonQuote | Self::JsonErrorPosition => &[1],
            Self::JsonPatch | Self::JsonbPatch => &[2],
            Self::JsonArrayLength | Self::JsonType | Self::JsonValid | Self::JsonPretty => &[1, 2],
            // Operators — filtered out, arity doesn't matter
            Self::JsonArrowExtract | Self::JsonArrowShiftExtract => &[2],
            Self::JsonArray
            | Self::JsonbArray
            | Self::JsonExtract
            | Self::JsonbExtract
            | Self::JsonObject
            | Self::JsonbObject
            | Self::JsonRemove
            | Self::JsonbRemove
            | Self::JsonReplace
            | Self::JsonbReplace
            | Self::JsonInsert
            | Self::JsonbInsert
            | Self::JsonSet
            | Self::JsonbSet => &[-1],
        }
    }
}

#[derive(Debug, Clone, strum::EnumIter)]
pub enum VectorFunc {
    Vector,
    Vector32,
    Vector32Sparse,
    Vector64,
    Vector8,
    Vector1Bit,
    VectorExtract,
    VectorDistanceCos,
    VectorDistanceL2,
    VectorDistanceJaccard,
    VectorDistanceDot,
    VectorConcat,
    VectorSlice,
}

impl Deterministic for VectorFunc {
    fn is_deterministic(&self) -> bool {
        true
    }
}

impl VectorFunc {
    pub fn return_type(&self) -> Option<ReturnType> {
        Some(match self {
            Self::Vector
            | Self::Vector32
            | Self::Vector32Sparse
            | Self::Vector64
            | Self::Vector8
            | Self::Vector1Bit
            | Self::VectorConcat
            | Self::VectorSlice => ReturnType::Blob,
            Self::VectorExtract => ReturnType::Text,
            Self::VectorDistanceCos
            | Self::VectorDistanceL2
            | Self::VectorDistanceJaccard
            | Self::VectorDistanceDot => ReturnType::Real,
        })
    }
}

impl Display for VectorFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = match self {
            Self::Vector => "vector",
            Self::Vector32 => "vector32",
            Self::Vector32Sparse => "vector32_sparse",
            Self::Vector64 => "vector64",
            Self::Vector8 => "vector8",
            Self::Vector1Bit => "vector1bit",
            Self::VectorExtract => "vector_extract",
            Self::VectorDistanceCos => "vector_distance_cos",
            Self::VectorDistanceL2 => "vector_distance_l2",
            Self::VectorDistanceJaccard => "vector_distance_jaccard",
            Self::VectorDistanceDot => "vector_distance_dot",
            Self::VectorConcat => "vector_concat",
            Self::VectorSlice => "vector_slice",
        };
        write!(f, "{str}")
    }
}

impl VectorFunc {
    pub fn arities(&self) -> &'static [i32] {
        match self {
            Self::Vector
            | Self::Vector32
            | Self::Vector32Sparse
            | Self::Vector64
            | Self::Vector8
            | Self::Vector1Bit
            | Self::VectorExtract => &[1],
            Self::VectorDistanceCos
            | Self::VectorDistanceL2
            | Self::VectorDistanceJaccard
            | Self::VectorDistanceDot
            | Self::VectorConcat => &[2],
            Self::VectorSlice => &[3],
        }
    }
}

/// Full-text search functions
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[derive(Debug, Clone, PartialEq, strum::EnumIter)]
pub enum FtsFunc {
    /// fts_score(col1, col2, ..., query): computes FTS relevance score
    /// When used with an FTS index, the optimizer routes through the index method
    Score,
    /// fts_match(col1, col2, ..., query): returns true if document matches query
    /// Used in WHERE clause for filtering rows by FTS match
    Match,
    /// fts_highlight(text, query, before_tag, after_tag): returns text with matching terms highlighted
    /// Wraps matching query terms in the text with before_tag and after_tag markers
    Highlight,
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
impl FtsFunc {
    pub fn is_deterministic(&self) -> bool {
        true
    }

    pub fn arities(&self) -> &'static [i32] {
        match self {
            Self::Highlight => &[4],
            // Score and Match take variable columns + query
            Self::Score | Self::Match => &[-1],
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
impl Display for FtsFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = match self {
            Self::Score => "fts_score",
            Self::Match => "fts_match",
            Self::Highlight => "fts_highlight",
        };
        write!(f, "{str}")
    }
}

#[derive(Debug, Clone, strum::EnumIter)]
pub enum AggFunc {
    Avg,
    /// COUNT(expr)
    Count,
    /// COUNT(*) or COUNT()
    Count0,
    GroupConcat,
    Max,
    Min,
    StringAgg,
    Sum,
    Total,
    #[cfg(feature = "json")]
    JsonbGroupArray,
    #[cfg(feature = "json")]
    JsonGroupArray,
    #[cfg(feature = "json")]
    JsonbGroupObject,
    #[cfg(feature = "json")]
    JsonGroupObject,
    ArrayAgg,
    /// `mode() WITHIN GROUP (ORDER BY x)` — most frequent value of `x`.
    /// Stored args (post-planning): `[value]`.
    #[strum(disabled)]
    Mode,
    /// `percentile_cont(fraction) WITHIN GROUP (ORDER BY x)` — interpolated percentile.
    /// Stored args (post-planning): `[value, fraction]`.
    #[strum(disabled)]
    PercentileCont,
    /// `percentile_disc(fraction) WITHIN GROUP (ORDER BY x)` — discrete percentile.
    /// Stored args (post-planning): `[value, fraction]`.
    #[strum(disabled)]
    PercentileDisc,
    #[strum(disabled)]
    External(Arc<ExtFunc>),
    /// An aggregate function of a dialect that types, which the dialect's
    /// typer chose for the call (pg_proc.prokind 'a' in PostgreSQL), with
    /// the code that the dialect gave for it.
    #[strum(disabled)]
    Dialect(Arc<crate::dialect::DialectAggregate>),
}

#[derive(Debug, Clone, strum::EnumIter)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    #[strum(disabled)]
    External(Arc<ExtFunc>),
}

impl WindowFunc {
    /// SQL name of this window function. Matches the strings used by
    /// `Display` so EXPLAIN output and error messages agree.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::RowNumber => "row_number",
            Self::Rank => "rank",
            Self::DenseRank => "dense_rank",
            Self::PercentRank => "percent_rank",
            Self::CumeDist => "cume_dist",
            Self::Ntile => "ntile",
            Self::Lag => "lag",
            Self::Lead => "lead",
            Self::FirstValue => "first_value",
            Self::LastValue => "last_value",
            Self::NthValue => "nth_value",
            Self::External(_) => unreachable!(
                "WindowFunc::External is not constructible: ExtFunc has no Window variant"
            ),
        }
    }

    pub fn arities(&self) -> &'static [i32] {
        match self {
            Self::RowNumber | Self::Rank | Self::DenseRank | Self::PercentRank | Self::CumeDist => {
                &[0]
            }
            Self::Ntile | Self::FirstValue | Self::LastValue => &[1],
            Self::NthValue => &[2],
            Self::Lag | Self::Lead => &[1, 2, 3],
            Self::External(_) => unreachable!(
                "WindowFunc::External is not constructible: ExtFunc has no Window variant"
            ),
        }
    }

    /// Whether name resolution + runtime dispatch are wired up. Stub variants
    /// must not be advertised via `pragma_function_list`, or introspection
    /// drifts ahead of the resolver and users get "no such function" when
    /// they try to call them.
    pub fn is_implemented(&self) -> bool {
        matches!(
            self,
            Self::RowNumber
                | Self::Rank
                | Self::DenseRank
                | Self::FirstValue
                | Self::LastValue
                | Self::NthValue
                | Self::Lag
                | Self::Lead
                | Self::Ntile
                | Self::PercentRank
                | Self::CumeDist
        )
    }

    /// The hardcoded frame this built-in evaluates over, overriding any
    /// user-written FRAME clause.
    /// - `Some(frame)` = even if the user provides an explicit frame, it's ignored in favor of this hardcoded frame.
    /// - `None` = the function honors the user's frame, falling back to Frame::default() when user hasn't specified one.
    ///
    /// This is taken from SQLite's `sqlite3WindowUpdate` table at `window.c:699-708`.
    pub fn coerced_frame(&self) -> Option<crate::translate::plan::Frame> {
        use crate::ast::{Expr, FrameBound, FrameMode, Literal};
        use crate::translate::plan::Frame;
        match self {
            // Lag shares row_number's streaming frame even though its lookup
            // can point forward (negative offset): SQLite emits a row as soon
            // as the row after it is buffered, so a forward lookup past that
            // one row misses and yields the default — behavior we match by
            // using the same frame rather than caching the whole partition.
            Self::RowNumber | Self::Lag => Some(Frame {
                mode: FrameMode::Rows,
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::CurrentRow,
                exclude: None,
            }),
            Self::Rank | Self::DenseRank => Some(Frame {
                mode: FrameMode::Range,
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::CurrentRow,
                exclude: None,
            }),
            Self::PercentRank => Some(Frame {
                mode: FrameMode::Groups,
                start: FrameBound::CurrentRow,
                end: FrameBound::UnboundedFollowing,
                exclude: None,
            }),
            Self::CumeDist => Some(Frame {
                mode: FrameMode::Groups,
                start: FrameBound::Following(Box::new(Expr::Literal(Literal::Numeric(
                    "1".to_string(),
                )))),
                end: FrameBound::UnboundedFollowing,
                exclude: None,
            }),
            Self::Ntile => Some(Frame {
                mode: FrameMode::Rows,
                start: FrameBound::CurrentRow,
                end: FrameBound::UnboundedFollowing,
                exclude: None,
            }),
            Self::Lead => Some(Frame {
                mode: FrameMode::Rows,
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::UnboundedFollowing,
                exclude: None,
            }),
            Self::FirstValue | Self::LastValue | Self::NthValue => None,
            Self::External(_) => unreachable!(
                "WindowFunc::External is not constructible: ExtFunc has no Window variant"
            ),
        }
    }
}

impl PartialEq for WindowFunc {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::RowNumber, Self::RowNumber)
            | (Self::Rank, Self::Rank)
            | (Self::DenseRank, Self::DenseRank)
            | (Self::PercentRank, Self::PercentRank)
            | (Self::CumeDist, Self::CumeDist)
            | (Self::Ntile, Self::Ntile)
            | (Self::Lag, Self::Lag)
            | (Self::Lead, Self::Lead)
            | (Self::FirstValue, Self::FirstValue)
            | (Self::LastValue, Self::LastValue)
            | (Self::NthValue, Self::NthValue) => true,
            (Self::External(a), Self::External(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl Eq for WindowFunc {}

impl Deterministic for WindowFunc {
    fn is_deterministic(&self) -> bool {
        match self {
            Self::RowNumber
            | Self::Rank
            | Self::DenseRank
            | Self::PercentRank
            | Self::CumeDist
            | Self::Ntile
            | Self::Lag
            | Self::Lead
            | Self::FirstValue
            | Self::LastValue
            | Self::NthValue => true,
            Self::External(_) => unreachable!(
                "WindowFunc::External is not constructible: ExtFunc has no Window variant"
            ),
        }
    }
}

impl std::fmt::Display for WindowFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Function reference used by AggStep / AggValue / AggFinal opcodes.
/// Aggregates used in window context and pure window functions share the same
/// step/value dispatch path; this enum carries which side of that split a
/// particular call belongs to.
#[derive(Debug, Clone)]
pub enum AccumulatorFunc {
    Agg(AggFunc),
    Window(WindowFunc),
}

impl AccumulatorFunc {
    /// Whether the aggregate compares its argument values, and so uses the
    /// collation of its AggStep.
    pub fn compares_values(&self) -> bool {
        matches!(
            self,
            Self::Agg(
                AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::Mode
                    | AggFunc::PercentileCont
                    | AggFunc::PercentileDisc
            )
        )
    }

    /// Extract the inner `AggFunc` when this kind is known to be an
    /// aggregate. `unreachable!`s on `Window(...)` — the only opcodes
    /// that carry an `AccumulatorFunc` are the AggStep / AggValue /
    /// AggFinal trio, and the call sites that emit those wrap aggregates
    /// only. A `Window` value reaching here is a planner bug.
    pub fn expect_agg(&self) -> &AggFunc {
        match self {
            Self::Agg(f) => f,
            Self::Window(f) => {
                unreachable!("window function {f} reached an aggregate-only dispatch path")
            }
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Agg(f) => f.as_str(),
            Self::Window(f) => f.as_str(),
        }
    }
}

impl PartialEq for AggFunc {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Avg, Self::Avg)
            | (Self::Count, Self::Count)
            | (Self::GroupConcat, Self::GroupConcat)
            | (Self::Max, Self::Max)
            | (Self::Min, Self::Min)
            | (Self::StringAgg, Self::StringAgg)
            | (Self::Sum, Self::Sum)
            | (Self::Total, Self::Total)
            | (Self::ArrayAgg, Self::ArrayAgg)
            | (Self::Mode, Self::Mode)
            | (Self::PercentileCont, Self::PercentileCont)
            | (Self::PercentileDisc, Self::PercentileDisc) => true,
            (Self::External(a), Self::External(b)) => Arc::ptr_eq(a, b),
            (Self::Dialect(a), Self::Dialect(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl Deterministic for AggFunc {
    fn is_deterministic(&self) -> bool {
        false // consider aggregate functions nondeterministic since they depend on the number of rows, not only the input arguments
    }
}
impl std::fmt::Display for AggFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl AggFunc {
    pub fn num_args(&self) -> usize {
        match self {
            Self::Avg => 1,
            Self::Count0 => 0,
            Self::Count => 1,
            Self::GroupConcat => 1,
            Self::Max => 1,
            Self::Min => 1,
            Self::StringAgg => 2,
            Self::Sum => 1,
            Self::Total => 1,
            Self::ArrayAgg => 1,
            // Ordered-set aggregates: args are rewritten by the planner to
            // `[value]` (mode) or `[value, fraction]` (percentiles).
            Self::Mode => 1,
            Self::PercentileCont | Self::PercentileDisc => 2,
            #[cfg(feature = "json")]
            Self::JsonGroupArray | Self::JsonbGroupArray => 1,
            #[cfg(feature = "json")]
            Self::JsonGroupObject | Self::JsonbGroupObject => 2,
            Self::External(func) => func
                .agg_args()
                .map(|argc| argc.max(0) as usize)
                .unwrap_or(0),
            Self::Dialect(_) => {
                unreachable!("the dialect's typer checked the arguments of its aggregate")
            }
        }
    }

    /// Returns all valid arities for this aggregate function.
    /// Most aggregates have a single arity, but group_concat accepts 1 or 2 args.
    pub fn arities(&self) -> &'static [i32] {
        match self {
            Self::Avg => &[1],
            Self::Count0 => &[0],
            Self::Count => &[1],
            Self::GroupConcat => &[1, 2],
            Self::Max => &[1],
            Self::Min => &[1],
            Self::StringAgg => &[2],
            Self::Sum => &[1],
            Self::Total => &[1],
            Self::ArrayAgg => &[1],
            Self::Mode => &[1],
            Self::PercentileCont | Self::PercentileDisc => &[2],
            #[cfg(feature = "json")]
            Self::JsonGroupArray | Self::JsonbGroupArray => &[1],
            #[cfg(feature = "json")]
            Self::JsonGroupObject | Self::JsonbGroupObject => &[2],
            Self::External(_) => &[-1],
            Self::Dialect(_) => {
                unreachable!("the dialect's typer checked the arguments of its aggregate")
            }
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Avg => "avg",
            Self::Count0 => "count",
            Self::Count => "count",
            Self::GroupConcat => "group_concat",
            Self::Max => "max",
            Self::Min => "min",
            Self::StringAgg => "string_agg",
            Self::Sum => "sum",
            Self::Total => "total",
            Self::ArrayAgg => "array_agg",
            Self::Mode => "mode",
            Self::PercentileCont => "percentile_cont",
            Self::PercentileDisc => "percentile_disc",
            #[cfg(feature = "json")]
            Self::JsonbGroupArray => "jsonb_group_array",
            #[cfg(feature = "json")]
            Self::JsonGroupArray => "json_group_array",
            #[cfg(feature = "json")]
            Self::JsonbGroupObject => "jsonb_group_object",
            #[cfg(feature = "json")]
            Self::JsonGroupObject => "json_group_object",
            Self::External(_) => "extension function",
            Self::Dialect(_) => "aggregate of the dialect",
        }
    }
}

#[derive(Debug, Clone, PartialEq, strum::EnumIter)]
pub enum ScalarFunc {
    Cast,
    Changes,
    Char,
    Coalesce,
    Concat,
    ConcatWs,
    Glob,
    IfNull,
    Iif,
    Instr,
    Like,
    Abs,
    Upper,
    Lower,
    Random,
    RandomBlob,
    Trim,
    LTrim,
    RTrim,
    Round,
    Length,
    OctetLength,
    Min,
    Max,
    Nullif,
    Sign,
    Substr,
    Substring,
    Soundex,
    Date,
    Time,
    TotalChanges,
    DateTime,
    Subtype,
    Typeof,
    Unicode,
    Unistr,
    UnistrQuote,
    Quote,
    SqliteVersion,
    TursoVersion,
    SqliteSourceId,
    UnixEpoch,
    JulianDay,
    Hex,
    Unhex,
    GetByte,
    SetByte,
    ZeroBlob,
    LastInsertRowid,
    Replace,
    #[cfg(feature = "fs")]
    #[cfg(not(target_family = "wasm"))]
    LoadExtension,
    StrfTime,
    Printf,
    Likely,
    TimeDiff,
    Likelihood,
    TableColumnsJsonArray,
    BinRecordJsonObject,
    Attach,
    Detach,
    Unlikely,
    StatInit,
    StatPush,
    StatGet,
    ConnTxnId,
    IsAutocommit,
    SequenceWatermark,
    // Test type functions (for custom type system testing)
    TestUintEncode,
    /// Test-only: returns a monotonically increasing 64-bit integer on every
    /// evaluation. Used to verify that the planner does not deduplicate
    /// equivalent SQL calls that contain nondeterministic functions.
    #[cfg(feature = "test_helper")]
    TestNondetCounter,
    StringReverse,
    // SQL-standard string and math extensions (PG/MySQL/Oracle compatible)
    Gcd,
    Lcm,
    Repeat,
    Lpad,
    Rpad,
    // Built-in type support functions
    BooleanToInt,
    IntToBoolean,
    EnumInvalidLabel,
    // Numeric type functions
    NumericFit,
    // Array construction / element access (desugared from ARRAY[…] and expr[n] syntax)
    Array,
    ArrayElement,
    ArraySetElement,
    // Array utility functions
    ArrayLength,
    Cardinality,
    ArrayLower,
    ArrayUpper,
    ArrayAppend,
    ArrayPrepend,
    ArrayCat,
    ArrayRemove,
    ArrayContains,
    ArrayPosition,
    ArraySlice,
    StringToArray,
    ArrayToString,
    ArrayOverlap,
    ArrayContainsAll,
    /// `record(name1, value1, name2, value2, ...)`: a record with a field for
    /// each name. The binder writes it for the row of a table.
    Record,
    // Struct/Union construction and access
    StructPack,
    StructExtractFunc,
    UnionValueFunc,
    UnionTagFunc,
    UnionExtractFunc,
    // Sequence functions
    NextVal,
    CurrVal,
    /// currval of a name that the statement computes when it runs. The
    /// translator makes it from a call of currval whose argument is not a
    /// string literal. PostgreSQL looks such a name up when the statement
    /// runs, as the current role, so the lookup needs USAGE on the namespace
    /// that the name gives. A string literal is looked up when the statement
    /// is analyzed.
    CurrValOfComputedName,
    SetVal,
}

impl Deterministic for ScalarFunc {
    fn is_deterministic(&self) -> bool {
        match self {
            ScalarFunc::Cast => true,
            ScalarFunc::Changes => false, // depends on DB state
            ScalarFunc::Char => true,
            ScalarFunc::Coalesce => true,
            ScalarFunc::Concat => true,
            ScalarFunc::ConcatWs => true,
            ScalarFunc::Glob => true,
            ScalarFunc::IfNull => true,
            ScalarFunc::Iif => true,
            ScalarFunc::Instr => true,
            ScalarFunc::Like => true,
            ScalarFunc::Abs => true,
            ScalarFunc::Upper => true,
            ScalarFunc::Lower => true,
            ScalarFunc::Random => false,     // duh
            ScalarFunc::RandomBlob => false, // duh
            ScalarFunc::Trim => true,
            ScalarFunc::LTrim => true,
            ScalarFunc::RTrim => true,
            ScalarFunc::Round => true,
            ScalarFunc::Length => true,
            ScalarFunc::OctetLength => true,
            ScalarFunc::Min => true,
            ScalarFunc::Max => true,
            ScalarFunc::Nullif => true,
            ScalarFunc::Sign => true,
            ScalarFunc::Substr => true,
            ScalarFunc::Substring => true,
            ScalarFunc::Soundex => true,
            ScalarFunc::Date => false,
            ScalarFunc::Time => false,
            ScalarFunc::TotalChanges => false,
            ScalarFunc::DateTime => false,
            ScalarFunc::Subtype => true,
            ScalarFunc::Typeof => true,
            ScalarFunc::Unicode => true,
            ScalarFunc::Unistr => true,
            ScalarFunc::UnistrQuote => true,
            ScalarFunc::Quote => true,
            ScalarFunc::SqliteVersion => false,
            ScalarFunc::TursoVersion => false,
            ScalarFunc::SqliteSourceId => false,
            ScalarFunc::UnixEpoch => false,
            ScalarFunc::JulianDay => false,
            ScalarFunc::Hex => true,
            ScalarFunc::Unhex => true,
            ScalarFunc::GetByte => true,
            ScalarFunc::SetByte => true,
            ScalarFunc::ZeroBlob => true,
            ScalarFunc::LastInsertRowid => false,
            ScalarFunc::Replace => true,
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            ScalarFunc::LoadExtension => false,
            ScalarFunc::StrfTime => false,
            ScalarFunc::Printf => true,
            ScalarFunc::Likely => true,
            ScalarFunc::TimeDiff => false,
            ScalarFunc::Likelihood => true,
            ScalarFunc::TableColumnsJsonArray => true, // while columns of the table can change with DDL statements, within single query plan it's static
            ScalarFunc::BinRecordJsonObject => true,
            ScalarFunc::Attach => false, // changes database state
            ScalarFunc::Detach => false, // changes database state
            ScalarFunc::Unlikely => true,
            ScalarFunc::StatInit => false, // internal ANALYZE function
            ScalarFunc::StatPush => false, // internal ANALYZE function
            ScalarFunc::StatGet => false,  // internal ANALYZE function
            ScalarFunc::ConnTxnId => false, // depends on connection state
            ScalarFunc::IsAutocommit => false, // depends on connection state
            ScalarFunc::SequenceWatermark => false, // depends on active MVCC transactions
            ScalarFunc::TestUintEncode | ScalarFunc::StringReverse => true,
            ScalarFunc::Gcd
            | ScalarFunc::Lcm
            | ScalarFunc::Repeat
            | ScalarFunc::Lpad
            | ScalarFunc::Rpad => true,
            #[cfg(feature = "test_helper")]
            ScalarFunc::TestNondetCounter => false,
            ScalarFunc::BooleanToInt
            | ScalarFunc::IntToBoolean
            | ScalarFunc::EnumInvalidLabel
            | ScalarFunc::NumericFit => true,
            ScalarFunc::Array
            | ScalarFunc::ArrayElement
            | ScalarFunc::ArraySetElement
            | ScalarFunc::ArrayLength
            | ScalarFunc::Cardinality
            | ScalarFunc::ArrayLower
            | ScalarFunc::ArrayUpper
            | ScalarFunc::ArrayAppend
            | ScalarFunc::ArrayPrepend
            | ScalarFunc::ArrayCat
            | ScalarFunc::ArrayRemove
            | ScalarFunc::ArrayContains
            | ScalarFunc::ArrayPosition
            | ScalarFunc::ArraySlice
            | ScalarFunc::StringToArray
            | ScalarFunc::ArrayToString
            | ScalarFunc::ArrayOverlap
            | ScalarFunc::ArrayContainsAll
            | ScalarFunc::Record => true,
            ScalarFunc::StructPack
            | ScalarFunc::StructExtractFunc
            | ScalarFunc::UnionValueFunc
            | ScalarFunc::UnionTagFunc
            | ScalarFunc::UnionExtractFunc => true,
            ScalarFunc::NextVal
            | ScalarFunc::CurrVal
            | ScalarFunc::CurrValOfComputedName
            | ScalarFunc::SetVal => false,
        }
    }
}

impl ScalarFunc {
    /// How the type of the function's result follows from its arguments.
    pub fn result_type(&self) -> ResultType {
        match self {
            Self::Coalesce | Self::IfNull | Self::Min | Self::Max => ResultType::OneOfTheArguments,
            Self::Iif => ResultType::OneOfTheIifValues,
            Self::Nullif
            | Self::Likely
            | Self::Unlikely
            | Self::Likelihood => ResultType::FirstArgument,
            Self::Abs => ResultType::AbsOfTheFirstArgument,
            // A real for a real argument; see MathFunc::result_type.
            Self::Round => ResultType::RealForARealArgument,
            Self::Substr | Self::Substring => ResultType::TextOrBlobLikeTheFirstArgument,
            Self::ArrayElement => ResultType::ElementOfTheFirstArgument,
            // CAST is translated as an expression, never called by name.
            Self::Cast
            | Self::StructExtractFunc
            | Self::UnionExtractFunc
            // An integer, or a real with the 'subsec' modifier.
            | Self::UnixEpoch
            // A record type with the fields that the call names, which the
            // type of the call gives.
            | Self::Record
            // A value of whatever struct or union type it is compared with or
            // stored in, such as `pos <> struct_pack(0, 0)` on a point column.
            | Self::StructPack
            | Self::UnionValueFunc
            // Always NULL.
            | Self::Attach
            | Self::Detach => ResultType::Unknown,
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            Self::LoadExtension => ResultType::Unknown,
            Self::Changes
            | Self::TotalChanges
            | Self::LastInsertRowid
            | Self::Instr
            | Self::Random
            | Self::Length
            | Self::OctetLength
            | Self::Sign
            | Self::Subtype
            | Self::Unicode
            | Self::GetByte
            | Self::ConnTxnId
            | Self::IsAutocommit
            | Self::SequenceWatermark
            | Self::Gcd
            | Self::Lcm
            | Self::BooleanToInt
            | Self::ArrayLength
            | Self::Cardinality
            | Self::ArrayLower
            | Self::ArrayUpper
            | Self::ArrayPosition
            | Self::NextVal
            | Self::CurrVal
            | Self::CurrValOfComputedName
            | Self::SetVal => ResultType::Declared(ReturnType::Integer),
            Self::Glob
            | Self::Like
            | Self::ArrayContains
            | Self::ArrayOverlap
            | Self::ArrayContainsAll => ResultType::Declared(ReturnType::Boolean),
            #[cfg(feature = "test_helper")]
            Self::TestNondetCounter => ResultType::Declared(ReturnType::Integer),
            Self::JulianDay => ResultType::Declared(ReturnType::Real),
            Self::Char
            | Self::Concat
            | Self::ConcatWs
            | Self::Upper
            | Self::Lower
            | Self::Trim
            | Self::LTrim
            | Self::RTrim
            | Self::Replace
            | Self::Soundex
            | Self::Date
            | Self::Time
            | Self::DateTime
            | Self::StrfTime
            | Self::TimeDiff
            | Self::Typeof
            | Self::Unistr
            | Self::UnistrQuote
            | Self::Quote
            | Self::SqliteVersion
            | Self::TursoVersion
            | Self::SqliteSourceId
            | Self::Hex
            | Self::Printf
            | Self::TableColumnsJsonArray
            | Self::BinRecordJsonObject
            | Self::StringReverse
            | Self::Repeat
            | Self::Lpad
            | Self::Rpad
            | Self::EnumInvalidLabel
            | Self::IntToBoolean
            | Self::ArrayToString
            | Self::TestUintEncode
            | Self::StatGet
            | Self::UnionTagFunc => ResultType::Declared(ReturnType::Text),
            Self::RandomBlob
            | Self::ZeroBlob
            | Self::Unhex
            | Self::SetByte
            | Self::NumericFit
            | Self::StatInit
            | Self::StatPush => ResultType::Declared(ReturnType::Blob),
            Self::Array
            | Self::ArraySetElement
            | Self::ArrayAppend
            | Self::ArrayPrepend
            | Self::ArrayCat
            | Self::ArrayRemove
            | Self::ArraySlice
            | Self::StringToArray => ResultType::Declared(ReturnType::Array),
        }
    }

    /// Whether the function compares the elements of its array arguments
    /// with each other or with its other arguments, as `array_position(a, x)`
    /// does, or makes its arguments and their elements the elements of one
    /// array, as `ARRAY[x, y]` and `array_append(a, x)` do. Then those values
    /// must compare. A function that turns its arguments into text, such as
    /// `concat`, compares nothing.
    pub fn compares_or_combines_array_elements(&self) -> bool {
        match self {
            Self::Array
            | Self::ArraySetElement
            | Self::ArrayAppend
            | Self::ArrayPrepend
            | Self::ArrayCat
            | Self::ArrayRemove
            | Self::ArrayContains
            | Self::ArrayPosition
            | Self::ArrayOverlap
            | Self::ArrayContainsAll => true,
            Self::Cast
            | Self::Changes
            | Self::Char
            | Self::Coalesce
            | Self::Concat
            | Self::ConcatWs
            | Self::Glob
            | Self::IfNull
            | Self::Iif
            | Self::Instr
            | Self::Like
            | Self::Abs
            | Self::Upper
            | Self::Lower
            | Self::Random
            | Self::RandomBlob
            | Self::Trim
            | Self::LTrim
            | Self::RTrim
            | Self::Round
            | Self::Length
            | Self::OctetLength
            | Self::Min
            | Self::Max
            | Self::Nullif
            | Self::Sign
            | Self::Substr
            | Self::Substring
            | Self::Soundex
            | Self::Date
            | Self::Time
            | Self::TotalChanges
            | Self::DateTime
            | Self::Subtype
            | Self::Typeof
            | Self::Unicode
            | Self::Unistr
            | Self::UnistrQuote
            | Self::Quote
            | Self::SqliteVersion
            | Self::TursoVersion
            | Self::SqliteSourceId
            | Self::UnixEpoch
            | Self::JulianDay
            | Self::Hex
            | Self::Unhex
            | Self::GetByte
            | Self::SetByte
            | Self::ZeroBlob
            | Self::LastInsertRowid
            | Self::Replace
            | Self::StrfTime
            | Self::Printf
            | Self::Likely
            | Self::TimeDiff
            | Self::Likelihood
            | Self::TableColumnsJsonArray
            | Self::BinRecordJsonObject
            | Self::Attach
            | Self::Detach
            | Self::Unlikely
            | Self::StatInit
            | Self::StatPush
            | Self::StatGet
            | Self::ConnTxnId
            | Self::IsAutocommit
            | Self::SequenceWatermark
            | Self::TestUintEncode
            | Self::StringReverse
            | Self::Gcd
            | Self::Lcm
            | Self::Repeat
            | Self::Lpad
            | Self::Rpad
            | Self::BooleanToInt
            | Self::IntToBoolean
            | Self::EnumInvalidLabel
            | Self::NumericFit
            | Self::ArrayElement
            | Self::ArrayLength
            | Self::Cardinality
            | Self::ArrayLower
            | Self::ArrayUpper
            | Self::ArraySlice
            | Self::StringToArray
            | Self::ArrayToString
            | Self::Record
            | Self::StructPack
            | Self::StructExtractFunc
            | Self::UnionValueFunc
            | Self::UnionTagFunc
            | Self::UnionExtractFunc
            | Self::NextVal
            | Self::CurrVal
            | Self::CurrValOfComputedName
            | Self::SetVal => false,
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            Self::LoadExtension => false,
            #[cfg(feature = "test_helper")]
            Self::TestNondetCounter => false,
        }
    }

    pub fn is_date_time_function(&self) -> bool {
        matches!(
            self,
            Self::Date
                | Self::Time
                | Self::DateTime
                | Self::JulianDay
                | Self::UnixEpoch
                | Self::StrfTime
                | Self::TimeDiff
        )
    }
}

impl Display for ScalarFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = match self {
            Self::Cast => "cast",
            Self::Changes => "changes",
            Self::Char => "char",
            Self::Coalesce => "coalesce",
            Self::Concat => "concat",
            Self::ConcatWs => "concat_ws",
            Self::Glob => "glob",
            Self::IfNull => "ifnull",
            Self::Iif => "iif",
            Self::Instr => "instr",
            Self::Like => "like",
            Self::Abs => "abs",
            Self::Upper => "upper",
            Self::Lower => "lower",
            Self::Random => "random",
            Self::RandomBlob => "randomblob",
            Self::Trim => "trim",
            Self::LTrim => "ltrim",
            Self::RTrim => "rtrim",
            Self::Round => "round",
            Self::Length => "length",
            Self::OctetLength => "octet_length",
            Self::Min => "min",
            Self::Max => "max",
            Self::Nullif => "nullif",
            Self::Sign => "sign",
            Self::Substr => "substr",
            Self::Substring => "substring",
            Self::Soundex => "soundex",
            Self::Date => "date",
            Self::Time => "time",
            Self::TotalChanges => "total_changes",
            Self::Subtype => "subtype",
            Self::Typeof => "typeof",
            Self::Unicode => "unicode",
            Self::Unistr => "unistr",
            Self::UnistrQuote => "unistr_quote",
            Self::Quote => "quote",
            Self::SqliteVersion => "sqlite_version",
            Self::TursoVersion => "turso_version",
            Self::SqliteSourceId => "sqlite_source_id",
            Self::JulianDay => "julianday",
            Self::UnixEpoch => "unixepoch",
            Self::Hex => "hex",
            Self::Unhex => "unhex",
            Self::GetByte => "get_byte",
            Self::SetByte => "set_byte",
            Self::ZeroBlob => "zeroblob",
            Self::LastInsertRowid => "last_insert_rowid",
            Self::Replace => "replace",
            Self::DateTime => "datetime",
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            Self::LoadExtension => "load_extension",
            Self::StrfTime => "strftime",
            Self::Printf => "printf",
            Self::Likely => "likely",
            Self::TimeDiff => "timediff",
            Self::Likelihood => "likelihood",
            Self::TableColumnsJsonArray => "table_columns_json_array",
            Self::BinRecordJsonObject => "bin_record_json_object",
            Self::Attach => "attach",
            Self::Detach => "detach",
            Self::Unlikely => "unlikely",
            Self::StatInit => "stat_init",
            Self::StatPush => "stat_push",
            Self::StatGet => "stat_get",
            Self::ConnTxnId => "conn_txn_id",
            Self::IsAutocommit => "is_autocommit",
            Self::SequenceWatermark => "sequence_watermark_experimental",
            Self::TestUintEncode => "test_uint_encode",
            #[cfg(feature = "test_helper")]
            Self::TestNondetCounter => "test_nondet_counter",
            Self::StringReverse => "string_reverse",
            Self::Gcd => "gcd",
            Self::Lcm => "lcm",
            Self::Repeat => "repeat",
            Self::Lpad => "lpad",
            Self::Rpad => "rpad",
            Self::BooleanToInt => "boolean_to_int",
            Self::IntToBoolean => "int_to_boolean",
            Self::EnumInvalidLabel => "enum_invalid_label",
            Self::NumericFit => "numeric_fit",
            Self::Array => "array",
            Self::ArrayElement => "array_element",
            Self::ArraySetElement => "array_set_element",
            Self::ArrayLength => "array_length",
            Self::Cardinality => "cardinality",
            Self::ArrayLower => "array_lower",
            Self::ArrayUpper => "array_upper",
            Self::ArrayAppend => "array_append",
            Self::ArrayPrepend => "array_prepend",
            Self::ArrayCat => "array_cat",
            Self::ArrayRemove => "array_remove",
            Self::ArrayContains => "array_contains",
            Self::ArrayPosition => "array_position",
            Self::ArraySlice => "array_slice",
            Self::StringToArray => "string_to_array",
            Self::ArrayToString => "array_to_string",
            Self::ArrayOverlap => "array_overlap",
            Self::ArrayContainsAll => "array_contains_all",
            Self::Record => "record",
            Self::StructPack => "struct_pack",
            Self::StructExtractFunc => "struct_extract",
            Self::UnionValueFunc => "union_value",
            Self::UnionTagFunc => "union_tag",
            Self::UnionExtractFunc => "union_extract",
            Self::NextVal => "nextval",
            Self::CurrVal | Self::CurrValOfComputedName => "currval",
            Self::SetVal => "setval",
        };
        write!(f, "{str}")
    }
}

impl ScalarFunc {
    /// Returns true for internal functions that should not appear in PRAGMA function_list.
    pub fn is_internal(&self) -> bool {
        matches!(
            self,
            Self::Cast
                | Self::Array
                | Self::ArrayElement
                | Self::ArraySetElement
                | Self::Record
                | Self::StatInit
                | Self::StatPush
                | Self::StatGet
                | Self::Attach
                | Self::Detach
                | Self::TableColumnsJsonArray
                | Self::BinRecordJsonObject
                | Self::ConnTxnId
                | Self::IsAutocommit
        )
    }

    /// Whether a call with `arg_count` arguments is in [Self::arities], and,
    /// for a function that takes any number of arguments, has at least
    /// [Self::min_arg_count].
    pub fn takes(&self, arg_count: usize) -> bool {
        let arities = self.arities();
        if arities.contains(&-1) {
            return arg_count >= self.min_arg_count();
        }
        arities.contains(&(arg_count as i32))
    }

    /// The least number of arguments of a function that takes any number of
    /// arguments. SQLite refuses a call with fewer when it resolves the name.
    fn min_arg_count(&self) -> usize {
        match self {
            Self::Coalesce | Self::Iif | Self::ConcatWs => 2,
            Self::Concat => 1,
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            Self::LoadExtension => 1,
            _ => 0,
        }
    }

    /// Returns the valid arities for this function.
    /// Each value becomes a separate row in PRAGMA function_list.
    /// -1 means truly variable arguments (e.g. coalesce, printf).
    pub fn arities(&self) -> &'static [i32] {
        match self {
            // 0-arg
            Self::Changes
            | Self::LastInsertRowid
            | Self::Random
            | Self::SqliteVersion
            | Self::TursoVersion
            | Self::SqliteSourceId
            | Self::TotalChanges => &[0],
            #[cfg(feature = "test_helper")]
            Self::TestNondetCounter => &[0],
            // 1-arg
            Self::Abs
            | Self::Hex
            | Self::Length
            | Self::Lower
            | Self::OctetLength
            | Self::Quote
            | Self::UnistrQuote
            | Self::RandomBlob
            | Self::Sign
            | Self::Soundex
            | Self::Subtype
            | Self::Typeof
            | Self::Unicode
            | Self::Unistr
            | Self::Upper
            | Self::ZeroBlob
            | Self::Likely
            | Self::Unlikely
            | Self::SequenceWatermark => &[1],
            // 2-arg
            Self::Glob
            | Self::Instr
            | Self::Nullif
            | Self::IfNull
            | Self::Likelihood
            | Self::GetByte
            | Self::TimeDiff => &[2],
            // 3-arg
            Self::Replace | Self::SetByte => &[3],
            // Multi-arity (one row per valid arity)
            Self::Like => &[2, 3],
            Self::Trim | Self::LTrim | Self::RTrim | Self::Round | Self::Unhex => &[1, 2],
            Self::Substr | Self::Substring => &[2, 3],
            // Truly variable-arg
            Self::Char
            | Self::Coalesce
            | Self::Iif
            | Self::Concat
            | Self::ConcatWs
            | Self::Date
            | Self::Time
            | Self::DateTime
            | Self::UnixEpoch
            | Self::JulianDay
            | Self::StrfTime
            | Self::Printf => &[-1],
            #[cfg(feature = "fs")]
            #[cfg(not(target_family = "wasm"))]
            Self::LoadExtension => &[-1],
            // Internal functions that cannot be called by name
            Self::Cast
            | Self::StatInit
            | Self::StatPush
            | Self::StatGet
            | Self::Attach
            | Self::Detach => &[0],
            // Internal functions that can be called by name
            Self::IsAutocommit => &[0],
            Self::TableColumnsJsonArray | Self::ConnTxnId => &[1],
            Self::BinRecordJsonObject => &[2],
            // Scalar max/min (multi-arg)
            Self::Max | Self::Min => &[-1],
            // SQL-standard string and math extensions
            Self::Gcd | Self::Lcm | Self::Repeat => &[2],
            Self::Lpad | Self::Rpad => &[2, 3],
            // Test functions for custom types
            Self::TestUintEncode | Self::StringReverse => &[1],
            // Built-in type functions
            Self::BooleanToInt | Self::IntToBoolean => &[1],
            Self::EnumInvalidLabel => &[2],
            Self::NumericFit => &[3],
            // Array construction / element access
            Self::Array => &[-1], // variable arity
            Self::ArrayElement => &[2],
            Self::ArraySetElement => &[3],
            // Array functions
            Self::ArrayLength => &[1, 2],
            Self::Cardinality => &[1],
            Self::ArrayLower | Self::ArrayUpper => &[2],
            Self::ArrayAppend
            | Self::ArrayPrepend
            | Self::ArrayCat
            | Self::ArrayRemove
            | Self::ArrayContains
            | Self::ArrayPosition
            | Self::ArrayOverlap
            | Self::ArrayContainsAll => &[2],
            Self::ArraySlice => &ARRAY_SLICE_ARITIES,
            Self::StringToArray => &[2, 3],
            Self::ArrayToString => &[2, 3],
            // Struct/Union functions
            // struct_pack is intentionally variable-arity: field count validation
            // happens at INSERT time when the value is stored into a typed column.
            // Standalone calls produce a generic record blob.
            Self::StructPack | Self::Record => &[-1],
            Self::StructExtractFunc => &[2], // struct_extract(col, 'field')
            Self::UnionValueFunc => &[2],    // union_value('tag', value)
            Self::UnionTagFunc => &[1],      // union_tag(col)
            Self::UnionExtractFunc => &[2],  // union_extract(col, 'tag')
            // Sequence functions
            Self::NextVal | Self::CurrVal | Self::CurrValOfComputedName => &[1],
            Self::SetVal => &[2, 3],
        }
    }

    /// Returns true for functions that can turn NULL arguments into a non-NULL result.
    ///
    /// This is used by planner/optimizer logic that needs to reason about whether
    /// predicates are null-rejecting for outer-join simplification.
    pub fn can_mask_nulls(&self) -> bool {
        matches!(self, Self::Coalesce | Self::IfNull)
    }
}

#[derive(Debug, Clone, PartialEq, strum::EnumIter)]
pub enum MathFunc {
    Acos,
    Acosh,
    Asin,
    Asinh,
    Atan,
    Atan2,
    Atanh,
    Ceil,
    Ceiling,
    Cos,
    Cosh,
    Degrees,
    Exp,
    Floor,
    Ln,
    Log,
    Log10,
    Log2,
    Mod,
    Pi,
    Pow,
    Power,
    Radians,
    Sin,
    Sinh,
    Sqrt,
    Tan,
    Tanh,
    Trunc,
}

pub enum MathFuncArity {
    Nullary,
    Unary,
    Binary,
    UnaryOrBinary,
}

impl Deterministic for MathFunc {
    fn is_deterministic(&self) -> bool {
        true
    }
}

impl MathFunc {
    /// How the type of the function's result follows from its arguments.
    pub fn result_type(&self) -> ResultType {
        match self {
            // An integer for an integer and a real for a real.
            Self::Ceil | Self::Ceiling | Self::Floor | Self::Trunc => {
                ResultType::NumberOfTheFirstArgumentsType
            }
            Self::Exp
            | Self::Ln
            | Self::Log
            | Self::Log10
            | Self::Mod
            | Self::Pow
            | Self::Power
            | Self::Sqrt => ResultType::RealForARealArgument,
            _ => ResultType::Declared(ReturnType::Real),
        }
    }
}

impl MathFunc {
    pub fn arity(&self) -> MathFuncArity {
        match self {
            Self::Pi => MathFuncArity::Nullary,
            Self::Acos
            | Self::Acosh
            | Self::Asin
            | Self::Asinh
            | Self::Atan
            | Self::Atanh
            | Self::Ceil
            | Self::Ceiling
            | Self::Cos
            | Self::Cosh
            | Self::Degrees
            | Self::Exp
            | Self::Floor
            | Self::Ln
            | Self::Log10
            | Self::Log2
            | Self::Radians
            | Self::Sin
            | Self::Sinh
            | Self::Sqrt
            | Self::Tan
            | Self::Tanh
            | Self::Trunc => MathFuncArity::Unary,

            Self::Atan2 | Self::Mod | Self::Pow | Self::Power => MathFuncArity::Binary,

            Self::Log => MathFuncArity::UnaryOrBinary,
        }
    }

    pub fn arities(&self) -> &'static [i32] {
        match self.arity() {
            MathFuncArity::Nullary => &[0],
            MathFuncArity::Unary => &[1],
            MathFuncArity::Binary => &[2],
            MathFuncArity::UnaryOrBinary => &[1, 2],
        }
    }
}

impl Display for MathFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let str = match self {
            Self::Acos => "acos",
            Self::Acosh => "acosh",
            Self::Asin => "asin",
            Self::Asinh => "asinh",
            Self::Atan => "atan",
            Self::Atan2 => "atan2",
            Self::Atanh => "atanh",
            Self::Ceil => "ceil",
            Self::Ceiling => "ceiling",
            Self::Cos => "cos",
            Self::Cosh => "cosh",
            Self::Degrees => "degrees",
            Self::Exp => "exp",
            Self::Floor => "floor",
            Self::Ln => "ln",
            Self::Log => "log",
            Self::Log10 => "log10",
            Self::Log2 => "log2",
            Self::Mod => "mod",
            Self::Pi => "pi",
            Self::Pow => "pow",
            Self::Power => "power",
            Self::Radians => "radians",
            Self::Sin => "sin",
            Self::Sinh => "sinh",
            Self::Sqrt => "sqrt",
            Self::Tan => "tan",
            Self::Tanh => "tanh",
            Self::Trunc => "trunc",
        };
        write!(f, "{str}")
    }
}

#[derive(Debug, Clone)]
pub enum AlterTableFunc {
    RenameTable,
    AlterColumn,
    RenameColumn,
}

impl Display for AlterTableFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlterTableFunc::RenameTable => write!(f, "limbo_rename_table"),
            AlterTableFunc::RenameColumn => write!(f, "limbo_rename_column"),
            AlterTableFunc::AlterColumn => write!(f, "limbo_alter_column"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum Func {
    Agg(AggFunc),
    Window(WindowFunc),
    Scalar(ScalarFunc),
    Math(MathFunc),
    Vector(VectorFunc),
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    Fts(FtsFunc),
    #[cfg(feature = "json")]
    Json(JsonFunc),
    AlterTable(AlterTableFunc),
    External(Arc<ExternalFunc>),
    /// Scalar function provided by the database's schema dialect (e.g. a
    /// PostgreSQL catalog function). Resolved and executed through
    /// [`crate::dialect::Dialect`]; the engine only carries the name.
    Dialect(String),
}

impl Display for Func {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Agg(agg_func) => write!(f, "{}", agg_func.as_str()),
            Self::Window(window_func) => write!(f, "{window_func}"),
            Self::Scalar(scalar_func) => write!(f, "{scalar_func}"),
            Self::Math(math_func) => write!(f, "{math_func}"),
            Self::Vector(vector_func) => write!(f, "{vector_func}"),
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            Self::Fts(fts_func) => write!(f, "{fts_func}"),
            #[cfg(feature = "json")]
            Self::Json(json_func) => write!(f, "{json_func}"),
            Self::External(generic_func) => write!(f, "{generic_func}"),
            Self::AlterTable(alter_func) => write!(f, "{alter_func}"),
            Self::Dialect(name) => write!(f, "{name}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FuncCtx {
    pub func: Func,
    /// The number of arguments of the call. It is a u32 so that
    /// [crate::vdbe::insn::Insn::Function] fits in 64 bytes.
    pub arg_count: u32,
    /// The collation the function compares its arguments with when
    /// [Func::needs_collation] is true. BINARY for the other functions.
    pub collation: CollationSeq,
    /// The schema expression that holds the call, where SQLite emits
    /// OP_PureFunc in place of OP_Function. A date and time function then
    /// fails when it reads the clock or the local time zone.
    pub(crate) pure_call: Option<crate::ast::SchemaExprKind>,
}

impl FuncCtx {
    /// A call of `func` outside a schema expression, which compares with
    /// BINARY.
    pub fn new(func: Func, arg_count: usize) -> Self {
        Self {
            func,
            arg_count: crate::vdbe::insn::to_u32(arg_count),
            collation: CollationSeq::BINARY,
            pure_call: None,
        }
    }
}

impl Deterministic for Func {
    fn is_deterministic(&self) -> bool {
        match self {
            Self::Agg(agg_func) => agg_func.is_deterministic(),
            Self::Window(window_func) => window_func.is_deterministic(),
            Self::Scalar(scalar_func) => scalar_func.is_deterministic(),
            Self::Math(math_func) => math_func.is_deterministic(),
            Self::Vector(vector_func) => vector_func.is_deterministic(),
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            Self::Fts(fts_func) => fts_func.is_deterministic(),
            #[cfg(feature = "json")]
            Self::Json(json_func) => json_func.is_deterministic(),
            Self::External(external_func) => external_func.is_deterministic(),
            Self::AlterTable(_) => true,
            // Dialect scalars are catalog readers (stable within a
            // statement); a dialect that adds a nondeterministic function
            // should register it as an extension function instead.
            Self::Dialect(_) => true,
        }
    }
}

/// The type of every non-NULL value a function returns, declared with the
/// function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturnType {
    Integer,
    /// 1 or 0: the function answers a condition, as `like` and
    /// `array_contains` do. See `BuiltinType::Boolean`.
    Boolean,
    Real,
    Text,
    Blob,
    /// A type created with CREATE TYPE, such as `date` or `uuid`. The function
    /// returns the value the way reading a column of that type gives it.
    Custom(&'static str),
    /// An array. Its elements have the type of the elements of the function's
    /// array argument.
    Array,
}

/// How the type of a function's result follows from the types of its
/// arguments. Query typing (`type_of`) and the STRICT CHECK checker
/// (`resolve_func_return_type`) both read it, so each function states its rule
/// once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultType {
    /// Every non-NULL result has this type, whatever the arguments.
    Declared(ReturnType),
    /// The first argument, unchanged: `nullif(x, y)` and `likely(x)` return x.
    FirstArgument,
    /// FIXME(pg-catalog): HACK. Only `ExternalFunc::returning_argument_type`
    /// gives it, for date_trunc
    /// (index 1), and jsonb_field, jsonb_extract_path and
    /// jsonb_extract_path_op (index 0); a pg_proc and pg_operator lookup
    /// replaces it. The argument at this index, unchanged.
    Argument(usize),
    /// One of the arguments, unchanged: `coalesce`, `ifnull`, `min`, `max`.
    OneOfTheArguments,
    /// One of the values of `iif(c1, v1, c2, v2, ..., else)`: every second
    /// argument from the second on, and the last one when there is an odd
    /// number of arguments. The conditions are never returned.
    OneOfTheIifValues,
    /// One of the first and the third argument, unchanged: `lag(x, n, default)`
    /// and `lead(x, n, default)` return the value of x in another row, or the
    /// default. The second argument is an offset and is never returned.
    OneOfTheFirstAndThirdArguments,
    /// A number that keeps the type of a numeric first argument: `ceil(5)` is
    /// an integer, `ceil(5.5)` a real. A text argument is first converted to a
    /// number, so `ceil('3')` is an integer.
    NumberOfTheFirstArgumentsType,
    /// `abs`: like NumberOfTheFirstArgumentsType, but a text or blob argument
    /// is not converted first and gives a real: `abs('3')` is 3.0.
    AbsOfTheFirstArgument,
    /// A number that is a real when an argument is a real, or when the first
    /// argument is a text or blob (`round(t, 2)` of a text column `t`). SQLite
    /// always returns a real, but PostgreSQL computes these exactly for an
    /// exact argument (`round(0.25, 1)` and `mod(10, 4)`), so otherwise the
    /// kind of number is not known.
    RealForARealArgument,
    /// A blob for a blob first argument, else text: `substr`.
    TextOrBlobLikeTheFirstArgument,
    /// An element of the array that is the first argument.
    ElementOfTheFirstArgument,
    /// The result may have any type, or the function doesn't say.
    Unknown,
}

impl Func {
    /// How the type of the function's result follows from its arguments.
    /// Aggregate and window functions other than min and max don't declare a
    /// type yet, and neither do functions of C extensions, whose interface has
    /// no place for one.
    pub fn result_type(&self) -> ResultType {
        let declared = |return_type: Option<ReturnType>| match return_type {
            Some(return_type) => ResultType::Declared(return_type),
            None => ResultType::Unknown,
        };
        match self {
            Self::Scalar(func) => func.result_type(),
            Self::Math(func) => func.result_type(),
            #[cfg(feature = "json")]
            Self::Json(func) => declared(func.return_type()),
            Self::Vector(func) => declared(func.return_type()),
            Self::External(func) => func.func.result_type(),
            Self::Agg(AggFunc::Min | AggFunc::Max) => ResultType::OneOfTheArguments,
            Self::Window(WindowFunc::Lag | WindowFunc::Lead) => {
                ResultType::OneOfTheFirstAndThirdArguments
            }
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            Self::Fts(_) => ResultType::Unknown,
            Self::Agg(_) | Self::Window(_) | Self::AlterTable(_) | Self::Dialect(_) => {
                ResultType::Unknown
            }
        }
    }

    /// The type of every non-NULL value the function returns, when it doesn't
    /// depend on the arguments.
    pub fn return_type(&self) -> Option<ReturnType> {
        match self.result_type() {
            ResultType::Declared(return_type) => Some(return_type),
            _ => None,
        }
    }

    /// Whether the function compares its arguments, and so needs the
    /// collation of its first argument that has one. SQLite marks these
    /// functions `SQLITE_FUNC_NEEDCOLL`.
    pub fn needs_collation(&self) -> bool {
        matches!(
            self,
            Self::Scalar(ScalarFunc::Min | ScalarFunc::Max | ScalarFunc::Nullif)
        )
    }

    /// [ScalarFunc::compares_or_combines_array_elements] for any function.
    /// The other kinds of function take no array to compare or combine.
    pub fn compares_or_combines_array_elements(&self) -> bool {
        match self {
            Self::Scalar(func) => func.compares_or_combines_array_elements(),
            Self::Agg(_)
            | Self::Window(_)
            | Self::Math(_)
            | Self::Vector(_)
            | Self::AlterTable(_)
            | Self::External(_)
            | Self::Dialect(_) => false,
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            Self::Fts(_) => false,
            #[cfg(feature = "json")]
            Self::Json(_) => false,
        }
    }

    /// Whether the function is an aggregate, built in or from an extension.
    pub fn is_aggregate(&self) -> bool {
        match self {
            Self::Agg(_) => true,
            Self::External(f) => f.func.is_aggregate(),
            _ => false,
        }
    }

    pub fn supports_star_syntax(&self) -> bool {
        // Functions that need star expansion also support star syntax
        if self.needs_star_expansion() {
            return true;
        }
        match self {
            Self::Scalar(scalar_func) => {
                let basic = matches!(
                    scalar_func,
                    ScalarFunc::Changes
                        | ScalarFunc::Random
                        | ScalarFunc::TotalChanges
                        | ScalarFunc::SqliteVersion
                        | ScalarFunc::TursoVersion
                        | ScalarFunc::SqliteSourceId
                        | ScalarFunc::LastInsertRowid
                );
                #[cfg(feature = "test_helper")]
                let basic = basic || matches!(scalar_func, ScalarFunc::TestNondetCounter);
                basic
            }
            Self::Math(math_func) => {
                matches!(math_func.arity(), MathFuncArity::Nullary)
            }
            // Aggregate functions with (*) syntax are handled separately in the planner
            Self::Agg(_) => false,
            Self::Window(_) => false,
            _ => false,
        }
    }

    /// Returns true for functions that can turn NULL arguments into a non-NULL result.
    ///
    /// This metadata is currently used by optimizer null-rejection analysis.
    pub fn can_mask_nulls(&self) -> bool {
        match self {
            Self::Scalar(scalar_func) => scalar_func.can_mask_nulls(),
            _ => false,
        }
    }

    /// Returns true if the function needs the `*` to be expanded to all columns
    /// from the referenced tables. This is used for functions like `json_object(*)`
    /// and `jsonb_object(*)` which create a JSON object with column names as keys
    /// and column values as values.
    #[cfg(feature = "json")]
    pub fn needs_star_expansion(&self) -> bool {
        matches!(
            self,
            Self::Json(JsonFunc::JsonObject) | Self::Json(JsonFunc::JsonbObject)
        )
    }

    #[cfg(not(feature = "json"))]
    pub fn needs_star_expansion(&self) -> bool {
        false
    }
    /// Resolve a built-in function name. Thin wrapper over
    /// [`crate::functions::builtin::resolve_builtin_function_name`], where the
    /// SQLite name table lives; kept on `Func` for the engine call sites
    /// that classify translated AST.
    ///
    /// Does not check the argument count of a function that is not an
    /// aggregate or a window function.
    /// [`crate::functions::builtin::resolve_builtin_function`] checks it.
    pub fn resolve_function(name: &str, arg_count: usize) -> Result<Option<Self>, LimboError> {
        crate::functions::builtin::resolve_builtin_function_name(name, arg_count)
    }

    /// Whether a call of a function that is not an aggregate or a window
    /// function can have `arg_count` arguments. SQLite checks this when it
    /// resolves the name, so also in the stored schema. The name resolution
    /// checks the count of an aggregate and a window function, and the
    /// symbol table the count of an extension function. fts_highlight() takes
    /// any number of text columns and checks the count when it runs.
    pub fn takes(&self, arg_count: usize) -> bool {
        let arities = match self {
            Self::Scalar(func) => return func.takes(arg_count),
            Self::Math(func) => func.arities(),
            Self::Vector(func) => func.arities(),
            #[cfg(feature = "json")]
            Self::Json(func) => func.arities(),
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            Self::Fts(_) => return true,
            Self::Agg(_)
            | Self::Window(_)
            | Self::AlterTable(_)
            | Self::External(_)
            | Self::Dialect(_) => return true,
        };
        arities.contains(&-1) || arities.contains(&(arg_count as i32))
    }

    /// Returns a list of all built-in functions for PRAGMA function_list.
    /// Derives the list from enum iteration so it stays in sync automatically.
    /// Functions with multiple valid arities get one row per arity.
    pub fn builtin_function_list() -> Vec<FunctionListEntry> {
        let mut funcs = Vec::new();

        // Helper: push one entry per arity for a function
        let mut push = |name: String, func_type: &'static str, arities: &[i32], det: bool| {
            for &narg in arities {
                funcs.push(FunctionListEntry {
                    name: name.clone(),
                    func_type,
                    narg,
                    deterministic: det,
                });
            }
        };

        // Scalar functions (filter out internal-only variants)
        for f in ScalarFunc::iter() {
            if f.is_internal() {
                continue;
            }
            push(f.to_string(), "s", f.arities(), f.is_deterministic());
        }

        // Aggregate functions (External is #[strum(disabled)], skipped automatically).
        // SQLite reports built-in aggregates as "w" (window-capable) since they
        // can all be used with OVER clauses.
        for f in AggFunc::iter() {
            push(f.to_string(), "w", f.arities(), f.is_deterministic());
        }

        // Window functions (skip stub variants until they're wired up).
        for f in WindowFunc::iter() {
            if !f.is_implemented() {
                continue;
            }
            push(f.to_string(), "w", f.arities(), f.is_deterministic());
        }

        // Math functions (all scalar)
        for f in MathFunc::iter() {
            push(f.to_string(), "s", f.arities(), f.is_deterministic());
        }

        // Vector functions (all scalar)
        for f in VectorFunc::iter() {
            push(f.to_string(), "s", f.arities(), f.is_deterministic());
        }

        // JSON functions (feature-gated, filter out operator-style entries)
        #[cfg(feature = "json")]
        for f in JsonFunc::iter() {
            if f.is_internal() {
                continue;
            }
            push(f.to_string(), "s", f.arities(), f.is_deterministic());
        }

        // FTS functions (feature-gated)
        #[cfg(all(feature = "fts", not(target_family = "wasm")))]
        for f in FtsFunc::iter() {
            push(f.to_string(), "s", f.arities(), f.is_deterministic());
        }

        // Aliases: functions callable under multiple names.
        // These are additional names that resolve_function() accepts
        // but that map to existing enum variants.
        funcs.push(FunctionListEntry {
            name: "format".into(),
            func_type: "s",
            narg: -1,
            deterministic: true,
        });
        funcs.push(FunctionListEntry {
            name: "if".into(),
            func_type: "s",
            narg: -1,
            deterministic: true,
        });

        funcs
    }
}

pub struct FunctionListEntry {
    pub name: String,
    pub func_type: &'static str, // "s" = scalar, "a" = aggregate, "w" = window
    pub narg: i32,               // -1 = variable
    pub deterministic: bool,
}

/// The array and a lower and an upper bound for each of up to MAX_DIMENSIONS dimensions.
static ARRAY_SLICE_ARITIES: [i32; MAX_DIMENSIONS as usize] = {
    let mut arities = [0; MAX_DIMENSIONS as usize];
    let mut dimensions = 0;
    while dimensions < arities.len() {
        arities[dimensions] = 1 + 2 * (dimensions as i32 + 1);
        dimensions += 1;
    }
    arities
};
