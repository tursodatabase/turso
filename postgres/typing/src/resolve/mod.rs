//! Chooses the function of a call from the types of its arguments, with the
//! rules of PostgreSQL 18.

mod candidates;
pub mod catalog;
mod coerce;
mod error;
mod function;

pub use candidates::FunctionName;
use catalog::ANYOID;
pub use catalog::{
    get_element_type, CastMethod, CastRow, Catalog, ProcRow, TypeKind, TypeRow, ANYARRAYOID,
    ANYENUMOID, INVALID_OID,
};
pub use coerce::{can_coerce_type, is_preferred_type, type_category};
pub use error::ResolveError;
pub use function::CallResult;

/// The type of one argument of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgType {
    Known(i64),
    /// An untyped literal or parameter.
    Unknown,
}

/// What PostgreSQL does to an argument to make it the type of its parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgCoercion {
    None,
    Relabel,
    /// Calls the cast function with this oid.
    Function(i64),
    ViaInputOutput,
    /// Reads the untyped literal or parameter as the type of the parameter.
    Literal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCall {
    /// The oid of the chosen `pg_proc` row.
    pub oid: i64,
    pub parameter_types: Vec<i64>,
    pub coercions: Vec<ArgCoercion>,
    pub result_type: i64,
    /// The arguments that the variadic parameter of the row takes, none for a
    /// row that is not variadic.
    pub variadic: Option<Variadic>,
}

/// The trailing arguments of a call that a variadic parameter takes. The
/// parameter appears in `parameter_types` and `coercions` once for each of
/// them, as its element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Variadic {
    pub count: usize,
    pub element_type: i64,
}

impl Variadic {
    /// Whether the call passes the arguments as one array, which is every
    /// variadic parameter but `VARIADIC "any"`.
    pub fn is_packed_into_array(&self) -> bool {
        self.element_type != ANYOID
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    Resolved(ResolvedCall),
    Unsupported(Reason),
    Error(ResolveError),
}

/// Why a call cannot be resolved here and is left to the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// A parameter or the result is of a polymorphic type, such as `anyelement`.
    Polymorphic,
    Defaults,
    Domain,
    Composite,
    Array,
    /// The call is a cast written as a function call, such as `text(x)`.
    Cast,
    Aggregate,
    Window,
    Procedure,
    /// A parameter or the result of the chosen function is of type `internal`.
    Internal,
    TooManyArguments,
    /// The catalog has no `pg_type` row for a type of the call.
    MissingType,
}

/// What the result type of the call is: the type of the row that PostgreSQL
/// picks, or the argument that decides it.
pub fn resolve_call_result(
    catalog: &dyn Catalog,
    name: FunctionName<'_>,
    arguments: &[ArgType],
) -> Option<CallResult> {
    function::call_result(catalog, name, arguments)
}

/// The oid of the aggregate that PostgreSQL picks for `name(arguments)`, when it
/// picks one.
pub fn resolve_aggregate(catalog: &dyn Catalog, name: &str, arguments: &[ArgType]) -> Option<i64> {
    function::aggregate_oid(catalog, name, arguments)
}

/// Chooses the function that PostgreSQL runs for `name(arguments)`.
pub fn resolve_function(
    catalog: &dyn Catalog,
    name: FunctionName<'_>,
    arguments: &[ArgType],
) -> Resolution {
    match function::parse_func_or_column(catalog, name, arguments) {
        Ok(Ok(call)) => Resolution::Resolved(call),
        Ok(Err(error)) => Resolution::Error(error),
        Err(reason) => Resolution::Unsupported(reason),
    }
}
