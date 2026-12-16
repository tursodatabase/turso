use crate::resolve;
use turso_ast as ast;

/// The system catalog rows the typer reads. The rows of pg_type, pg_cast and
/// pg_proc are the resolver's.
#[turso_macros::delegatable(module = crate::catalog)]
pub trait Catalog: resolve::Catalog {
    /// Function and operator search path in lookup order.
    fn search_path(&self) -> &[i64];
    fn namespace(&self, name: &str) -> Option<i64>;
    fn database(&self) -> Option<&str>;
    fn qualified_type(&self, namespace: i64, name: &str) -> Option<u32>;
    fn collation(&self, ns: Option<i64>, name: &str) -> Option<u32>;
    fn operators(&self, name: &str) -> Vec<OperatorCandidate>;
    /// Bit n is set for each btree strategy n of the operator.
    fn strategies(&self, operator: u32) -> u8;
    fn default_opclass_types(&self, method: &str) -> Vec<i64>;
    /// Offset types of the in_range support functions for the default btree family.
    fn range_offsets(&self, input: i64) -> Vec<i64>;
    fn negator(&self, operator: u32) -> u32;
    fn returns_set(&self, function: u32) -> bool;
    /// OUT, INOUT and TABLE parameters in declaration order.
    fn output_parameters(&self, function: u32) -> Vec<(String, u32)>;
    /// Aggregate kind and number of direct arguments.
    fn aggregate(&self, function: u32) -> Option<(char, usize)>;

    /// The oid of the type that the written type name `name` stands for.
    fn type_oid(&self, name: &str) -> Option<u32>;

    /// The pg_operator row of operator `name` with these operand types. `left`
    /// is None for a prefix operator.
    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow>;

    /// The pg_cast row from `source` to `target`.
    fn cast(&self, source: u32, target: u32) -> Option<CastRow>;

    /// The category of pg_type row `oid` (typcategory), and whether it is the
    /// preferred type of its category (typispreferred).
    fn type_category(&self, oid: u32) -> Option<(char, bool)>;

    /// The pg_proc row `oid`.
    fn function(&self, oid: u32) -> Option<FunctionRow>;

    /// The engine's comparison operator that gives the same result as
    /// pg_operator row `operator`, from the btree strategy in pg_amop of the
    /// row or, for `<>`, of its negator.
    /// None when the engine does not order values as the operator's btree
    /// operator family does, because the optimizer then seeks an index
    /// with the engine's order.
    fn comparison(&self, operator: u32) -> Option<ast::Operator>;
}

/// The pg_proc columns the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionRow {
    /// `pronargs`: the number of arguments.
    pub arg_count: usize,
    /// `prorettype`: the result type.
    pub result: u32,
}

/// The pg_operator columns the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorRow {
    /// `oid`.
    pub oid: u32,
    /// `oprcode`: the function that implements the operator.
    pub function: u32,
    /// `oprresult`: the result type.
    pub result: u32,
}

/// The pg_cast columns the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CastRow {
    /// `castfunc`: the conversion function, or 0.
    pub function: u32,
    /// `castmethod`: `f` for a function, `b` for binary-compatible types, `i`
    /// for the types' input and output functions.
    pub method: char,
    /// `castcontext`: `i` for a cast that runs implicitly, `a` for one that
    /// runs on assignment, `e` for one that runs only when written.
    pub context: char,
}

#[derive(Debug, Clone, Copy)]
pub struct OperatorCandidate {
    pub namespace: i64,
    pub left: Option<u32>,
    pub right: u32,
    pub row: OperatorRow,
}

/// A relation visible to the statement. Columns are in attribute order.
#[derive(Clone, Debug, Default)]
pub struct Relation {
    pub name: String,
    pub row_type: u32,
    /// Column indexes of a non-deferrable primary key. Empty for other relations.
    pub primary_key: Vec<usize>,
    /// Field descriptors of anonymous record columns, by column index.
    pub record_fields: std::collections::BTreeMap<usize, Vec<Column>>,
    pub columns: Vec<Column>,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub ty: ast::DialectType,
    pub collation: u32,
}

impl Column {
    /// Turso exposes the signed 64-bit row key as bigint.
    pub fn rowid() -> Self {
        Self {
            name: "rowid".into(),
            ty: ast::DialectType {
                id: ast::TypeId(20),
                modifier: ast::TypeMod::NONE,
            },
            collation: 0,
        }
    }
}
