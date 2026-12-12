use turso_ast as ast;

/// The system catalog rows the typer reads.
pub trait Catalog {
    /// The oid of the type that the written type name `name` stands for.
    fn type_oid(&self, name: &str) -> Option<u32>;

    /// The pg_operator rows of operator `name`, prefix and binary.
    fn operators(&self, name: &str) -> Vec<OperatorRow>;

    /// The pg_operator row of operator `name` with these operand types
    /// (OpernameGetOprid). `left` is None for a prefix operator.
    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow> {
        self.operators(name)
            .into_iter()
            .find(|row| row.left == left && row.right == right)
    }

    /// The pg_cast row from `source` to `target`.
    fn cast(&self, source: u32, target: u32) -> Option<CastRow>;

    /// The category of pg_type row `oid` (typcategory), and whether it is the
    /// preferred type of its category (typispreferred).
    fn type_category(&self, oid: u32) -> Option<(char, bool)>;

    /// The pg_proc row `oid`.
    fn function(&self, oid: u32) -> Option<FunctionRow>;

    /// The name that PostgreSQL writes in an error for type `oid`
    /// (format_type), None when the catalog has no such name.
    fn type_name(&self, oid: u32) -> Option<String>;

    /// The constant that the input function of type `ty` reads from `text`
    /// (stringTypeDatum in parse_type.c), written as the literal of the stored
    /// value. None when the catalog cannot read the type or write its values
    /// as a literal. A text that is not a value of the type is rejected.
    fn constant(&self, ty: u32, text: &str) -> Result<Option<ast::Literal>, Rejection>;

    /// The engine's comparison operator that gives the same result as
    /// pg_operator row `operator`, from the btree strategy in pg_amop of the
    /// row or, for `<>`, of its negator.
    /// None when the engine does not order values as the operator's btree
    /// operator family does, because the optimizer then seeks an index
    /// with the engine's order.
    fn comparison(&self, operator: u32) -> Option<ast::Operator>;
}

/// An error that PostgreSQL raises while it analyzes an expression, such as the
/// input function of a type refusing a constant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub sqlstate: &'static str,
    pub message: String,
    pub hint: Option<String>,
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
    /// `oprleft`: the type of the left operand, None for a prefix operator.
    pub left: Option<u32>,
    /// `oprright`: the type of the right operand.
    pub right: u32,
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
