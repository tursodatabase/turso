use turso_ast as ast;

/// The system catalog rows the typer reads.
pub trait Catalog {
    /// The oid of the type that the written type name `name` stands for.
    fn type_oid(&self, name: &str) -> Option<u32>;

    /// The pg_operator row of operator `name` with these operand types. `left`
    /// is None for a prefix operator.
    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow>;

    /// The pg_cast row from `source` to `target`.
    fn cast(&self, source: u32, target: u32) -> Option<CastRow>;

    /// The pg_type row `oid`.
    fn type_row(&self, oid: u32) -> Option<TypeRow>;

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

/// The pg_type columns the typer reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypeRow {
    /// `typtype`: `d` for a domain, `b` for a base type, and other letters for
    /// the other kinds of types.
    pub kind: char,
    /// `typbasetype`: for a domain, the type that it is based on, else 0.
    pub base: u32,
    /// `typcategory`: the category of the type, such as `N` for numbers.
    pub category: char,
    /// `typispreferred`: whether the type is the preferred type of its
    /// category.
    pub preferred: bool,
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
