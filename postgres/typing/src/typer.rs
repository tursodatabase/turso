//! PostgreSQL 18.6 parse analysis. See licenses/postgres-license.md.
//! The input tree contains no execution state. Only the parameter types
//! are shared between a query and its subqueries.
use crate::{
    catalog::{Column, Relation},
    resolve::{self, catalog::*, ResolveError},
    Catalog, Coercion, Error, Unsupported,
};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
    sync::Arc,
};
use turso_ast::{self as ast, DialectType, Expr, Literal, TypeId, TypeMod, TypingContext};
use turso_ast::{CallSyntax as Syntax, Quantifier};

mod calls;
mod convert;
mod expressions;
mod query;
pub use query::{Arm, Place};

type Result<T> = std::result::Result<T, Error>;

/// The input function for an unknown constant, supplied by the session or
/// by the reference database when analyzing a catalog snapshot.
pub trait LiteralReader {
    fn read_literal(&self, oid: i64, text: &str) -> std::result::Result<(), ResolveError>;
}

impl<F> LiteralReader for F
where
    F: Fn(i64, &str) -> std::result::Result<(), ResolveError>,
{
    fn read_literal(&self, oid: i64, text: &str) -> std::result::Result<(), ResolveError> {
        self(oid, text)
    }
}

/// Inputs to parse analysis in addition to the catalog. Declared parameters
/// occupy the first slots. PREPARE can infer further slots.
#[derive(Default, Clone, Copy)]
pub struct Inputs<'a> {
    pub relations: &'a [Relation],
    pub parameters: &'a [u32],
    /// Read an unknown string once coercion has selected its base type.
    /// A catalog without input functions can still resolve the expression.
    pub read_literal: Option<&'a dyn LiteralReader>,
    pub bound: Option<&'a dyn TypingContext>,
}

impl Inputs<'_> {
    pub fn parameter_types(&self) -> RefCell<BTreeMap<u32, u32>> {
        RefCell::new(
            self.parameters
                .iter()
                .enumerate()
                .map(|(i, &t)| (i as u32 + 1, if t == 0 { UNKNOWNOID as u32 } else { t }))
                .collect(),
        )
    }
}

#[derive(Debug)]
pub struct Analysis {
    pub query: TypedQuery,
    pub parameters: Vec<u32>,
}

#[derive(Clone, Debug, Default)]
pub struct TypedQuery {
    pub targets: Vec<TypedExpr>,
    pub names: Vec<String>,
    /// Expressions in FROM, predicates, sort keys, assignments and limits.
    pub clauses: Vec<TypedExpr>,
    pub group_keys: Vec<TypedExpr>,
    /// Field descriptors of anonymous record outputs, by target index.
    pub record_fields: BTreeMap<usize, Vec<Column>>,
    // HAVING, ORDER BY and window keys must pass the grouping checks.
    grouped_from: usize,
    shape: Box<QueryShape>,
    source_ids: Vec<usize>,
    // Relations whose primary key appears in every grouping set.
    grouped_relations: Vec<usize>,
}

/// Parts of a query that are not in the list of typed children.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryShape {
    sources: Vec<(String, String)>,
    joins: Vec<ast::JoinOperator>,
    distinct: bool,
    distinct_on: usize,
    grouped: bool,
    having: bool,
    order: Vec<(ast::SortOrder, ast::NullsOrder)>,
}

/// Aggregate ordering refers to an argument or an extra sort expression.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateSortKey {
    pub child: usize,
    pub direction: ast::SortOrder,
    pub nulls: ast::NullsOrder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Constant(Literal),
    Parameter(u32),
    Column {
        depth: usize,
        relation: usize,
        column: usize,
    },
    BoundColumn(ast::TableInternalId, usize),
    Function {
        oid: u32,
        variadic: usize,
        direct: usize,
        aggregate: bool,
        distinct: bool,
        order: Box<[AggregateSortKey]>,
        /// Query levels up to the owner of a non-window aggregate.
        aggregate_level: usize,
        /// WindowFunc.winref identifies the definition before its keys are typed.
        window: Option<usize>,
        set: bool,
    },
    Operator {
        quantifier: Option<Quantifier>,
        oid: u32,
        function: u32,
    },
    Coerce(resolve::ArgCoercion),
    Collate,
    Row,
    Field(usize),
    QueryOutput(usize),
    CaseTest,
    BooleanTest {
        value: Option<bool>,
        negated: bool,
    },
    Array,
    Subscript,
    Subquery {
        shape: Box<QueryShape>,
        columns: Vec<String>,
        sources: Vec<usize>,
    },
    Construct(&'static str),
}

/// A clause and an expression that refers to it share the same node.
/// A conversion at one use must leave the other uses intact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedExpr(Arc<Node>);

impl std::ops::Deref for TypedExpr {
    type Target = Node;

    fn deref(&self) -> &Node {
        &self.0
    }
}

impl std::ops::DerefMut for TypedExpr {
    fn deref_mut(&mut self) -> &mut Node {
        Arc::make_mut(&mut self.0)
    }
}

/// A typed node. The first children of a call are the converted arguments.
/// Aggregate keys and filters follow those arguments. Window definitions
/// are expressions in the enclosing query's clauses.
#[derive(Clone, Debug, Eq)]
pub struct Node {
    pub kind: Kind,
    pub ty: DialectType,
    pub collation: u32,
    pub input_collation: u32,
    pub children: Vec<TypedExpr>,
    pub argument_types: Vec<u32>,
    explicit: bool,
    collation_conflict: bool,
    // assign_query_collations reports conflicting explicit collations after
    // the enclosing query has resolved its operators and functions.
    invalid_collation: bool,
    arity: usize,
}
impl TypedExpr {
    fn attach(&self, expr: &mut Expr) {
        if let Expr::Resolved { ty, .. } = expr {
            // Target-list conversion of an unknown literal.
            *ty = self.ty;
        } else {
            *expr = Expr::Resolved {
                expr: Box::new(std::mem::take(expr)),
                ty: self.ty,
            };
        }
    }
}

impl Analysis {
    pub fn validate(&self, c: &dyn Catalog) -> std::result::Result<(), String> {
        if self.query.names.len() != self.query.targets.len() {
            return Err("missing result column".into());
        }
        if self
            .parameters
            .iter()
            .any(|&oid| i64::from(oid) == UNKNOWNOID || c.pg_type(i64::from(oid)).is_none())
        {
            return Err("unresolved parameter type".into());
        }
        for e in self
            .query
            .targets
            .iter()
            .chain(&self.query.clauses)
            .chain(&self.query.group_keys)
        {
            e.validate(c, &self.parameters)?
        }
        Ok(())
    }
}
impl TypedExpr {
    fn validate(&self, c: &dyn Catalog, parameters: &[u32]) -> std::result::Result<(), String> {
        if c.pg_type(self.oid()).is_none()
            || self.arity != self.children.len()
            || self.argument_types.len() > self.arity
        {
            return Err(format!("incomplete {:?} node", self.kind));
        }
        match self.kind {
            Kind::Parameter(i) if parameters.get(i as usize - 1) != Some(&self.ty.id.0) => {
                return Err(format!("parameter ${i}"))
            }
            Kind::Operator { function, .. } | Kind::Function { oid: function, .. } => {
                let row = c
                    .function(function)
                    .ok_or_else(|| format!("unknown function {function}"))?;
                if !is_polymorphic_type(i64::from(row.result)) && row.result != self.ty.id.0 {
                    return Err(format!("incorrect result of function {function}"));
                }
            }
            Kind::Coerce(resolve::ArgCoercion::Function(oid))
                if c.function(oid as u32).is_none() =>
            {
                return Err(format!("unknown coercion function {oid}"));
            }
            Kind::Subquery { ref columns, .. } if columns.len() > self.children.len() => {
                return Err("missing subquery output".into())
            }
            _ => {}
        }
        for (index, child) in self.children.iter().enumerate() {
            if self
                .argument_types
                .get(index)
                .is_some_and(|&ty| ty != child.ty.id.0)
            {
                return Err(format!("wrong child {index} of {:?}", self.kind));
            }
            child.validate(c, parameters)?;
        }
        Ok(())
    }
    fn inconsistent_param(&self, params: &BTreeMap<u32, u32>) -> bool {
        matches!(self.kind,Kind::Parameter(i) if params.get(&i)!=Some(&self.ty.id.0))
            || self.children.iter().any(|e| e.inconsistent_param(params))
    }
    fn oid(&self) -> i64 {
        i64::from(self.ty.id.0)
    }
    fn contains(&self, p: fn(&Kind) -> bool) -> bool {
        p(&self.kind)
            || (!matches!(self.kind, Kind::Subquery { .. })
                && self.children.iter().any(|child| child.contains(p)))
    }
    fn has_set(&self) -> bool {
        self.contains(|k| matches!(k, Kind::Function { set: true, .. }))
    }
    fn has_aggregate(&self) -> bool {
        query::aggregate_at(self, 0)
    }
    fn has_window(&self) -> bool {
        self.contains(|k| {
            matches!(
                k,
                Kind::Function {
                    window: Some(_),
                    ..
                }
            )
        })
    }
    // nodeFuncs.c exprTypmod. A common modifier survives only when all
    // converted alternatives have the same type and modifier.
    fn common_modifier(values: &[Self]) -> TypeMod {
        match values.first() {
            Some(first) if values.iter().all(|e| e.ty == first.ty) => first.ty.modifier,
            _ => TypeMod::NONE,
        }
    }
    fn with_modifier(mut self, modifier: i32) -> Self {
        self.ty.modifier = TypeMod(modifier);
        self
    }
}

/// A bound expression before target-list conversion of unknown literals.
pub fn analyze_expr(expr: &Expr, catalog: &dyn Catalog, inputs: Inputs<'_>) -> Result<TypedExpr> {
    let params = inputs.parameter_types();
    let empty = RefCell::default();
    let level = Typer::new(catalog, inputs, &params, &empty);
    let value = level.typed(&mut expr.clone())?;
    if value.invalid_collation {
        return Err(reject("42P21", "conflicting collations"));
    }
    level.check_sort_collations()?;
    Ok(value)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprContext {
    Ordinary,
    Scalar,
    Having,
    Group,
    WindowDefinition,
    Values,
    SingleRowInsert,
}

/// Metadata for table and subquery ids assigned by the core binder.
#[derive(Default, Clone)]
pub struct BoundStatement {
    pub joins: BTreeMap<usize, ast::JoinType>,
    pub tables: BTreeMap<usize, (usize, Relation)>,
    pub subqueries: BTreeMap<usize, TypedQuery>,
    windows: Rc<RefCell<Vec<ast::Window>>>,
}

#[derive(Clone)]
pub struct Typer<'a> {
    catalog: &'a dyn Catalog,
    read_literal: Option<&'a dyn LiteralReader>,
    context: Option<&'a dyn TypingContext>,
    relations: &'a [Relation],
    params: &'a RefCell<BTreeMap<u32, u32>>,
    bound: &'a RefCell<BoundStatement>,
    pub bind_operand: Option<&'a dyn Fn(&mut Expr) -> Result<()>>,
    defer_windows: bool,
    // Share deferred sort errors with expressions at this query level.
    sort_conflict: Rc<Cell<bool>>,
    expr_context: ExprContext,
}
impl<'a> Typer<'a> {
    pub fn new(
        catalog: &'a dyn Catalog,
        inputs: Inputs<'a>,
        params: &'a RefCell<BTreeMap<u32, u32>>,
        bound: &'a RefCell<BoundStatement>,
    ) -> Self {
        Self {
            catalog,
            read_literal: inputs.read_literal,
            context: inputs.bound,
            relations: inputs.relations,
            params,
            bound,
            bind_operand: None,
            defer_windows: false,
            sort_conflict: Rc::default(),
            expr_context: ExprContext::Ordinary,
        }
    }
    /// Check the types inferred at all occurrences of each parameter.
    pub fn finish(&self, query: TypedQuery) -> Result<Analysis> {
        query.check_collations()?;
        let params = self.params.borrow();
        // check_variable_parameters runs before PREPARE checks for gaps.
        if !params.is_empty()
            && query
                .targets
                .iter()
                .chain(&query.clauses)
                .chain(&query.group_keys)
                .any(|e| e.inconsistent_param(&params))
        {
            return Err(reject("42P08", "inconsistent parameter reference"));
        }
        let mut parameters = vec![];
        for (&index, &oid) in params.iter() {
            if index as usize != parameters.len() + 1 || oid == UNKNOWNOID as u32 {
                return Err(reject("42P18", "indeterminate parameter"));
            }
            parameters.push(oid);
        }
        let analysis = Analysis { query, parameters };
        analysis
            .validate(self.catalog)
            .map_err(|_| Unsupported::Node("incomplete analysis"))?;
        Ok(analysis)
    }

    fn node(&self, kind: Kind, oid: i64, children: Vec<TypedExpr>) -> Result<TypedExpr> {
        let argument_types = children.iter().map(|e| e.ty.id.0).collect();
        self.node_with_signature(kind, oid, children, argument_types)
    }

    fn node_with_signature(
        &self,
        kind: Kind,
        oid: i64,
        mut children: Vec<TypedExpr>,
        argument_types: Vec<u32>,
    ) -> Result<TypedExpr> {
        if matches!(oid, 142 | 143) {
            return Err(reject("0A000", "XML"));
        }
        let default = self
            .catalog
            .pg_type(oid)
            .ok_or(Unsupported::TypeName)?
            .collation;
        let InputCollation {
            oid: input,
            explicit,
            conflict,
            invalid,
        } = self.input_collation(&kind, &mut children[..argument_types.len()]);
        let collation = if default == 0 || conflict {
            0
        } else if input == 0 {
            default
        } else {
            input
        };
        let collation_conflict = conflict && default != 0 && !matches!(kind, Kind::Collate);
        Ok(TypedExpr(Arc::new(Node {
            kind,
            ty: ty(oid),
            collation,
            input_collation: if conflict { 0 } else { input },
            explicit: explicit && collation != 0,
            collation_conflict,
            invalid_collation: invalid || children.iter().any(|e| e.invalid_collation),
            arity: children.len(),
            argument_types,
            children,
        })))
    }
    fn input_collation(&self, kind: &Kind, args: &mut [TypedExpr]) -> InputCollation {
        // parse_collate.c. A row and a query keep independent collations.
        if matches!(
            kind,
            Kind::Row
                | Kind::Subquery { .. }
                | Kind::Construct("exists" | "and" | "or" | "between" | "row comparison")
        ) {
            return InputCollation::default();
        }
        let mut input = InputCollation::default();
        let mut count = args.len();
        if let Kind::Function {
            oid,
            aggregate: true,
            direct,
            variadic,
            ..
        } = *kind
        {
            if let Some(('h', _)) = self.catalog.aggregate(oid) {
                // assign_hypothetical_collations combines each hypothetical
                // value with its own ordering column. Variadic sort keys
                // never select a single collation for the whole aggregate.
                let (values, keys) = args.split_at_mut(direct);
                let extra = direct - keys.len();
                for (arg, key) in values[extra..].iter().zip(keys.iter_mut()) {
                    let mut pair = InputCollation::default();
                    pair.merge(arg);
                    pair.merge(key);
                    input.invalid |= pair.invalid || pair.conflict;
                    key.collation = pair.oid;
                }
                if variadic != 0 || keys.len() != 1 {
                    count = extra;
                }
            }
        }
        // An aggregate's extra ORDER BY keys and FILTER have their own
        // collations. Only the arguments select the aggregate's collation.
        for arg in &args[..count] {
            input.merge(arg);
        }
        input
    }

    fn construct(&self, name: &'static str, oid: i64, args: Vec<TypedExpr>) -> Result<TypedExpr> {
        let modifier = match name {
            "case" | "coalesce" | "least" | "greatest" | "values" | "set operation" | "join" => {
                TypedExpr::common_modifier(&args)
            }
            _ => TypeMod::NONE,
        };
        Ok(self
            .node(Kind::Construct(name), oid, args)?
            .with_modifier(modifier.0))
    }
    fn type_row(&self, id: i64) -> Result<TypeRow> {
        self.catalog
            .pg_type(id)
            .ok_or_else(|| Unsupported::TypeName.into())
    }
    fn base(&self, id: i64) -> Result<i64> {
        Ok(get_base_type(self.catalog, id)?)
    }
    fn array_type(&self, elem: i64) -> Result<i64> {
        let oid = self.type_row(elem)?.array_type;
        if oid == 0 {
            return Err(reject("42704", "array type"));
        }
        Ok(oid)
    }
}

fn ty(oid: i64) -> DialectType {
    DialectType {
        id: TypeId(oid.try_into().expect("pg_type oid")),
        modifier: TypeMod::NONE,
    }
}

fn reject(code: &'static str, step: impl Into<String>) -> Error {
    Error::Rejected(ResolveError::Analysis {
        code,
        step: step.into(),
    })
}
impl From<resolve::Reason> for Error {
    fn from(r: resolve::Reason) -> Self {
        match r {
            resolve::Reason::MissingArrayType => reject("42704", "array type"),
            _ => Error::Unsupported(Unsupported::Resolution(r)),
        }
    }
}

#[derive(Default)]
struct InputCollation {
    oid: u32,
    explicit: bool,
    conflict: bool,
    invalid: bool,
}

impl InputCollation {
    fn merge(&mut self, e: &TypedExpr) {
        if e.collation_conflict && !self.explicit {
            self.conflict = true;
        }
        if e.collation == 0 {
            return;
        }
        if e.explicit && self.explicit && e.collation != self.oid {
            self.invalid = true;
            return;
        }
        if e.explicit || (!self.explicit && !self.conflict && (self.oid == 0 || self.oid == 100)) {
            self.oid = e.collation;
            self.explicit = e.explicit;
            self.conflict = false;
        } else if !self.explicit && e.collation != self.oid && e.collation != 100 {
            self.conflict = true;
        }
    }
}
