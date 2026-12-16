//! PostgreSQL 18.6 parse analysis. See licenses/postgres-license.md.
//! The input tree contains no execution state. Only the parameter types
//! are shared between a query and its subqueries.
use crate::{
    catalog::{Column, Relation},
    resolve::{self, catalog::*, ResolveError},
    Catalog, Error, Unsupported,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use turso_ast::{self as ast, DialectType, Literal, TypingContext};

/// Inputs to parse analysis in addition to the catalog. Declared parameters
/// occupy the first slots. PREPARE can infer further slots.
#[derive(Default)]
pub struct Inputs<'a> {
    pub relations: &'a [Relation],
    pub parameters: &'a [u32],
    pub bound: Option<&'a dyn TypingContext>,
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
        quantifier: Option<ast::Quantifier>,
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
        columns: Vec<String>,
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub kind: Kind,
    pub ty: DialectType,
    pub collation: u32,
    pub input_collation: u32,
    pub children: Vec<TypedExpr>,
    pub argument_types: Vec<u32>,
    explicit: bool,
    collation_conflict: bool,
    arity: usize,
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
            Kind::Subquery { ref columns } if columns.len() > self.children.len() => {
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
    fn oid(&self) -> i64 {
        i64::from(self.ty.id.0)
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
