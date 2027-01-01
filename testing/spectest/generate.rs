//! The generator of cases. A case has a value for each parameter of a
//! property.

use crate::spec::{Domain, Prop};
use rand::Rng;
use rand_chacha::ChaCha8Rng;
use std::fmt;

pub(crate) struct Case {
    relations: Vec<Relation>,
    /// Each predicate with the name of its parameter.
    predicates: Vec<(String, Predicate)>,
}

/// A table with integer columns.
pub(crate) struct Relation {
    name: String,
    columns: Vec<String>,
    /// `None` is NULL.
    pub(crate) rows: Vec<Vec<Option<i64>>>,
    /// The first column is the primary key.
    primary_key: bool,
    /// The columns that have an index.
    indexes: Vec<String>,
}

pub(crate) enum Predicate {
    Compare(Operand, Comparison, Operand),
    IsNull(Operand),
    /// `EXISTS (SELECT 1 FROM relation AS alias WHERE predicate)`. The
    /// predicate can read the columns of the alias and the columns that the
    /// predicate around it can read.
    Exists {
        relation: String,
        alias: String,
        predicate: Box<Predicate>,
    },
    Not(Box<Predicate>),
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
}

pub(crate) enum Operand {
    /// A column with the name of its relation or alias, as `t.c0`.
    Column(String),
    Literal(i64),
}

#[derive(Clone, Copy)]
pub(crate) enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

const COMPARISONS: [Comparison; 6] = [
    Comparison::Eq,
    Comparison::Ne,
    Comparison::Lt,
    Comparison::Le,
    Comparison::Gt,
    Comparison::Ge,
];

/// Generates a value for each parameter of `prop`.
pub(crate) fn case(prop: &Prop, rng: &mut ChaCha8Rng) -> Case {
    let mut case = Case {
        relations: Vec::new(),
        predicates: Vec::new(),
    };
    for param in &prop.params {
        if matches!(param.domain, Domain::Relation) {
            case.relations.push(relation(&param.name, rng));
        }
    }
    // A predicate needs the columns of the relations, so the relations come
    // first.
    for param in &prop.params {
        if let Domain::Predicate(relations) = &param.domain {
            let scope: Vec<Vec<String>> = relations
                .iter()
                .map(|name| case.relation(name).columns(name))
                .collect();
            let predicate = predicate(&scope, &case.relations, 2, rng);
            case.predicates.push((param.name.clone(), predicate));
        }
    }
    case
}

fn relation(name: &str, rng: &mut ChaCha8Rng) -> Relation {
    let columns: Vec<String> = (0..rng.random_range(1..=3))
        .map(|index| format!("c{index}"))
        .collect();
    let primary_key = rng.random_bool(0.4);
    // More keys than rows, so that each row gets a different key.
    let mut keys: Vec<i64> = (-1..=6).collect();
    let rows = (0..rng.random_range(0..=5))
        .map(|_| {
            let mut row: Vec<Option<i64>> = columns.iter().map(|_| value(rng)).collect();
            if primary_key {
                row[0] = Some(keys.swap_remove(rng.random_range(0..keys.len())));
            }
            row
        })
        .collect();
    let indexes = columns
        .iter()
        .skip(usize::from(primary_key))
        .filter(|_| rng.random_bool(0.4))
        .cloned()
        .collect();
    Relation {
        name: name.to_string(),
        columns,
        rows,
        primary_key,
        indexes,
    }
}

/// The values are few, so that two of them are often equal.
fn value(rng: &mut ChaCha8Rng) -> Option<i64> {
    (!rng.random_bool(0.2)).then(|| rng.random_range(-1..=3))
}

/// Generates a predicate with at most `depth` levels of EXISTS, NOT, AND and
/// OR. `scope` has the columns that the predicate can read, for each relation
/// or alias. An EXISTS reads one of `relations`.
fn predicate(
    scope: &[Vec<String>],
    relations: &[Relation],
    depth: u32,
    rng: &mut ChaCha8Rng,
) -> Predicate {
    let column = |group: usize, rng: &mut ChaCha8Rng| {
        let columns = &scope[group];
        Operand::Column(columns[rng.random_range(0..columns.len())].clone())
    };
    if depth > 0 && rng.random_bool(0.25) {
        let relation = &relations[rng.random_range(0..relations.len())];
        // Each level of EXISTS adds one alias to the scope, so the length of
        // the scope makes the alias different from the aliases around it.
        let alias = format!("{}_{}", relation.name, scope.len());
        let mut inner = scope.to_vec();
        inner.push(relation.columns(&alias));
        return Predicate::Exists {
            relation: relation.name.clone(),
            alias,
            predicate: Box::new(predicate(&inner, relations, depth - 1, rng)),
        };
    }
    if depth == 0 || rng.random_bool(0.5) {
        let group = rng.random_range(0..scope.len());
        // An equality between two relations is the usual condition of a join,
        // and the planner has its own paths for it.
        if scope.len() > 1 && rng.random_bool(0.5) {
            let other = (group + rng.random_range(1..scope.len())) % scope.len();
            return Predicate::Compare(column(group, rng), Comparison::Eq, column(other, rng));
        }
        let left = column(group, rng);
        if rng.random_bool(0.15) {
            return Predicate::IsNull(left);
        }
        let right = if rng.random_bool(0.5) {
            column(rng.random_range(0..scope.len()), rng)
        } else {
            Operand::Literal(rng.random_range(-1..=3))
        };
        return Predicate::Compare(left, COMPARISONS[rng.random_range(0..6)], right);
    }
    let left = Box::new(predicate(scope, relations, depth - 1, rng));
    match rng.random_range(0..3) {
        0 => Predicate::Not(left),
        1 => Predicate::And(left, Box::new(predicate(scope, relations, depth - 1, rng))),
        _ => Predicate::Or(left, Box::new(predicate(scope, relations, depth - 1, rng))),
    }
}

impl Case {
    pub(crate) fn relation(&self, name: &str) -> &Relation {
        self.relations
            .iter()
            .find(|relation| relation.name == name)
            .expect("the parser checks that the name is a relation parameter")
    }

    pub(crate) fn predicate(&self, name: &str) -> &Predicate {
        self.predicates
            .iter()
            .find(|(parameter, _)| parameter == name)
            .map(|(_, predicate)| predicate)
            .expect("the parser checks that the name is a predicate parameter")
    }

    /// The statements that create the relations.
    pub(crate) fn setup(&self) -> Vec<String> {
        let mut statements = Vec::new();
        for relation in &self.relations {
            let name = &relation.name;
            let columns: Vec<String> = relation
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    if index == 0 && relation.primary_key {
                        format!("{column} integer PRIMARY KEY")
                    } else {
                        format!("{column} integer")
                    }
                })
                .collect();
            statements.push(format!("CREATE TABLE {name} ({})", columns.join(", ")));
            for column in &relation.indexes {
                statements.push(format!("CREATE INDEX {name}_{column} ON {name} ({column})"));
            }
            if relation.rows.is_empty() {
                continue;
            }
            let rows: Vec<String> = relation
                .rows
                .iter()
                .map(|row| {
                    let values: Vec<String> = row
                        .iter()
                        .map(|value| value.map_or("NULL".to_string(), |value| value.to_string()))
                        .collect();
                    format!("({})", values.join(", "))
                })
                .collect();
            statements.push(format!("INSERT INTO {name} VALUES {}", rows.join(", ")));
        }
        statements
    }

    /// The statements that drop the relations.
    pub(crate) fn teardown(&self) -> Vec<String> {
        self.relations
            .iter()
            .map(|relation| format!("DROP TABLE IF EXISTS {}", relation.name))
            .collect()
    }

    /// Replaces the name of each predicate parameter in `sql` with its
    /// predicate.
    pub(crate) fn instantiate(&self, sql: &str) -> String {
        let is_word = |character: char| character.is_ascii_alphanumeric() || character == '_';
        let mut output = String::new();
        let mut rest = sql;
        while let Some(first) = rest.chars().next() {
            // A token is a word, a quoted string or one other character. A
            // name in quotes is not a parameter.
            let length = if first == '\'' || first == '"' {
                rest[1..].find(first).map_or(rest.len(), |end| end + 2)
            } else if is_word(first) {
                rest.find(|character| !is_word(character))
                    .unwrap_or(rest.len())
            } else {
                first.len_utf8()
            };
            let (token, tail) = rest.split_at(length);
            match self.predicates.iter().find(|(name, _)| name == token) {
                Some((_, predicate)) => output.push_str(&predicate.to_string()),
                None => output.push_str(token),
            }
            rest = tail;
        }
        output
    }
}

impl Relation {
    /// The columns with `qualifier` as the name of the relation, as `t.c0`.
    pub(crate) fn columns(&self, qualifier: &str) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| format!("{qualifier}.{column}"))
            .collect()
    }
}

/// The SQL of the predicate. It is in parentheses, so it can replace a name
/// at each place of a query.
impl fmt::Display for Predicate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compare(left, comparison, right) => {
                let operator = match comparison {
                    Comparison::Eq => "=",
                    Comparison::Ne => "<>",
                    Comparison::Lt => "<",
                    Comparison::Le => "<=",
                    Comparison::Gt => ">",
                    Comparison::Ge => ">=",
                };
                write!(formatter, "({left} {operator} {right})")
            }
            Self::IsNull(operand) => write!(formatter, "({operand} IS NULL)"),
            Self::Exists {
                relation,
                alias,
                predicate,
            } => write!(
                formatter,
                "(EXISTS (SELECT 1 FROM {relation} AS {alias} WHERE {predicate}))"
            ),
            Self::Not(inner) => write!(formatter, "(NOT {inner})"),
            Self::And(left, right) => write!(formatter, "({left} AND {right})"),
            Self::Or(left, right) => write!(formatter, "({left} OR {right})"),
        }
    }
}

impl fmt::Display for Operand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(name) => formatter.write_str(name),
            Self::Literal(value) => write!(formatter, "{value}"),
        }
    }
}
