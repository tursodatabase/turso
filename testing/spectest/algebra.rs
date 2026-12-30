//! The interpreter of relational algebra. Its results say what a query must
//! return, so it shares no code with the engine.

use crate::generate::{Case, Comparison, Operand, Predicate};
use crate::spec::{Algebra, Expr};
use query_result_oracle::{ResultSet, Row, Value};

/// The value of an expression: rows, and the name of each column with its
/// relation, as `t.c0`. `None` is NULL.
#[derive(Clone)]
struct Bag {
    columns: Vec<String>,
    rows: Vec<Vec<Option<i64>>>,
}

/// Evaluates `algebra` on the relations and predicates of `case`.
pub(crate) fn evaluate(algebra: &Algebra, case: &Case) -> ResultSet {
    let mut lets: Vec<(&str, Bag)> = Vec::new();
    for (name, expr) in &algebra.lets {
        let bag = bag(expr, case, &lets);
        lets.push((name, bag));
    }
    let result = bag(&algebra.result, case, &lets);
    let rows = result
        .rows
        .into_iter()
        .map(|row| {
            Row(row
                .into_iter()
                .map(|value| value.map_or(Value::Null, Value::Integer))
                .collect())
        })
        .collect();
    ResultSet::new(result.columns.len(), rows).expect("each row has one value for each column")
}

/// Evaluates `expr`. `lets` has the value of each `let` name.
fn bag(expr: &Expr, case: &Case, lets: &[(&str, Bag)]) -> Bag {
    match expr {
        Expr::Relation(name) => match lets.iter().find(|(bound, _)| bound == name) {
            Some((_, bag)) => bag.clone(),
            None => {
                let relation = case.relation(name);
                Bag {
                    columns: relation.columns(name),
                    rows: relation.rows.clone(),
                }
            }
        },
        Expr::Product(left, right) => {
            let left = bag(left, case, lets);
            let right = bag(right, case, lets);
            let mut rows = Vec::new();
            for left_row in &left.rows {
                for right_row in &right.rows {
                    rows.push([left_row.as_slice(), right_row].concat());
                }
            }
            Bag {
                columns: [left.columns, right.columns].concat(),
                rows,
            }
        }
        Expr::Union(left, right) => {
            let mut left = bag(left, case, lets);
            left.rows.extend(bag(right, case, lets).rows);
            left
        }
        Expr::Nulls(inner) => {
            let columns = bag(inner, case, lets).columns;
            Bag {
                rows: vec![vec![None; columns.len()]],
                columns,
            }
        }
        Expr::Where(input, name) => {
            let mut input = bag(input, case, lets);
            let predicate = case.predicate(name);
            input
                .rows
                .retain(|row| truth(predicate, &input.columns, row, case) == Some(true));
            input
        }
        Expr::Antijoin(input, other, name) => {
            let mut input = bag(input, case, lets);
            let other = bag(other, case, lets);
            let predicate = case.predicate(name);
            let columns = [input.columns.as_slice(), &other.columns].concat();
            input.rows.retain(|row| {
                !other.rows.iter().any(|other_row| {
                    let pair = [row.as_slice(), other_row].concat();
                    truth(predicate, &columns, &pair, case) == Some(true)
                })
            });
            input
        }
    }
}

/// The value of `predicate` on `row` in three-valued logic. `None` is NULL.
/// `columns` has the name of each value of `row`.
fn truth(
    predicate: &Predicate,
    columns: &[String],
    row: &[Option<i64>],
    case: &Case,
) -> Option<bool> {
    match predicate {
        Predicate::Compare(left, comparison, right) => {
            let ordering = value(left, columns, row)?.cmp(&value(right, columns, row)?);
            Some(match comparison {
                Comparison::Eq => ordering.is_eq(),
                Comparison::Ne => ordering.is_ne(),
                Comparison::Lt => ordering.is_lt(),
                Comparison::Le => ordering.is_le(),
                Comparison::Gt => ordering.is_gt(),
                Comparison::Ge => ordering.is_ge(),
            })
        }
        Predicate::IsNull(operand) => Some(value(operand, columns, row).is_none()),
        // EXISTS is true or false, and never NULL: it is true if the
        // predicate is true for a row of the relation.
        Predicate::Exists {
            relation,
            alias,
            predicate,
        } => {
            let relation = case.relation(relation);
            let columns = [columns, &relation.columns(alias)].concat();
            Some(relation.rows.iter().any(|inner_row| {
                let pair = [row, inner_row].concat();
                truth(predicate, &columns, &pair, case) == Some(true)
            }))
        }
        Predicate::Not(inner) => truth(inner, columns, row, case).map(|truth| !truth),
        Predicate::And(left, right) => {
            match (
                truth(left, columns, row, case),
                truth(right, columns, row, case),
            ) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            }
        }
        Predicate::Or(left, right) => {
            match (
                truth(left, columns, row, case),
                truth(right, columns, row, case),
            ) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            }
        }
    }
}

/// The value of `operand` on `row`. `None` is NULL.
fn value(operand: &Operand, columns: &[String], row: &[Option<i64>]) -> Option<i64> {
    match operand {
        Operand::Literal(value) => Some(*value),
        Operand::Column(name) => {
            let index = columns
                .iter()
                .position(|column| column == name)
                .expect("the parser checks that the predicate reads only columns of its rows");
            row[index]
        }
    }
}
