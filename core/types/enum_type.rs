//! Enum types: a label for each integer a column stores, sorted in the order
//! the labels are given.

use super::TextOutput;
use crate::ast;
use crate::{LimboError, Numeric, Result, Value};
use std::sync::Arc;

/// A label of an enum type and the integer a column stores for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValue {
    pub id: i64,
    pub label: String,
}

impl EnumValue {
    /// The position of an existing label in declaration order.
    pub fn position_of(values: &[Self], label: &str) -> Option<usize> {
        values.iter().position(|value| value.label == label)
    }
}

/// The ids of `labels`: a label without an id gets the one after the id
/// before it, and the first gets 1. No two labels have the same label or the
/// same id.
pub fn resolve_enum_values(labels: &[ast::EnumLabel]) -> Result<Vec<EnumValue>> {
    let mut values: Vec<EnumValue> = Vec::with_capacity(labels.len());
    for label in labels {
        let id = match (label.id, values.last()) {
            (Some(id), _) => id,
            (None, None) => 1,
            (None, Some(previous)) => previous.id.checked_add(1).ok_or_else(|| {
                LimboError::ParseError(format!("no id is left for enum label '{}'", label.label))
            })?,
        };
        if EnumValue::position_of(&values, &label.label).is_some() {
            return Err(LimboError::ParseError(format!(
                "duplicate enum label '{}'",
                label.label
            )));
        }
        if values.iter().any(|value| value.id == id) {
            return Err(LimboError::ParseError(format!(
                "duplicate enum label id {id}"
            )));
        }
        values.push(EnumValue {
            id,
            label: label.label.clone(),
        });
    }
    Ok(values)
}

/// Where the id of a label that `ADD VALUE` adds comes from.
pub enum NewLabelId {
    /// The id after every id the type has now and the largest id it has had
    /// in this database, rolled back or not, so an id never means two labels.
    AfterLargest(Option<i64>),
    /// The catalog gives it while the statement runs.
    Provided,
}

/// The labels of an enum type after `ALTER TYPE`, and which of them has an id
/// that the catalog gives.
pub struct AlteredEnum {
    pub values: Vec<EnumValue>,
    pub provided_at: Option<usize>,
}

/// The labels of an enum type after `ALTER TYPE` applies `body`, or None when
/// it changes nothing (`ADD VALUE IF NOT EXISTS` of a label the type has).
/// The id of a label that is added is 0 when the catalog gives it.
pub fn alter_enum_values(
    values: &[EnumValue],
    new_id: NewLabelId,
    body: &ast::AlterTypeBody,
) -> Result<Option<AlteredEnum>> {
    let position_of = |label: &str| {
        EnumValue::position_of(values, label).ok_or_else(|| {
            LimboError::ParseError(format!("\"{label}\" is not an existing enum label"))
        })
    };
    let mut altered = values.to_vec();
    let mut provided_at = None;
    match body {
        ast::AlterTypeBody::AddValue {
            label,
            if_not_exists,
            position,
        } => {
            if EnumValue::position_of(values, label).is_some() {
                if *if_not_exists {
                    return Ok(None);
                }
                return Err(already_exists(label));
            }
            let at = match position {
                None => values.len(),
                Some(ast::EnumPosition::Before(other)) => position_of(other)?,
                Some(ast::EnumPosition::After(other)) => position_of(other)? + 1,
            };
            let id = match new_id {
                NewLabelId::Provided => 0,
                NewLabelId::AfterLargest(largest_seen) => {
                    match values
                        .iter()
                        .map(|value| value.id)
                        .chain(largest_seen)
                        .max()
                    {
                        None => 1,
                        Some(largest) => largest.checked_add(1).ok_or_else(|| {
                            LimboError::ParseError(format!(
                                "no id is left for enum label '{label}'"
                            ))
                        })?,
                    }
                }
            };
            provided_at = matches!(new_id, NewLabelId::Provided).then_some(at);
            altered.insert(
                at,
                EnumValue {
                    id,
                    label: label.clone(),
                },
            );
        }
        ast::AlterTypeBody::RenameValue { from, to } => {
            let at = position_of(from)?;
            if EnumValue::position_of(values, to).is_some() {
                return Err(already_exists(to));
            }
            altered[at].label.clone_from(to);
        }
    }
    Ok(Some(AlteredEnum {
        values: altered,
        provided_at,
    }))
}

fn already_exists(label: &str) -> LimboError {
    LimboError::ParseError(format!("enum label \"{label}\" already exists"))
}

/// An identity for an enum type whose stored statement has none: the same
/// for the same name and labels.
pub fn enum_identity_of(name: &str, values: &[EnumValue]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = rapidhash::fast::RapidHasher::default();
    name.hash(&mut hasher);
    for value in values {
        value.id.hash(&mut hasher);
        value.label.hash(&mut hasher);
    }
    hasher.finish()
}

/// The ENCODE of an enum type: the id of a label, the id of a value that is
/// stored already, or an error for any other value. `type_name` is the name of the type without quotes.
pub(crate) fn enum_encode(type_name: &str, values: &[EnumValue]) -> ast::Expr {
    let invalid = ast::Expr::FunctionCall {
        name: ast::Name::exact("enum_invalid_label".to_string()),
        distinctness: None,
        args: vec![Box::new(value()), Box::new(string_literal(type_name))],
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    };
    let labels = values
        .iter()
        .map(|v| (string_literal(&v.label), integer_literal(v.id)));
    let ids = values
        .iter()
        .map(|v| (integer_literal(v.id), integer_literal(v.id)));
    case_of_value(labels.chain(ids), invalid)
}

/// The OUTPUT of an enum type: the label of an id.
pub(crate) fn enum_output(values: &[EnumValue]) -> TextOutput {
    let values: Arc<[EnumValue]> = values.into();
    TextOutput::new(move |value| {
        let label = match value {
            Value::Numeric(Numeric::Integer(id)) => values
                .iter()
                .find(|candidate| candidate.id == *id)
                .map(|candidate| candidate.label.clone()),
            _ => None,
        };
        label.ok_or_else(|| {
            LimboError::InternalError(format!("the value {value} is not the id of an enum label"))
        })
    })
}

fn case_of_value(
    pairs: impl Iterator<Item = (ast::Expr, ast::Expr)>,
    otherwise: ast::Expr,
) -> ast::Expr {
    let when_then_pairs: Vec<_> = pairs
        .map(|(when, then)| (Box::new(when), Box::new(then)))
        .collect();
    if when_then_pairs.is_empty() {
        return otherwise;
    }
    ast::Expr::Case {
        base: Some(Box::new(value())),
        when_then_pairs,
        else_expr: Some(Box::new(otherwise)),
    }
}

fn value() -> ast::Expr {
    ast::Expr::Id(ast::Name::exact("value".to_string()))
}

fn string_literal(text: &str) -> ast::Expr {
    ast::Expr::Literal(ast::Literal::String(format!(
        "'{}'",
        text.replace('\'', "''")
    )))
}

fn integer_literal(id: i64) -> ast::Expr {
    let digits = ast::Expr::Literal(ast::Literal::Numeric(id.unsigned_abs().to_string()));
    if id < 0 {
        ast::Expr::Unary(ast::UnaryOperator::Negative, Box::new(digits))
    } else {
        digits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_enum_output_writes_the_label_of_an_id() {
        let output = enum_output(&std::vec![
            EnumValue {
                id: 30,
                label: "sad".to_string(),
            },
            EnumValue {
                id: 10,
                label: "ok".to_string(),
            },
        ]);
        assert_eq!(output.write(&Value::from_i64(10)).unwrap(), "ok");
        assert_eq!(output.write(&Value::from_i64(30)).unwrap(), "sad");
        assert!(output.write(&Value::from_i64(20)).is_err());
        assert!(output.write(&Value::build_text("ok")).is_err());
    }
}
