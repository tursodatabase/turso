use crate::types::AsValueRef;
use crate::types::Value;
use crate::types::ValueType;
use crate::vdbe::Register;
use crate::LimboError;
use crate::Result;
use crate::ValueRef;

pub mod operations;
pub mod vector_types;
use vector_types::*;

fn parse_vector<'a>(
    value: &'a (impl AsValueRef + 'a),
    type_hint: Option<VectorType>,
) -> Result<Vector<'a>> {
    let value = value.as_value_ref();
    match value.value_type() {
        ValueType::Text => operations::text::vector_from_text(
            type_hint.unwrap_or(VectorType::Float32Dense),
            value.to_text().expect("value must be text"),
        ),
        ValueType::Blob => {
            let Some(blob) = value.to_blob() else {
                return Err(LimboError::ConversionError(
                    "Invalid vector value".to_string(),
                ));
            };
            Vector::from_slice(blob)
        }
        _ => Err(LimboError::ConversionError(
            "Invalid vector type".to_string(),
        )),
    }
}

pub(crate) fn vector32(args: &[Register]) -> Result<Value> {
    vector_of_type(args, "vector32", VectorType::Float32Dense)
}

pub(crate) fn vector32_sparse(args: &[Register]) -> Result<Value> {
    vector_of_type(args, "vector32_sparse", VectorType::Float32Sparse)
}

pub(crate) fn vector64(args: &[Register]) -> Result<Value> {
    vector_of_type(args, "vector64", VectorType::Float64Dense)
}

pub(crate) fn vector8(args: &[Register]) -> Result<Value> {
    vector_of_type(args, "vector8", VectorType::Float8)
}

pub(crate) fn vector1bit(args: &[Register]) -> Result<Value> {
    vector_of_type(args, "vector1bit", VectorType::Float1Bit)
}

/// Converts the one argument of the SQL function `name` to a vector of
/// `vector_type` and serializes it.
fn vector_of_type(args: &[Register], name: &str, vector_type: VectorType) -> Result<Value> {
    if args.len() != 1 {
        return Err(LimboError::ConversionError(format!(
            "{name} requires exactly one argument"
        )));
    }
    let value = args[0].get_value();
    let vector = parse_vector(value, Some(vector_type))?;
    let vector = operations::convert::vector_convert(vector, vector_type)?;
    Ok(operations::serialize::vector_serialize(vector)?)
}

pub(crate) fn vector_extract(args: &[Register]) -> Result<Value> {
    if args.len() != 1 {
        return Err(LimboError::ConversionError(
            "vector_extract requires exactly one argument".to_string(),
        ));
    }

    let value = args[0].get_value().as_value_ref();
    let blob = match value {
        ValueRef::Blob(b) => b,
        _ => {
            return Err(LimboError::ConversionError(
                "Expected blob value".to_string(),
            ))
        }
    };

    if blob.is_empty() {
        return Ok(Value::build_text("[]"));
    }

    let vector = Vector::from_slice(blob)?;
    Ok(Value::build_text(operations::text::vector_to_text(&vector)))
}

pub(crate) fn vector_distance_cos(args: &[Register]) -> Result<Value> {
    distance_of_args(
        args,
        "vector_distance_cos",
        operations::distance_cos::vector_distance_cos,
    )
}

pub(crate) fn vector_distance_l1(args: &[Register]) -> Result<Value> {
    distance_of_args(
        args,
        "vector_distance_l1",
        operations::distance_l1::vector_distance_l1,
    )
}

pub(crate) fn vector_distance_l2(args: &[Register]) -> Result<Value> {
    distance_of_args(
        args,
        "distance_l2",
        operations::distance_l2::vector_distance_l2,
    )
}

pub(crate) fn vector_distance_jaccard(args: &[Register]) -> Result<Value> {
    distance_of_args(
        args,
        "distance_jaccard",
        operations::jaccard::vector_distance_jaccard,
    )
}

pub(crate) fn vector_distance_dot(args: &[Register]) -> Result<Value> {
    distance_of_args(
        args,
        "distance_dot",
        operations::distance_dot::vector_distance_dot,
    )
}

/// Parses the two arguments of the SQL distance function `name` as vectors
/// and returns `distance` of them.
fn distance_of_args(
    args: &[Register],
    name: &str,
    distance: fn(&Vector, &Vector) -> Result<f64>,
) -> Result<Value> {
    if args.len() != 2 {
        return Err(LimboError::ConversionError(format!(
            "{name} requires exactly two arguments"
        )));
    }

    let value_0 = args[0].get_value();
    let value_1 = args[1].get_value();
    let x = parse_vector(value_0, None)?;
    let y = parse_vector(value_1, None)?;
    let dist = distance(&x, &y)?;
    Ok(Value::from_f64(dist))
}

pub(crate) fn vector_concat(args: &[Register]) -> Result<Value> {
    if args.len() != 2 {
        return Err(LimboError::InvalidArgument(
            "concat requires exactly two arguments".into(),
        ));
    }

    let value_0 = args[0].get_value();
    let value_1 = args[1].get_value();
    let x = parse_vector(value_0, None)?;
    let y = parse_vector(value_1, None)?;
    let vector = operations::concat::vector_concat(&x, &y)?;
    Ok(operations::serialize::vector_serialize(vector)?)
}

pub(crate) fn vector_slice(args: &[Register]) -> Result<Value> {
    if args.len() != 3 {
        return Err(LimboError::InvalidArgument(
            "vector_slice requires exactly three arguments".into(),
        ));
    }
    let value_0 = args[0].get_value();
    let value_1 = args[1].get_value().as_value_ref();
    let value_2 = args[2].get_value().as_value_ref();

    let vector = parse_vector(value_0, None)?;

    let start_index = value_1
        .as_int()
        .ok_or_else(|| LimboError::InvalidArgument("start index must be an integer".into()))?;

    let end_index = value_2
        .as_int()
        .ok_or_else(|| LimboError::InvalidArgument("end_index must be an integer".into()))?;

    if start_index < 0 || end_index < 0 {
        return Err(LimboError::InvalidArgument(
            "start index and end_index must be non-negative".into(),
        ));
    }

    let result =
        operations::slice::vector_slice(&vector, start_index as usize, end_index as usize)?;

    Ok(operations::serialize::vector_serialize(result)?)
}

pub(crate) fn vector_dims(args: &[Register]) -> Result<Value> {
    if args.len() != 1 {
        return Err(LimboError::InvalidArgument(
            "vector_dims requires exactly one argument".into(),
        ));
    }
    let value = args[0].get_value();
    if value.value_type() == ValueType::Null {
        return Ok(Value::Null);
    }
    let vector = parse_vector(value, None)?;
    Ok(Value::from_i64(vector.dims as i64))
}

pub(crate) fn vector_norm(args: &[Register]) -> Result<Value> {
    if args.len() != 1 {
        return Err(LimboError::InvalidArgument(
            "vector_norm requires exactly one argument".into(),
        ));
    }
    let value = args[0].get_value();
    if value.value_type() == ValueType::Null {
        return Ok(Value::Null);
    }
    let vector = parse_vector(value, None)?;
    Ok(Value::from_f64(operations::norm::vector_norm(&vector)))
}

pub(crate) fn vector_normalize(args: &[Register]) -> Result<Value> {
    if args.len() != 1 {
        return Err(LimboError::InvalidArgument(
            "vector_normalize requires exactly one argument".into(),
        ));
    }
    let value = args[0].get_value();
    if value.value_type() == ValueType::Null {
        return Ok(Value::Null);
    }
    let vector = parse_vector(value, None)?;
    match operations::norm::vector_normalize(&vector)? {
        Some(normalized) => Ok(operations::serialize::vector_serialize(normalized)?),
        None => Ok(Value::Null),
    }
}
