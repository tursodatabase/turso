use std::collections::BTreeSet;

use super::array_value::{
    encode_array, encode_array_of, ArrayValue, ArrayView, DEFAULT_LOWER_BOUND, MAX_DIMENSIONS,
};
use crate::numeric::Numeric;
use crate::types::array_text::{parse_text_array, parse_text_array_value};
use crate::types::Value;
use crate::{LimboError, Result};

/// Extract elements from any Value that represents an array.
/// Handles record blobs, JSON text input, and NULL (empty array).
/// Returns None if the value cannot be interpreted as an array.
pub fn array_values_from_any(arr: &Value) -> Option<Vec<Value>> {
    array_from_any(arr).map(|array| array.elements)
}

/// The elements of the array `arr` that are not arrays, in the order it is written, whatever its
/// dimensions. None if the value is not an array.
pub fn array_leaves(arr: &Value) -> Option<Vec<Value>> {
    array_from_any(arr)?.leaves().ok()
}

/// [array_values_from_any] with the lower bound of the array.
pub(crate) fn array_from_any(arr: &Value) -> Option<ArrayValue> {
    match arr {
        Value::Blob(blob) => ArrayValue::decode(blob).ok(),
        Value::Text(text) => parse_text_array_value(text.as_str()),
        Value::Null => Some(ArrayValue::new(Vec::new())),
        _ => None,
    }
}

/// Compute the number of elements in an array value. Shared by
/// op_array_length (instruction) and ScalarFunc::ArrayLength (function).
/// Returns None for NULL or non-blob input (maps to SQL NULL).
pub(crate) fn compute_array_length(val: &Value) -> Option<i64> {
    match val {
        Value::Null => None,
        Value::Blob(b) => match ArrayView::parse(b) {
            Ok(view) => Some(view.elements().count() as i64),
            Err(_) => None,
        },
        Value::Text(t) => parse_text_array(t.as_str()).map(|v| v.len() as i64),
        _ => None,
    }
}

/// The number of elements of dimension `dim` (1-based) of an array. None for NULL, for a value that
/// is not an array, for an empty array and for a `dim` that the array does not have.
pub(crate) fn compute_array_length_at_dim(val: &Value, dim: i64) -> Option<i64> {
    array_dimension(val, dim).map(|(_, length)| length)
}

/// The number of elements of an array in all its dimensions. None for NULL and for a value that is
/// not an array.
pub(crate) fn compute_cardinality(val: &Value) -> Option<i64> {
    if matches!(val, Value::Null) {
        return None;
    }
    array_leaves(val).map(|leaves| leaves.len() as i64)
}

/// The lower bound of array dimension `dim` (1-based). None for NULL, for a
/// value that is not an array, for an empty array and for a `dim` that the
/// array does not have.
pub(crate) fn compute_array_lower_at_dim(val: &Value, dim: i64) -> Option<i64> {
    array_dimension(val, dim).map(|(lower_bound, _)| lower_bound)
}

/// The upper bound of array dimension `dim`; None where
/// [compute_array_lower_at_dim] is.
pub(crate) fn compute_array_upper_at_dim(val: &Value, dim: i64) -> Option<i64> {
    array_dimension(val, dim).map(|(lower_bound, length)| lower_bound + length - 1)
}

/// The lower bound and the length of dimension `dim`, from the dimensions the array stores.
fn array_dimension(val: &Value, dim: i64) -> Option<(i64, i64)> {
    let array = array_from_any(val)?;
    if array.elements.is_empty() {
        return None;
    }
    let index = usize::try_from(dim.checked_sub(1)?).ok()?;
    let (lower_bound, length) = *array.shape().ok()?.get(index)?;
    Some((i64::from(lower_bound), length as i64))
}

/// Fails unless `array` is empty or has one dimension, as array_append and array_prepend need.
fn check_one_dimension(array: &ArrayValue) -> Result<()> {
    if array.dimensions > 1 {
        return Err(LimboError::ArrayOperand(
            "argument must be empty or one-dimensional array".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn exec_array_append(arr: &Value, elem: &Value) -> Result<Value> {
    let Some(mut array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    check_one_dimension(&array)?;
    array.elements.push(elem.clone());
    array.encode()
}

pub(crate) fn exec_array_prepend(arr: &Value, elem: &Value) -> Result<Value> {
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    check_one_dimension(&array)?;
    if array.lower_bound == i32::MIN && !array.elements.is_empty() {
        return Err(LimboError::IntegerOverflow);
    }
    let mut elements = Vec::with_capacity(array.elements.len() + 1);
    elements.push(elem.clone());
    elements.extend(array.elements);
    encode_array_of(array.dimensions, array.lower_bound, &elements)
}

pub(crate) fn exec_array_cat(a: &Value, b: &Value) -> Result<Value> {
    match (a, b) {
        (Value::Null, Value::Null) => return Ok(Value::Null),
        (Value::Null, other) | (other, Value::Null) => {
            return Ok(array_from_any(other)
                .map_or(Value::Null, |array| array.encode().unwrap_or(Value::Null)));
        }
        _ => {}
    }
    let Some(mut array_a) = array_from_any(a) else {
        return Ok(Value::Null);
    };
    let Some(array_b) = array_from_any(b) else {
        return Ok(Value::Null);
    };
    if array_a.elements.is_empty() {
        return array_b.encode();
    }
    if array_b.elements.is_empty() {
        return array_a.encode();
    }
    let incompatible =
        || LimboError::ArrayShape("cannot concatenate incompatible arrays".to_string());
    let (shape_a, shape_b) = (array_a.shape()?, array_b.shape()?);
    if array_a.dimensions == array_b.dimensions {
        if shape_a[1..] != shape_b[1..] {
            return Err(incompatible());
        }
        array_a.elements.extend(array_b.elements);
    } else if array_a.dimensions == array_b.dimensions + 1 {
        if shape_a[1..] != shape_b[..] {
            return Err(incompatible());
        }
        array_a.elements.push(array_b.encode()?);
    } else if array_a.dimensions + 1 == array_b.dimensions {
        if shape_a[..] != shape_b[1..] {
            return Err(incompatible());
        }
        let mut elements = vec![array_a.encode()?];
        elements.extend(array_b.elements);
        array_a = ArrayValue {
            dimensions: array_b.dimensions,
            lower_bound: array_b.lower_bound,
            elements,
        };
    } else {
        return Err(incompatible());
    }
    array_a.encode()
}

pub(crate) fn exec_array_remove(arr: &Value, target: &Value) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    if array.dimensions > 1 {
        return Err(LimboError::ArrayDimensionsUnsupported(
            "removing elements from multidimensional arrays is not supported".to_string(),
        ));
    }
    let result: Vec<Value> = array.elements.into_iter().filter(|e| e != target).collect();
    encode_array_of(array.dimensions, array.lower_bound, &result)
}

pub(crate) fn exec_array_contains(arr: &Value, target: &Value) -> Value {
    if matches!(arr, Value::Null) {
        return Value::Null;
    }
    if let (Value::Blob(blob), false) = (arr, matches!(target, Value::Null)) {
        let is_flat = ArrayView::parse(blob).is_ok_and(|view| view.dimensions() == 1);
        if is_flat && array_find_streaming(blob, |vref| vref == *target).is_some() {
            return Value::from_i64(1);
        }
    }
    let Some(elements) = array_leaves(arr) else {
        return Value::Null;
    };
    if !matches!(target, Value::Null) && elements.iter().any(|e| e == target) {
        return Value::from_i64(1);
    }
    let unknown = matches!(target, Value::Null) && !elements.is_empty()
        || elements.iter().any(|e| matches!(e, Value::Null));
    if unknown {
        Value::Null
    } else {
        Value::from_i64(0)
    }
}

pub(crate) fn exec_array_position(arr: &Value, target: &Value) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    if array_from_any(arr).is_some_and(|array| array.dimensions > 1) {
        return Err(LimboError::ArrayDimensionsUnsupported(
            "searching for elements in multidimensional arrays is not supported".to_string(),
        ));
    }
    Ok(position_in_one_dimension(arr, target))
}

fn position_in_one_dimension(arr: &Value, target: &Value) -> Value {
    if let Value::Blob(blob) = arr {
        return array_find_streaming(blob, |vref| vref == *target)
            .map(Value::from_i64)
            .unwrap_or(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Value::Null;
    };
    for (i, elem) in array.elements.iter().enumerate() {
        if elem == target {
            return Value::from_i64(i64::from(array.lower_bound) + i as i64);
        }
    }
    Value::Null
}

/// Stream through a record-format blob, calling `predicate` on each element.
/// Returns Some(subscript) for the first element where the predicate returns
/// true, or None if no match or on error.
fn array_find_streaming(
    blob: &[u8],
    predicate: impl Fn(crate::ValueRef<'_>) -> bool,
) -> Option<i64> {
    let view = ArrayView::parse(blob).ok()?;
    for (i, vref) in view.elements().enumerate() {
        let vref = vref.ok()?;
        if predicate(vref) {
            return Some(i64::from(view.lower_bound()) + i as i64);
        }
    }
    None
}

/// `array[start:end]`, or with a pair of bounds for each dimension that is sliced: `array[a:b][c:d]`.
/// A dimension the array does not have, or a range with no element, gives an empty array.
pub(crate) fn exec_array_slice(arr: &Value, bounds: &[(&Value, &Value)]) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    let Some(array) = array_from_any(arr) else {
        return Ok(Value::Null);
    };
    match slice_level(array, bounds)? {
        Some(sliced) => sliced.with_default_lower_bounds()?.encode(),
        None => encode_array(DEFAULT_LOWER_BOUND, Vec::<Value>::new()),
    }
}

fn slice_level(array: ArrayValue, bounds: &[(&Value, &Value)]) -> Result<Option<ArrayValue>> {
    let Some(((start, end), inner_bounds)) = bounds.split_first() else {
        return Ok(Some(array));
    };
    let lower_bound = i64::from(array.lower_bound);
    let start = match start {
        Value::Numeric(Numeric::Integer(subscript)) => subscript.saturating_sub(lower_bound),
        _ => 0,
    };
    let end = match end {
        Value::Numeric(Numeric::Integer(subscript)) => {
            subscript.saturating_sub(lower_bound).saturating_add(1)
        }
        _ => 0,
    };
    let end = end.clamp(0, array.elements.len() as i64) as usize;
    let start = (start.max(0) as usize).min(end);
    let kept = &array.elements[start..end];
    if kept.is_empty() || (!inner_bounds.is_empty() && array.dimensions < 2) {
        return Ok(None);
    }
    let mut elements = Vec::with_capacity(kept.len());
    for element in kept {
        match (inner_bounds.is_empty(), element) {
            (false, Value::Blob(blob)) => {
                let Some(inner) = slice_level(ArrayValue::decode(blob)?, inner_bounds)? else {
                    return Ok(None);
                };
                elements.push(inner.encode()?);
            }
            _ => elements.push(element.clone()),
        }
    }
    Ok(Some(ArrayValue {
        dimensions: array.dimensions,
        lower_bound: DEFAULT_LOWER_BOUND,
        elements,
    }))
}

/// Split a string into an array using a delimiter.
/// string_to_array(text, delimiter [, null_string])
/// If text is NULL, returns NULL.
/// If delimiter is NULL, splits into individual characters (PostgreSQL behavior).
/// If null_string is provided, any element matching it becomes NULL.
pub(crate) fn exec_string_to_array(
    text: &Value,
    delimiter: &Value,
    null_str: Option<&Value>,
) -> Result<Value> {
    let text_str = match text {
        Value::Text(t) => t.as_str().to_string(),
        Value::Null => return Ok(Value::Null),
        other => other.to_string(),
    };

    let null_match: Option<String> = match null_str {
        Some(Value::Text(t)) => Some(t.as_str().to_string()),
        Some(Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };

    // NULL delimiter: split into individual characters (PostgreSQL behavior)
    if matches!(delimiter, Value::Null) {
        let values: Vec<Value> = text_str
            .chars()
            .map(|c| {
                let s = c.to_string();
                if let Some(ref nm) = null_match {
                    if s == *nm {
                        return Value::Null;
                    }
                }
                Value::build_text(s)
            })
            .collect();
        return encode_array(DEFAULT_LOWER_BOUND, &values);
    }

    let delim_str = match delimiter {
        Value::Text(d) => d.as_str().to_string(),
        other => other.to_string(),
    };

    let parts: Vec<&str> = if delim_str.is_empty() {
        // Empty delimiter: return single-element array with the whole string
        vec![&text_str]
    } else {
        text_str.split(&delim_str).collect()
    };

    let values: Vec<Value> = parts
        .into_iter()
        .map(|p| {
            if let Some(ref nm) = null_match {
                if p == nm.as_str() {
                    return Value::Null;
                }
            }
            Value::build_text(p.to_string())
        })
        .collect();

    encode_array(DEFAULT_LOWER_BOUND, &values)
}

/// Join array elements into a string with a delimiter.
/// array_to_string(array, delimiter [, null_string])
/// NULL elements are omitted unless null_string is provided.
pub(crate) fn exec_array_to_string(
    arr: &Value,
    delimiter: &Value,
    null_str: Option<&Value>,
) -> Value {
    if matches!(arr, Value::Null) {
        return Value::Null;
    }

    let delim = match delimiter {
        Value::Text(t) => t.as_str().to_string(),
        Value::Null => return Value::Null,
        other => other.to_string(),
    };

    let null_replacement: Option<String> = match null_str {
        Some(Value::Text(t)) => Some(t.as_str().to_string()),
        Some(Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };

    // Fast path: stream from blob without materializing Vec<Value>
    if let Value::Blob(blob) = arr {
        if let Ok(view) = ArrayView::parse(blob) {
            let mut result = String::new();
            let mut first = true;
            for vref in view.elements() {
                let Ok(vref) = vref else {
                    return Value::Null;
                };
                let part = match &vref {
                    crate::ValueRef::Null => {
                        if let Some(ref replacement) = null_replacement {
                            replacement.clone()
                        } else {
                            continue;
                        }
                    }
                    crate::ValueRef::Text(t) => t.as_str().to_string(),
                    other => format!("{other}"),
                };
                if !first {
                    result.push_str(&delim);
                }
                result.push_str(&part);
                first = false;
            }
            return Value::build_text(result);
        }
    }

    let Some(elements) = array_values_from_any(arr) else {
        return Value::Null;
    };

    let mut result = String::new();
    let mut first = true;
    for elem in &elements {
        let part = match elem {
            Value::Null => {
                if let Some(ref replacement) = null_replacement {
                    replacement.clone()
                } else {
                    continue;
                }
            }
            Value::Text(t) => t.as_str().to_string(),
            other => other.to_string(),
        };
        if !first {
            result.push_str(&delim);
        }
        result.push_str(&part);
        first = false;
    }

    Value::build_text(result)
}

/// Check if two arrays have any elements in common.
/// Returns 1 if they share at least one element, 0 otherwise.
/// NULL if either input is not a valid array.
pub(crate) fn exec_array_overlap(a: &Value, b: &Value) -> Value {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Value::Null;
    }
    let Some(elems_a) = array_leaves(a) else {
        return Value::Null;
    };
    let Some(elems_b) = array_leaves(b) else {
        return Value::Null;
    };
    // O(n log n + m log n) via BTreeSet instead of O(n*m)
    let set: BTreeSet<&Value> = elems_a
        .iter()
        .filter(|e| !matches!(e, Value::Null))
        .collect();
    let found = elems_b.iter().any(|eb| set.contains(eb));
    Value::from_i64(found as i64)
}

/// Check if array `a` contains all elements of array `b` (@> operator).
/// Returns 1 if every element in `b` appears in `a`, 0 otherwise.
/// NULL if either input is not a valid array.
pub(crate) fn exec_array_contains_all(a: &Value, b: &Value) -> Value {
    match array_contains_all(a, b) {
        Some(all_found) => Value::from_i64(all_found as i64),
        None => Value::Null,
    }
}

/// Whether array `a` contains every element of array `b`, as `a @> b` compares
/// two arrays. None when either value is NULL or not an array.
pub fn array_contains_all(a: &Value, b: &Value) -> Option<bool> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return None;
    }
    let elems_a = array_leaves(a)?;
    let elems_b = array_leaves(b)?;
    // O(n log n + m log n) via BTreeSet instead of O(n*m)
    let set: BTreeSet<&Value> = elems_a
        .iter()
        .filter(|e| !matches!(e, Value::Null))
        .collect();
    Some(elems_b.iter().all(|eb| set.contains(eb)))
}

/// The array that array_agg gives for arrays: one more dimension than they have, the arrays as its
/// elements. As in PostgreSQL, a NULL input and an empty array are refused, and all inputs must have
/// the same dimensions, lengths and lower bounds.
pub(crate) fn aggregate_arrays(inputs: &[Value]) -> Result<Value> {
    let mut shape: Option<(u32, Vec<(i32, usize)>)> = None;
    let mut elements = Vec::with_capacity(inputs.len());
    for input in inputs {
        if matches!(input, Value::Null) {
            return Err(LimboError::ArrayNullInput);
        }
        let Some(array) = array_from_any(input) else {
            return Err(LimboError::ArrayShape(
                "cannot accumulate a value that is not an array".to_string(),
            ));
        };
        if array.elements.is_empty() {
            return Err(LimboError::ArrayShape(
                "cannot accumulate empty arrays".to_string(),
            ));
        }
        let this = (array.dimensions, array.shape()?);
        match &shape {
            None => {
                if this.0 + 1 > MAX_DIMENSIONS {
                    return Err(LimboError::ArrayTooManyDimensions {
                        dimensions: this.0 + 1,
                        maximum: MAX_DIMENSIONS,
                    });
                }
                shape = Some(this);
            }
            Some(first) if *first != this => {
                return Err(LimboError::ArrayShape(
                    "cannot accumulate arrays of different dimensionality".to_string(),
                ));
            }
            Some(_) => {}
        }
        elements.push(array.encode()?);
    }
    let dimensions = shape.map_or(1, |(dimensions, _)| dimensions) + 1;
    encode_array_of(dimensions, DEFAULT_LOWER_BOUND, &elements)
}

/// Collect values from contiguous registers into a record-format array blob.
pub(crate) fn make_array_from_registers(
    registers: &[super::Register],
    start_reg: usize,
    count: usize,
    elements_are_arrays: bool,
) -> Result<Value> {
    let elements: Vec<&Value> = registers[start_reg..start_reg + count]
        .iter()
        .map(|register| register.get_value())
        .collect();
    if !elements_are_arrays {
        return encode_array(DEFAULT_LOWER_BOUND, elements);
    }
    let mismatch = || {
        LimboError::ArrayShape(
            "multidimensional arrays must have array expressions with matching dimensions"
                .to_string(),
        )
    };
    let mut inner = Vec::with_capacity(elements.len());
    for element in &elements {
        match element {
            Value::Blob(blob) => inner.push(ArrayValue::decode(blob)?),
            Value::Null => inner.push(ArrayValue::new(Vec::new())),
            _ => return Err(mismatch()),
        }
    }
    if inner.iter().all(|array| array.elements.is_empty()) {
        return encode_array(DEFAULT_LOWER_BOUND, Vec::<Value>::new());
    }
    let dimensions = inner
        .iter()
        .find(|array| !array.elements.is_empty())
        .map_or(1, |array| array.dimensions)
        + 1;
    if dimensions > MAX_DIMENSIONS {
        return Err(LimboError::ArrayTooManyDimensions {
            dimensions,
            maximum: MAX_DIMENSIONS,
        });
    }
    let first = inner[0].shape()?;
    for array in &inner {
        if array.dimensions != inner[0].dimensions || array.shape()? != first {
            return Err(mismatch());
        }
    }
    encode_array_of(dimensions, DEFAULT_LOWER_BOUND, elements)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_arrays_adds_a_dimension() {
        let result = aggregate_arrays(&[
            ints(DEFAULT_LOWER_BOUND, &[1, 2]),
            ints(DEFAULT_LOWER_BOUND, &[3, 4]),
        ])
        .unwrap();
        let array = array_from_any(&result).unwrap();
        assert_eq!(array.dimensions, 2);
        assert_eq!(array.shape().unwrap(), vec![(1, 2), (1, 2)]);
    }

    #[test]
    fn aggregate_arrays_refuses_a_null_input() {
        assert!(matches!(
            aggregate_arrays(&[ints(DEFAULT_LOWER_BOUND, &[1]), Value::Null]),
            Err(LimboError::ArrayNullInput)
        ));
    }

    #[test]
    fn aggregate_arrays_refuses_different_lengths() {
        assert!(matches!(
            aggregate_arrays(&[
                ints(DEFAULT_LOWER_BOUND, &[1, 2]),
                ints(DEFAULT_LOWER_BOUND, &[3])
            ]),
            Err(LimboError::ArrayShape(_))
        ));
    }

    #[test]
    fn aggregate_arrays_refuses_a_seventh_dimension_before_comparing_shapes() {
        let six = aggregate_arrays(&[ints(DEFAULT_LOWER_BOUND, &[1])]).unwrap();
        let mut value = six;
        for _ in 0..4 {
            value = aggregate_arrays(&[value]).unwrap();
        }
        assert!(matches!(
            aggregate_arrays(&[value, ints(DEFAULT_LOWER_BOUND, &[1])]),
            Err(LimboError::ArrayTooManyDimensions { .. })
        ));
    }

    #[test]
    fn test_compute_array_length_null_returns_none() {
        assert_eq!(compute_array_length(&Value::Null), None);
    }

    #[test]
    fn test_compute_array_length_valid_array() {
        let blob = encode_array(
            DEFAULT_LOWER_BOUND,
            &[Value::from_i64(1), Value::from_i64(2)],
        )
        .unwrap();
        assert_eq!(compute_array_length(&blob), Some(2));
    }

    #[test]
    fn test_compute_array_length_non_blob_returns_none() {
        assert_eq!(compute_array_length(&Value::from_i64(42)), None,);
    }

    #[test]
    fn test_array_remove_all_occurrences() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(1),
                Value::from_i64(2),
                Value::from_i64(3),
                Value::from_i64(2),
                Value::from_i64(1),
            ],
        )
        .unwrap();
        let result = exec_array_remove(&arr, &Value::from_i64(2)).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 3);
        assert_eq!(elements[0], Value::from_i64(1));
        assert_eq!(elements[1], Value::from_i64(3));
        assert_eq!(elements[2], Value::from_i64(1));
    }

    #[test]
    fn test_array_contains_null_array_returns_null() {
        assert_eq!(
            exec_array_contains(&Value::Null, &Value::from_i64(1)),
            Value::Null,
        );
    }

    #[test]
    fn test_array_position_null_array_returns_null() {
        assert_eq!(
            exec_array_position(&Value::Null, &Value::from_i64(1)).unwrap(),
            Value::Null,
        );
    }

    #[test]
    fn test_compute_array_length_invalid_blob_returns_none() {
        // A random blob that is not a valid record should return None
        let invalid = Value::from_slice(&[0xFF, 0xFE, 0xFD]).expect(crate::alloc::ALLOC_ERR_MSG);
        assert_eq!(compute_array_length(&invalid), None);
    }

    #[test]
    fn test_string_to_array_null_delimiter_splits_chars() {
        let result = exec_string_to_array(&Value::build_text("hello"), &Value::Null, None).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob, got {result:?}");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 5);
        assert_eq!(elements[0], Value::build_text("h"));
        assert_eq!(elements[1], Value::build_text("e"));
        assert_eq!(elements[4], Value::build_text("o"));
    }

    #[test]
    fn test_exec_array_contains_streaming() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        assert_eq!(
            exec_array_contains(&arr, &Value::from_i64(20)),
            Value::from_i64(1)
        );
        assert_eq!(
            exec_array_contains(&arr, &Value::from_i64(99)),
            Value::from_i64(0)
        );
    }

    #[test]
    fn test_exec_array_position_streaming() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        // 1-based: element 20 is at position 2
        assert_eq!(
            exec_array_position(&arr, &Value::from_i64(20)).unwrap(),
            Value::from_i64(2)
        );
        assert_eq!(
            exec_array_position(&arr, &Value::from_i64(99)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_dc1_negative_index_preserves_array() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(10),
                Value::from_i64(20),
                Value::from_i64(30),
            ],
        )
        .unwrap();
        // array_find_streaming with impossible predicate should return None
        let Value::Blob(blob) = &arr else {
            panic!("Expected Blob");
        };
        assert!(array_find_streaming(blob, |_| false).is_none());
    }

    #[test]
    fn test_dc4_array_remove_null_returns_null() {
        assert_eq!(
            exec_array_remove(&Value::Null, &Value::from_i64(1)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_dc4_array_slice_null_returns_null() {
        assert_eq!(
            exec_array_slice(&Value::Null, &[(&Value::from_i64(0), &Value::from_i64(2))]).unwrap(),
            Value::Null,
        );
    }

    #[test]
    fn test_dc4_array_cat_null_returns_null() {
        assert_eq!(
            exec_array_cat(&Value::Null, &Value::Null).unwrap(),
            Value::Null
        );
        assert_eq!(
            exec_array_cat(&Value::Null, &Value::from_i64(1)).unwrap(),
            Value::Null,
        );
    }

    fn ints(lower_bound: i32, values: &[i64]) -> Value {
        encode_array(
            lower_bound,
            values
                .iter()
                .map(|v| Value::from_i64(*v))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    #[test]
    fn slice_counts_from_the_lower_bound() {
        let array = ints(0, &[10, 20, 30]);
        for (start, end, expected) in [
            (0, 1, vec![10, 20]),
            (1, 2, vec![20, 30]),
            (0, 5, vec![10, 20, 30]),
            (-4, 1, vec![10, 20]),
            (2, 2, vec![30]),
            (3, 4, vec![]),
            (1, 0, vec![]),
        ] {
            let slice =
                exec_array_slice(&array, &[(&Value::from_i64(start), &Value::from_i64(end))])
                    .unwrap();
            assert_eq!(slice, ints(1, &expected), "[{start}:{end}]");
        }
    }

    #[test]
    fn position_is_a_subscript() {
        let array = ints(0, &[10, 20, 30]);
        for (target, expected) in [(10, Some(0)), (20, Some(1)), (30, Some(2)), (99, None)] {
            let position = exec_array_position(&array, &Value::from_i64(target)).unwrap();
            assert_eq!(position, expected.map_or(Value::Null, Value::from_i64));
        }
    }

    #[test]
    fn position_in_a_text_array_with_a_lower_bound_is_a_subscript() {
        let array = Value::build_text("[5:6]={10,20}");
        assert_eq!(
            exec_array_position(&array, &Value::from_i64(20)).unwrap(),
            Value::from_i64(6)
        );
    }

    #[test]
    fn test_make_array_from_registers() {
        use super::super::Register;
        let registers = vec![
            Register::Value(Value::from_i64(1)),
            Register::Value(Value::build_text("two")),
            Register::Value(Value::from_i64(3)),
        ];
        let result = make_array_from_registers(&registers, 0, 3, false).unwrap();
        let Value::Blob(blob) = &result else {
            panic!("Expected Blob");
        };
        let elements = ArrayValue::decode(blob).unwrap().elements;
        assert_eq!(elements.len(), 3);
        assert_eq!(elements[0], Value::from_i64(1));
        assert_eq!(elements[1], Value::build_text("two"));
        assert_eq!(elements[2], Value::from_i64(3));
    }
}
