use crate::storage::sqlite3_ondisk::{read_varint, write_varint_to_vec};
use crate::types::{AsValueRef, ImmutableRecord, RecordBuf, Value, ValueIterator};
use crate::{LimboError, Result};

pub(crate) const DEFAULT_LOWER_BOUND: i32 = 1;

/// The most dimensions an array has, as in PostgreSQL.
pub(crate) const MAX_DIMENSIONS: u32 = crate::ast::MAX_ARRAY_VALUE_DIMENSIONS;

const FRAME_MARK: u64 = 1 << 63;
const FRAME_LEN: usize = 9;
const FRAME_DIMENSIONS_SHIFT: u32 = 32;
const FRAME_DIMENSIONS_MASK: u64 = 0xff;

/// An array: the number of its dimensions, the subscript of its first element, and its elements.
/// Each element of an array with more than one dimension is an array of one dimension less.
#[derive(Debug, Clone, PartialEq)]
pub struct ArrayValue {
    pub dimensions: u32,
    pub lower_bound: i32,
    pub elements: Vec<Value>,
}

impl ArrayValue {
    pub fn new(elements: Vec<Value>) -> Self {
        Self {
            dimensions: 1,
            lower_bound: DEFAULT_LOWER_BOUND,
            elements,
        }
    }

    pub fn decode(blob: &[u8]) -> Result<Self> {
        let view = ArrayView::parse(blob)?;
        let mut elements = Vec::with_capacity(view.elements().size_hint().0);
        for element in view.elements() {
            elements.push(element?.to_owned()?);
        }
        Ok(Self {
            dimensions: view.dimensions(),
            lower_bound: view.lower_bound(),
            elements,
        })
    }

    pub fn encode(&self) -> Result<Value> {
        encode_array_of(self.dimensions, self.lower_bound, &self.elements)
    }
}

/// The number of elements of the array `blob` that are not arrays: all the elements of an array of
/// one dimension, and those of its inner arrays otherwise.
pub fn leaf_count(blob: &[u8]) -> Result<usize> {
    let view = ArrayView::parse(blob)?;
    if view.dimensions() == 1 {
        return Ok(view.elements().count());
    }
    let mut count = 0;
    for element in view.elements() {
        count += leaf_count(inner_array(&element?)?)?;
    }
    Ok(count)
}

/// The leaf of the array `blob` at `index` (counted from 0, in the order the array is written), or
/// None past the last.
pub(super) fn leaf_at(blob: &[u8], mut index: usize) -> Result<Option<Value>> {
    let view = ArrayView::parse(blob)?;
    if view.dimensions() == 1 {
        let Some(element) = view.elements().nth(index) else {
            return Ok(None);
        };
        return Ok(Some(element?.to_owned()?));
    }
    for element in view.elements() {
        let inner = inner_array(&element?)?;
        let count = leaf_count(inner)?;
        if index < count {
            return leaf_at(inner, index);
        }
        index -= count;
    }
    Ok(None)
}

pub(crate) fn inner_array<'a>(element: &crate::ValueRef<'a>) -> Result<&'a [u8]> {
    match element {
        crate::ValueRef::Blob(blob) => Ok(blob),
        _ => Err(LimboError::Corrupt(
            "an element of an array of more than one dimension is not an array".into(),
        )),
    }
}

impl ArrayValue {
    /// This array with the lower bound 1 in every dimension.
    pub(super) fn with_default_lower_bounds(mut self) -> Result<ArrayValue> {
        self.lower_bound = DEFAULT_LOWER_BOUND;
        if self.dimensions > 1 {
            for element in &mut self.elements {
                if let Value::Blob(blob) = element {
                    *element = ArrayValue::decode(blob)?
                        .with_default_lower_bounds()?
                        .encode()?;
                }
            }
        }
        Ok(self)
    }

    /// The lower bound and the length of each dimension, outermost first. The inner dimensions are
    /// read from the first element, as all elements have the same shape.
    pub(crate) fn shape(&self) -> Result<Vec<(i32, usize)>> {
        let mut shape = vec![(self.lower_bound, self.elements.len())];
        if let (2.., Some(Value::Blob(first))) = (self.dimensions, self.elements.first()) {
            shape.extend(ArrayValue::decode(first)?.shape()?);
        }
        Ok(shape)
    }

    /// The elements that are not arrays, in the order the array is written.
    pub fn leaves(&self) -> Result<Vec<Value>> {
        let mut leaves = Vec::with_capacity(self.elements.len());
        for element in &self.elements {
            match (self.dimensions, element) {
                (2.., Value::Blob(blob)) => leaves.extend(ArrayValue::decode(blob)?.leaves()?),
                _ => leaves.push(element.clone()),
            }
        }
        Ok(leaves)
    }

    /// This array with its leaves replaced, in order, by `leaves`, which has as many.
    pub(super) fn with_leaves(
        &self,
        leaves: &mut impl Iterator<Item = Value>,
    ) -> Result<ArrayValue> {
        let mut elements = Vec::with_capacity(self.elements.len());
        for element in &self.elements {
            elements.push(match (self.dimensions, element) {
                (2.., Value::Blob(blob)) => {
                    ArrayValue::decode(blob)?.with_leaves(leaves)?.encode()?
                }
                _ => leaves.next().ok_or_else(|| {
                    LimboError::InternalError("an array was given too few leaves".into())
                })?,
            });
        }
        Ok(ArrayValue {
            dimensions: self.dimensions,
            lower_bound: self.lower_bound,
            elements,
        })
    }
}

/// Stores `elements` as an array of one dimension whose first element has subscript `lower_bound`.
pub(crate) fn encode_array<'a>(
    lower_bound: i32,
    elements: impl IntoIterator<Item = impl AsValueRef + 'a> + Clone,
) -> Result<Value> {
    encode_array_of(1, lower_bound, elements)
}

/// Stores `elements` as an array of `dimensions` dimensions whose first element has subscript
/// `lower_bound`.
pub(super) fn encode_array_of<'a>(
    dimensions: u32,
    lower_bound: i32,
    elements: impl IntoIterator<Item = impl AsValueRef + 'a> + Clone,
) -> Result<Value> {
    if dimensions == 0 || dimensions > MAX_DIMENSIONS {
        return Err(LimboError::InternalError(format!(
            "an array has between 1 and {MAX_DIMENSIONS} dimensions, not {dimensions}"
        )));
    }
    if dimensions > 1 {
        for element in elements.clone() {
            let inner = inner_array(&element.as_value_ref())?;
            if ArrayView::parse(inner)?.dimensions() != dimensions - 1 {
                return Err(LimboError::InternalError(format!(
                    "an element of an array of {dimensions} dimensions is not an array of {} dimensions",
                    dimensions - 1
                )));
            }
        }
    }
    let is_empty = elements.clone().into_iter().next().is_none();
    if lower_bound > DEFAULT_LOWER_BOUND && !is_empty {
        let length = elements.clone().into_iter().count() as i64;
        if i64::from(lower_bound) + length > i64::from(i32::MAX) {
            return Err(LimboError::ArrayBoundTooLarge {
                which: "lower",
                bound: i64::from(lower_bound),
            });
        }
    }
    let payload = ImmutableRecord::build(elements, RecordBuf::alloc())?.into_payload();
    if (lower_bound == DEFAULT_LOWER_BOUND && dimensions == 1) || is_empty {
        return Ok(Value::Blob(payload));
    }
    let mut framed = Vec::with_capacity(FRAME_LEN + payload.len());
    let frame = FRAME_MARK
        | (u64::from(dimensions - 1) << FRAME_DIMENSIONS_SHIFT)
        | u64::from(lower_bound as u32);
    write_varint_to_vec(frame, &mut framed);
    framed.extend_from_slice(&payload);
    Ok(Value::from_slice(&framed)?)
}

/// Fails when a record header size, a 64-bit number in the file, is larger than its record.
fn check_header_size(header_size: u64, record_len: usize) -> Result<()> {
    if header_size > record_len as u64 {
        return Err(LimboError::Corrupt(
            "array header is larger than the array".into(),
        ));
    }
    Ok(())
}

/// Whether `blob` has a frame, which a blob of one dimension with the default lower bound does not.
pub(super) fn is_framed(blob: &[u8]) -> bool {
    read_varint(blob).is_ok_and(|(first, _)| first >= FRAME_MARK)
}

/// A stored array, read in place.
#[derive(Clone)]
pub struct ArrayView<'a> {
    dimensions: u32,
    lower_bound: i32,
    elements: ValueIterator<'a>,
}

impl<'a> ArrayView<'a> {
    pub fn parse(blob: &'a [u8]) -> Result<Self> {
        let (first, first_len) = read_varint(blob)?;
        if first < FRAME_MARK {
            check_header_size(first, blob.len())?;
            return Ok(Self {
                dimensions: 1,
                lower_bound: DEFAULT_LOWER_BOUND,
                elements: ValueIterator::new(blob)?,
            });
        }
        let dimensions = ((first >> FRAME_DIMENSIONS_SHIFT) & FRAME_DIMENSIONS_MASK) as u32 + 1;
        let stray = first
            & !(FRAME_MARK
                | (FRAME_DIMENSIONS_MASK << FRAME_DIMENSIONS_SHIFT)
                | u64::from(u32::MAX));
        if first_len != FRAME_LEN || stray != 0 || dimensions > MAX_DIMENSIONS {
            return Err(LimboError::Corrupt("array has a bad frame".into()));
        }
        let record = &blob[FRAME_LEN..];
        check_header_size(read_varint(record)?.0, record.len())?;
        let elements = ValueIterator::new(record)?;
        let is_empty = elements.clone().next().is_none();
        let lower_bound = if is_empty {
            DEFAULT_LOWER_BOUND
        } else {
            first as u32 as i32
        };
        Ok(Self {
            dimensions: if is_empty { 1 } else { dimensions },
            lower_bound,
            elements,
        })
    }

    pub(crate) fn dimensions(&self) -> u32 {
        self.dimensions
    }

    pub fn lower_bound(&self) -> i32 {
        self.lower_bound
    }

    pub(crate) fn elements(&self) -> ValueIterator<'a> {
        self.elements.clone()
    }

    pub(super) fn position_of(&self, subscript: i64) -> Option<usize> {
        position_of(self.lower_bound, subscript)
    }
}

/// The index of the element with `subscript`, or None before the first element.
pub(super) fn position_of(lower_bound: i32, subscript: i64) -> Option<usize> {
    usize::try_from(subscript.checked_sub(i64::from(lower_bound))?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int_array(values: &[i64]) -> ArrayValue {
        ArrayValue::new(values.iter().map(|v| Value::from_i64(*v)).collect())
    }

    fn encoded(array: &ArrayValue) -> Vec<u8> {
        match array.encode().unwrap() {
            Value::Blob(blob) => blob.to_vec(),
            other => panic!("expected a blob, got {other:?}"),
        }
    }

    fn bounded(lower_bound: i32, elements: Vec<Value>) -> ArrayValue {
        ArrayValue {
            dimensions: 1,
            lower_bound,
            elements,
        }
    }

    #[test]
    fn array_round_trips() {
        let array = int_array(&[1, 2, 3]);
        assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
    }

    #[test]
    fn empty_array_round_trips() {
        let array = int_array(&[]);
        assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
    }

    #[test]
    fn array_keeps_nulls_texts_and_nested_arrays() {
        let nested = bounded(0, vec![Value::from_i64(7)]).encode().unwrap();
        let array = ArrayValue::new(vec![
            Value::Null,
            Value::build_text("a b".to_string()),
            nested,
        ]);
        assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
    }

    #[test]
    fn array_with_the_default_lower_bound_is_a_plain_record() {
        let record =
            ImmutableRecord::from_values(&[Value::from_i64(1), Value::from_i64(2)], 2).unwrap();
        assert_eq!(encoded(&int_array(&[1, 2])), record.into_payload().to_vec());
    }

    #[test]
    fn plain_record_has_the_default_lower_bound() {
        let blob = encoded(&int_array(&[9]));
        assert_eq!(
            ArrayView::parse(&blob).unwrap().lower_bound(),
            DEFAULT_LOWER_BOUND
        );
    }

    #[test]
    fn array_round_trips_with_another_lower_bound() {
        for lower_bound in [0, -3, 2, i32::MIN, i32::MAX - 3] {
            let array = bounded(
                lower_bound,
                vec![Value::from_i64(10), Value::Null, Value::from_i64(30)],
            );
            assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
        }
    }

    #[test]
    fn long_array_round_trips_with_another_lower_bound() {
        let array = bounded(0, (0..20_000).map(Value::from_i64).collect());
        assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
    }

    #[test]
    fn array_with_another_lower_bound_has_a_frame_of_nine_bytes() {
        let plain = encoded(&int_array(&[1, 2]));
        let framed = encoded(&bounded(0, vec![Value::from_i64(1), Value::from_i64(2)]));
        assert_eq!(framed.len(), plain.len() + FRAME_LEN);
        assert_eq!(framed[FRAME_LEN..], plain[..]);
    }

    #[test]
    fn empty_array_has_the_default_lower_bound() {
        let decoded = ArrayValue::decode(&encoded(&bounded(5, vec![]))).unwrap();
        assert_eq!(decoded, int_array(&[]));
    }

    #[test]
    fn a_frame_around_no_elements_has_the_default_lower_bound() {
        let mut blob = Vec::new();
        write_varint_to_vec(FRAME_MARK | 5, &mut blob);
        blob.extend_from_slice(&encoded(&int_array(&[])));
        assert_eq!(
            ArrayView::parse(&blob).unwrap().lower_bound(),
            DEFAULT_LOWER_BOUND
        );
    }

    #[test]
    fn array_whose_upper_bound_does_not_fit_is_refused() {
        let ok = bounded(i32::MAX - 2, vec![Value::from_i64(1), Value::from_i64(2)]);
        assert!(ok.encode().is_ok());
        let too_long = bounded(i32::MAX - 2, vec![Value::from_i64(1); 3]);
        assert!(matches!(
            too_long.encode(),
            Err(LimboError::ArrayBoundTooLarge { .. })
        ));
    }

    #[test]
    fn plain_reader_fails_on_an_array_with_another_lower_bound() {
        let blob = encoded(&bounded(0, vec![Value::from_i64(1)]));
        assert!(matches!(
            ValueIterator::new(&blob),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn a_header_size_larger_than_the_array_is_corrupt() {
        let record = encoded(&int_array(&[1]));
        for header_size in [(1u64 << 32) | 3, (1u64 << 40) | 3, (1u64 << 62) | 3] {
            let mut plain = Vec::new();
            write_varint_to_vec(header_size, &mut plain);
            plain.extend_from_slice(&record);
            assert!(matches!(
                ArrayView::parse(&plain),
                Err(LimboError::Corrupt(_))
            ));

            let mut framed = Vec::new();
            write_varint_to_vec(FRAME_MARK | 5, &mut framed);
            framed.extend_from_slice(&plain);
            assert!(matches!(
                ArrayView::parse(&framed),
                Err(LimboError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn frame_with_stray_bits_is_corrupt() {
        let mut blob = Vec::new();
        write_varint_to_vec(FRAME_MARK | (1 << 40), &mut blob);
        blob.extend_from_slice(&encoded(&int_array(&[1])));
        assert!(matches!(
            ArrayView::parse(&blob),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn view_reads_elements_in_place() {
        let blob = encoded(&bounded(0, vec![Value::from_i64(4), Value::from_i64(5)]));
        let view = ArrayView::parse(&blob).unwrap();
        assert_eq!(view.lower_bound(), 0);
        assert_eq!(view.elements().count(), 2);
        assert_eq!(view.elements().count(), 2);
    }

    fn with_dimensions(dimensions: u32, lower_bound: i32, elements: Vec<Value>) -> ArrayValue {
        ArrayValue {
            dimensions,
            lower_bound,
            elements,
        }
    }

    fn nested(dimensions: u32, lower_bound: i32) -> ArrayValue {
        let elements = if dimensions == 1 {
            vec![Value::from_i64(1), Value::Null]
        } else {
            vec![nested(dimensions - 1, lower_bound).encode().unwrap()]
        };
        with_dimensions(dimensions, lower_bound, elements)
    }

    #[test]
    fn array_round_trips_with_its_dimensions() {
        for dimensions in 1..=MAX_DIMENSIONS {
            for lower_bound in [1, 0, -4] {
                let array = nested(dimensions, lower_bound);
                assert_eq!(ArrayValue::decode(&encoded(&array)).unwrap(), array);
            }
        }
    }

    #[test]
    fn array_of_more_than_one_dimension_has_a_frame_also_with_the_default_lower_bound() {
        let framed = encoded(&nested(2, DEFAULT_LOWER_BOUND));
        assert!(is_framed(&framed));
        assert_eq!(ArrayView::parse(&framed).unwrap().dimensions(), 2);
        assert!(!is_framed(&encoded(&nested(1, DEFAULT_LOWER_BOUND))));
    }

    #[test]
    fn array_of_more_than_one_dimension_refuses_an_element_that_is_not_an_array_of_one_less() {
        let integers = with_dimensions(2, 1, vec![Value::from_i64(1)]);
        assert!(matches!(integers.encode(), Err(LimboError::Corrupt(_))));
        let too_deep = with_dimensions(3, 1, vec![int_array(&[1]).encode().unwrap()]);
        assert!(matches!(
            too_deep.encode(),
            Err(LimboError::InternalError(_))
        ));
    }

    #[test]
    fn plain_record_has_one_dimension() {
        let blob = encoded(&int_array(&[9]));
        assert_eq!(ArrayView::parse(&blob).unwrap().dimensions(), 1);
    }

    #[test]
    fn empty_array_has_one_dimension() {
        let decoded = ArrayValue::decode(&encoded(&with_dimensions(3, 5, vec![]))).unwrap();
        assert_eq!(decoded, int_array(&[]));
    }

    #[test]
    fn array_with_too_many_dimensions_is_refused() {
        let array = with_dimensions(MAX_DIMENSIONS + 1, 1, vec![Value::from_i64(1)]);
        assert!(matches!(array.encode(), Err(LimboError::InternalError(_))));
        let none = with_dimensions(0, 1, vec![Value::from_i64(1)]);
        assert!(matches!(none.encode(), Err(LimboError::InternalError(_))));
    }

    #[test]
    fn frame_with_too_many_dimensions_is_corrupt() {
        let mut blob = Vec::new();
        write_varint_to_vec(
            FRAME_MARK | (u64::from(MAX_DIMENSIONS) << FRAME_DIMENSIONS_SHIFT) | 1,
            &mut blob,
        );
        blob.extend_from_slice(&encoded(&int_array(&[1])));
        assert!(matches!(
            ArrayView::parse(&blob),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn decoding_a_blob_that_is_not_an_array_fails() {
        assert!(ArrayValue::decode(&[]).is_err());
    }
}
