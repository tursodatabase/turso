//! The bytes of the stored form of an array. The documentation of
//! [crate::functions::arrayfuncs] describes the layout.

use turso_core::{Numeric, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayutils::{array_get_n_items, MAXDIM, MAX_ALLOC_SIZE};
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_PROGRAM_LIMIT_EXCEEDED};

/// The forms in which the elements of an array are stored: the values of
/// byte 0 of the stored form.
mod forms {
    /// No element is stored: the array is empty or all its elements are
    /// NULL.
    pub(super) const NONE: u8 = 0;
    pub(super) const INT8: u8 = 1;
    pub(super) const UINT8: u8 = 2;
    pub(super) const INT16: u8 = 3;
    pub(super) const UINT16: u8 = 4;
    pub(super) const INT32: u8 = 5;
    pub(super) const UINT32: u8 = 6;
    pub(super) const INT64: u8 = 7;
    pub(super) const FLOAT4: u8 = 8;
    pub(super) const FLOAT8: u8 = 9;
    pub(super) const TEXT: u8 = 10;
    pub(super) const BLOB: u8 = 11;
    /// Blobs that all have the same length.
    pub(super) const FIXED_BLOB: u8 = 12;
}

/// Each form of integers, with the smallest and the largest integer that it
/// holds. An array has the first form that holds all its integers.
const INTEGER_FORMS: [(u8, i64, i64); 7] = [
    (forms::INT8, i8::MIN as i64, i8::MAX as i64),
    (forms::UINT8, 0, u8::MAX as i64),
    (forms::INT16, i16::MIN as i64, i16::MAX as i64),
    (forms::UINT16, 0, u16::MAX as i64),
    (forms::INT32, i32::MIN as i64, i32::MAX as i64),
    (forms::UINT32, 0, u32::MAX as i64),
    (forms::INT64, i64::MIN, i64::MAX),
];

/// The bit of byte 1 that says that the array has a null bitmap.
const HAS_NULL_BITMAP: u8 = 0x80;

/// The bytes before the lengths of the dimensions.
const FIXED_HEADER: usize = 6;

/// One element of an array: a value in the stored form of its type, or
/// NULL. It borrows the bytes of a text or a blob from the array.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum ArrayElement<'a> {
    Null,
    Integer(i64),
    Float(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl<'a> ArrayElement<'a> {
    /// The element that holds `value`.
    pub(in crate::functions) fn of(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Numeric(Numeric::Integer(integer)) => Self::Integer(*integer),
            Value::Numeric(Numeric::Float(float)) => Self::Float(f64::from(*float)),
            Value::Text(text) => Self::Text(text.as_str()),
            Value::Blob(blob) => Self::Blob(blob),
        }
    }

    /// The element as a datum, or `Value::Null`.
    pub(crate) fn to_value(self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Integer(integer) => Value::from_i64(integer),
            Self::Float(float) => Value::from_f64(float),
            Self::Text(text) => datum::text(text),
            Self::Blob(blob) => datum::bytea(blob.to_vec()),
        }
    }

    pub(in crate::functions) fn is_null(self) -> bool {
        matches!(self, Self::Null)
    }

    /// The integer of an element whose type has the form of an integer.
    /// Panics on another element.
    pub(in crate::functions) fn integer(self) -> i64 {
        match self {
            Self::Integer(integer) => integer,
            other => panic!("{other:?} is not an integer datum"),
        }
    }

    /// The float of an element whose type has the form of a float. Panics
    /// on another element.
    pub(in crate::functions) fn float(self) -> f64 {
        match self {
            Self::Float(float) => float,
            other => panic!("{other:?} is not a float datum"),
        }
    }

    /// The text of an element whose type has the form of a text. Panics on
    /// another element.
    pub(in crate::functions) fn text(self) -> &'a str {
        match self {
            Self::Text(text) => text,
            other => panic!("{other:?} is not a text datum"),
        }
    }

    /// The bytes of a text or a blob. Panics on another element.
    fn bytes(self) -> &'a [u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            other => other.blob(),
        }
    }

    /// The bytes of an element whose type has the form of a blob. Panics on
    /// another element.
    pub(in crate::functions) fn blob(self) -> &'a [u8] {
        match self {
            Self::Blob(blob) => blob,
            other => panic!("{other:?} is not a blob datum"),
        }
    }
}

/// PostgreSQL's `ArrayType`: an array value, read in place from the bytes
/// of its stored form.
///
/// The elements have positions from 0 in the order of storage, in which the
/// last subscript varies fastest. [crate::functions::arrayutils::array_get_offset]
/// gives the position of the element with given subscripts.
#[derive(Clone, Copy)]
pub(crate) struct ArrayType<'a> {
    bytes: &'a [u8],
    form: u8,
    elemtype: Oid,
    ndim: usize,
    dims: [i32; MAXDIM],
    lbound: [i32; MAXDIM],
    nitems: usize,
    /// The number of elements that are not NULL. Only these have a slot.
    slots: usize,
    /// One bit for each element, set when the element is not NULL. None
    /// when the array has no null bitmap.
    bitmap: Option<&'a [u8]>,
    /// The bytes after the null bitmap.
    data: &'a [u8],
}

impl<'a> ArrayType<'a> {
    /// `DatumGetArrayTypeP`: the array of a datum of an array type. Panics
    /// on a datum of another form.
    pub(crate) fn from_datum(datum: &'a Value) -> Self {
        match datum {
            Value::Blob(blob) => Self::from_bytes(blob),
            other => panic!("{other:?} is not an array datum"),
        }
    }

    /// The array with the stored form `bytes`. Panics on other bytes.
    pub(in crate::functions) fn from_bytes(bytes: &'a [u8]) -> Self {
        assert!(bytes.len() >= FIXED_HEADER, "not an array datum");
        let form = bytes[0];
        let ndim = usize::from(bytes[1] & !HAS_NULL_BITMAP);
        let hasnull = bytes[1] & HAS_NULL_BITMAP != 0;
        assert!(ndim <= MAXDIM, "not an array datum");
        let elemtype = datum::read_u32(bytes, 2);
        let header = FIXED_HEADER + 8 * ndim;
        assert!(bytes.len() >= header, "not an array datum");
        let mut dims = [0; MAXDIM];
        let mut lbound = [0; MAXDIM];
        for i in 0..ndim {
            dims[i] = datum::read_i32(bytes, FIXED_HEADER + 4 * i);
            lbound[i] = datum::read_i32(bytes, FIXED_HEADER + 4 * (ndim + i));
        }
        let nitems = array_get_n_items(&dims[..ndim]).expect("the size of a stored array") as usize;
        let (bitmap, data) = if hasnull {
            let (bitmap, data) = bytes[header..].split_at(nitems.div_ceil(8));
            (Some(bitmap), data)
        } else {
            (None, &bytes[header..])
        };
        let slots = bitmap.map_or(nitems, |bitmap| count_ones(bitmap, 0, nitems));
        let expected = match form {
            forms::NONE => {
                assert!(slots == 0, "not an array datum");
                0
            }
            forms::TEXT | forms::BLOB => {
                assert!(slots > 0 && data.len() >= 4 * slots, "not an array datum");
                4 * slots + datum::read_u32(data, 4 * (slots - 1)) as usize
            }
            forms::FIXED_BLOB => {
                assert!(data.len() >= 4, "not an array datum");
                4 + slots * datum::read_u32(data, 0) as usize
            }
            _ => slots * number_size(form),
        };
        assert!(data.len() == expected, "not an array datum");
        Self {
            bytes,
            form,
            elemtype,
            ndim,
            dims,
            lbound,
            nitems,
            slots,
            bitmap,
            data,
        }
    }

    /// The bytes of the stored form.
    pub(super) fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// The array as a datum.
    pub(super) fn to_datum(self) -> Value {
        datum::bytea(self.bytes.to_vec())
    }

    /// `ARR_ELEMTYPE`: the pg_type oid of the elements.
    pub(crate) fn elemtype(&self) -> Oid {
        self.elemtype
    }

    /// `ARR_NDIM`: the number of dimensions, 0 for an empty array.
    pub(crate) fn ndim(&self) -> usize {
        self.ndim
    }

    /// `ARR_DIMS`: the length of each dimension.
    pub(crate) fn dims(&self) -> &[i32] {
        &self.dims[..self.ndim]
    }

    /// `ARR_LBOUND`: the lower bound of each dimension.
    pub(crate) fn lbound(&self) -> &[i32] {
        &self.lbound[..self.ndim]
    }

    /// `ARR_HASNULL`: whether the array has a null bitmap. An array with a
    /// null bitmap can have no NULL element: see [ArrayType::contains_nulls].
    pub(in crate::functions) fn hasnull(&self) -> bool {
        self.bitmap.is_some()
    }

    /// `ArrayGetNItems(ARR_NDIM(a), ARR_DIMS(a))`: the number of elements.
    pub(crate) fn nitems(&self) -> usize {
        self.nitems
    }

    /// `array_contains_nulls`: whether an element is NULL.
    pub(in crate::functions) fn contains_nulls(&self) -> bool {
        (0..self.nitems).any(|i| self.is_null(i))
    }

    /// Whether the element at the position `i` is NULL.
    #[inline(always)]
    pub(in crate::functions) fn is_null(&self, i: usize) -> bool {
        assert!(i < self.nitems);
        match self.bitmap {
            Some(bitmap) => bitmap[i / 8] & (1 << (i % 8)) == 0,
            None => false,
        }
    }

    /// The element at the position `i`. In an array with a null bitmap this
    /// counts the bits before `i`, so code that reads many elements uses
    /// [ArrayType::iter].
    pub(in crate::functions) fn get(&self, i: usize) -> ArrayElement<'a> {
        self.iter().nth(i).expect("a position in the array")
    }

    /// The elements in the order of storage.
    pub(in crate::functions) fn iter(&self) -> ArrayIterator<'a> {
        ArrayIterator {
            array: *self,
            next: 0,
            slot: 0,
        }
    }

    /// The element in the slot `slot`.
    #[inline(always)]
    fn slot(&self, slot: usize) -> ArrayElement<'a> {
        let data = self.data;
        match self.form {
            forms::INT8 => ArrayElement::Integer(i64::from(data[slot] as i8)),
            forms::UINT8 => ArrayElement::Integer(i64::from(data[slot])),
            forms::INT16 => ArrayElement::Integer(i64::from(read_u16(data, 2 * slot) as i16)),
            forms::UINT16 => ArrayElement::Integer(i64::from(read_u16(data, 2 * slot))),
            forms::INT32 => ArrayElement::Integer(i64::from(datum::read_i32(data, 4 * slot))),
            forms::UINT32 => ArrayElement::Integer(i64::from(datum::read_u32(data, 4 * slot))),
            forms::INT64 => ArrayElement::Integer(read_i64(data, 8 * slot)),
            forms::FLOAT4 => {
                ArrayElement::Float(f64::from(f32::from_bits(datum::read_u32(data, 4 * slot))))
            }
            forms::FLOAT8 => ArrayElement::Float(f64::from_bits(read_i64(data, 8 * slot) as u64)),
            forms::TEXT => ArrayElement::Text(as_text(self.variable(slot))),
            forms::BLOB => ArrayElement::Blob(self.variable(slot)),
            forms::FIXED_BLOB => {
                let length = datum::read_u32(data, 0) as usize;
                let start = 4 + length * slot;
                ArrayElement::Blob(&data[start..start + length])
            }
            other => panic!("an element that is not NULL in the form {other}"),
        }
    }

    /// The bytes in the slot `slot` of an array whose elements have a
    /// variable length.
    fn variable(&self, slot: usize) -> &'a [u8] {
        let payload = &self.data[4 * self.slots..];
        let start = match slot {
            0 => 0,
            _ => datum::read_u32(self.data, 4 * (slot - 1)) as usize,
        };
        let end = datum::read_u32(self.data, 4 * slot) as usize;
        &payload[start..end]
    }

    /// The array with `lb` as the lower bound of its first dimension: C's
    /// `ARR_LBOUND(array)[0] = lb`. Nothing checks the new bound, as in C.
    pub(in crate::functions) fn with_first_lbound(&self, lb: i32) -> Value {
        assert!(self.ndim > 0);
        let mut bytes = self.bytes.to_vec();
        let at = FIXED_HEADER + 4 * self.ndim;
        bytes[at..at + 4].copy_from_slice(&lb.to_le_bytes());
        datum::bytea(bytes)
    }
}

/// PostgreSQL's `ArrayIterator` for single elements: a place in an array.
/// `nth` goes to a later element without a read of the elements before it.
///
/// The functions that read one element are `inline(always)`. Without it, the
/// compiler for Linux makes a call for each element in [encode], and
/// `array || element` on an array of numbers takes 1.8 times as long.
#[derive(Clone)]
pub(in crate::functions) struct ArrayIterator<'a> {
    array: ArrayType<'a>,
    /// The position of the next element.
    next: usize,
    /// The number of elements before `next` that are not NULL.
    slot: usize,
}

impl<'a> Iterator for ArrayIterator<'a> {
    type Item = ArrayElement<'a>;

    #[inline(always)]
    fn next(&mut self) -> Option<ArrayElement<'a>> {
        if self.next == self.array.nitems {
            return None;
        }
        self.next += 1;
        if self.array.is_null(self.next - 1) {
            return Some(ArrayElement::Null);
        }
        self.slot += 1;
        Some(self.array.slot(self.slot - 1))
    }

    #[inline(always)]
    fn nth(&mut self, n: usize) -> Option<ArrayElement<'a>> {
        let position = self.next.saturating_add(n).min(self.array.nitems);
        self.slot += match self.array.bitmap {
            Some(bitmap) => count_ones(bitmap, self.next, position),
            None => position - self.next,
        };
        self.next = position;
        self.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let left = self.array.nitems - self.next;
        (left, Some(left))
    }
}

impl ExactSizeIterator for ArrayIterator<'_> {}

/// Makes the stored form of an array with the element type `elemtype`, the
/// lengths `dims` and the lower bounds `lbs`, from its elements in the
/// order of storage. The array has a null bitmap when `bitmap` is true or
/// an element is NULL.
///
/// The caller has checked the dimensions: `elems` gives as many elements as
/// [array_get_n_items] says.
pub(crate) fn encode<'e, I>(
    elemtype: Oid,
    dims: &[i32],
    lbs: &[i32],
    bitmap: bool,
    elems: I,
) -> Result<Value>
where
    I: Iterator<Item = ArrayElement<'e>> + Clone,
{
    let ndim = dims.len();
    assert!(ndim <= MAXDIM && lbs.len() == ndim);
    let nitems = array_get_n_items(dims)? as usize;

    // The first pass finds the form and the size. This and the passes for
    // numbers use `for_each`, which is faster than a loop for an iterator
    // that is a chain of others, such as the elements of `array || element`.
    let mut count = 0;
    let mut slots = 0;
    let mut first = ArrayElement::Null;
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    let mut all_float4 = true;
    let mut one_length = true;
    let mut variable_bytes = 0usize;
    elems.clone().for_each(|element| {
        count += 1;
        if element.is_null() {
            return;
        }
        slots += 1;
        if first.is_null() {
            first = element;
        }
        match (first, element) {
            (ArrayElement::Integer(_), ArrayElement::Integer(integer)) => {
                min = min.min(integer);
                max = max.max(integer);
            }
            (ArrayElement::Float(_), ArrayElement::Float(float)) => {
                all_float4 &= f64::from(float as f32).to_bits() == float.to_bits();
            }
            (ArrayElement::Text(_), ArrayElement::Text(text)) => variable_bytes += text.len(),
            (ArrayElement::Blob(first), ArrayElement::Blob(blob)) => {
                one_length &= first.len() == blob.len();
                variable_bytes += blob.len();
            }
            _ => panic!("{first:?} and {element:?} are not values of one type"),
        }
    });
    assert!(count == nitems, "{count} elements for {nitems} positions");
    let form = match first {
        ArrayElement::Null => forms::NONE,
        ArrayElement::Integer(_) => {
            INTEGER_FORMS
                .into_iter()
                .find(|(_, low, high)| *low <= min && max <= *high)
                .expect("INT64 holds each integer")
                .0
        }
        ArrayElement::Float(_) if all_float4 => forms::FLOAT4,
        ArrayElement::Float(_) => forms::FLOAT8,
        ArrayElement::Text(_) => forms::TEXT,
        ArrayElement::Blob(_) if one_length => forms::FIXED_BLOB,
        ArrayElement::Blob(_) => forms::BLOB,
    };
    let bitmap = bitmap || slots < nitems;
    let data_size = match form {
        forms::NONE => 0,
        forms::TEXT | forms::BLOB => 4 * slots + variable_bytes,
        forms::FIXED_BLOB => 4 + variable_bytes,
        _ => slots * number_size(form),
    };
    let bitmap_size = if bitmap { nitems.div_ceil(8) } else { 0 };
    let size = FIXED_HEADER + 8 * ndim + bitmap_size + data_size;
    if size > MAX_ALLOC_SIZE {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!("array size exceeds the maximum allowed ({MAX_ALLOC_SIZE})"),
        ));
    }

    let mut bytes = Vec::with_capacity(size);
    bytes.push(form);
    bytes.push(ndim as u8 | if bitmap { HAS_NULL_BITMAP } else { 0 });
    bytes.extend_from_slice(&elemtype.to_le_bytes());
    for dim in dims {
        bytes.extend_from_slice(&dim.to_le_bytes());
    }
    for lb in lbs {
        bytes.extend_from_slice(&lb.to_le_bytes());
    }
    if bitmap {
        let start = bytes.len();
        bytes.resize(start + bitmap_size, 0);
        for (i, element) in elems.clone().enumerate() {
            if !element.is_null() {
                bytes[start + i / 8] |= 1 << (i % 8);
            }
        }
    }
    let elems = elems.filter(|element| !element.is_null());
    match form {
        forms::NONE => {}
        forms::FLOAT4 => {
            elems.for_each(|element| {
                bytes.extend_from_slice(&(element.float() as f32).to_le_bytes());
            });
        }
        forms::FLOAT8 => {
            elems.for_each(|element| {
                bytes.extend_from_slice(&element.float().to_le_bytes());
            });
        }
        forms::TEXT | forms::BLOB => {
            // The end of each element, counted from the first byte after
            // this table, and then the elements. One pass writes both,
            // because each read of a text checks its UTF-8.
            let table = bytes.len();
            bytes.resize(table + 4 * slots, 0);
            let payload = bytes.len();
            for (slot, element) in elems.enumerate() {
                bytes.extend_from_slice(element.bytes());
                let end = u32::try_from(bytes.len() - payload).expect("at most MaxAllocSize");
                let at = table + 4 * slot;
                bytes[at..at + 4].copy_from_slice(&end.to_le_bytes());
            }
        }
        forms::FIXED_BLOB => {
            let length = u32::try_from(first.bytes().len()).expect("at most MaxAllocSize");
            bytes.extend_from_slice(&length.to_le_bytes());
            for element in elems {
                bytes.extend_from_slice(element.bytes());
            }
        }
        _ => {
            let size = number_size(form);
            elems.for_each(|element| {
                bytes.extend_from_slice(&element.integer().to_le_bytes()[..size]);
            });
        }
    }
    Ok(datum::bytea(bytes))
}

/// The bytes of a slot in a form of integers or floats.
fn number_size(form: u8) -> usize {
    match form {
        forms::INT8 | forms::UINT8 => 1,
        forms::INT16 | forms::UINT16 => 2,
        forms::INT32 | forms::UINT32 | forms::FLOAT4 => 4,
        forms::INT64 | forms::FLOAT8 => 8,
        other => panic!("{other} is not a form of numbers"),
    }
}

/// The number of bits that are set from the bit `from` to the bit before
/// `to` of a null bitmap.
fn count_ones(bitmap: &[u8], from: usize, to: usize) -> usize {
    if from == to {
        return 0;
    }
    let bytes = &bitmap[from / 8..to.div_ceil(8)];
    let words = bytes.chunks_exact(8);
    let rest = words.remainder().iter().map(|byte| byte.count_ones());
    let ones: u32 = words
        .map(|word| u64::from_le_bytes(word.try_into().expect("8 bytes")).count_ones())
        .chain(rest)
        .sum();
    // The bits of the first byte before `from`, and of the last byte from `to`.
    let before = bitmap[from / 8] & ((1 << (from % 8)) - 1);
    let after = match to % 8 {
        0 => 0,
        used => bitmap[to / 8] >> used,
    };
    (ones - before.count_ones() - after.count_ones()) as usize
}

fn read_u16(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(bytes[at..at + 2].try_into().expect("2 bytes"))
}

fn read_i64(bytes: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"))
}

fn as_text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("a text element is UTF-8")
}
