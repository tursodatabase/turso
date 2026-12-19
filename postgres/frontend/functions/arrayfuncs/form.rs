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
    /// Integers of 1, 2, 4 or 8 bytes: the form is the number of bytes.
    pub(super) const INT8: u8 = 1;
    pub(super) const INT16: u8 = 2;
    pub(super) const INT32: u8 = 4;
    pub(super) const INT64: u8 = 8;
    /// Floats of 8 bytes.
    pub(super) const FLOAT: u8 = 9;
    pub(super) const TEXT: u8 = 10;
    pub(super) const BLOB: u8 = 11;
    /// Each element starts with a byte that says which kind of value it is.
    pub(super) const MIXED: u8 = 12;
}

/// The first byte of an element of the mixed form.
mod tag {
    pub(super) const INTEGER: u8 = 1;
    pub(super) const FLOAT: u8 = 2;
    pub(super) const TEXT: u8 = 3;
    pub(super) const BLOB: u8 = 4;
}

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
    pub(in crate::functions) fn to_value(self) -> Value {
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
    /// One bit for each element, set when the element is not NULL. None
    /// when the array has no null bitmap.
    bitmap: Option<&'a [u8]>,
    /// The bytes after the null bitmap.
    data: &'a [u8],
}

impl<'a> ArrayType<'a> {
    /// `DatumGetArrayTypeP`: the array of a datum of an array type. Panics
    /// on a datum of another form.
    pub(in crate::functions) fn from_datum(datum: &'a Value) -> Self {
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
        let elemtype = u32::from_le_bytes(bytes[2..6].try_into().expect("4 bytes"));
        let header = FIXED_HEADER + 8 * ndim;
        assert!(bytes.len() >= header, "not an array datum");
        let mut dims = [0; MAXDIM];
        let mut lbound = [0; MAXDIM];
        for i in 0..ndim {
            dims[i] = read_i32(bytes, FIXED_HEADER + 4 * i);
            lbound[i] = read_i32(bytes, FIXED_HEADER + 4 * (ndim + i));
        }
        let nitems = array_get_n_items(&dims[..ndim]).expect("the size of a stored array") as usize;
        let (bitmap, data) = if hasnull {
            let (bitmap, data) = bytes[header..].split_at(nitems.div_ceil(8));
            (Some(bitmap), data)
        } else {
            (None, &bytes[header..])
        };
        let expected = match form {
            forms::NONE => 0,
            forms::INT8 | forms::INT16 | forms::INT32 | forms::INT64 => nitems * usize::from(form),
            forms::FLOAT => nitems * 8,
            forms::TEXT | forms::BLOB | forms::MIXED => {
                assert!(data.len() >= 4 * nitems, "not an array datum");
                let payload = match nitems {
                    0 => 0,
                    _ => read_u32(data, 4 * (nitems - 1)) as usize,
                };
                4 * nitems + payload
            }
            other => panic!("{other} is not the form of the elements of an array"),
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
    pub(in crate::functions) fn elemtype(&self) -> Oid {
        self.elemtype
    }

    /// `ARR_NDIM`: the number of dimensions, 0 for an empty array.
    pub(in crate::functions) fn ndim(&self) -> usize {
        self.ndim
    }

    /// `ARR_DIMS`: the length of each dimension.
    pub(in crate::functions) fn dims(&self) -> &[i32] {
        &self.dims[..self.ndim]
    }

    /// `ARR_LBOUND`: the lower bound of each dimension.
    pub(in crate::functions) fn lbound(&self) -> &[i32] {
        &self.lbound[..self.ndim]
    }

    /// `ARR_HASNULL`: whether the array has a null bitmap. An array with a
    /// null bitmap can have no NULL element: see [ArrayType::contains_nulls].
    pub(in crate::functions) fn hasnull(&self) -> bool {
        self.bitmap.is_some()
    }

    /// `ArrayGetNItems(ARR_NDIM(a), ARR_DIMS(a))`: the number of elements.
    pub(in crate::functions) fn nitems(&self) -> usize {
        self.nitems
    }

    /// `array_contains_nulls`: whether an element is NULL.
    pub(in crate::functions) fn contains_nulls(&self) -> bool {
        (0..self.nitems).any(|i| self.is_null(i))
    }

    /// Whether the element at the position `i` is NULL.
    pub(in crate::functions) fn is_null(&self, i: usize) -> bool {
        assert!(i < self.nitems);
        match self.bitmap {
            Some(bitmap) => bitmap[i / 8] & (1 << (i % 8)) == 0,
            None => false,
        }
    }

    /// The element at the position `i`. The time does not depend on the
    /// number of elements.
    pub(in crate::functions) fn get(&self, i: usize) -> ArrayElement<'a> {
        if self.is_null(i) {
            return ArrayElement::Null;
        }
        let data = self.data;
        match self.form {
            forms::INT8 => ArrayElement::Integer(i64::from(data[i] as i8)),
            forms::INT16 => {
                let bytes = data[2 * i..2 * i + 2].try_into().expect("2 bytes");
                ArrayElement::Integer(i64::from(i16::from_le_bytes(bytes)))
            }
            forms::INT32 => ArrayElement::Integer(i64::from(read_i32(data, 4 * i))),
            forms::INT64 => ArrayElement::Integer(read_i64(data, 8 * i)),
            forms::FLOAT => ArrayElement::Float(f64::from_bits(read_i64(data, 8 * i) as u64)),
            forms::TEXT => ArrayElement::Text(as_text(self.variable(i))),
            forms::BLOB => ArrayElement::Blob(self.variable(i)),
            forms::MIXED => {
                let (tag, bytes) = self
                    .variable(i)
                    .split_first()
                    .expect("an element has its tag");
                match *tag {
                    tag::INTEGER => ArrayElement::Integer(read_i64(bytes, 0)),
                    tag::FLOAT => ArrayElement::Float(f64::from_bits(read_i64(bytes, 0) as u64)),
                    tag::TEXT => ArrayElement::Text(as_text(bytes)),
                    tag::BLOB => ArrayElement::Blob(bytes),
                    other => panic!("{other} is not the tag of an element"),
                }
            }
            other => panic!("an element that is not NULL in the form {other}"),
        }
    }

    /// The bytes of the element at the position `i` of an array whose
    /// elements have a variable length.
    fn variable(&self, i: usize) -> &'a [u8] {
        let payload = &self.data[4 * self.nitems..];
        let start = match i {
            0 => 0,
            _ => read_u32(self.data, 4 * (i - 1)) as usize,
        };
        let end = read_u32(self.data, 4 * i) as usize;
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

    /// The elements in the order of storage.
    pub(in crate::functions) fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = ArrayElement<'a>> + Clone + 'a {
        let array = *self;
        (0..self.nitems).map(move |i| array.get(i))
    }
}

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

    // The first pass finds the form and the size.
    let mut count = 0;
    let mut nulls = false;
    let (mut integers, mut floats, mut texts, mut blobs) = (false, false, false, false);
    let (mut min, mut max) = (0i64, 0i64);
    let mut variable_bytes = 0usize;
    for element in elems.clone() {
        count += 1;
        match element {
            ArrayElement::Null => nulls = true,
            ArrayElement::Integer(integer) => {
                integers = true;
                min = min.min(integer);
                max = max.max(integer);
            }
            ArrayElement::Float(_) => floats = true,
            ArrayElement::Text(text) => {
                texts = true;
                variable_bytes += text.len();
            }
            ArrayElement::Blob(blob) => {
                blobs = true;
                variable_bytes += blob.len();
            }
        }
    }
    assert!(count == nitems, "{count} elements for {nitems} positions");
    let form = match (integers, floats, texts, blobs) {
        (false, false, false, false) => forms::NONE,
        (true, false, false, false) => {
            if i64::from(i8::MIN) <= min && max <= i64::from(i8::MAX) {
                forms::INT8
            } else if i64::from(i16::MIN) <= min && max <= i64::from(i16::MAX) {
                forms::INT16
            } else if i64::from(i32::MIN) <= min && max <= i64::from(i32::MAX) {
                forms::INT32
            } else {
                forms::INT64
            }
        }
        (false, true, false, false) => forms::FLOAT,
        (false, false, true, false) => forms::TEXT,
        (false, false, false, true) => forms::BLOB,
        _ => forms::MIXED,
    };
    let bitmap = bitmap || nulls;
    let data_size = match form {
        forms::NONE => 0,
        forms::INT8 | forms::INT16 | forms::INT32 | forms::INT64 => nitems * usize::from(form),
        forms::FLOAT => nitems * 8,
        forms::TEXT | forms::BLOB => 4 * nitems + variable_bytes,
        // A tag for each element, and 8 bytes for each number, which is not
        // in `variable_bytes`. This is an upper bound.
        _ => 4 * nitems + variable_bytes + 9 * nitems,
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
    match form {
        forms::NONE => {}
        forms::INT8 | forms::INT16 | forms::INT32 | forms::INT64 => {
            let width = usize::from(form);
            for element in elems {
                // A NULL element has a slot of zeros, so that the position
                // of an element does not depend on the elements before it.
                let integer = match element {
                    ArrayElement::Null => 0,
                    other => other.integer(),
                };
                bytes.extend_from_slice(&integer.to_le_bytes()[..width]);
            }
        }
        forms::FLOAT => {
            for element in elems {
                let bits = match element {
                    ArrayElement::Null => 0,
                    other => other.float().to_bits(),
                };
                bytes.extend_from_slice(&bits.to_le_bytes());
            }
        }
        _ => {
            // The end of each element, counted from the first byte after
            // this table, and then the elements.
            let table = bytes.len();
            bytes.resize(table + 4 * nitems, 0);
            let payload = bytes.len();
            for (i, element) in elems.enumerate() {
                match element {
                    ArrayElement::Null => {}
                    ArrayElement::Integer(integer) => {
                        bytes.push(tag::INTEGER);
                        bytes.extend_from_slice(&integer.to_le_bytes());
                    }
                    ArrayElement::Float(float) => {
                        bytes.push(tag::FLOAT);
                        bytes.extend_from_slice(&float.to_bits().to_le_bytes());
                    }
                    ArrayElement::Text(text) => {
                        if form == forms::MIXED {
                            bytes.push(tag::TEXT);
                        }
                        bytes.extend_from_slice(text.as_bytes());
                    }
                    ArrayElement::Blob(blob) => {
                        if form == forms::MIXED {
                            bytes.push(tag::BLOB);
                        }
                        bytes.extend_from_slice(blob);
                    }
                }
                let end = u32::try_from(bytes.len() - payload).expect("at most MaxAllocSize");
                bytes[table + 4 * i..table + 4 * i + 4].copy_from_slice(&end.to_le_bytes());
            }
        }
    }
    Ok(datum::bytea(bytes))
}

fn read_i32(bytes: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

fn read_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

fn read_i64(bytes: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"))
}

fn as_text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("a text element is UTF-8")
}
