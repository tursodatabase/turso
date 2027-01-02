//! Ports of `src/backend/utils/adt/arrayfuncs.c`: the array types, with the
//! functions of the types `int2vector` (`int.c`) and `oidvector` (`oid.c`,
//! `nbtcompare.c`, `hashfunc.c`), which are arrays. The functions of the two
//! vector types are in the submodule `vector`.
//!
//! # The stored form of an array
//!
//! An array is a blob. The integers in it are little-endian.
//!
//! ```text
//! byte 0        the form of the elements:
//!                 0            no element is stored: the array is empty,
//!                              or all its elements are NULL
//!                 1, 3, 5, 7   integers of 1, 2, 4 or 8 bytes, with a sign
//!                 2, 4, 6      integers of 1, 2 or 4 bytes, without a sign
//!                 8            floats of 4 bytes
//!                 9            floats of 8 bytes
//!                 10           texts
//!                 11           blobs
//!                 12           blobs that all have the same length
//! byte 1        the number of dimensions, 0 to 6, and the bit 0x80 when
//!               the array has a null bitmap
//! bytes 2..6    the pg_type oid of the elements
//! then          the length of each dimension (4 bytes each)
//! then          the lower bound of each dimension (4 bytes each)
//! then          the null bitmap, if any: one bit for each element, in
//!               bytes of 8 elements, lowest bit first. A set bit means
//!               that the element is not NULL.
//! then          the elements that are not NULL, in the order of storage
//!               (the last subscript varies fastest). A NULL has only its
//!               bit in the null bitmap.
//!                 forms 1 to 9     each element in the width of the form
//!                 forms 10 and 11  for each element the offset of its end
//!                                  (4 bytes), then the bytes of all the
//!                                  elements. Offsets count from the first
//!                                  byte after the offsets.
//!                 form 12          the length of each element (4 bytes),
//!                                  then the elements
//! ```
//!
//! An element is the value of its type in the stored form of that type: an
//! integer, a float, a text or a blob. The blob of an array says which, so
//! that code can read an array without the catalog. The values of one array
//! decide its form:
//! - Integers have the first form from 1 to 7 that holds all of them.
//! - Floats have the form 8 when that changes no bit of an element, which is
//!   so for each `float4`.
//! - Blobs have the form 12 when they all have the same length.
//!
//! [ArrayType] reads an array in place, and gives each element as an
//! [ArrayElement], which borrows the bytes of a text or a blob. In an array
//! with no null bitmap it finds each element in one step. With a null bitmap
//! it counts the bits before the element, 64 in one step, so code that reads
//! many elements uses [ArrayType::iter].
//!
//! # Why this is not PostgreSQL's `ArrayType`
//!
//! PostgreSQL stores `ndim`, `dataoffset` and `elemtype` (4 bytes each), the
//! dimensions, the null bitmap and then the elements. Each element has the
//! `typlen` and the `typalign` of its type: an integer has its full width, a
//! text has a varlena header of 4 bytes and alignment padding, and a NULL has
//! no bytes.
//!
//! The bytes of an array of 1000 elements, without the varlena header:
//!
//! | Array | Here | PostgreSQL |
//! |-------|------|------------|
//! | `int4[]`, each element 0 to 99 | 1014 | 4020 |
//! | `int8[]`, each element 0 to 99 | 1014 | 8020 |
//! | `text[]`, 5 bytes in each element | 9014 | 12020 |
//! | `float8[]`, values that a `float4` does not hold | 8014 | 8020 |
//! | `uuid[]` | 16018 | 16020 |
//! | `float4[]` | 4014 | 4020 |
//! | `int4[]`, large integers, 900 of the elements are NULL | 539 | 548 |
//! | `text[]`, 5 bytes in each element, 900 of the elements are NULL | 1039 | 1348 |
//!
//! The advantages:
//! - An array of small integers is up to 8 times smaller.
//! - `a[500]` of a `text[]`, or of an array with a NULL, does not read the
//!   elements before it. PostgreSQL walks over the 499 elements.
//! - Code reads an array without the pg_type row of its element type.
//!
//! The costs:
//! - The size of an element depends on the other elements: one large integer
//!   makes each integer of the array wide.
//! - A `name` of more than 60 bytes takes up to 3 bytes more in a `name[]`.
//!   PostgreSQL has 64 bytes for each `name`.
//!
//! # NULLs and limits
//!
//! The null bitmap is PostgreSQL's: an array can have one and no NULL
//! element. Each function here gives its result a bitmap exactly when the C
//! function does, because `array_send` and the checks of `int2vector` and
//! `oidvector` show it.
//!
//! An array that is larger than `MaxAllocSize` in this form is refused with
//! the error that PostgreSQL has for an array that is larger than
//! `MaxAllocSize` in its own form. The two forms do not have the same size,
//! so the limit is not at the same number of elements.
//!
//! The array types whose pg_type row has a fixed length (`name`, `point`
//! and others, with `typlen` > 0 and a `typelem`) do not have this form.
//! The modules of those types own them.
//!
//! # Not here
//!
//! - `array_unnest_support`: only PostgreSQL's planner calls it.
//! - `array_subscript_handler` and `raw_array_subscript_handler`
//!   (`arraysubs.c`): they give the executor of PostgreSQL its steps for a
//!   subscript. [array_get_element], [array_set_element], [array_get_slice]
//!   and [array_set_slice] do the work of those steps.
//! - `arraycontsel`, `arraycontjoinsel` (`array_selfuncs.c`) and
//!   `array_typanalyze` (`array_typanalyze.c`): selectivity and statistics
//!   for the planner.
//! - The GIN support functions of arrays (`ginarrayproc.c`).

mod form;
#[cfg(test)]
pub(super) mod tests;
mod vector;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{Oid, FIRST_GENBKI_OBJECT_ID};

pub(crate) use form::encode;
pub(crate) use form::{ArrayElement, ArrayType};
pub(crate) use vector::check_valid_oidvector;
use vector::{
    btoidvectorcmp, hashoidvector, hashoidvectorextended, int2vectorin, int2vectorout,
    int2vectorrecv, int2vectorsend, oidvectoreq, oidvectorge, oidvectorgt, oidvectorin,
    oidvectorle, oidvectorlt, oidvectorne, oidvectorout, oidvectorrecv, oidvectorsend,
};

use crate::functions::arrayutils::{
    array_check_bounds, array_get_n_items, array_get_offset, array_size_exceeded, mda_get_range,
    MAXDIM, MAX_ALLOC_SIZE, MAX_ARRAY_SIZE,
};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_ELEMENT_ERROR, ERRCODE_ARRAY_SUBSCRIPT_ERROR,
    ERRCODE_DATATYPE_MISMATCH, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INVALID_BINARY_REPRESENTATION, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_PROGRAM_LIMIT_EXCEEDED, ERRCODE_UNDEFINED_FUNCTION,
};
use crate::functions::lsyscache::{
    format_type_be, format_type_extended, get_array_type, get_element_type,
    get_type_binary_input_info, get_type_io_data, lookup_type_cache, FmgrInfo, IOFuncSelector,
    TypeCacheEntry, FLOAT8OID, FORMAT_TYPE_ALLOW_INVALID, F_HASH_RECORD, RECORDOID,
};
use crate::functions::pqformat::Message;
use crate::functions::session::Session;
use crate::functions::{ports, Port, Rows};

pub(super) const PORTS: &[Port] = ports![
    array_in,
    array_out,
    array_recv,
    array_send,
    array_ndims,
    array_dims,
    array_lower,
    array_upper,
    array_length,
    array_cardinality,
    array_eq,
    array_ne,
    array_lt,
    array_gt,
    array_le,
    array_ge,
    btarraycmp,
    hash_array,
    hash_array_extended,
    arrayoverlap,
    arraycontains,
    arraycontained,
    array_larger,
    array_smaller,
    array_fill_with_lower_bounds,
    array_fill,
    array_remove,
    array_replace,
    width_bucket_array,
    trim_array,
    // int.c
    int2vectorin,
    int2vectorout,
    int2vectorrecv,
    int2vectorsend,
    // oid.c, nbtcompare.c and hashfunc.c
    oidvectorin,
    oidvectorout,
    oidvectorrecv,
    oidvectorsend,
    oidvectoreq,
    oidvectorne,
    oidvectorlt,
    oidvectorle,
    oidvectorge,
    oidvectorgt,
    btoidvectorcmp,
    hashoidvector,
    hashoidvectorextended,
    ; set:
    generate_subscripts,
    generate_subscripts_nodir,
    array_unnest,
];

/// `PG_GETARG_ARRAYTYPE_P`: the argument `n` of a call, which is an array.
pub(super) fn getarg_arraytype<'a>(call: &Call<'a>, n: usize) -> ArrayType<'a> {
    ArrayType::from_datum(call.datum(n))
}

/// `array_in`: the array that a text such as `{1,2,3}` or
/// `[0:1]={a,b}` describes. The arguments are the text, the element type
/// and the type modifier of the elements.
fn array_in(call: &Call<'_>) -> Result<Value> {
    let string = call.cstring(0);
    let element_type = call.oid(1);
    let typmod = call.int32(2);

    let io = get_type_io_data(call.session(), element_type, IOFuncSelector::Input)?;
    let inputproc = FmgrInfo::new(call, io.func, INVALID_OID);
    let typdelim = delimiter(io.typdelim);
    // The setting `array_nulls` says whether an unquoted NULL is a NULL
    // element. It is on in a new database.
    let array_nulls = call.session().setting("array_nulls").as_deref() != Some("off");

    // The lengths that the text gives for the dimensions, or -1.
    let mut dim = [-1; MAXDIM];
    let mut l_bound = [1; MAXDIM];
    let mut src = Source::new(string);
    let mut ndim = read_array_dimensions(&mut src, &mut dim, &mut l_bound)?;

    if ndim == 0 {
        // No dimensions: the array must start with a left brace.
        if src.peek() != b'{' {
            return Err(malformed(
                string,
                "Array value must start with \"{\" or dimension information.",
            ));
        }
    } else {
        // Dimensions: an equal sign and then the left brace.
        if src.peek() != b'=' {
            return Err(malformed(string, "Missing \"=\" after array dimensions."));
        }
        src.pos += 1;
        while scanner_isspace(src.peek()) {
            src.pos += 1;
        }
        if src.peek() != b'{' {
            return Err(malformed(string, "Array contents must start with \"{\"."));
        }
    }

    let elements = ArrayInput {
        inputproc: &inputproc,
        typioparam: io.typioparam,
        typmod,
        typdelim,
        array_nulls,
    };
    let values = read_array_str(&mut src, &elements, &mut ndim, &mut dim)?;

    // Only whitespace can follow the closing brace.
    while src.peek() != 0 {
        let ch = src.peek();
        src.pos += 1;
        if !scanner_isspace(ch) {
            return Err(malformed(string, "Junk after closing right brace."));
        }
    }

    if values.is_empty() {
        return Ok(construct_empty_array(element_type));
    }
    form::encode(
        element_type,
        &dim[..ndim],
        &l_bound[..ndim],
        false,
        values.iter().map(ArrayElement::of),
    )
}

/// The text of an array that `array_in` reads, and the position of the
/// next byte. A zero byte follows the text, as in C.
struct Source<'a> {
    string: &'a str,
    pos: usize,
}

impl<'a> Source<'a> {
    fn new(string: &'a str) -> Self {
        Self { string, pos: 0 }
    }

    /// The next byte, or 0 at the end of the text.
    fn peek(&self) -> u8 {
        self.string.as_bytes().get(self.pos).copied().unwrap_or(0)
    }
}

/// `ReadArrayDimensions`: reads the dimensions that can come before the
/// array, such as `[1:3][0:1]`. The result is their number.
fn read_array_dimensions(
    src: &mut Source<'_>,
    dim: &mut [i32; MAXDIM],
    l_bound: &mut [i32; MAXDIM],
) -> Result<usize> {
    let orig_str = src.string;
    let mut ndim = 0;
    loop {
        while scanner_isspace(src.peek()) {
            src.pos += 1;
        }
        if src.peek() != b'[' {
            break;
        }
        src.pos += 1;
        if ndim >= MAXDIM {
            return Err(ereport(
                ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                format!("number of array dimensions exceeds the maximum allowed ({MAXDIM})"),
            ));
        }

        let start = src.pos;
        let i = read_dimension_int(src)?;
        if src.pos == start {
            return Err(malformed(
                orig_str,
                "\"[\" must introduce explicitly-specified array dimensions.",
            ));
        }
        let ub = if src.peek() == b':' {
            // [m:n]
            l_bound[ndim] = i;
            src.pos += 1;
            let start = src.pos;
            let ub = read_dimension_int(src)?;
            if src.pos == start {
                return Err(malformed(orig_str, "Missing array dimension value."));
            }
            ub
        } else {
            // [n]
            l_bound[ndim] = 1;
            i
        };
        if src.peek() != b']' {
            return Err(malformed(orig_str, "Missing \"]\" after array dimensions."));
        }
        src.pos += 1;

        if ub < l_bound[ndim] {
            return Err(ereport(
                ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                "upper bound cannot be less than lower bound",
            ));
        }
        // The upper bound plus one must not overflow.
        if ub == i32::MAX {
            return Err(ereport(
                ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                format!("array upper bound is too large: {ub}"),
            ));
        }
        dim[ndim] = ub
            .checked_sub(l_bound[ndim])
            .and_then(|length| length.checked_add(1))
            .ok_or_else(array_size_exceeded)?;
        ndim += 1;
    }
    Ok(ndim)
}

/// `ReadDimensionInt`: reads an integer of a dimension. The position does
/// not move, and the result is 0, when no integer is there.
fn read_dimension_int(src: &mut Source<'_>) -> Result<i32> {
    let ch = src.peek();
    if !ch.is_ascii_digit() && ch != b'-' && ch != b'+' {
        return Ok(0);
    }
    let (value, end) = strtol(&src.string.as_bytes()[src.pos..]);
    src.pos += end;
    i32::try_from(value).map_err(|_| {
        ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            "array bound is out of integer range",
        )
    })
}

/// C's `strtol` with the base 10, on bytes with no leading space: the
/// integer at the start of `bytes` and the number of bytes that it takes,
/// which is 0 when no digit follows the sign. An integer too large for an
/// `i64` gives the nearest `i64`, as `strtol` does with a `long` of 64
/// bits.
pub(super) fn strtol(bytes: &[u8]) -> (i64, usize) {
    let mut pos = 0;
    let negative = match bytes.first() {
        Some(b'-') => {
            pos += 1;
            true
        }
        Some(b'+') => {
            pos += 1;
            false
        }
        _ => false,
    };
    let digits = pos;
    let mut value: i64 = 0;
    while let Some(digit) = bytes.get(pos).filter(|byte| byte.is_ascii_digit()) {
        let digit = i64::from(digit - b'0');
        value = if negative {
            value.saturating_mul(10).saturating_sub(digit)
        } else {
            value.saturating_mul(10).saturating_add(digit)
        };
        pos += 1;
    }
    if pos == digits {
        return (0, 0);
    }
    (value, pos)
}

/// What `read_array_str` needs to read the elements of an array.
struct ArrayInput<'a, 'c> {
    /// The input function of the element type.
    inputproc: &'a FmgrInfo<'c>,
    typioparam: Oid,
    typmod: i32,
    typdelim: u8,
    array_nulls: bool,
}

/// `ReadArrayStr`: reads the braces and the elements of an array. `src` is
/// at the first left brace. The result is the elements in the order of the
/// text, and `ndim` and `dim` get the dimensions that the text has. `dim`
/// holds the dimensions that the text gave before the array, or -1.
fn read_array_str(
    src: &mut Source<'_>,
    elements: &ArrayInput<'_, '_>,
    ndim_p: &mut usize,
    dim: &mut [i32; MAXDIM],
) -> Result<Vec<Value>> {
    let orig_str = src.string;
    let mut ndim = *ndim_p;
    let dimensions_specified = ndim != 0;
    let mut values = Vec::new();
    let mut nest_level = 0;
    // The number of dimensions cannot change after the first element, or
    // when the text gave the dimensions.
    let mut ndim_frozen = dimensions_specified;
    let mut expect_delim = false;
    // The number of elements or sub-arrays read so far at each level.
    let mut nelems = [0; MAXDIM];

    let dimension_error = || {
        malformed(
            orig_str,
            if dimensions_specified {
                "Specified array dimensions do not match array contents."
            } else {
                "Multidimensional arrays must have sub-arrays with matching dimensions."
            },
        )
    };
    let unexpected = |ch: u8| {
        malformed(
            orig_str,
            format!("Unexpected \"{}\" character.", char::from(ch)),
        )
    };

    loop {
        match read_array_token(src, elements.typdelim, elements.array_nulls)? {
            ArrayToken::LevelStart => {
                // A left brace can come where an element can come.
                if expect_delim {
                    return Err(unexpected(b'{'));
                }
                if nest_level >= MAXDIM {
                    return Err(ereport(
                        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                        format!(
                            "number of array dimensions exceeds the maximum allowed ({MAXDIM})"
                        ),
                    ));
                }
                nelems[nest_level] = 0;
                nest_level += 1;
                if nest_level > ndim {
                    if ndim_frozen {
                        return Err(dimension_error());
                    }
                    ndim = nest_level;
                }
            }
            ArrayToken::LevelEnd => {
                assert!(nest_level > 0);
                // A right brace can come after an element, or as the end
                // of an empty array, and not after a delimiter.
                if nelems[nest_level - 1] > 0 && !expect_delim {
                    return Err(unexpected(b'}'));
                }
                nest_level -= 1;
                if nest_level > 0 {
                    nelems[nest_level - 1] += 1;
                }
                // The first sub-array of a level sets the length of the
                // dimension. Each other one must have the same length.
                if dim[nest_level] < 0 {
                    dim[nest_level] = nelems[nest_level];
                } else if nelems[nest_level] != dim[nest_level] {
                    return Err(dimension_error());
                }
                expect_delim = true;
            }
            ArrayToken::Delim => {
                if !expect_delim {
                    return Err(unexpected(elements.typdelim));
                }
                expect_delim = false;
            }
            token @ (ArrayToken::Elem(_) | ArrayToken::ElemNull) => {
                assert!(nest_level > 0);
                if expect_delim {
                    return Err(malformed(orig_str, "Unexpected array element."));
                }
                if values.len() >= MAX_ARRAY_SIZE {
                    return Err(array_size_exceeded());
                }
                // The input function reads a NULL too, when it is not
                // strict: the input function of a domain checks NOT NULL.
                let string = match &token {
                    ArrayToken::Elem(string) => datum::cstring(string.as_str()),
                    _ => Value::Null,
                };
                let value = elements.inputproc.call(&[
                    string,
                    datum::oid(elements.typioparam),
                    datum::int32(elements.typmod),
                ])?;
                values.push(match token {
                    ArrayToken::ElemNull => Value::Null,
                    _ => {
                        assert!(
                            !matches!(value, Value::Null),
                            "an input function returned NULL"
                        );
                        value
                    }
                });
                // An element can come only at the deepest level.
                ndim_frozen = true;
                if nest_level != ndim {
                    return Err(dimension_error());
                }
                nelems[nest_level - 1] += 1;
                expect_delim = true;
            }
        }
        if nest_level == 0 {
            break;
        }
    }
    *ndim_p = ndim;
    Ok(values)
}

/// One token of the text of an array (`ArrayToken`).
enum ArrayToken {
    LevelStart,
    LevelEnd,
    Delim,
    /// An element, with its quotes and backslashes removed.
    Elem(String),
    ElemNull,
}

/// `ReadArrayToken`: reads the next token of the text of an array.
fn read_array_token(src: &mut Source<'_>, typdelim: u8, array_nulls: bool) -> Result<ArrayToken> {
    let orig_str = src.string;
    let ending_error = || malformed(orig_str, "Unexpected end of input.");
    let mut elembuf: Vec<u8> = Vec::new();

    // Whitespace before a token does not count.
    let quoted = loop {
        match src.peek() {
            0 => return Err(ending_error()),
            b'{' => {
                src.pos += 1;
                return Ok(ArrayToken::LevelStart);
            }
            b'}' => {
                src.pos += 1;
                return Ok(ArrayToken::LevelEnd);
            }
            b'"' => {
                src.pos += 1;
                break true;
            }
            ch if ch == typdelim => {
                src.pos += 1;
                return Ok(ArrayToken::Delim);
            }
            ch if scanner_isspace(ch) => src.pos += 1,
            _ => break false,
        }
    };

    if quoted {
        loop {
            match src.peek() {
                0 => return Err(ending_error()),
                b'\\' => {
                    // The byte after a backslash is taken as it is.
                    src.pos += 1;
                    if src.peek() == 0 {
                        return Err(ending_error());
                    }
                    elembuf.push(src.peek());
                    src.pos += 1;
                }
                b'"' => {
                    // Only whitespace can come between the closing quote
                    // and the delimiter or brace that ends the element.
                    loop {
                        src.pos += 1;
                        let ch = src.peek();
                        if ch == 0 {
                            return Err(ending_error());
                        }
                        if ch == typdelim || ch == b'}' || ch == b'{' {
                            return Ok(ArrayToken::Elem(element_text(elembuf)));
                        }
                        if !scanner_isspace(ch) {
                            return Err(malformed(orig_str, "Incorrectly quoted array element."));
                        }
                    }
                }
                ch => {
                    elembuf.push(ch);
                    src.pos += 1;
                }
            }
        }
    }

    // An element with no quotes. `dstlen` is the length up to the last byte
    // that is not whitespace, or that a backslash kept: the whitespace
    // after it does not belong to the element.
    let mut dstlen = 0;
    let mut has_escapes = false;
    loop {
        match src.peek() {
            0 => return Err(ending_error()),
            b'{' => return Err(malformed(orig_str, "Unexpected \"{\" character.")),
            b'"' => return Err(malformed(orig_str, "Incorrectly quoted array element.")),
            b'\\' => {
                src.pos += 1;
                if src.peek() == 0 {
                    return Err(ending_error());
                }
                elembuf.push(src.peek());
                src.pos += 1;
                dstlen = elembuf.len();
                has_escapes = true;
            }
            ch if ch == typdelim || ch == b'}' => {
                elembuf.truncate(dstlen);
                if array_nulls && !has_escapes && elembuf.eq_ignore_ascii_case(b"NULL") {
                    return Ok(ArrayToken::ElemNull);
                }
                return Ok(ArrayToken::Elem(element_text(elembuf)));
            }
            ch => {
                elembuf.push(ch);
                if !scanner_isspace(ch) {
                    dstlen = elembuf.len();
                }
                src.pos += 1;
            }
        }
    }
}

/// The error of a text that is not an array, with its detail.
fn malformed(orig_str: &str, detail: impl Into<String>) -> LimboError {
    Report::new(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        format!("malformed array literal: \"{orig_str}\""),
    )
    .detail(detail)
    .into()
}

/// `array_out`: the text of an array.
fn array_out(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    let io = get_type_io_data(call.session(), v.elemtype(), IOFuncSelector::Output)?;
    let outputproc = FmgrInfo::new(call, io.func, INVALID_OID);
    let typdelim = delimiter(io.typdelim);

    let ndim = v.ndim();
    let dims = v.dims();
    let lb = v.lbound();
    if v.nitems() == 0 {
        return Ok(datum::cstring("{}"));
    }

    // The text shows the bounds only when a lower bound is not 1.
    let needdims = lb.iter().any(|lb| *lb != 1);

    let mut retval: Vec<u8> = Vec::new();
    if needdims {
        for (lb, dim) in lb.iter().zip(dims) {
            retval.extend_from_slice(format!("[{}:{}]", lb, upper_bound(*dim, *lb)).as_bytes());
        }
        retval.push(b'=');
    }
    retval.push(b'{');

    let mut indx = [0; MAXDIM];
    // The dimension whose subscript went up at the last step.
    let mut j = 0;
    for element in v.iter() {
        // Open each dimension that starts here.
        retval.extend(std::iter::repeat_n(b'{', ndim - 1 - j));
        match element {
            ArrayElement::Null => retval.extend_from_slice(b"NULL"),
            element => {
                let value = outputproc.call(&[element.to_value()])?;
                let value = datum::get_text(&value).as_bytes();
                // Quotes are needed for an empty text, for a text that
                // reads as NULL, and for a text with a character that
                // means something to array_in.
                let needquote = value.is_empty()
                    || value.eq_ignore_ascii_case(b"NULL")
                    || value.iter().any(|ch| {
                        matches!(*ch, b'"' | b'\\' | b'{' | b'}')
                            || *ch == typdelim
                            || scanner_isspace(*ch)
                    });
                if needquote {
                    retval.push(b'"');
                    for ch in value {
                        if matches!(*ch, b'"' | b'\\') {
                            retval.push(b'\\');
                        }
                        retval.push(*ch);
                    }
                    retval.push(b'"');
                } else {
                    retval.extend_from_slice(value);
                }
            }
        }
        // Close each dimension that ends here, and go to the next element.
        j = 0;
        for i in (0..ndim).rev() {
            indx[i] += 1;
            if indx[i] < dims[i] {
                retval.push(typdelim);
                j = i;
                break;
            }
            indx[i] = 0;
            retval.push(b'}');
        }
    }
    Ok(datum::cstring(element_text(retval)))
}

/// `array_recv`: the array of a value in the binary form of the wire
/// protocol. The arguments are the bytes, the element type and the type
/// modifier of the elements.
fn array_recv(call: &Call<'_>) -> Result<Value> {
    array_recv_internal(call, call.bytea(0), call.oid(1), call.int32(2))
}

/// The body of `array_recv`. The receive functions of the vector types
/// call it with their element type.
fn array_recv_internal(
    call: &Call<'_>,
    buf: &[u8],
    spec_element_type: Oid,
    typmod: i32,
) -> Result<Value> {
    let mut buf = Message::new(buf);

    let ndim = buf.pq_getmsgint32()? as i32;
    if ndim < 0 {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            format!("invalid number of dimensions: {ndim}"),
        ));
    }
    if ndim as usize > MAXDIM {
        return Err(too_many_dimensions(ndim as usize));
    }
    let ndim = ndim as usize;

    let flags = buf.pq_getmsgint32()? as i32;
    if flags != 0 && flags != 1 {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid array flags",
        ));
    }

    // The element type of the bytes must be the expected one when both are
    // built-in types. Another type can have another oid in the database
    // that sent the bytes.
    let mut element_type = buf.pq_getmsgint32()?;
    if element_type != spec_element_type {
        if element_type < FIRST_GENBKI_OBJECT_ID && spec_element_type < FIRST_GENBKI_OBJECT_ID {
            let name = |type_oid: Oid| -> Result<String> {
                let name = format_type_extended(
                    call.session(),
                    type_oid,
                    -1,
                    FORMAT_TYPE_ALLOW_INVALID,
                    |_, _| unreachable!("no type modifier is given"),
                )?;
                Ok(name.expect("an invalid type is allowed"))
            };
            return Err(ereport(
                ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "binary data has array element type {} ({}) instead of expected {} ({})",
                    element_type,
                    name(element_type)?,
                    spec_element_type,
                    name(spec_element_type)?
                ),
            ));
        }
        element_type = spec_element_type;
    }

    let mut dim = [0; MAXDIM];
    let mut l_bound = [0; MAXDIM];
    for i in 0..ndim {
        dim[i] = buf.pq_getmsgint32()? as i32;
        l_bound[i] = buf.pq_getmsgint32()? as i32;
    }
    let (dim, l_bound) = (&dim[..ndim], &l_bound[..ndim]);
    let nitems = array_get_n_items(dim)? as usize;
    array_check_bounds(dim, l_bound)?;

    let (typreceive, typioparam) = get_type_binary_input_info(call.session(), element_type)?;
    let receiveproc = FmgrInfo::new(call, typreceive, INVALID_OID);

    if nitems == 0 {
        return Ok(construct_empty_array(element_type));
    }

    // ReadArrayBinary
    let mut values = Vec::with_capacity(nitems);
    for _ in 0..nitems {
        let itemlen = buf.pq_getmsgint32()? as i32;
        if itemlen < -1 || i64::from(itemlen) > buf.remaining() as i64 {
            return Err(ereport(
                ERRCODE_INVALID_BINARY_REPRESENTATION,
                "insufficient data left in message",
            ));
        }
        let element = if itemlen == -1 {
            // A NULL element. The receive function reads it when it is not
            // strict.
            Value::Null
        } else {
            datum::bytea(buf.pq_getmsgbytes(itemlen as usize)?.to_vec())
        };
        // FIXME(pg-stringinfo): PostgreSQL gives the receive function a
        // StringInfo with a cursor, and fails with `improper binary format
        // in array element N` (SQLSTATE 22P03) when the function does not
        // read all the bytes of the element. A receive function here gets
        // the bytes as a blob and does not say how many it read, so this
        // check is not made. A receive function that returns the number of
        // bytes it read replaces this.
        let value = receiveproc.call(&[element, datum::oid(typioparam), datum::int32(typmod)])?;
        values.push(if itemlen == -1 { Value::Null } else { value });
    }
    form::encode(
        element_type,
        dim,
        l_bound,
        false,
        values.iter().map(ArrayElement::of),
    )
}

/// `array_send`: the binary form of an array for the wire protocol.
fn array_send(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    let element_type = v.elemtype();
    let io = get_type_io_data(call.session(), element_type, IOFuncSelector::Send)?;
    if io.func == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "no binary output function available for type {}",
                format_type_be(call.session(), element_type)?
            ),
        ));
    }
    let sendproc = FmgrInfo::new(call, io.func, INVALID_OID);

    let mut buf: Vec<u8> = Vec::new();
    sendint32(&mut buf, v.ndim() as i32);
    sendint32(&mut buf, i32::from(v.hasnull()));
    sendint32(&mut buf, element_type as i32);
    for (dim, lb) in v.dims().iter().zip(v.lbound()) {
        sendint32(&mut buf, *dim);
        sendint32(&mut buf, *lb);
    }
    for element in v.iter() {
        if element.is_null() {
            sendint32(&mut buf, -1);
        } else {
            let outputbytes = sendproc.call(&[element.to_value()])?;
            let outputbytes = datum::get_bytea(&outputbytes);
            sendint32(&mut buf, outputbytes.len() as i32);
            buf.extend_from_slice(outputbytes);
        }
    }
    Ok(datum::bytea(buf))
}

/// `pq_sendint32`: adds an integer of 4 bytes in network byte order.
fn sendint32(buf: &mut Vec<u8>, value: i32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

/// `array_ndims`: the number of dimensions, or NULL for an empty array.
fn array_ndims(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    if v.ndim() == 0 {
        return Ok(Value::Null);
    }
    Ok(datum::int32(v.ndim() as i32))
}

/// `array_dims`: the bounds of the dimensions as a text such as
/// `[1:3][0:1]`, or NULL for an empty array.
fn array_dims(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    if v.ndim() == 0 {
        return Ok(Value::Null);
    }
    let mut buf = String::new();
    for (dim, lb) in v.dims().iter().zip(v.lbound()) {
        buf.push_str(&format!("[{}:{}]", lb, upper_bound(*dim, *lb)));
    }
    Ok(datum::text(buf))
}

/// `array_lower`: the lower bound of the dimension of the second argument,
/// or NULL when the array has no such dimension.
fn array_lower(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    Ok(match requested_dimension(&v, call.int32(1)) {
        Some(reqdim) => datum::int32(v.lbound()[reqdim]),
        None => Value::Null,
    })
}

/// `array_upper`: the upper bound of the dimension of the second argument,
/// or NULL when the array has no such dimension.
fn array_upper(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    Ok(match requested_dimension(&v, call.int32(1)) {
        Some(reqdim) => datum::int32(upper_bound(v.dims()[reqdim], v.lbound()[reqdim])),
        None => Value::Null,
    })
}

/// `array_length`: the length of the dimension of the second argument, or
/// NULL when the array has no such dimension.
fn array_length(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    Ok(match requested_dimension(&v, call.int32(1)) {
        Some(reqdim) => datum::int32(v.dims()[reqdim]),
        None => Value::Null,
    })
}

/// `array_cardinality`: the number of elements of all dimensions.
fn array_cardinality(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(getarg_arraytype(call, 0).nitems() as i32))
}

/// `array_eq`: whether two arrays have the same dimensions and bounds, and
/// equal elements. Two NULL elements are equal.
fn array_eq(call: &Call<'_>) -> Result<Value> {
    let array1 = getarg_arraytype(call, 0);
    let array2 = getarg_arraytype(call, 1);
    let element_type = array1.elemtype();
    if element_type != array2.elemtype() {
        return Err(different_element_types());
    }
    // Arrays with other dimensions or bounds are not equal.
    if array1.dims() != array2.dims() || array1.lbound() != array2.lbound() {
        return Ok(datum::bool(false));
    }
    let eq = equality_function(call, element_type)?;
    for (elt1, elt2) in array1.iter().zip(array2.iter()) {
        // Two NULLs are equal, and a NULL is not equal to a value.
        if elt1.is_null() && elt2.is_null() {
            continue;
        }
        if elt1.is_null() || elt2.is_null() || !elements_equal(&eq, elt1, elt2)? {
            return Ok(datum::bool(false));
        }
    }
    Ok(datum::bool(true))
}

/// `array_ne`.
fn array_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!datum::get_bool(&array_eq(call)?)))
}

/// `array_lt`.
fn array_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(array_cmp(call)? < 0))
}

/// `array_gt`.
fn array_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(array_cmp(call)? > 0))
}

/// `array_le`.
fn array_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(array_cmp(call)? <= 0))
}

/// `array_ge`.
fn array_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(array_cmp(call)? >= 0))
}

/// `btarraycmp`: the comparison function of the B-tree operator class of
/// arrays.
fn btarraycmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(array_cmp(call)?))
}

/// `array_larger`: the larger of two arrays.
fn array_larger(call: &Call<'_>) -> Result<Value> {
    let larger = if array_cmp(call)? > 0 { 0 } else { 1 };
    Ok(call.datum(larger).clone())
}

/// `array_smaller`: the smaller of two arrays.
fn array_smaller(call: &Call<'_>) -> Result<Value> {
    let smaller = if array_cmp(call)? < 0 { 0 } else { 1 };
    Ok(call.datum(smaller).clone())
}

/// `array_cmp`: the order of the two arrays of a call, -1, 0 or 1. The
/// elements decide, in the order of storage. A NULL element is larger than
/// each value. Then the number of elements decides, then the number of
/// dimensions, the lengths and the lower bounds.
fn array_cmp(call: &Call<'_>) -> Result<i32> {
    let array1 = getarg_arraytype(call, 0);
    let array2 = getarg_arraytype(call, 1);
    let element_type = array1.elemtype();
    if element_type != array2.elemtype() {
        return Err(different_element_types());
    }
    let cmp = comparison_function(call, &lookup_type_cache(call.session(), element_type)?)?;

    for (elt1, elt2) in array1.iter().zip(array2.iter()) {
        match (elt1.is_null(), elt2.is_null()) {
            (true, true) => continue,
            (true, false) => return Ok(1),
            (false, true) => return Ok(-1),
            (false, false) => {}
        }
        let cmpresult = compare_elements(&cmp, elt1.to_value(), elt2.to_value())?;
        if cmpresult != 0 {
            return Ok(cmpresult.signum());
        }
    }

    // The elements that both arrays have are equal.
    let order = |less: bool| if less { -1 } else { 1 };
    if array1.nitems() != array2.nitems() {
        return Ok(order(array1.nitems() < array2.nitems()));
    }
    if array1.ndim() != array2.ndim() {
        return Ok(order(array1.ndim() < array2.ndim()));
    }
    for (dim1, dim2) in array1.dims().iter().zip(array2.dims()) {
        if dim1 != dim2 {
            return Ok(order(dim1 < dim2));
        }
    }
    for (lbound1, lbound2) in array1.lbound().iter().zip(array2.lbound()) {
        if lbound1 != lbound2 {
            return Ok(order(lbound1 < lbound2));
        }
    }
    Ok(0)
}

/// `hash_array`: the hash of an array, from the hashes of its elements.
fn hash_array(call: &Call<'_>) -> Result<Value> {
    let array = getarg_arraytype(call, 0);
    let element_type = array.elemtype();
    let typentry = lookup_type_cache(call.session(), element_type)?;
    // The type cache does not say whether an anonymous row type can be
    // hashed, because that depends on the columns of each row.
    // hash_record fails for a row that cannot.
    let hash_proc = if element_type == RECORDOID {
        F_HASH_RECORD
    } else {
        typentry.hash_proc
    };
    if hash_proc == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "could not identify a hash function for type {}",
                format_type_be(call.session(), element_type)?
            ),
        ));
    }
    let hash = FmgrInfo::new(call, hash_proc, call.collation());

    let mut result: u32 = 1;
    for element in array.iter() {
        let elthash = if element.is_null() {
            0
        } else {
            let elthash = hash.call(&[element.to_value()])?;
            datum::get_int32(&elthash) as u32
        };
        // The same as `result * 31 + elthash`.
        result = (result << 5).wrapping_sub(result).wrapping_add(elthash);
    }
    Ok(datum::int32(result as i32))
}

/// `hash_array_extended`: the 64-bit hash of an array with the seed of the
/// second argument.
fn hash_array_extended(call: &Call<'_>) -> Result<Value> {
    let array = getarg_arraytype(call, 0);
    let seed = call.int64(1);
    let element_type = array.elemtype();
    let typentry = lookup_type_cache(call.session(), element_type)?;
    if typentry.hash_extended_proc == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "could not identify an extended hash function for type {}",
                format_type_be(call.session(), element_type)?
            ),
        ));
    }
    let hash = FmgrInfo::new(call, typentry.hash_extended_proc, call.collation());

    let mut result: u64 = 1;
    for element in array.iter() {
        let elthash = if element.is_null() {
            0
        } else {
            let elthash = hash.call(&[element.to_value(), datum::int64(seed)])?;
            datum::get_int64(&elthash) as u64
        };
        result = (result << 5).wrapping_sub(result).wrapping_add(elthash);
    }
    Ok(datum::int64(result as i64))
}

/// `arrayoverlap`: whether two arrays have an element in common.
fn arrayoverlap(call: &Call<'_>) -> Result<Value> {
    let array1 = getarg_arraytype(call, 0);
    let array2 = getarg_arraytype(call, 1);
    Ok(datum::bool(array_contain_compare(
        call, array1, array2, false,
    )?))
}

/// `arraycontains`: whether the first array has each element of the second.
fn arraycontains(call: &Call<'_>) -> Result<Value> {
    let array1 = getarg_arraytype(call, 0);
    let array2 = getarg_arraytype(call, 1);
    Ok(datum::bool(array_contain_compare(
        call, array2, array1, true,
    )?))
}

/// `arraycontained`: whether the second array has each element of the
/// first.
fn arraycontained(call: &Call<'_>) -> Result<Value> {
    let array1 = getarg_arraytype(call, 0);
    let array2 = getarg_arraytype(call, 1);
    Ok(datum::bool(array_contain_compare(
        call, array1, array2, true,
    )?))
}

/// `array_contain_compare`: with `matchall`, whether each element of
/// `array1` is in `array2`. Without it, whether some element is. A NULL
/// element is in no array. The dimensions do not count.
fn array_contain_compare(
    call: &Call<'_>,
    array1: ArrayType<'_>,
    array2: ArrayType<'_>,
    matchall: bool,
) -> Result<bool> {
    let element_type = array1.elemtype();
    if element_type != array2.elemtype() {
        return Err(different_element_types());
    }
    let eq = equality_function(call, element_type)?;

    for elt1 in array1.iter() {
        // A NULL element of array1 is not in array2.
        if elt1.is_null() {
            if matchall {
                return Ok(false);
            }
            continue;
        }
        let mut found = false;
        for elt2 in array2.iter() {
            if !elt2.is_null() && elements_equal(&eq, elt1, elt2)? {
                found = true;
                break;
            }
        }
        if found != matchall {
            return Ok(found);
        }
    }
    Ok(matchall)
}

/// `generate_subscripts`: the subscripts of one dimension of an array, in
/// rising order, or in falling order when the third argument is true.
fn generate_subscripts(call: &Call<'_>) -> Result<Rows> {
    let v = getarg_arraytype(call, 0);
    let Some(reqdim) = requested_dimension(&v, call.int32(1)) else {
        return Ok(Box::new(std::iter::empty()));
    };
    let mut lower = v.lbound()[reqdim];
    let mut upper = upper_bound(v.dims()[reqdim], lower);
    let reverse = call.nargs() >= 3 && call.bool(2);
    // This is the loop of PostgreSQL with its wrapping arithmetic. The rows
    // do not end when the last subscript to give is the largest or the
    // smallest integer, because the step from it wraps.
    let rows: Rows = Box::new(std::iter::from_fn(move || -> Option<Result<Vec<Value>>> {
        if lower > upper {
            return None;
        }
        let subscript = if reverse {
            let subscript = upper;
            upper = upper.wrapping_sub(1);
            subscript
        } else {
            let subscript = lower;
            lower = lower.wrapping_add(1);
            subscript
        };
        Some(Ok(vec![datum::int32(subscript)]))
    }));
    Ok(rows)
}

/// `generate_subscripts_nodir`: [generate_subscripts] with two arguments.
fn generate_subscripts_nodir(call: &Call<'_>) -> Result<Rows> {
    generate_subscripts(call)
}

/// `array_fill_with_lower_bounds`: an array with the lengths of the second
/// argument and the lower bounds of the third, in which each element is
/// the first argument.
fn array_fill_with_lower_bounds(call: &Call<'_>) -> Result<Value> {
    if call.is_null(1) || call.is_null(2) {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "dimension array or low bound array cannot be null",
        ));
    }
    let dims = getarg_arraytype(call, 1);
    let lbs = getarg_arraytype(call, 2);
    array_fill_internal(dims, Some(lbs), call.datum(0), fill_element_type(call))
}

/// `array_fill`: an array with the lengths of the second argument and the
/// lower bounds 1, in which each element is the first argument.
fn array_fill(call: &Call<'_>) -> Result<Value> {
    if call.is_null(1) {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "dimension array or low bound array cannot be null",
        ));
    }
    let dims = getarg_arraytype(call, 1);
    array_fill_internal(dims, None, call.datum(0), fill_element_type(call))
}

/// The type of the first argument of a call of `array_fill`, which is the
/// element type of the result.
fn fill_element_type(call: &Call<'_>) -> Oid {
    let elmtype = call.arg_type(0);
    assert!(
        elmtype != INVALID_OID,
        "could not determine data type of input"
    );
    elmtype
}

/// `array_fill_internal`. `dims` and `lbs` are arrays of `int4`.
fn array_fill_internal(
    dims: ArrayType<'_>,
    lbs: Option<ArrayType<'_>>,
    value: &Value,
    elmtype: Oid,
) -> Result<Value> {
    let one_dimensional = |array: &ArrayType<'_>| {
        if array.ndim() > 1 {
            return Err(LimboError::from(
                Report::new(
                    ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                    "wrong number of array subscripts",
                )
                .detail("Dimension array must be one dimensional."),
            ));
        }
        if array.contains_nulls() {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "dimension values cannot be null",
            ));
        }
        Ok(())
    };
    let integers = |array: &ArrayType<'_>, into: &mut [i32; MAXDIM]| {
        for (value, element) in into.iter_mut().zip(array.iter()) {
            *value = i32::try_from(element.integer()).expect("an int4 datum");
        }
    };

    one_dimensional(&dims)?;
    let ndims = dims.nitems();
    if ndims > MAXDIM {
        return Err(too_many_dimensions(ndims));
    }
    let mut dimv = [0; MAXDIM];
    integers(&dims, &mut dimv);

    let mut lbsv = [1; MAXDIM];
    if let Some(lbs) = lbs {
        one_dimensional(&lbs)?;
        if ndims != lbs.nitems() {
            return Err(Report::new(
                ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                "wrong number of array subscripts",
            )
            .detail("Low bound array has different size than dimensions array.")
            .into());
        }
        integers(&lbs, &mut lbsv);
    }
    let (dimv, lbsv) = (&dimv[..ndims], &lbsv[..ndims]);

    // This checks for overflow of the array dimensions.
    let nitems = array_get_n_items(dimv)? as usize;
    array_check_bounds(dimv, lbsv)?;

    // A fast track for empty arrays.
    if nitems == 0 {
        return Ok(construct_empty_array(elmtype));
    }
    let element = ArrayElement::of(value);
    form::encode(
        elmtype,
        dimv,
        lbsv,
        false,
        std::iter::repeat_n(element, nitems),
    )
}

/// `array_unnest`: the elements of an array as rows, in the order of
/// storage.
fn array_unnest(call: &Call<'_>) -> Result<Rows> {
    // The rows live longer than the call, so they own the bytes.
    let bytes = getarg_arraytype(call, 0).as_bytes().to_vec();
    let array = ArrayType::from_bytes(&bytes);
    let numelems = array.nitems();
    // Each start at a place in the array takes time, so this reads several
    // elements from each place. In an array with a null bitmap a start counts
    // the bits of the whole bitmap, so there it reads many. In other arrays it
    // reads few, because the allocator of Linux is slower when many texts are
    // allocated at the same time.
    let chunk_size = if array.hasnull() { 1000 } else { 32 };
    let elements = (0..numelems).step_by(chunk_size).flat_map(move |start| {
        let elements = ArrayType::from_bytes(&bytes).iter().skip(start);
        let chunk: Vec<Value> = elements
            .take(chunk_size)
            .map(ArrayElement::to_value)
            .collect();
        chunk
    });
    Ok(Box::new(elements.map(|element| Ok(vec![element]))))
}

/// `array_remove`: the array without the elements that are equal to the
/// second argument. A NULL second argument removes the NULL elements.
fn array_remove(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let array = getarg_arraytype(call, 0);
    array_replace_internal(call, array, call.datum(1), &Value::Null, true)
}

/// `array_replace`: the array with the third argument in the place of each
/// element that is equal to the second argument.
fn array_replace(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let array = getarg_arraytype(call, 0);
    array_replace_internal(call, array, call.datum(1), call.datum(2), false)
}

/// `array_replace_internal`: replaces each element that is not distinct
/// from `search` with `replace`, or removes it when `remove` is true.
fn array_replace_internal(
    call: &Call<'_>,
    array: ArrayType<'_>,
    search: &Value,
    replace: &Value,
    remove: bool,
) -> Result<Value> {
    let element_type = array.elemtype();
    // Return the input array unmodified if it is the empty array.
    if array.nitems() == 0 {
        return Ok(array.to_datum());
    }
    // We can't remove elements from multi-dimensional arrays, since the
    // result might not be rectangular.
    if remove && array.ndim() > 1 {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "removing elements from multidimensional arrays is not supported",
        ));
    }
    let eq = equality_function(call, element_type)?;
    let search = ArrayElement::of(search);
    let replace = ArrayElement::of(replace);

    let mut values = Vec::with_capacity(array.nitems());
    let mut changed = false;
    for element in array.iter() {
        let matches = if element.is_null() {
            // A NULL element matches a NULL search value.
            search.is_null()
        } else {
            !search.is_null() && elements_equal(&eq, element, search)?
        };
        if !matches {
            values.push(element);
        } else if remove {
            changed = true;
        } else {
            // A NULL in the place of a NULL is not a change.
            changed |= !(element.is_null() && replace.is_null());
            values.push(replace);
        }
    }

    // If not changed just return the original array.
    if !changed {
        return Ok(array.to_datum());
    }
    // If all elements were removed return an empty array.
    if values.is_empty() {
        return Ok(construct_empty_array(element_type));
    }
    let mut dims = [0; MAXDIM];
    dims[..array.ndim()].copy_from_slice(array.dims());
    if remove {
        dims[0] = values.len() as i32;
    }
    form::encode(
        element_type,
        &dims[..array.ndim()],
        array.lbound(),
        false,
        values.iter().copied(),
    )
}

/// `width_bucket_array`: the number of thresholds, in the sorted array of
/// the second argument, that are not greater than the first argument.
fn width_bucket_array(call: &Call<'_>) -> Result<Value> {
    let operand = call.datum(0);
    let thresholds = getarg_arraytype(call, 1);
    let element_type = thresholds.elemtype();

    // Check input.
    if thresholds.ndim() > 1 {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "thresholds must be one-dimensional array",
        ));
    }
    if thresholds.contains_nulls() {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "thresholds array must not contain NULLs",
        ));
    }

    let mut left = 0;
    let mut right = thresholds.nitems();
    if element_type == FLOAT8OID {
        // The common case of float8 does not call the comparison function.
        // A NaN is larger than each other value, as in the order of float8.
        let op = datum::get_float8(operand);
        if op.is_nan() {
            return Ok(datum::int32(right as i32));
        }
        while left < right {
            let mid = (left + right) / 2;
            let threshold = thresholds.get(mid).float();
            if threshold.is_nan() || op < threshold {
                right = mid;
            } else {
                left = mid + 1;
            }
        }
    } else {
        // PostgreSQL has one loop for elements of a fixed width and one for
        // the others. Here an element of each form is read in one step, so
        // one loop does both.
        let cmp = comparison_function(call, &lookup_type_cache(call.session(), element_type)?)?;
        while left < right {
            let mid = (left + right) / 2;
            let threshold = thresholds.get(mid).to_value();
            if compare_elements(&cmp, operand.clone(), threshold)? < 0 {
                right = mid;
            } else {
                left = mid + 1;
            }
        }
    }
    Ok(datum::int32(left as i32))
}

/// `trim_array`: the array without its last elements. The second argument
/// is their number.
fn trim_array(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    let n = call.int32(1);
    let array_length = if v.ndim() > 0 { v.dims()[0] } else { 0 };

    // Per spec, throw an error if out of bounds.
    if n < 0 || n > array_length {
        return Err(ereport(
            ERRCODE_ARRAY_ELEMENT_ERROR,
            format!("number of elements to trim must be between 0 and {array_length}"),
        ));
    }

    // The slice has only an upper bound, on the first dimension.
    let mut upper = [0];
    let mut upper_provided = [false];
    if v.ndim() > 0 {
        upper[0] = upper_bound(array_length, v.lbound()[0]).wrapping_sub(n);
        upper_provided[0] = true;
    }
    array_get_slice(v, &upper, &[0], &upper_provided, &[false])
}

/// `array_get_element`: the element with the subscripts `indx`. The result
/// is NULL when the number of subscripts is not the number of dimensions,
/// and when a subscript is out of its bounds.
///
/// A NULL subscript is the caller's: PostgreSQL's executor gives NULL for
/// a fetch with a NULL subscript and does not call this function.
pub(crate) fn array_get_element<'a>(array: ArrayType<'a>, indx: &[i32]) -> ArrayElement<'a> {
    let ndim = array.ndim();
    let (dim, lb) = (array.dims(), array.lbound());
    if ndim != indx.len() || ndim == 0 {
        return ArrayElement::Null;
    }
    for i in 0..ndim {
        if indx[i] < lb[i] || indx[i] >= past_bound(dim[i], lb[i]) {
            return ArrayElement::Null;
        }
    }
    array.get(array_get_offset(dim, lb, indx) as usize)
}

/// `array_get_slice`: the part of an array from the subscripts `lower_indx`
/// to the subscripts `upper_indx`. A bound that is not provided
/// (`upper_provided`, `lower_provided`) is the bound of the array. The four
/// slices have one item for each subscript of the expression.
///
/// Bounds outside the array are moved to the bounds of the array. The
/// result is an empty array when nothing is left, and when the expression
/// has more subscripts than the array has dimensions. A dimension with no
/// subscript is taken whole. The lower bounds of the result are 1.
///
/// A NULL bound is the caller's: PostgreSQL's executor gives NULL for a
/// slice with a NULL bound and does not call this function.
pub(crate) fn array_get_slice(
    array: ArrayType<'_>,
    upper_indx: &[i32],
    lower_indx: &[i32],
    upper_provided: &[bool],
    lower_provided: &[bool],
) -> Result<Value> {
    let n_subscripts = upper_indx.len();
    let ndim = array.ndim();
    let (dim, lb) = (array.dims(), array.lbound());
    let elemtype = array.elemtype();

    // Check provided subscripts. A slice exceeding the current array limits
    // is silently truncated to the array limits. If we end up with an empty
    // slice, return an empty array.
    if ndim < n_subscripts || ndim == 0 {
        return Ok(construct_empty_array(elemtype));
    }
    let mut lower = [0; MAXDIM];
    let mut upper = [0; MAXDIM];
    for i in 0..ndim {
        let provided = i < n_subscripts;
        lower[i] = if !provided || !lower_provided[i] || lower_indx[i] < lb[i] {
            lb[i]
        } else {
            lower_indx[i]
        };
        upper[i] = if !provided || !upper_provided[i] || upper_indx[i] >= past_bound(dim[i], lb[i])
        {
            upper_bound(dim[i], lb[i])
        } else {
            upper_indx[i]
        };
        if lower[i] > upper[i] {
            return Ok(construct_empty_array(elemtype));
        }
    }
    let mut span = [0; MAXDIM];
    mda_get_range(&mut span[..ndim], &lower[..ndim], &upper[..ndim]);
    let span = &span[..ndim];
    let nitems = array_get_n_items(span)? as usize;

    // The elements of the slice have rising positions in the array. Those
    // that differ only in the last subscript follow each other there, so only
    // the first one of such a row needs its position.
    let row_length = span[ndim - 1] as usize;
    let mut elements = array.iter();
    let mut next = 0;
    // The result has a null bitmap when the array has one, also when the
    // slice has no NULL element.
    form::encode(
        elemtype,
        span,
        &[1; MAXDIM][..ndim],
        array.hasnull(),
        (0..nitems).map(move |i| {
            if i % row_length != 0 {
                next += 1;
                return elements.next().expect("a position in the array");
            }
            // The subscripts of the element in the array.
            let mut indx = subscripts_of(i, span);
            for d in 0..ndim {
                indx[d] += lower[d];
            }
            let position = array_get_offset(dim, lb, &indx[..ndim]) as usize;
            let element = elements.nth(position - next);
            next = position + 1;
            element.expect("a position in the array")
        }),
    )
}

/// `array_set_element`: the array with `value` as the element with the
/// subscripts `indx`. `value` can be NULL.
///
/// An empty array becomes an array of one element whose lower bounds are
/// the subscripts. An array of one dimension grows to hold a subscript
/// outside its bounds, and the elements between the old ones and the new
/// one are NULL. For an array of more dimensions, a subscript outside the
/// bounds is an error.
///
/// A NULL subscript is the caller's: PostgreSQL's executor fails with
/// `array subscript in assignment must not be null` (SQLSTATE 22004) and
/// does not call this function.
pub(super) fn array_set_element(
    array: ArrayType<'_>,
    indx: &[i32],
    value: ArrayElement<'_>,
) -> Result<Value> {
    let n_subscripts = indx.len();
    let wrong_number = || {
        ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "wrong number of array subscripts",
        )
    };
    if n_subscripts == 0 || n_subscripts > MAXDIM {
        return Err(wrong_number());
    }
    let ndim = array.ndim();
    let elemtype = array.elemtype();

    // If the array is empty, create a new array of one element whose lower
    // bounds are the subscripts.
    if ndim == 0 {
        let dim = &[1; MAXDIM][..n_subscripts];
        array_check_bounds(dim, indx)?;
        return form::encode(elemtype, dim, indx, false, std::iter::once(value));
    }
    if ndim != n_subscripts {
        return Err(wrong_number());
    }

    let mut dim = [0; MAXDIM];
    let mut lb = [0; MAXDIM];
    dim[..ndim].copy_from_slice(array.dims());
    lb[..ndim].copy_from_slice(array.lbound());
    let mut newhasnulls = array.hasnull() || value.is_null();
    let mut addedbefore = 0;
    let mut addedafter = 0;

    // Check subscripts. PostgreSQL assumes that dim[i] + lb[i] does not
    // overflow, and it wraps when it does: see past_bound. The new lengths
    // are computed with checks.
    if ndim == 1 {
        if indx[0] < lb[0] {
            addedbefore = lb[0].checked_sub(indx[0]).ok_or_else(array_size_exceeded)?;
            dim[0] = dim[0]
                .checked_add(addedbefore)
                .ok_or_else(array_size_exceeded)?;
            lb[0] = indx[0];
            if addedbefore > 1 {
                // The elements in the gap are NULL.
                newhasnulls = true;
            }
        }
        if indx[0] >= past_bound(dim[0], lb[0]) {
            addedafter = indx[0]
                .checked_sub(past_bound(dim[0], lb[0]))
                .and_then(|added| added.checked_add(1))
                .ok_or_else(array_size_exceeded)?;
            dim[0] = dim[0]
                .checked_add(addedafter)
                .ok_or_else(array_size_exceeded)?;
            if addedafter > 1 {
                newhasnulls = true;
            }
        }
    } else {
        // An array of more dimensions cannot grow, because the result
        // would not be a rectangle.
        for i in 0..ndim {
            if indx[i] < lb[i] || indx[i] >= past_bound(dim[i], lb[i]) {
                return Err(ereport(
                    ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                    "array subscript out of range",
                ));
            }
        }
    }
    let (dim, lb) = (&dim[..ndim], &lb[..ndim]);

    // This checks for overflow of the array dimensions.
    let newnitems = array_get_n_items(dim)? as usize;
    array_check_bounds(dim, lb)?;

    let oldnitems = array.nitems();
    // The position of the new element, and of the first old element.
    let (offset, oldstart) = if addedbefore > 0 {
        (0, addedbefore as usize)
    } else if addedafter > 0 {
        (newnitems - 1, 0)
    } else {
        (array_get_offset(dim, lb, indx) as usize, 0)
    };
    let mut old = array.iter();
    form::encode(
        elemtype,
        dim,
        lb,
        newhasnulls,
        (0..newnitems).map(move |i| {
            let element = if i >= oldstart && i - oldstart < oldnitems {
                old.next().expect("the array has this element")
            } else {
                ArrayElement::Null
            };
            if i == offset {
                value
            } else {
                element
            }
        }),
    )
}

/// `construct_array`: an array of one dimension with the lower bound 1 and
/// the elements `elems`, none of which is NULL. An array of no elements has
/// no dimension.
pub(crate) fn construct_array(elems: &[Value], elmtype: Oid) -> Result<Value> {
    assert!(
        elems.iter().all(|elem| !matches!(elem, Value::Null)),
        "construct_array takes no NULL"
    );
    construct_md_array(elems, &[elems.len() as i32], &[1], elmtype)
}

/// `construct_md_array`: an array with the lengths `dims`, the lower bounds
/// `lbs` and the elements `elems` in the order of storage. A `Value::Null`
/// is a NULL element. The array has a null bitmap only when it has a NULL
/// element. An array of no elements has no dimension.
///
/// `elems` can have more values than the array has elements: the rest is
/// not used.
pub(crate) fn construct_md_array(
    elems: &[Value],
    dims: &[i32],
    lbs: &[i32],
    elmtype: Oid,
) -> Result<Value> {
    construct_md_array_of(elems.iter().map(ArrayElement::of), dims, lbs, elmtype)
}

/// [construct_md_array] from elements that can borrow their bytes from
/// another array.
pub(super) fn construct_md_array_of<'e>(
    elems: impl Iterator<Item = ArrayElement<'e>> + Clone,
    dims: &[i32],
    lbs: &[i32],
    elmtype: Oid,
) -> Result<Value> {
    let ndims = dims.len();
    if ndims > MAXDIM {
        return Err(too_many_dimensions(ndims));
    }
    // This checks for overflow of the array dimensions.
    let nelems = array_get_n_items(dims)? as usize;
    array_check_bounds(dims, lbs)?;

    // A fast track for empty arrays.
    if nelems == 0 {
        return Ok(construct_empty_array(elmtype));
    }
    form::encode(elmtype, dims, lbs, false, elems.take(nelems))
}

/// `deconstruct_array`: the elements of an array in the order of storage. A
/// NULL element is `Value::Null`.
pub(crate) fn deconstruct_array(array: ArrayType<'_>) -> Vec<Value> {
    array.iter().map(ArrayElement::to_value).collect()
}

/// PostgreSQL's `ArrayBuildState`: the elements of an array of one
/// dimension that a caller makes one element at a time.
pub(crate) struct ArrayBuildState {
    element_type: Oid,
    dvalues: Vec<Value>,
}

impl ArrayBuildState {
    /// The number of elements so far (`nelems`).
    pub(super) fn nelems(&self) -> usize {
        self.dvalues.len()
    }

    /// [accum_array_result] on a state that exists.
    pub(super) fn accum(&mut self, dvalue: Value) -> Result<()> {
        // PostgreSQL doubles its buffer of values when it is full, from 8
        // or 64 values. It fails when the new buffer would be larger than
        // MaxAllocSize, which is at this number of values.
        const MOST_VALUES: usize = 1 << 26;
        if self.dvalues.len() >= MOST_VALUES {
            return Err(ereport(
                ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                format!("array size exceeds the maximum allowed ({MAX_ALLOC_SIZE})"),
            ));
        }
        self.dvalues.push(dvalue);
        Ok(())
    }
}

/// `initArrayResult`: a state with no elements for an array whose elements
/// have the type `element_type`.
pub(super) fn init_array_result(element_type: Oid) -> ArrayBuildState {
    ArrayBuildState {
        element_type,
        dvalues: Vec::new(),
    }
}

/// `accumArrayResult`: adds the element `dvalue`, which can be
/// `Value::Null`, to the state. `astate` is None at the first call.
pub(super) fn accum_array_result(
    astate: Option<ArrayBuildState>,
    dvalue: Value,
    element_type: Oid,
) -> Result<ArrayBuildState> {
    let mut astate = astate.unwrap_or_else(|| init_array_result(element_type));
    assert!(astate.element_type == element_type);
    astate.accum(dvalue)?;
    Ok(astate)
}

/// `makeArrayResult`: the array of one dimension with the elements of the
/// state and the lower bound 1, or the empty array.
pub(super) fn make_array_result(astate: &ArrayBuildState) -> Result<Value> {
    // If no elements were presented, we want to create an empty array.
    let dims = [astate.dvalues.len() as i32];
    let ndims = usize::from(!astate.dvalues.is_empty());
    make_md_array_result(astate, &dims[..ndims], &[1][..ndims])
}

/// `makeMdArrayResult`: the array with the elements of the state, the
/// lengths `dims` and the lower bounds `lbs`. The state must have as many
/// elements as the dimensions need.
pub(super) fn make_md_array_result(
    astate: &ArrayBuildState,
    dims: &[i32],
    lbs: &[i32],
) -> Result<Value> {
    construct_md_array(&astate.dvalues, dims, lbs, astate.element_type)
}

/// PostgreSQL's `ArrayBuildStateArr`: the sub-arrays of an array that a
/// caller makes one sub-array at a time. The result has one dimension more
/// than the sub-arrays.
pub(crate) struct ArrayBuildStateArr {
    array_type: Oid,
    element_type: Oid,
    /// The stored form of each sub-array.
    arrays: Vec<Vec<u8>>,
    /// The dimensions of the result. `dims[0]` is the number of sub-arrays.
    ndims: usize,
    dims: [i32; MAXDIM],
    lbs: [i32; MAXDIM],
    /// The number of elements of all the sub-arrays.
    nitems: usize,
    /// Whether a sub-array had a null bitmap.
    hasnull: bool,
}

/// `initArrayResultArr`: a state with no sub-arrays for an array of the
/// type `array_type`. `element_type` is the type of the elements, or
/// `InvalidOid` to find it in the catalog.
pub(super) fn init_array_result_arr(
    session: &dyn Session,
    array_type: Oid,
    element_type: Oid,
) -> Result<ArrayBuildStateArr> {
    let mut element_type = element_type;
    // Lookup element type, unless element_type already provided.
    if element_type == INVALID_OID {
        element_type = get_element_type(session, array_type)?;
        if element_type == INVALID_OID {
            return Err(ereport(
                ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "data type {} is not an array type",
                    format_type_be(session, array_type)?
                ),
            ));
        }
    }
    Ok(ArrayBuildStateArr {
        array_type,
        element_type,
        arrays: Vec::new(),
        ndims: 0,
        dims: [0; MAXDIM],
        lbs: [0; MAXDIM],
        nitems: 0,
        hasnull: false,
    })
}

/// `accumArrayResultArr`: adds the sub-array `dvalue` to the state.
/// `astate` is None at the first call. The sub-array cannot be NULL or
/// empty, and each sub-array must have the dimensions and the bounds of the
/// first.
fn accum_array_result_arr(
    session: &dyn Session,
    astate: Option<ArrayBuildStateArr>,
    dvalue: &Value,
    array_type: Oid,
) -> Result<ArrayBuildStateArr> {
    // The check of a NULL comes before the lookup of the element type, as
    // in PostgreSQL.
    if matches!(dvalue, Value::Null) {
        return Err(null_array());
    }
    let mut astate = match astate {
        Some(astate) => {
            assert!(astate.array_type == array_type);
            astate
        }
        None => init_array_result_arr(session, array_type, INVALID_OID)?,
    };
    astate.accum(dvalue)?;
    Ok(astate)
}

impl ArrayBuildStateArr {
    /// [accum_array_result_arr] on a state that exists.
    pub(super) fn accum(&mut self, dvalue: &Value) -> Result<()> {
        let astate = self;
        // We disallow accumulating null subarrays. Another plausible
        // definition is to ignore them, but callers that want that can just
        // skip calling this function.
        if matches!(dvalue, Value::Null) {
            return Err(null_array());
        }
        let arg = ArrayType::from_datum(dvalue);

        let ndims = arg.ndim();
        let newnitems = astate.nitems + arg.nitems();
        if newnitems > MAX_ARRAY_SIZE {
            return Err(array_size_exceeded());
        }

        if astate.ndims == 0 {
            // First input; check and save the dimensions.
            if ndims == 0 {
                return Err(ereport(
                    ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                    "cannot accumulate empty arrays",
                ));
            }
            if ndims + 1 > MAXDIM {
                return Err(too_many_dimensions(ndims + 1));
            }
            // The output array will have n+1 dimensions, with the ones after
            // the first matching the input's dimensions.
            astate.ndims = ndims + 1;
            astate.dims[0] = 0;
            astate.dims[1..=ndims].copy_from_slice(arg.dims());
            astate.lbs[0] = 1;
            astate.lbs[1..=ndims].copy_from_slice(arg.lbound());
        } else {
            // Second or later input: must match first input's dimensionality.
            let ndims_match = astate.ndims == ndims + 1;
            if !ndims_match
                || astate.dims[1..=ndims] != *arg.dims()
                || astate.lbs[1..=ndims] != *arg.lbound()
            {
                return Err(ereport(
                    ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                    "cannot accumulate arrays of different dimensionality",
                ));
            }
        }

        astate.hasnull |= arg.hasnull();
        astate.arrays.push(arg.as_bytes().to_vec());
        astate.nitems = newnitems;
        astate.dims[0] += 1;
        Ok(())
    }
}

/// `makeArrayResultArr`: the array of the sub-arrays of the state, or the
/// empty array when the state has none.
pub(super) fn make_array_result_arr(astate: &ArrayBuildStateArr) -> Result<Value> {
    if astate.ndims == 0 {
        // No inputs, return empty array.
        return Ok(construct_empty_array(astate.element_type));
    }
    let dims = &astate.dims[..astate.ndims];
    let lbs = &astate.lbs[..astate.ndims];
    // Check for overflow of the array dimensions.
    array_get_n_items(dims)?;
    array_check_bounds(dims, lbs)?;
    form::encode(
        astate.element_type,
        dims,
        lbs,
        astate.hasnull,
        astate
            .arrays
            .iter()
            .flat_map(|bytes| ArrayType::from_bytes(bytes).iter()),
    )
}

/// PostgreSQL's `ArrayBuildStateAny`: an [ArrayBuildState] when the values
/// to collect are not arrays, and an [ArrayBuildStateArr] when they are.
pub(crate) enum ArrayBuildStateAny {
    Scalar(ArrayBuildState),
    Array(ArrayBuildStateArr),
}

/// `initArrayResultAny`: a state for values of the type `input_type`.
pub(crate) fn init_array_result_any(
    session: &dyn Session,
    input_type: Oid,
) -> Result<ArrayBuildStateAny> {
    // A type with no array type of its own is an array type, or the next
    // function fails.
    Ok(if get_array_type(session, input_type)? == INVALID_OID {
        ArrayBuildStateAny::Array(init_array_result_arr(session, input_type, INVALID_OID)?)
    } else {
        ArrayBuildStateAny::Scalar(init_array_result(input_type))
    })
}

/// `accumArrayResultAny`: adds the value `dvalue` to the state. `astate` is
/// None at the first call.
pub(crate) fn accum_array_result_any(
    session: &dyn Session,
    astate: Option<ArrayBuildStateAny>,
    dvalue: &Value,
    input_type: Oid,
) -> Result<ArrayBuildStateAny> {
    let astate = match astate {
        Some(astate) => astate,
        None => init_array_result_any(session, input_type)?,
    };
    Ok(match astate {
        ArrayBuildStateAny::Scalar(scalarstate) => ArrayBuildStateAny::Scalar(accum_array_result(
            Some(scalarstate),
            dvalue.clone(),
            input_type,
        )?),
        ArrayBuildStateAny::Array(arraystate) => ArrayBuildStateAny::Array(accum_array_result_arr(
            session,
            Some(arraystate),
            dvalue,
            input_type,
        )?),
    })
}

/// `makeArrayResultAny`: the array of the values of the state.
pub(crate) fn make_array_result_any(astate: &ArrayBuildStateAny) -> Result<Value> {
    match astate {
        ArrayBuildStateAny::Scalar(scalarstate) => make_array_result(scalarstate),
        ArrayBuildStateAny::Array(arraystate) => make_array_result_arr(arraystate),
    }
}

/// The index of the dimension that a user names with the number `reqdim`,
/// which counts from 1. None when the array has no such dimension.
fn requested_dimension(v: &ArrayType<'_>, reqdim: i32) -> Option<usize> {
    if reqdim <= 0 || reqdim as usize > v.ndim() {
        return None;
    }
    Some(reqdim as usize - 1)
}

/// The equality function of the type `element_type`, from the type cache.
pub(super) fn equality_function<'a>(call: &Call<'a>, element_type: Oid) -> Result<FmgrInfo<'a>> {
    equality_function_with_collation(call, element_type, call.collation())
}

/// [equality_function] that compares in the collation `collation`.
pub(super) fn equality_function_with_collation<'a>(
    call: &Call<'a>,
    element_type: Oid,
    collation: Oid,
) -> Result<FmgrInfo<'a>> {
    let typentry = lookup_type_cache(call.session(), element_type)?;
    if typentry.eq_opr_func == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "could not identify an equality operator for type {}",
                format_type_be(call.session(), element_type)?
            ),
        ));
    }
    Ok(FmgrInfo::new(call, typentry.eq_opr_func, collation))
}

/// Whether the equality function says that two elements, which are not
/// NULL, are equal. A NULL result counts as not equal.
pub(super) fn elements_equal(
    eq: &FmgrInfo<'_>,
    elt1: ArrayElement<'_>,
    elt2: ArrayElement<'_>,
) -> Result<bool> {
    let result = eq.call(&[elt1.to_value(), elt2.to_value()])?;
    Ok(!matches!(result, Value::Null) && datum::get_bool(&result))
}

/// The comparison function of the type of the type cache entry `typentry`.
fn comparison_function<'a>(call: &Call<'a>, typentry: &TypeCacheEntry) -> Result<FmgrInfo<'a>> {
    if typentry.cmp_proc == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "could not identify a comparison function for type {}",
                format_type_be(call.session(), typentry.type_id)?
            ),
        ));
    }
    Ok(FmgrInfo::new(call, typentry.cmp_proc, call.collation()))
}

/// The result of the comparison function on two values that are not NULL.
fn compare_elements(cmp: &FmgrInfo<'_>, elt1: Value, elt2: Value) -> Result<i32> {
    let result = cmp.call(&[elt1, elt2])?;
    assert!(
        !matches!(result, Value::Null),
        "a comparison function returned NULL"
    );
    Ok(datum::get_int32(&result))
}

fn different_element_types() -> LimboError {
    ereport(
        ERRCODE_DATATYPE_MISMATCH,
        "cannot compare arrays of different element types",
    )
}

/// The subscripts, counted from zero, of the element at the position
/// `offset` of an array with the lengths `dim`.
fn subscripts_of(mut offset: usize, dim: &[i32]) -> [i32; MAXDIM] {
    let mut indx = [0; MAXDIM];
    for i in (0..dim.len()).rev() {
        let length = dim[i] as usize;
        indx[i] = (offset % length) as i32;
        offset /= length;
    }
    indx
}

fn too_many_dimensions(ndims: usize) -> LimboError {
    ereport(
        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        format!("number of array dimensions ({ndims}) exceeds the maximum allowed ({MAXDIM})"),
    )
}

/// The text of an element. The bytes are those of the text of the array,
/// with ASCII bytes removed, so they are UTF-8.
fn element_text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).expect("the text of an array is UTF-8")
}

/// `scanner_isspace` of `scansup.c`: the whitespace of the SQL scanner.
pub(super) fn scanner_isspace(ch: u8) -> bool {
    matches!(ch, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// The delimiter of the elements of a type (`pg_type.typdelim`) as a byte.
fn delimiter(typdelim: char) -> u8 {
    u8::try_from(typdelim).expect("a delimiter is one byte")
}

/// `construct_empty_array`: the array of no elements, which has no
/// dimension.
pub(crate) fn construct_empty_array(elmtype: Oid) -> Value {
    form::encode(elmtype, &[], &[], false, std::iter::empty())
        .expect("an empty array is not too large")
}

/// The subscript after the last one of a dimension with the length `dim`
/// and the lower bound `lb`: C's `dim + lb`.
///
/// PostgreSQL adds the two with the wrapping arithmetic of `-fwrapv`. The
/// sum wraps for an array whose upper bound is the largest integer, which
/// `array_prepend` can make. Each bound check of PostgreSQL then takes the
/// dimension to end before its start, and so do the checks here.
fn past_bound(dim: i32, lb: i32) -> i32 {
    dim.wrapping_add(lb)
}

/// The upper bound of a dimension: C's `dim + lb - 1`, which wraps as
/// [past_bound] does.
fn upper_bound(dim: i32, lb: i32) -> i32 {
    past_bound(dim, lb).wrapping_sub(1)
}

fn null_array() -> LimboError {
    ereport(
        ERRCODE_NULL_VALUE_NOT_ALLOWED,
        "cannot accumulate null arrays",
    )
}
