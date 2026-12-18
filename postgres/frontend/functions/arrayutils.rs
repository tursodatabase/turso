//! Ports of the functions of `src/backend/utils/adt/arrayutils.c`: the
//! arithmetic on the dimensions of an array that the array functions share.
//!
//! A function here has the name of its C function, in snake case. A C
//! function takes the number of dimensions and pointers. The function here
//! takes slices, and the number of dimensions is their length.

use turso_core::Result;

use crate::functions::arrayfuncs::ArrayType;
use crate::functions::error::{
    ereport, ERRCODE_ARRAY_ELEMENT_ERROR, ERRCODE_ARRAY_SUBSCRIPT_ERROR,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::lsyscache::CSTRINGOID;
use crate::functions::numutils::pg_strtoint32;

/// `MAXDIM`: the largest number of dimensions of an array.
pub(super) const MAXDIM: usize = 6;

/// `MaxAllocSize`: the largest size in bytes of one value.
pub(super) const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;

/// `MaxArraySize`: the largest number of elements of an array. PostgreSQL
/// derives it from `MaxAllocSize` and the size of a pointer.
pub(super) const MAX_ARRAY_SIZE: usize = MAX_ALLOC_SIZE / 8;

/// `ArrayGetOffset`: the position, in the order of storage, of the element
/// with the subscripts `indx` in an array with the lengths `dim` and the
/// lower bounds `lb`. The last subscript varies fastest.
pub(super) fn array_get_offset(dim: &[i32], lb: &[i32], indx: &[i32]) -> i32 {
    let mut scale = 1;
    let mut offset = 0;
    for i in (0..dim.len()).rev() {
        offset += (indx[i] - lb[i]) * scale;
        scale *= dim[i];
    }
    offset
}

/// `ArrayGetNItems`: the number of elements of an array with the lengths
/// `dims`. Fails when the number is more than [MAX_ARRAY_SIZE].
pub(super) fn array_get_n_items(dims: &[i32]) -> Result<i32> {
    if dims.is_empty() {
        return Ok(0);
    }
    let mut ret: i32 = 1;
    for dim in dims {
        // A negative length means that the upper bound minus the lower
        // bound overflowed.
        if *dim < 0 {
            return Err(array_size_exceeded());
        }
        let prod = i64::from(ret) * i64::from(*dim);
        ret = i32::try_from(prod).map_err(|_| array_size_exceeded())?;
    }
    assert!(ret >= 0);
    if ret as usize > MAX_ARRAY_SIZE {
        return Err(array_size_exceeded());
    }
    Ok(ret)
}

/// The error of an array that has more than [MAX_ARRAY_SIZE] elements.
pub(super) fn array_size_exceeded() -> turso_core::LimboError {
    ereport(
        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        format!("array size exceeds the maximum allowed ({MAX_ARRAY_SIZE})"),
    )
}

/// `ArrayCheckBounds`: fails when a lower bound is so large that the upper
/// bound does not fit in an `int`.
pub(super) fn array_check_bounds(dims: &[i32], lb: &[i32]) -> Result<()> {
    for (dim, lb) in dims.iter().zip(lb) {
        if dim.checked_add(*lb).is_none() {
            return Err(ereport(
                ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                format!("array lower bound is too large: {lb}"),
            ));
        }
    }
    Ok(())
}

/// `mda_get_range`: the length of each dimension of the part of an array
/// from the subscripts `st` to the subscripts `endp`.
pub(super) fn mda_get_range(span: &mut [i32], st: &[i32], endp: &[i32]) {
    for i in 0..span.len() {
        span[i] = endp[i] - st[i] + 1;
    }
}

/// `ArrayGetIntegerTypmods`: the integers of a `cstring[]` that holds the
/// modifiers of a type name, such as the `10,2` of `numeric(10,2)`.
pub(super) fn array_get_integer_typmods(arr: ArrayType<'_>) -> Result<Vec<i32>> {
    if arr.elemtype() != CSTRINGOID {
        return Err(ereport(
            ERRCODE_ARRAY_ELEMENT_ERROR,
            "typmod array must be type cstring[]",
        ));
    }
    if arr.ndim() != 1 {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "typmod array must be one-dimensional",
        ));
    }
    if arr.contains_nulls() {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "typmod array must not contain nulls",
        ));
    }
    arr.iter()
        .map(|element| pg_strtoint32(element.text()))
        .collect()
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::functions::arrayfuncs::{construct_empty_array, construct_md_array};
    use crate::functions::datum;
    use crate::functions::lsyscache::INT4OID;
    use turso_core::{LimboError, Value};

    fn error<T: std::fmt::Debug>(result: Result<T>) -> (&'static str, String) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// `'{text}'::cstring[]`, for a text that has only numbers and commas:
    /// the argument of a type modifier input function.
    pub(in crate::functions) fn typmod_array(text: &str) -> Value {
        if text.is_empty() {
            return construct_empty_array(CSTRINGOID);
        }
        let values: Vec<Value> = text.split(',').map(datum::cstring).collect();
        construct_md_array(&values, &[values.len() as i32], &[1], CSTRINGOID).unwrap()
    }

    /// `'{{text}}'::cstring[]` and `'{text,NULL}'::cstring[]`: two arrays
    /// that each type modifier input function refuses, with the errors.
    pub(in crate::functions) fn refused_typmod_arrays() -> [(Value, (&'static str, String)); 2] {
        let two_dimensions =
            construct_md_array(&[datum::cstring("1")], &[1, 1], &[1, 1], CSTRINGOID).unwrap();
        let null = construct_md_array(&[datum::cstring("1"), Value::Null], &[2], &[1], CSTRINGOID)
            .unwrap();
        [
            (
                two_dimensions,
                ("2202E", "typmod array must be one-dimensional".to_string()),
            ),
            (
                null,
                ("22004", "typmod array must not contain nulls".to_string()),
            ),
        ]
    }

    #[test]
    fn offsets() {
        // `select (array[[1,2,3],[4,5,6]])[2][1]` is the element 3 from 0.
        assert_eq!(array_get_offset(&[2, 3], &[1, 1], &[2, 1]), 3);
        assert_eq!(array_get_offset(&[2, 3], &[-1, 5], &[0, 7]), 5);
        assert_eq!(array_get_offset(&[4], &[0], &[3]), 3);
    }

    // `select array_fill(7, array[65536, 65536])` and
    // `select array_fill(7, array[1], array[2147483647])` on PostgreSQL 18.
    #[test]
    fn sizes_and_bounds() {
        assert_eq!(array_get_n_items(&[]).unwrap(), 0);
        assert_eq!(array_get_n_items(&[2, 3, 4]).unwrap(), 24);
        assert_eq!(array_get_n_items(&[5, 0]).unwrap(), 0);
        assert_eq!(array_get_n_items(&[134217727]).unwrap(), 134217727);
        let exceeded = (
            "54000",
            "array size exceeds the maximum allowed (134217727)".to_string(),
        );
        assert_eq!(error(array_get_n_items(&[134217728])), exceeded);
        assert_eq!(error(array_get_n_items(&[65536, 65536])), exceeded);
        assert_eq!(error(array_get_n_items(&[-1])), exceeded);
        array_check_bounds(&[1], &[2147483646]).unwrap();
        assert_eq!(
            error(array_check_bounds(&[1], &[2147483647])),
            (
                "54000",
                "array lower bound is too large: 2147483647".to_string()
            )
        );
    }

    #[test]
    fn gets_the_span_of_a_range() {
        let mut span = [0; 2];
        mda_get_range(&mut span, &[1, 2], &[2, 3]);
        assert_eq!(span, [2, 2]);
    }

    // The errors of `select '1'::numeric(1,null)` and the like come from
    // the grammar on PostgreSQL, so these messages are those of the C code.
    #[test]
    fn typmods() {
        let cstrings = |values: &[Value], dims: &[i32]| {
            construct_md_array(values, dims, &vec![1; dims.len()], CSTRINGOID).unwrap()
        };
        let array = cstrings(&[datum::cstring("10"), datum::cstring("2")], &[2]);
        assert_eq!(
            array_get_integer_typmods(ArrayType::from_datum(&array)).unwrap(),
            [10, 2]
        );
        let array = cstrings(&[datum::cstring("10"), Value::Null], &[2]);
        assert_eq!(
            error(array_get_integer_typmods(ArrayType::from_datum(&array))),
            ("22004", "typmod array must not contain nulls".to_string())
        );
        let array = cstrings(&[datum::cstring("10")], &[1, 1]);
        assert_eq!(
            error(array_get_integer_typmods(ArrayType::from_datum(&array))),
            ("2202E", "typmod array must be one-dimensional".to_string())
        );
        let array = construct_md_array(&[datum::int32(1)], &[1], &[1], INT4OID).unwrap();
        assert_eq!(
            error(array_get_integer_typmods(ArrayType::from_datum(&array))),
            ("2202E", "typmod array must be type cstring[]".to_string())
        );
        let array = cstrings(&[datum::cstring("x")], &[1]);
        assert_eq!(
            error(array_get_integer_typmods(ArrayType::from_datum(&array))),
            (
                "22P02",
                "invalid input syntax for type integer: \"x\"".to_string()
            )
        );
    }
}
