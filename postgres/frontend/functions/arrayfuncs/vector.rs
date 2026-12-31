//! The functions of the types `int2vector` (`src/backend/utils/adt/int.c`)
//! and `oidvector` (`oid.c`, with the comparison function of `nbtcompare.c`
//! and the hash functions of `hashfunc.c`).
//!
//! A value of these types is an array of one dimension with the lower
//! bound 0 and no null bitmap, of `int2` or of `oid`. It has the stored
//! form of an array. The text of a vector is its numbers with spaces
//! between them, and not the text of an array.

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use super::form::encode;
use super::{array_recv_internal, array_send, getarg_arraytype, strtol, ArrayElement, ArrayType};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATATYPE_MISMATCH, ERRCODE_INVALID_BINARY_REPRESENTATION,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::hashfn::{hash_bytes, hash_bytes_extended};
use crate::functions::lsyscache::{INT2OID, OIDOID};
use crate::functions::numutils::{isspace, uint32in_subr};

/// `int2vectorin`: the vector of a text such as `1 2 3`.
pub(super) fn int2vectorin(call: &Call<'_>) -> Result<Value> {
    let string = call.cstring(0);
    let bytes = string.as_bytes();
    let mut pos = 0;
    let mut values = Vec::new();
    loop {
        while bytes.get(pos).is_some_and(|byte| isspace(*byte)) {
            pos += 1;
        }
        if pos == bytes.len() {
            break;
        }
        // The errors show the text from the number that is wrong.
        let int_string = &string[pos..];
        let (l, end) = strtol(&bytes[pos..]);
        if end == 0 {
            return Err(invalid_input_syntax("smallint", int_string));
        }
        let Ok(value) = i16::try_from(l) else {
            return Err(out_of_range("smallint", int_string));
        };
        pos += end;
        if bytes.get(pos).is_some_and(|byte| *byte != b' ') {
            return Err(invalid_input_syntax("smallint", int_string));
        }
        values.push(ArrayElement::Integer(i64::from(value)));
    }
    encode(
        INT2OID,
        &[values.len() as i32],
        &[0],
        false,
        values.iter().copied(),
    )
}

/// `int2vectorout`: the numbers of the vector with a space between them.
pub(super) fn int2vectorout(call: &Call<'_>) -> Result<Value> {
    let int2_array = getarg_arraytype(call, 0);
    check_valid_vector(&int2_array, INT2OID, "int2vector")?;
    let numbers: Vec<String> = int2_array
        .iter()
        .map(|element| element.integer().to_string())
        .collect();
    Ok(datum::cstring(numbers.join(" ")))
}

/// `int2vectorrecv`: the vector of the binary form of an array of `int2`.
pub(super) fn int2vectorrecv(call: &Call<'_>) -> Result<Value> {
    let result = array_recv_internal(call, call.bytea(0), INT2OID, -1)?;
    check_received_vector(&result, INT2OID, "int2vector")?;
    Ok(result)
}

/// `int2vectorsend`: the binary form of the vector, which is that of an
/// array.
pub(super) fn int2vectorsend(call: &Call<'_>) -> Result<Value> {
    array_send(call)
}

/// `oidvectorin`: the vector of a text such as `1 2 3`.
pub(super) fn oidvectorin(call: &Call<'_>) -> Result<Value> {
    let string = call.cstring(0);
    let bytes = string.as_bytes();
    let mut pos = 0;
    let mut values = Vec::new();
    loop {
        while bytes.get(pos).is_some_and(|byte| isspace(*byte)) {
            pos += 1;
        }
        if pos == bytes.len() {
            break;
        }
        let (value, end) = uint32in_subr(&string[pos..], "oid")?;
        pos += end;
        values.push(ArrayElement::Integer(i64::from(value)));
    }
    encode(
        OIDOID,
        &[values.len() as i32],
        &[0],
        false,
        values.iter().copied(),
    )
}

/// `oidvectorout`: the numbers of the vector with a space between them.
pub(super) fn oidvectorout(call: &Call<'_>) -> Result<Value> {
    let oid_array = getarg_arraytype(call, 0);
    check_valid_vector(&oid_array, OIDOID, "oidvector")?;
    let numbers: Vec<String> = oid_array
        .iter()
        .map(|element| element.integer().to_string())
        .collect();
    Ok(datum::cstring(numbers.join(" ")))
}

/// `oidvectorrecv`: the vector of the binary form of an array of `oid`.
pub(super) fn oidvectorrecv(call: &Call<'_>) -> Result<Value> {
    let result = array_recv_internal(call, call.bytea(0), OIDOID, -1)?;
    check_received_vector(&result, OIDOID, "oidvector")?;
    Ok(result)
}

/// `oidvectorsend`: the binary form of the vector, which is that of an
/// array.
pub(super) fn oidvectorsend(call: &Call<'_>) -> Result<Value> {
    array_send(call)
}

/// `oidvectoreq`.
pub(super) fn oidvectoreq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? == 0))
}

/// `oidvectorne`.
pub(super) fn oidvectorne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? != 0))
}

/// `oidvectorlt`.
pub(super) fn oidvectorlt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? < 0))
}

/// `oidvectorle`.
pub(super) fn oidvectorle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? <= 0))
}

/// `oidvectorge`.
pub(super) fn oidvectorge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? >= 0))
}

/// `oidvectorgt`.
pub(super) fn oidvectorgt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(oidvector_cmp(call)? > 0))
}

/// `btoidvectorcmp` of `nbtcompare.c`: the order of two vectors. The
/// shorter vector is first, and then the first oid that differs decides.
pub(super) fn btoidvectorcmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(oidvector_cmp(call)?))
}

/// The result of [btoidvectorcmp] as an integer.
fn oidvector_cmp(call: &Call<'_>) -> Result<i32> {
    let a = getarg_arraytype(call, 0);
    let b = getarg_arraytype(call, 1);
    check_valid_vector(&a, OIDOID, "oidvector")?;
    check_valid_vector(&b, OIDOID, "oidvector")?;

    // We arbitrarily choose to sort first by vector length.
    if a.nitems() != b.nitems() {
        return Ok(a.dims()[0] - b.dims()[0]);
    }
    for (a, b) in a.iter().zip(b.iter()) {
        let (a, b) = (a.integer(), b.integer());
        if a != b {
            return Ok(if a > b { 1 } else { -1 });
        }
    }
    Ok(0)
}

/// `hashoidvector` of `hashfunc.c`.
pub(super) fn hashoidvector(call: &Call<'_>) -> Result<Value> {
    let key = getarg_arraytype(call, 0);
    check_valid_vector(&key, OIDOID, "oidvector")?;
    Ok(datum::int32(hash_bytes(&oid_bytes(&key)) as i32))
}

/// `hashoidvectorextended` of `hashfunc.c`: the 64-bit hash with the seed
/// of the second argument.
pub(super) fn hashoidvectorextended(call: &Call<'_>) -> Result<Value> {
    let key = getarg_arraytype(call, 0);
    check_valid_vector(&key, OIDOID, "oidvector")?;
    let seed = call.int64(1) as u64;
    Ok(datum::int64(
        hash_bytes_extended(&oid_bytes(&key), seed) as i64
    ))
}

/// The oids of a vector as PostgreSQL has them in memory, which is what it
/// hashes.
// FIXME(pg-platform): PostgreSQL hashes the bytes of the `Oid` values in
// the byte order of the machine. These are the bytes of a little-endian
// machine, so the hash is that of PostgreSQL on such a machine. A
// big-endian PostgreSQL gives another hash for the same vector.
fn oid_bytes(key: &ArrayType<'_>) -> Vec<u8> {
    key.iter()
        .flat_map(|element| (element.integer() as u32).to_le_bytes())
        .collect()
}

/// `check_valid_int2vector` and `check_valid_oidvector`: fails for an array
/// that is not a vector. A cast from an array type can give such a value.
/// `check_valid_oidvector` of `oid.c`.
pub(crate) fn check_valid_oidvector(array: &ArrayType<'_>) -> Result<()> {
    check_valid_vector(array, OIDOID, "oidvector")
}

fn check_valid_vector(array: &ArrayType<'_>, elemtype: Oid, typname: &str) -> Result<()> {
    if array.ndim() != 1 || array.hasnull() || array.elemtype() != elemtype {
        return Err(ereport(
            ERRCODE_DATATYPE_MISMATCH,
            format!("array is not a valid {typname}"),
        ));
    }
    Ok(())
}

/// The check of `int2vectorrecv` and `oidvectorrecv` on the array that
/// `array_recv` made.
fn check_received_vector(result: &Value, elemtype: Oid, typname: &str) -> Result<()> {
    let result = ArrayType::from_datum(result);
    if result.ndim() != 1
        || result.hasnull()
        || result.elemtype() != elemtype
        || result.lbound()[0] != 0
    {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            format!("invalid {typname} data"),
        ));
    }
    Ok(())
}

fn invalid_input_syntax(typname: &str, s: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {typname}: \"{s}\""),
    )
}

fn out_of_range(typname: &str, s: &str) -> LimboError {
    ereport(
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        format!("value \"{s}\" is out of range for type {typname}"),
    )
}
