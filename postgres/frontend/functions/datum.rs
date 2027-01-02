//! The stored form of each PostgreSQL type: which engine value holds a value
//! of the type (PostgreSQL's Datum).
//!
//! The form of a type is the same everywhere: in a register, in a row of a
//! table, in a key of an index and in a constant of a typed expression. A
//! port reads its arguments and writes its result in these forms, so no code
//! converts a value between two forms of one type.
//!
//! The engine does not know what a form means. It moves the value and stores
//! it. Each comparison, each order of an index and each conversion to text is
//! a port that the catalog names: an operator's function, the support
//! function of an operator class, the output function of the type.
//!
//! | Type | Form | Reader | Writer |
//! |------|------|--------|--------|
//! | `bool` | integer 0 or 1 | [get_bool] | [fn@bool] |
//! | `int2`, `int4`, `int8` | integer | [get_int16], [get_int32], [get_int64] | [int16], [int32], [int64] |
//! | `oid` and the `reg*` types, `xid`, `cid` | integer 0 to 4294967295 | [get_oid] | [oid] |
//! | `"char"` | integer 0 to 255, the byte | [get_char] | [fn@char] |
//! | `float4` | float that has the value of an `f32` | [get_float4] | [float4] |
//! | `float8` | float | [get_float8] | [float8] |
//! | `text`, `varchar`, `name`, `cstring` | text | [get_text] | [text], [cstring] |
//! | `bpchar` | text, with the spaces that pad it to its length | [get_text] | [text] |
//! | `bytea` | blob | [get_bytea] | [bytea] |
//! | `numeric` | blob: PostgreSQL's `NumericData` without its varlena header | `numeric::get_numeric` | `numeric::make_result` |
//! | each array type, `int2vector`, `oidvector` | blob: a form byte, the dimensions, the element type, the bounds, the null bitmap and the elements | `arrayfuncs::ArrayType::from_datum` | `arrayfuncs::construct_array`, `arrayfuncs::construct_md_array`, `arrayfuncs::construct_empty_array` |
//! | `inet`, `cidr` | blob: the family, the bits of the netmask and the address | `network::get_inet` | `network::inet` |
//! | `macaddr` | blob of 6 bytes | `mac::get_macaddr` | `mac::macaddr` |
//! | `macaddr8` | blob of 8 bytes | `mac8::get_macaddr8` | `mac8::macaddr8` |
//! | `uuid` | blob of 16 bytes | `uuid::get_uuid` | `uuid::uuid` |
//! | `bit`, `varbit` | blob: the count of bits in 4 bytes, then the bits | `varbit::get_varbit` | `varbit::varbit_datum` |
//!
//! The documentation of the module of a type that is a blob has each byte
//! of the form.
//!
//! # Differences from PostgreSQL's bytes
//!
//! A type has the bytes that PostgreSQL has in a table page, with only the
//! differences in this table. A layout of our own stays only where it is
//! clearly better than PostgreSQL's.
//!
//! | Values | Here | PostgreSQL | Why |
//! |--------|------|------------|-----|
//! | each type of variable length | no varlena header | a header of 1 or 4 bytes before the value | the SQLite record has the length of the value |
//! | integers and types that are an integer here | 0 to 8 bytes, as the value needs | `typlen` bytes | the SQLite record does this for each integer |
//! | `float4` | a float of 8 bytes | 4 bytes | the SQLite record has only floats of 8 bytes. PostgreSQL's form is smaller |
//! | a NaN in a `float4` or `float8` column | one NaN, without a sign | the sign and the bits that the operation gave | the record has one NaN, and all NaNs are equal in PostgreSQL. A NaN in an array or a geometric type has PostgreSQL's bits |
//! | a large value | its bytes, in overflow pages | compressed, or in the TOAST table, when the row has more than about 2 kB and the storage of the column permits it | the engine has overflow pages for a large record. PostgreSQL's form can be smaller |
//! | `name` | a text of its own length | 64 bytes, with zero bytes after the text | smaller: `'id'` is 2 bytes here |
//! | arrays, `int2vector`, `oidvector` | the layout in `arrayfuncs.rs` | `ArrayType` | smaller, and code does not walk over the elements before the one that it needs |
//! | `jsonb` | no varlena header on a number and no alignment padding | both | 1.6 times smaller for an array of decimals |
//! | `pg_node_tree`, such as `pg_attrdef.adbin` | a text of tursopg's typed tree, in the form of `node_text.rs`. For the CHECK of a domain, its SQL text and its oid | a text of PostgreSQL's nodes | the two programs have different trees |
//! | the oid of a user's type, or of a label of an enum | the oid that this database gave it | the oid that the server gave it | the two programs count oids from different numbers |
//!
//! A composite value also has a layout of its own (`rowtypes.rs`), but no
//! table can store one.
//!
//! `tests/type_differential/stored_bytes.rs` compares the stored values with
//! a PostgreSQL server. Its module `layouts` has this table as code, and
//! another difference fails the test. To add one, add its row here, specify
//! its bytes in the module of the type, and add it to `as_tursopg_stores` in
//! `layouts`. The test does not have `pg_node_tree`.
//!
//! A family of ports that adds a type adds the row of the type here and the
//! functions that read and write its form.
//!
//! A function here that reads a form panics on a value of another form. The
//! typer gives each function arguments of the types of its pg_proc row, so
//! another form is a bug, not an error of the user.

use turso_core::alloc::{TursoFromIterator, ALLOC_ERR_MSG};
use turso_core::{Value, ValueBlob};

/// `PG_RETURN_BOOL`.
pub(crate) fn bool(value: bool) -> Value {
    Value::from_i64(i64::from(value))
}

/// What an inverse transition function returns when it took the value out of an `internal` state.
/// C returns the pointer to the state. Here it is only a value that is not NULL, because NULL
/// means that the function cannot take the value out.
pub(super) fn state_pointer() -> Value {
    bool(true)
}

/// `PG_RETURN_INT16`.
pub(crate) fn int16(value: i16) -> Value {
    Value::from_i64(i64::from(value))
}

/// `PG_RETURN_INT32`.
pub(crate) fn int32(value: i32) -> Value {
    Value::from_i64(i64::from(value))
}

/// `PG_RETURN_INT64`.
pub(crate) fn int64(value: i64) -> Value {
    Value::from_i64(value)
}

/// `PG_RETURN_OID`.
pub(crate) fn oid(value: u32) -> Value {
    Value::from_i64(i64::from(value))
}

/// `PG_RETURN_CHAR`: a value of the type `"char"`.
pub(crate) fn char(value: u8) -> Value {
    Value::from_i64(i64::from(value))
}

/// `PG_RETURN_FLOAT4`.
pub(super) fn float4(value: f32) -> Value {
    Value::from_f64(f64::from(value))
}

/// `PG_RETURN_FLOAT8`.
pub(super) fn float8(value: f64) -> Value {
    Value::from_f64(value)
}

/// `PG_RETURN_TEXT_P`.
pub(crate) fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}

/// `PG_RETURN_CSTRING`.
pub(crate) fn cstring(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}

/// `PG_RETURN_BYTEA_P`.
pub(crate) fn bytea(value: Vec<u8>) -> Value {
    blob(value)
}

/// The blob that holds `bytes`, for each type whose form is a blob.
pub(super) fn blob(bytes: Vec<u8>) -> Value {
    // A Value::Blob holds a ValueBlob, which turso_core allocates with its
    // own allocator when it is built with --cfg nightly. In other builds
    // ValueBlob is Vec<u8>: the collect keeps the buffer and cannot fail.
    Value::from_blob(ValueBlob::try_from_iter(bytes).expect(ALLOC_ERR_MSG))
}

/// `DatumGetBool`.
pub(crate) fn get_bool(value: &Value) -> bool {
    match integer(value) {
        0 => false,
        1 => true,
        other => panic!("{other} is not a bool datum"),
    }
}

/// `DatumGetInt16`.
pub(super) fn get_int16(value: &Value) -> i16 {
    i16::try_from(integer(value)).expect("an int2 datum")
}

/// `DatumGetInt32`.
pub(crate) fn get_int32(value: &Value) -> i32 {
    i32::try_from(integer(value)).expect("an int4 datum")
}

/// `DatumGetInt64`.
pub(crate) fn get_int64(value: &Value) -> i64 {
    integer(value)
}

/// `DatumGetObjectId`.
pub(crate) fn get_oid(value: &Value) -> u32 {
    u32::try_from(integer(value)).expect("an oid datum")
}

/// How a type whose form is an integer reads the 32 bits of its 4-byte
/// Datum in PostgreSQL, for the types that a binary-coercible cast of
/// pg_cast (castmethod 'b') connects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Int32Form {
    /// `int4`: an integer -2147483648 to 2147483647.
    Signed,
    /// `oid`, the `reg*` types, `xid` and `cid`: an integer 0 to 4294967295.
    Unsigned,
}

/// The value of a binary-coercible cast of `value` to the type `ty`. It
/// differs from `value` only when `ty` is int4 or an oid type
/// ([int32_form]). A domain over such a type is cast to its base type first,
/// because the domain has the form of its base type.
pub(crate) fn relabel(value: &Value, ty: turso_pg_catalog::Oid) -> Value {
    match (int32_form(ty), value) {
        (Some(form), value) if !matches!(value, Value::Null) => relabel_int32(value, form),
        _ => value.clone(),
    }
}

/// Whether [relabel] to `ty` can change a value.
pub(crate) fn relabel_converts(ty: turso_pg_catalog::Oid) -> bool {
    int32_form(ty).is_some()
}

/// The [Int32Form] of the type `ty`, or `None` for a type of another form.
// FIXME(pg-stored-form): PostgreSQL keeps int4, oid and the reg* types in
// the same 4-byte Datum, so a cast between them is binary-coercible and
// copies the bits. Here int4 is a signed integer and an oid is an unsigned
// integer, so that the order of the engine's integers is the order of the
// oids. A cast between them must convert ([relabel_int32]). This is a fact
// of the forms of this module, not of the catalog: a new type whose form is
// an integer, and that a binary-coercible cast reaches, is added here. The
// test `binary_coercible_casts_keep_or_convert_the_form` fails until it is.
fn int32_form(ty: turso_pg_catalog::Oid) -> Option<Int32Form> {
    match ty {
        23 => Some(Int32Form::Signed), // int4
        26      // oid
        | 24    // regproc
        | 2202  // regprocedure
        | 2203  // regoper
        | 2204  // regoperator
        | 2205  // regclass
        | 2206  // regtype
        | 3734  // regconfig
        | 3769  // regdictionary
        | 4089  // regnamespace
        | 4096  // regrole
        | 4191  // regcollation
        | 28    // xid
        | 29    // cid
        => Some(Int32Form::Unsigned),
        _ => None,
    }
}

/// The value of a binary-coercible cast to a type of form `to`: the same 32
/// bits as `value`, which has one of the two [Int32Form]s.
fn relabel_int32(value: &Value, to: Int32Form) -> Value {
    let stored = integer(value);
    let signed = i32::try_from(stored);
    let unsigned = u32::try_from(stored);
    match to {
        Int32Form::Signed => int32(
            unsigned
                .map(u32::cast_signed)
                .or(signed)
                .expect("an int4 or an oid datum"),
        ),
        Int32Form::Unsigned => oid(signed
            .map(i32::cast_unsigned)
            .or(unsigned)
            .expect("an int4 or an oid datum")),
    }
}

/// `DatumGetChar`: a value of the type `"char"`.
pub(super) fn get_char(value: &Value) -> u8 {
    u8::try_from(integer(value)).expect("a \"char\" datum")
}

/// `DatumGetFloat4`.
pub(super) fn get_float4(value: &Value) -> f32 {
    let wide = float(value);
    let narrow = wide as f32;
    assert!(
        f64::from(narrow).to_bits() == wide.to_bits() || wide.is_nan(),
        "{wide} is not a float4 datum"
    );
    narrow
}

/// `DatumGetFloat8`.
pub(super) fn get_float8(value: &Value) -> f64 {
    float(value)
}

/// `DatumGetTextPP` and `DatumGetCString`.
pub(crate) fn get_text(value: &Value) -> &str {
    match value {
        Value::Text(text) => text.as_str(),
        other => panic!("{other:?} is not a text datum"),
    }
}

/// `DatumGetByteaPP`.
pub(crate) fn get_bytea(value: &Value) -> &[u8] {
    match value {
        Value::Blob(blob) => blob,
        other => panic!("{other:?} is not a blob datum"),
    }
}

fn integer(value: &Value) -> i64 {
    value
        .as_int()
        .unwrap_or_else(|| panic!("{value:?} is not an integer datum"))
}

fn float(value: &Value) -> f64 {
    match value {
        Value::Numeric(turso_core::Numeric::Float(float)) => f64::from(*float),
        other => panic!("{other:?} is not a float datum"),
    }
}

/// The `int32` at the byte `at` of a value that is a blob.
pub(super) fn read_i32(bytes: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

/// The `uint32` at the byte `at` of a value that is a blob.
pub(super) fn read_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each binary-coercible cast of pg_cast either joins two types of the
    /// same form, which the cast copies, or two types of [int32_form], which
    /// [relabel_int32] converts. A new cast between two other forms fails
    /// here, so that its conversion is not forgotten.
    #[test]
    fn binary_coercible_casts_keep_or_convert_the_form() {
        // The pairs whose two types have the same form that is not an
        // integer: text, a blob of the network family, a blob of bits, bytea.
        const SAME_FORM: [(u32, u32); 14] = [
            (25, 1042),   // text -> bpchar
            (25, 1043),   // text -> varchar
            (142, 25),    // xml -> text
            (142, 1042),  // xml -> bpchar
            (142, 1043),  // xml -> varchar
            (194, 25),    // pg_node_tree -> text
            (650, 869),   // cidr -> inet
            (1043, 25),   // varchar -> text
            (1043, 1042), // varchar -> bpchar
            (1560, 1562), // bit -> varbit
            (1562, 1560), // varbit -> bit
            (3361, 17),   // pg_ndistinct -> bytea
            (3402, 17),   // pg_dependencies -> bytea
            (5017, 17),   // pg_mcv_list -> bytea
        ];
        for cast in turso_pg_catalog::PG_CAST
            .iter()
            .filter(|cast| cast.castmethod == 'b')
        {
            let pair = (cast.castsource, cast.casttarget);
            let integers = int32_form(pair.0).is_some() && int32_form(pair.1).is_some();
            assert!(
                integers || SAME_FORM.contains(&pair),
                "the binary-coercible cast {pair:?} joins forms that this module does not compare"
            );
        }
    }

    #[test]
    fn relabel_int32_keeps_the_bits() {
        assert_eq!(
            relabel_int32(&int32(-5), Int32Form::Unsigned),
            oid(4294967291)
        );
        assert_eq!(
            relabel_int32(&oid(4294967291), Int32Form::Signed),
            int32(-5)
        );
        assert_eq!(relabel_int32(&oid(7), Int32Form::Unsigned), oid(7));
        assert_eq!(
            relabel_int32(&int32(i32::MIN), Int32Form::Signed),
            int32(i32::MIN)
        );
    }
}
