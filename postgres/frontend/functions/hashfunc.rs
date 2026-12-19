//! Ports of `src/backend/access/hash/hashfunc.c`: the hash functions of the
//! hash operator classes of the basic types.
//!
//! A hash function returns an `int4` with the bits of the 32-bit hash. An
//! extended hash function takes an `int8` seed and returns an `int8` with
//! the bits of the 64-bit hash. Values that are equal in an operator family
//! have the same hash: an `int2`, an `int4` and an `int8` of the same
//! number, a `float4` and the `float8` of the same number, 0 and -0, and all
//! NaNs.
//!
//! `hashenum` reads an enum value as PostgreSQL's Datum of it: the oid of
//! its pg_enum row.
//!
//! Not here:
//! - `hashoidvector`, `hashoidvectorextended`: `oidvector` is an array, so
//!   their ports are in [crate::functions::arrayfuncs].

use turso_core::{Result, Value};
use turso_pg_catalog::{Oid, PgCollation};

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INDETERMINATE_COLLATION,
};
use crate::functions::hashfn::{
    hash_bytes, hash_bytes_extended, hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum,
    hash_extended_datum,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    hashchar,
    hashcharextended,
    hashint2,
    hashint2extended,
    hashint4,
    hashint4extended,
    hashint8,
    hashint8extended,
    hashoid,
    hashoidextended,
    hashenum,
    hashenumextended,
    hashfloat4,
    hashfloat4extended,
    hashfloat8,
    hashfloat8extended,
    hashname,
    hashnameextended,
    hashtext,
    hashtextextended,
    hashvarlena,
    hashvarlenaextended,
    hashbytea,
    hashbyteaextended,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

fn hashchar(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(char_key(call))))
}

fn hashcharextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        char_key(call),
        seed(call),
    )))
}

fn hashint2(call: &Call<'_>) -> Result<Value> {
    let key = i32::from(call.int16(0)) as u32;
    Ok(hash_datum(hash_bytes_uint32(key)))
}

fn hashint2extended(call: &Call<'_>) -> Result<Value> {
    let key = i32::from(call.int16(0)) as u32;
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        key,
        seed(call),
    )))
}

fn hashint4(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.int32(0) as u32)))
}

fn hashint4extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.int32(0) as u32,
        seed(call),
    )))
}

fn hashint8(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(int8_key(call.int64(0)))))
}

fn hashint8extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        int8_key(call.int64(0)),
        seed(call),
    )))
}

fn hashoid(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.oid(0))))
}

fn hashoidextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.oid(0),
        seed(call),
    )))
}

fn hashenum(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.oid(0))))
}

fn hashenumextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.oid(0),
        seed(call),
    )))
}

fn hashfloat4(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(float8_hash(f64::from(call.float4(0)))))
}

fn hashfloat4extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(float8_hash_extended(
        f64::from(call.float4(0)),
        seed(call),
    )))
}

fn hashfloat8(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(float8_hash(call.float8(0))))
}

fn hashfloat8extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(float8_hash_extended(
        call.float8(0),
        seed(call),
    )))
}

/// A `name` is text here. C hashes the bytes before the first NUL of the
/// 64 bytes of a name, which are the bytes of the text.
fn hashname(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes(call.text(0).as_bytes())))
}

fn hashnameextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_extended(
        call.text(0).as_bytes(),
        seed(call),
    )))
}

fn hashtext(call: &Call<'_>) -> Result<Value> {
    check_deterministic_collation(call.collation())?;
    Ok(hash_datum(hash_bytes(call.text(0).as_bytes())))
}

fn hashtextextended(call: &Call<'_>) -> Result<Value> {
    check_deterministic_collation(call.collation())?;
    Ok(hash_extended_datum(hash_bytes_extended(
        call.text(0).as_bytes(),
        seed(call),
    )))
}

/// The hash of the bytes of a value of a type whose values are equal only
/// when their bytes are equal. The argument has the type `internal` in
/// pg_proc: a text or a blob.
fn hashvarlena(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes(varlena_bytes(call.datum(0)))))
}

fn hashvarlenaextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_extended(
        varlena_bytes(call.datum(0)),
        seed(call),
    )))
}

fn hashbytea(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes(call.bytea(0))))
}

fn hashbyteaextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_extended(
        call.bytea(0),
        seed(call),
    )))
}

/// The seed of an extended hash function: its second argument.
fn seed(call: &Call<'_>) -> u64 {
    call.int64(1) as u64
}

/// The key that `hashchar` hashes: `(int32) PG_GETARG_CHAR(0)`.
// FIXME(pg-undefined-behavior): C does not say whether `char` has a sign.
// On AArch64 Linux it has none, and a byte above 127 hashes as a number from
// 128 to 255. On x86-64 it has one, and the same byte hashes as a negative
// number. This is the result on AArch64, where the reference server runs.
// PostgreSQL 18 records the choice of the cluster in pg_control
// (`default_char_signedness`). Reading that setting replaces this.
fn char_key(call: &Call<'_>) -> u32 {
    u32::from(call.char(0))
}

/// The key that `hashint8` hashes. An `int8` has the hash of the `int4` and
/// the `int2` of the same number: the high half is folded into the low half,
/// and the high half of a number that fits in an `int4` then adds nothing.
fn int8_key(val: i64) -> u32 {
    let lohalf = val as u32;
    let hihalf = (val >> 32) as u32;
    lohalf ^ if val >= 0 { hihalf } else { !hihalf }
}

/// The body of `hashfloat8`, which `hashfloat4` runs on the `float8` of its
/// `float4`. Narrowing a `float8` instead can overflow.
fn float8_hash(key: f64) -> u32 {
    // 0 and -0 are equal and have different bits.
    if key == 0.0 {
        return 0;
    }
    hash_bytes(&float8_key(key))
}

fn float8_hash_extended(key: f64, seed: u64) -> u64 {
    if key == 0.0 {
        return seed;
    }
    hash_bytes_extended(&float8_key(key), seed)
}

/// The bytes of `key` in memory. All NaNs are equal and have different
/// bits, so each hashes as `get_float8_nan()`: the NaN of C's `NAN`.
fn float8_key(key: f64) -> [u8; 8] {
    let key = if key.is_nan() {
        f64::from_bits(0x7ff8_0000_0000_0000)
    } else {
        key
    };
    key.to_le_bytes()
}

fn varlena_bytes(value: &Value) -> &[u8] {
    match value {
        Value::Text(_) => datum::get_text(value).as_bytes(),
        _ => datum::get_bytea(value),
    }
}

/// The part of `hashtext` that reads the collation: an error when the call
/// has no collation, and when the collation is not deterministic.
///
/// With a deterministic collation, two texts are equal only when their
/// bytes are equal, and the hash is of the bytes.
fn check_deterministic_collation(collid: Oid) -> Result<()> {
    if collid == INVALID_OID {
        return Err(Report::new(
            ERRCODE_INDETERMINATE_COLLATION,
            "could not determine which collation to use for string hashing",
        )
        .hint("Use the COLLATE clause to set the collation explicitly.")
        .into());
    }
    // FIXME(pg-collation): `pg_newlocale_from_collation` reads the pg_collation
    // row of the collation, also of one that `CREATE COLLATION` made. Only
    // the built-in rows are known here. For a collation that is not
    // deterministic PostgreSQL hashes the sort key of the text
    // (`pg_strnxfrm`) and the NUL after it. The locale code of the text
    // family replaces both refusals.
    match PgCollation::by_oid(collid) {
        Some(collation) if collation.collisdeterministic => Ok(()),
        Some(collation) => Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "hashing with the nondeterministic collation \"{}\" is not supported",
                collation.collname
            ),
        )),
        None => Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("hashing with the collation with OID {collid} is not supported"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, int32, row_of, run};
    use crate::functions::{oid_function_call, FixedSession, Site};
    use turso_core::{LimboError, Value};

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    fn f8(value: f64) -> Value {
        Value::from_f64(value)
    }

    /// The collation `default`.
    const DEFAULT_COLLATION: u32 = 100;

    fn with_collation(symbol: &str, collation: u32, args: &[Value]) -> turso_core::Result<Value> {
        oid_function_call(
            row_of(symbol).oid,
            &Site::with_collation(collation),
            &FixedSession::default(),
            args,
        )
    }

    fn hashtext(value: &str) -> i32 {
        int32(with_collation("hashtext", DEFAULT_COLLATION, &[text(value)]).unwrap())
    }

    fn hashtextextended(value: &str, seed: i64) -> Value {
        with_collation(
            "hashtextextended",
            DEFAULT_COLLATION,
            &[text(value), i(seed)],
        )
        .unwrap()
    }

    #[test]
    fn integers_of_all_widths_have_one_hash() {
        assert_eq!(int32(run("hashint4", &[i(1)])), -1905060026);
        assert_eq!(int32(run("hashint4", &[i(0)])), -272711505);
        assert_eq!(int32(run("hashint4", &[i(-1)])), 385747274);
        assert_eq!(int32(run("hashint4", &[i(i32::MAX)])), -96758253);
        assert_eq!(int32(run("hashint4", &[i(i32::MIN)])), -1524351049);
        assert_eq!(int32(run("hashint2", &[i(1)])), -1905060026);
        assert_eq!(int32(run("hashint2", &[i(-1)])), 385747274);
        assert_eq!(int32(run("hashint8", &[i(1)])), -1905060026);
        assert_eq!(int32(run("hashint8", &[i(-1)])), 385747274);
        assert_eq!(int32(run("hashint8", &[i(4294967296_i64)])), -1905060026);
        assert_eq!(int32(run("hashint8", &[i(-4294967297_i64)])), -1242090879);
        assert_eq!(int32(run("hashint8", &[i(i64::MAX)])), -1524351049);
        assert_eq!(int32(run("hashint8", &[i(i64::MIN)])), -96758253);
    }

    #[test]
    fn extended_hashes_of_integers() {
        for (symbol, key, seed, hash) in [
            ("hashint4extended", 1_i64, 0_i64, -3670598878359251130_i64),
            ("hashint4extended", 1, 42, 2207685931686633351),
            ("hashint4extended", 1, -1, 1505930170527472848),
            ("hashint4extended", -5, 123456789012345, 6135286469605840807),
            ("hashint2extended", 7, 42, 4562426904179449552),
            ("hashint8extended", 1, 42, 2207685931686633351),
            ("hashint8extended", -4294967297, 7, 158241684147079922),
            ("hashint8extended", 5000000000, 0, -5263616605311196344),
            ("hashoidextended", 1, 42, 2207685931686633351),
            ("hashoidextended", 4294967295, 0, -1888257769727981238),
            ("hashenumextended", 1, 42, 2207685931686633351),
            ("hashcharextended", 0x61, 42, -7671394058743251830),
            ("hashcharextended", 0xc8, 1, 935803040274417626),
        ] {
            assert_eq!(run(symbol, &[i(key), i(seed)]), i(hash), "{symbol}({key})");
        }
    }

    #[test]
    fn oids_and_bytes() {
        assert_eq!(int32(run("hashoid", &[i(1)])), -1905060026);
        assert_eq!(int32(run("hashoid", &[i(4294967295_i64)])), 385747274);
        assert_eq!(int32(run("hashenum", &[i(1)])), -1905060026);
        assert_eq!(int32(run("hashchar", &[i(0x61)])), 463612535);
        assert_eq!(int32(run("hashchar", &[i(0xc8)])), -1151166674);
        assert_eq!(int32(run("hashchar", &[i(0)])), -272711505);
    }

    #[test]
    fn floats_that_are_equal_have_one_hash() {
        for (key, hash) in [
            (0.0, 0),
            (-0.0, 0),
            (1.0, 376496956),
            (-1.5, -5283968),
            (f64::NAN, -1275764840),
            (-f64::NAN, -1275764840),
            (f64::from_bits(0x7ff8_0000_0000_0005), -1275764840),
            (f64::INFINITY, -2133226302),
            (f64::NEG_INFINITY, -1377680656),
            (1e300, 318710814),
        ] {
            assert_eq!(int32(run("hashfloat8", &[f8(key)])), hash, "{key}");
        }
        for (key, hash) in [
            (0.0_f32, 0),
            (-0.0, 0),
            (1.0, 376496956),
            (-1.5, -5283968),
            (f32::NAN, -1275764840),
            (-f32::NAN, -1275764840),
            (f32::INFINITY, -2133226302),
            (0.1, -222057114),
        ] {
            let key = f8(f64::from(key));
            assert_eq!(int32(run("hashfloat4", &[key.clone()])), hash, "{key:?}");
            // The hash of a float4 is the hash of the float8 of its value.
            assert_eq!(int32(run("hashfloat8", &[key])), hash);
        }
    }

    #[test]
    fn extended_hashes_of_floats() {
        for (key, seed, hash) in [
            (0.0, 42, 42),
            (-0.0, 42, 42),
            (1.0, 42, 2768542458102369876_i64),
            (f64::NAN, 42, -4570345281452345396),
            (-f64::NAN, 0, 4719788943832604568),
            (1.5, 0, 6158159405676898674),
        ] {
            assert_eq!(
                run("hashfloat8extended", &[f8(key), i(seed)]),
                i(hash),
                "{key}"
            );
        }
        for (key, seed, hash) in [
            (0.0_f32, 42, 42),
            (-0.0, 7, 7),
            (1.0, 42, 2768542458102369876_i64),
            (f32::NAN, 42, -4570345281452345396),
            (0.1, 0, 45699830491884902),
        ] {
            assert_eq!(
                run("hashfloat4extended", &[f8(f64::from(key)), i(seed)]),
                i(hash),
                "{key}"
            );
        }
    }

    #[test]
    fn text_of_each_length_of_the_last_chunk() {
        for (value, hash) in [
            ("abc", -785388649),
            ("", -1477818771),
            ("a", 1075015857),
            ("abcdefghijkl", -1586087212),
            ("abcdefghijklm", 405849808),
            ("abcdefghijklmnopqrstuvwxyz", 167831483),
            ("héllo wörld", 1823351448),
            ("12345678901", 1650060602),
            ("1234567890", -373166526),
            ("123456789", 1014187944),
            ("12345678", 915794263),
            ("1234567", -1240407999),
            ("123456", -98220519),
            ("12345", 827811163),
            ("1234", -243144734),
            ("123", 2034089965),
            ("12", -633628209),
        ] {
            assert_eq!(hashtext(value), hash, "{value:?}");
        }
        for (value, seed, hash) in [
            ("abc", 42, 4423357919252764502_i64),
            ("abc", 0, -6747756470228489321),
            ("", 0, -6939563903564495251),
            ("", 99, -7975673703150286227),
            ("abcdefghijklmnopqrstuvwxyz", -1, -4178256369493887523),
            ("abcdefghijkl", 1, -6429754808531195817),
            ("abcdefghijk", 4294967296, -97872641402137337),
        ] {
            assert_eq!(hashtextextended(value, seed), i(hash), "{value:?}");
        }
    }

    #[test]
    fn text_needs_a_deterministic_collation() {
        // "C", "POSIX" and "en_US".
        for collation in [950, 951, 12361] {
            let hash = with_collation("hashtext", collation, &[text("abc")]).unwrap();
            assert_eq!(int32(hash), -785388649);
        }
        for symbol in ["hashtext", "hashtextextended"] {
            let args = [text("abc"), i(1)];
            let args = &args[..row_of(symbol).proargtypes.len()];
            let LimboError::Dialect(error) = with_collation(symbol, 0, args).unwrap_err() else {
                panic!("not an error of PostgreSQL");
            };
            assert_eq!(error.code, "42P22");
            assert_eq!(
                error.message,
                "could not determine which collation to use for string hashing"
            );
            assert_eq!(
                error.hint.as_deref(),
                Some("Use the COLLATE clause to set the collation explicitly.")
            );
            // A collation that `CREATE COLLATION` made is not known here.
            let LimboError::Dialect(error) = with_collation(symbol, 70000, args).unwrap_err()
            else {
                panic!("not an error of PostgreSQL");
            };
            assert_eq!(error.code, "0A000");
        }
        assert_eq!(error_of("hashtext", &[text("abc")]).0, "42P22");
    }

    #[test]
    fn names_and_bytes() {
        assert_eq!(int32(run("hashname", &[text("pg_class")])), -267801108);
        assert_eq!(int32(run("hashname", &[text("")])), -1477818771);
        assert_eq!(
            run("hashnameextended", &[text("pg_class"), i(42)]),
            i(2087030807801407569_i64)
        );
        let blob = |bytes: &[u8]| datum::blob(bytes.to_vec());
        let sixteen: Vec<u8> = (0..16).collect();
        let twenty_four: Vec<u8> = (0..24).collect();
        assert_eq!(int32(run("hashbytea", &[blob(&[])])), -1477818771);
        assert_eq!(int32(run("hashbytea", &[blob(&[0])])), -1062527899);
        assert_eq!(
            int32(run("hashbytea", &[blob(&[0xde, 0xad, 0xbe, 0xef])])),
            517622086
        );
        assert_eq!(int32(run("hashbytea", &[blob(&sixteen)])), -1339686672);
        assert_eq!(
            run(
                "hashbyteaextended",
                &[blob(&[0xde, 0xad, 0xbe, 0xef]), i(42)]
            ),
            i(7404632953189146150_i64)
        );
        assert_eq!(
            run("hashbyteaextended", &[blob(&twenty_four), i(5)]),
            i(-5454575664214940742_i64)
        );
        // `hashvarlena` hashes the bytes of a text or of a blob.
        assert_eq!(int32(run("hashvarlena", &[text("abc")])), -785388649);
        assert_eq!(int32(run("hashvarlena", &[blob(&sixteen)])), -1339686672);
        assert_eq!(
            run("hashvarlenaextended", &[text("abc"), i(42)]),
            i(4423357919252764502_i64)
        );
    }
}
