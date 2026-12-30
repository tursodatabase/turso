//! Ports of the functions of `src/common/hashfn.c` that other ports call,
//! and of the inline functions of `src/include/common/hashfn.h`.
//!
//! The hash is Bob Jenkins' `lookup3`. PostgreSQL has four copies of the
//! loop over the key: for a key at an aligned address and for any address,
//! for each byte order. On a little-endian processor the two give the same
//! result. This is the little-endian loop over bytes, so a hash value here
//! is the value of PostgreSQL on x86-64 and on AArch64.
//!
//! PostgreSQL's `hash_any`, `hash_any_extended`, `hash_uint32` and
//! `hash_uint32_extended` are these functions with a `Datum` result. A port
//! returns the 32-bit hash as an `int4` and the 64-bit hash as an `int8`:
//! [hash_datum] and [hash_extended_datum].

use turso_core::Value;

use crate::functions::datum;

/// `UInt32GetDatum` of a hash: the `int4` with the same bits.
pub(super) fn hash_datum(hash: u32) -> Value {
    datum::int32(hash as i32)
}

/// `UInt64GetDatum` of a hash: the `int8` with the same bits.
pub(super) fn hash_extended_datum(hash: u64) -> Value {
    datum::int64(hash as i64)
}

/// `hash_bytes`: the 32-bit hash of the bytes of `k`.
/// `hash_any` of `hashfn.h`: the hash of `k` as the datum that a hash
/// support function returns.
pub(super) fn hash_any(k: &[u8]) -> Value {
    hash_datum(hash_bytes(k))
}

/// `hash_any_extended` of `hashfn.h`: the 64-bit hash of `k` with `seed` as
/// the datum that an extended hash support function returns.
pub(super) fn hash_any_extended(k: &[u8], seed: i64) -> Value {
    hash_extended_datum(hash_bytes_extended(k, seed as u64))
}

pub(super) fn hash_bytes(k: &[u8]) -> u32 {
    let (_, c) = hash_words(k, 0);
    c
}

/// `hash_bytes_extended`: the 64-bit hash of the bytes of `k` with the
/// seed `seed`. The low 32 bits are [hash_bytes] of `k` when the seed is 0.
pub(super) fn hash_bytes_extended(k: &[u8], seed: u64) -> u64 {
    let (b, c) = hash_words(k, seed);
    (u64::from(b) << 32) | u64::from(c)
}

/// `hash_bytes_uint32`: the same result as [hash_bytes] of the four bytes
/// of `k`.
pub(super) fn hash_bytes_uint32(k: u32) -> u32 {
    let mut a = INITIAL.wrapping_add(4);
    let mut b = a;
    let mut c = a;
    a = a.wrapping_add(k);
    finalize(&mut a, &mut b, &mut c);
    c
}

/// `hash_bytes_uint32_extended`: the same result as [hash_bytes_extended]
/// of the four bytes of `k`.
pub(super) fn hash_bytes_uint32_extended(k: u32, seed: u64) -> u64 {
    let mut a = INITIAL.wrapping_add(4);
    let mut b = a;
    let mut c = a;
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        mix(&mut a, &mut b, &mut c);
    }
    a = a.wrapping_add(k);
    finalize(&mut a, &mut b, &mut c);
    (u64::from(b) << 32) | u64::from(c)
}

/// The start of the three words of the state, before the length of the key
/// is added.
const INITIAL: u32 = 0x9e37_79b9_u32.wrapping_add(3_923_095);

/// The body of `hash_bytes` and `hash_bytes_extended`: the words `b` and `c`
/// of the state after the last mix.
fn hash_words(k: &[u8], seed: u64) -> (u32, u32) {
    // C has the length in an `int` and adds it as a `uint32`.
    let mut a = INITIAL.wrapping_add(k.len() as u32);
    let mut b = a;
    let mut c = a;

    // The seed is a part of the hashed data: a chunk of 12 bytes whose last
    // four bytes are zero.
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        mix(&mut a, &mut b, &mut c);
    }

    let word = |bytes: &[u8]| u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let mut chunks = k.chunks_exact(12);
    for chunk in &mut chunks {
        a = a.wrapping_add(word(&chunk[0..4]));
        b = b.wrapping_add(word(&chunk[4..8]));
        c = c.wrapping_add(word(&chunk[8..12]));
        mix(&mut a, &mut b, &mut c);
    }

    // The last 11 bytes. The lowest byte of `c` is for the length, so the
    // bytes that go to `c` move up one place.
    for (index, &byte) in chunks.remainder().iter().enumerate() {
        let byte = u32::from(byte);
        match index {
            0..=3 => a = a.wrapping_add(byte << (8 * index)),
            4..=7 => b = b.wrapping_add(byte << (8 * (index - 4))),
            _ => c = c.wrapping_add(byte << (8 * (index - 7))),
        }
    }

    finalize(&mut a, &mut b, &mut c);
    (b, c)
}

/// The macro `mix`: mixes three 32-bit values reversibly.
fn mix(a: &mut u32, b: &mut u32, c: &mut u32) {
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(4);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(6);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(8);
    *b = b.wrapping_add(*a);
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(16);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(19);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(4);
    *b = b.wrapping_add(*a);
}

/// The macro `final`: the last mix of three 32-bit values into `c`.
fn finalize(a: &mut u32, b: &mut u32, c: &mut u32) {
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(14));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(11));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(25));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(16));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(4));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(14));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(24));
}
