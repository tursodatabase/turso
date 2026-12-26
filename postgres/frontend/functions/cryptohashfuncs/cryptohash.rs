//! Port of `src/common/cryptohash.c`, the cryptographic hashes of a
//! PostgreSQL that is built without OpenSSL, and of `pg_md5_hash` of
//! `src/common/md5_common.c`.
//!
//! A context of C is made in two steps: `pg_cryptohash_create` gets zeroed
//! memory and `pg_cryptohash_init` writes the first state of the hash.
//! [pg_cryptohash_create] does both, so a context always has a valid state.
//! The C functions also fail for a NULL context, which does not exist here.

use super::md5::{pg_md5_final, pg_md5_init, pg_md5_update, PgMd5Ctx, MD5_DIGEST_LENGTH};
use super::sha2::{
    pg_sha224_final, pg_sha224_init, pg_sha224_update, pg_sha256_final, pg_sha256_init,
    pg_sha256_update, pg_sha384_final, pg_sha384_init, pg_sha384_update, pg_sha512_final,
    pg_sha512_init, pg_sha512_update, PgSha256Ctx, PgSha512Ctx, PG_SHA224_DIGEST_LENGTH,
    PG_SHA256_DIGEST_LENGTH, PG_SHA384_DIGEST_LENGTH, PG_SHA512_DIGEST_LENGTH,
};

/// `pg_cryptohash_type`, without `PG_SHA1`: no function of the server
/// computes a SHA-1 hash through this interface.
#[derive(Clone, Copy)]
pub(super) enum PgCryptohashType {
    Md5,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
}

/// `pg_cryptohash_ctx`: the type of the hash and its state.
pub(super) enum PgCryptohashCtx {
    Md5(PgMd5Ctx),
    Sha224(PgSha256Ctx),
    Sha256(PgSha256Ctx),
    Sha384(PgSha512Ctx),
    Sha512(PgSha512Ctx),
}

/// `PG_CRYPTOHASH_ERROR_DEST_LEN`, the only error of this implementation,
/// as `pg_cryptohash_error` gives it.
const DEST_LEN_ERROR: &str = "destination buffer too small";

/// `pg_md5_hash`: the MD5 sum of `buff` as 32 hexadecimal digits, or the
/// text of the error.
pub(super) fn pg_md5_hash(buff: &[u8]) -> Result<String, &'static str> {
    let mut sum = [0u8; MD5_DIGEST_LENGTH];

    let mut ctx = pg_cryptohash_create(PgCryptohashType::Md5);
    pg_cryptohash_update(&mut ctx, buff);
    pg_cryptohash_final(&mut ctx, &mut sum)?;

    Ok(bytes_to_hex(&sum))
}

/// `pg_cryptohash_create` and `pg_cryptohash_init`: a context of the hash
/// `hash_type` in its first state.
pub(super) fn pg_cryptohash_create(hash_type: PgCryptohashType) -> PgCryptohashCtx {
    match hash_type {
        PgCryptohashType::Md5 => PgCryptohashCtx::Md5(pg_md5_init()),
        PgCryptohashType::Sha224 => PgCryptohashCtx::Sha224(pg_sha224_init()),
        PgCryptohashType::Sha256 => PgCryptohashCtx::Sha256(pg_sha256_init()),
        PgCryptohashType::Sha384 => PgCryptohashCtx::Sha384(pg_sha384_init()),
        PgCryptohashType::Sha512 => PgCryptohashCtx::Sha512(pg_sha512_init()),
    }
}

/// `pg_cryptohash_update`. It cannot fail in this implementation.
pub(super) fn pg_cryptohash_update(ctx: &mut PgCryptohashCtx, data: &[u8]) {
    match ctx {
        PgCryptohashCtx::Md5(md5) => pg_md5_update(md5, data),
        PgCryptohashCtx::Sha224(sha224) => pg_sha224_update(sha224, data),
        PgCryptohashCtx::Sha256(sha256) => pg_sha256_update(sha256, data),
        PgCryptohashCtx::Sha384(sha384) => pg_sha384_update(sha384, data),
        PgCryptohashCtx::Sha512(sha512) => pg_sha512_update(sha512, data),
    }
}

/// `pg_cryptohash_final`: writes the digest to the start of `dest`. The
/// error is the text that `pg_cryptohash_error` gives for the context.
pub(super) fn pg_cryptohash_final(
    ctx: &mut PgCryptohashCtx,
    dest: &mut [u8],
) -> Result<(), &'static str> {
    match ctx {
        PgCryptohashCtx::Md5(md5) => pg_md5_final(md5, digest_of(dest)?),
        PgCryptohashCtx::Sha224(sha224) => pg_sha224_final(sha224, digest_of(dest)?),
        PgCryptohashCtx::Sha256(sha256) => pg_sha256_final(sha256, digest_of(dest)?),
        PgCryptohashCtx::Sha384(sha384) => pg_sha384_final(sha384, digest_of(dest)?),
        PgCryptohashCtx::Sha512(sha512) => pg_sha512_final(sha512, digest_of(dest)?),
    }
    Ok(())
}

/// The digest length of a hash type: the count of bytes that
/// [pg_cryptohash_final] writes.
pub(super) const fn digest_length(hash_type: PgCryptohashType) -> usize {
    match hash_type {
        PgCryptohashType::Md5 => MD5_DIGEST_LENGTH,
        PgCryptohashType::Sha224 => PG_SHA224_DIGEST_LENGTH,
        PgCryptohashType::Sha256 => PG_SHA256_DIGEST_LENGTH,
        PgCryptohashType::Sha384 => PG_SHA384_DIGEST_LENGTH,
        PgCryptohashType::Sha512 => PG_SHA512_DIGEST_LENGTH,
    }
}

/// The first `N` bytes of `dest`, or the error of a destination that is
/// shorter than a digest of `N` bytes.
fn digest_of<const N: usize>(dest: &mut [u8]) -> Result<&mut [u8; N], &'static str> {
    dest.first_chunk_mut::<N>().ok_or(DEST_LEN_ERROR)
}

/// `bytesToHex` of `md5_common.c`.
fn bytes_to_hex(b: &[u8; MD5_DIGEST_LENGTH]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(2 * MD5_DIGEST_LENGTH);
    for &byte in b {
        s.push(char::from(HEX[usize::from(byte >> 4)]));
        s.push(char::from(HEX[usize::from(byte & 0x0F)]));
    }
    s
}
