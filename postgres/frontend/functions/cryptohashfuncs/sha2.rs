//! Port of `src/common/sha2.c`: the SHA-224, SHA-256, SHA-384 and SHA-512
//! hashes of FIPS 180-2, as PostgreSQL computes them when it is built
//! without OpenSSL.
//!
//! The C code has two forms of each transform. This is the form that is
//! compiled when `SHA2_UNROLL_TRANSFORM` is not defined, which is the form
//! of a PostgreSQL build.

pub(super) const PG_SHA224_DIGEST_LENGTH: usize = 28;
const PG_SHA256_BLOCK_LENGTH: usize = 64;
pub(super) const PG_SHA256_DIGEST_LENGTH: usize = 32;
pub(super) const PG_SHA384_DIGEST_LENGTH: usize = 48;
const PG_SHA512_BLOCK_LENGTH: usize = 128;
pub(super) const PG_SHA512_DIGEST_LENGTH: usize = 64;

/// The count of bytes of a last block before the count of bits.
const PG_SHA256_SHORT_BLOCK_LENGTH: usize = PG_SHA256_BLOCK_LENGTH - 8;
const PG_SHA512_SHORT_BLOCK_LENGTH: usize = PG_SHA512_BLOCK_LENGTH - 16;

/// The hash constant words K for SHA-256.
#[rustfmt::skip]
const K256: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5,
    0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
    0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc,
    0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
    0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3,
    0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5,
    0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
    0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// The initial hash value H for SHA-224.
#[rustfmt::skip]
const SHA224_INITIAL_HASH_VALUE: [u32; 8] = [
    0xc1059ed8, 0x367cd507, 0x3070dd17, 0xf70e5939,
    0xffc00b31, 0x68581511, 0x64f98fa7, 0xbefa4fa4,
];

/// The initial hash value H for SHA-256.
#[rustfmt::skip]
const SHA256_INITIAL_HASH_VALUE: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

/// The hash constant words K for SHA-384 and SHA-512.
#[rustfmt::skip]
const K512: [u64; 80] = [
    0x428a2f98d728ae22, 0x7137449123ef65cd,
    0xb5c0fbcfec4d3b2f, 0xe9b5dba58189dbbc,
    0x3956c25bf348b538, 0x59f111f1b605d019,
    0x923f82a4af194f9b, 0xab1c5ed5da6d8118,
    0xd807aa98a3030242, 0x12835b0145706fbe,
    0x243185be4ee4b28c, 0x550c7dc3d5ffb4e2,
    0x72be5d74f27b896f, 0x80deb1fe3b1696b1,
    0x9bdc06a725c71235, 0xc19bf174cf692694,
    0xe49b69c19ef14ad2, 0xefbe4786384f25e3,
    0x0fc19dc68b8cd5b5, 0x240ca1cc77ac9c65,
    0x2de92c6f592b0275, 0x4a7484aa6ea6e483,
    0x5cb0a9dcbd41fbd4, 0x76f988da831153b5,
    0x983e5152ee66dfab, 0xa831c66d2db43210,
    0xb00327c898fb213f, 0xbf597fc7beef0ee4,
    0xc6e00bf33da88fc2, 0xd5a79147930aa725,
    0x06ca6351e003826f, 0x142929670a0e6e70,
    0x27b70a8546d22ffc, 0x2e1b21385c26c926,
    0x4d2c6dfc5ac42aed, 0x53380d139d95b3df,
    0x650a73548baf63de, 0x766a0abb3c77b2a8,
    0x81c2c92e47edaee6, 0x92722c851482353b,
    0xa2bfe8a14cf10364, 0xa81a664bbc423001,
    0xc24b8b70d0f89791, 0xc76c51a30654be30,
    0xd192e819d6ef5218, 0xd69906245565a910,
    0xf40e35855771202a, 0x106aa07032bbd1b8,
    0x19a4c116b8d2d0c8, 0x1e376c085141ab53,
    0x2748774cdf8eeb99, 0x34b0bcb5e19b48a8,
    0x391c0cb3c5c95a63, 0x4ed8aa4ae3418acb,
    0x5b9cca4f7763e373, 0x682e6ff3d6b2b8a3,
    0x748f82ee5defb2fc, 0x78a5636f43172f60,
    0x84c87814a1f0ab72, 0x8cc702081a6439ec,
    0x90befffa23631e28, 0xa4506cebde82bde9,
    0xbef9a3f7b2c67915, 0xc67178f2e372532b,
    0xca273eceea26619c, 0xd186b8c721c0c207,
    0xeada7dd6cde0eb1e, 0xf57d4f7fee6ed178,
    0x06f067aa72176fba, 0x0a637dc5a2c898a6,
    0x113f9804bef90dae, 0x1b710b35131c471b,
    0x28db77f523047d84, 0x32caab7b40c72493,
    0x3c9ebe0a15c9bebc, 0x431d67c49c100d4c,
    0x4cc5d4becb3e42b6, 0x597f299cfc657e2a,
    0x5fcb6fab3ad6faec, 0x6c44198c4a475817,
];

/// The initial hash value H for SHA-384.
#[rustfmt::skip]
const SHA384_INITIAL_HASH_VALUE: [u64; 8] = [
    0xcbbb9d5dc1059ed8, 0x629a292a367cd507,
    0x9159015a3070dd17, 0x152fecd8f70e5939,
    0x67332667ffc00b31, 0x8eb44a8768581511,
    0xdb0c2e0d64f98fa7, 0x47b5481dbefa4fa4,
];

/// The initial hash value H for SHA-512.
#[rustfmt::skip]
const SHA512_INITIAL_HASH_VALUE: [u64; 8] = [
    0x6a09e667f3bcc908, 0xbb67ae8584caa73b,
    0x3c6ef372fe94f82b, 0xa54ff53a5f1d36f1,
    0x510e527fade682d1, 0x9b05688c2b3e6c1f,
    0x1f83d9abfb41bd6b, 0x5be0cd19137e2179,
];

/// `pg_sha256_ctx` and `pg_sha224_ctx`, which is the same struct.
pub(super) struct PgSha256Ctx {
    state: [u32; 8],
    /// The count of bits of the input.
    bitcount: u64,
    buffer: [u8; PG_SHA256_BLOCK_LENGTH],
}

/// `pg_sha512_ctx` and `pg_sha384_ctx`, which is the same struct.
pub(super) struct PgSha512Ctx {
    state: [u64; 8],
    /// The count of bits of the input. The C code keeps the 128 bits in two
    /// words and adds to them with the macro `ADDINC128`.
    bitcount: u128,
    buffer: [u8; PG_SHA512_BLOCK_LENGTH],
}

// SHA-256

pub(super) fn pg_sha256_init() -> PgSha256Ctx {
    PgSha256Ctx {
        state: SHA256_INITIAL_HASH_VALUE,
        bitcount: 0,
        buffer: [0; PG_SHA256_BLOCK_LENGTH],
    }
}

pub(super) fn pg_sha256_update(context: &mut PgSha256Ctx, mut data: &[u8]) {
    // A call with no data is valid and does nothing.
    if data.is_empty() {
        return;
    }

    let usedspace = (context.bitcount >> 3) as usize % PG_SHA256_BLOCK_LENGTH;
    if usedspace > 0 {
        // The count of free bytes of the buffer.
        let freespace = PG_SHA256_BLOCK_LENGTH - usedspace;

        if data.len() >= freespace {
            // Fill the buffer completely and process it.
            context.buffer[usedspace..].copy_from_slice(&data[..freespace]);
            context.bitcount = context.bitcount.wrapping_add((freespace as u64) << 3);
            data = &data[freespace..];
            sha256_transform(&mut context.state, &context.buffer);
        } else {
            // The buffer is not yet full.
            context.buffer[usedspace..usedspace + data.len()].copy_from_slice(data);
            context.bitcount = context.bitcount.wrapping_add((data.len() as u64) << 3);
            return;
        }
    }
    // Process as many complete blocks as possible.
    let mut blocks = data.chunks_exact(PG_SHA256_BLOCK_LENGTH);
    for block in &mut blocks {
        sha256_transform(&mut context.state, block.try_into().expect("a block"));
        context.bitcount = context
            .bitcount
            .wrapping_add((PG_SHA256_BLOCK_LENGTH as u64) << 3);
    }
    let rest = blocks.remainder();
    if !rest.is_empty() {
        // Save the bytes that are left.
        context.buffer[..rest.len()].copy_from_slice(rest);
        context.bitcount = context.bitcount.wrapping_add((rest.len() as u64) << 3);
    }
}

pub(super) fn pg_sha256_final(
    context: &mut PgSha256Ctx,
    digest: &mut [u8; PG_SHA256_DIGEST_LENGTH],
) {
    sha256_last(context);
    // Each word of the state, most significant byte first.
    for (bytes, word) in digest.chunks_exact_mut(4).zip(context.state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
}

// SHA-512

pub(super) fn pg_sha512_init() -> PgSha512Ctx {
    PgSha512Ctx {
        state: SHA512_INITIAL_HASH_VALUE,
        bitcount: 0,
        buffer: [0; PG_SHA512_BLOCK_LENGTH],
    }
}

pub(super) fn pg_sha512_update(context: &mut PgSha512Ctx, mut data: &[u8]) {
    // A call with no data is valid and does nothing.
    if data.is_empty() {
        return;
    }

    let usedspace = (context.bitcount >> 3) as usize % PG_SHA512_BLOCK_LENGTH;
    if usedspace > 0 {
        // The count of free bytes of the buffer.
        let freespace = PG_SHA512_BLOCK_LENGTH - usedspace;

        if data.len() >= freespace {
            // Fill the buffer completely and process it.
            context.buffer[usedspace..].copy_from_slice(&data[..freespace]);
            context.bitcount = context.bitcount.wrapping_add((freespace as u128) << 3);
            data = &data[freespace..];
            sha512_transform(&mut context.state, &context.buffer);
        } else {
            // The buffer is not yet full.
            context.buffer[usedspace..usedspace + data.len()].copy_from_slice(data);
            context.bitcount = context.bitcount.wrapping_add((data.len() as u128) << 3);
            return;
        }
    }
    // Process as many complete blocks as possible.
    let mut blocks = data.chunks_exact(PG_SHA512_BLOCK_LENGTH);
    for block in &mut blocks {
        sha512_transform(&mut context.state, block.try_into().expect("a block"));
        context.bitcount = context
            .bitcount
            .wrapping_add((PG_SHA512_BLOCK_LENGTH as u128) << 3);
    }
    let rest = blocks.remainder();
    if !rest.is_empty() {
        // Save the bytes that are left.
        context.buffer[..rest.len()].copy_from_slice(rest);
        context.bitcount = context.bitcount.wrapping_add((rest.len() as u128) << 3);
    }
}

pub(super) fn pg_sha512_final(
    context: &mut PgSha512Ctx,
    digest: &mut [u8; PG_SHA512_DIGEST_LENGTH],
) {
    sha512_last(context);
    // Each word of the state, most significant byte first.
    for (bytes, word) in digest.chunks_exact_mut(8).zip(context.state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
}

// SHA-384

pub(super) fn pg_sha384_init() -> PgSha512Ctx {
    PgSha512Ctx {
        state: SHA384_INITIAL_HASH_VALUE,
        bitcount: 0,
        buffer: [0; PG_SHA512_BLOCK_LENGTH],
    }
}

pub(super) fn pg_sha384_update(context: &mut PgSha512Ctx, data: &[u8]) {
    pg_sha512_update(context, data);
}

pub(super) fn pg_sha384_final(
    context: &mut PgSha512Ctx,
    digest: &mut [u8; PG_SHA384_DIGEST_LENGTH],
) {
    sha512_last(context);
    // The first six words of the state, most significant byte first.
    for (bytes, word) in digest.chunks_exact_mut(8).zip(context.state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
}

// SHA-224

pub(super) fn pg_sha224_init() -> PgSha256Ctx {
    PgSha256Ctx {
        state: SHA224_INITIAL_HASH_VALUE,
        bitcount: 0,
        buffer: [0; PG_SHA256_BLOCK_LENGTH],
    }
}

pub(super) fn pg_sha224_update(context: &mut PgSha256Ctx, data: &[u8]) {
    pg_sha256_update(context, data);
}

pub(super) fn pg_sha224_final(
    context: &mut PgSha256Ctx,
    digest: &mut [u8; PG_SHA224_DIGEST_LENGTH],
) {
    sha256_last(context);
    // The first seven words of the state, most significant byte first.
    for (bytes, word) in digest.chunks_exact_mut(4).zip(context.state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
}

fn sha256_last(context: &mut PgSha256Ctx) {
    let mut usedspace = (context.bitcount >> 3) as usize % PG_SHA256_BLOCK_LENGTH;
    if usedspace > 0 {
        // Begin the padding with a 1 bit.
        context.buffer[usedspace] = 0x80;
        usedspace += 1;

        if usedspace <= PG_SHA256_SHORT_BLOCK_LENGTH {
            // Set up for the last transform.
            context.buffer[usedspace..PG_SHA256_SHORT_BLOCK_LENGTH].fill(0);
        } else {
            context.buffer[usedspace..].fill(0);
            // Do the second-to-last transform.
            sha256_transform(&mut context.state, &context.buffer);

            // And set up for the last transform.
            context.buffer[..PG_SHA256_SHORT_BLOCK_LENGTH].fill(0);
        }
    } else {
        // Set up for the last transform.
        context.buffer[..PG_SHA256_SHORT_BLOCK_LENGTH].fill(0);

        // Begin the padding with a 1 bit.
        context.buffer[0] = 0x80;
    }
    // Set the count of bits, most significant byte first.
    context.buffer[PG_SHA256_SHORT_BLOCK_LENGTH..].copy_from_slice(&context.bitcount.to_be_bytes());

    // The final transform.
    sha256_transform(&mut context.state, &context.buffer);
}

fn sha512_last(context: &mut PgSha512Ctx) {
    let mut usedspace = (context.bitcount >> 3) as usize % PG_SHA512_BLOCK_LENGTH;
    if usedspace > 0 {
        // Begin the padding with a 1 bit.
        context.buffer[usedspace] = 0x80;
        usedspace += 1;

        if usedspace <= PG_SHA512_SHORT_BLOCK_LENGTH {
            // Set up for the last transform.
            context.buffer[usedspace..PG_SHA512_SHORT_BLOCK_LENGTH].fill(0);
        } else {
            context.buffer[usedspace..].fill(0);
            // Do the second-to-last transform.
            sha512_transform(&mut context.state, &context.buffer);

            // And set up for the last transform.
            context.buffer[..PG_SHA512_BLOCK_LENGTH - 2].fill(0);
        }
    } else {
        // Prepare for the final transform.
        context.buffer[..PG_SHA512_SHORT_BLOCK_LENGTH].fill(0);

        // Begin the padding with a 1 bit.
        context.buffer[0] = 0x80;
    }
    // Store the count of bits of the input, most significant byte first.
    context.buffer[PG_SHA512_SHORT_BLOCK_LENGTH..].copy_from_slice(&context.bitcount.to_be_bytes());

    // The final transform.
    sha512_transform(&mut context.state, &context.buffer);
}

// The C code keeps the 16 words of the message schedule in the buffer of
// the context. That buffer has no input at that time, or `data` is the
// buffer and each word is read before it is written. An array of the
// function gives the same result.
fn sha256_transform(state: &mut [u32; 8], data: &[u8; PG_SHA256_BLOCK_LENGTH]) {
    // The four logical functions that only SHA-256 uses.
    #[allow(non_snake_case)]
    fn Sigma0_256(x: u32) -> u32 {
        x.rotate_right(2) ^ x.rotate_right(13) ^ x.rotate_right(22)
    }
    #[allow(non_snake_case)]
    fn Sigma1_256(x: u32) -> u32 {
        x.rotate_right(6) ^ x.rotate_right(11) ^ x.rotate_right(25)
    }
    fn sigma0_256(x: u32) -> u32 {
        x.rotate_right(7) ^ x.rotate_right(18) ^ (x >> 3)
    }
    fn sigma1_256(x: u32) -> u32 {
        x.rotate_right(17) ^ x.rotate_right(19) ^ (x >> 10)
    }

    let mut w256 = [0u32; 16];

    // Initialize the registers with the previous intermediate value.
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;

    for j in 0..64 {
        let w = if j < 16 {
            w256[j] = u32::from_be_bytes([
                data[4 * j],
                data[4 * j + 1],
                data[4 * j + 2],
                data[4 * j + 3],
            ]);
            w256[j]
        } else {
            // A part of the expansion of the message block.
            let s0 = sigma0_256(w256[(j + 1) & 0x0f]);
            let s1 = sigma1_256(w256[(j + 14) & 0x0f]);
            w256[j & 0x0f] = w256[j & 0x0f]
                .wrapping_add(s1)
                .wrapping_add(w256[(j + 9) & 0x0f])
                .wrapping_add(s0);
            w256[j & 0x0f]
        };
        // Apply the SHA-256 compression function to update a..h.
        let t1 = h
            .wrapping_add(Sigma1_256(e))
            .wrapping_add((e & f) ^ (!e & g))
            .wrapping_add(K256[j])
            .wrapping_add(w);
        let t2 = Sigma0_256(a).wrapping_add((a & b) ^ (a & c) ^ (b & c));
        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(t1);
        d = c;
        c = b;
        b = a;
        a = t1.wrapping_add(t2);
    }

    // Compute the current intermediate hash value.
    for (word, register) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *word = word.wrapping_add(register);
    }
}

// See `sha256_transform` for the array of the message schedule.
fn sha512_transform(state: &mut [u64; 8], data: &[u8; PG_SHA512_BLOCK_LENGTH]) {
    // The four logical functions that SHA-384 and SHA-512 use.
    #[allow(non_snake_case)]
    fn Sigma0_512(x: u64) -> u64 {
        x.rotate_right(28) ^ x.rotate_right(34) ^ x.rotate_right(39)
    }
    #[allow(non_snake_case)]
    fn Sigma1_512(x: u64) -> u64 {
        x.rotate_right(14) ^ x.rotate_right(18) ^ x.rotate_right(41)
    }
    fn sigma0_512(x: u64) -> u64 {
        x.rotate_right(1) ^ x.rotate_right(8) ^ (x >> 7)
    }
    fn sigma1_512(x: u64) -> u64 {
        x.rotate_right(19) ^ x.rotate_right(61) ^ (x >> 6)
    }

    let mut w512 = [0u64; 16];

    // Initialize the registers with the previous intermediate value.
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;

    for j in 0..80 {
        let w = if j < 16 {
            let bytes: [u8; 8] = data[8 * j..8 * j + 8].try_into().expect("eight bytes");
            w512[j] = u64::from_be_bytes(bytes);
            w512[j]
        } else {
            // A part of the expansion of the message block.
            let s0 = sigma0_512(w512[(j + 1) & 0x0f]);
            let s1 = sigma1_512(w512[(j + 14) & 0x0f]);
            w512[j & 0x0f] = w512[j & 0x0f]
                .wrapping_add(s1)
                .wrapping_add(w512[(j + 9) & 0x0f])
                .wrapping_add(s0);
            w512[j & 0x0f]
        };
        // Apply the SHA-512 compression function to update a..h.
        let t1 = h
            .wrapping_add(Sigma1_512(e))
            .wrapping_add((e & f) ^ (!e & g))
            .wrapping_add(K512[j])
            .wrapping_add(w);
        let t2 = Sigma0_512(a).wrapping_add((a & b) ^ (a & c) ^ (b & c));
        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(t1);
        d = c;
        c = b;
        b = a;
        a = t1.wrapping_add(t2);
    }

    // Compute the current intermediate hash value.
    for (word, register) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *word = word.wrapping_add(register);
    }
}
