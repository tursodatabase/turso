//! Port of `src/common/md5.c`: the MD5 hash of RFC 1321, as PostgreSQL
//! computes it when it is built without OpenSSL.

/// `MD5_BUFLEN`: the count of bytes of one block.
const MD5_BUFLEN: usize = 64;

/// `MD5_DIGEST_LENGTH`.
pub(super) const MD5_DIGEST_LENGTH: usize = 16;

/// The count of bytes of the count of bits at the end of the last block.
const COUNT_LEN: usize = 8;

// The count of bits of each rotation.
const SA: u32 = 7;
const SB: u32 = 12;
const SC: u32 = 17;
const SD: u32 = 22;

const SE: u32 = 5;
const SF: u32 = 9;
const SG: u32 = 14;
const SH: u32 = 20;

const SI: u32 = 4;
const SJ: u32 = 11;
const SK: u32 = 16;
const SL: u32 = 23;

const SM: u32 = 6;
const SN: u32 = 10;
const SO: u32 = 15;
const SP: u32 = 21;

const MD5_A0: u32 = 0x67452301;
const MD5_B0: u32 = 0xefcdab89;
const MD5_C0: u32 = 0x98badcfe;
const MD5_D0: u32 = 0x10325476;

/// The integer part of 4294967296 times `abs(sin(i))`, where `i` is in
/// radians.
#[rustfmt::skip]
const T: [u32; 65] = [
    0,
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee,
    0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
    0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,

    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa,
    0xd62f105d, 0x2441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
    0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,

    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
    0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x4881d05,
    0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,

    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039,
    0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
    0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

/// `md5_paddat`: the byte 0x80 and then zeros.
const MD5_PADDAT: [u8; MD5_BUFLEN] = {
    let mut paddat = [0; MD5_BUFLEN];
    paddat[0] = 0x80;
    paddat
};

/// `pg_md5_ctx`: the state of one MD5 computation.
pub(super) struct PgMd5Ctx {
    /// `md5_sta` to `md5_std`.
    st: [u32; 4],
    /// `md5_n`: the count of bits of the input.
    n: u64,
    /// `md5_i`: the count of bytes of `buf` that hold input.
    i: usize,
    buf: [u8; MD5_BUFLEN],
}

/// `pg_md5_init`.
pub(super) fn pg_md5_init() -> PgMd5Ctx {
    PgMd5Ctx {
        st: [MD5_A0, MD5_B0, MD5_C0, MD5_D0],
        n: 0,
        i: 0,
        buf: [0; MD5_BUFLEN],
    }
}

/// `pg_md5_update`.
pub(super) fn pg_md5_update(ctx: &mut PgMd5Ctx, data: &[u8]) {
    let len = data.len();
    // From bytes to bits. The unsigned arithmetic of C wraps.
    ctx.n = ctx.n.wrapping_add((len as u64).wrapping_mul(8));
    let gap = MD5_BUFLEN - ctx.i;

    if len >= gap {
        ctx.buf[ctx.i..].copy_from_slice(&data[..gap]);
        md5_calc(&ctx.buf, &mut ctx.st);

        let mut blocks = data[gap..].chunks_exact(MD5_BUFLEN);
        for block in &mut blocks {
            md5_calc(block.try_into().expect("a block"), &mut ctx.st);
        }

        let rest = blocks.remainder();
        ctx.i = rest.len();
        ctx.buf[..ctx.i].copy_from_slice(rest);
    } else {
        ctx.buf[ctx.i..ctx.i + len].copy_from_slice(data);
        ctx.i += len;
    }
}

/// `pg_md5_final`.
pub(super) fn pg_md5_final(ctx: &mut PgMd5Ctx, dest: &mut [u8; MD5_DIGEST_LENGTH]) {
    md5_pad(ctx);
    md5_result(dest, ctx);
}

fn md5_pad(ctx: &mut PgMd5Ctx) {
    // The padding is not in the count of bits.
    let gap = MD5_BUFLEN - ctx.i;
    if gap > COUNT_LEN {
        ctx.buf[ctx.i..MD5_BUFLEN - COUNT_LEN].copy_from_slice(&MD5_PADDAT[..gap - COUNT_LEN]);
    } else {
        // This includes a gap of 8 bytes.
        ctx.buf[ctx.i..].copy_from_slice(&MD5_PADDAT[..gap]);
        md5_calc(&ctx.buf, &mut ctx.st);
        ctx.buf[..MD5_BUFLEN - COUNT_LEN]
            .copy_from_slice(&MD5_PADDAT[gap..gap + MD5_BUFLEN - COUNT_LEN]);
    }

    // The count of bits, least significant byte first.
    ctx.buf[MD5_BUFLEN - COUNT_LEN..].copy_from_slice(&ctx.n.to_le_bytes());

    md5_calc(&ctx.buf, &mut ctx.st);
}

fn md5_result(digest: &mut [u8; MD5_DIGEST_LENGTH], ctx: &PgMd5Ctx) {
    // Each word of the state, least significant byte first.
    for (bytes, word) in digest.chunks_exact_mut(4).zip(ctx.st) {
        bytes.copy_from_slice(&word.to_le_bytes());
    }
}

fn md5_calc(b64: &[u8; MD5_BUFLEN], st: &mut [u32; 4]) {
    let [mut a, mut b, mut c, mut d] = *st;

    // The 16 words of the block, least significant byte first.
    let x: [u32; 16] = std::array::from_fn(|k| {
        u32::from_le_bytes([b64[4 * k], b64[4 * k + 1], b64[4 * k + 2], b64[4 * k + 3]])
    });

    // `ROUND1` to `ROUND4` of the C code. They differ in the function of
    // three words: `F`, `G`, `H` and `I`.
    macro_rules! round {
        ($function:expr, $a:ident, $b:ident, $c:ident, $d:ident, $k:expr, $s:expr, $i:expr) => {
            let function: fn(u32, u32, u32) -> u32 = $function;
            $a = $a
                .wrapping_add(function($b, $c, $d))
                .wrapping_add(x[$k])
                .wrapping_add(T[$i]);
            $a = $a.rotate_left($s);
            $a = $b.wrapping_add($a);
        };
    }
    macro_rules! round1 {
        ($($args:tt)*) => { round!(|x, y, z| (x & y) | (!x & z), $($args)*) };
    }
    macro_rules! round2 {
        ($($args:tt)*) => { round!(|x, y, z| (x & z) | (y & !z), $($args)*) };
    }
    macro_rules! round3 {
        ($($args:tt)*) => { round!(|x, y, z| x ^ y ^ z, $($args)*) };
    }
    macro_rules! round4 {
        ($($args:tt)*) => { round!(|x, y, z| y ^ (x | !z), $($args)*) };
    }

    round1!(a, b, c, d, 0, SA, 1);
    round1!(d, a, b, c, 1, SB, 2);
    round1!(c, d, a, b, 2, SC, 3);
    round1!(b, c, d, a, 3, SD, 4);
    round1!(a, b, c, d, 4, SA, 5);
    round1!(d, a, b, c, 5, SB, 6);
    round1!(c, d, a, b, 6, SC, 7);
    round1!(b, c, d, a, 7, SD, 8);
    round1!(a, b, c, d, 8, SA, 9);
    round1!(d, a, b, c, 9, SB, 10);
    round1!(c, d, a, b, 10, SC, 11);
    round1!(b, c, d, a, 11, SD, 12);
    round1!(a, b, c, d, 12, SA, 13);
    round1!(d, a, b, c, 13, SB, 14);
    round1!(c, d, a, b, 14, SC, 15);
    round1!(b, c, d, a, 15, SD, 16);

    round2!(a, b, c, d, 1, SE, 17);
    round2!(d, a, b, c, 6, SF, 18);
    round2!(c, d, a, b, 11, SG, 19);
    round2!(b, c, d, a, 0, SH, 20);
    round2!(a, b, c, d, 5, SE, 21);
    round2!(d, a, b, c, 10, SF, 22);
    round2!(c, d, a, b, 15, SG, 23);
    round2!(b, c, d, a, 4, SH, 24);
    round2!(a, b, c, d, 9, SE, 25);
    round2!(d, a, b, c, 14, SF, 26);
    round2!(c, d, a, b, 3, SG, 27);
    round2!(b, c, d, a, 8, SH, 28);
    round2!(a, b, c, d, 13, SE, 29);
    round2!(d, a, b, c, 2, SF, 30);
    round2!(c, d, a, b, 7, SG, 31);
    round2!(b, c, d, a, 12, SH, 32);

    round3!(a, b, c, d, 5, SI, 33);
    round3!(d, a, b, c, 8, SJ, 34);
    round3!(c, d, a, b, 11, SK, 35);
    round3!(b, c, d, a, 14, SL, 36);
    round3!(a, b, c, d, 1, SI, 37);
    round3!(d, a, b, c, 4, SJ, 38);
    round3!(c, d, a, b, 7, SK, 39);
    round3!(b, c, d, a, 10, SL, 40);
    round3!(a, b, c, d, 13, SI, 41);
    round3!(d, a, b, c, 0, SJ, 42);
    round3!(c, d, a, b, 3, SK, 43);
    round3!(b, c, d, a, 6, SL, 44);
    round3!(a, b, c, d, 9, SI, 45);
    round3!(d, a, b, c, 12, SJ, 46);
    round3!(c, d, a, b, 15, SK, 47);
    round3!(b, c, d, a, 2, SL, 48);

    round4!(a, b, c, d, 0, SM, 49);
    round4!(d, a, b, c, 7, SN, 50);
    round4!(c, d, a, b, 14, SO, 51);
    round4!(b, c, d, a, 5, SP, 52);
    round4!(a, b, c, d, 12, SM, 53);
    round4!(d, a, b, c, 3, SN, 54);
    round4!(c, d, a, b, 10, SO, 55);
    round4!(b, c, d, a, 1, SP, 56);
    round4!(a, b, c, d, 8, SM, 57);
    round4!(d, a, b, c, 15, SN, 58);
    round4!(c, d, a, b, 6, SO, 59);
    round4!(b, c, d, a, 13, SP, 60);
    round4!(a, b, c, d, 4, SM, 61);
    round4!(d, a, b, c, 11, SN, 62);
    round4!(c, d, a, b, 2, SO, 63);
    round4!(b, c, d, a, 9, SP, 64);

    st[0] = st[0].wrapping_add(a);
    st[1] = st[1].wrapping_add(b);
    st[2] = st[2].wrapping_add(c);
    st[3] = st[3].wrapping_add(d);
}
