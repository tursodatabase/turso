//! Port of `src/common/pg_prng.c`: the pseudorandom number generator of
//! PostgreSQL, which is the xoroshiro128** 1.0 algorithm of Blackman and
//! Vigna. It is not cryptographically strong.
//!
//! Not here: `pg_prng_uint64`, `pg_prng_int64`, `pg_prng_int64p`,
//! `pg_prng_uint32`, `pg_prng_int32`, `pg_prng_int32p` and `pg_prng_bool`,
//! which no function of `pseudorandomfuncs.c` calls.

/// `pg_prng_state`: the state vector of the generator. It is not all
/// zeros, because that is a fixed point of the algorithm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PgPrngState {
    s0: u64,
    s1: u64,
}

/// `pg_prng_seed`: initializes the state from a 64-bit integer.
pub(super) fn pg_prng_seed(mut seed: u64) -> PgPrngState {
    let s0 = splitmix64(&mut seed);
    let s1 = splitmix64(&mut seed);
    pg_prng_seed_check(PgPrngState { s0, s1 })
}

/// `pg_prng_fseed`: initializes the state from a double in the range
/// [-1.0, 1.0].
pub(super) fn pg_prng_fseed(fseed: f64) -> PgPrngState {
    // A double has about 52 bits of mantissa. The sign has an effect too.
    let seed = (((1u64 << 52) - 1) as f64 * fseed) as i64;
    pg_prng_seed(seed as u64)
}

/// The macro `pg_prng_strong_seed`: a state of random bits of the
/// cryptographic source `strong_random`, or None when the source fails.
pub(super) fn pg_prng_strong_seed(
    strong_random: impl FnOnce(&mut [u8]) -> bool,
) -> Option<PgPrngState> {
    // The C macro writes the random bytes over the struct.
    let mut bytes = [0u8; 16];
    if !strong_random(&mut bytes) {
        return None;
    }
    let (s0, s1) = bytes.split_at(8);
    Some(pg_prng_seed_check(PgPrngState {
        s0: u64::from_ne_bytes(s0.try_into().expect("eight bytes")),
        s1: u64::from_ne_bytes(s1.try_into().expect("eight bytes")),
    }))
}

/// `pg_prng_uint64_range`: a random `u64` chosen uniformly in the range
/// [rmin, rmax]. When the range is empty, the result is `rmin`.
fn pg_prng_uint64_range(state: &mut PgPrngState, rmin: u64, rmax: u64) -> u64 {
    let val = if rmax > rmin {
        // The bitmask rejection method gives an offset in 0..=range. Each
        // value is less than twice `range`, so the loop runs less than two
        // times on average.
        let range = rmax - rmin;
        // `63 - pg_leftmost_one_pos64(range)`.
        let rshift = range.leading_zeros();

        loop {
            let val = xoroshiro128ss(state) >> rshift;
            if val <= range {
                break val;
            }
        }
    } else {
        0
    };
    rmin.wrapping_add(val)
}

/// `pg_prng_int64_range`: a random `i64` chosen uniformly in the range
/// [rmin, rmax]. When the range is empty, the result is `rmin`.
pub(super) fn pg_prng_int64_range(state: &mut PgPrngState, rmin: i64, rmax: i64) -> i64 {
    if rmax > rmin {
        // `rmin as u64` is larger than `rmax as u64` when `rmin` is
        // negative, so the range starts at 0.
        let uval = (rmin as u64).wrapping_add(pg_prng_uint64_range(
            state,
            0,
            (rmax as u64).wrapping_sub(rmin as u64),
        ));
        // The C code converts a value larger than `PG_INT64_MAX` by hand,
        // because the conversion is implementation-defined in C. The
        // result is the two's complement value, as here.
        uval as i64
    } else {
        rmin
    }
}

/// `pg_prng_double`: a random double chosen uniformly in the range
/// [0.0, 1.0).
pub(super) fn pg_prng_double(state: &mut PgPrngState) -> f64 {
    let v = xoroshiro128ss(state);
    // `ldexp(v >> (64 - 52), -52)`: 52 random bits as the fraction. Both
    // operations are exact.
    (v >> (64 - 52)) as f64 * (1.0 / (1u64 << 52) as f64)
}

/// `pg_prng_double_normal`: a random double of the normal distribution
/// with the mean 0.0 and the standard deviation 1.0, by the Box-Muller
/// transform.
///
/// `log` and `sin` are functions of the C library in PostgreSQL, and the
/// methods of `f64` call the C library of the platform. The last digit of
/// a result can differ between two C libraries, as in `float.rs`.
pub(super) fn pg_prng_double_normal(state: &mut PgPrngState) -> f64 {
    // `pg_prng_double` gives [0, 1), but the transform needs two numbers
    // in (0, 1]: the logarithm of 0 is not a number of the distribution.
    let u1 = 1.0 - pg_prng_double(state);
    let u2 = 1.0 - pg_prng_double(state);

    // The Box-Muller transform gives one normal value.
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).sin()
}

/// `pg_prng_seed_check`: a state that the algorithm can use.
fn pg_prng_seed_check(state: PgPrngState) -> PgPrngState {
    // If the seed gave all zeros, use something that is not zero. These
    // are the parameters of Knuth's LCG.
    if state.s0 == 0 && state.s1 == 0 {
        PgPrngState {
            s0: 0x5851F42D4C957F2D,
            s1: 0x14057B7EF767814F,
        }
    } else {
        state
    }
}

/// The xoroshiro128** algorithm: a 64-bit number of a uniform
/// distribution. Updates the state vector for the next call.
fn xoroshiro128ss(state: &mut PgPrngState) -> u64 {
    let s0 = state.s0;
    let sx = state.s1 ^ s0;
    let val = s0.wrapping_mul(5).rotate_left(7).wrapping_mul(9);

    state.s0 = s0.rotate_left(24) ^ sx ^ (sx << 16);
    state.s1 = sx.rotate_left(37);

    val
}

/// Fills the state vector of xoroshiro128** from a 64-bit seed.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E3779B97F4A7C15);
    let mut val = *state;

    val = (val ^ (val >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    val = (val ^ (val >> 27)).wrapping_mul(0x94D049BB133111EB);

    val ^ (val >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_strong_seed_is_the_bytes_of_the_source() {
        let state = pg_prng_strong_seed(|bytes| {
            for (n, byte) in bytes.iter_mut().enumerate() {
                *byte = n as u8 + 1;
            }
            true
        });
        assert_eq!(
            state,
            Some(PgPrngState {
                s0: u64::from_ne_bytes([1, 2, 3, 4, 5, 6, 7, 8]),
                s1: u64::from_ne_bytes([9, 10, 11, 12, 13, 14, 15, 16]),
            })
        );
    }

    #[test]
    fn a_strong_seed_of_zeros_is_replaced() {
        let state = pg_prng_strong_seed(|_| true).unwrap();
        assert_eq!(
            state,
            PgPrngState {
                s0: 0x5851F42D4C957F2D,
                s1: 0x14057B7EF767814F,
            }
        );
    }

    #[test]
    fn a_source_that_fails_gives_no_seed() {
        assert_eq!(pg_prng_strong_seed(|_| false), None);
    }

    #[test]
    fn an_empty_range_gives_its_lower_bound() {
        let mut state = pg_prng_seed(0);
        let before = state;
        assert_eq!(pg_prng_uint64_range(&mut state, 7, 7), 7);
        assert_eq!(pg_prng_uint64_range(&mut state, 9, 7), 9);
        assert_eq!(pg_prng_int64_range(&mut state, -3, -3), -3);
        assert_eq!(pg_prng_int64_range(&mut state, 5, -5), 5);
        // An empty range does not use the generator.
        assert_eq!(state, before);
    }
}
