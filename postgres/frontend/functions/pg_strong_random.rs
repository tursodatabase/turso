//! Port of `src/port/pg_strong_random.c`: random bytes of a cryptographic
//! source.

/// Fills `buf` with random bytes of the cryptographic source of the
/// operating system. False when the source fails.
///
/// PostgreSQL reads the bytes from OpenSSL, or from the random device of the
/// system when it is built without OpenSSL. `getrandom` reads the random
/// device of the system.
pub(super) fn pg_strong_random(buf: &mut [u8]) -> bool {
    getrandom::fill(buf).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_calls_give_different_bytes() {
        let mut first = [0u8; 32];
        let mut second = [0u8; 32];
        assert!(pg_strong_random(&mut first));
        assert!(pg_strong_random(&mut second));
        // Equal results have a probability of 2^-256.
        assert_ne!(first, second);
    }
}
