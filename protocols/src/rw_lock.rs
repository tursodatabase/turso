//! The packed word of `TursoRwLock` in `core/storage/wal.rs`. One `u64` holds
//! a writer bit, a reader count and a 32-bit value:
//!
//! - bit 0: the writer bit.
//! - bits 1 to 31: the reader count.
//! - bits 32 to 63: the value.
//!
//! The functions here compute the word that a lock operation stores. The
//! shell in `wal.rs` loads the word, calls a function, and does the
//! compare-and-swap.

/// The writer bit.
pub const WRITER: u64 = 0b1;

/// The increment of the reader count.
pub const READER_INC: u64 = 0b10;

/// The mask of the 31 reader count bits.
pub const READER_COUNT_MASK: u64 = 0x7fff_ffffu64 << 1;

/// The mask of the 32 value bits.
pub const VALUE_MASK: u64 = 0xffff_ffffu64 << 32;

/// `TursoRwLock::has_writer`: a writer holds the lock.
pub fn has_writer(word: u64) -> bool {
    word & WRITER != 0
}

/// `TursoRwLock::has_readers`: one or more readers hold the lock.
pub fn has_readers(word: u64) -> bool {
    word & READER_COUNT_MASK != 0
}

/// `TursoRwLock::read`: the word after one more reader takes the lock, or
/// `None` when a writer holds it or the reader count is full. A full count
/// refuses the reader, so the count does not wrap to zero and let a writer in.
pub fn try_read(word: u64) -> Option<u64> {
    if has_writer(word) || word & READER_COUNT_MASK == READER_COUNT_MASK {
        return None;
    }
    Some(word.wrapping_add(READER_INC))
}

/// `TursoRwLock::write`: the word after a writer takes the lock, or `None`
/// when a writer or a reader holds it.
pub fn try_write(word: u64) -> Option<u64> {
    if has_writer(word) || has_readers(word) {
        return None;
    }
    Some(word | WRITER)
}

/// `TursoRwLock::unlock`: the word after the holder releases the lock. When
/// the writer bit is set, it clears the writer bit. Otherwise it removes one
/// reader; the shell asserts that a reader holds the lock.
pub fn unlock(word: u64) -> u64 {
    if has_writer(word) {
        word & !WRITER
    } else {
        word.wrapping_sub(READER_INC)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V: u64 = 0x1234_5678u64 << 32;

    #[test]
    fn readers_share_the_lock() {
        let w = try_read(V).unwrap();
        let w = try_read(w).unwrap();
        assert_eq!(w, V | (2 * READER_INC));
        assert!(has_readers(w));
        assert_eq!(try_write(w), None);
        assert_eq!(unlock(unlock(w)), V);
    }

    #[test]
    fn writer_excludes_all() {
        let w = try_write(V).unwrap();
        assert_eq!(w, V | WRITER);
        assert_eq!(try_write(w), None);
        assert_eq!(try_read(w), None);
        assert_eq!(unlock(w), V);
        assert_eq!(w & VALUE_MASK, V);
    }

    #[test]
    fn full_reader_count_refuses_a_reader() {
        let full = V | READER_COUNT_MASK;
        assert_eq!(try_read(full), None);
        assert_eq!(try_write(full), None);
    }
}
