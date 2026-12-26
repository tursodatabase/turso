use fastbloom::BloomFilter as BloomFilterInner;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::alloc::{vec, TursoVecExt, Vec};
use crate::numeric::Numeric;
use crate::types::{Value, ValueRef};
use crate::Result;

/// A filter has room for at least this many keys. Such a filter takes about 1.2 KB.
const MIN_KEYS: usize = 1024;

/// A filter buffers at most this many hashes (4 MiB) before it sets its size.
const MAX_BUFFERED_HASHES: usize = 1 << 19;

/// The number of keys that a filter has room for when `MAX_BUFFERED_HASHES` keys are
/// inserted before the first lookup. More keys can be inserted after that, so there is
/// room for more. Such a filter takes about 2.5 MB.
const MAX_KEYS: usize = 4 * MAX_BUFFERED_HASHES;

/// The part of the missing keys that a filter lets through (1%).
const FALSE_POSITIVE_RATE: f64 = 0.01;

/// A bloom filter for fast probabilistic set membership testing.
///
/// Each bloom filter is associated with a cursor or operation that builds it
/// during ephemeral index/hash table construction.
///
/// A Bloom filter cannot grow, and with many more keys than it has room for, it lets
/// almost all missing keys through. The number of keys is not known when the first key
/// is inserted. Thus it buffers the hashes of its keys and builds the bits on the first
/// lookup, with room for all of them.
///
/// If the buffer is full before that, it builds the bits with room for `MAX_KEYS`, and
/// inserts later keys into the same bits. With more than `MAX_KEYS` keys, the false
/// positive rate is higher than `FALSE_POSITIVE_RATE`: about 13% with 2 times as many
/// keys, and 60% with 4 times as many.
pub struct BloomFilter {
    /// The buffer for the hashes of the keys, empty after `bits` is built
    hashes: Vec<u64>,
    /// Built on the first lookup, or when the buffer has `MAX_BUFFERED_HASHES`
    bits: Option<BloomFilterInner>,
}

impl Default for BloomFilter {
    fn default() -> Self {
        Self {
            hashes: vec![],
            bits: None,
        }
    }
}

impl fmt::Debug for BloomFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BloomFilter")
            .field("buffered_hashes", &self.hashes.len())
            .field("has_bits", &self.bits.is_some())
            .finish_non_exhaustive()
    }
}

impl BloomFilter {
    /// Inserts a Value into the bloom filter.
    /// Safety NOTE: does not accept NULL values.
    pub(super) fn insert_value(&mut self, value: &Value) -> Result<()> {
        if matches!(value, Value::Null) {
            return Ok(());
        }
        let mut hasher = rapidhash::fast::RapidHasher::default();
        hash_value(&mut hasher, &value.as_ref());
        self.insert_hash(hasher.finish())
    }

    /// Checks if a Value might be in the bloom filter.
    pub(super) fn contains_value(&mut self, value: &Value) -> bool {
        if matches!(value, Value::Null) {
            return false;
        }
        let mut hasher = rapidhash::fast::RapidHasher::default();
        hash_value(&mut hasher, &value.as_ref());
        let hash = hasher.finish();
        self.contains_hash(hash)
    }

    /// Inserts multiple owned Values as a composite key into the bloom filter.
    /// This is because bloom filters only support a single value insertion, so to handle multi
    /// join-key situations we hash the composite key into a single u64 and then insert that
    pub(super) fn insert_values(&mut self, values: &[&Value]) -> Result<()> {
        let mut hasher = rapidhash::fast::RapidHasher::default();
        for value in values {
            hash_value(&mut hasher, &value.as_ref());
        }
        self.insert_hash(hasher.finish())
    }

    /// Checks if multiple owned Values as a composite key might be in the bloom filter.
    pub(super) fn contains_values(&mut self, values: &[&Value]) -> bool {
        let mut hasher = rapidhash::fast::RapidHasher::default();
        for value in values {
            if matches!(value, Value::Null) {
                // if any value is NULL, we can never have a match
                return false;
            }
            hash_value(&mut hasher, &value.as_ref());
        }
        let hash = hasher.finish();
        self.contains_hash(hash)
    }

    pub fn clear(&mut self) {
        self.hashes.clear();
        self.bits = None;
    }

    fn insert_hash(&mut self, hash: u64) -> Result<()> {
        if let Some(bits) = &mut self.bits {
            bits.insert_hash(hash);
            return Ok(());
        }
        self.hashes.try_push(hash)?;
        if self.hashes.len() == MAX_BUFFERED_HASHES {
            self.make_bits(MAX_KEYS);
        }
        Ok(())
    }

    fn contains_hash(&mut self, hash: u64) -> bool {
        if self.bits.is_none() {
            self.make_bits(self.hashes.len().max(MIN_KEYS));
        }
        self.bits
            .as_ref()
            .expect("make_bits makes the bits")
            .contains_hash(hash)
    }

    /// Makes the bits with room for `num_keys` keys, and moves the buffered hashes there.
    #[cold]
    fn make_bits(&mut self, num_keys: usize) {
        let mut bits =
            BloomFilterInner::with_false_pos(FALSE_POSITIVE_RATE).expected_items(num_keys);
        for hash in std::mem::replace(&mut self.hashes, vec![]) {
            bits.insert_hash(hash);
        }
        self.bits = Some(bits);
    }
}

/// Hashes an owned Value into the provided hasher.
fn hash_value<H: Hasher>(hasher: &mut H, value: &ValueRef) {
    match value {
        // do nothing for NULLs as we will always return false for set membership
        ValueRef::Null => {}
        ValueRef::Numeric(Numeric::Integer(i)) => {
            // Hash integers in the same bucket as numerically equivalent REALs so
            // bloom-filter membership can never return a false-negative for e.g. 10 vs 10.0.
            let f = *i as f64;
            if (f as i64) == *i && f.is_finite() {
                hash_numeric(hasher, f);
            } else {
                // Fallback to the integer domain when the float representation would lose precision.
                1u8.hash(hasher);
                i.hash(hasher);
            }
        }
        ValueRef::Numeric(Numeric::Float(f)) => {
            hash_numeric(hasher, f64::from(*f));
        }
        ValueRef::Text(s) => {
            3u8.hash(hasher);
            s.as_str().hash(hasher);
        }
        ValueRef::Blob(b) => {
            4u8.hash(hasher);
            b.hash(hasher);
        }
    }
}

/// Hashes numeric values (both INTEGER and REAL) into the same domain to mirror SQLite's
/// numeric comparison semantics (e.g. 10 == 10.0, -0.0 == 0.0).
fn hash_numeric<H: Hasher>(hasher: &mut H, f: f64) {
    const NUMERIC_TAG: u8 = 2;
    let bits = crate::Double::new(f).canonical_bits();
    NUMERIC_TAG.hash(hasher);
    bits.hash(hasher);
}

#[cfg(test)]
mod bloomtests {
    use super::*;
    use crate::types::Text;

    #[test]
    fn nan_representations_have_no_bloom_false_negatives() {
        let mut filter = BloomFilter::default();
        filter.insert_value(&Value::from_f64(f64::NAN)).unwrap();
        for bits in [
            0x7ff8_0000_0000_0000u64,
            0xfff8_0000_0000_0001,
            0x7ff0_0000_0000_0001,
            0x7fff_ffff_ffff_ffff,
        ] {
            assert!(filter.contains_value(&Value::from_f64(f64::from_bits(bits))));
        }
    }

    #[test]
    fn test_bloom_filter_i64() {
        let mut bf = filter_with_keys(1..4);

        // These should definitely be found (no false negatives)
        assert!(bf.contains_value(&Value::from_i64(1)));
        assert!(bf.contains_value(&Value::from_i64(2)));
        assert!(bf.contains_value(&Value::from_i64(3)));
    }

    #[test]
    fn test_bloom_filter_values() {
        let mut bf = BloomFilter::default();

        let int_val = Value::from_i64(42);
        let text_val = Value::Text(Text::new("hello".to_string()));
        let null_val = Value::Null;

        bf.insert_value(&int_val).unwrap();
        bf.insert_value(&text_val).unwrap();
        bf.insert_value(&null_val).unwrap();

        assert!(bf.contains_value(&int_val));
        assert!(bf.contains_value(&text_val));
        // NULLs are not hashed into the filter, so membership should be false.
        assert!(!bf.contains_value(&null_val));
    }

    /// The filter has room for all of its keys, also when their number is not known before.
    #[test]
    fn test_bloom_filter_false_positive_rate() {
        for num_keys in [1_000, 10_000, 200_000] {
            let mut bf = filter_with_keys(0..num_keys);
            assert_contains_all(&mut bf, 0..num_keys);
            assert_false_positive_rate_below(&mut bf, num_keys, 0.02);
        }
    }

    #[test]
    fn test_bloom_filter_with_more_keys_than_it_buffers() {
        let num_keys = MAX_BUFFERED_HASHES as i64 + 10_000;
        let mut bf = filter_with_keys(0..num_keys);
        assert!(bf.hashes.is_empty());
        assert_contains_all(&mut bf, 0..num_keys);
        assert_false_positive_rate_below(&mut bf, num_keys, 0.02);
    }

    #[test]
    fn test_bloom_filter_insert_after_lookup_and_clear() {
        let mut bf = filter_with_keys(0..100);
        assert_contains_all(&mut bf, 0..100);
        bf.insert_value(&Value::from_i64(100)).unwrap();
        assert_contains_all(&mut bf, 0..101);

        bf.clear();
        assert!(!bf.contains_value(&Value::from_i64(1)));
        bf.insert_value(&Value::from_i64(1)).unwrap();
        assert!(bf.contains_value(&Value::from_i64(1)));
    }

    #[test]
    fn test_bloom_filter_numeric_equivalence() {
        let mut bf = BloomFilter::default();

        // Zero variants should all be found regardless of sign or int/float representation
        let zero_float = Value::from_f64(0.0);
        let zero_neg_float = Value::from_f64(-0.0);
        let zero_int = Value::from_i64(0);
        bf.insert_value(&zero_float).unwrap();
        assert!(bf.contains_value(&zero_float));
        assert!(bf.contains_value(&zero_neg_float));
        assert!(bf.contains_value(&zero_int));

        // Integer/float representations of the same numeric value should match
        let ten_int = Value::from_i64(10);
        let ten_float = Value::from_f64(10.0);
        bf.insert_value(&ten_int).unwrap();
        assert!(bf.contains_value(&ten_int));
        assert!(bf.contains_value(&ten_float));

        let neg_ten_float = Value::from_f64(-10.0);
        let neg_ten_int = Value::from_i64(-10);
        bf.insert_value(&neg_ten_float).unwrap();
        assert!(bf.contains_value(&neg_ten_float));
        assert!(bf.contains_value(&neg_ten_int));
    }

    fn filter_with_keys(keys: std::ops::Range<i64>) -> BloomFilter {
        let mut filter = BloomFilter::default();
        for key in keys {
            filter.insert_value(&Value::from_i64(key)).unwrap();
        }
        filter
    }

    fn assert_contains_all(filter: &mut BloomFilter, keys: std::ops::Range<i64>) {
        for key in keys {
            assert!(filter.contains_value(&Value::from_i64(key)), "key {key}");
        }
    }

    /// Looks up keys from `first_missing` on, which the filter must not have.
    fn assert_false_positive_rate_below(filter: &mut BloomFilter, first_missing: i64, max: f64) {
        const LOOKUPS: i64 = 10_000;
        let false_positives = (first_missing..first_missing + LOOKUPS)
            .filter(|key| filter.contains_value(&Value::from_i64(*key)))
            .count();
        let rate = false_positives as f64 / LOOKUPS as f64;
        assert!(rate < max, "false positive rate {rate} is not below {max}");
    }
}
