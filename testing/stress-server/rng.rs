//! The random numbers of a test command.

use std::ops::{Deref, DerefMut};

use rand::seq::IndexedRandom;

#[cfg(not(antithesis))]
type Inner = rand::rngs::StdRng;
#[cfg(antithesis)]
type Inner = antithesis_sdk::random::AntithesisRng;

/// The source of all random choices of a test command. Under Antithesis, the
/// numbers come from the fuzzer, so that the fuzzer decides what a command
/// does. In other builds, the numbers come from a seed.
pub(crate) struct CommandRng {
    rng: Inner,
}

impl Deref for CommandRng {
    type Target = Inner;

    fn deref(&self) -> &Self::Target {
        &self.rng
    }
}

impl DerefMut for CommandRng {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.rng
    }
}

impl CommandRng {
    #[cfg(not(antithesis))]
    pub(crate) fn new(seed: u64) -> Self {
        use rand::SeedableRng;

        Self {
            rng: Inner::seed_from_u64(seed),
        }
    }

    #[cfg(antithesis)]
    pub(crate) fn new(_seed: u64) -> Self {
        Self {
            rng: antithesis_sdk::random::AntithesisRng,
        }
    }

    pub(crate) fn choose<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        #[cfg(not(antithesis))]
        return &items[rand::Rng::random_range(&mut self.rng, 0..items.len())];
        // This tells the fuzzer that the number selects one of a few options.
        #[cfg(antithesis)]
        antithesis_sdk::random::random_choice(items).expect("choose called on empty slice")
    }

    /// Select one item. The second part of each pair is the weight of the
    /// item: an item with weight 2 comes two times as often as an item with
    /// weight 1.
    pub(crate) fn choose_weighted<'a, T>(&mut self, items: &'a [(T, u32)]) -> &'a T {
        let (item, _) = items
            .choose_weighted(&mut self.rng, |(_, weight)| *weight)
            .expect("one item has a weight of more than zero");
        item
    }
}

#[cfg(all(test, not(antithesis)))]
mod tests {
    use std::collections::BTreeMap;

    use super::CommandRng;

    #[test]
    fn a_weighted_choice_gives_each_item_in_proportion_to_its_weight() {
        let mut rng = CommandRng::new(1);
        let items = [("never", 0), ("one", 1), ("three", 3)];
        let mut counts = BTreeMap::new();
        for _ in 0..4000 {
            *counts.entry(*rng.choose_weighted(&items)).or_insert(0) += 1;
        }
        // The seed is constant, so the counts are the same in each run. The
        // expected counts are 1000 and 3000.
        assert_eq!(counts.keys().copied().collect::<Vec<_>>(), ["one", "three"]);
        assert!((900..1100).contains(&counts["one"]), "{counts:?}");
    }
}
