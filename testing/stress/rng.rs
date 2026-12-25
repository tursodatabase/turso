//! The random numbers of a test command.

use std::ops::{Deref, DerefMut};

use rand::Rng;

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
        return &items[self.rng.random_range(0..items.len())];
        // This tells the fuzzer that the number selects one of a few options.
        #[cfg(antithesis)]
        antithesis_sdk::random::random_choice(items).expect("choose called on empty slice")
    }

    /// Select one item. The second part of each pair is the weight of the
    /// item: an item with weight 2 comes two times as often as an item with
    /// weight 1.
    pub(crate) fn choose_weighted<'a, T>(&mut self, items: &'a [(T, u32)]) -> &'a T {
        let total: u32 = items.iter().map(|(_, weight)| weight).sum();
        let mut pick = self.rng.random_range(0..total);
        for (item, weight) in items {
            if pick < *weight {
                return item;
            }
            pick -= weight;
        }
        unreachable!("the pick is less than the sum of the weights")
    }
}
