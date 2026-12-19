//! The order of the values of an enum type.
//!
//! A column stores the id of a label, and a comparison of the values it reads
//! compares the labels, so the order ranks both an integer id and a text
//! label to the rank of the same entry. Any other value sorts after the
//! entries, in SQLite's order, and NULL sorts first.
//!
//! The rank of an id is kept for as long as the database is open and never
//! changes: ranks are byte strings, and a new label gets a rank between the
//! ranks of its neighbours, so there is always room. So an index, a sorter or
//! a hash table that was made before a label was added stays right. The
//! labels are not in that table. A label names an id only in the definition
//! of the type that has it, so a definition that was rolled back or replaced
//! cannot change what a label of another one means.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use crate::numeric::Numeric;
use crate::sync::{Arc, Mutex};
use crate::types::EnumValue;
use crate::{HashMap, LimboError, Result, ValueRef};
use arc_swap::ArcSwap;

use super::hash_sqlite_value;

/// Where a list of labels that is registered comes from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RankSource {
    /// A definition read from the database: a committed one.
    Loaded,
    /// A definition that a statement of this connection has just made, and
    /// that can still be rolled back, or lose to a statement of another
    /// process.
    Added,
}

/// The ranks of the enum types of one database, by the identity of the type.
#[derive(Default)]
pub struct EnumRanks {
    tables: Mutex<HashMap<u64, Arc<RankedValues>>>,
}

impl std::fmt::Debug for EnumRanks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EnumRanks")
    }
}

impl EnumRanks {
    /// The order of the enum type with `identity` and the labels `values`, in
    /// the order the type sorts them. A label that the database has not seen
    /// gets a rank, and one that it has seen keeps its rank.
    ///
    /// A rank that a definition of `Added` gave to an id stays tentative
    /// until a definition of `Loaded` has the id. If such a definition puts
    /// the id elsewhere, the id was given up (rolled back, or lost to another
    /// process that took the same id) and gets a new rank. Fails when `values`
    /// is not in the order that the ranks of its ids give and no tentative
    /// rank can be given anew, which only a damaged definition can be.
    pub fn order(
        &self,
        identity: u64,
        values: &[EnumValue],
        source: RankSource,
    ) -> Result<super::TypeOrdering> {
        let ranks = Arc::clone(self.tables.lock().entry(identity).or_insert_with(|| {
            Arc::new(RankedValues {
                adding: Mutex::new(()),
                table: ArcSwap::from_pointee(RankTable::default()),
            })
        }));
        ranks.add(identity, values, source)?;
        let mut by_label: Vec<(String, i64)> = values
            .iter()
            .map(|value| (value.label.clone(), value.id))
            .collect();
        by_label.sort_unstable();
        Ok(super::TypeOrdering(super::Kind::Ranked(Ranked(Arc::new(
            Order {
                ranks,
                labels: LabelMap { by_label },
            },
        )))))
    }

    /// The largest id that the type with `identity` has had in this database,
    /// including the ids of a definition that was rolled back, so that no
    /// new label reuses one.
    pub(crate) fn largest_id(&self, identity: u64) -> Option<i64> {
        let ranks = Arc::clone(self.tables.lock().get(&identity)?);
        ranks.table.load().by_id.last().map(|(id, ..)| *id)
    }
}

/// The ranks of the ids of one enum type, which only gain entries.
struct RankedValues {
    adding: Mutex<()>,
    table: ArcSwap<RankTable>,
}

#[derive(Default)]
struct RankTable {
    /// `(id, rank, whether a definition of `Loaded` has the id)`, sorted by
    /// id.
    by_id: Vec<(i64, Box<[u8]>, bool)>,
}

/// The labels of one definition of an enum type and the id of each.
struct LabelMap {
    /// `(label, id)`, sorted by label.
    by_label: Vec<(String, i64)>,
}

impl RankedValues {
    /// Adds the ids of `values` that the table does not have, and gives a new
    /// rank to the tentative ones that `values` puts elsewhere.
    fn add(&self, identity: u64, values: &[EnumValue], source: RankSource) -> Result<()> {
        let _adding = self.adding.lock();
        let current = self.table.load_full();
        let known: Vec<Option<(&[u8], bool)>> = values
            .iter()
            .map(|value| current.entry_of_id(value.id))
            .collect();
        let loaded = source == RankSource::Loaded;
        let mut ranks: Vec<Vec<u8>> = Vec::with_capacity(values.len());
        for (position, value) in values.iter().enumerate() {
            let previous = ranks.last().map_or(&[][..], Vec::as_slice);
            let in_order = |rank: &[u8]| ranks.is_empty() || rank > previous;
            let next = || {
                let mut later = known[position + 1..]
                    .iter()
                    .flatten()
                    .filter(|(rank, _)| in_order(rank));
                let first = later.clone().map(|(rank, _)| *rank).next();
                let first_committed = later
                    .find(|(_, committed)| *committed)
                    .map(|(rank, _)| *rank);
                match (loaded, first_committed, first) {
                    (true, Some(committed), Some(first)) if first < committed => Some(first),
                    (true, Some(committed), _) => Some(committed),
                    (_, _, first) => first,
                }
            };
            let fresh = || {
                let bound = next();
                let taken = |rank: &[u8]| {
                    current.by_id.iter().any(|(_, taken, _)| **taken == *rank)
                        || ranks.iter().any(|taken| taken.as_slice() == rank)
                };
                let mut rank = between(previous, bound);
                while taken(&rank) {
                    rank = between(&rank, bound);
                }
                rank
            };
            let rank = match known[position] {
                Some((rank, committed))
                    if in_order(rank)
                        && (committed || !loaded || next().is_none_or(|next| rank < next)) =>
                {
                    rank.to_vec()
                }
                Some((_, false)) => fresh(),
                Some(_) => {
                    let message = format!(
                        "the labels of enum type {identity} are not in the order of their ranks, at label '{}'",
                        value.label
                    );
                    return Err(if loaded {
                        LimboError::Corrupt(message)
                    } else {
                        LimboError::ParseError(message)
                    });
                }
                None => fresh(),
            };
            ranks.push(rank);
        }
        let mut by_id: Vec<(i64, Box<[u8]>, bool)> = current.by_id.clone();
        let mut changed = false;
        for ((value, rank), known) in values.iter().zip(ranks).zip(known) {
            let at = by_id.binary_search_by_key(&value.id, |(id, ..)| *id);
            match (at, known) {
                (Ok(at), Some((old, committed))) => {
                    let rank = if *old == *rank {
                        by_id[at].1.clone()
                    } else {
                        rank.into()
                    };
                    let committed = committed || loaded;
                    if by_id[at].1 != rank || by_id[at].2 != committed {
                        by_id[at] = (value.id, rank, committed);
                        changed = true;
                    }
                }
                (Err(at), _) => {
                    by_id.insert(at, (value.id, rank.into_boxed_slice(), loaded));
                    changed = true;
                }
                (Ok(_), None) => unreachable!("a known id has an entry"),
            }
        }
        if changed {
            self.table.store(Arc::new(RankTable { by_id }));
        }
        Ok(())
    }
}

impl RankTable {
    fn rank_of_id(&self, id: i64) -> Option<&[u8]> {
        self.entry_of_id(id).map(|(rank, _)| rank)
    }

    fn entry_of_id(&self, id: i64) -> Option<(&[u8], bool)> {
        self.by_id
            .binary_search_by_key(&id, |(id, ..)| *id)
            .ok()
            .map(|position| (&*self.by_id[position].1, self.by_id[position].2))
    }
}

/// A rank that sorts after `a` and before `b`, or after `a` when there is no
/// `b`. `a` is empty to sort before everything. Ranks are compared as byte
/// strings, and none ends in a zero byte, so there is always room between
/// two ranks.
fn between(a: &[u8], b: Option<&[u8]>) -> Vec<u8> {
    let Some(b) = b else {
        return after(a);
    };
    let mut rank = Vec::new();
    let mut at = 0;
    loop {
        let from_a = a.get(at).copied().unwrap_or(0);
        let Some(&from_b) = b.get(at) else {
            return after(a);
        };
        if from_a == from_b {
            rank.push(from_a);
            at += 1;
        } else if from_b - from_a > 1 {
            rank.push(from_a + (from_b - from_a) / 2);
            return rank;
        } else {
            rank.push(from_a);
            rank.extend(after(a.get(at + 1..).unwrap_or(&[])));
            return rank;
        }
    }
}

/// A rank that sorts after `a`.
fn after(a: &[u8]) -> Vec<u8> {
    match a.split_first() {
        None => vec![128],
        Some((&first, _)) if first < u8::MAX => vec![first + (u8::MAX - first).div_ceil(2)],
        Some((_, rest)) => {
            let mut rank = vec![u8::MAX];
            rank.extend(after(rest));
            rank
        }
    }
}

/// An order of an enum type: the ranks of the type and the labels of one
/// definition of it. A handle keeps them alive, so an order that outlives its
/// database stays valid.
#[derive(Clone)]
pub(super) struct Ranked(Arc<Order>);

struct Order {
    ranks: Arc<RankedValues>,
    labels: LabelMap,
}

impl Ranked {
    /// What identifies the order: the type. Two definitions of one type
    /// order the stored ids the same way, which is what an index keeps, so
    /// they are the same order for the planner.
    pub(super) fn address(&self) -> *const () {
        Arc::as_ptr(&self.0.ranks).cast()
    }

    pub(super) fn compare(&self, left: ValueRef, right: ValueRef) -> Ordering {
        let table = self.0.ranks.table.load();
        let labels = &self.0.labels;
        key(&table, labels, left).cmp(&key(&table, labels, right))
    }

    pub(super) fn hash(&self, value: ValueRef, mut state: &mut dyn Hasher) {
        let table = self.0.ranks.table.load();
        match key(&table, &self.0.labels, value) {
            RankedKey::Null => 0u8.hash(&mut state),
            RankedKey::Ranked(rank) => {
                1u8.hash(&mut state);
                rank.hash(&mut state);
            }
            RankedKey::Other(value) => {
                2u8.hash(&mut state);
                hash_sqlite_value(value, &mut state);
            }
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum RankedKey<'a> {
    Null,
    Ranked(&'a [u8]),
    Other(ValueRef<'a>),
}

fn key<'a>(table: &'a RankTable, labels: &LabelMap, value: ValueRef<'a>) -> RankedKey<'a> {
    let rank = match value {
        ValueRef::Null => return RankedKey::Null,
        ValueRef::Numeric(Numeric::Integer(id)) => table.rank_of_id(id),
        ValueRef::Text(text) => labels
            .by_label
            .binary_search_by(|(label, _)| label.as_str().cmp(text.as_str()))
            .ok()
            .and_then(|position| table.rank_of_id(labels.by_label[position].1)),
        _ => None,
    };
    match rank {
        Some(rank) => RankedKey::Ranked(rank),
        None => RankedKey::Other(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::AsValueRef;
    use crate::{Value, ValueRef};
    use std::collections::hash_map::DefaultHasher;

    trait OrderLoaded {
        fn order_loaded(
            &self,
            identity: u64,
            values: &[EnumValue],
        ) -> Result<super::super::TypeOrdering>;
    }

    impl OrderLoaded for EnumRanks {
        fn order_loaded(
            &self,
            identity: u64,
            values: &[EnumValue],
        ) -> Result<super::super::TypeOrdering> {
            self.order(identity, values, RankSource::Loaded)
        }
    }

    fn values(entries: &[(i64, &str)]) -> Vec<EnumValue> {
        entries
            .iter()
            .map(|(id, label)| EnumValue {
                id: *id,
                label: (*label).to_string(),
            })
            .collect()
    }

    fn int(id: i64) -> Value {
        Value::from_i64(id)
    }

    fn text(label: &str) -> Value {
        Value::from_text(label.to_string())
    }

    fn compare(ordering: &super::super::TypeOrdering, left: &Value, right: &Value) -> Ordering {
        ordering.compare(left.as_value_ref(), right.as_value_ref())
    }

    fn hash_of(ordering: &super::super::TypeOrdering, value: &Value) -> u64 {
        let mut hasher = DefaultHasher::new();
        ordering.hash(value.as_value_ref(), &mut hasher);
        hasher.finish()
    }

    fn assert_in_order(ordering: &super::super::TypeOrdering, groups: &[&[Value]]) {
        for (i, left_group) in groups.iter().enumerate() {
            for (j, right_group) in groups.iter().enumerate() {
                for left in left_group.iter() {
                    for right in right_group.iter() {
                        assert_eq!(
                            compare(ordering, left, right),
                            i.cmp(&j),
                            "{left:?} vs {right:?}"
                        );
                        if i == j {
                            assert_eq!(hash_of(ordering, left), hash_of(ordering, right));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn an_order_stays_valid_after_its_registry_is_dropped() {
        let ranks = EnumRanks::default();
        let ordering = ranks
            .order_loaded(1, &values(&[(30, "sad"), (10, "ok"), (20, "happy")]))
            .unwrap();
        drop(ranks);
        assert_in_order(
            &ordering,
            &[
                &[int(30), text("sad")],
                &[int(10), text("ok")],
                &[int(20), text("happy")],
            ],
        );
    }

    #[test]
    fn the_ranks_of_a_registry_are_freed_with_it_and_its_last_order() {
        let ranks = EnumRanks::default();
        let ordering = ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b")]))
            .unwrap();
        let weak = Arc::downgrade(&ranks.tables.lock()[&1]);
        drop(ranks);
        assert!(weak.upgrade().is_some(), "an order still holds the ranks");
        drop(ordering);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn entries_sort_in_the_order_of_the_list() {
        let ranks = EnumRanks::default();
        let ordering = ranks
            .order_loaded(1, &values(&[(30, "sad"), (10, "ok"), (20, "happy")]))
            .unwrap();
        assert_in_order(
            &ordering,
            &[
                &[Value::Null],
                &[int(30), text("sad")],
                &[int(10), text("ok")],
                &[int(20), text("happy")],
                &[int(5)],
                &[int(40)],
                &[text("a")],
                &[text("b")],
            ],
        );
    }

    #[test]
    fn the_same_enum_type_is_the_same_order_whatever_its_labels_and_another_type_is_not() {
        let ranks = EnumRanks::default();
        let list = values(&[(1, "a"), (2, "b")]);
        let renamed = values(&[(1, "a"), (2, "z")]);
        assert_eq!(
            ranks.order_loaded(1, &list).unwrap(),
            ranks.order_loaded(1, &list).unwrap()
        );
        assert_eq!(
            ranks.order_loaded(1, &list).unwrap(),
            ranks.order_loaded(1, &renamed).unwrap()
        );
        assert_ne!(
            ranks.order_loaded(1, &list).unwrap(),
            ranks.order_loaded(2, &list).unwrap()
        );
    }

    #[test]
    fn a_label_added_between_two_keeps_the_order_of_the_others() {
        let ranks = EnumRanks::default();
        let before = ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b"), (3, "c")]))
            .unwrap();
        let after = ranks
            .order_loaded(1, &values(&[(1, "a"), (4, "x"), (2, "b"), (3, "c")]))
            .unwrap();
        for ordering in [&before, &after] {
            assert_in_order(ordering, &[&[int(1)], &[int(4)], &[int(2)], &[int(3)]]);
        }
        assert_in_order(
            &after,
            &[&[text("a")], &[text("x")], &[text("b")], &[text("c")]],
        );
    }

    #[test]
    fn a_definition_that_was_replaced_keeps_the_meaning_of_its_labels() {
        let ranks = EnumRanks::default();
        let first = ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b")]))
            .unwrap();
        let second = ranks
            .order_loaded(1, &values(&[(1, "old_a"), (2, "b"), (3, "a")]))
            .unwrap();
        assert_eq!(compare(&first, &text("a"), &text("b")), Ordering::Less);
        assert_eq!(compare(&second, &text("a"), &text("b")), Ordering::Greater);
        assert_eq!(compare(&second, &text("old_a"), &text("b")), Ordering::Less);
        assert_eq!(compare(&first, &int(3), &int(2)), Ordering::Greater);
        assert_eq!(
            compare(&first, &text("old_a"), &text("b")),
            Ordering::Greater
        );
    }

    #[test]
    fn largest_id_remembers_the_ids_of_a_definition_that_was_dropped() {
        let ranks = EnumRanks::default();
        assert_eq!(ranks.largest_id(1), None);
        ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b")]))
            .unwrap();
        ranks
            .order_loaded(1, &values(&[(1, "a"), (7, "x"), (2, "b")]))
            .unwrap();
        ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b")]))
            .unwrap();
        assert_eq!(ranks.largest_id(1), Some(7));
        assert_eq!(ranks.largest_id(2), None);
    }

    #[test]
    fn databases_do_not_share_ranks() {
        let one = EnumRanks::default();
        let other = EnumRanks::default();
        let first = one
            .order_loaded(1, &values(&[(1, "a"), (2, "b"), (3, "c")]))
            .unwrap();
        let second = other
            .order_loaded(1, &values(&[(1, "c"), (2, "b"), (3, "a")]))
            .unwrap();
        assert_eq!(compare(&first, &int(1), &int(3)), Ordering::Less);
        assert_eq!(compare(&second, &int(1), &int(3)), Ordering::Less);
        assert_eq!(compare(&first, &text("a"), &text("c")), Ordering::Less);
        assert_eq!(compare(&second, &text("c"), &text("a")), Ordering::Less);
    }

    #[test]
    fn a_definition_out_of_the_order_of_its_ranks_is_refused() {
        let ranks = EnumRanks::default();
        ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b")]))
            .unwrap();
        let refused = ranks.order_loaded(1, &values(&[(2, "b"), (1, "a")]));
        assert!(
            matches!(refused, Err(LimboError::Corrupt(_))),
            "{refused:?}"
        );
        assert_eq!(ranks.largest_id(1), Some(2));
    }

    #[test]
    fn an_empty_enum_and_a_one_label_enum_have_an_order() {
        let ranks = EnumRanks::default();
        let empty = ranks.order_loaded(1, &[]).unwrap();
        assert_eq!(compare(&empty, &Value::Null, &int(1)), Ordering::Less);
        let one = ranks.order_loaded(2, &values(&[(5, "only")])).unwrap();
        assert_in_order(&one, &[&[Value::Null], &[int(5), text("only")], &[int(6)]]);
    }

    #[test]
    fn ranks_between_two_ranks_keep_their_order_and_never_end_in_zero() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut ranks: Vec<Vec<u8>> = Vec::new();
        for step in 0..3000 {
            let position = match step % 4 {
                0 => 0,
                1 => ranks.len(),
                2 => ranks.len() / 2,
                _ => (next() as usize) % (ranks.len() + 1),
            };
            let before = if position == 0 {
                &[][..]
            } else {
                ranks[position - 1].as_slice()
            };
            let after = ranks.get(position).map(Vec::as_slice);
            let rank = between(before, after);
            assert!(rank.as_slice() > before, "{rank:?} after {before:?}");
            assert!(after.is_none_or(|after| rank.as_slice() < after));
            assert_ne!(rank.last(), Some(&0));
            ranks.insert(position, rank);
        }
        assert!(ranks.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn a_rank_added_many_times_in_one_place_stays_short() {
        let mut ranks: Vec<Vec<u8>> = vec![between(&[], None)];
        for _ in 0..500 {
            let rank = between(&ranks[0], ranks.get(1).map(Vec::as_slice));
            ranks.insert(1, rank);
        }
        assert!(ranks.iter().all(|rank| rank.len() < 600));
        assert!(ranks.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn a_value_that_is_not_an_entry_sorts_by_sqlite_order_after_the_entries() {
        let ranks = EnumRanks::default();
        let ordering = ranks.order_loaded(1, &values(&[(1, "a")])).unwrap();
        assert_eq!(
            ordering.compare(ValueRef::Blob(&[1]), int(1).as_value_ref()),
            Ordering::Greater
        );
        assert_eq!(compare(&ordering, &text("zzz"), &int(7)), Ordering::Greater);
    }

    #[test]
    fn an_id_that_a_rolled_back_definition_took_is_given_a_new_rank() {
        let ranks = EnumRanks::default();
        ranks
            .order(1, &values(&[(1, "a"), (2, "b")]), RankSource::Loaded)
            .unwrap();
        ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "z")]),
                RankSource::Added,
            )
            .unwrap();
        let ordering = ranks
            .order(
                1,
                &values(&[(1, "a"), (3, "x"), (2, "b")]),
                RankSource::Loaded,
            )
            .unwrap();
        assert_in_order(
            &ordering,
            &[
                &[int(1), text("a")],
                &[int(3), text("x")],
                &[int(2), text("b")],
            ],
        );
        assert_eq!(compare(&ordering, &text("z"), &int(2)), Ordering::Greater);
    }

    #[test]
    fn an_id_that_a_rolled_back_statement_took_is_given_a_new_rank_by_the_next_statement() {
        let ranks = EnumRanks::default();
        ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "c")]),
                RankSource::Loaded,
            )
            .unwrap();
        ranks
            .order(
                1,
                &values(&[(1, "a"), (4, "x"), (2, "b"), (3, "c")]),
                RankSource::Added,
            )
            .unwrap();
        let ordering = ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "c"), (4, "y")]),
                RankSource::Added,
            )
            .unwrap();
        assert_in_order(
            &ordering,
            &[
                &[int(1), text("a")],
                &[int(2), text("b")],
                &[int(3), text("c")],
                &[int(4), text("y")],
            ],
        );
    }

    #[test]
    fn an_id_that_another_process_took_at_the_end_is_given_a_new_rank() {
        let ranks = EnumRanks::default();
        ranks
            .order(1, &values(&[(1, "a"), (2, "b")]), RankSource::Loaded)
            .unwrap();
        ranks
            .order(
                1,
                &values(&[(1, "a"), (3, "z"), (2, "b")]),
                RankSource::Added,
            )
            .unwrap();
        let ordering = ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "x")]),
                RankSource::Loaded,
            )
            .unwrap();
        assert_in_order(
            &ordering,
            &[
                &[int(1), text("a")],
                &[int(2), text("b")],
                &[int(3), text("x")],
            ],
        );
    }

    #[test]
    fn a_definition_that_was_loaded_never_gets_a_new_rank() {
        let ranks = EnumRanks::default();
        ranks
            .order_loaded(1, &values(&[(1, "a"), (2, "b"), (3, "c")]))
            .unwrap();
        let swapped = values(&[(1, "a"), (3, "c"), (2, "b")]);
        let loaded = ranks.order(1, &swapped, RankSource::Loaded);
        assert!(matches!(loaded, Err(LimboError::Corrupt(_))), "{loaded:?}");
        let added = ranks.order(1, &swapped, RankSource::Added);
        assert!(matches!(added, Err(LimboError::ParseError(_))), "{added:?}");
    }

    #[test]
    fn a_tentative_rank_that_a_definition_added_keeps_the_order_when_it_is_loaded() {
        let ranks = EnumRanks::default();
        ranks
            .order(1, &values(&[(1, "a"), (2, "b")]), RankSource::Loaded)
            .unwrap();
        let added = ranks
            .order(
                1,
                &values(&[(1, "a"), (3, "x"), (2, "b")]),
                RankSource::Added,
            )
            .unwrap();
        let loaded = ranks
            .order(
                1,
                &values(&[(1, "a"), (3, "x"), (2, "b")]),
                RankSource::Loaded,
            )
            .unwrap();
        assert_eq!(added, loaded);
        assert_in_order(
            &loaded,
            &[
                &[int(1), text("a")],
                &[int(3), text("x")],
                &[int(2), text("b")],
            ],
        );
        let refused = ranks.order(
            1,
            &values(&[(3, "x"), (1, "a"), (2, "b")]),
            RankSource::Loaded,
        );
        assert!(refused.is_err());
    }

    #[test]
    fn a_new_id_never_gets_the_rank_of_an_id_that_was_rolled_back() {
        let ranks = EnumRanks::default();
        ranks
            .order(1, &values(&[(1, "a"), (2, "b")]), RankSource::Loaded)
            .unwrap();
        let rolled_back = ranks
            .order(
                1,
                &values(&[(1, "a"), (3, "x"), (2, "b")]),
                RankSource::Added,
            )
            .unwrap();
        let replacement = ranks
            .order(
                1,
                &values(&[(1, "a"), (4, "y"), (2, "b")]),
                RankSource::Added,
            )
            .unwrap();
        assert_ne!(compare(&replacement, &int(3), &int(4)), Ordering::Equal);
        assert_eq!(compare(&replacement, &int(1), &int(4)), Ordering::Less);
        assert_eq!(compare(&replacement, &int(4), &int(2)), Ordering::Less);
        assert_eq!(rolled_back, replacement);
    }

    #[test]
    fn many_ids_added_between_the_same_neighbours_get_different_ranks() {
        let ranks = EnumRanks::default();
        ranks
            .order(1, &values(&[(1, "a"), (2, "b")]), RankSource::Loaded)
            .unwrap();
        let mut ordering = None;
        for id in 3..40 {
            let labels = format!("x{id}");
            ordering = Some(
                ranks
                    .order(
                        1,
                        &values(&[(1, "a"), (id, labels.as_str()), (2, "b")]),
                        RankSource::Added,
                    )
                    .unwrap(),
            );
        }
        let ordering = ordering.unwrap();
        for first in 3..40 {
            for second in 3..40 {
                if first != second {
                    assert_ne!(
                        compare(&ordering, &int(first), &int(second)),
                        Ordering::Equal,
                        "{first} and {second}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_tentative_id_bounds_a_label_that_a_loaded_definition_adds_before_it() {
        let ranks = EnumRanks::default();
        ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "c")]),
                RankSource::Loaded,
            )
            .unwrap();
        let added = ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "c"), (4, "z")]),
                RankSource::Added,
            )
            .unwrap();
        let rank_of_z = hash_of(&added, &int(4));
        let loaded = ranks
            .order(
                1,
                &values(&[(1, "a"), (2, "b"), (3, "c"), (5, "y"), (4, "z")]),
                RankSource::Loaded,
            )
            .unwrap();
        assert_eq!(hash_of(&loaded, &int(4)), rank_of_z);
        assert_in_order(
            &loaded,
            &[
                &[int(1), text("a")],
                &[int(2), text("b")],
                &[int(3), text("c")],
                &[int(5), text("y")],
                &[int(4), text("z")],
            ],
        );
    }
}
