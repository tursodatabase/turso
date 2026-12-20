//! The indexes of one namespace.

use crate::alloc::*;
use crate::ast::ResolveType;
use crate::schema::ident::{same, IdentRules};
use crate::schema::Index;
use crate::util::{normalize_ident, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX};
use crate::{turso_assert, turso_debug_assert};

/// The indexes of one namespace, by table, and the table of each index by
/// index name.
///
/// The second map is the index name hash table of SQLite (`idxHash` in its
/// `struct Schema`). Without it, a lookup by index name walks every index
/// of the namespace, and a schema load, which checks the name of each new
/// index, takes time proportional to the square of the number of indexes.
///
/// The two maps are private to this module, so each change of the indexes
/// goes through a method that changes both maps. Code that gets an index to
/// change must not change its name, because the name is a key.
#[derive(Debug, Default)]
pub struct NamespaceIndexes {
    /// Table lookup name to the indexes of the table, in the order of their
    /// `IndexGroup`. In each group, the newest index is first.
    by_table: HashMap<String, VecDeque<Arc<Index>>>,
    /// Normalized index name to the key of the index in `by_table`.
    table_by_index_name: HashMap<String, String>,
}

impl NamespaceIndexes {
    pub(super) fn by_table(&self) -> &HashMap<String, VecDeque<Arc<Index>>> {
        &self.by_table
    }

    pub(super) fn all_mut(&mut self) -> impl Iterator<Item = &mut Arc<Index>> {
        self.by_table.values_mut().flatten()
    }

    /// A slice, so that the caller cannot add or remove an index.
    pub(super) fn of_table_mut(&mut self, table_name: &str) -> Option<&mut [Arc<Index>]> {
        self.by_table
            .get_mut(table_name)
            .map(VecDeque::make_contiguous)
    }

    /// The index named `name`, in any case of ASCII letters.
    pub(super) fn by_name(&self, rules: &dyn IdentRules, name: &str) -> Option<&Arc<Index>> {
        let name = normalize_ident(rules, name);
        let table_name = self.table_by_index_name.get(&name)?;
        let index = self
            .by_table
            .get(table_name)
            .and_then(|indexes| indexes.iter().find(|index| same(rules, &index.name, &name)));
        turso_assert!(
            index.is_some(),
            "the index name map names a table that does not have the index",
            { "index": name, "table": table_name }
        );
        index
    }

    /// Adds `index` to the indexes of the table with lookup name
    /// `table_name`. No other index of the namespace has the name of
    /// `index`.
    pub fn insert(&mut self, table_name: String, index: Arc<Index>) {
        let previous = self
            .table_by_index_name
            .insert(index.name.key(), table_name.clone());
        turso_assert!(
            previous.is_none(),
            "two indexes of one namespace have the same name",
            { "index": index.name.as_str() }
        );
        // SQLite keeps the indexes of a table in a linked list, with the
        // newest index at the head. The order decides which index an ON
        // CONFLICT DO UPDATE clause meets first, and which index a unique
        // violation names. The new index goes first in its group, before
        // the indexes of the groups after it.
        let indexes = self.by_table.entry(table_name).or_default();
        let group = IndexGroup::of(&index);
        let position = indexes
            .iter()
            .position(|other| IndexGroup::of(other) >= group)
            .unwrap_or(indexes.len());
        indexes.insert(position, index);
        turso_debug_assert!(
            indexes
                .iter()
                .map(|index| IndexGroup::of(index))
                .is_sorted(),
            "the indexes of a table are not in the order of their groups"
        );
    }

    /// Removes the index named `index_name` from the indexes of the table
    /// with lookup name `table_name`. The table has the index.
    pub fn remove(&mut self, rules: &dyn IdentRules, table_name: &str, index_name: &str) {
        let removed = self
            .table_by_index_name
            .remove(&normalize_ident(rules, index_name));
        turso_assert!(
            removed.as_deref() == Some(table_name),
            "the index to remove is not an index of its table",
            { "index": index_name, "table": table_name }
        );
        self.by_table
            .get_mut(table_name)
            .expect("Must have the index")
            .retain(|other| !same(rules, &other.name, index_name));
    }

    /// Takes every index of the table with lookup name `table_name` out of
    /// the namespace.
    pub(super) fn take_table(&mut self, table_name: &str) -> Option<VecDeque<Arc<Index>>> {
        let indexes = self.by_table.remove(table_name)?;
        for index in &indexes {
            self.table_by_index_name.remove(&index.name.key());
        }
        self.debug_assert_maps_agree();
        Some(indexes)
    }

    /// Puts `indexes`, which `take_table` took, back as the indexes of the
    /// table with lookup name `table_name`. Adding them oldest first keeps
    /// their order.
    pub(super) fn insert_table(&mut self, table_name: String, indexes: VecDeque<Arc<Index>>) {
        for index in indexes.into_iter().rev() {
            self.insert(table_name.clone(), index);
        }
    }

    /// Checks that `table_by_index_name` has the name of each index and no
    /// other name. The check walks every index, so only debug builds do it.
    pub(super) fn debug_assert_maps_agree(&self) {
        #[cfg(debug_assertions)]
        {
            let count = self.by_table.values().map(VecDeque::len).sum::<usize>();
            assert_eq!(
                count,
                self.table_by_index_name.len(),
                "the index name map does not have one entry per index"
            );
            for (table_name, indexes) in &self.by_table {
                for index in indexes {
                    assert_eq!(
                        self.table_by_index_name.get(&index.name.key()),
                        Some(table_name),
                        "the index name map does not name the table of index {}",
                        index.name.as_str()
                    );
                }
            }
        }
    }
}

impl TryClone for NamespaceIndexes {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        let by_table = self
            .by_table
            .iter()
            .map(|(name, indexes)| {
                let indexes = indexes
                    .iter()
                    .map(Arc::clone)
                    .try_collect::<VecDeque<_>>()?;
                Ok::<_, TryReserveError>((name.clone(), indexes))
            })
            .try_collect::<Result<_, TryReserveError>>()??;
        Ok(Self {
            by_table,
            table_by_index_name: self.table_by_index_name.try_clone()?,
        })
    }
}

/// The groups of the indexes of a table. `NamespaceIndexes` keeps the groups
/// in the order of this type.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum IndexGroup {
    /// The indexes that CREATE INDEX made.
    CreateIndex,
    /// The indexes that PRIMARY KEY and UNIQUE constraints made, except
    /// the REPLACE indexes. SQLite makes them when it reads the CREATE TABLE
    /// row, before the CREATE INDEX rows, so they are after the CREATE INDEX
    /// indexes. An index that ALTER TABLE ... ADD UNIQUE makes later is also
    /// after the CREATE INDEX indexes, so that a load of the schema does not
    /// change the order.
    Automatic,
    /// The indexes with ON CONFLICT REPLACE. They are after all other
    /// indexes, so that each resolution that does not change rows happens
    /// before each resolution that does. Then a failure does not leave a
    /// half-done change.
    Replace,
}

impl IndexGroup {
    fn of(index: &Index) -> Self {
        if index.on_conflict == Some(ResolveType::Replace) {
            Self::Replace
        } else if index
            .name
            .as_str()
            .starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
        {
            // CREATE INDEX refuses a name with this prefix.
            Self::Automatic
        } else {
            Self::CreateIndex
        }
    }
}
