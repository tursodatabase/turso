//! What MVCC asks a schema about its indexes.

use crate::alloc::{ConcurrentAllocator, TryReserveError};
use crate::schema::{Index, Schema};
use crate::sync::Arc;
use crate::types::IndexInfo;

/// The key layouts of the indexes that have a B-tree. The logical log and the
/// MVCC store keep an index key as bytes, so log recovery and the checkpoint
/// need the layout of the key to compare it. They ask a schema only for this.
/// Thus they do not depend on how a dialect stores its indexes.
///
/// A root is a root page, or the MVCC id of an index that no checkpoint has
/// written.
pub(super) trait IndexLayouts {
    /// Whether an index has the B-tree `root`.
    fn has_index(&self, root: i64) -> bool;

    /// The key layout of the index that has the B-tree `root`, allocated in
    /// `alloc`. None if no index has it.
    fn index_key_layout_in<A: ConcurrentAllocator>(
        &self,
        root: i64,
        alloc: A,
    ) -> Result<Option<IndexInfo>, TryReserveError>;

    /// The root of each index that has a B-tree.
    fn index_roots(&self) -> impl Iterator<Item = i64>;
}

impl IndexLayouts for Schema {
    fn has_index(&self, root: i64) -> bool {
        btree_indexes(self).any(|index| index.root_page == root)
    }

    fn index_key_layout_in<A: ConcurrentAllocator>(
        &self,
        root: i64,
        alloc: A,
    ) -> Result<Option<IndexInfo>, TryReserveError> {
        btree_indexes(self)
            .find(|index| index.root_page == root)
            .map(|index| IndexInfo::new_from_index_in(index, alloc))
            .transpose()
    }

    fn index_roots(&self) -> impl Iterator<Item = i64> {
        btree_indexes(self).map(|index| index.root_page)
    }
}

/// The indexes of `schema` that have a B-tree. An index of an index method
/// that keeps no B-tree has the root page 0, and no key in the log or in the
/// MVCC store.
fn btree_indexes(schema: &Schema) -> impl Iterator<Item = &Index> {
    schema
        .all_indexes()
        .map(Arc::as_ref)
        .filter(|index| index.is_btree_backed())
}
