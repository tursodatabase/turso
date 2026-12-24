use super::{Phase, Profile, WorkItem, insert::InsertHeavy};

/// The secondary indexes of the `bench` table: one on a text column and one
/// on a real column.
const INDEXES: [&str; 2] = [
    "CREATE INDEX IF NOT EXISTS bench_data ON bench (data)",
    "CREATE INDEX IF NOT EXISTS bench_value ON bench (value)",
];

/// The insert-heavy workload on a table with two secondary indexes. Each
/// insert also writes an entry to each index, so this profile measures the
/// memory of index maintenance: index records and cursors and, in MVCC mode,
/// the index rows that a checkpoint writes to the B-tree.
pub struct IndexedInsert {
    inner: InsertHeavy,
    indexes_created: bool,
}

impl IndexedInsert {
    pub fn new(iterations: usize, batch_size: usize) -> Self {
        Self {
            inner: InsertHeavy::new(iterations, batch_size),
            indexes_created: false,
        }
    }
}

impl Profile for IndexedInsert {
    fn name(&self) -> &str {
        "indexed-insert"
    }

    fn next_batch(&mut self, connections: usize) -> (Phase, Vec<Vec<WorkItem>>) {
        let (phase, mut batches) = self.inner.next_batch(connections);
        if phase == Phase::Setup && !self.indexes_created {
            self.indexes_created = true;
            // The setup batch creates the table, thus the indexes come after it.
            let setup = batches
                .first_mut()
                .expect("the setup phase of insert-heavy has one batch");
            setup.extend(INDEXES.map(|sql| WorkItem {
                sql: sql.to_string(),
                params: vec![],
            }));
        }
        (phase, batches)
    }
}
