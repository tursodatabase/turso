# Foreign key reads

## The problem

MVCC gives snapshot isolation. A transaction reads its snapshot, and COMMIT fails only
when another transaction wrote the same row. A foreign key check only reads. So without a
further check, two `BEGIN CONCURRENT` transactions could each pass their checks and both
commit:

- Transaction A deletes a parent row. Its snapshot has no child row of it.
- Transaction B inserts a child row of that parent row. Its snapshot has the parent row.

The child row then has no parent row. This is write skew, and it breaks the foreign key.

## The rule

A transaction records what its foreign key checks read, and COMMIT checks these reads
again.

A transaction has a begin timestamp, `begin_ts`. When its COMMIT starts, it gets a commit
timestamp, `end_ts`, and its state becomes Preparing. A Preparing transaction can still
commit or abort. The time between `begin_ts` and `end_ts` is the **window** of the
transaction. COMMIT fails with `LimboError::ReadWriteConflict` when another transaction,
with a commit timestamp in the window, changed the result of one of the reads. So of two
transactions that conflict, the one that becomes Preparing first wins.

If the other writer is Preparing, the read must hold whether it commits or aborts. For
example, a parent row was deleted, and a Preparing writer inserts it again. If that writer
aborts, the parent row is gone, so a child insert must fail.

Only a `BEGIN CONCURRENT` transaction records and checks (`ReadTracking::at_begin`), in
each database that it uses. With foreign keys off, it runs no foreign key check, so it
records nothing.

Each other transaction takes the exclusive lock of a database at its first write to it. It
needs no check. It gets the lock only when no transaction committed after its snapshot,
and no other transaction commits while it holds the lock. `acquire_exclusive_tx` takes the
lock under the clock lock, the lock that gives out timestamps. COMMIT looks for an
exclusive transaction and becomes Preparing under the clock lock too. So one of the two
always sees the other.

A COMMIT that uses more than one database runs this check in each of them before it writes
the log of the first one (`MultiDatabaseCommit` in `core/vdbe/mod.rs`). So a read-write
conflict in an attached database also rolls back the writes to the main database.

## What a transaction records

`TxReadSet` in `core/mvcc/database/read_set.rs` has three kinds of reads.

| Read          | Who records it                                                                                                                                                                                                                                                          | What COMMIT asks                                                                                       |
| ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Probed key    | A probe for one key: the rowid of a parent row, or a prefix of a key of a parent UNIQUE index or of a child index                                                                                                                                                       | Does each key with this value exist at `end_ts` as it did at `begin_ts`? (`CommitCheck::KeyExistence`) |
| Range         | A walk of more than one key, such as a scan of a child table that COMMIT cannot check by key                                                                                                                                                                            | Did a version in the range begin or end in the window? (`CommitCheck::AnyChange`)                      |
| New-row check | A scan of a child table without an index on the foreign key columns, when a removed parent key looks for child rows of one parent key (`Insn::CheckNewRowsAtCommit`); a scan that repairs counted violations when a parent key is added records the whole table instead | Did another transaction give a row this key, with an INSERT or an UPDATE, and is the row still there?  |

A cursor records nothing unless the translator marks it. `translate/fkeys.rs` marks the
cursors of the checks. These cursors have no mark:

- The cursor of a scan that has a new-row check. The check replaces its ranges.
- The cursors of a foreign key action, such as `ON DELETE CASCADE`. The statement checks
  the key of the parent row before it runs the action, and the action writes each child
  row that it finds. A check inside the action records its own reads.
- The cursors of `ALTER TABLE ... ADD CONSTRAINT` and `DROP TABLE`, which take the
  exclusive lock.
- The cursors of `PRAGMA foreign_key_check` and of queries.

The TRUNCATE of the PostgreSQL frontend runs no foreign key check: it also truncates the
tables that reference the table, so no child row stays. It records a new-row check with no
columns for each of these tables, and each new row matches it. COMMIT then fails when
another transaction added a child row.

The existence check makes two cases pass that a check of versions would fail:

- An update of other columns of a parent row makes a new version of the row. The key
  still exists, so a child insert of another transaction commits.
- Two transactions that insert child rows of the same parent row both commit.

A new-row check decides a pair of values only when the comparison opcodes compare the pair
without a conversion: two integers, two numbers when the affinity is not TEXT, two texts
when the collation is a built-in one and the affinity is not numeric, and two blobs. For
each other pair it answers that the values can be equal. The translator emits no new-row check when
the comparison does not have the SQLite order of values, as with the comparison function
of a typed dialect, when the foreign key casts the child value, or when the child column
is a virtual generated column. The scan then records that it read the whole table.

## Limits of the read set

- A transaction keeps each probed key once. The probed keys grow with the rows that the
  transaction writes, and they have no limit: COMMIT looks up each of them. With a limit,
  a large transaction would fail each time that another one adds or removes any key of the
  table.
- A transaction keeps at most `MAX_RANGES_PER_TABLE` ranges of one table or index. Past
  the limit it records that it read the whole table.
- A transaction keeps at most `MAX_NEW_ROW_KEYS_PER_TABLE` keys for the new-row checks of one
  table, because COMMIT compares each new row with each key. Past the limit it keeps one
  new-row check that each new row matches.

A transaction frees its read set when it ends.

## The check at COMMIT

`MvStore::check_reads_still_hold` runs after the check of write-write conflicts, while the
transaction is Preparing.

1. Each table and index has a commit stamp: the `end_ts` of the last writer of it that
   became Preparing (`table_commit_stamps`). When the stamp is not after `begin_ts`, no
   transaction wrote the table in the window, and COMMIT skips its reads. This costs one
   map lookup for each table that the transaction read. For a table that the transaction
   wrote too, COMMIT uses the stamp from before it raised the stamp itself.
   Each writer pays for the stamps, also without foreign keys: it finds the stamps of its
   tables and raises them.
2. For a probed key, COMMIT looks up the key in the row map or in the index map, and
   reads the version chain of each key with this value.
3. For a new-row check, COMMIT walks the rows of the child table that are in memory, and
   compares each version that began in the window with the keys. So its time grows with
   the number of rows of the child table in memory. The walk does not yield.

The check reads only memory. While the transaction is Preparing, garbage collection keeps
each version that began or ended after `begin_ts`.

## False conflicts

COMMIT can fail when no child row would lose its parent row. This is safe: the application
runs the transaction again. The known cases are:

- A new-row check cannot decide a pair of values, for example two texts with a custom
  collation, or a text and a number.
- A child column is a virtual generated column, so the scan recorded the whole table.
- A transaction passed a limit of the read set.
- `INSERT OR REPLACE` replaces a parent row. The statement deletes the old row, so it
  reads the child rows of its key, also when the new row has the same key.
- A parent row gets another rowid and keeps a UNIQUE key. The entry of the UNIQUE index
  has the rowid, so the entry that a child probe read is gone.
- The transaction undid the write that needed the read: with `ROLLBACK TO`, with a later
  DELETE, or because the statement failed. The read stays in the read set. Until a failed
  statement is reset, COMMIT checks the whole table that it read.
- Another writer was Preparing during the check, and then aborted. Or two writers of one
  key were Preparing, or the state of a writer is not known.
- Another transaction added a child row next to a TRUNCATE of the parent and the child
  table, and the parent row of the child row is also new or the child key is NULL.

## Tests

- `tests/integration/mvcc/foreign_key_reads.rs`: each case with and without indexes on
  the child keys, a comparison of each pair of key types with a serial run, and a fuzz
  test that looks for child rows without a parent row.
- `tests/integration/mvcc/cost_scaling.rs` (`test_fk_*`): what a statement records, and
  how much work COMMIT does.
- `testing/stress/tests/shuttle_mvcc.rs`: the same transactions with random schedules of
  the threads, and a `BEGIN IMMEDIATE` that starts while another transaction commits.
- `testing/concurrent-simulator`: the `ForeignKeyWrite` workload, the
  `ChildRowsHaveParents` property, and `--mode foreign-keys`, which writes only the
  tables of this workload.

## Possible next steps

These are not implemented.

- **SERIALIZABLE.** `ReadTracking` can get a mode in which each cursor records its reads,
  not only the cursors of foreign key checks. `check_reads_still_hold` then checks them in the
  same way.
- **Fail at the statement.** PostgreSQL fails the statement of a child insert when the
  parent row is already gone. Here the insert passes in its snapshot and the COMMIT fails.
  A probe can see at once that a committed transaction ended the parent row after
  `begin_ts`, and fail the statement then.
- **Reads of a savepoint.** `ROLLBACK TO` can remove the reads of the statements that it
  undoes.
