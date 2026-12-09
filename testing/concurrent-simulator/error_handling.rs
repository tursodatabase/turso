//! Shared error classification for whopper's in-process and multi-
//! process drivers. Both drivers respond identically to the engine's
//! retryable/non-retryable error contract; centralising the rules
//! here keeps the two paths from drifting when a new error class is
//! added.

use turso_core::LimboError;

use crate::operations::Operation;

/// What the simulator driver should do when an operation returns an
/// error. Computed by `classify_op_error`; the actual state mutation
/// (queuing an operation, resetting txn id, respawning a worker
/// process, propagating the error) lives in each driver because the
/// state shape differs (per-fiber struct in-process vs.
/// per-connection slot multiprocess).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorAction {
    /// Queue `Operation::Rollback` so the outer transaction is
    /// closed cleanly before the next workload pick.
    Rollback,
    /// Drop the per-fiber transaction id; the engine has already
    /// returned to autocommit on its side.
    ClearTxn,
    /// Do nothing. The engine undid the failed statement, and the
    /// transaction stays open for the next statement.
    KeepTxn,
    /// The worker is in an unrecoverable state — respawn its
    /// process. Multiprocess only; in-process drivers map this to
    /// `Fatal`.
    Respawn,
    /// Propagate the error and abort the simulation step.
    Fatal,
}

pub fn recoverable_error_action(in_tx: bool) -> ErrorAction {
    if in_tx {
        ErrorAction::Rollback
    } else {
        ErrorAction::ClearTxn
    }
}

/// Classify a `LimboError` returned by a simulator op.
///
/// `op` is the operation that returned the error. `in_tx` should be
/// true iff the fiber is mid an explicit transaction that needs
/// rolling back (i.e. not autocommit). The drivers compute this from
/// their own fiber-state tracking before calling in.
pub fn classify_op_error(op: &Operation, err: &LimboError, in_tx: bool) -> ErrorAction {
    if let LimboError::ForeignKeyConstraint(_) = err {
        // A statement that violates a foreign key fails alone: the transaction keeps the
        // changes of its earlier statements. A COMMIT that finds a violation of a deferred
        // foreign key also leaves the transaction open, so it must be rolled back.
        return match op {
            Operation::Commit => recoverable_error_action(in_tx),
            _ if in_tx => ErrorAction::KeepTxn,
            _ => ErrorAction::ClearTxn,
        };
    }
    // A non-cycling sequence reaching its max/min value is expected: the
    // workload generator easily triggers it with tight bounds (e.g.
    // start=1, increment=5, max=36 → only 8 values exist). DatabaseFull
    // (pager out of pages, autoincrement rowid overflow) stays fatal.
    match err {
        LimboError::SchemaUpdated
        | LimboError::SchemaConflict
        | LimboError::TableLocked
        | LimboError::Busy
        | LimboError::BusySnapshot
        | LimboError::WriteWriteConflict
        | LimboError::CommitDependencyAborted
        | LimboError::InvalidArgument(..)
        | LimboError::ParseError(..)
        | LimboError::DependentObjects(..)
        | LimboError::UndefinedObject { .. }
        | LimboError::WrongObjectType(_)
        | LimboError::TxError(..)
        | LimboError::TransactionAlreadyActive
        | LimboError::NoActiveTransaction { .. }
        | LimboError::OutOfMemory => recoverable_error_action(in_tx),
        LimboError::SequenceExhausted { .. } => recoverable_error_action(in_tx),
        LimboError::Corrupt(_) | LimboError::CheckpointFailed(_) => ErrorAction::Respawn,
        _ => ErrorAction::Fatal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_error_in_tx_queues_rollback() {
        let err = LimboError::ParseError("nope".into());
        assert_eq!(classify(&err, true), ErrorAction::Rollback);
    }

    #[test]
    fn refused_drop_of_an_object_with_dependents_is_recoverable() {
        let err = LimboError::dependent_objects(
            "sequence s".into(),
            vec!["the default of column c in table t depends on sequence s".into()],
        );
        assert_eq!(classify(&err, true), ErrorAction::Rollback);
        assert_eq!(classify(&err, false), ErrorAction::ClearTxn);
    }

    #[test]
    fn parse_error_autocommit_clears_txn() {
        let err = LimboError::ParseError("nope".into());
        assert_eq!(classify(&err, false), ErrorAction::ClearTxn);
    }

    #[test]
    fn sequence_exhaustion_is_swallowed() {
        let err = LimboError::SequenceExhausted {
            name: "s".into(),
            ascending: false,
        };
        assert_eq!(classify(&err, true), ErrorAction::Rollback);
        assert_eq!(classify(&err, false), ErrorAction::ClearTxn);
    }

    #[test]
    fn generic_database_full_is_fatal() {
        let err = LimboError::DatabaseFull;
        assert_eq!(classify(&err, true), ErrorAction::Fatal);
        assert_eq!(classify(&err, false), ErrorAction::Fatal);
    }

    #[test]
    fn out_of_memory_is_recoverable() {
        assert_eq!(
            classify(&LimboError::OutOfMemory, true),
            ErrorAction::Rollback
        );
        assert_eq!(
            classify(&LimboError::OutOfMemory, false),
            ErrorAction::ClearTxn
        );
    }

    #[test]
    fn corrupt_respawns() {
        let err = LimboError::Corrupt("bad page".into());
        assert_eq!(classify(&err, true), ErrorAction::Respawn);
    }

    #[test]
    fn foreign_key_error_of_a_statement_keeps_the_transaction() {
        let err = LimboError::ForeignKeyConstraint("FOREIGN KEY constraint failed".into());
        let write = Operation::ElleDeleteParent { id: 1 };
        assert_eq!(classify_op_error(&write, &err, true), ErrorAction::KeepTxn);
        assert_eq!(
            classify_op_error(&write, &err, false),
            ErrorAction::ClearTxn
        );
    }

    #[test]
    fn foreign_key_error_of_a_commit_rolls_back() {
        let err = LimboError::ForeignKeyConstraint("FOREIGN KEY constraint failed".into());
        let commit = Operation::Commit;
        assert_eq!(
            classify_op_error(&commit, &err, true),
            ErrorAction::Rollback
        );
        assert_eq!(
            classify_op_error(&commit, &err, false),
            ErrorAction::ClearTxn
        );
    }

    #[test]
    fn unknown_error_is_fatal() {
        let err = LimboError::InternalError("unexpected".into());
        assert_eq!(classify(&err, true), ErrorAction::Fatal);
    }

    /// Classifies an error of a statement. Only a foreign key error depends on the kind of
    /// the statement.
    fn classify(err: &LimboError, in_tx: bool) -> ErrorAction {
        classify_op_error(&Operation::IntegrityCheck, err, in_tx)
    }
}
