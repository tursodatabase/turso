//! JSON-line protocol for coordinator-worker communication in multiprocess mode.

use serde::{Deserialize, Serialize};
use turso_core::{LimboError, Value};

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerCoordinationOpenMode {
    Exclusive,
    MultiProcess,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerStartupTelemetry {
    pub loaded_from_disk_scan: bool,
    pub(crate) reopened_max_frame: u64,
    pub reopened_nbackfills: u64,
    pub reopened_checkpoint_seq: u32,
    pub(crate) coordination_open_mode: Option<WorkerCoordinationOpenMode>,
    pub(crate) sanitized_backfill_proof_on_open: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerSharedWalSnapshot {
    pub max_frame: u64,
    pub nbackfills: u64,
    pub checkpoint_seq: u32,
    pub(crate) frame_index_overflowed: bool,
}

/// Command sent from coordinator to worker over stdin.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) enum WorkerCommand {
    /// Execute a SQL statement and return the result.
    Execute { connection_idx: usize, sql: String },
    /// Disable connection-level automatic checkpointing.
    DisableAutoCheckpoint { connection_idx: usize },
    /// Run a bounded passive checkpoint directly through the pager.
    PassiveCheckpoint {
        connection_idx: usize,
        upper_bound_inclusive: Option<u64>,
    },
    /// Clear the durable backfill proof without disturbing the authority snapshot.
    ClearBackfillProof,
    /// Install a valid durable proof while keeping published nbackfills at zero.
    InstallUnpublishedBackfillProof {
        connection_idx: usize,
        upper_bound_inclusive: u64,
    },
    /// Read the authoritative shared WAL snapshot for deterministic assertions.
    ReadSharedWalSnapshot,
    /// Read the authoritative shared wal-index mapping for one page.
    FindFrameForPage { page_id: u64 },
    /// Gracefully shut down the worker.
    Shutdown,
}

/// Response sent from worker to coordinator over stdout.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) enum WorkerResponse {
    /// Worker has initialized and is ready to accept commands.
    Ready {
        telemetry: WorkerStartupTelemetry,
    },
    /// A non-query control command succeeded.
    Ack,
    /// Shared WAL snapshot read for deterministic restart assertions.
    SharedWalSnapshot {
        snapshot: Option<WorkerSharedWalSnapshot>,
    },
    FrameLookup {
        frame_id: Option<u64>,
    },
    /// SQL execution succeeded, returning rows.
    Ok {
        rows: Vec<Vec<Value>>,
    },
    /// SQL execution failed with an error.
    Error {
        error_kind: String,
        message: String,
    },
}

impl WorkerResponse {
    /// Convert this response into an `OpResult` for the property system.
    pub(crate) fn into_op_result(self) -> Result<Vec<Vec<Value>>, LimboError> {
        match self {
            WorkerResponse::Ok { rows } => Ok(rows),
            WorkerResponse::Error {
                error_kind,
                message,
            } => Err(error_kind_to_limbo_error(&error_kind, &message)),
            WorkerResponse::Ready { .. }
            | WorkerResponse::Ack
            | WorkerResponse::SharedWalSnapshot { .. }
            | WorkerResponse::FrameLookup { .. } => Err(LimboError::InternalError(
                "worker returned a non-SQL response to SQL execution".into(),
            )),
        }
    }
}

/// Extract the wire payload for a `LimboError`'s message field. For
/// variants that carry an inner `String`, return that string directly
/// (so it round-trips through `error_kind_to_limbo_error` unchanged).
/// For unit variants, return the Display form. Using `Display` for
/// inner-string variants would prepend the Display prefix
/// (e.g. `"Corrupt database: {0}"`); the receiver would then
/// reconstruct `LimboError::Corrupt("Corrupt database: ...")`. A
/// `SequenceExhausted` sends its sequence name and its limit, on two lines;
/// the direction rides in the error kind. `DependentObjects` sends what was dropped and then each
/// dependent object, one per line.
pub(crate) fn limbo_error_to_message(err: &LimboError) -> String {
    match err {
        LimboError::SequenceExhausted(exhausted) => {
            format!("{}\n{}", exhausted.name, exhausted.limit)
        }
        LimboError::DependentObjects(refusal) => std::iter::once(&refusal.dropped)
            .chain(&refusal.dependents)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n"),
        LimboError::Corrupt(s)
        | LimboError::InternalError(s)
        | LimboError::ParseError(s)
        | LimboError::TxError(s)
        | LimboError::InvalidArgument(s)
        | LimboError::Constraint(s)
        | LimboError::Conflict(s)
        | LimboError::CheckpointFailed(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Classify a `LimboError` into an error_kind string for the protocol.
pub(crate) fn limbo_error_to_kind(err: &LimboError) -> &'static str {
    match err {
        LimboError::Busy => "Busy",
        LimboError::BusySnapshot => "BusySnapshot",
        LimboError::WriteWriteConflict => "WriteWriteConflict",
        LimboError::ReadWriteConflict { .. } => "ReadWriteConflict",
        LimboError::CommitDependencyAborted => "CommitDependencyAborted",
        LimboError::SchemaUpdated => "SchemaUpdated",
        LimboError::SchemaConflict => "SchemaConflict",
        LimboError::TableLocked => "TableLocked",
        LimboError::InvalidArgument(_)
        | LimboError::UndefinedIndex { .. }
        | LimboError::UndefinedDatabase { .. } => "InvalidArgument",
        LimboError::Constraint(_) => "Constraint",
        LimboError::Corrupt(_) => "Corrupt",
        LimboError::ReadOnly => "ReadOnly",
        LimboError::Interrupt => "Interrupt",
        LimboError::InternalError(_) => "InternalError",
        LimboError::Conflict(_) => "Conflict",
        LimboError::CheckpointFailed(_) => "CheckpointFailed",
        err if err.is_parse_error() => "ParseError",
        LimboError::DependentObjects(_) => "DependentObjects",
        LimboError::TxError(_) | LimboError::UndefinedSavepoint { .. } => "TxError",
        LimboError::TransactionAlreadyActive => "TransactionAlreadyActive",
        LimboError::NoActiveTransaction { op: "commit" } => "NoActiveTransactionCommit",
        LimboError::NoActiveTransaction { .. } => "NoActiveTransactionRollback",
        LimboError::DatabaseFull => "DatabaseFull",
        LimboError::SequenceExhausted(exhausted) if exhausted.ascending => "SequenceExhaustedMax",
        LimboError::SequenceExhausted(_) => "SequenceExhaustedMin",
        LimboError::OutOfMemory => "OutOfMemory",
        _ => "Other",
    }
}

/// Map an error_kind string back to a `LimboError`.
fn error_kind_to_limbo_error(kind: &str, message: &str) -> LimboError {
    match kind {
        "Busy" => LimboError::Busy,
        "BusySnapshot" => LimboError::BusySnapshot,
        "WriteWriteConflict" => LimboError::WriteWriteConflict,
        "ReadWriteConflict" => LimboError::ReadWriteConflict { table: None },
        "CommitDependencyAborted" => LimboError::CommitDependencyAborted,
        "SchemaUpdated" => LimboError::SchemaUpdated,
        "SchemaConflict" => LimboError::SchemaConflict,
        "TableLocked" => LimboError::TableLocked,
        "InvalidArgument" => LimboError::InvalidArgument(message.to_string()),
        "Constraint" => LimboError::Constraint(message.to_string()),
        "Corrupt" => LimboError::Corrupt(message.to_string()),
        "ReadOnly" => LimboError::ReadOnly,
        "Interrupt" => LimboError::Interrupt,
        "InternalError" => LimboError::InternalError(message.to_string()),
        "Conflict" => LimboError::Conflict(message.to_string()),
        "CheckpointFailed" => LimboError::CheckpointFailed(message.to_string()),
        "ParseError" => LimboError::ParseError(message.to_string()),
        "DependentObjects" => {
            let mut lines = message.lines().map(str::to_string);
            let dropped = lines.next().unwrap_or_default();
            LimboError::dependent_objects(dropped, lines.collect())
        }
        "TxError" => LimboError::TxError(message.to_string()),
        "TransactionAlreadyActive" => LimboError::TransactionAlreadyActive,
        "NoActiveTransactionCommit" => LimboError::NoActiveTransaction { op: "commit" },
        "NoActiveTransactionRollback" => LimboError::NoActiveTransaction { op: "rollback" },
        "DatabaseFull" => LimboError::DatabaseFull,
        "SequenceExhaustedMax" | "SequenceExhaustedMin" => {
            let (name, limit) = message.rsplit_once('\n').unwrap_or((message, "0"));
            LimboError::sequence_exhausted(
                name.to_string(),
                kind == "SequenceExhaustedMax",
                limit.parse().unwrap_or_default(),
            )
        }
        "OutOfMemory" => LimboError::OutOfMemory,
        _ => LimboError::InternalError(format!("{kind}: {message}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_round_trips_a_refused_drop_with_its_dependent_objects() {
        let sent = LimboError::dependent_objects(
            "table t".into(),
            vec![
                "view v depends on table t".into(),
                "view w depends on view v".into(),
            ],
        );
        let received =
            error_kind_to_limbo_error(limbo_error_to_kind(&sent), &limbo_error_to_message(&sent));
        assert_eq!(received.to_string(), sent.to_string());
        assert!(matches!(received, LimboError::DependentObjects(_)));
    }

    /// Every `LimboError` variant the multiprocess handler relies on for
    /// classification must round-trip through `limbo_error_to_kind` +
    /// `error_kind_to_limbo_error` without collapsing into a different
    /// variant. The historical failure mode: ParseError (and TxError, and
    /// DatabaseFull) fell through to the `_ => "Other"` arm and the
    /// receiving side reconstructed them as `InternalError`, masking the
    /// classification from the multiprocess error handler — which then
    /// fatal'd on any benign ParseError such as the workload-generated
    /// `currval` on an undefined sequence.
    #[test]
    fn protocol_round_trips_classification_relevant_variants() {
        type RoundTripCase = (LimboError, fn(&LimboError) -> bool);
        let cases: &[RoundTripCase] = &[
            (
                LimboError::ParseError("x".into()),
                |e| matches!(e, LimboError::ParseError(m) if m == "x"),
            ),
            (
                LimboError::TxError("y".into()),
                |e| matches!(e, LimboError::TxError(m) if m == "y"),
            ),
            (LimboError::sequence_exhausted("s".into(), false, -5), |e| {
                matches!(e, LimboError::SequenceExhausted(exhausted)
                        if exhausted.name == "s" && !exhausted.ascending && exhausted.limit == -5)
            }),
            (LimboError::DatabaseFull, |e| {
                matches!(e, LimboError::DatabaseFull)
            }),
            (LimboError::Busy, |e| matches!(e, LimboError::Busy)),
            (LimboError::OutOfMemory, |e| {
                matches!(e, LimboError::OutOfMemory)
            }),
            (LimboError::WriteWriteConflict, |e| {
                matches!(e, LimboError::WriteWriteConflict)
            }),
            (LimboError::ReadWriteConflict { table: None }, |e| {
                matches!(e, LimboError::ReadWriteConflict { .. })
            }),
            (
                LimboError::Corrupt("c".into()),
                |e| matches!(e, LimboError::Corrupt(m) if m == "c"),
            ),
        ];
        for (orig, predicate) in cases {
            let kind = limbo_error_to_kind(orig);
            let msg = match orig {
                LimboError::ParseError(s) | LimboError::TxError(s) | LimboError::Corrupt(s) => {
                    s.clone()
                }
                LimboError::SequenceExhausted(exhausted) => {
                    format!("{}\n{}", exhausted.name, exhausted.limit)
                }
                _ => String::new(),
            };
            let reconstructed = error_kind_to_limbo_error(kind, &msg);
            assert!(
                predicate(&reconstructed),
                "{orig:?} did not round-trip; got kind={kind:?}, reconstructed={reconstructed:?}",
            );
        }
    }
}
