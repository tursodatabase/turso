//! The messages that show the liveness of the database.
//!
//! A test command gives one message when a transaction starts and one message
//! when the transaction ends. The two messages have the same ID. A search for
//! a start message that has no end message finds a transaction that does not
//! end. Under Antithesis, the messages are SDK events. In other builds, they
//! are `tracing` events.

/// The name of the message that a transaction gives before its first
/// statement.
const STARTED: &str = "stress_transaction_started";

/// The name of the message that a transaction gives after its last statement
/// has an answer.
const FINISHED: &str = "stress_transaction_finished";

/// `begin` is the statement that starts the transaction.
pub(crate) fn transaction_started(id: &str, begin: &str) {
    emit(STARTED, id, begin);
}

/// `outcome` says how the transaction ended, for example `committed`.
pub(crate) fn transaction_finished(id: &str, outcome: &str) {
    emit(FINISHED, id, outcome);
}

fn emit(name: &str, id: &str, detail: &str) {
    #[cfg(antithesis)]
    antithesis_sdk::lifecycle::send_event(name, &serde_json::json!({ "id": id, "detail": detail }));
    #[cfg(not(antithesis))]
    tracing::info!(id, detail, "{name}");
}
