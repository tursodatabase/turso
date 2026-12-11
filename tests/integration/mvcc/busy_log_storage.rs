//! `DurableStorage` double that fails `log_tx` with `Busy` once.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use turso_core::mvcc::database::LogRecord;
use turso_core::mvcc::persistent_storage::logical_log::OnSerializationComplete;
use turso_core::mvcc::persistent_storage::DurableStorage;
use turso_core::{Completion, LimboError, Result};

/// Fails the next `log_tx` with [`LimboError::Busy`].
///
/// `arm_before_busy` runs its hook after the call has started and before
/// the error returns, so a test can drop another statement while this
/// write is in progress.
pub(super) struct BusyOnLogTxStorage {
    inner: Arc<dyn DurableStorage>,
    arm_log_tx_busy: AtomicBool,
    before_busy: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl std::fmt::Debug for BusyOnLogTxStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BusyOnLogTxStorage").finish_non_exhaustive()
    }
}

impl BusyOnLogTxStorage {
    pub(super) fn new(inner: Arc<dyn DurableStorage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            arm_log_tx_busy: AtomicBool::new(false),
            before_busy: Mutex::new(None),
        })
    }

    pub(super) fn arm(&self) {
        self.arm_log_tx_busy.store(true, Ordering::Release);
    }

    pub(super) fn arm_before_busy(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_busy.lock().unwrap() = Some(Box::new(hook));
        self.arm_log_tx_busy.store(true, Ordering::Release);
    }
}

#[turso_macros::delegate(to = *self.inner)]
impl DurableStorage for BusyOnLogTxStorage {
    // This wrapper does not own the physical log, so it must not forward the
    // inner storage's native writer to the caller.
    fn native_storage(&self) -> Option<&turso_core::mvcc::persistent_storage::Storage> {
        None
    }

    fn log_tx(
        &self,
        record: LogRecord,
        on_serialization_complete: OnSerializationComplete<'_>,
    ) -> Result<(Completion, u64)> {
        if self.arm_log_tx_busy.swap(false, Ordering::AcqRel) {
            let hook = {
                let mut slot = self.before_busy.lock().unwrap();
                slot.take()
            };
            if let Some(hook) = hook {
                hook();
            }
            return Err(LimboError::Busy);
        }
        self.inner.log_tx(record, on_serialization_complete)
    }
}
