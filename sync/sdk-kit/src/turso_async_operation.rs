use std::sync::{Arc, Mutex};

use turso_sdk_kit::{
    capi::c::turso_slice_ref_t,
    rsapi::{self, turso_slice_from_bytes, TursoError},
};

use crate::{
    capi::c::{self},
    rsapi::TursoDatabaseSyncChanges,
};

pub struct TursoAsyncOperationStatus {
    pub status: rsapi::TursoStatusCode,
    pub result: Option<TursoAsyncOperationResult>,
}

pub enum TursoAsyncOperationResult {
    Connection {
        connection: Arc<turso_sdk_kit::rsapi::TursoConnection>,
    },
    Stats {
        stats: turso_sync_engine::types::SyncEngineStats,
    },
    Changes {
        changes: Box<TursoDatabaseSyncChanges>,
    },
}

pub trait TursoAsyncOperation {
    fn resume(&mut self) -> Result<TursoAsyncOperationStatus, rsapi::TursoError>;
}

pub struct TursoDatabaseAsyncOperation {
    pub generator: Arc<Mutex<dyn TursoAsyncOperation + Send + 'static>>,
    pub response: Arc<Mutex<Option<TursoAsyncOperationResult>>>,
}

// todo(sivukhin): unsafe - get rid of this
unsafe impl Send for TursoDatabaseAsyncOperation {}

type Generator = Box<
    dyn FnOnce(
            turso_sync_engine::types::Coro<()>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = turso_sync_engine::Result<Option<TursoAsyncOperationResult>>,
                    > + Send,
            >,
        > + Send,
>;

impl TursoDatabaseAsyncOperation {
    pub fn new(f: Generator) -> Self {
        let response = Arc::new(Mutex::new(None));
        let generator = genawaiter::sync::Gen::new({
            let response = response.clone();
            |coro| async move {
                let coro = turso_sync_engine::types::Coro::new((), coro);
                *response.lock().unwrap() = f(coro).await?;
                Ok(())
            }
        });
        Self {
            generator: Arc::new(Mutex::new(OperationGen {
                future: generator,
                result: None,
            })),
            response,
        }
    }
    pub fn resume(&self) -> Result<rsapi::TursoStatusCode, rsapi::TursoError> {
        let result = self.generator.lock().unwrap().resume()?;
        Ok(result.status)
    }
    /// Takes the result of a finished operation. Returns `None` if the
    /// operation has no result or the result was already taken.
    pub fn take_result(&self) -> Option<TursoAsyncOperationResult> {
        self.response.lock().unwrap().take()
    }
    pub fn take_connection_to_capi(
        &self,
    ) -> Result<*const turso_sdk_kit::capi::c::turso_connection_t, TursoError> {
        match self.take_result().ok_or_else(no_result_error)? {
            TursoAsyncOperationResult::Connection { connection } => Ok(connection.to_capi()),
            _ => Err(TursoError::Misuse(
                "unexpected async operation result".to_string(),
            )),
        }
    }
    pub fn take_changes_to_capi(&self) -> Result<*const c::turso_sync_changes_t, TursoError> {
        match self.take_result().ok_or_else(no_result_error)? {
            TursoAsyncOperationResult::Changes { changes } => {
                if changes.empty() {
                    Ok(std::ptr::null())
                } else {
                    Ok(changes.to_capi())
                }
            }
            _ => Err(TursoError::Misuse(
                "unexpected async operation result".to_string(),
            )),
        }
    }
    pub fn get_stats_to_capi(&self) -> Result<c::turso_sync_stats_t, TursoError> {
        match self.response.lock().unwrap().as_ref() {
            Some(TursoAsyncOperationResult::Stats { stats }) => Ok(c::turso_sync_stats_t {
                cdc_operations: stats.cdc_operations,
                main_wal_size: stats.main_wal_size as i64,
                revert_wal_size: stats.revert_wal_size as i64,
                last_pull_unix_time: stats.last_pull_unix_time.unwrap_or(0),
                last_push_unix_time: stats.last_push_unix_time.unwrap_or(0),
                network_sent_bytes: stats.network_sent_bytes as i64,
                network_received_bytes: stats.network_received_bytes as i64,
                revision: if let Some(revision) = &stats.revision {
                    turso_slice_from_bytes(revision.as_bytes())
                } else {
                    turso_slice_ref_t::default()
                },
            }),
            _ => Err(TursoError::Misuse(
                "unexpected async operation result".to_string(),
            )),
        }
    }
    pub fn result_kind_to_capi(&self) -> c::turso_sync_operation_result_type_t {
        match &*self.response.lock().unwrap() {
            Some(TursoAsyncOperationResult::Connection { .. }) => {
                c::turso_sync_operation_result_type_t::TURSO_ASYNC_RESULT_CONNECTION
            }
            Some(TursoAsyncOperationResult::Changes { .. }) => {
                c::turso_sync_operation_result_type_t::TURSO_ASYNC_RESULT_CHANGES
            }
            Some(TursoAsyncOperationResult::Stats { .. }) => {
                c::turso_sync_operation_result_type_t::TURSO_ASYNC_RESULT_STATS
            }
            None => c::turso_sync_operation_result_type_t::TURSO_ASYNC_RESULT_NONE,
        }
    }
    pub fn to_capi(self: Box<Self>) -> *mut c::turso_sync_operation_t {
        Box::into_raw(self) as *mut c::turso_sync_operation_t
    }
    /// helper method to restore [TursoDatabaseAsyncOperation] ref from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn ref_from_capi<'a>(
        value: *const c::turso_sync_operation_t,
    ) -> Result<&'a Self, TursoError> {
        if value.is_null() {
            Err(TursoError::Misuse("got null pointer".to_string()))
        } else {
            Ok(&*(value as *const Self))
        }
    }
    /// helper method to restore [TursoDatabaseAsyncOperation] instance from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn box_from_capi(value: *const c::turso_sync_operation_t) -> Box<Self> {
        Box::from_raw(value as *mut Self)
    }
}

struct OperationGen<F: std::future::Future<Output = turso_sync_engine::Result<()>>> {
    future: genawaiter::sync::Gen<
        turso_sync_engine::types::SyncEngineIoResult,
        turso_sync_engine::Result<()>,
        F,
    >,
    result: Option<Result<TursoAsyncOperationStatus, rsapi::TursoError>>,
}

impl<F: std::future::Future<Output = turso_sync_engine::Result<()>>> TursoAsyncOperation
    for OperationGen<F>
{
    fn resume(&mut self) -> Result<TursoAsyncOperationStatus, rsapi::TursoError> {
        // make resume re-entrant even if operation finished
        if let Some(result) = &self.result {
            match result {
                Ok(status) => {
                    return Ok(TursoAsyncOperationStatus {
                        status: status.status,
                        result: None,
                    })
                }
                Err(err) => return Err(err.clone()),
            }
        }
        let result = self.future.resume_with(Ok(()));
        match result {
            // The C API has no sleep status, so a sleep is reported as IO.
            genawaiter::GeneratorState::Yielded(
                turso_sync_engine::types::SyncEngineIoResult::IO
                | turso_sync_engine::types::SyncEngineIoResult::Sleep { .. },
            ) => {
                tracing::debug!("TursoAsyncOperation::resume: result=IO");
                Ok(TursoAsyncOperationStatus {
                    status: rsapi::TursoStatusCode::Io,
                    result: None,
                })
            }
            genawaiter::GeneratorState::Complete(Ok(())) => {
                tracing::debug!("TursoAsyncOperation::resume: result=Done");
                self.result = Some(Ok(TursoAsyncOperationStatus {
                    status: rsapi::TursoStatusCode::Done,
                    result: None,
                }));
                Ok(TursoAsyncOperationStatus {
                    status: rsapi::TursoStatusCode::Done,
                    result: None,
                })
            }
            genawaiter::GeneratorState::Complete(Err(err)) => {
                tracing::debug!("TursoAsyncOperation::resume: result=Err({err})");
                let err = sync_error_to_turso(err);
                self.result = Some(Err(err.clone()));
                Err(err)
            }
        }
    }
}

fn no_result_error() -> TursoError {
    TursoError::Misuse("operation has no result".to_string())
}

/// A database error keeps its kind, so that the caller can tell Busy from
/// other failures without reading the message. The message still says that
/// a sync operation failed, because `TursoError::from` would give the text a
/// statement reports.
fn sync_error_to_turso(err: turso_sync_engine::errors::Error) -> TursoError {
    let message = format!("sync engine operation failed: {err}");
    let turso_sync_engine::errors::Error::TursoError(err) = err else {
        return TursoError::Error(message);
    };
    match TursoError::from(err) {
        TursoError::Busy(_) => TursoError::Busy(message),
        TursoError::BusySnapshot(_) => TursoError::BusySnapshot(message),
        TursoError::Interrupt(_) => TursoError::Interrupt(message),
        TursoError::Error(_) => TursoError::Error(message),
        TursoError::Misuse(_) => TursoError::Misuse(message),
        TursoError::Constraint(_) => TursoError::Constraint(message),
        TursoError::Readonly(_) => TursoError::Readonly(message),
        TursoError::DatabaseFull(_) => TursoError::DatabaseFull(message),
        TursoError::NotAdb(_) => TursoError::NotAdb(message),
        TursoError::Corrupt(_) => TursoError::Corrupt(message),
        TursoError::Mismatch(_) => TursoError::Mismatch(message),
        // Carries no message.
        TursoError::IoError(kind, op) => TursoError::IoError(kind, op),
    }
}

#[cfg(test)]
mod tests {
    use turso_core::LimboError;
    use turso_sdk_kit::rsapi::TursoError;

    use super::TursoDatabaseAsyncOperation;

    #[test]
    fn busy_database_in_sync_operation_is_reported_as_busy() {
        let op = TursoDatabaseAsyncOperation::new(Box::new(|_coro| {
            Box::pin(async { Err(LimboError::Busy.into()) })
        }));
        assert!(matches!(
            op.resume(),
            Err(TursoError::Busy(message)) if message.starts_with("sync engine operation failed:")
        ));
    }
}
