//! The errors of the ports: PostgreSQL's `ereport(ERROR, ...)`.
//!
//! A port raises the error that its C function raises: the same SQLSTATE,
//! the same message and, when the C function gives them, the same DETAIL and
//! HINT. The SQLSTATE constants have the names of PostgreSQL's `ERRCODE_`
//! macros.
//!
//! ```text
//! ereport(ERROR,
//!         (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
//!          errmsg("integer out of range")));
//! ```
//!
//! is
//!
//! ```ignore
//! use crate::functions::error::{ereport, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE};
//!
//! let error = ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range");
//! # let _ = error;
//! ```
//!
//! PostgreSQL's `ereturn` reports an error to a caller that asked for a soft
//! error. A port returns the same `Err`, and the caller that wants a soft
//! error reads it.

use turso_core::{DialectErrorType, LimboError};

use crate::error::PgError;

pub(crate) use turso_pg_parser::errcodes::*;
use turso_pg_parser::SqlState;

/// The result of a function that can report an error softly: PostgreSQL's
/// `ErrorSaveContext`. A function that returns `Result<SoftResult<T>>`
/// gives a soft error as the inner `Err`, and an error that PostgreSQL
/// always raises as the outer `Err`. `pg_input_is_valid` and the `to_reg*`
/// functions read the inner error and do not raise it.
pub(crate) type SoftResult<T> = std::result::Result<T, LimboError>;

/// An error with the SQLSTATE `code` and the primary message `message`.
pub(crate) fn ereport(code: SqlState, message: impl Into<String>) -> LimboError {
    Report::new(code, message).into()
}

/// An error that has a DETAIL or a HINT.
pub(crate) struct Report(PgError);

impl Report {
    pub(crate) fn new(code: SqlState, message: impl Into<String>) -> Self {
        Self(PgError {
            code,
            message: message.into(),
            detail: None,
            hint: None,
        })
    }

    /// PostgreSQL's `elog(ERROR, ...)`: a state that the catalog or the caller must not produce.
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(ERRCODE_INTERNAL_ERROR, message)
    }

    /// The 0A000 error for a statement that PostgreSQL accepts but Turso cannot run as
    /// PostgreSQL does.
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ERRCODE_FEATURE_NOT_SUPPORTED, message)
    }

    /// PostgreSQL's `errdetail`.
    pub(crate) fn detail(mut self, detail: impl Into<String>) -> Self {
        self.0.detail = Some(detail.into());
        self
    }

    /// PostgreSQL's `errhint`.
    pub(crate) fn hint(mut self, hint: impl Into<String>) -> Self {
        self.0.hint = Some(hint.into());
        self
    }
}

impl From<Report> for LimboError {
    fn from(report: Report) -> Self {
        report.0.encode()
    }
}
