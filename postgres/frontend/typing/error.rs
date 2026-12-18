//! The typer's error: the fields of PostgreSQL's `ereport` that a client reads.

use std::fmt;

use turso_pg_catalog::errcodes;

/// A parse analysis error, with PostgreSQL 18's SQLSTATE, message, detail and hint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Error {
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) detail: Option<String>,
    pub(super) hint: Option<String>,
}

pub(crate) type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(super) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
            hint: None,
        }
    }

    pub(super) fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    pub(super) fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// PostgreSQL's `elog(ERROR, ...)`: a state that the catalog or the caller must not produce.
    pub(super) fn internal(message: impl Into<String>) -> Self {
        Self::new(errcodes::ERRCODE_INTERNAL_ERROR, message)
    }

    /// The 0A000 error for a statement that PostgreSQL accepts but the typer or core cannot
    /// run yet.
    pub(super) fn unsupported(message: impl Into<String>) -> Self {
        Self::new(errcodes::ERRCODE_FEATURE_NOT_SUPPORTED, message)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}
