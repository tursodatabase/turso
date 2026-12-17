//! The error that typing a statement gives: the fields of PostgreSQL's
//! `ereport` that a client reads.

use std::fmt;

use turso_pg_catalog::errcodes;

/// An error of parse analysis, with the SQLSTATE, the message, the detail and
/// the hint that PostgreSQL 18 gives for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Error {
    /// The SQLSTATE code (five characters).
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) detail: Option<String>,
    pub(crate) hint: Option<String>,
}

pub(crate) type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
            hint: None,
        }
    }

    pub(crate) fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    pub(crate) fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// An `elog(ERROR, ...)` of PostgreSQL: a state that the catalog or the
    /// caller must not produce.
    pub(super) fn internal(message: impl Into<String>) -> Self {
        Self::new(errcodes::ERRCODE_INTERNAL_ERROR, message)
    }

    /// A statement that PostgreSQL accepts and this typer cannot type yet, or
    /// that the engine cannot run.
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::new(errcodes::ERRCODE_FEATURE_NOT_SUPPORTED, message)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}
