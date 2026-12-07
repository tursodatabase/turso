/// An error that PostgreSQL raises for a statement: its SQLSTATE and message are PostgreSQL's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Failed {
        sqlstate: &'static str,
        message: String,
        hint: Option<String>,
        detail: Option<String>,
    },
}

impl Error {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Error::Failed { sqlstate, .. } => sqlstate,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Error::Failed { message, .. } => message,
        }
    }

    pub fn hint(&self) -> Option<&str> {
        match self {
            Error::Failed { hint, .. } => hint.as_deref(),
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Error::Failed { detail, .. } => detail.as_deref(),
        }
    }
}

/// Why typing does not answer for a statement: PostgreSQL has a rule that this crate does not
/// translate yet. It never means that PostgreSQL and the crate agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// The catalog has no `pg_type` row for a type of the expression.
    MissingType,
    /// The type functions cannot write the name of a type.
    FormatType,
    /// The Turso AST has no typing rule for the node yet.
    Node,
}
