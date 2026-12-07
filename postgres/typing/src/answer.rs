use crate::{Error, Reason};

/// Why typing stops: PostgreSQL's own error, or a form that is not typed yet.
#[derive(Debug, Clone, PartialEq)]
pub enum Failure {
    Error(Error),
    Unsupported(Reason),
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Failure::Error(error)
    }
}

impl From<Reason> for Failure {
    fn from(reason: Reason) -> Self {
        Failure::Unsupported(reason)
    }
}

/// What typing a statement gives: its result, PostgreSQL's error for it, or the answer that
/// the crate does not type the statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer<T> {
    Value(T),
    Error(Error),
    Unsupported(Reason),
}

impl<T> From<Result<T, Failure>> for Answer<T> {
    fn from(result: Result<T, Failure>) -> Self {
        match result {
            Ok(value) => Answer::Value(value),
            Err(Failure::Error(error)) => Answer::Error(error),
            Err(Failure::Unsupported(reason)) => Answer::Unsupported(reason),
        }
    }
}
