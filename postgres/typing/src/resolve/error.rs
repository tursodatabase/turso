// Translated from PostgreSQL 18.6, src/backend/parser/parse_func.c. See licenses/postgres-license.md.

/// The error PostgreSQL raises when it cannot choose a function or an operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveError {
    Analysis {
        code: &'static str,
        step: String,
    },
    NoMatch {
        message: String,
        hint: Option<&'static str>,
    },
    Ambiguous {
        message: String,
        hint: &'static str,
    },
}

impl ResolveError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Analysis { code, .. } => code,
            ResolveError::NoMatch { .. } => "42883",
            ResolveError::Ambiguous { .. } => "42725",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Analysis { step, .. } => step,
            ResolveError::NoMatch { message, .. } | ResolveError::Ambiguous { message, .. } => {
                message
            }
        }
    }

    pub fn hint(&self) -> Option<&'static str> {
        match self {
            Self::Analysis { .. } => None,
            ResolveError::NoMatch { hint, .. } => *hint,
            ResolveError::Ambiguous { hint, .. } => Some(hint),
        }
    }
}

pub fn function_does_not_exist(signature: &str) -> ResolveError {
    ResolveError::NoMatch {
        message: format!("function {signature} does not exist"),
        hint: Some("No function matches the given name and argument types. You might need to add explicit type casts."),
    }
}

pub fn function_is_not_unique(signature: &str) -> ResolveError {
    ResolveError::Ambiguous {
        message: format!("function {signature} is not unique"),
        hint:
            "Could not choose a best candidate function. You might need to add explicit type casts.",
    }
}
