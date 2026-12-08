//! The keywords of PostgreSQL that give the name of a role of the session.

use turso_ast as ast;

/// A keyword that stands for the name of a role of the session, written
/// without parentheses. Its value is fixed while a statement runs, and can be
/// different in the next statement. It is not a function, so a call with the
/// same name does not find it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleKeyword {
    /// `CURRENT_USER`: the role that the session runs as now.
    CurrentUser,
    /// `CURRENT_ROLE`: the same role as `CURRENT_USER`.
    CurrentRole,
    /// `USER`: the same role as `CURRENT_USER`.
    User,
    /// `SESSION_USER`: the role that the session logged in as.
    SessionUser,
}

impl RoleKeyword {
    const ALL: [Self; 4] = [
        Self::CurrentUser,
        Self::CurrentRole,
        Self::User,
        Self::SessionUser,
    ];

    /// The keyword as SQL text of PostgreSQL.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CurrentUser => "CURRENT_USER",
            Self::CurrentRole => "CURRENT_ROLE",
            Self::User => "USER",
            Self::SessionUser => "SESSION_USER",
        }
    }

    /// The word of the keyword literal that stands for the keyword in the
    /// engine: the keyword in backquotes. The engine prints the word as it
    /// is into the SQL text that it keeps, and the SQLite parser reads it
    /// back as a name in backquotes ([`RoleKeyword::from_stored_name`]).
    /// The translator and the engine write a name bare or in double quotes,
    /// never in backquotes. So a column with the spelling of the keyword
    /// stays a column in the kept text, whatever rewrites that text.
    pub const fn word(self) -> &'static str {
        match self {
            Self::CurrentUser => "`CURRENT_USER`",
            Self::CurrentRole => "`CURRENT_ROLE`",
            Self::User => "`USER`",
            Self::SessionUser => "`SESSION_USER`",
        }
    }

    /// The keyword that has `word` as the word of its literal.
    pub fn from_word(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|keyword| keyword.word() == word)
    }

    /// The keyword that `name` stands for in the SQL text that the engine
    /// keeps: a name in backquotes with the spelling of the keyword.
    pub fn from_stored_name(name: &ast::Name) -> Option<Self> {
        if !name.quoted_with('`') {
            return None;
        }
        Self::ALL
            .into_iter()
            .find(|keyword| keyword.as_str() == name.as_str())
    }

    /// The keyword as an expression of the engine. The engine asks the
    /// dialect for the value when the statement runs.
    pub fn literal(self) -> ast::Expr {
        ast::Expr::Literal(ast::Literal::Keyword(self.word().to_string()))
    }
}
