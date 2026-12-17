//! Role ids for access control.
//!
//! A role is an identity that owns objects and holds privileges. Core knows
//! a role only by its [`RoleId`]. Two ids are built in:
//! [RoleId::SUPERUSER], which passes every privilege check, and
//! [RoleId::PUBLIC], which every role is a member of. Core gives them no
//! names; a frontend names them as its users expect. A dialect can have
//! built-in roles of its own, such as PostgreSQL's predefined roles. It
//! gives them the negative ids below [RoleId::PUBLIC], see
//! [`RoleId::dialect_builtin`].
//!
//! Core does not store roles. The dialect does, as part of its schema state,
//! and core asks it about them through [`crate::Dialect::role_by_name`],
//! [`crate::Dialect::role_is_superuser`] and
//! [`crate::Dialect::can_set_role`]. `CREATE ROLE` reaches the dialect as a
//! [`crate::AccessStatement::CreateRole`]. A dialect that keeps no roles, such
//! as SQLite's, has only the built-in ids and refuses `CREATE ROLE`.

use crate::sync::{Arc, Mutex};

/// The role a new connection runs as. The program that opens the connection
/// chooses it; SQL cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionRole {
    Superuser,
    /// A role the dialect stores, by its case-sensitive name.
    Named(String),
}

/// The id of a role: one of the built-in ids, a positive id that the
/// dialect gave a role it stores, or a negative id below [RoleId::PUBLIC]
/// of a built-in role of the dialect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RoleId(i64);

impl RoleId {
    /// The superuser. It passes every privilege check. Stored roles have
    /// positive ids, so this id is never used by another role.
    pub const SUPERUSER: RoleId = RoleId(0);
    /// The built-in role that every role is a member of. No connection can
    /// run as it.
    pub const PUBLIC: RoleId = RoleId(-1);

    /// The id as stored, such as in an owner column.
    pub fn get(self) -> i64 {
        self.0
    }

    /// A role id as stored, such as in an owner column: the superuser (0) or
    /// a stored role's positive id. Panics for any other value.
    pub fn from_stored(id: i64) -> Self {
        assert!(id >= 0, "a stored role id must not be negative, got {id}");
        RoleId(id)
    }

    /// The id of a built-in role of the dialect. Its ids are below the id
    /// of [RoleId::PUBLIC], so that no stored role and no role of core has
    /// one. Panics for any other value.
    pub const fn dialect_builtin(id: i64) -> Self {
        assert!(id < Self::PUBLIC.0, "a built-in role id must be below -1");
        RoleId(id)
    }
}

/// The role whose USAGE on a namespace of the main database a lookup of a
/// name with a namespace needs, or none. The catalog context of a statement
/// and the dialect's typer of the statement share one value, so the names
/// that the engine looks up and the names that the typer looks up need the
/// same privileges. A clone shares the value.
#[derive(Debug, Clone)]
pub struct UsageRole(Arc<Mutex<UsageState>>);

/// The roles of a [UsageRole].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UsageState {
    /// The role of the statement, when the statement is a user's and its
    /// role is not a superuser. The body of an SQL function is looked up as
    /// this role, as PostgreSQL parses the body as the caller at each call.
    statement: Option<RoleId>,
    /// The role that a lookup needs now: the role of the statement, or None
    /// in a definition that is stored, such as a policy, or while the
    /// statement compiles something as the superuser.
    current: Option<RoleId>,
}

impl UsageState {
    /// No lookup needs USAGE.
    pub(crate) const NONE: UsageState = UsageState {
        statement: None,
        current: None,
    };
}

impl UsageRole {
    /// A value with no role: no lookup needs USAGE.
    pub fn none() -> Self {
        Self(Arc::new(Mutex::new(UsageState::NONE)))
    }

    /// The role whose USAGE a lookup of a name with a namespace needs now,
    /// or None when no role needs it.
    pub fn get(&self) -> Option<RoleId> {
        self.0.lock().current
    }

    /// Makes the lookups need USAGE of `role`, the role of the statement.
    #[allow(dead_code, reason = "the typed code of the translator calls it")]
    pub(crate) fn set_statement_role(&self, role: RoleId) {
        *self.0.lock() = UsageState {
            statement: Some(role),
            current: Some(role),
        };
    }

    /// Sets the role that a lookup needs now, and returns the one before.
    #[allow(dead_code, reason = "the typed code of the translator calls it")]
    pub(crate) fn replace(&self, role: Option<RoleId>) -> Option<RoleId> {
        std::mem::replace(&mut self.0.lock().current, role)
    }

    /// The role of the statement, or None.
    #[allow(dead_code, reason = "the typed code of the translator calls it")]
    pub(crate) fn statement_role(&self) -> Option<RoleId> {
        self.0.lock().statement
    }

    /// Sets both roles, and returns the ones before.
    #[allow(dead_code, reason = "the typed code of the translator calls it")]
    pub(crate) fn replace_state(&self, state: UsageState) -> UsageState {
        std::mem::replace(&mut *self.0.lock(), state)
    }
}
