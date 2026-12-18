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

/// The role that needs USAGE on a main database namespace for a qualified name lookup.
/// The catalog and the typer share one value, so their lookups need the same privileges.
#[derive(Debug, Clone)]
pub struct UsageRole(Arc<Mutex<UsageState>>);

/// The roles of a [UsageRole].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UsageState {
    /// The statement's role, when it is a user's role and not a superuser. SQL function
    /// bodies are looked up as this role, as PostgreSQL binds them as the caller.
    statement: Option<RoleId>,
    /// The role that a lookup needs now: the statement's role, or None in a stored
    /// definition (such as a policy) or while compiling something as the superuser.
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

    /// The role that a qualified name lookup needs now, or None.
    pub fn get(&self) -> Option<RoleId> {
        self.0.lock().current
    }

    /// Makes lookups need USAGE of `role`, the statement's role.
    pub(crate) fn set_statement_role(&self, role: RoleId) {
        *self.0.lock() = UsageState {
            statement: Some(role),
            current: Some(role),
        };
    }

    /// Sets the role that a lookup needs now, and returns the old one.
    pub(crate) fn replace(&self, role: Option<RoleId>) -> Option<RoleId> {
        std::mem::replace(&mut self.0.lock().current, role)
    }

    /// The statement's role, or None.
    pub(crate) fn statement_role(&self) -> Option<RoleId> {
        self.0.lock().statement
    }

    /// Sets both roles, and returns the old ones.
    pub(crate) fn replace_state(&self, state: UsageState) -> UsageState {
        std::mem::replace(&mut *self.0.lock(), state)
    }
}
