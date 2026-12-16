//! The error for an action that a role may not do.
//!
//! Core reports a denied action as a [`PermissionDenied`] value, not as a
//! message. It travels as [`crate::LimboError::PermissionDenied`], and each
//! frontend turns it into the message its users expect, so core never needs
//! to know how, for example, PostgreSQL words a permission error. The
//! [`Display`](fmt::Display) implementation gives a generic message for
//! frontends that have no wording of their own.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use crate::ast::Privilege;
use crate::namespace::NamespaceId;
use crate::security::roles::RoleId;

/// A role tried to do `action` on `object` and was refused for `reason`.
///
/// ```
/// use turso_core::security::permission::{Action, Object, PermissionDenied};
///
/// let denied = PermissionDenied::privilege(Action::Read, Object::Table("t".to_string()));
/// assert_eq!(denied.to_string(), "permission denied: read on table t");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionDenied {
    /// What the role tried to do.
    pub action: Action,
    /// What the role tried to do it to.
    pub object: Object,
    /// Why the role may not do it.
    pub reason: Reason,
}

impl PermissionDenied {
    /// The role lacks the privilege for `action` on `object`.
    pub fn privilege(action: Action, object: Object) -> Self {
        Self {
            action,
            object,
            reason: Reason::Privilege,
        }
    }

    /// Only the owner of `object` may do `action` on it.
    pub fn owner(action: Action, object: Object) -> Self {
        Self {
            action,
            object,
            reason: Reason::Owner,
        }
    }

    /// A row that the role writes to `table` fails a condition of the
    /// table's row-level security policies: of restrictive policy `policy`,
    /// or of the permissive policies together when it is None. The condition
    /// is a USING condition checked on the existing row when
    /// `using_condition` is set, and otherwise one checked on the new row.
    pub fn policy(table: Object, policy: Option<String>, using_condition: bool) -> Self {
        Self {
            action: Action::Write,
            object: table,
            reason: Reason::Policy {
                policy,
                using_condition,
            },
        }
    }
}

impl fmt::Display for PermissionDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reason {
            Reason::Privilege => write!(f, "permission denied: {} on {}", self.action, self.object),
            Reason::Owner => write!(
                f,
                "permission denied: {} on {} needs its owner",
                self.action, self.object
            ),
            Reason::Policy { .. } => write!(
                f,
                "permission denied: {} on {} violates its row-level security policy",
                self.action, self.object
            ),
        }
    }
}

/// Why a role may not do an action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// The role lacks a privilege, such as SELECT on a table. See
    /// [`PermissionDenied::privilege`].
    Privilege,
    /// Only the owner of the object, or a superuser, may do the action. See
    /// [`PermissionDenied::owner`].
    Owner,
    /// A written row fails a row-level security policy. See
    /// [`PermissionDenied::policy`].
    Policy {
        /// The restrictive policy that the row fails, or None when the row
        /// fails the permissive policies together.
        policy: Option<String>,
        /// Whether the failed condition is a USING condition, checked on the
        /// existing row, rather than a WITH CHECK condition, checked on the
        /// new row.
        using_condition: bool,
    },
}

/// What a role tried to do.
///
/// Actions are coarse on purpose: a frontend picks its own wording, such as
/// PostgreSQL's `permission denied for table t`, from the [`Object`] and the
/// [`Reason`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Read rows or values, as SELECT does, or read a file.
    Read,
    /// Insert, update or delete rows.
    Write,
    /// Create an object.
    Create,
    /// Create a temporary object.
    CreateTemporary,
    /// Create a trigger on a table.
    CreateTrigger,
    /// Change an object, as ALTER does.
    Alter,
    /// Drop an object.
    Drop,
    /// Switch the current role with `SET ROLE`.
    SetRole,
    /// Run ANALYZE.
    Analyze,
    /// Run VACUUM.
    Vacuum,
    /// Run REINDEX.
    Reindex,
    /// Run OPTIMIZE.
    Optimize,
    /// Attach a database.
    Attach,
    /// Detach a database.
    Detach,
    /// Call a function.
    Execute,
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Action::Read => "read",
            Action::Write => "write",
            Action::Create => "create",
            Action::CreateTemporary => "create temporary",
            Action::CreateTrigger => "create trigger",
            Action::Alter => "alter",
            Action::Drop => "drop",
            Action::SetRole => "set role",
            Action::Analyze => "analyze",
            Action::Vacuum => "vacuum",
            Action::Reindex => "reindex",
            Action::Optimize => "optimize",
            Action::Attach => "attach",
            Action::Detach => "detach",
            Action::Execute => "execute",
        };
        f.write_str(name)
    }
}

/// What a role tried to do an action to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Object {
    /// A database by its schema name, such as `main`.
    Database(String),
    /// The schema of a database, by the database's schema name. Objects are
    /// created in it.
    Schema(String),
    /// A table, by name.
    Table(String),
    /// A view, by name.
    View(String),
    /// An index, by name.
    Index(String),
    /// A trigger, by name.
    Trigger(String),
    /// A sequence, by name.
    Sequence(String),
    /// A type or domain, by name.
    Type(String),
    /// A function, by name, such as `load_extension`.
    Function(String),
    /// A role, by name.
    Role(String),
    /// A connection or database setting, such as a pragma.
    Setting(String),
    /// A file on the host, by path, such as the file of `COPY ... FROM`.
    File(String),
}

impl fmt::Display for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Object::Database(name) => write!(f, "database {name}"),
            Object::Schema(name) => write!(f, "schema {name}"),
            Object::Table(name) => write!(f, "table {name}"),
            Object::View(name) => write!(f, "view {name}"),
            Object::Index(name) => write!(f, "index {name}"),
            Object::Trigger(name) => write!(f, "trigger {name}"),
            Object::Sequence(name) => write!(f, "sequence {name}"),
            Object::Type(name) => write!(f, "type {name}"),
            Object::Function(name) => write!(f, "function {name}"),
            Object::Role(name) => write!(f, "role {name}"),
            Object::Setting(name) => write!(f, "setting {name}"),
            Object::File(name) => write!(f, "file {name}"),
        }
    }
}

/// The privileges that a statement needs on one relation of the main
/// database. Translation only records them; the statement checks them each
/// time it starts to run, as PostgreSQL does with its `RTEPermissionInfo`.
/// So a statement that also has another error reports that error, and a role
/// without the privileges can prepare the statement but not run it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationPermissions {
    /// The namespace of the relation.
    pub namespace: NamespaceId,
    /// The name that the dialect stores the privileges of the relation under.
    pub name: String,
    /// The relation as a denial names it.
    pub object: Object,
    /// The role to check the privileges of, when it is not the current role
    /// of the connection: the owner of the view that reads the relation.
    pub check_as_user: Option<RoleId>,
    /// The privileges that the role must have, all of them, in the order that
    /// the statement asked for them.
    pub required: Vec<Privilege>,
}

/// The [`RelationPermissions`] of the statement that is being translated.
///
/// The statement checks them in the order that PostgreSQL does, so that a
/// role that lacks privileges on several relations is told of the same one:
/// first the table that the statement writes, then the relations of each
/// query before the relations of the queries inside it.
///
/// PostgreSQL keeps one record for each reference to a relation. One record
/// for each relation of a query gives the same answer, because a statement
/// needs every privilege of every record.
#[derive(Debug, Clone, Default)]
pub(crate) struct RequiredPermissions(Rc<RefCell<RequiredPermissionsState>>);

#[derive(Debug, Default)]
struct RequiredPermissionsState {
    relations: Vec<RecordedRelation>,
    /// The queries that are being planned one inside the other, outermost
    /// first, each by its number.
    query_path: Vec<u32>,
    /// How many queries were planned.
    queries: u32,
}

#[derive(Debug)]
struct RecordedRelation {
    /// The relation is the table that the statement writes.
    is_target: bool,
    /// The [`RequiredPermissionsState::query_path`] of the query that uses
    /// the relation. Empty for the table that the statement writes.
    query_path: Vec<u32>,
    permissions: RelationPermissions,
}

impl RequiredPermissions {
    /// Records that the statement needs `privilege` on relation `name` of
    /// `namespace` for the role that `check_as_user` says. `is_target` says
    /// that the relation is the table that the statement writes.
    pub(crate) fn require(
        &self,
        namespace: NamespaceId,
        name: &str,
        object: impl FnOnce() -> Object,
        check_as_user: Option<RoleId>,
        privilege: Privilege,
        is_target: bool,
    ) {
        let mut state = self.0.borrow_mut();
        let query_path = if is_target {
            Vec::new()
        } else {
            state.query_path.clone()
        };
        let known = state.relations.iter_mut().find(|relation| {
            relation.is_target == is_target
                && relation.query_path == query_path
                && relation.permissions.namespace == namespace
                && relation.permissions.name == name
                && relation.permissions.check_as_user == check_as_user
        });
        match known {
            Some(relation) => {
                if !relation.permissions.required.contains(&privilege) {
                    relation.permissions.required.push(privilege);
                }
            }
            None => state.relations.push(RecordedRelation {
                is_target,
                query_path,
                permissions: RelationPermissions {
                    namespace,
                    name: name.to_string(),
                    object: object(),
                    check_as_user,
                    required: vec![privilege],
                },
            }),
        }
    }

    /// Plans a query with `plan`, inside the query that is being planned.
    pub(crate) fn in_query<T>(&self, plan: impl FnOnce() -> T) -> T {
        self.enter_query();
        let planned = plan();
        self.leave_query();
        planned
    }

    /// Starts the planning of a query inside the query that is being
    /// planned. [`RequiredPermissions::leave_query`] ends it.
    pub(crate) fn enter_query(&self) {
        let mut state = self.0.borrow_mut();
        state.queries += 1;
        let query = state.queries;
        state.query_path.push(query);
    }

    /// Ends the planning of the query that the last
    /// [`RequiredPermissions::enter_query`] started.
    pub(crate) fn leave_query(&self) {
        self.0.borrow_mut().query_path.pop();
    }

    /// Takes the records out, in the order that the statement checks them.
    ///
    /// PostgreSQL checks the relations in the order of its flat range table.
    /// The table that the statement writes is the first entry. The relations
    /// of a query come before the relations of the queries inside it, because
    /// the planner adds the range table of a subquery after the range table
    /// of the query that has it. The order of the query paths is that order:
    /// a path comes before the paths that it starts, and queries have
    /// numbers in the order that they were planned.
    pub(crate) fn take(&self) -> Vec<RelationPermissions> {
        let mut relations = std::mem::take(&mut self.0.borrow_mut().relations);
        relations.sort_by(|a, b| {
            b.is_target
                .cmp(&a.is_target)
                .then_with(|| a.query_path.cmp(&b.query_path))
        });
        relations
            .into_iter()
            .map(|relation| relation.permissions)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denials_name_the_action_and_the_object() {
        let read = PermissionDenied::privilege(Action::Read, Object::Table("t".to_string()));
        let drop = PermissionDenied::owner(Action::Drop, Object::View("v".to_string()));

        assert_eq!(read.to_string(), "permission denied: read on table t");
        assert_eq!(
            drop.to_string(),
            "permission denied: drop on view v needs its owner"
        );
    }

    fn require(permissions: &RequiredPermissions, name: &str, privilege: Privilege) {
        let is_target = false;
        permissions.require(
            NamespaceId::ROOT,
            name,
            || Object::Table(name.to_string()),
            None,
            privilege,
            is_target,
        );
    }

    fn names(permissions: &RequiredPermissions) -> Vec<String> {
        permissions
            .take()
            .into_iter()
            .map(|relation| relation.name)
            .collect()
    }

    #[test]
    fn relations_of_a_query_come_before_the_relations_of_the_queries_inside_it() {
        let permissions = RequiredPermissions::default();
        // SELECT ... FROM (SELECT ... FROM (SELECT ... FROM a), b), c
        permissions.enter_query();
        permissions.enter_query();
        permissions.enter_query();
        require(&permissions, "a", Privilege::Select);
        permissions.leave_query();
        require(&permissions, "b", Privilege::Select);
        permissions.leave_query();
        require(&permissions, "c", Privilege::Select);
        permissions.leave_query();

        assert_eq!(names(&permissions), ["c", "b", "a"]);
    }

    #[test]
    fn queries_of_one_query_keep_the_order_that_they_were_planned_in() {
        let permissions = RequiredPermissions::default();
        // SELECT ... FROM (SELECT ... FROM (SELECT ... FROM a), b), (SELECT ... FROM c)
        permissions.enter_query();
        permissions.enter_query();
        permissions.in_query(|| require(&permissions, "a", Privilege::Select));
        require(&permissions, "b", Privilege::Select);
        permissions.leave_query();
        permissions.in_query(|| require(&permissions, "c", Privilege::Select));
        permissions.leave_query();

        assert_eq!(names(&permissions), ["b", "a", "c"]);
    }

    #[test]
    fn table_that_the_statement_writes_comes_first_with_all_its_privileges() {
        let permissions = RequiredPermissions::default();
        let target = |privilege| {
            let is_target = true;
            permissions.require(
                NamespaceId::ROOT,
                "t",
                || Object::Table("t".to_string()),
                None,
                privilege,
                is_target,
            );
        };
        permissions.in_query(|| require(&permissions, "source", Privilege::Select));
        target(Privilege::Update);
        target(Privilege::Select);
        target(Privilege::Update);

        let relations = permissions.take();
        assert_eq!(relations.len(), 2);
        assert_eq!(relations[0].name, "t");
        assert_eq!(
            relations[0].required,
            [Privilege::Update, Privilege::Select]
        );
        assert_eq!(relations[1].name, "source");
    }
}
