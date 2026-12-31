//! The error for an action that a role may not do.
//!
//! Core reports a denied action as a [`PermissionDenied`] value, not as a
//! message. It travels as [`crate::LimboError::PermissionDenied`], and each
//! frontend turns it into the message its users expect, so core never needs
//! to know how, for example, PostgreSQL words a permission error. The
//! [`Display`](fmt::Display) implementation gives a generic message for
//! frontends that have no wording of their own.

use std::fmt;

use crate::ast::Privilege;
use crate::namespace::NamespaceId;
use crate::security::roles::RoleId;
use crate::sync::{Arc, Mutex};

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
    pub(crate) fn policy(table: Object, policy: Option<String>, using_condition: bool) -> Self {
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
    pub(crate) namespace: NamespaceId,
    /// The name that the dialect stores the privileges of the relation under.
    pub name: String,
    /// The relation as a denial names it.
    pub(crate) object: Object,
    /// The role to check the privileges of, when it is not the current role
    /// of the connection: the owner of the view that reads the relation.
    pub(crate) check_as_user: Option<RoleId>,
    /// The privileges that the role must have, all of them, in the order that
    /// the statement asked for them.
    pub(crate) required: Vec<Privilege>,
    /// The columns that the statement reads. A role without SELECT on the
    /// relation needs SELECT on each of them.
    pub(crate) selected_columns: ColumnSet,
    /// The columns that the statement gives a value to in a new row. A role
    /// without INSERT on the relation needs INSERT on each of them.
    pub(crate) inserted_columns: ColumnSet,
    /// The columns that the statement gives a new value to in a row that
    /// exists. A role without UPDATE on the relation needs UPDATE on each of
    /// them.
    pub(crate) updated_columns: ColumnSet,
}

/// The columns of a relation that a statement uses in one way: the columns
/// that it reads, inserts or updates. These are `selectedCols`,
/// `insertedCols` and `updatedCols` of PostgreSQL's `RTEPermissionInfo`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ColumnSet {
    /// The names of the columns, each one time.
    names: Vec<String>,
    /// The statement also uses a value that no privilege on a column covers:
    /// the rowid, or a column without a name.
    other_values: bool,
}

impl ColumnSet {
    /// The names of the columns.
    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }

    /// Whether the statement also uses a value that no privilege on a column
    /// covers, so that only the privilege on the relation allows it.
    pub(crate) fn has_other_values(&self) -> bool {
        self.other_values
    }

    /// Adds column `name`, or a value that is not a column when it is None.
    fn add(&mut self, name: Option<&str>) {
        match name {
            Some(name) => {
                if !self.names.iter().any(|known| known == name) {
                    self.names.push(name.to_string());
                }
            }
            None => self.other_values = true,
        }
    }
}

/// How a statement uses a column of a relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnUse {
    /// The statement reads the column.
    Select,
    /// The statement gives the column a value in a new row.
    Insert,
    /// The statement gives the column a new value in a row that exists.
    Update,
}

/// One record of [`RequiredPermissions`], for the code that learns which
/// columns of the relation the statement uses after the relation is recorded,
/// as PostgreSQL's parser marks the columns in the `RTEPermissionInfo` of a
/// range table entry.
#[derive(Debug, Clone)]
pub(crate) struct RecordedPermissions {
    /// The list of [`RequiredPermissions`] that has the record.
    permissions: Arc<Mutex<RequiredPermissionsState>>,
    /// The position of the record in the list. Records keep their positions
    /// until the statement takes them out.
    record: usize,
}

impl RecordedPermissions {
    /// Records that the statement uses column `name` of the relation in the
    /// way that `column_use` says. None stands for a value that no privilege
    /// on a column covers, such as the rowid.
    ///
    /// A read also makes the statement need SELECT, as in PostgreSQL
    /// (`markRTEForSelectPriv`): an UPDATE or DELETE needs SELECT on its
    /// table only when it reads a column of it.
    pub(crate) fn use_column(&self, column_use: ColumnUse, name: Option<&str>) {
        let mut state = self.permissions.lock();
        let permissions = &mut state
            .relations
            .get_mut(self.record)
            .expect("a statement uses the columns of a relation before it takes the records out")
            .permissions;
        match column_use {
            ColumnUse::Select => {
                if !permissions.required.contains(&Privilege::Select) {
                    permissions.required.push(Privilege::Select);
                }
                permissions.selected_columns.add(name);
            }
            ColumnUse::Insert => permissions.inserted_columns.add(name),
            ColumnUse::Update => permissions.updated_columns.add(name),
        }
    }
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
/// needs every privilege of every record, on every column of every record.
///
/// The forks of a resolver share the list, and so do the tables of the
/// plans, which add the columns that the statement reads. A plan can go to
/// another thread, so the list is behind a mutex. Only the thread that
/// translates the statement uses it.
///
/// Only a statement that a role that is not a superuser compiles needs
/// privileges, so the list is `None` until
/// [`RequiredPermissions::start_recording`] makes it. Without the list, the
/// statement records nothing, and the translation of each statement of a
/// superuser does not allocate a list.
#[derive(Debug, Clone, Default)]
pub(crate) struct RequiredPermissions(Option<Arc<Mutex<RequiredPermissionsState>>>);

#[derive(Debug, Default)]
struct RequiredPermissionsState {
    relations: Vec<RecordedRelation>,
    /// The queries that are being planned one inside the other, outermost
    /// first, each by its number. Each SELECT plans at least one query, and
    /// few nest more than four, so the path keeps four queries inline.
    query_path: QueryPath,
    /// How many queries were planned.
    queries: u32,
    /// The CTEs of the statement. A CTE comes after the CTEs that its body reads or defines.
    ctes: Vec<CtePlace>,
    cte_uses: Vec<CteUse>,
}

/// A CTE of a statement, by its index in [`RequiredPermissionsState::ctes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CteId(usize);

/// Where the planner of PostgreSQL puts the query of a CTE (`SS_process_ctes`). It drops a CTE that
/// no query reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CtePlanning {
    /// In a plan of its own, also when only a dropped CTE reads it.
    Separate,
    /// In the query that reads it, when there is only one. Otherwise as `Separate`.
    InOneUse,
    /// In each query that reads it.
    InEachUse,
}

#[derive(Debug)]
struct CtePlace {
    /// The CTE whose body has the WITH clause.
    definer: Option<CteId>,
    /// The length of the query path at the WITH clause.
    depth: usize,
    planning: CtePlanning,
}

/// A FROM clause that names a CTE.
#[derive(Debug)]
struct CteUse {
    cte: CteId,
    query_path: QueryPath,
    /// The CTE whose body has the FROM clause.
    user: Option<CteId>,
}

/// The queries around a relation, as [`RequiredPermissionsState::query_path`] has them.
type QueryPath = smallvec::SmallVec<[u32; 4]>;

#[derive(Debug)]
struct RecordedRelation {
    /// The relation is the table that the statement writes.
    is_target: bool,
    /// The [`RequiredPermissionsState::query_path`] of the query that uses
    /// the relation. Empty for the table that the statement writes.
    query_path: QueryPath,
    /// The CTE whose body uses the relation.
    cte: Option<CteId>,
    permissions: RelationPermissions,
}

impl RequiredPermissions {
    /// Makes the list, if it is not made, so that the statement records the
    /// privileges that it needs. The resolver of a statement calls this
    /// before it records a privilege, when the role that compiles the
    /// statement is not a superuser.
    pub(crate) fn start_recording(&mut self) {
        if self.0.is_none() {
            self.0 = Some(Arc::default());
        }
    }

    /// Runs `bind`, which binds the body of a CTE, and returns the CTE, if the statement records
    /// privileges. The statement needs the privileges of the body only as [Self::use_cte] and
    /// [Self::set_cte_planning] say.
    pub(crate) fn in_cte<T>(&self, bind: impl FnOnce() -> T) -> (T, Option<CteId>) {
        let Some(list) = &self.0 else {
            return (bind(), None);
        };
        let (first_relation, first_use, first_cte, depth) = {
            let state = list.lock();
            (
                state.relations.len(),
                state.cte_uses.len(),
                state.ctes.len(),
                state.query_path.len(),
            )
        };
        let bound = bind();
        let mut state = list.lock();
        let cte = CteId(state.ctes.len());
        for nested in &mut state.ctes[first_cte..] {
            nested.definer.get_or_insert(cte);
        }
        state.ctes.push(CtePlace {
            definer: None,
            depth,
            planning: CtePlanning::InOneUse,
        });
        // The body of a nested CTE has the rest.
        for relation in &mut state.relations[first_relation..] {
            relation.cte.get_or_insert(cte);
        }
        for cte_use in &mut state.cte_uses[first_use..] {
            cte_use.user.get_or_insert(cte);
        }
        (bound, Some(cte))
    }

    pub(crate) fn set_cte_planning(&self, cte: CteId, planning: CtePlanning) {
        let list = self
            .0
            .as_ref()
            .expect("in_cte gives a CTE only with a list");
        list.lock().ctes[cte.0].planning = planning;
    }

    /// Records that the query that is being planned reads `cte`.
    pub(crate) fn use_cte(&self, cte: CteId) {
        let list = self
            .0
            .as_ref()
            .expect("in_cte gives a CTE only with a list");
        let mut state = list.lock();
        state.queries += 1;
        let mut query_path = state.query_path.clone();
        query_path.push(state.queries);
        state.cte_uses.push(CteUse {
            cte,
            query_path,
            user: None,
        });
    }

    /// Records that the statement needs `privilege` on relation `name` of
    /// `namespace` for the role that `check_as_user` says. `is_target` says
    /// that the relation is the table that the statement writes. Returns the
    /// record, to which the statement adds the columns that it uses.
    pub(crate) fn require(
        &self,
        namespace: NamespaceId,
        name: &str,
        object: impl FnOnce() -> Object,
        check_as_user: Option<RoleId>,
        privilege: Privilege,
        is_target: bool,
    ) -> RecordedPermissions {
        let list = self
            .0
            .as_ref()
            .expect("a statement records privileges only after start_recording");
        let mut state = list.lock();
        let query_path = if is_target {
            QueryPath::new()
        } else {
            state.query_path.clone()
        };
        let known = state.relations.iter().position(|relation| {
            relation.is_target == is_target
                && relation.query_path == query_path
                && relation.permissions.namespace == namespace
                && relation.permissions.name == name
                && relation.permissions.check_as_user == check_as_user
        });
        let record = match known {
            Some(record) => {
                let permissions = &mut state.relations[record].permissions;
                if !permissions.required.contains(&privilege) {
                    permissions.required.push(privilege);
                }
                record
            }
            None => {
                state.relations.push(RecordedRelation {
                    is_target,
                    query_path,
                    cte: None,
                    permissions: RelationPermissions {
                        namespace,
                        name: name.to_string(),
                        object: object(),
                        check_as_user,
                        required: vec![privilege],
                        selected_columns: ColumnSet::default(),
                        inserted_columns: ColumnSet::default(),
                        updated_columns: ColumnSet::default(),
                    },
                });
                state.relations.len() - 1
            }
        };
        RecordedPermissions {
            permissions: list.clone(),
            record,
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
        let Some(list) = &self.0 else {
            return;
        };
        let mut state = list.lock();
        state.queries += 1;
        let query = state.queries;
        state.query_path.push(query);
    }

    /// Ends the planning of the query that the last
    /// [`RequiredPermissions::enter_query`] started.
    pub(crate) fn leave_query(&self) {
        if let Some(list) = &self.0 {
            list.lock().query_path.pop();
        }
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
        let Some(list) = &self.0 else {
            return Vec::new();
        };
        let mut state = list.lock();
        let cte_positions = state.cte_positions();
        let mut relations: Vec<_> = std::mem::take(&mut state.relations)
            .into_iter()
            .filter_map(|relation| {
                let position =
                    state.position(&cte_positions, relation.cte, &relation.query_path)?;
                Some((!relation.is_target, position, relation.permissions))
            })
            .collect();
        relations.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        relations
            .into_iter()
            .map(|(_, _, permissions)| permissions)
            .collect()
    }
}

/// The place of a query in the flat range table. The query of the statement is plan 0. PostgreSQL
/// adds the plans of separate CTEs after it.
///
/// FIXME(pg-flat-range-table): PostgreSQL also gives a scalar subquery a plan, after the separate
/// CTEs. We keep it in plan 0. Example: when the role can read neither table, the error of
/// `WITH c AS (SELECT * FROM s1) SELECT (SELECT max(a) FROM s2) FROM c x, c y` names `s2`, and in
/// PostgreSQL it names `s1`. The planner's range table would give the order.
type FlatPosition = (usize, QueryPath);

impl RequiredPermissionsState {
    /// The place of each CTE, or None for a CTE that PostgreSQL drops.
    fn cte_positions(&self) -> Vec<Option<FlatPosition>> {
        let mut positions = vec![None; self.ctes.len()];
        // The body that reads a CTE has a larger index, so its place is known first.
        for (index, cte) in self.ctes.iter().enumerate().rev() {
            let uses = || {
                self.cte_uses
                    .iter()
                    .filter(|cte_use| cte_use.cte.0 == index)
            };
            let is_separate = match cte.planning {
                CtePlanning::Separate => uses().next().is_some(),
                CtePlanning::InOneUse => uses().nth(1).is_some(),
                CtePlanning::InEachUse => false,
            };
            let is_dropped = cte
                .definer
                .is_some_and(|definer| positions[definer.0].is_none());
            positions[index] = if is_dropped {
                None
            } else if is_separate {
                Some((index + 1, QueryPath::new()))
            } else {
                uses()
                    .filter_map(|cte_use| {
                        self.position(&positions, cte_use.user, &cte_use.query_path)
                    })
                    .min()
            };
        }
        positions
    }

    /// The place of the query `path`, which is in the body of `cte`.
    fn position(
        &self,
        cte_positions: &[Option<FlatPosition>],
        cte: Option<CteId>,
        path: &[u32],
    ) -> Option<FlatPosition> {
        let Some(cte) = cte else {
            return Some((0, path.into()));
        };
        let (plan, mut position) = cte_positions[cte.0].clone()?;
        position.extend_from_slice(&path[self.ctes[cte.0].depth..]);
        Some((plan, position))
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
        let permissions = recording();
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
        let permissions = recording();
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
        let permissions = recording();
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

    #[test]
    fn read_of_a_column_makes_the_statement_need_select_on_the_column() {
        let permissions = recording();
        let is_target = true;
        let target = permissions.require(
            NamespaceId::ROOT,
            "t",
            || Object::Table("t".to_string()),
            None,
            Privilege::Update,
            is_target,
        );
        target.use_column(ColumnUse::Update, Some("a"));
        target.use_column(ColumnUse::Select, Some("b"));
        target.use_column(ColumnUse::Select, Some("b"));

        let relations = permissions.take();
        assert_eq!(
            relations[0].required,
            [Privilege::Update, Privilege::Select]
        );
        assert_eq!(relations[0].updated_columns.names(), ["a"]);
        assert_eq!(relations[0].selected_columns.names(), ["b"]);
        assert!(!relations[0].selected_columns.has_other_values());
        assert!(relations[0].inserted_columns.names().is_empty());
    }

    #[test]
    fn read_of_the_rowid_is_a_value_that_no_column_covers() {
        let permissions = recording();
        let is_target = false;
        let table = permissions.require(
            NamespaceId::ROOT,
            "t",
            || Object::Table("t".to_string()),
            None,
            Privilege::Select,
            is_target,
        );
        table.use_column(ColumnUse::Select, None);

        let relations = permissions.take();
        assert!(relations[0].selected_columns.has_other_values());
        assert!(relations[0].selected_columns.names().is_empty());
    }

    /// A list that records privileges, as the list of a statement that a
    /// role that is not a superuser compiles.
    fn recording() -> RequiredPermissions {
        let mut permissions = RequiredPermissions::default();
        permissions.start_recording();
        permissions
    }
}
