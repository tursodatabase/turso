//! Bytecode for role statements, and the privilege checks of a statement.
//!
//! A statement that reads or writes rows records the privileges it needs on
//! each relation when it is prepared, and checks them each time it starts to
//! run, against the role that is current at that time, as PostgreSQL does.
//! The other checks run when the statement is prepared. Changing the role
//! makes prepared statements prepare again, so a statement always runs with
//! the privileges of the current role.
//!
//! A role that is not a superuser reads and writes the tables it owns or was
//! granted privileges on, which row-level security limits, and switches
//! roles. It may not use a sequence or change the schema it does not own.

use crate::ast;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::sync::Arc;
use crate::Connection;

use crate::schema::type_key::TypeKey;
use crate::schema::{Column, GeneratedType, Schema, Table, ROWID_SENTINEL};
use crate::security::permission::{
    Action, ColumnSet, ColumnUse, Object, PermissionDenied, RecordedPermissions,
    RelationPermissions,
};
use crate::security::roles::RoleId;
use crate::translate::catalog::CatalogContext;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{
    bind_column_default, bind_stored_generated_column, bind_stored_self_reference, walk_expr,
    DefaultBind, SelfReference, WalkControl,
};
use crate::translate::plan::{ColumnUsedMask, NonFromClauseSubquery, SubqueryState};
use crate::translate::row_security::translate_access_statement;
use crate::vdbe::builder::ProgramBuilder;
use crate::{
    bail_parse_error, AccessStatement, GrantedPrivilege, LimboError, RelationName, Result,
    MAIN_DB_ID,
};

const MAIN_SCHEMA_NAME: &str = "main";

/// Fails if a role that is not a superuser may not run `stmt` at all. The
/// owner of a relation may drop and alter it; everything else needs a
/// superuser. Uses of
/// sequences and PRAGMAs inside the statement are checked when they are
/// compiled, by [check_sequence_change] and [check_pragma_function], so that
/// the views a query reads are checked too.
pub(super) fn check_statement_privileges(
    stmt: &ast::Stmt,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let denial = match stmt {
        // The privileges on the tables a statement reads and writes are
        // recorded when it resolves them, with require_privilege, and
        // checked when the statement starts to run.
        ast::Stmt::Select(_)
        | ast::Stmt::Insert { .. }
        | ast::Stmt::Update(_)
        | ast::Stmt::Delete { .. } => return Ok(()),
        ast::Stmt::Begin { .. }
        | ast::Stmt::Commit { .. }
        | ast::Stmt::Rollback { .. }
        | ast::Stmt::Savepoint { .. }
        | ast::Stmt::Release { .. } => return Ok(()),
        ast::Stmt::CreateTable {
            temporary: true, ..
        }
        | ast::Stmt::CreateView {
            temporary: true, ..
        }
        | ast::Stmt::CreateTrigger {
            temporary: true, ..
        } => PermissionDenied::privilege(
            Action::CreateTemporary,
            Object::Database(MAIN_SCHEMA_NAME.to_string()),
        ),
        ast::Stmt::CreateTable { tbl_name, .. } => {
            return check_create_in_schema(resolver, tbl_name)
        }
        ast::Stmt::CreateView { view_name, .. }
        | ast::Stmt::CreateMaterializedView { view_name, .. } => {
            return check_create_in_schema(resolver, view_name)
        }
        ast::Stmt::CreateVirtualTable(create) => {
            return check_create_in_schema(resolver, &create.tbl_name)
        }
        ast::Stmt::CreateSequence { seq_name, .. } => {
            return check_create_in_schema(resolver, seq_name)
        }
        ast::Stmt::CreateFunction { name, .. } => return check_create_in_schema(resolver, name),
        // Only the owner may drop a function. The dialect, which keeps the
        // functions and their owners, checks it when it finds the function.
        ast::Stmt::DropFunction { .. } => return Ok(()),
        // The dialect knows these objects, so it checks the privileges itself.
        ast::Stmt::DialectCatalog { .. } => return Ok(()),
        ast::Stmt::AlterSequenceOwnedBy { seq_name, .. } => {
            let namespace = crate::translate::sequence::sequence_namespace(seq_name, resolver)
                .ok()
                .flatten();
            if may_act_as_owner(resolver, connection, namespace, seq_name.name.as_str()) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Alter,
                Object::Sequence(seq_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::CreateType { type_name, .. } => {
            return check_create_type_in_schema(resolver, type_name)
        }
        ast::Stmt::CreateDomain { domain_name, .. } => {
            return check_create_type_in_schema(resolver, domain_name)
        }
        // The dialect decides who may grant or revoke on each relation, from
        // the privileges it stores, and who may grant or revoke role
        // membership, after it looks up the roles so that a role that does
        // not exist is reported as such.
        ast::Stmt::Grant(_) => return Ok(()),
        // PostgreSQL lets the table's owner index it when it also has CREATE
        // on the index's schema, as for CREATE TABLE.
        ast::Stmt::CreateIndex {
            idx_name, tbl_name, ..
        } => {
            // The table is the one of the index's schema, which is how
            // translate_create_index resolves it.
            let mut qualified = ast::QualifiedName::single(tbl_name.clone());
            qualified.namespace.clone_from(&idx_name.namespace);
            if may_act_as_owner_of_table(resolver, connection, &qualified) {
                return check_create_in_schema(resolver, idx_name);
            } else {
                PermissionDenied::owner(Action::Alter, Object::Table(tbl_name.as_str().to_string()))
            }
        }
        ast::Stmt::CreateTrigger { tbl_name, .. } => PermissionDenied::privilege(
            Action::CreateTrigger,
            Object::Table(tbl_name.name.as_str().to_string()),
        ),
        ast::Stmt::AlterTable(alter) => {
            let owner = may_act_as_owner_of_table(resolver, connection, &alter.name);
            let owner_denial = || {
                PermissionDenied::owner(
                    Action::Alter,
                    Object::Table(alter.name.name.as_str().to_string()),
                )
            };
            match &alter.body {
                // The owner may give its relation to a role it may set
                // itself, such as a role it is a member of, as in
                // PostgreSQL. Anyone else must be the owner.
                ast::AlterTableBody::OwnerTo { role, .. } if owner => {
                    match settable_role(resolver, connection, role) {
                        // As in PostgreSQL, a new owner also needs CREATE on
                        // the relation's schema. Giving the relation to the
                        // role that owns it changes nothing.
                        Some(new_owner)
                            if table_owner(resolver, &alter.name) == Some(new_owner) =>
                        {
                            return Ok(())
                        }
                        Some(new_owner) => {
                            return check_role_may_create_in_schema(
                                resolver,
                                new_owner,
                                &alter.name,
                            )
                        }
                        None => PermissionDenied::privilege(
                            Action::SetRole,
                            Object::Role(role_spec_name(role)),
                        ),
                    }
                }
                ast::AlterTableBody::OwnerTo { .. } => owner_denial(),
                // Renaming also needs CREATE on the schema, as in
                // PostgreSQL.
                ast::AlterTableBody::RenameTo(_) if owner => {
                    return check_create_in_schema(resolver, &alter.name)
                }
                // The owner may run every other ALTER on its relation.
                _ if owner => return Ok(()),
                _ => owner_denial(),
            }
        }
        // Only the table's owner may create or drop its policies, as in
        // PostgreSQL.
        ast::Stmt::CreatePolicy(policy) => {
            if may_act_as_owner_of_table(resolver, connection, &policy.tbl_name) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Alter,
                Object::Table(policy.tbl_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::DropPolicy { tbl_name, .. } => {
            if may_act_as_owner_of_table(resolver, connection, tbl_name) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Alter,
                Object::Table(tbl_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::DropTable { tbl_name, .. } => {
            if may_act_as_owner_of_table(resolver, connection, tbl_name) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Drop,
                Object::Table(tbl_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::DropIndex { idx_name, .. } => {
            let namespace = resolver.find_existing_index(idx_name).ok().flatten();
            if may_act_as_owner(resolver, connection, namespace, idx_name.name.as_str()) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Drop,
                Object::Index(idx_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::DropView { view_name, .. } => {
            if may_act_as_owner_of_table(resolver, connection, view_name) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Drop,
                Object::View(view_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::DropTrigger { trigger_name, .. } => PermissionDenied::owner(
            Action::Drop,
            Object::Trigger(trigger_name.name.as_str().to_string()),
        ),
        ast::Stmt::AlterType { type_name, .. } => {
            PermissionDenied::owner(Action::Alter, Object::Type(type_name.to_string()))
        }
        ast::Stmt::DropType { type_name, .. } => {
            PermissionDenied::owner(Action::Drop, Object::Type(type_name.to_string()))
        }
        ast::Stmt::DropDomain { domain_name, .. } => {
            PermissionDenied::owner(Action::Drop, Object::Type(domain_name.to_string()))
        }
        ast::Stmt::DropSequence { seq_name, .. } => {
            let namespace = crate::translate::sequence::sequence_namespace(seq_name, resolver)
                .ok()
                .flatten();
            if may_act_as_owner(resolver, connection, namespace, seq_name.name.as_str()) {
                return Ok(());
            }
            PermissionDenied::owner(
                Action::Drop,
                Object::Sequence(seq_name.name.as_str().to_string()),
            )
        }
        ast::Stmt::CreateSchema { .. } => database_denial(Action::Create),
        ast::Stmt::DropSchema { name } => {
            PermissionDenied::owner(Action::Drop, Object::Schema(name.as_str().to_string()))
        }
        ast::Stmt::CreateRole { role_name, .. } => {
            PermissionDenied::privilege(Action::Create, Object::Role(role_name.clone()))
        }
        // As in PostgreSQL, a role that may not drop roles is told so before
        // the roles are looked up.
        ast::Stmt::DropRole { roles, .. } => {
            let name = match roles.first() {
                Some(ast::Grantee::Role(role)) => role_spec_name(role),
                Some(ast::Grantee::Public) | None => "public".to_string(),
            };
            PermissionDenied::privilege(Action::Drop, Object::Role(name))
        }
        ast::Stmt::Pragma {
            name,
            body: Some(_),
        } => PermissionDenied::privilege(
            Action::Write,
            Object::Setting(name.name.as_str().to_string()),
        ),
        ast::Stmt::Pragma { name, body: None } => PermissionDenied::privilege(
            Action::Read,
            Object::Setting(name.name.as_str().to_string()),
        ),
        ast::Stmt::Analyze { .. } => database_denial(Action::Analyze),
        ast::Stmt::Vacuum { .. } => database_denial(Action::Vacuum),
        ast::Stmt::Reindex { .. } => database_denial(Action::Reindex),
        ast::Stmt::Optimize { .. } => database_denial(Action::Optimize),
        ast::Stmt::Attach { .. } => database_denial(Action::Attach),
        ast::Stmt::Detach { .. } => database_denial(Action::Detach),
    };
    Err(permission_denied(denial))
}

/// Whether the current role may run an owner-gated statement on the table or
/// view `name` names: the role has the privileges of the owner, as the
/// owner itself does. A relation that does not
/// resolve is let through, so the statement fails in translation with its
/// usual missing-relation error, as PostgreSQL orders the checks.
fn may_act_as_owner_of_table(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    name: &ast::QualifiedName,
) -> bool {
    // find_existing_table can give the namespace that the name would be
    // looked up in even when that namespace has no such relation. An index
    // is a relation too, so its name does not pass as missing.
    let namespace = resolver
        .find_existing_table(name)
        .ok()
        .flatten()
        .filter(|namespace| {
            resolver.with_schema(namespace.database_id, |schema| {
                let name = name.name.as_str();

                CatalogContext::namespace_has_table_like_object(schema, namespace.id, name)
                    || schema.get_index_by_name(namespace.id, name).is_some()
            })
        });

    may_act_as_owner(resolver, connection, namespace, name.name.as_str())
}

/// [`may_act_as_owner_of_table`] with the relation already resolved: None
/// means it does not exist, and translation reports that.
pub(super) fn may_act_as_owner(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: Option<NamespaceRef>,
    name: &str,
) -> bool {
    let Some(namespace) = namespace else {
        return true;
    };
    relation_owner(resolver, namespace, name).is_some_and(|owner| {
        resolver.catalog.dialect.role_has_privileges_of(
            resolver.schema(),
            connection.current_role(),
            owner,
        )
    })
}

/// The role `role` names, if the current role may `SET ROLE` to it, which
/// is what giving a relation to `role` takes.
fn settable_role(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    role: &ast::RoleSpec,
) -> Option<RoleId> {
    let dialect = &resolver.catalog.dialect;
    let schema = resolver.schema();
    let target = match role {
        ast::RoleSpec::CurrentRole => Some(connection.current_role()),
        ast::RoleSpec::SessionUser => Some(connection.session_role()),
        ast::RoleSpec::Name(name) => dialect.role_by_name(schema, name),
    }?;
    dialect
        .can_set_role(schema, connection.current_role(), target)
        .then_some(target)
}

/// The role that owns the table or view `name` of the main database names.
fn table_owner(resolver: &Resolver, name: &ast::QualifiedName) -> Option<RoleId> {
    let namespace = resolver.find_existing_table(name).ok().flatten()?;
    relation_owner(resolver, namespace, name.name.as_str())
}

/// The role that owns relation `name` of `namespace`, as the dialect stores
/// it. Only relations of the main database have an owner.
fn relation_owner(resolver: &Resolver, namespace: NamespaceRef, name: &str) -> Option<RoleId> {
    if namespace.database_id != MAIN_DB_ID {
        return None;
    }
    let normalized = crate::util::normalize_ident(resolver.schema().ident_rules(), name);
    resolver.with_schema(MAIN_DB_ID, |schema| {
        resolver
            .catalog
            .dialect
            .relation_owner(schema, namespace.id, &normalized)
    })
}

/// The name a denial calls `role` by.
fn role_spec_name(role: &ast::RoleSpec) -> String {
    match role {
        ast::RoleSpec::Name(name) => name.clone(),
        ast::RoleSpec::CurrentRole => "current_user".to_string(),
        ast::RoleSpec::SessionUser => "session_user".to_string(),
    }
}

/// Fails if the statement is compiled for a role that may not change
/// `sequence` of `namespace`, as in PostgreSQL: `nextval()` needs USAGE or
/// UPDATE on it, and `setval()` needs UPDATE. Unlike a table, a sequence
/// that a view uses is checked for the role that reads the view, because
/// PostgreSQL checks a function's privileges for the role that calls it.
pub(super) fn check_sequence_change(
    resolver: &Resolver,
    namespace: NamespaceRef,
    sequence: &str,
    is_nextval: bool,
) -> Result<()> {
    if !resolver.role_is_not_superuser || namespace.database_id != MAIN_DB_ID {
        return Ok(());
    }
    let schema = resolver.schema();
    let role = resolver.row_security_role;
    let has = |privilege| {
        resolver.catalog.dialect.role_has_relation_privilege(
            schema,
            namespace.id,
            sequence,
            role,
            privilege,
        )
    };
    if has(ast::Privilege::Update) || (is_nextval && has(ast::Privilege::Usage)) {
        return Ok(());
    }
    Err(permission_denied(PermissionDenied::privilege(
        Action::Write,
        Object::Sequence(sequence.to_string()),
    )))
}

/// Fails if the current role of `connection` may not read the value of
/// `sequence` of `namespace` with `currval()`. `currval()` checks this when
/// it runs, because its argument may be a sequence name that is only known
/// then.
pub(crate) fn check_sequence_read(
    connection: &Connection,
    namespace: NamespaceRef,
    sequence: &str,
) -> Result<()> {
    if connection.may_read_sequence(namespace, sequence) {
        return Ok(());
    }
    Err(permission_denied(PermissionDenied::privilege(
        Action::Read,
        Object::Sequence(sequence.to_string()),
    )))
}

/// Records that the statement needs `privilege` on relation `name` of
/// `namespace`, a table, view, materialized view or sequence, which the
/// result of `object` names in a denial. The statement checks it each time it
/// starts to run, with [check_relation_permissions], and not here, as in
/// PostgreSQL: a statement that has another error reports that error, and a
/// role without the privilege can prepare the statement. Inside a view, the
/// view's owner is the reader, as in PostgreSQL, so a view shows its readers
/// the tables that its owner can read. Relations outside the main database,
/// temp among them, have no privileges, and everyone uses them.
///
/// Returns the record of the relation, to which the statement adds the
/// columns that it uses. A role that has the privilege only on some columns
/// needs it on each of these. Returns None when the statement needs no
/// privilege.
pub(super) fn require_privilege(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
    object: impl FnOnce() -> Object,
) -> Option<RecordedPermissions> {
    let is_target = false;
    require(resolver, namespace, name, privilege, object, is_target)
}

/// Records the privileges that a write to table `name` of `namespace` needs,
/// as in PostgreSQL. `columns` are the columns of the table.
///
/// The statement needs `privilege` on the table, or on each of the columns at
/// `written` that it gives a value to. When it gives no column a value, as
/// `INSERT ... DEFAULT VALUES` does, the privilege on one column is enough.
/// DELETE gives no column a value and has no privilege on columns, so
/// `written` is empty for it. A [ROWID_SENTINEL] in `written` is the rowid of
/// a table that has no column for it. No column covers that value, so the
/// statement needs the privilege on the table. `written` runs only when the
/// statement records privileges: a statement compiled for a superuser does
/// not.
///
/// The statement needs SELECT too when it reads the table's columns: on the
/// table, or on each column of `read`.
pub(super) fn require_write_privileges(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    columns: &[Column],
    privilege: ast::Privilege,
    written: impl FnOnce() -> Vec<usize>,
    read: &ColumnsRead,
) {
    let Some(target) = require_privilege_on_target(resolver, namespace, name, privilege) else {
        return;
    };
    let column_use = match privilege {
        ast::Privilege::Insert => Some(ColumnUse::Insert),
        ast::Privilege::Update => Some(ColumnUse::Update),
        _ => None,
    };
    if let Some(column_use) = column_use {
        for column in written() {
            let name = match column {
                ROWID_SENTINEL => None,
                column => Some(columns[column].name.as_str()),
            };
            target.use_column(column_use, name);
        }
    }
    select_columns(&target, columns, read);
}

/// Binds the DEFAULT, CHECK, generated column and index expressions of `table` again, with the
/// SQL function bodies bound as the statement's role, and refuses the write when one does not
/// bind. Example: `DEFAULT f()`, where the body of f calls `app.g()` and the role has no USAGE
/// on `app`.
// FIXME(pg-fmgr-sql): workaround. The schema binds these expressions once, with no role
// (Schema::bind_schema_expressions), and the statement runs that form. PostgreSQL binds an
// SQL function body at each call, as the caller. Binding per statement replaces this.
pub(super) fn bind_stored_expressions_as_caller(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &Table,
) -> Result<()> {
    // SQLite has no function with an SQL body, and a superuser binds as the schema did.
    if !resolver.catalog.dialect.binds_names_at_create()
        || resolver.catalog.usage_role().statement_role().is_none()
    {
        return Ok(());
    }
    let Some(btree) = table.btree() else {
        return Ok(());
    };
    let bind = |expr: &ast::Expr, kind: SelfReference| {
        bind_stored_self_reference(&mut expr.clone(), table, namespace, kind, resolver)
    };
    let indexes: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, btree.name.as_str())
            .filter(|index| index.has_expressions())
            .cloned()
            .collect()
    });
    // PostgreSQL stores the objects that the expression itself names, so only the function
    // bodies need USAGE.
    resolver
        .catalog
        .without_usage_checks(|| -> Result<()> {
            for check in &btree.check_constraints {
                bind(&check.expr, SelfReference::Check)?;
            }
            for (position, column) in btree.columns().iter().enumerate() {
                if let Some(default) = column.default.as_deref() {
                    let bind = DefaultBind::Stored;
                    bind_column_default(&mut default.clone(), bind, column, resolver)?;
                }
                if let GeneratedType::Virtual { expr, .. } | GeneratedType::Stored { expr, .. } =
                    column.generated_type()
                {
                    let mut expr = (**expr).clone();
                    bind_stored_generated_column(&mut expr, table, position, namespace, resolver)?;
                }
            }
            for index in &indexes {
                if let Some(where_clause) = index.where_clause.as_deref() {
                    bind(where_clause, SelfReference::PartialIndexWhere)?;
                }
                for key in index
                    .columns
                    .iter()
                    .filter_map(|column| column.expression())
                {
                    bind(key, SelfReference::IndexExpression)?;
                }
            }
            Ok(())
        })
        .map_err(|cause| {
            LimboError::NotSupported(format!(
                "a write by a role that cannot bind an SQL function body of the table's DEFAULT, \
                 CHECK, generated column or index expressions is not supported: {cause}"
            ))
        })
}

/// Records that the statement reads the values at `read` of table `name` of
/// `namespace`, the table that it writes, whose columns are `columns`. The
/// statement needs SELECT for them: on the table, or on each column of
/// `read`. It needs nothing when `read` has no value.
pub(super) fn require_select_on_target(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    columns: &[Column],
    read: &ColumnsRead,
) {
    if !read.any() {
        return;
    }
    let Some(target) =
        require_privilege_on_target(resolver, namespace, name, ast::Privilege::Select)
    else {
        return;
    };
    select_columns(&target, columns, read);
}

/// Records that the statement reads the values at `read` of the relation of
/// `record`, whose columns are `columns`. A statement that reads a value
/// needs SELECT.
fn select_columns(record: &RecordedPermissions, columns: &[Column], read: &ColumnsRead) {
    for column in read.columns.iter() {
        record.use_column(ColumnUse::Select, Some(columns[column].name.as_str()));
    }
    if read.whole_table {
        record.use_column(ColumnUse::Select, None);
    }
}

/// Records a privilege that the statement needs on table `name` of
/// `namespace`, the table that it writes. See [require_privilege]. As in
/// PostgreSQL, the statement checks this table before the relations that it
/// reads.
fn require_privilege_on_target(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
) -> Option<RecordedPermissions> {
    let is_target = true;
    let object = || Object::Table(name.to_string());
    require(resolver, namespace, name, privilege, object, is_target)
}

/// Records the privilege of [require_privilege] or of
/// [require_privilege_on_target]. A statement that is compiled for a superuser
/// needs no privilege, and a relation outside the main database has none.
fn require(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
    object: impl FnOnce() -> Object,
    is_target: bool,
) -> Option<RecordedPermissions> {
    if !resolver.role_is_not_superuser || namespace.database_id != MAIN_DB_ID {
        return None;
    }
    Some(resolver.required_permissions.require(
        namespace.id,
        name,
        object,
        view_owner(resolver),
        privilege,
        is_target,
    ))
}

/// Fails if the role that runs a statement does not have every privilege
/// that the statement needs on `relation`. A statement runs this for each of
/// its relations each time it starts, after its transaction starts, so the
/// check reads the roles and the privileges that the statement itself sees.
///
/// This is `ExecCheckOneRelPerms` of PostgreSQL: the role is the owner of the
/// view that reads the relation, or else the current role, and it needs all
/// the privileges. A role without SELECT, INSERT or UPDATE on the relation
/// has the privilege for this statement when it has it on each column that
/// the statement reads, inserts or updates.
pub(crate) fn check_relation_permissions(
    connection: &Connection,
    relation: &RelationPermissions,
) -> Result<()> {
    let role = relation
        .check_as_user
        .unwrap_or_else(|| connection.current_role());
    let dialect = connection.dialect();
    let missing = connection.with_schema(MAIN_DB_ID, |schema| {
        if dialect.role_is_superuser(schema, role) {
            return None;
        }
        relation.required.iter().copied().find(|privilege| {
            let on_relation = dialect.role_has_relation_privilege(
                schema,
                relation.namespace,
                &relation.name,
                role,
                *privilege,
            );
            if on_relation {
                return false;
            }
            // The other privileges have no form for columns.
            let columns = match privilege {
                ast::Privilege::Select => &relation.selected_columns,
                ast::Privilege::Insert => &relation.inserted_columns,
                ast::Privilege::Update => &relation.updated_columns,
                _ => return true,
            };
            !has_privilege_on_columns(
                dialect.as_ref(),
                schema,
                relation,
                role,
                *privilege,
                columns,
            )
        })
    });
    match missing {
        None => Ok(()),
        Some(privilege) => Err(privilege_denied(privilege, relation.object.clone())),
    }
}

/// Whether `role` has `privilege` on each of `columns`, the columns of
/// `relation` that a statement uses in the way that needs `privilege`. The
/// privilege on the relation as a whole does not count here.
///
/// When the statement uses no column, the privilege on one column is enough,
/// as in PostgreSQL: `SELECT count(*) FROM t` needs SELECT on one column of
/// `t`, and `INSERT INTO t DEFAULT VALUES` needs INSERT on one column.
fn has_privilege_on_columns(
    dialect: &dyn crate::Dialect,
    schema: &Schema,
    relation: &RelationPermissions,
    role: RoleId,
    privilege: ast::Privilege,
    columns: &ColumnSet,
) -> bool {
    if columns.has_other_values() {
        return false;
    }
    if columns.names().is_empty() {
        return dialect.role_has_any_column_privilege(
            schema,
            relation.namespace,
            &relation.name,
            role,
            privilege,
        );
    }
    has_privilege_on_each_column(
        dialect,
        schema,
        relation.namespace,
        &relation.name,
        role,
        privilege,
        columns.names().iter().map(String::as_str),
    )
}

/// Fails if the statement is compiled for a role that does not have
/// `privilege` on relation `name` of `namespace`, which the result of
/// `object` names in the error. This is for a statement that changes the
/// schema, which PostgreSQL also checks where it uses the relation. A
/// statement that reads or writes rows uses [require_privilege].
pub(super) fn check_privilege(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
    object: impl FnOnce() -> Object,
) -> Result<()> {
    if has_privilege(resolver, connection, namespace, name, privilege) {
        return Ok(());
    }
    Err(privilege_denied(privilege, object()))
}

/// Fails if the statement is compiled for a role that has `privilege`
/// neither on table `name` of `namespace` nor on each of its columns
/// `columns`. This is for a statement that changes the schema, which
/// PostgreSQL also checks where it uses the table: a foreign key needs
/// REFERENCES on the columns that it refers to. A statement that reads or
/// writes rows uses [require_privilege].
pub(super) fn check_privilege_on_columns(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
    columns: &[&str],
) -> Result<()> {
    if has_privilege(resolver, connection, namespace, name, privilege) {
        return Ok(());
    }
    // A statement that names no column needs the privilege on the table.
    let has_privilege = !columns.is_empty()
        && has_privilege_on_each_column(
            resolver.catalog.dialect.as_ref(),
            resolver.schema(),
            namespace.id,
            name,
            table_reader(resolver, connection.current_role()),
            privilege,
            columns.iter().copied(),
        );
    if has_privilege {
        return Ok(());
    }
    Err(privilege_denied(privilege, Object::Table(name.to_string())))
}

/// Whether `role` has `privilege` on each of `columns` of relation `name` of
/// `namespace`. The privilege on the relation as a whole does not count
/// here.
fn has_privilege_on_each_column<'a>(
    dialect: &dyn crate::Dialect,
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
    role: RoleId,
    privilege: ast::Privilege,
    columns: impl IntoIterator<Item = &'a str>,
) -> bool {
    columns.into_iter().all(|column| {
        dialect.role_has_column_privilege(schema, namespace, name, column, role, privilege)
    })
}

/// Makes the constraint errors of a statement that writes table `name` of
/// `namespace` leave out the values of the row or key that broke the
/// constraint, when the statement is compiled for a role without SELECT on
/// the table. As in PostgreSQL, only a role that may read the table sees
/// them; otherwise a role that may only write the table could read it from
/// the writes that fail.
pub(super) fn hide_constraint_values_from_role_without_select(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
) {
    if !has_privilege(
        resolver,
        connection,
        namespace,
        name,
        ast::Privilege::Select,
    ) {
        program.flags.set_hides_constraint_values(true);
    }
}

/// Whether the role that the statement is compiled for has `privilege` on
/// relation `name` of `namespace` now, while the statement is compiled. The
/// role is the one that [require_privilege] records the privilege for.
fn has_privilege(
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
    privilege: ast::Privilege,
) -> bool {
    if !resolver.role_is_not_superuser || namespace.database_id != MAIN_DB_ID {
        return true;
    }
    let schema = resolver.schema();
    let dialect = &resolver.catalog.dialect;
    let role = table_reader(resolver, connection.current_role());
    dialect.role_is_superuser(schema, role)
        || dialect.role_has_relation_privilege(schema, namespace.id, name, role, privilege)
}

/// The error for a role that lacks `privilege` on `object`.
fn privilege_denied(privilege: ast::Privilege, object: Object) -> LimboError {
    let action = match privilege {
        ast::Privilege::Select => Action::Read,
        _ => Action::Write,
    };
    permission_denied(PermissionDenied::privilege(action, object))
}

/// The values of one table that expressions of a statement read.
#[derive(Debug, Default)]
pub(crate) struct ColumnsRead {
    /// The columns that the expressions name.
    columns: ColumnUsedMask,
    /// Whether the expressions read a value that no privilege on a column
    /// covers: the rowid, or columns that are not known.
    whole_table: bool,
}

impl ColumnsRead {
    /// Whether the expressions read any value of the table.
    pub(crate) fn any(&self) -> bool {
        self.whole_table || !self.columns.is_empty()
    }

    /// Makes these values include the values of `other`.
    pub(crate) fn add(&mut self, other: &ColumnsRead) -> Result<()> {
        self.columns.union_with(&other.columns)?;
        self.whole_table |= other.whole_table;
        Ok(())
    }

    /// Makes these values include the column at `column`.
    pub(super) fn add_column(&mut self, column: usize) -> Result<()> {
        self.columns.set(column)?;
        Ok(())
    }

    /// Makes these values include a value that no privilege on a column
    /// covers.
    pub(super) fn add_whole_table(&mut self) {
        self.whole_table = true;
    }
}

/// The values of table `table` that `exprs` read, directly or from one of the
/// bound `subqueries` that they refer to.
pub(super) fn columns_read_of<'a>(
    table: ast::TableInternalId,
    exprs: impl IntoIterator<Item = &'a ast::Expr>,
    subqueries: &[NonFromClauseSubquery],
) -> Result<ColumnsRead> {
    let mut read = ColumnsRead::default();
    for expr in exprs {
        walk_expr(expr, &mut |expr| {
            match expr {
                ast::Expr::Column {
                    database: _database,
                    table: read_table,
                    column,
                    is_rowid_alias: _is_rowid_alias,
                } if *read_table == table => read.columns.set(*column)?,
                ast::Expr::RowId {
                    database: _database,
                    table: read_table,
                } if *read_table == table => read.whole_table = true,
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs: _lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } => add_columns_read_by_subquery(&mut read, table, *subquery_id, subqueries)?,
                ast::Expr::Subquery(_) | ast::Expr::InSelect { .. } | ast::Expr::Exists(_) => {
                    return Err(LimboError::InternalError(
                        "subquery is not bound before its privileges are checked".to_string(),
                    ));
                }
                _ => {}
            };
            Ok(WalkControl::Continue)
        })?;
    }
    Ok(read)
}

fn add_columns_read_by_subquery(
    read: &mut ColumnsRead,
    table: ast::TableInternalId,
    subquery_id: ast::TableInternalId,
    subqueries: &[NonFromClauseSubquery],
) -> Result<()> {
    let Some(subquery) = subqueries.iter().find(|s| s.internal_id == subquery_id) else {
        return Err(LimboError::InternalError(format!(
            "subquery {subquery_id} not found"
        )));
    };
    match &subquery.state {
        SubqueryState::Unevaluated { plan: Some(plan) } => {
            // Planning has not yet propagated a nested read to its parent.
            super::expr::for_each_outer_read(plan, &mut |outer_ref| {
                if outer_ref.internal_id == table {
                    read.columns.union_with(&outer_ref.col_used_mask)?;
                    read.whole_table |= outer_ref.rowid_referenced;
                }
                Ok(())
            })?;
        }
        // The plan that knew the columns is gone.
        SubqueryState::Evaluated { outer_ref_ids, .. } => {
            read.whole_table |= outer_ref_ids.contains(&table);
        }
        SubqueryState::Unevaluated { plan: None } => {
            return Err(LimboError::InternalError(format!(
                "subquery {subquery_id} has no plan"
            )));
        }
    }
    Ok(())
}

/// The role that reads the tables of a statement compiled for `role`. Inside
/// a view of the main database it is the view's owner, as in PostgreSQL, so
/// a view shows its readers what its owner may see: the tables its owner may
/// read, and their rows that row-level security shows its owner. A view
/// without a known owner is read as `role`.
pub(super) fn table_reader(resolver: &Resolver, role: RoleId) -> RoleId {
    view_owner(resolver).unwrap_or(role)
}

/// The owner of the view of the main database whose query is being compiled,
/// when the dialect knows it.
fn view_owner(resolver: &Resolver) -> Option<RoleId> {
    match resolver.catalog.enclosing_view() {
        Some((view_namespace, view_name)) if view_namespace.database_id == MAIN_DB_ID => resolver
            .catalog
            .dialect
            .relation_owner(resolver.schema(), view_namespace.id, &view_name),
        _ => None,
    }
}

/// Fails if the statement is compiled for a role that is not a superuser,
/// which may not read a table-valued PRAGMA function. The function runs
/// `pragma_name` as a statement of the engine's own, which is not checked, so
/// the PRAGMA is checked here as if it was run directly.
pub(super) fn check_pragma_function(resolver: &Resolver, pragma_name: &str) -> Result<()> {
    if !resolver.role_is_not_superuser {
        return Ok(());
    }
    Err(permission_denied(PermissionDenied::privilege(
        Action::Read,
        Object::Setting(pragma_name.to_string()),
    )))
}

/// Fails if the statement is compiled for a role that is not a superuser
/// and lacks CREATE on the schema that an object named `name` goes in. A
/// name whose schema does not resolve passes, so that translation reports
/// the missing schema.
pub(super) fn check_create_in_schema(resolver: &Resolver, name: &ast::QualifiedName) -> Result<()> {
    if !resolver.role_is_not_superuser {
        return Ok(());
    }
    check_role_may_create_in_schema(resolver, resolver.row_security_role, name)
}

/// Fails unless `role` has CREATE on the schema that an object named `name`
/// goes in. A superuser has it on every schema.
fn check_role_may_create_in_schema(
    resolver: &Resolver,
    role: RoleId,
    name: &ast::QualifiedName,
) -> Result<()> {
    let Ok(namespace) = resolver.resolve_namespace_for_create(name) else {
        return Ok(());
    };
    check_role_may_create_in(resolver, role, namespace)
}

/// [`check_create_in_schema`] for a type or a domain, whose name is the key
/// of the type, with its namespace. A role with CREATE on the schema is
/// still refused: a type keeps no owner, so only a superuser could alter or
/// drop it, and PostgreSQL lets its owner do that.
fn check_create_type_in_schema(resolver: &Resolver, type_name: &str) -> Result<()> {
    if !resolver.role_is_not_superuser {
        return Ok(());
    }
    let namespace = match TypeKey::parse(type_name).namespace() {
        Some(id) => NamespaceRef {
            database_id: MAIN_DB_ID,
            id,
        },
        None => NamespaceRef::root_of(MAIN_DB_ID),
    };
    check_role_may_create_in(resolver, resolver.row_security_role, namespace)?;
    Err(LimboError::NotSupported(
        "creating a type or a domain as a role that is not a superuser is not supported"
            .to_string(),
    ))
}

/// Fails unless `role` has CREATE on `namespace`, from the privileges that
/// the dialect stores. A namespace that the dialect keeps no privileges for,
/// the root namespace or one of another database, needs a superuser.
fn check_role_may_create_in(
    resolver: &Resolver,
    role: RoleId,
    namespace: NamespaceRef,
) -> Result<()> {
    let dialect = &resolver.catalog.dialect;
    if dialect.role_is_superuser(resolver.schema(), role) {
        return Ok(());
    }
    let has_privileges = namespace.database_id == MAIN_DB_ID && !namespace.id.is_root();
    if has_privileges
        && dialect.role_has_namespace_privilege(
            resolver.schema(),
            namespace.id,
            role,
            ast::Privilege::Create,
        )
    {
        return Ok(());
    }
    let schema = match has_privileges {
        true => resolver
            .name_of_namespace(namespace)
            .expect("a namespace of the main database has a name"),
        false => MAIN_SCHEMA_NAME.to_string(),
    };
    Err(permission_denied(PermissionDenied::privilege(
        Action::Create,
        Object::Schema(schema),
    )))
}

fn database_denial(action: Action) -> PermissionDenied {
    PermissionDenied::privilege(action, Object::Database(MAIN_SCHEMA_NAME.to_string()))
}

fn permission_denied(denial: PermissionDenied) -> LimboError {
    LimboError::PermissionDenied(Box::new(denial))
}

/// `GRANT` and `REVOKE`. Of privileges on relations, the dialect changes
/// the privileges it stores with each relation, through its relation hooks,
/// as it stores ownership. Of roles, the dialect stores the membership,
/// through the same hook as its other catalog changes.
pub(super) fn translate_grant(
    grant: &ast::Grant,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let (privileges, on_sequences, relations) = match &grant.objects {
        ast::GrantObjects::Relations {
            privileges,
            on_sequences,
            relations,
        } => (privileges, on_sequences, relations),
        ast::GrantObjects::Schemas {
            privileges,
            schemas,
        } => {
            let mut namespaces = Vec::with_capacity(schemas.len());
            for schema in schemas {
                let name =
                    crate::util::normalize_ident(resolver.schema().ident_rules(), schema.as_str());
                let namespace = resolver
                    .namespace_named(&name)
                    .filter(|namespace| {
                        namespace.database_id == MAIN_DB_ID && !namespace.id.is_root()
                    })
                    .ok_or_else(|| LimboError::ParseError(format!("no such schema: {name}")))?;
                namespaces.push(namespace.id);
            }
            let statement = AccessStatement::GrantSchemas {
                revoke: grant.revoke,
                schemas: &namespaces,
                privileges,
                grantees: &grant.grantees,
            };
            return translate_access_statement(&statement, resolver, program, connection);
        }
        ast::GrantObjects::Roles(roles) => {
            let statement = AccessStatement::GrantRole {
                revoke: grant.revoke,
                roles,
                grantees: &grant.grantees,
            };
            return translate_access_statement(&statement, resolver, program, connection);
        }
    };
    let mut main_database_relations = Vec::with_capacity(relations.len());
    for qualified_name in relations {
        let normalized_name = crate::util::normalize_ident(
            resolver.schema().ident_rules(),
            qualified_name.name.as_str(),
        );
        // A schema that does not exist is reported as such, not as a
        // missing relation.
        if qualified_name.namespace.is_some() {
            resolver.resolve_namespace(qualified_name)?;
        }
        let Some((namespace, kind)) =
            crate::translate::alter::owned_relation(resolver, qualified_name, &normalized_name)
        else {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::MissingRelation {
                    name: &crate::util::table_name_for_error(qualified_name),
                },
            ));
        };
        if kind == ast::RelationKind::Index {
            // FIXME(pg-engine-errors): PostgreSQL's message text is in core. A typed `Refusal`
            // would let the dialect write it.
            bail_parse_error!("\"{normalized_name}\" is an index");
        }
        if *on_sequences && kind != ast::RelationKind::Sequence {
            // FIXME(pg-engine-errors): PostgreSQL's message text is in core. A typed `Refusal`
            // would let the dialect write it.
            bail_parse_error!("\"{normalized_name}\" is not a sequence");
        }
        // Only the main database has dialect schema state to store the
        // privileges in; a temp table has none, and nothing to store.
        if namespace.database_id != MAIN_DB_ID {
            continue;
        }
        main_database_relations.push(RelationName {
            namespace: namespace.id,
            name: normalized_name,
        });
    }
    let privileges: Vec<GrantedPrivilege> = privileges
        .iter()
        .map(|privilege| GrantedPrivilege {
            privilege: privilege.privilege,
            columns: privilege
                .columns
                .iter()
                .map(|column| {
                    crate::util::normalize_ident(resolver.schema().ident_rules(), column.as_str())
                })
                .collect(),
        })
        .collect();
    let statement = AccessStatement::Grant {
        revoke: grant.revoke,
        relations: &main_database_relations,
        privileges: &privileges,
        grantees: &grant.grantees,
    };
    translate_access_statement(&statement, resolver, program, connection)
}

/// `CREATE ROLE`: the dialect stores the role, through the same hook as its
/// other catalog changes.
pub(super) fn translate_create_role(
    role_name: String,
    options: ast::RoleOptions,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let statement = AccessStatement::CreateRole {
        name: &role_name,
        options: &options,
    };
    translate_access_statement(&statement, resolver, program, connection)
}

/// `DROP ROLE`: the dialect deletes the roles, through the same hook as its
/// other catalog changes.
pub(super) fn translate_drop_role(
    if_exists: bool,
    roles: Vec<ast::Grantee>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let statement = AccessStatement::DropRole {
        if_exists,
        roles: &roles,
    };
    translate_access_statement(&statement, resolver, program, connection)
}
