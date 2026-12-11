//! The privileges on schemas, which `pg_namespace.nspacl` shows: USAGE,
//! which a role needs to look up an object of a schema, and CREATE, which it
//! needs to create one there.
//!
//! The stored rows of `pg_namespace` keep the list in the text form that
//! `nspacl` shows, with role names, because the catalog shows the stored
//! rows as they are. Roles cannot be renamed, and a role that a list names
//! cannot be dropped, so a name always names the same role. `nspacl` is
//! NULL while a schema has the default privileges: its owner has USAGE and
//! CREATE, and no other role has any.
//!
//! The built-in rows of `pg_namespace` have the privileges that `initdb`
//! gives: PUBLIC has USAGE on `public`, `pg_catalog` and
//! `information_schema`. `public` is owned by `pg_database_owner`, whose
//! member is the owner of the database, the bootstrap superuser. The first
//! GRANT or REVOKE on `public` replaces its built-in row with a stored row.
//!
//! The frontend's schema state keeps the list of each stored row, so that a
//! statement checks the privileges when it is prepared.

use std::collections::HashMap;
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::security::roles::RoleId;
use turso_core::{
    ast, CmdContext, Connection, Insn, LimboError, Numeric, ProgramBuilder, Value, MAIN_DB_ID,
};
use turso_pg_catalog::{CatalogTable, PgNamespace};

use super::{namespace_oid, open_writer, NAME_COLUMN, OWNER_COLUMN};
use crate::acl::{Acl, Privileges};
use crate::catalog::{role_id_from_oid, role_name_by_oid, role_oid_by_name};
use crate::catalog::{PG_DATABASE_OWNER_OID, SUPERUSER_OID};
use crate::catalog_table::catalog;
use crate::catalog_writer::Duplicates;
use crate::roles::{schema_roles, RoleCatalog};
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const ACL_COLUMN: usize = 3;

/// The owner and the privileges of each schema that has a stored row in
/// `pg_namespace`.
#[derive(Debug, Clone, Default)]
pub(crate) struct NamespaceAcls {
    stored: HashMap<NamespaceId, StoredNamespace>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredNamespace {
    /// The oid of the role that owns the schema.
    owner: i64,
    /// `nspacl`, None for the default privileges.
    acl: Option<Acl>,
}

/// The query that reads the owner and the privileges of each stored row of
/// `pg_namespace`, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgNamespace::NAME)
        .then(|| format!("SELECT oid, nspowner, nspacl FROM {}", PgNamespace::NAME))
}

impl NamespaceAcls {
    /// The schemas of the rows of [`schema_state_query`]. `roles` names the
    /// roles of the lists.
    pub(crate) fn new(rows: &[Vec<Value>], roles: &RoleCatalog) -> turso_core::Result<Self> {
        let corrupt = |row: &[Value]| {
            LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgNamespace::NAME))
        };
        let mut stored = HashMap::new();
        for row in rows {
            let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(owner)), acl] =
                row.as_slice()
            else {
                return Err(corrupt(row));
            };
            let owner = *owner;
            let id = u32::try_from(*oid).map_err(|_| corrupt(row))?;
            let acl = match acl {
                Value::Null => None,
                Value::Text(text) => Some(
                    Acl::parse_display(text.as_str(), &|name| role_oid_by_name(roles, name))
                        .ok_or_else(|| corrupt(row))?,
                ),
                _ => return Err(corrupt(row)),
            };
            stored.insert(NamespaceId::new(id), StoredNamespace { owner, acl });
        }
        Ok(Self { stored })
    }
}

/// Fails with `permission denied for schema` when the current role of
/// `conn` lacks USAGE on schema `name`, as PostgreSQL's
/// LookupExplicitNamespace does for a name that a statement qualifies with
/// the schema. A name that is not a schema of the main database passes: the
/// caller reports it.
pub(crate) fn check_schema_usage(conn: &Connection, name: &str) -> turso_core::Result<()> {
    check_schema_privilege(conn, name, ast::Privilege::Usage)
}

/// Fails with `permission denied for schema` when the current role of
/// `conn` lacks `privilege`, USAGE or CREATE, on schema `name`. A name that
/// is not a schema of the main database passes: the caller reports it.
pub(crate) fn check_schema_privilege(
    conn: &Connection,
    name: &str,
    privilege: ast::Privilege,
) -> turso_core::Result<()> {
    if has_schema_privilege(conn, name, privilege) {
        return Ok(());
    }
    Err(schema_permission_denied(name, privilege))
}

/// PostgreSQL's `permission denied for schema` error for a role that lacks
/// `privilege`, USAGE or CREATE, on schema `name`.
pub(crate) fn schema_permission_denied(name: &str, privilege: ast::Privilege) -> LimboError {
    let action = match privilege {
        ast::Privilege::Create => Action::Create,
        _ => Action::Read,
    };
    LimboError::PermissionDenied(Box::new(PermissionDenied::privilege(
        action,
        Object::Schema(name.to_string()),
    )))
}

/// Whether the current role of `conn` can look up the objects of schema
/// `name`. A schema without a row of its own in the main database, such as
/// pg_catalog, has the USAGE that PUBLIC has on it, which no statement can
/// revoke.
pub(crate) fn has_schema_usage(conn: &Connection, name: &str) -> bool {
    has_schema_privilege(conn, name, ast::Privilege::Usage)
}

/// Whether the current role of `conn` has `privilege` on schema `name`. A
/// name that is not a schema of the main database has every privilege here:
/// the caller decides about it.
fn has_schema_privilege(conn: &Connection, name: &str, privilege: ast::Privilege) -> bool {
    let Some(qualifier) = conn.qualifier(name) else {
        return true;
    };
    if qualifier.is_database() || qualifier.database_id() != MAIN_DB_ID {
        return true;
    }
    let role = conn.current_role();
    conn.with_schema(MAIN_DB_ID, |schema| {
        role_has_namespace_privilege(schema, qualifier.target.id, role, privilege)
    })
}

/// Whether `role` has `privilege`, USAGE or CREATE, on `namespace`, as
/// PostgreSQL's `object_aclcheck` decides: a superuser has every privilege,
/// and any other role has those that the list gives it, PUBLIC, or a role
/// whose privileges it inherits. The owner has no privilege that the list
/// does not give it.
pub(crate) fn role_has_namespace_privilege(
    schema: &Schema,
    namespace: NamespaceId,
    role: RoleId,
    privilege: ast::Privilege,
) -> bool {
    let roles = schema_roles(schema);
    if roles.is_superuser(role) {
        return true;
    }
    let wanted = Privileges::named_of(Privileges::SCHEMA, &[privilege]);
    let (_, acl) = owner_and_acl(schema, namespace);
    !wanted.is_empty() && acl.grants(&acl_roles_of(roles, role), wanted)
}

/// Emits `GRANT privileges ON SCHEMA schemas TO grantees`, or the REVOKE.
/// As for a relation, only a role with the privileges of the owner grants,
/// and it grants as the owner. As in PostgreSQL, any other role is refused
/// when the list gives it nothing on the schema, and changes nothing
/// otherwise, for want of a grant option.
pub(crate) fn emit_grant_schemas(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    revoke: bool,
    schemas: &[NamespaceId],
    privileges: &[ast::Privilege],
    grantees: &[i64],
) -> turso_core::Result<()> {
    let schema = ctx.schema;
    let roles = schema_roles(schema);
    let current = ctx.connection.current_role();
    let named = Privileges::named_of(Privileges::SCHEMA, privileges);
    for &namespace in schemas {
        let name = schema
            .namespace_name(namespace)
            .ok_or_else(|| LimboError::InternalError(format!("schema {namespace:?} has no name")))?
            .to_string();
        let (owner, before) = owner_and_acl(schema, namespace);
        if !has_privileges_of_owner(roles, current, owner) {
            if before.gives_anything_to(&acl_roles_of(roles, current)) {
                continue;
            }
            return Err(LimboError::PermissionDenied(Box::new(
                PermissionDenied::privilege(Action::Read, Object::Schema(name)),
            )));
        }
        let mut acl = before.clone();
        for &grantee in grantees {
            if revoke {
                acl.revoke(grantee, named, owner);
            } else {
                acl.grant(grantee, named, owner);
            }
        }
        let stored =
            schema_state(schema).and_then(|state| state.namespace_acls.stored.get(&namespace));
        if stored.is_some_and(|stored| stored.acl.as_ref() == Some(&acl)) {
            continue;
        }
        let text = acl
            .display_text(&|oid| role_name_by_oid(roles, oid).unwrap_or_else(|| oid.to_string()));
        emit_set_acl(program, ctx, namespace, &name, owner, &text)?;
        emit_catalog_apply(
            program,
            NamespaceAclSet {
                namespace,
                owner,
                acl,
            },
            vec![],
        );
    }
    Ok(())
}

/// The oid of the owner of `namespace` and its list of privileges: the
/// stored list, else the built-in one, else the default list, in which only
/// the owner has privileges.
fn owner_and_acl(schema: &Schema, namespace: NamespaceId) -> (i64, Acl) {
    let stored = schema_state(schema).and_then(|state| state.namespace_acls.stored.get(&namespace));
    let (owner, acl) = match stored {
        Some(stored) => (stored.owner, stored.acl.clone()),
        None => builtin_owner_and_acl(namespace),
    };
    let acl = acl.unwrap_or_else(|| Acl::default_for_owner(owner, Privileges::SCHEMA));
    (owner, acl)
}

/// The owner and the list of the built-in row of `namespace`. A schema
/// without a built-in row was made by CREATE SCHEMA, which gives it to the
/// bootstrap superuser.
fn builtin_owner_and_acl(namespace: NamespaceId) -> (i64, Option<Acl>) {
    let Some(row) = builtin_row(namespace) else {
        return (SUPERUSER_OID, None);
    };
    let acl = row.nspacl.map(|items| {
        let text = turso_core::text_array_literal(items.iter().copied());
        Acl::parse_display(&text, &builtin_role_oid).unwrap_or_else(|| {
            panic!(
                "the built-in row of {} has a list {text:?} that does not parse",
                row.nspname
            )
        })
    });
    (i64::from(row.nspowner), acl)
}

/// The oid of a role that a built-in list names.
fn builtin_role_oid(name: &str) -> Option<i64> {
    match name {
        "postgres" => Some(SUPERUSER_OID),
        "pg_database_owner" => Some(PG_DATABASE_OWNER_OID),
        _ => None,
    }
}

/// Whether `role` has the privileges of the role with oid `owner`.
fn has_privileges_of_owner(roles: &RoleCatalog, role: RoleId, owner: i64) -> bool {
    let owner = if owner == PG_DATABASE_OWNER_OID {
        Some(RoleId::SUPERUSER)
    } else {
        role_id_from_oid(owner)
    };
    owner.is_some_and(|owner| roles.has_privileges_of(role, owner))
}

/// The oids of the roles whose entries in a list give `role` privileges:
/// the roles it inherits from, and `pg_database_owner` when it has the
/// privileges of the owner of the database.
fn acl_roles_of(roles: &RoleCatalog, role: RoleId) -> Vec<i64> {
    let mut oids = roles.oids_of_roles_used_by(role);
    if roles.has_privileges_of(role, RoleId::SUPERUSER) {
        oids.push(PG_DATABASE_OWNER_OID);
    }
    oids
}

/// Writes `acl` into `nspacl` of the row of `namespace`. A built-in row
/// without a stored row gets one, which replaces it.
fn emit_set_acl(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    owner: i64,
    acl: &str,
) -> turso_core::Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let oid = namespace_oid(namespace);
    let has_stored_row = schema_state(ctx.schema)
        .is_some_and(|state| state.namespace_acls.stored.contains_key(&namespace));
    if builtin_row(namespace).is_some() && !has_stored_row {
        let row = writer.alloc_row(program);
        program.emit_int(oid, row.rowid);
        program.emit_insn(Insn::String8 {
            value: name.to_string(),
            dest: row.column(NAME_COLUMN),
        });
        program.emit_int(owner, row.column(OWNER_COLUMN));
        program.emit_insn(Insn::String8 {
            value: acl.to_string(),
            dest: row.column(ACL_COLUMN),
        });
        catalog::<PgNamespace>().emit_tombstone(program, ctx.schema, &[oid])?;
        writer.insert_replacing_builtin(program, &row);
        return Ok(());
    }
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for schema {name}", PgNamespace::NAME),
    );
    writer.update(
        program,
        &row,
        &[ACL_COLUMN],
        Duplicates::Refuse,
        |program| {
            program.emit_insn(Insn::String8 {
                value: acl.to_string(),
                dest: row.column(ACL_COLUMN),
            });
        },
    );
    Ok(())
}

/// The list that a GRANT or REVOKE left on a schema.
#[derive(Debug)]
struct NamespaceAclSet {
    namespace: NamespaceId,
    owner: i64,
    acl: Acl,
}

impl turso_core::CatalogApply for NamespaceAclSet {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.namespace_acls).stored.insert(
                self.namespace,
                StoredNamespace {
                    owner: self.owner,
                    acl: Some(self.acl.clone()),
                },
            );
            Ok(())
        })
    }
}

/// Whether the list of a schema names role `oid`, which then cannot be
/// dropped. Returns the names of those schemas with their oids.
pub(crate) fn schemas_naming_role(schema: &Schema, oid: i64) -> Vec<(i64, String)> {
    let Some(state) = schema_state(schema) else {
        return Vec::new();
    };
    state
        .namespace_acls
        .stored
        .iter()
        .filter(|(_, stored)| stored.acl.as_ref().is_some_and(|acl| acl.names_role(oid)))
        .filter_map(|(namespace, _)| {
            let name = schema.namespace_name(*namespace)?;
            Some((namespace_oid(*namespace), name.to_string()))
        })
        .collect()
}

/// Whether DROP SCHEMA of the built-in schema `namespace` deletes a stored
/// row that replaced its built-in row, which has a tombstone already.
pub(crate) fn replaces_builtin_row(schema: &Schema, namespace: NamespaceId) -> bool {
    builtin_row(namespace).is_some()
        && schema_state(schema)
            .is_some_and(|state| state.namespace_acls.stored.contains_key(&namespace))
}

/// Emits the instruction that forgets the privileges of `namespace`, which
/// the statement drops.
pub(crate) fn emit_forget(program: &mut ProgramBuilder, namespace: NamespaceId) {
    emit_catalog_apply(program, NamespaceAclDropped { namespace }, vec![]);
}

/// A schema that the statement dropped.
#[derive(Debug)]
struct NamespaceAclDropped {
    namespace: NamespaceId,
}

impl turso_core::CatalogApply for NamespaceAclDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.namespace_acls)
                .stored
                .remove(&self.namespace);
            Ok(())
        })
    }
}

/// The built-in row of `pg_namespace` for `namespace`.
fn builtin_row(namespace: NamespaceId) -> Option<&'static PgNamespace> {
    u32::try_from(namespace_oid(namespace))
        .ok()
        .and_then(PgNamespace::by_oid)
}
