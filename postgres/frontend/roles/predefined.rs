//! PostgreSQL's predefined roles, such as `pg_read_all_data` and
//! `pg_monitor`: the built-in rows of `pg_authid` other than the bootstrap
//! superuser and `pg_database_owner`, which tursopg has in other ways.
//!
//! A predefined role is not stored. It has the role id
//! [`RoleId::dialect_builtin`] of its negated PostgreSQL oid, so that a
//! membership, an owner or a policy can name it as it names a stored role,
//! and its oid is the same as in PostgreSQL.
//!
//! Only `pg_read_all_data` and `pg_write_all_data` give privileges in
//! tursopg, see [`gives_privileges`]. GRANT refuses to make a role a member
//! of any other predefined role, because a member would not get what the
//! role gives in PostgreSQL.

use turso_core::security::roles::RoleId;
use turso_pg_catalog::{PgAuthid, PG_AUTHID};

use super::{Role, RoleCatalog};
use crate::acl::Privileges;
use crate::catalog::{PG_DATABASE_OWNER_OID, SUPERUSER_OID};

/// A predefined role whose privileges tursopg gives, with the privileges
/// that a member has on every relation and on every schema.
struct DataRole {
    id: RoleId,
    on_relations: Privileges,
    on_schemas: Privileges,
}

/// The predefined roles that GRANT accepts, with what PostgreSQL's
/// `pg_class_aclmask` and `pg_namespace_aclmask` give their members. Every
/// function that asks about these roles reads this list, so a role cannot
/// be granted without its privileges.
const DATA_ROLES: [DataRole; 2] = [
    // pg_read_all_data
    DataRole {
        id: RoleId::dialect_builtin(-6181),
        on_relations: Privileges::SELECT,
        on_schemas: Privileges::USAGE,
    },
    // pg_write_all_data
    DataRole {
        id: RoleId::dialect_builtin(-6182),
        on_relations: Privileges::INSERT
            .union(Privileges::UPDATE)
            .union(Privileges::DELETE),
        on_schemas: Privileges::USAGE,
    },
];

/// The predefined roles, in the order of their oids. They cannot log in and
/// inherit the privileges of their roles, as in PostgreSQL.
pub(crate) fn predefined_roles() -> impl Iterator<Item = Role> {
    predefined_rows().map(|row| Role {
        id: id_of_oid(row.oid),
        name: row.rolname.to_string(),
        superuser: row.rolsuper,
        inherit: row.rolinherit,
        bypassrls: row.rolbypassrls,
    })
}

/// The predefined role with PostgreSQL oid `oid`.
pub(crate) fn predefined_role_by_oid(oid: i64) -> Option<RoleId> {
    predefined_rows()
        .find(|row| i64::from(row.oid) == oid)
        .map(|row| id_of_oid(row.oid))
}

/// The PostgreSQL oid of predefined role `id`, None when `id` is not the id
/// of a predefined role.
pub(crate) fn predefined_role_oid(id: RoleId) -> Option<i64> {
    let oid = id.get().checked_neg()?;
    predefined_role_by_oid(oid).map(|_| oid)
}

/// Whether a member of predefined role `id` gets in tursopg what a member
/// gets in PostgreSQL. The other predefined roles give access to server
/// functions and statistics that tursopg does not have, or to privileges
/// that it does not check, such as MAINTAIN.
pub(crate) fn gives_privileges(id: RoleId) -> bool {
    DATA_ROLES.iter().any(|data_role| data_role.id == id)
}

/// The privileges that `role` has on every relation through the predefined
/// roles whose privileges it has, as PostgreSQL's `pg_class_aclmask` gives
/// them: SELECT from `pg_read_all_data`, and INSERT, UPDATE and DELETE from
/// `pg_write_all_data`. They do not bypass row-level security.
pub(crate) fn privileges_on_all_relations(roles: &RoleCatalog, role: RoleId) -> Privileges {
    privileges_of_data_roles(roles, role, |data_role| data_role.on_relations)
}

/// The privileges that `role` has on every schema through the predefined
/// roles whose privileges it has, as PostgreSQL's `pg_namespace_aclmask`
/// gives them: USAGE from `pg_read_all_data` or `pg_write_all_data`.
pub(crate) fn privileges_on_all_schemas(roles: &RoleCatalog, role: RoleId) -> Privileges {
    privileges_of_data_roles(roles, role, |data_role| data_role.on_schemas)
}

fn privileges_of_data_roles(
    roles: &RoleCatalog,
    role: RoleId,
    privileges: impl Fn(&DataRole) -> Privileges,
) -> Privileges {
    DATA_ROLES
        .iter()
        .filter(|data_role| roles.has_privileges_of(role, data_role.id))
        .fold(Privileges::empty(), |all, data_role| {
            all | privileges(data_role)
        })
}

fn predefined_rows() -> impl Iterator<Item = &'static PgAuthid> {
    PG_AUTHID.iter().filter(|row| {
        let oid = i64::from(row.oid);
        oid != SUPERUSER_OID && oid != PG_DATABASE_OWNER_OID
    })
}

fn id_of_oid(oid: u32) -> RoleId {
    RoleId::dialect_builtin(-i64::from(oid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_data_roles_have_the_oids_of_their_names() {
        let names: Vec<_> = DATA_ROLES
            .iter()
            .map(|data_role| {
                predefined_roles()
                    .find(|role| role.id == data_role.id)
                    .map(|role| role.name)
            })
            .collect();

        assert_eq!(
            names,
            [
                Some("pg_read_all_data".to_string()),
                Some("pg_write_all_data".to_string())
            ]
        );
    }

    #[test]
    fn oids_and_ids_map_to_each_other() {
        let pg_read_all_data = RoleId::dialect_builtin(-6181);
        assert_eq!(predefined_role_by_oid(6181), Some(pg_read_all_data));
        assert_eq!(predefined_role_oid(pg_read_all_data), Some(6181));
        assert_eq!(predefined_role_by_oid(SUPERUSER_OID), None);
        assert_eq!(predefined_role_by_oid(PG_DATABASE_OWNER_OID), None);
        assert_eq!(predefined_role_oid(RoleId::PUBLIC), None);
        assert_eq!(predefined_role_oid(RoleId::SUPERUSER), None);
    }
}
