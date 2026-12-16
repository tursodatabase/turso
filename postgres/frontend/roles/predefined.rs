//! PostgreSQL's predefined roles, such as `pg_read_all_data` and
//! `pg_monitor`: the built-in rows of `pg_authid` other than the bootstrap
//! superuser and `pg_database_owner`, which tursopg has in other ways.
//!
//! A predefined role is not stored. It has the role id
//! [`RoleId::dialect_builtin`] of its negated PostgreSQL oid, so that a
//! membership, an owner or a policy can name it as it names a stored role,
//! and its oid is the same as in PostgreSQL.
//!
//! No predefined role gives its privileges in tursopg. GRANT refuses to make
//! a role a member of one, because a member would not get what the role
//! gives in PostgreSQL.

use turso_core::security::roles::RoleId;
use turso_pg_catalog::{PgAuthid, PG_AUTHID};

use super::Role;
use crate::catalog::{PG_DATABASE_OWNER_OID, SUPERUSER_OID};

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
