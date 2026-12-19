//! Ports of `src/backend/catalog/pg_publication.c`: `pg_relation_is_publishable`.

use turso_core::{Result, Value};
use turso_pg_catalog::{Oid, FIRST_NORMAL_OBJECT_ID, FIRST_UNPINNED_OBJECT_ID};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![pg_relation_is_publishable];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `pg_relation_is_publishable(regclass)`: whether a publication can hold
/// the relation. NULL when no relation has the oid.
fn pg_relation_is_publishable(call: &Call<'_>) -> Result<Value> {
    let relid = call.oid(0);
    let Some(relkind) = call.session().get_rel_relkind(relid)? else {
        return Ok(Value::Null);
    };
    Ok(datum::bool(is_publishable_class(
        call.session(),
        relid,
        relkind,
    )?))
}

/// `is_publishable_class`: a permanent table or partitioned table that a
/// user made.
fn is_publishable_class(session: &dyn Session, relid: Oid, relkind: char) -> Result<bool> {
    Ok(matches!(relkind, 'r' | 'p')
        && !is_catalog_relation_oid(relid)
        && session.get_rel_persistence(relid)? == 'p'
        && relid >= FIRST_NORMAL_OBJECT_ID)
}

/// `IsCatalogRelationOid` of `catalog.c`: whether the relation has a pinned
/// oid.
fn is_catalog_relation_oid(relid: Oid) -> bool {
    relid < FIRST_UNPINNED_OBJECT_ID
}
