//! Ports of `src/backend/utils/adt/partitionfuncs.c`.
//!
//! Not done: `pg_partition_tree` and `pg_partition_root`. They have no
//! test, and tursopg has no partitions.

use turso_core::Result;
use turso_pg_catalog::Oid;

use crate::functions::call::Call;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED};
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

pub(super) const PORTS: &[Port] = ports![];

pub(super) const SET_PORTS: &[SetPort] = set_ports![pg_partition_ancestors];

/// `check_rel_can_be_partition`: whether the relation `relid` exists and
/// can be in a tree of partitions.
fn check_rel_can_be_partition(session: &dyn Session, relid: Oid) -> Result<bool> {
    // Check that the relation exists.
    let Some(relkind) = session.get_rel_relkind(relid)? else {
        return Ok(false);
    };
    let relispartition = session.get_rel_relispartition(relid)?;

    // Only the kinds of relation that can be in a tree of partitions:
    // RELKIND_HAS_PARTITIONS is a partitioned table or index.
    Ok(relispartition || matches!(relkind, 'p' | 'I'))
}

/// `pg_partition_ancestors(regclass)`: the relation and the partitioned
/// tables above it, from the relation up. No rows when the relation is not
/// in a tree of partitions.
fn pg_partition_ancestors(call: &Call<'_>) -> Result<Rows> {
    let relid = call.oid(0);

    if !check_rel_can_be_partition(call.session(), relid)? {
        return Ok(Box::new(std::iter::empty()));
    }

    // FIXME(pg-partitions): get_partition_ancestors reads the parents of the
    // relation from pg_inherits. tursopg refuses PARTITION OF and
    // PARTITION BY, so no relation gets here, and pg_inherits has no rows.
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "the ancestors of a partition are not supported",
    ))
}
