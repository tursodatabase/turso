//! The columns of a resolved foreign key, and how a child key value and a
//! parent key value of one column compare.
//!
//! [crate::schema::Schema::resolve_fk] decides this each time it resolves a
//! foreign key. Each check of a child or parent row and each ON DELETE or ON
//! UPDATE action reads it from the resolved key, so that they all find the
//! same rows.

use crate::dialect::{DialectTyper, ForeignKeyComparison};
use crate::schema::{BTreeTable, Column, ForeignKey};
use crate::translate::collate::CollationSeq;
use crate::vdbe::affinity::Affinity;
use crate::Result;

/// One column of a resolved foreign key: a child key column, the parent key
/// column that it references, and how their values compare.
#[derive(Debug, Clone)]
pub struct ForeignKeyColumn {
    /// The position of the child key column in the child table.
    pub(crate) child_pos: usize,
    /// The parent key column.
    pub parent: ParentKeyColumn,
    /// The affinity applied when a child key value is compared with a parent
    /// key value, as SQLite compares `parent_col = child_col`.
    pub(crate) comparison_affinity: Affinity,
    /// The affinity applied when the RESTRICT check compares a child key
    /// value with the OLD parent key value, as SQLite's RESTRICT trigger
    /// compares `OLD.parent_col = child_col`. OLD has no affinity, except
    /// INTEGER for a rowid parent key. So SQLite's comparison rule gives
    /// NUMERIC for a rowid parent key or for a child column with a numeric
    /// affinity, and the affinity of the child column otherwise.
    pub(crate) restrict_trigger_affinity: Affinity,
    /// How a child key value and a parent key value compare.
    pub comparison: ForeignKeyComparison,
}

/// A column of the parent key of a foreign key. Foreign keys whose parent key
/// columns are equal have the same parent key, even when their child key
/// columns compare differently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentKeyColumn {
    /// The position of the column in the parent table.
    pub pos: usize,
    /// Whether the column is the rowid or its INTEGER PRIMARY KEY alias. As in
    /// SQLite's `fkActionTrigger`, an action that compares the child key with
    /// such a parent key value gives the comparison INTEGER affinity.
    pub(crate) is_rowid: bool,
    /// The collation of the column, BINARY for the rowid. A child key matches
    /// a parent key when they compare equal under it, as in SQLite's
    /// `fkScanChildren` and `fkActionTrigger`. Only an index with this collation can
    /// enforce the parent key.
    pub collation: CollationSeq,
}

/// How the typed foreign key `fk` compares `child_column` with `parent_column`, as `typer` decides
/// from their types. Fails when the types cannot be compared.
pub(crate) fn typed_key_column_comparison(
    typer: Option<&dyn DialectTyper>,
    fk: &ForeignKey,
    child: &BTreeTable,
    child_column: &Column,
    parent_column: &Column,
) -> Result<ForeignKeyComparison> {
    let (Some(child_type), Some(parent_type)) =
        (child_column.value_type(), parent_column.value_type())
    else {
        unreachable!("every column of a typed table has a type")
    };
    let typer = typer.expect("a typed column has a typer");
    typer.foreign_key_comparison(
        fk,
        child.name.as_str(),
        &child_column.name,
        child_type,
        &parent_column.name,
        parent_type,
    )
}
