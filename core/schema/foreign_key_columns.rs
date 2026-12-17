//! The columns of a resolved foreign key, and how a child key value and a
//! parent key value of one column compare.
//!
//! [crate::schema::Schema::resolve_fk] decides this each time it resolves a
//! foreign key. Each check of a child or parent row and each ON DELETE or ON
//! UPDATE action reads it from the resolved key, so that they all find the
//! same rows.

use crate::dialect::{column_type_refs, DialectTyper, ForeignKeyComparison, KeyColumnTypes};
use crate::function::Func;
use crate::schema::{BTreeTable, Column, ForeignKey, Schema};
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
    /// The collation of the child key column, or None when the column has a
    /// type of a dialect. The comparison of such a key never converts the
    /// key, so no search reads the collation of its child column.
    pub(super) child_collation: Option<CollationSeq>,
    /// The affinity applied when a child key value is compared with a parent
    /// key value, as SQLite compares `parent_col = child_col`.
    pub(crate) comparison_affinity: Affinity,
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
    /// `fkScanChildren` and `fkActionTrigger`, unless a search of child rows
    /// converts the key (see [ForeignKeyColumn::child_search_collation]). Only
    /// an index with this collation can enforce the parent key.
    pub collation: CollationSeq,
}

impl ForeignKeyColumn {
    /// The function that converts a parent key value to the stored form of
    /// the child column before a search of child rows, or None when the
    /// search compares the parent key value.
    pub(crate) fn key_to_child_form(&self) -> Option<&Func> {
        match &self.comparison {
            ForeignKeyComparison::Converted(conversion) => Some(&conversion.to_child),
            ForeignKeyComparison::StoredValues
            | ForeignKeyComparison::CastChild { .. }
            | ForeignKeyComparison::CastChildToType { .. } => None,
        }
    }

    /// The collation that compares the value of a child row with the key of
    /// a search of child rows: the collation of the child column when the
    /// search converts the key to the stored form of the child column (see
    /// [ForeignKeyColumn::key_to_child_form]), and the collation of the
    /// parent column otherwise.
    pub(crate) fn child_search_collation(&self) -> &CollationSeq {
        match &self.comparison {
            ForeignKeyComparison::Converted(_) => self
                .child_collation
                .as_ref()
                .expect("only a key of columns without a type of a dialect converts the key"),
            ForeignKeyComparison::StoredValues
            | ForeignKeyComparison::CastChild { .. }
            | ForeignKeyComparison::CastChildToType { .. } => &self.parent.collation,
        }
    }
}

impl Schema {
    /// How a value of the child key column `child_column` of `child` compares
    /// with a value of the parent key column `parent_column` of `parent`.
    pub(super) fn key_column_comparison(
        &self,
        child: &BTreeTable,
        child_column: &Column,
        parent: &BTreeTable,
        parent_column: &Column,
    ) -> ForeignKeyComparison {
        // A type stores equal values alike, so columns with the same declared
        // type compare their stored values. Only a column of a STRICT table
        // has a custom type.
        if !child.is_strict
            || !parent.is_strict
            || child_column.has_same_declared_type(parent_column)
            || self.type_registry.is_empty()
        {
            return ForeignKeyComparison::StoredValues;
        }

        let key_column_types = |column| {
            column_type_refs(column, true, self).map(|(declared, without_domains)| KeyColumnTypes {
                declared,
                without_domains,
            })
        };

        // A column that holds values of any type compares its stored values.
        let (Some(child_types), Some(parent_types)) = (
            key_column_types(child_column),
            key_column_types(parent_column),
        ) else {
            return ForeignKeyComparison::StoredValues;
        };

        (self.foreign_key_comparison_lookup)(&child_types, &parent_types)
    }
}

/// How the foreign key `fk` of the table `child` compares its column
/// `child_column` with the parent key column `parent_column`, in a dialect
/// that types: as `typer` decides from the types of the two columns. Fails
/// with the error of the dialect when the types cannot be compared. `typer`
/// is the typer of the dialect of the tables, which a column with a type
/// has.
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
        unreachable!("each column of a table of a dialect that types has a type")
    };
    let typer = typer.expect("a column with a type of a dialect has the typer of the dialect");
    typer.foreign_key_comparison(
        fk,
        child.name.as_str(),
        &child_column.name,
        child_type,
        &parent_column.name,
        parent_type,
    )
}
