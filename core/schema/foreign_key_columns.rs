//! The columns of a resolved foreign key, and how a child key value and a
//! parent key value of one column compare.
//!
//! [crate::schema::Schema::resolve_fk] decides this once for each foreign
//! key. Each check of a child or parent row and each ON DELETE or ON UPDATE
//! action reads it from the resolved key, so that they all find the same rows.

use crate::dialect::ForeignKeyConversion;
use crate::function::Func;
use crate::schema::{BTreeTable, Schema, TypeDef};
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::vdbe::affinity::Affinity;
use crate::Result;

/// A side of a foreign key: its child key columns or its parent key columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySide {
    Child,
    Parent,
}

/// One column of a resolved foreign key: a child key column, the parent key
/// column that it references, and how their values compare.
#[derive(Debug, Clone)]
pub struct ForeignKeyColumn {
    /// The position of the child key column in the child table.
    pub child_pos: usize,
    /// The position of the parent key column in the parent table.
    pub parent_pos: usize,
    /// Whether the parent key column is the rowid or its INTEGER PRIMARY KEY
    /// alias. As in SQLite's `fkActionTrigger`, an action that compares the
    /// child key with such a parent key value gives the comparison INTEGER
    /// affinity.
    pub parent_is_rowid: bool,
    /// The affinity applied when a child key value is compared with a parent
    /// key value, as SQLite compares `parent_col = child_col`.
    pub comparison_affinity: Affinity,
    /// The collation of the parent key column, BINARY for the rowid. A child
    /// key matches a parent key when they compare equal under it, as in
    /// SQLite's `fkScanChildren` and `fkActionTrigger`, unless the column
    /// converts its values (see [KeyColumnComparison::Converted]). Only an
    /// index with this collation can enforce the parent key.
    pub parent_collation: CollationSeq,
    /// How a child key value and a parent key value of this column compare
    /// (see [KeyColumnComparison]).
    pub comparison: KeyColumnComparison,
}

/// How a child key value and a parent key value of one column compare.
#[derive(Debug, Clone)]
pub enum KeyColumnComparison {
    /// No conversion function runs. The stored values compare as they are,
    /// with the collation of the parent column, as in SQLite's
    /// `fkScanChildren` and `fkActionTrigger`, also when the child column has
    /// another collation.
    Unconverted,
    /// No conversion function runs, and the stored values compare in the
    /// order of the parent type, which the child column does not compare in,
    /// such as a PostgreSQL text that references a bpchar. The checks compare
    /// as for [KeyColumnComparison::Unconverted]. An action casts the child
    /// key to the parent type, because the dialect can compare a parameter
    /// of the parent type with the child key in another order: PostgreSQL
    /// compares `bpchar = text` as text.
    AsParentType {
        /// The type of the parent key column without its domains. An action
        /// casts the child key to this type without its type modifiers, as
        /// PostgreSQL casts to the input type of the parent key's equality: a
        /// cast to `char(n)` would cut a longer value, and a cast to a domain
        /// would run its checks on child values that no parent key has.
        parent_base_type: Arc<TypeDef>,
    },
    /// The types of the two columns store equal values differently, such as
    /// a PostgreSQL date that references a timestamp (see
    /// [crate::dialect::ForeignKeyConversionLookup]). A key value is converted to
    /// the type of the other column, and then compares as the values of that
    /// column compare.
    Converted {
        conversion: ForeignKeyConversion,
        /// The collation of the child key column. A value converted to the
        /// child type compares with this collation, not with the collation of
        /// the parent column: a PostgreSQL bpchar ignores the spaces at its
        /// end, and the text that it references does not.
        child_collation: CollationSeq,
    },
}

impl ForeignKeyColumn {
    /// The collation that compares a child key value with a parent key
    /// value after [ForeignKeyColumn::conversion_to] converts the key value to
    /// the type of `side`: the collation of the child column for a value
    /// converted to the child type, and the collation of the parent column in
    /// all other cases. For [KeyColumnComparison::AsParentType], that is the
    /// order of the parent type on both sides.
    pub fn collation(&self, side: KeySide) -> &CollationSeq {
        match (&self.comparison, side) {
            (
                KeyColumnComparison::Converted {
                    child_collation, ..
                },
                KeySide::Child,
            ) => child_collation,
            (KeyColumnComparison::Converted { .. }, KeySide::Parent)
            | (
                KeyColumnComparison::Unconverted | KeyColumnComparison::AsParentType { .. },
                KeySide::Child | KeySide::Parent,
            ) => &self.parent_collation,
        }
    }

    /// The function that converts a key value of the other side to the type
    /// of the key column of `side`, or None when the two columns store equal
    /// values alike.
    pub fn conversion_to(&self, side: KeySide) -> Option<&Func> {
        match &self.comparison {
            KeyColumnComparison::Unconverted | KeyColumnComparison::AsParentType { .. } => None,
            KeyColumnComparison::Converted { conversion, .. } => Some(match side {
                KeySide::Child => &conversion.to_child,
                KeySide::Parent => &conversion.to_parent,
            }),
        }
    }
}

impl Schema {
    /// How a value of the child key column at `child_pos` of `child` compares
    /// with a value of the parent key column at `parent_pos` of `parent`.
    pub(super) fn key_column_comparison(
        &self,
        child: &BTreeTable,
        child_pos: usize,
        parent: &BTreeTable,
        parent_pos: usize,
    ) -> Result<KeyColumnComparison> {
        let child_column = &child.columns()[child_pos];
        let parent_column = &parent.columns()[parent_pos];
        // A type stores equal values alike, so columns with the same declared
        // type need no conversion. Only a column of a STRICT table has a
        // custom type.
        if !child.is_strict
            || !parent.is_strict
            || child_column.has_same_declared_type(parent_column)
            || self.type_registry.is_empty()
        {
            return Ok(KeyColumnComparison::Unconverted);
        }
        let (Some(child_type), Some(parent_type)) = (
            self.key_column_base_type(child, child_pos)?,
            self.key_column_base_type(parent, parent_pos)?,
        ) else {
            return Ok(KeyColumnComparison::Unconverted);
        };
        let Some(conversion) = (self.foreign_key_conversion_lookup)(
            child_type.stored_name(),
            parent_type.stored_name(),
        ) else {
            // FIXME(pg-catalog): This hand-codes the equality that PostgreSQL
            // chooses for a foreign key when the btree operator family of the
            // parent key has no operator for the child type: the equality of
            // the parent type (pg_constraint.conpfeqop, `=(character,character)`
            // for a text key that references a bpchar key), with the child key
            // cast to that type. The SQL of an action cannot name that
            // operator, and the dialect compares `bpchar = text` as text, so
            // the action compares as the parent type. A comparison with the
            // conpfeqop of the foreign key replaces this. The rule that finds
            // it when the key is created is `can_be_compared` in
            // postgres/frontend/foreign_keys.rs.
            let parent_collation = parent_column.collation();
            if matches!(parent_collation, CollationSeq::Type(_))
                && child_column.collation() != parent_collation
            {
                return Ok(KeyColumnComparison::AsParentType {
                    parent_base_type: parent_type,
                });
            }
            return Ok(KeyColumnComparison::Unconverted);
        };
        Ok(KeyColumnComparison::Converted {
            conversion,
            child_collation: child_column.collation(),
        })
    }

    /// The type of key column `pos` of `table` without its domains, or None
    /// for a column without a custom type or with an array type.
    fn key_column_base_type(&self, table: &BTreeTable, pos: usize) -> Result<Option<Arc<TypeDef>>> {
        let column = &table.columns()[pos];
        if column.is_array() {
            return Ok(None);
        }
        let Some(type_def) = self.get_type_def(&column.ty_str, table.is_strict) else {
            return Ok(None);
        };
        if !type_def.is_domain {
            return Ok(Some(Arc::clone(type_def)));
        }
        // Only a domain needs its chain of types, to find the type that it
        // is based on.
        Ok(self
            .resolve_type(&column.ty_str, table.is_strict)?
            .and_then(|resolved| resolved.base_type().cloned()))
    }
}
