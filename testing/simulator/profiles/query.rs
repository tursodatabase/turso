use garde::Validate;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sql_generation::generation::Opts;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(deny_unknown_fields, default)]
pub(crate) struct QueryProfile {
    #[garde(dive)]
    pub(crate) gen_opts: Opts,
    /// Produces a new `TableHasExpectedContent` after each freestanding DML statement
    #[garde(skip)]
    pub(super) check_after_dml: bool,
    #[garde(skip)]
    pub(crate) select_weight: u32,
    #[garde(skip)]
    pub(crate) create_table_weight: u32,
    #[garde(skip)]
    pub(crate) create_index_weight: u32,
    #[garde(skip)]
    pub(crate) insert_weight: u32,
    #[garde(skip)]
    pub(crate) update_weight: u32,
    #[garde(skip)]
    pub(crate) delete_weight: u32,
    #[garde(skip)]
    pub(crate) drop_table_weight: u32,
    #[garde(skip)]
    pub(crate) alter_table_weight: u32,
    #[garde(skip)]
    pub(crate) drop_index: u32,
    #[garde(skip)]
    pub(crate) pragma_weight: u32,
    #[garde(skip)]
    pub(crate) create_sequence_weight: u32,
    #[garde(skip)]
    pub(crate) drop_sequence_weight: u32,
    #[garde(skip)]
    pub(crate) nextval_weight: u32,
    #[garde(skip)]
    pub(crate) setval_weight: u32,
    #[garde(skip)]
    pub(crate) create_trigger_weight: u32,
}

impl Default for QueryProfile {
    fn default() -> Self {
        Self {
            gen_opts: Opts::default(),
            check_after_dml: true,
            select_weight: 60,
            create_table_weight: 15,
            create_index_weight: 5,
            insert_weight: 30,
            update_weight: 20,
            delete_weight: 20,
            drop_table_weight: 2,
            alter_table_weight: 2,
            drop_index: 2,
            pragma_weight: 2,
            create_sequence_weight: 3,
            drop_sequence_weight: 1,
            nextval_weight: 10,
            setval_weight: 2,
            create_trigger_weight: 2,
        }
    }
}

/// Each statement weight of a `QueryProfile`, with its field name without the
/// `_weight` suffix. `$profile` is a `&QueryProfile` or a `&mut QueryProfile`,
/// and each weight is a `&u32` or a `&mut u32` to match. Thus one list serves
/// `weights` and `weights_mut`. The destructuring has no `..`, so a new field
/// does not compile until it is added here.
macro_rules! named_weights {
    ($profile:expr) => {{
        let QueryProfile {
            gen_opts: _,
            check_after_dml: _,
            select_weight,
            create_table_weight,
            create_index_weight,
            insert_weight,
            update_weight,
            delete_weight,
            drop_table_weight,
            alter_table_weight,
            drop_index,
            pragma_weight,
            create_sequence_weight,
            drop_sequence_weight,
            nextval_weight,
            setval_weight,
            create_trigger_weight,
        } = $profile;
        [
            ("select", select_weight),
            ("create_table", create_table_weight),
            ("create_index", create_index_weight),
            ("insert", insert_weight),
            ("update", update_weight),
            ("delete", delete_weight),
            ("drop_table", drop_table_weight),
            ("alter_table", alter_table_weight),
            ("drop_index", drop_index),
            ("pragma", pragma_weight),
            ("create_sequence", create_sequence_weight),
            ("drop_sequence", drop_sequence_weight),
            ("nextval", nextval_weight),
            ("setval", setval_weight),
            ("create_trigger", create_trigger_weight),
        ]
    }};
}

impl QueryProfile {
    pub(crate) fn total_weight(&self) -> u32 {
        self.weights().iter().map(|(_, weight)| weight).sum()
    }

    /// Each statement weight with its field name without the `_weight` suffix.
    pub(crate) fn weights(&self) -> [(&'static str, u32); 15] {
        named_weights!(self).map(|(name, weight)| (name, *weight))
    }

    /// The list of [`Self::weights`], with weights that the caller can change.
    pub(crate) fn weights_mut(&mut self) -> [(&'static str, &mut u32); 15] {
        named_weights!(self)
    }
}

#[derive(Debug, Clone, strum::VariantArray)]
enum QueryTypes {
    CreateTable,
    CreateIndex,
    Insert,
    Update,
    Delete,
    DropTable,
}
