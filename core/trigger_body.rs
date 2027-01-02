//! What a dialect needs for its triggers: the event of a statement, which
//! selects the triggers that the statement fires (see
//! [crate::Dialect::table_triggers]), and the builder of the body of a
//! trigger, which is the subprogram that runs each time the trigger fires for
//! a row (see [crate::Dialect::compile_trigger_body]).

pub use crate::translate::trigger_exec::{
    is_row_qualifier, BodyVariable, FiringEvent, TriggerBodyBuilder,
};
