//! The builder of the body of a trigger: the subprogram that runs each time
//! the trigger fires for a row. A dialect writes the bodies of its triggers
//! with it (see [crate::Dialect::compile_trigger_body]).

pub use crate::translate::trigger_exec::TriggerBodyBuilder;
