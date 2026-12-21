//! The `numeric` type: an exact decimal number that behaves as PostgreSQL's
//! numeric does.

mod arithmetic;
mod functions;
mod order;
mod typmod;
mod value;

pub use value::Decimal;
