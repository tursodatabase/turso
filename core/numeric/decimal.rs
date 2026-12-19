//! An exact decimal in PostgreSQL's numeric format. Only `numeric_fit` uses it, to round
//! a stored numeric to a scale and check its precision.

mod round;
mod typmod;
mod value;

pub use value::Decimal;
