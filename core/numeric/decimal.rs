//! An exact decimal number in the form of PostgreSQL's numeric. Only the SQL
//! function `numeric_fit` uses it: the function reads a stored numeric, rounds
//! it to a scale, and checks it against a precision.

mod round;
mod typmod;
mod value;

pub use value::Decimal;
