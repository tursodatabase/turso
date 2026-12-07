/// The functions of a type that typing calls and that a catalog row cannot stand for.
pub trait TypeFunctions {
    /// The text that `format_type(type_id, typmod)` writes. A missing `typmod` is the NULL of
    /// SQL, which `format_type_be` and `regtypeout` pass.
    fn format_type(&self, type_id: i64, typmod: Option<i32>) -> Option<String>;
}
