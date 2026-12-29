/// Byte limits for the values that one connection produces.
///
/// `None` means that the engine default applies. The engine always refuses a
/// text or blob that is longer than 1,000,000,000 bytes; a limit cannot raise
/// that ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, turso_macros::KeepVisibility)]
pub struct SqlLimits {
    /// The largest text or blob.
    #[keep_visibility("public API parity with the embedded Rust driver")]
    pub max_value_bytes: Option<usize>,
    /// The largest raw result row. A number counts as eight bytes and NULL as
    /// one byte.
    #[keep_visibility("public API parity with the embedded Rust driver")]
    pub max_row_bytes: Option<usize>,
    /// The largest total of the packed records that one `RETURNING` clause
    /// buffers.
    #[keep_visibility("public API parity with the embedded Rust driver")]
    pub max_returning_bytes: Option<usize>,
}

impl SqlLimits {
    /// The limits with every field unset.
    pub const fn new() -> Self {
        Self {
            max_value_bytes: None,
            max_row_bytes: None,
            max_returning_bytes: None,
        }
    }

    /// The effective limit for one text or blob.
    #[turso_macros::keep_visibility("public API parity with the embedded Rust driver")]
    pub const fn value_bytes(&self) -> usize {
        const ENGINE_MAX: usize = 1_000_000_000;
        match self.max_value_bytes {
            Some(bytes) if bytes < ENGINE_MAX => bytes,
            _ => ENGINE_MAX,
        }
    }
}
