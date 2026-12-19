use crate::{LimboError, Result, Value};

/// Byte limits for the values that one connection produces.
///
/// `None` means that the engine default applies. The engine always refuses a
/// text or blob that is longer than [`Value::MAX_BLOB_LENGTH`]; a limit cannot
/// raise that ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SqlLimits {
    /// The largest text or blob.
    pub max_value_bytes: Option<usize>,
    /// The largest raw result row. A number counts as eight bytes and NULL as
    /// one byte.
    pub max_row_bytes: Option<usize>,
    /// The largest total of the packed records that one `RETURNING` clause
    /// buffers.
    pub max_returning_bytes: Option<usize>,
}

impl SqlLimits {
    /// Whether every limit is unset, so no value can exceed a host limit.
    pub(crate) const fn is_unlimited(&self) -> bool {
        self.max_value_bytes.is_none()
            && self.max_row_bytes.is_none()
            && self.max_returning_bytes.is_none()
    }

    /// The limits with every field unset.
    pub const fn new() -> Self {
        Self {
            max_value_bytes: None,
            max_row_bytes: None,
            max_returning_bytes: None,
        }
    }

    /// The effective limit for one text or blob.
    #[turso_macros::keep_visibility("public API for embedded drivers")]
    pub const fn value_bytes(&self) -> usize {
        const ENGINE_MAX: usize = Value::MAX_BLOB_LENGTH as usize;
        match self.max_value_bytes {
            Some(bytes) if bytes < ENGINE_MAX => bytes,
            _ => ENGINE_MAX,
        }
    }

    pub(crate) fn check_value_bytes(&self, bytes: usize) -> Result<()> {
        if bytes > self.value_bytes() {
            return Err(LimboError::TooBig);
        }
        Ok(())
    }

    pub(crate) fn check_value(&self, value: &Value) -> Result<()> {
        self.check_value_bytes(value.payload_bytes())
    }

    pub(crate) const fn row_bytes(&self) -> Option<usize> {
        self.max_row_bytes
    }

    pub(crate) const fn returning_bytes(&self) -> Option<usize> {
        self.max_returning_bytes
    }
}
