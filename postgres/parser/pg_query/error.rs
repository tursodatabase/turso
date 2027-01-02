use thiserror::Error;

/// Error structure representing the basic error scenarios for `pg_query`.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum Error {
    #[error("Invalid statement format: {0}")]
    Conversion(#[from] std::ffi::NulError),
    #[error("Error decoding result: {0}")]
    Decode(#[from] prost::DecodeError),
    /// PostgreSQL's error for the statement, with its SQLSTATE and its HINT.
    #[error("Invalid statement: {message}")]
    Parse { message: String, sqlstate: crate::SqlState, hint: Option<String> },
    #[error("Error parsing JSON: {0}")]
    InvalidJson(String),
    #[error("Invalid pointer")]
    InvalidPointer,
    /// PostgreSQL's error for the statement, with its SQLSTATE and its HINT.
    #[error("Error scanning: {message}")]
    Scan { message: String, sqlstate: crate::SqlState, hint: Option<String> },
    #[error("Error determining utility statements: {0}")]
    IsUtility(String),
    #[error("Error splitting: {0}")]
    Split(String),
}

/// Convenient Result alias for returning `pg_query::Error`.
pub type Result<T> = core::result::Result<T, Error>;

/// The message, the SQLSTATE and the HINT of `error`, an error of libpg_query.
///
/// # Safety
///
/// `error` points to a `PgQueryError` that libpg_query made and did not free.
pub(super) unsafe fn error_parts(error: *const super::bindings::PgQueryError) -> (String, crate::SqlState, Option<String>) {
    let text = |text: *const std::os::raw::c_char| unsafe { std::ffi::CStr::from_ptr(text) }.to_string_lossy().to_string();
    let message = text(unsafe { (*error).message });
    let hint = unsafe { (*error).hint };
    let hint = (!hint.is_null()).then(|| text(hint));
    // MAKE_SQLSTATE of PostgreSQL packs each character of the SQLSTATE into
    // six bits, the first character into the lowest bits.
    let mut code = unsafe { (*error).sqlerrcode };
    let sqlstate: String = (0..5)
        .map(|_| {
            let character = char::from(b'0' + (code & 0x3F) as u8);
            code >>= 6;
            character
        })
        .collect();
    // The code comes from an ErrorData of PostgreSQL, whose codes are all
    // SQLSTATEs, so SqlState::new does not panic.
    (message, crate::SqlState::new(&sqlstate), hint)
}
