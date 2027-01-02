//! The type of a SQLSTATE.

/// The code of a PostgreSQL error or warning, such as `23505`.
///
/// PostgreSQL accepts any five characters from `[0-9A-Z]`, not only the codes
/// of its `errcodes.txt`: a function can raise a code of its own with
/// `RAISE ... USING ERRCODE = 'P1234'`. So a code can be known only at run
/// time. [`errcodes`](crate::errcodes) names the codes that Turso raises.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SqlState([u8; 5]);

impl SqlState {
    /// The SQLSTATE `code`. Panics if `code` is not a SQLSTATE.
    pub const fn new(code: &str) -> Self {
        match Self::parse(code) {
            Ok(sqlstate) => sqlstate,
            Err(reason) => panic!("{}", reason),
        }
    }

    /// The SQLSTATE `code`, or why `code` is not a SQLSTATE. A code that a
    /// user writes, such as the ERRCODE of a PL/pgSQL RAISE, is a SQLSTATE
    /// only at run time.
    pub const fn parse(code: &str) -> Result<Self, &'static str> {
        let code = code.as_bytes();
        if code.len() != 5 {
            return Err("a SQLSTATE has five characters");
        }
        let mut sqlstate = [0; 5];
        let mut index = 0;
        while index < code.len() {
            if !(code[index].is_ascii_digit() || code[index].is_ascii_uppercase()) {
                return Err("a SQLSTATE has only digits and uppercase letters");
            }
            sqlstate[index] = code[index];
            index += 1;
        }
        Ok(Self(sqlstate))
    }

    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).expect("a SQLSTATE is ASCII")
    }
}

impl std::fmt::Display for SqlState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.as_str())
    }
}

impl std::fmt::Debug for SqlState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl PartialEq<&str> for SqlState {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

#[cfg(test)]
mod tests {
    use super::SqlState;

    #[test]
    fn a_code_that_errcodes_txt_does_not_have_is_a_sqlstate() {
        assert_eq!(SqlState::new("P1234").to_string(), "P1234");
    }

    #[test]
    #[should_panic(expected = "five characters")]
    fn a_short_code_is_not_a_sqlstate() {
        SqlState::new("P123");
    }

    #[test]
    #[should_panic(expected = "digits and uppercase letters")]
    fn a_lowercase_code_is_not_a_sqlstate() {
        SqlState::new("p1234");
    }
}
