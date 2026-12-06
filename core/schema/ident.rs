//! The name of a schema object.

/// The name of a schema object, as the statement that made the object wrote
/// it.
///
/// SQLite keeps one name for an object, in the case that `CREATE` wrote, and
/// compares names without the case of ASCII letters. An `Ident` is that name.
/// It keeps no other spelling of the name.
///
/// An `Ident` has no `Display` and does not dereference to `str`, so code
/// cannot print a name, or compare it with a string, without a call that
/// says how.
#[derive(Clone)]
pub struct Ident(String);

impl Ident {
    pub fn new(name: String) -> Self {
        Self(name)
    }

    /// The name, in the case that the statement wrote.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Makes a copy of the name with its ASCII letters in lowercase.
    ///
    /// Before the schema kept the names as written, it kept them in
    /// lowercase, and code looked up, compared and stored the lowercase
    /// names. Code that still needs the lowercase name calls this method.
    /// Each call allocates, so do not add one: to compare the name with a
    /// string, use `eq_ignore_ascii_case`, and give `as_str` to a function
    /// that ignores the case of the name it gets.
    pub fn to_ascii_lowercase(&self) -> String {
        self.0.to_ascii_lowercase()
    }

    /// Whether `name` is this name. The case of ASCII letters does not count.
    // FIXME(pg-identifiers): This is the rule of SQLite. PostgreSQL compares
    // names exactly (`namestrcmp` in name.c calls `strncmp`), because its
    // lexer has put an unquoted name in lowercase (`scan.l` calls
    // `downcase_truncate_identifier`) and kept a quoted name as written. The
    // rule must come from the dialect of the frontend.
    pub fn eq_ignore_ascii_case(&self, name: &str) -> bool {
        self.0.eq_ignore_ascii_case(name)
    }
}

impl std::fmt::Debug for Ident {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::Ident;

    #[test]
    fn keeps_the_name_as_written() {
        let name = Ident::new("MyTable".to_string());
        assert_eq!(name.as_str(), "MyTable");
        assert_eq!(name.to_ascii_lowercase(), "mytable");
    }

    #[test]
    fn folds_only_ascii_letters() {
        let name = Ident::new("ÄbC".to_string());
        assert_eq!(name.to_ascii_lowercase(), "Äbc");
        assert!(name.eq_ignore_ascii_case("Äbc"));
        assert!(!name.eq_ignore_ascii_case("äbc"));
    }

    #[test]
    fn compares_without_ascii_case() {
        let name = Ident::new("mytable".to_string());
        assert!(name.eq_ignore_ascii_case("MYTABLE"));
        assert!(!name.eq_ignore_ascii_case("mytable2"));
    }
}
