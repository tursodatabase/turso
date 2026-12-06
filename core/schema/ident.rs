//! The name of a schema object.

use crate::translate::collate::{CollationSeq, TextCollation};
use std::borrow::Cow;
use std::fmt;

/// When two names are the same name, and how a name is written in SQL.
pub trait IdentRules: fmt::Debug + Send + Sync + 'static {
    /// Names the rules. Two sets of rules with the same id are the same rules.
    fn id(&self) -> &'static str;

    /// The form of `text` that decides equality: two names are the same
    /// when their keys are equal.
    fn key<'a>(&self, text: &'a str) -> Cow<'a, str>;

    /// The collation that compares text the way keys compare. Rules that
    /// no built-in collation matches cannot implement it.
    fn collation(&self) -> CollationSeq;
}

/// SQLite's rules: names that differ only in ASCII case are the same name.
#[derive(Debug)]
pub struct SqliteIdentRules;

static SQLITE_IDENT_RULES: SqliteIdentRules = SqliteIdentRules;

impl SqliteIdentRules {
    pub fn get() -> &'static dyn IdentRules {
        &SQLITE_IDENT_RULES
    }
}

impl IdentRules for SqliteIdentRules {
    fn id(&self) -> &'static str {
        "sqlite"
    }

    fn key<'a>(&self, text: &'a str) -> Cow<'a, str> {
        if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(text.to_ascii_lowercase())
        } else {
            Cow::Borrowed(text)
        }
    }

    fn collation(&self) -> CollationSeq {
        CollationSeq::Text(TextCollation::NoCase)
    }
}

/// The name of a schema object, as the statement that made the object wrote
/// it, with the rules that compare it.
///
/// An `Ident` keeps no other spelling of the name.
///
/// An `Ident` has no `Display` and does not dereference to `str`, so code
/// cannot print a name, or compare it with a string, without a call that
/// says how.
#[derive(Clone)]
pub struct Ident {
    text: String,
    rules: &'static dyn IdentRules,
}

impl Ident {
    /// A name under SQLite's rules.
    pub fn new(name: String) -> Self {
        Self::with_rules(name, SqliteIdentRules::get())
    }

    pub fn with_rules(name: String, rules: &'static dyn IdentRules) -> Self {
        Self { text: name, rules }
    }

    /// The name, in the case that the statement wrote.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn rules(&self) -> &'static dyn IdentRules {
        self.rules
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
        self.text.to_ascii_lowercase()
    }

    /// The form of the name that decides equality, to key a map.
    pub fn key(&self) -> String {
        self.rules.key(&self.text).into_owned()
    }

    /// Whether `name` is this name under the rules of this name.
    pub fn is(&self, name: &str) -> bool {
        self.rules.key(&self.text) == self.rules.key(name)
    }

    /// Whether `name` is this name under the rules of this name.
    pub fn eq_ignore_ascii_case(&self, name: &str) -> bool {
        self.is(name)
    }
}

impl fmt::Debug for Ident {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.text.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::{Ident, SqliteIdentRules};
    use crate::translate::collate::{CollationSeq, TextCollation};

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

    #[test]
    fn sqlite_rules_key_names_in_ascii_lowercase() {
        let rules = SqliteIdentRules::get();
        assert_eq!(rules.key("MyTable"), "mytable");
        assert_eq!(rules.key("ÄbC"), "Äbc");
        assert_eq!(rules.collation(), CollationSeq::Text(TextCollation::NoCase));
    }

    #[test]
    fn a_name_compares_under_its_own_rules() {
        let name = Ident::with_rules("Api".to_string(), SqliteIdentRules::get());
        assert!(name.is("API"));
        assert_eq!(name.rules().id(), "sqlite");
    }
}
