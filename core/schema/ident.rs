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

    /// Whether `a` and `b` are the same name. It agrees with `key` and
    /// does not allocate.
    fn same_name(&self, a: &str, b: &str) -> bool;

    /// The names that `text` writes as a possibly qualified name, the way
    /// a name is written in a string that a function reads as a name. None
    /// when `text` is not such a name.
    fn names_in_text(&self, text: &str) -> Option<Vec<String>>;

    /// The text that names an object by its `parts`, outermost first, so
    /// that `names_in_text` reads the parts back.
    fn text_of_names(&self, parts: &[&str]) -> String;

    /// The collation that compares text the way keys compare. Rules that
    /// no built-in collation matches cannot implement it.
    fn collation(&self) -> CollationSeq;
}

/// Whether `a` and `b` are the same name under `rules`.
pub fn same(rules: &dyn IdentRules, a: impl AsRef<str>, b: impl AsRef<str>) -> bool {
    rules.same_name(a.as_ref(), b.as_ref())
}

impl AsRef<str> for Ident {
    fn as_ref(&self) -> &str {
        &self.text
    }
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

    fn same_name(&self, a: &str, b: &str) -> bool {
        a.eq_ignore_ascii_case(b)
    }

    fn names_in_text(&self, text: &str) -> Option<Vec<String>> {
        Some(match text.split_once('.') {
            Some((qualifier, name)) => vec![qualifier.to_string(), name.to_string()],
            None => vec![text.to_string()],
        })
    }

    fn text_of_names(&self, parts: &[&str]) -> String {
        parts.join(".")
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
    /// A name that the engine made up, which no name written by a user
    /// is compared with.
    pub(crate) fn internal(name: String) -> Self {
        Self::with_rules(name, SqliteIdentRules::get())
    }

    pub fn with_rules(name: String, rules: &'static dyn IdentRules) -> Self {
        Self { text: name, rules }
    }

    /// The name, in the case that the statement wrote.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub(crate) fn rules(&self) -> &'static dyn IdentRules {
        self.rules
    }

    /// The form of the name that decides equality, to key a map.
    pub fn key(&self) -> String {
        self.rules.key(&self.text).into_owned()
    }

    /// The form of the name that decides equality, as a `CompactString`. A
    /// key of up to 24 bytes stays inline, with no allocation.
    pub(crate) fn compact_key(&self) -> compact_str::CompactString {
        self.rules.key(&self.text).into()
    }

    /// Whether `name` is this name under the rules of this name.
    pub fn is(&self, name: &str) -> bool {
        self.rules.same_name(&self.text, name)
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
        let name = Ident::internal("MyTable".to_string());
        assert_eq!(name.as_str(), "MyTable");
        assert_eq!(name.key(), "mytable");
    }

    #[test]
    fn folds_only_ascii_letters() {
        let name = Ident::internal("ÄbC".to_string());
        assert_eq!(name.key(), "Äbc");
        assert!(name.is("Äbc"));
        assert!(!name.is("äbc"));
    }

    #[test]
    fn compares_without_ascii_case() {
        let name = Ident::internal("mytable".to_string());
        assert!(name.is("MYTABLE"));
        assert!(!name.is("mytable2"));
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
