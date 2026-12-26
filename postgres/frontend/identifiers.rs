use std::borrow::Cow;
use turso_core::schema::ident::IdentRules;
use turso_core::CollationSeq;

/// PostgreSQL's rules: two names are the same name only when they are equal.
/// The parser has already put an unquoted name in lower case.
#[derive(Debug)]
pub(crate) struct PostgresIdentRules;

static POSTGRES_IDENT_RULES: PostgresIdentRules = PostgresIdentRules;

impl PostgresIdentRules {
    pub(crate) fn get() -> &'static dyn IdentRules {
        &POSTGRES_IDENT_RULES
    }
}

impl IdentRules for PostgresIdentRules {
    fn id(&self) -> &'static str {
        "postgres"
    }

    fn key<'a>(&self, text: &'a str) -> Cow<'a, str> {
        Cow::Borrowed(text)
    }

    fn same_name(&self, a: &str, b: &str) -> bool {
        a == b
    }

    fn names_in_text(&self, text: &str) -> Option<Vec<String>> {
        turso_pg_parser::split_identifier_string(text, '.')
    }

    fn text_of_names(&self, parts: &[&str]) -> String {
        parts
            .iter()
            .map(|part| turso_pg_parser::quote_identifier(part))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn collation(&self) -> CollationSeq {
        CollationSeq::BINARY
    }
}
