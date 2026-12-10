//! `parse_format` of formatting.c in PostgreSQL: the reader of the format
//! strings of `to_char`, for the keywords of a date and time format and for
//! those of a number format.

use turso_core::Result;

/// A node of a parsed format: a keyword with what it does, or text that the
/// format copies.
#[derive(Debug)]
pub(super) enum Node<A> {
    Action(A),
    Char(String),
}

/// `index_seq_search`: the entry of `table` whose name the text starts with.
/// Of the entries that start with the same character, the first is the one.
pub(super) fn index_seq_search<'a, K>(
    text: &str,
    table: &'a [K],
    name: impl Fn(&K) -> &'static str,
) -> Option<&'a K> {
    let first = *text.as_bytes().first()?;
    if !(b' '..=b'~').contains(&first) {
        return None;
    }
    table
        .iter()
        .filter(|entry| name(entry).as_bytes()[0] == first)
        .find(|entry| text.starts_with(name(entry)))
}

/// `parse_format`. `read_action` reads what stands before and after a keyword
/// at the start of the text, and the keyword: it gives the number of bytes it
/// read and, for a keyword, its action. Bytes read without an action, such as
/// a prefix with no keyword after it, are dropped. The text between double
/// quotes is copied, and a backslash quotes the next character.
pub(super) fn parse_format<A>(
    format: &str,
    mut read_action: impl FnMut(&str) -> Result<(usize, Option<A>)>,
) -> Result<Vec<Node<A>>> {
    let mut nodes = Vec::new();
    let mut rest = format;
    while !rest.is_empty() {
        let (read, action) = read_action(rest)?;
        rest = &rest[read..];
        if let Some(action) = action {
            nodes.push(Node::Action(action));
            continue;
        }
        let Some(c) = rest.chars().next() else {
            break;
        };
        if c == '"' {
            rest = &rest[1..];
            while let Some(c) = rest.chars().next() {
                if c == '"' {
                    rest = &rest[1..];
                    break;
                }
                let mut c = c;
                if c == '\\' && rest.len() > 1 {
                    rest = &rest[1..];
                    c = rest.chars().next().expect("a character follows");
                }
                nodes.push(Node::Char(c.to_string()));
                rest = &rest[c.len_utf8()..];
            }
        } else {
            if c == '\\' && rest[1..].starts_with('"') {
                rest = &rest[1..];
            }
            let c = rest.chars().next().expect("a character follows");
            nodes.push(Node::Char(c.to_string()));
            rest = &rest[c.len_utf8()..];
        }
    }
    Ok(nodes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEYWORDS: &[&str] = &["AB", "ABC", "B"];

    fn read(text: &str) -> Result<(usize, Option<&'static str>)> {
        Ok(match index_seq_search(text, KEYWORDS, |keyword| keyword) {
            Some(keyword) => (keyword.len(), Some(*keyword)),
            None => (0, None),
        })
    }

    fn describe(format: &str) -> Vec<String> {
        parse_format(format, read)
            .unwrap()
            .into_iter()
            .map(|node| match node {
                Node::Action(keyword) => keyword.to_string(),
                Node::Char(text) => format!("'{text}'"),
            })
            .collect()
    }

    #[test]
    fn the_first_entry_that_the_text_starts_with_is_the_keyword() {
        assert_eq!(describe("ABC"), ["AB", "'C'"]);
        assert_eq!(describe("BAB"), ["B", "AB"]);
    }

    #[test]
    fn other_text_is_copied_one_character_at_a_time() {
        assert_eq!(describe("x-é"), ["'x'", "'-'", "'é'"]);
        assert_eq!(describe(""), Vec::<String>::new());
    }

    #[test]
    fn quoted_text_is_copied_and_a_backslash_quotes_the_next_character() {
        assert_eq!(describe("\"AB\""), ["'A'", "'B'"]);
        assert_eq!(describe("\"A\\\"B\""), ["'A'", "'\"'", "'B'"]);
        assert_eq!(describe("\\\"B"), ["'\"'", "B"]);
    }

    #[test]
    fn an_unclosed_quote_copies_the_rest() {
        assert_eq!(describe("\"AB"), ["'A'", "'B'"]);
    }

    #[test]
    fn a_character_outside_printable_ascii_is_never_a_keyword() {
        assert!(index_seq_search("é", KEYWORDS, |keyword| keyword).is_none());
    }
}
