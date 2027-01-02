//! A SQL tokenizer for the shrinker and the failure signatures.
//!
//! The tokenizer knows no grammar. It splits a statement into words,
//! literals and punctuation, and it pairs the brackets. That is enough to
//! delete a list item, replace an expression or rename a table, and it works
//! the same for SQLite and for PostgreSQL statements. A token edit can give
//! a statement that no engine accepts; the shrinker drops such a candidate
//! when it runs it.

/// What a token is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TokenKind {
    /// A keyword or a name without quotes.
    Word,
    /// A name in double quotes or backticks.
    QuotedName,
    /// A text literal, with its quotes and an `E` or `B` prefix if it has one.
    Text,
    /// A blob literal, such as `X'00'`.
    Blob,
    /// A numeric literal without its sign.
    Number,
    /// An operator, a bracket, a comma, a dot or a semicolon.
    Punct,
}

/// One token of a statement, with its text as the statement has it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Token {
    pub(crate) kind: TokenKind,
    pub(crate) text: String,
}

impl Token {
    pub(crate) fn new(kind: TokenKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
        }
    }

    pub(crate) fn word(text: &str) -> Self {
        Self::new(TokenKind::Word, text)
    }

    pub(crate) fn number(text: &str) -> Self {
        Self::new(TokenKind::Number, text)
    }

    /// Whether the token is the keyword `keyword`, which is in uppercase.
    pub(crate) fn is_keyword(&self, keyword: &str) -> bool {
        self.kind == TokenKind::Word && self.text.eq_ignore_ascii_case(keyword)
    }

    pub(crate) fn is_punct(&self, text: &str) -> bool {
        self.kind == TokenKind::Punct && self.text == text
    }

    /// The name that the token gives, in lowercase and without quotes, when
    /// the token is a word or a quoted name.
    pub(crate) fn name(&self) -> Option<String> {
        match self.kind {
            TokenKind::Word => Some(self.text.to_lowercase()),
            TokenKind::QuotedName => {
                let quote = self.text.chars().next()?;
                // A name without its closing quote ends at the end of the
                // statement.
                let inner = self.text.strip_prefix(quote)?;
                let inner = inner.strip_suffix(quote).unwrap_or(inner);
                let doubled: String = [quote, quote].iter().collect();
                Some(inner.replace(&doubled, &quote.to_string()).to_lowercase())
            }
            TokenKind::Text | TokenKind::Blob | TokenKind::Number | TokenKind::Punct => None,
        }
    }
}

/// Operators of more than one character, longest first.
const LONG_OPERATORS: &[&str] = &[
    "->>", "||", "<=", ">=", "<>", "!=", "==", "<<", ">>", "::", "->",
];

/// Split `sql` into tokens. Comments and whitespace are dropped. Text that
/// the tokenizer does not understand becomes punctuation, one character per
/// token, so every statement has a token list.
pub(crate) fn tokenize(sql: &str) -> Vec<Token> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut at = 0;
    let text = |from: usize, to: usize| chars[from..to].iter().collect::<String>();
    while at < chars.len() {
        let c = chars[at];
        if c.is_whitespace() {
            at += 1;
        } else if c == '-' && chars.get(at + 1) == Some(&'-') {
            while at < chars.len() && chars[at] != '\n' {
                at += 1;
            }
        } else if c == '/' && chars.get(at + 1) == Some(&'*') {
            at += 2;
            while at < chars.len() && !(chars[at] == '*' && chars.get(at + 1) == Some(&'/')) {
                at += 1;
            }
            at = (at + 2).min(chars.len());
        } else if c == '\'' {
            let end = quoted_end(&chars, at);
            tokens.push(Token::new(TokenKind::Text, text(at, end)));
            at = end;
        } else if let Some(end) = dollar_quoted_end(&chars, at) {
            tokens.push(Token::new(TokenKind::Text, text(at, end)));
            at = end;
        } else if c == '"' || c == '`' {
            let end = quoted_end(&chars, at);
            tokens.push(Token::new(TokenKind::QuotedName, text(at, end)));
            at = end;
        } else if c.is_ascii_digit()
            || (c == '.' && chars.get(at + 1).is_some_and(char::is_ascii_digit))
        {
            let end = number_end(&chars, at);
            tokens.push(Token::new(TokenKind::Number, text(at, end)));
            at = end;
        } else if is_word_char(c) {
            let mut end = at;
            while end < chars.len() && is_word_char(chars[end]) {
                end += 1;
            }
            // A one-letter prefix belongs to the literal: X'00', E'a\n'.
            if end == at + 1 && chars.get(end) == Some(&'\'') {
                let literal_end = if c.eq_ignore_ascii_case(&'e') {
                    escape_string_end(&chars, end)
                } else {
                    quoted_end(&chars, end)
                };
                let kind = if c.eq_ignore_ascii_case(&'x') {
                    TokenKind::Blob
                } else {
                    TokenKind::Text
                };
                tokens.push(Token::new(kind, text(at, literal_end)));
                at = literal_end;
            } else {
                tokens.push(Token::new(TokenKind::Word, text(at, end)));
                at = end;
            }
        } else {
            let operator = LONG_OPERATORS.iter().find(|operator| {
                operator
                    .chars()
                    .enumerate()
                    .all(|(offset, expected)| chars.get(at + offset) == Some(&expected))
            });
            let length = operator.map_or(1, |operator| operator.len());
            tokens.push(Token::new(TokenKind::Punct, text(at, at + length)));
            at += length;
        }
    }
    tokens
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

/// The index after the quoted token that starts at `start`. A doubled quote
/// inside the token is part of it. A token without its closing quote ends at
/// the end of the statement.
fn quoted_end(chars: &[char], start: usize) -> usize {
    let quote = chars[start];
    let mut at = start + 1;
    while at < chars.len() {
        if chars[at] == quote {
            if chars.get(at + 1) == Some(&quote) {
                at += 2;
                continue;
            }
            return at + 1;
        }
        at += 1;
    }
    chars.len()
}

/// The index after the PostgreSQL string `E'...'` whose quote is at `start`.
/// A backslash takes the next character with it, also a quote.
fn escape_string_end(chars: &[char], start: usize) -> usize {
    let mut at = start + 1;
    while at < chars.len() {
        match chars[at] {
            '\\' => at += 2,
            '\'' if chars.get(at + 1) == Some(&'\'') => at += 2,
            '\'' => return at + 1,
            _ => at += 1,
        }
    }
    chars.len()
}

/// The index after the PostgreSQL dollar-quoted string that starts at
/// `start`, as in `$$a'b$$` and `$tag$a$tag$`. Returns `None` when no such
/// string starts there: `$1` is a parameter.
fn dollar_quoted_end(chars: &[char], start: usize) -> Option<usize> {
    if chars[start] != '$' {
        return None;
    }
    let in_tag = |c: char| c.is_alphanumeric() || c == '_';
    let tag_end = (start + 1..chars.len()).find(|&at| !in_tag(chars[at]))?;
    let starts_with_digit = chars[start + 1].is_ascii_digit();
    if chars[tag_end] != '$' || starts_with_digit {
        return None;
    }
    let tag = &chars[start..=tag_end];
    let close = (tag_end + 1..chars.len()).find(|&at| chars[at..].starts_with(tag))?;
    Some(close + tag.len())
}

/// The index after the numeric literal that starts at `start`.
fn number_end(chars: &[char], start: usize) -> usize {
    let mut at = start;
    let is_hex = chars[start] == '0' && matches!(chars.get(start + 1), Some('x' | 'X'));
    while at < chars.len() {
        let c = chars[at];
        let exponent_sign = !is_hex
            && matches!(c, '+' | '-')
            && at > start
            && matches!(chars[at - 1], 'e' | 'E')
            && chars.get(at + 1).is_some_and(char::is_ascii_digit);
        if c.is_ascii_alphanumeric() || c == '_' || c == '.' || exponent_sign {
            at += 1;
        } else {
            break;
        }
    }
    at
}

/// Keywords after which a `(` starts a group, not the arguments of a call.
/// `render` puts a space between such a keyword and the bracket.
const KEYWORDS_BEFORE_GROUP: &[&str] = &[
    "ALL",
    "AND",
    "ANY",
    "AS",
    "BETWEEN",
    "BY",
    "CASE",
    "CHECK",
    "DEFAULT",
    "DISTINCT",
    "ELSE",
    "EXCEPT",
    "EXISTS",
    "FILTER",
    "FROM",
    "GLOB",
    "HAVING",
    "IN",
    "INTERSECT",
    "INTO",
    "IS",
    "JOIN",
    "KEY",
    "LIKE",
    "LIMIT",
    "NOT",
    "OFFSET",
    "ON",
    "OR",
    "OVER",
    "REFERENCES",
    "RETURNING",
    "SELECT",
    "SET",
    "THEN",
    "UNION",
    "UNIQUE",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
];

/// Write `tokens` as one statement. Tokenizing the result gives `tokens`
/// again.
pub(crate) fn render(tokens: &[Token]) -> String {
    let mut out = String::new();
    for (index, token) in tokens.iter().enumerate() {
        if index > 0 && needs_space(tokens, index) {
            out.push(' ');
        }
        out.push_str(&token.text);
    }
    out
}

/// Whether `render` puts a space before the token at `index`.
fn needs_space(tokens: &[Token], index: usize) -> bool {
    let previous = &tokens[index - 1];
    let token = &tokens[index];
    if token.kind == TokenKind::Punct && matches!(token.text.as_str(), "," | ")" | "]" | ";" | ".")
    {
        return false;
    }
    if previous.kind == TokenKind::Punct && matches!(previous.text.as_str(), "(" | "[" | ".") {
        return false;
    }
    if token.is_punct("::") || previous.is_punct("::") {
        return false;
    }
    if token.is_punct("(") || token.is_punct("[") {
        // `f(x)` and `t(a, b)`, but `IN (1)` and `1 + (2)`.
        return match previous.kind {
            TokenKind::Word => KEYWORDS_BEFORE_GROUP
                .iter()
                .any(|keyword| previous.is_keyword(keyword)),
            TokenKind::QuotedName => false,
            TokenKind::Text | TokenKind::Blob | TokenKind::Number | TokenKind::Punct => true,
        };
    }
    // A sign directly before its operand: `-1`, but `a - 1`.
    if previous.kind == TokenKind::Punct && matches!(previous.text.as_str(), "-" | "+" | "~") {
        let before = index.checked_sub(2).map(|before| &tokens[before]);
        let is_sign = match before {
            None => true,
            Some(before) => match before.kind {
                TokenKind::Punct => !matches!(before.text.as_str(), ")" | "]"),
                TokenKind::Word => KEYWORDS_BEFORE_GROUP
                    .iter()
                    .any(|keyword| before.is_keyword(keyword)),
                TokenKind::QuotedName | TokenKind::Text | TokenKind::Blob | TokenKind::Number => {
                    false
                }
            },
        };
        // `- -1` must not become the comment `--1`.
        return !is_sign || token.is_punct(&previous.text);
    }
    true
}

/// For each token, the index of the token that closes or opens its bracket
/// pair, and how deep the token is in brackets.
///
/// `(`, `[`, `CASE` and a `BEGIN` that starts a trigger body open a pair,
/// and `)`, `]` and `END` close one. A bracket without a partner, such as
/// the `BEGIN` of `BEGIN TRANSACTION`, has none.
pub(crate) struct Nesting {
    partner: Vec<Option<usize>>,
    depth: Vec<usize>,
}

impl Nesting {
    pub(crate) fn of(tokens: &[Token]) -> Self {
        let mut partner = vec![None; tokens.len()];
        let mut depth = vec![0; tokens.len()];
        let mut open: Vec<usize> = Vec::new();
        for (index, token) in tokens.iter().enumerate() {
            let opens = token.is_punct("(")
                || token.is_punct("[")
                || token.is_keyword("CASE")
                || (token.is_keyword("BEGIN") && index > 0);
            let closes = token.is_punct(")") || token.is_punct("]") || token.is_keyword("END");
            if closes {
                if let Some(start) = open.pop() {
                    partner[start] = Some(index);
                    partner[index] = Some(start);
                }
            }
            depth[index] = open.len();
            if opens {
                open.push(index);
            }
        }
        Self { partner, depth }
    }

    /// The index of the token that closes the pair which the token at
    /// `index` opens.
    pub(crate) fn close_of(&self, index: usize) -> Option<usize> {
        self.partner[index].filter(|partner| *partner > index)
    }

    /// The bracket depth of the token at `index`. An opening and a closing
    /// bracket have the depth of the tokens around the pair.
    pub(crate) fn depth(&self, index: usize) -> usize {
        self.depth[index]
    }

    /// Whether the tokens `from..to` hold only complete pairs, so that the
    /// brackets stay paired when the range is deleted or replaced.
    pub(crate) fn is_balanced(&self, from: usize, to: usize) -> bool {
        (from..to)
            .all(|index| self.partner[index].is_none_or(|partner| (from..to).contains(&partner)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(sql: &str) -> Vec<String> {
        tokenize(sql).into_iter().map(|token| token.text).collect()
    }

    #[test]
    fn postgres_strings_are_single_tokens() {
        let tokens = tokenize(r"SELECT $$a'b, c$$, $tag$x $$ y$tag$, E'a\'b, c', $1, a::int");
        let texts: Vec<&str> = tokens.iter().map(|token| token.text.as_str()).collect();
        assert_eq!(
            texts,
            [
                "SELECT",
                "$$a'b, c$$",
                ",",
                "$tag$x $$ y$tag$",
                ",",
                r"E'a\'b, c'",
                ",",
                "$1",
                ",",
                "a",
                "::",
                "int"
            ]
        );
        assert!(
            tokens
                .iter()
                .filter(|token| token.text.contains('\''))
                .all(|token| token.kind == TokenKind::Text)
        );
    }

    #[test]
    fn literals_are_single_tokens() {
        assert_eq!(
            texts("SELECT X'0A' || 'it''s', 1.5e-3, 0x1F, .5 FROM \"a b\""),
            [
                "SELECT", "X'0A'", "||", "'it''s'", ",", "1.5e-3", ",", "0x1F", ",", ".5", "FROM",
                "\"a b\""
            ]
        );
        let kinds: Vec<TokenKind> = tokenize("X'00' 'a' 1 a \"b\" +")
            .into_iter()
            .map(|token| token.kind)
            .collect();
        assert_eq!(
            kinds,
            [
                TokenKind::Blob,
                TokenKind::Text,
                TokenKind::Number,
                TokenKind::Word,
                TokenKind::QuotedName,
                TokenKind::Punct
            ]
        );
    }

    #[test]
    fn a_quoted_name_without_its_closing_quote_has_a_name() {
        let name = |sql: &str| tokenize(sql).last().unwrap().name();
        assert_eq!(name("SELECT \"ab"), Some("ab".to_string()));
        assert_eq!(name("SELECT \""), Some(String::new()));
        assert_eq!(name("SELECT `"), Some(String::new()));
        assert_eq!(name("SELECT \"a\"\"b\""), Some("a\"b".to_string()));
    }

    #[test]
    fn comments_are_dropped_and_a_minus_is_kept() {
        assert_eq!(
            texts("SELECT 1 - 2 -- no\n, /* no */ 3"),
            ["SELECT", "1", "-", "2", ",", "3"]
        );
    }

    #[test]
    fn rendering_keeps_the_tokens() {
        for sql in [
            "SELECT f(a, -1) + (2) FROM temp.t WHERE a IN (1, 2) AND b::int = - -3",
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT DEFAULT ('x'))",
            "SELECT CASE WHEN a THEN ARRAY[1, 2] ELSE x'00' END",
        ] {
            let tokens = tokenize(sql);
            let rendered = render(&tokens);
            assert_eq!(tokenize(&rendered), tokens, "{rendered}");
        }
        assert_eq!(
            render(&tokenize(
                "select f ( a , - 1 ) from temp . t where a in ( 1 )"
            )),
            "select f(a, -1) from temp.t where a in (1)"
        );
    }

    #[test]
    fn nesting_pairs_brackets_and_case() {
        let tokens = tokenize("SELECT (a + CASE WHEN b THEN (1) END), c");
        let nesting = Nesting::of(&tokens);
        // `(` at 1 closes at the `)` before the comma.
        let close = nesting.close_of(1).unwrap();
        assert!(tokens[close].is_punct(")"));
        assert!(tokens[close + 1].is_punct(","));
        let case = tokens.iter().position(|t| t.is_keyword("CASE")).unwrap();
        let end = nesting.close_of(case).unwrap();
        assert!(tokens[end].is_keyword("END"));
        assert!(nesting.is_balanced(case, end + 1));
        assert!(!nesting.is_balanced(case, end));
        assert_eq!(nesting.depth(case), 1);
        assert_eq!(nesting.depth(case + 1), 2);
    }

    #[test]
    fn begin_of_a_transaction_is_no_bracket() {
        let tokens = tokenize("BEGIN");
        assert!(Nesting::of(&tokens).is_balanced(0, 1));
        let tokens = tokenize("CREATE TRIGGER r AFTER INSERT ON t BEGIN SELECT 1; END");
        let nesting = Nesting::of(&tokens);
        let begin = tokens.iter().position(|t| t.is_keyword("BEGIN")).unwrap();
        assert_eq!(nesting.close_of(begin), Some(tokens.len() - 1));
    }
}
