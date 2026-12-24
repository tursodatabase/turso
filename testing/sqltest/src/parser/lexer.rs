use logos::{Lexer, Logos};
use miette::{Diagnostic, SourceSpan};
use std::fmt;

/// Extract block content between braces, handling nested braces and escape sequences
/// Use `\}` to include a literal `}` that doesn't close the block
/// Strips structural newlines: first newline after `{` and last newline before `}`
fn extract_block_content(lexer: &mut Lexer<'_, Token>) -> Option<String> {
    let remainder = lexer.remainder();
    let mut depth = 1;
    let mut chars = remainder.char_indices().peekable();
    let mut content = String::new();
    let mut is_first_char = true;

    while let Some((idx, ch)) = chars.next() {
        // Skip first character if it's a newline (structural, after `{`)
        if is_first_char {
            is_first_char = false;
            if ch == '\n' {
                continue;
            }
        }

        match ch {
            '\\' => {
                // Escape sequence: check next character
                if let Some(&(_, next_ch)) = chars.peek() {
                    if next_ch == '}' || next_ch == '{' || next_ch == '\\' {
                        // Consume the escaped character and add it literally
                        chars.next();
                        content.push(next_ch);
                        continue;
                    }
                }
                // Not a recognized escape sequence, keep the backslash
                content.push(ch);
            }
            '{' => {
                depth += 1;
                content.push(ch);
            }
            '}' => {
                depth -= 1;
                if depth == 0 {
                    // Bump past the content and the closing brace
                    lexer.bump(idx + 1);
                    // Strip trailing newline if present (structural, before `}`)
                    if content.ends_with('\n') {
                        content.pop();
                    }
                    return Some(content);
                }
                content.push(ch);
            }
            _ => {
                content.push(ch);
            }
        }
    }

    // Unterminated block - return None to signal error
    None
}

/// The text after the directive word of the current token, without the
/// whitespace at its ends
fn rest_of_line(lexer: &mut Lexer<'_, Token>) -> String {
    let slice = lexer.slice();
    let word_end = slice.find([' ', '\t']).unwrap_or(slice.len());
    slice[word_end..].trim().to_string()
}

/// Token types for the `.sqltest` DSL
#[derive(Logos, Debug, Clone, PartialEq)]
#[logos(skip r"[ \t\r]+")]
pub(super) enum Token {
    /// `@database`
    #[token("@database")]
    AtDatabase,

    /// `@setup`
    #[token("@setup")]
    AtSetup,

    /// `@skip`
    #[token("@skip")]
    AtSkip,

    /// `@skip-if`
    #[token("@skip-if")]
    AtSkipIf,

    /// `@skip-file` (global file-level skip)
    #[token("@skip-file")]
    AtSkipFile,

    /// `@skip-file-if` (global file-level conditional skip)
    #[token("@skip-file-if")]
    AtSkipFileIf,

    /// `mvcc` keyword (for skip conditions)
    #[token("mvcc")]
    Mvcc,

    /// `sqlite` keyword (for skip conditions)
    #[token("sqlite")]
    Sqlite,

    /// `@requires`
    #[token("@requires")]
    AtRequires,

    /// `@requires-file`
    #[token("@requires-file")]
    AtRequiresFile,

    /// `trigger` capability keyword
    #[token("trigger")]
    Trigger,

    /// `strict` capability keyword
    #[token("strict")]
    Strict,

    /// `materialized_views` capability keyword
    #[token("materialized_views")]
    MaterializedViews,

    /// `custom_types` capability keyword
    #[token("custom_types")]
    CustomTypes,

    /// `index_method` capability keyword
    #[token("index_method")]
    IndexMethod,

    /// `@backend`
    #[token("@backend")]
    AtBackend,

    /// `@cross-check-integrity`
    #[token("@cross-check-integrity")]
    AtCrossCheckIntegrity,

    /// Include bundled SQLite's EXPLAIN output in a snapshot.
    #[token("@sqlite-reference")]
    AtSqliteReference,

    /// `@var` (matrix variable decorator)
    #[token("@var")]
    AtVar,

    /// `@verify-materialized-views`
    #[token("@verify-materialized-views")]
    AtVerifyMaterializedViews,

    /// `@compat-gap` (a test of a known difference from PostgreSQL)
    #[token("@compat-gap")]
    AtGap,

    /// `@issue` (a reproducer of an open GitHub issue)
    #[token("@issue")]
    AtIssue,

    /// `@sqlstate` (the SQLSTATE that the next `expect error` block requires)
    #[token("@sqlstate")]
    AtSqlstate,

    /// `@wire` (a test of PostgreSQL wire-protocol messages) and the rest of
    /// its line
    #[regex(r"@wire([ \t][^\n#]*)?", rest_of_line, allow_greedy = true)]
    AtWire(String),

    /// `@params` (the ParameterStatus messages that a `@wire` test shows) and
    /// the rest of its line
    #[regex(r"@params([ \t][^\n#]*)?", rest_of_line, allow_greedy = true)]
    AtParams(String),

    /// `@startup` (the StartupMessage parameters of a `@wire` test) and the
    /// rest of its line
    #[regex(r"@startup([ \t][^\n#]*)?", rest_of_line, allow_greedy = true)]
    AtStartup(String),

    /// `@<identifier>` - for backend-specific expect blocks (e.g., @js, @cli, @rust)
    /// Uses priority 0 so specific @ tokens like @database take precedence
    #[regex(r"@[a-zA-Z][a-zA-Z0-9_-]*", |lex| {
        let s = lex.slice();
        s[1..].to_string()  // Strip the @ prefix
    }, priority = 0)]
    AtIdentifier(String),

    /// `setup` keyword
    #[token("setup")]
    Setup,

    /// `test` keyword
    #[token("test")]
    Test,

    /// `matrix` keyword
    #[token("matrix")]
    Matrix,

    /// `snapshot` keyword
    #[token("snapshot")]
    Snapshot,

    /// `snapshot-eqp` keyword (EXPLAIN QUERY PLAN only, no bytecode)
    #[token("snapshot-eqp")]
    SnapshotEqp,

    /// `expect` keyword
    #[token("expect")]
    Expect,

    /// `error` modifier
    #[token("error")]
    Error,

    /// `pattern` modifier
    #[token("pattern")]
    Pattern,

    /// `unordered` modifier
    #[token("unordered")]
    Unordered,

    /// `raw` modifier (preserves whitespace in expect blocks)
    #[token("raw")]
    Raw,

    /// `readonly` modifier
    #[token("readonly")]
    Readonly,

    /// `:memory:`
    #[token(":memory:")]
    Memory,

    /// `:temp:`
    #[token(":temp:")]
    TempFile,

    /// `:default:` - uses generated database with INTEGER PRIMARY KEY
    #[token(":default:")]
    Default,

    /// `:default-no-rowidalias:` - uses generated database with INT PRIMARY KEY
    #[token(":default-no-rowidalias:")]
    DefaultNoRowidAlias,

    /// `{` followed by content until matching `}`
    #[token("{", extract_block_content)]
    BlockContent(String),

    /// An identifier (setup name, test name)
    /// Starts with letter or underscore, followed by alphanumeric, underscore, or hyphen
    #[regex(r"[a-zA-Z_][a-zA-Z0-9_-]*", |lex| lex.slice().to_string())]
    Identifier(String),

    /// A word that starts with a digit, such as the SQLSTATE `42P01`
    #[regex(r"[0-9][0-9a-zA-Z]*", |lex| lex.slice().to_string())]
    DigitWord(String),

    /// A quoted string
    #[regex(r#""([^"\\]|\\.)*""#, |lex| {
        let s = lex.slice();
        // Remove surrounding quotes
        s[1..s.len()-1].to_string()
    })]
    String(String),

    /// A path (for database files) - matches file paths
    #[regex(r"[a-zA-Z0-9_./-]+\.[a-zA-Z0-9]+", |lex| lex.slice().to_string())]
    Path(String),

    /// Comment (starts with #)
    #[regex(r"#[^\n]*", |lex| lex.slice()[1..].trim().to_string(), allow_greedy = true)]
    Comment(String),

    /// Newline
    #[token("\n")]
    Newline,
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Token::AtDatabase => write!(f, "@database"),
            Token::AtSetup => write!(f, "@setup"),
            Token::AtSkip => write!(f, "@skip"),
            Token::AtSkipIf => write!(f, "@skip-if"),
            Token::AtSkipFile => write!(f, "@skip-file"),
            Token::AtSkipFileIf => write!(f, "@skip-file-if"),
            Token::Mvcc => write!(f, "mvcc"),
            Token::Sqlite => write!(f, "sqlite"),
            Token::AtRequires => write!(f, "@requires"),
            Token::AtRequiresFile => write!(f, "@requires-file"),
            Token::Trigger => write!(f, "trigger"),
            Token::Strict => write!(f, "strict"),
            Token::MaterializedViews => write!(f, "materialized_views"),
            Token::CustomTypes => write!(f, "custom_types"),
            Token::IndexMethod => write!(f, "index_method"),
            Token::AtBackend => write!(f, "@backend"),
            Token::AtCrossCheckIntegrity => write!(f, "@cross-check-integrity"),
            Token::AtSqliteReference => write!(f, "@sqlite-reference"),
            Token::AtVar => write!(f, "@var"),
            Token::AtVerifyMaterializedViews => write!(f, "@verify-materialized-views"),
            Token::AtSqlstate => write!(f, "@sqlstate"),
            Token::AtGap => write!(f, "@compat-gap"),
            Token::AtIssue => write!(f, "@issue"),
            Token::AtWire(s) => write!(f, "@wire {s}"),
            Token::AtParams(s) => write!(f, "@params {s}"),
            Token::AtStartup(s) => write!(f, "@startup {s}"),
            Token::AtIdentifier(s) => write!(f, "@{s}"),
            Token::Setup => write!(f, "setup"),
            Token::Test => write!(f, "test"),
            Token::Matrix => write!(f, "matrix"),
            Token::Snapshot => write!(f, "snapshot"),
            Token::SnapshotEqp => write!(f, "snapshot-eqp"),
            Token::Expect => write!(f, "expect"),
            Token::Error => write!(f, "error"),
            Token::Pattern => write!(f, "pattern"),
            Token::Unordered => write!(f, "unordered"),
            Token::Raw => write!(f, "raw"),
            Token::Readonly => write!(f, "readonly"),
            Token::Memory => write!(f, ":memory:"),
            Token::TempFile => write!(f, ":temp:"),
            Token::Default => write!(f, ":default:"),
            Token::DefaultNoRowidAlias => write!(f, ":default-no-rowidalias:"),
            Token::BlockContent(_) => write!(f, "{{...}}"),
            Token::Identifier(s) => write!(f, "{s}"),
            Token::DigitWord(s) => write!(f, "{s}"),
            Token::String(s) => write!(f, "\"{s}\""),
            Token::Path(s) => write!(f, "{s}"),
            Token::Comment(s) => write!(f, "# {s}"),
            Token::Newline => write!(f, "\\n"),
        }
    }
}

/// A token with its span in the source
#[derive(Debug, Clone)]
pub(super) struct SpannedToken {
    pub(super) token: Token,
    pub(super) span: std::ops::Range<usize>,
}

/// Tokenize input and collect all tokens with their spans
pub(super) fn tokenize(input: &str) -> Result<Vec<SpannedToken>, LexerError> {
    let mut lexer = Token::lexer(input);
    let mut tokens = Vec::new();

    while let Some(result) = lexer.next() {
        match result {
            Ok(token) => {
                tokens.push(SpannedToken {
                    token,
                    span: lexer.span(),
                });
            }
            Err(()) => {
                let span = lexer.span();
                let slice = input[span.clone()].to_string();
                let help = suggest_fix(&slice);
                return Err(LexerError::InvalidToken {
                    span: SourceSpan::new(span.start.into(), span.len()),
                    slice,
                    help,
                });
            }
        }
    }

    Ok(tokens)
}

/// Suggest a fix for an invalid token
fn suggest_fix(slice: &str) -> Option<String> {
    if slice.starts_with('@') {
        Some("Valid directives are: @database, @setup, @skip, @skip-if, @skip-file, @skip-file-if, @requires, @requires-file, @backend, @cross-check-integrity, @sqlite-reference, @var, @verify-materialized-views, @sqlstate, @wire, @params, @startup. Did you mean one of these?".to_string())
    } else if slice.starts_with(':') {
        Some(
            "Database specifiers are :memory:, :temp:, :default:, or :default-no-rowidalias:"
                .to_string(),
        )
    } else {
        None
    }
}

/// Calculate line and column from a byte offset
pub fn line_col(input: &str, offset: usize) -> (usize, usize) {
    let mut line = 1;
    let mut col = 1;

    for (i, ch) in input.char_indices() {
        if i >= offset {
            break;
        }
        if ch == '\n' {
            line += 1;
            col = 1;
        } else {
            col += 1;
        }
    }

    (line, col)
}

#[derive(Debug, Clone, thiserror::Error, Diagnostic)]
pub enum LexerError {
    #[error("invalid token '{slice}'")]
    #[diagnostic(code(sqltest::lexer::invalid_token))]
    InvalidToken {
        #[label("unrecognized token")]
        span: SourceSpan,
        slice: String,
        #[help]
        help: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tokenize_database_memory() {
        let input = "@database :memory:";
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].token, Token::AtDatabase);
        assert_eq!(tokens[1].token, Token::Memory);
    }

    #[test]
    fn test_tokenize_database_temp() {
        let input = "@database :temp:";
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].token, Token::AtDatabase);
        assert_eq!(tokens[1].token, Token::TempFile);
    }

    #[test]
    fn test_tokenize_readonly_database() {
        let input = "@database testing/test.db readonly";
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[0].token, Token::AtDatabase);
        assert_eq!(tokens[1].token, Token::Path("testing/test.db".to_string()));
        assert_eq!(tokens[2].token, Token::Readonly);
    }

    #[test]
    fn test_tokenize_setup_block() {
        let input = "setup users { CREATE TABLE users (id INTEGER); }";
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[0].token, Token::Setup);
        assert_eq!(tokens[1].token, Token::Identifier("users".to_string()));
        // Block content is not trimmed by the lexer (parser handles trimming)
        assert_eq!(
            tokens[2].token,
            Token::BlockContent(" CREATE TABLE users (id INTEGER); ".to_string())
        );
    }

    #[test]
    fn test_tokenize_test_with_decorators() {
        let input = "@setup users\n@skip \"known bug\"\ntest select-1 { SELECT 1; }";
        let tokens = tokenize(input).unwrap();

        let non_newline: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Newline))
            .collect();

        assert_eq!(non_newline[0].token, Token::AtSetup);
        assert_eq!(non_newline[1].token, Token::Identifier("users".to_string()));
        assert_eq!(non_newline[2].token, Token::AtSkip);
        assert_eq!(non_newline[3].token, Token::String("known bug".to_string()));
        assert_eq!(non_newline[4].token, Token::Test);
        assert_eq!(
            non_newline[5].token,
            Token::Identifier("select-1".to_string())
        );
        // Block content is not trimmed by the lexer (parser handles trimming)
        assert_eq!(
            non_newline[6].token,
            Token::BlockContent(" SELECT 1; ".to_string())
        );
    }

    #[test]
    fn test_tokenize_expect_modifiers() {
        let tokens = tokenize("expect error { no such table }").unwrap();
        assert_eq!(tokens[0].token, Token::Expect);
        assert_eq!(tokens[1].token, Token::Error);
        // Block content is not trimmed by the lexer (parser handles trimming)
        assert_eq!(
            tokens[2].token,
            Token::BlockContent(" no such table ".to_string())
        );

        let tokens = tokenize("expect pattern { ^\\d+$ }").unwrap();
        assert_eq!(tokens[1].token, Token::Pattern);

        let tokens = tokenize("expect unordered { 1\n2\n3 }").unwrap();
        assert_eq!(tokens[1].token, Token::Unordered);
    }

    #[test]
    fn test_tokenize_materialized_view_verification_directive() {
        let tokens = tokenize("@verify-materialized-views\n").unwrap();
        assert_eq!(tokens[0].token, Token::AtVerifyMaterializedViews);
    }

    #[test]
    fn test_tokenize_sqlstate_that_starts_with_a_digit() {
        let tokens = tokenize("@sqlstate 42P01\n").unwrap();
        assert_eq!(tokens[0].token, Token::AtSqlstate);
        assert_eq!(tokens[1].token, Token::DigitWord("42P01".to_string()));
    }

    #[test]
    fn test_tokenize_sqlstate_that_starts_with_a_letter() {
        let tokens = tokenize("@sqlstate XX000\n").unwrap();
        assert_eq!(tokens[0].token, Token::AtSqlstate);
        assert_eq!(tokens[1].token, Token::Identifier("XX000".to_string()));
    }

    #[test]
    fn test_tokenize_path_that_starts_with_a_digit() {
        let tokens = tokenize("@database 2024.db readonly").unwrap();
        assert_eq!(tokens[1].token, Token::Path("2024.db".to_string()));
    }

    #[test]
    fn test_tokenize_nested_braces() {
        let input = "test nested { SELECT json_object('a', 1); }";
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens[0].token, Token::Test);
        assert_eq!(tokens[1].token, Token::Identifier("nested".to_string()));
        // The json_object call has parens but no braces, should work fine
        // Block content is not trimmed by the lexer (parser handles trimming)
        assert_eq!(
            tokens[2].token,
            Token::BlockContent(" SELECT json_object('a', 1); ".to_string())
        );
    }

    #[test]
    fn test_tokenize_escaped_braces() {
        // Escaped closing brace should not end the block
        let input = r#"expect raw { "\}" }"#;
        let tokens = tokenize(input).unwrap();

        assert_eq!(tokens[0].token, Token::Expect);
        assert_eq!(tokens[1].token, Token::Raw);
        // The \} is unescaped to just }
        assert_eq!(tokens[2].token, Token::BlockContent(" \"}\" ".to_string()));

        // Escaped opening brace
        let input = r#"expect { \{ }"#;
        let tokens = tokenize(input).unwrap();
        assert_eq!(tokens[1].token, Token::BlockContent(" { ".to_string()));

        // Escaped backslash
        let input = r#"expect { \\ }"#;
        let tokens = tokenize(input).unwrap();
        assert_eq!(tokens[1].token, Token::BlockContent(r" \ ".to_string()));

        // Backslash followed by other character is preserved
        let input = r#"expect { \n }"#;
        let tokens = tokenize(input).unwrap();
        assert_eq!(tokens[1].token, Token::BlockContent(r" \n ".to_string()));
    }

    #[test]
    fn test_tokenize_comment() {
        let input = "# This is a comment\n@database :memory:";
        let tokens = tokenize(input).unwrap();

        assert_eq!(
            tokens[0].token,
            Token::Comment("This is a comment".to_string())
        );
        assert_eq!(tokens[1].token, Token::Newline);
        assert_eq!(tokens[2].token, Token::AtDatabase);
    }

    #[test]
    fn test_line_col() {
        let input = "line1\nline2\nline3";
        assert_eq!(line_col(input, 0), (1, 1));
        assert_eq!(line_col(input, 5), (1, 6));
        assert_eq!(line_col(input, 6), (2, 1));
        assert_eq!(line_col(input, 12), (3, 1));
    }
}
