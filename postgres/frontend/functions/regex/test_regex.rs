//! Replays PostgreSQL's test module `src/test/modules/test_regex` against
//! the engine.
//!
//! The C function `test_regex(pattern, string, flags)` of that module
//! compiles and runs a regular expression through the API of the engine,
//! with flags that `regexp.c` cannot give, and returns what the engine
//! found. The files in `test_regex/` are the expected output files of the
//! module, unchanged: the statements, and what psql printed for each.
//!
//! A test here reads the statements from such a file, runs the port of the C
//! function on each, prints the rows as psql does, and compares the text
//! with the text of the file.
//!
//! The module runs with the default collation of its database. The tests
//! here run with the C locale. [C_LOCALE] lists the statements whose answer
//! is different in the C locale.

use std::sync::mpsc;
use std::time::Duration;

use super::locale::RegexLocale;
use super::{
    pg_regcomp, pg_regerror, pg_regexec, Chr, RegMatch, RegexT, RmDetail, REG_ADVANCED, REG_ADVF,
    REG_BOSONLY, REG_DUMP, REG_EXPANDED, REG_EXPECT, REG_EXTENDED, REG_FAKE, REG_FTRACE, REG_ICASE,
    REG_MTRACE, REG_NEWLINE, REG_NLANCH, REG_NLSTOP, REG_NOMATCH, REG_NOSUB, REG_NOTBOL,
    REG_NOTEOL, REG_OKAY, REG_PROGRESS, REG_QUOTE, REG_SMALL, REG_UBACKREF, REG_UBBS, REG_UBOUNDS,
    REG_UBRACES, REG_UBSALNUM, REG_UEMPTYMATCH, REG_UIMPOSSIBLE, REG_ULOCALE, REG_ULOOKAROUND,
    REG_UNONPOSIX, REG_UPBOTCH, REG_USHORTEST, REG_UUNPORT, REG_UUNSPEC,
};

/// `expected/test_regex.out`.
const TEST_REGEX: &str = include_str!("test_regex/test_regex.out");

/// `expected/test_regex_utf8.out`: the expected output in a database whose
/// encoding is UTF-8.
const TEST_REGEX_UTF8: &str = include_str!("test_regex/test_regex_utf8.out");

/// A statement of an expected file whose answer is different in the C
/// locale, and the rows of `test_regex` in the C locale.
struct CLocale {
    /// The line of the statement in the file.
    line: usize,
    /// The pattern of the statement, to check that `line` is right.
    pattern: &'static str,
    /// What `test_regex` returns in the C locale, each row as `array_out`
    /// prints it.
    rows: &'static [&'static str],
}

/// The statements of `test_regex_utf8.out` whose answer is different in the
/// C locale.
///
/// In the C locale no character above U+007F is in a class
/// (`PG_REGEX_STRATEGY_C` of `pg_wc_isgraph` and `pg_wc_isprint`), so the
/// match stops before U+1500. The file has the answer of a locale that knows
/// Unicode: `{xᔀሷ}`. PostgreSQL 18.7 gives `x` for
/// `regexp_substr(E'xᔀሷ' COLLATE "C", '[[:graph:]]+')` and for the
/// same call with `[[:print:]]+`.
const C_LOCALE: &[CLocale] = &[
    CLocale {
        line: 151,
        pattern: "[[:graph:]]+",
        rows: &["{0,REG_ULOCALE}", "{x}"],
    },
    CLocale {
        line: 165,
        pattern: "[[:print:]]+",
        rows: &["{0,REG_ULOCALE}", "{x}"],
    },
];

/// How long one statement can run before the test says that the engine
/// hangs. The C engine needs a few milliseconds for each statement.
const TIMEOUT: Duration = Duration::from_secs(120);

/// The stack of the thread that runs the statements: the size that Rust
/// gives a thread when nobody asks for another size.
const STACK_SIZE: usize = 2 * 1024 * 1024;

/// How many failures a test prints in full.
const REPORTED_FAILURES: usize = 40;

/// The files parse, and they have the statements that the upstream `.sql`
/// files have. This test does not call the engine.
#[test]
fn the_expected_files_parse() {
    // 669 lines of `sql/test_regex.sql` start a call of test_regex, and 102
    // lines of the expected file are errors.
    let counts = counts_of(TEST_REGEX);
    assert_eq!(
        counts,
        Counts {
            statements: 673,
            calls: 669,
            errors: 102,
            other_tables: 2,
        }
    );
    // 27 calls in `sql/test_regex_utf8.sql`, and 4 errors.
    let counts = counts_of(TEST_REGEX_UTF8);
    assert_eq!(
        counts,
        Counts {
            statements: 30,
            calls: 27,
            errors: 4,
            other_tables: 0,
        }
    );
    for entry in C_LOCALE {
        let statements = parse_file(TEST_REGEX_UTF8).unwrap();
        let statement = statements
            .iter()
            .find(|statement| statement.line == entry.line)
            .unwrap_or_else(|| panic!("no statement at line {}", entry.line));
        let arguments = test_regex_arguments(&statement.tokens).unwrap().unwrap();
        assert_eq!(arguments[0], entry.pattern, "line {}", entry.line);
    }
}

/// The harness prints values as `array_out` and psql do. The expected text
/// is from `test_regex.out`. This test does not call the engine.
#[test]
fn prints_as_psql() {
    let text = |value: &str| Some(value.to_string());
    assert_eq!(array_out(&[text("abc"), None, text("")]), "{abc,NULL,\"\"}");
    assert_eq!(
        array_out(&[text("null"), text("a b")]),
        "{\"null\",\"a b\"}"
    );
    assert_eq!(
        array_out(&[text("a\"b\\c{d}"), text("e,f")]),
        r#"{"a\"b\\c{d}","e,f"}"#
    );

    let printed = |row: &[Option<String>]| display_lines(&array_out(row));
    assert_eq!(printed(&[text("a\u{7}b")]), ["{a\\x07b}"]);
    assert_eq!(printed(&[text("a\u{c}b")]), ["{\"a\\x0Cb\"}"]);
    assert_eq!(printed(&[text("a\u{1b}")]), ["{a\\x1B}"]);
    assert_eq!(printed(&[text(" \t")]), ["{\"      \"}"]);

    // select * from test_regex('(^|[\n\r]+)\.*\?<.*?(\n|\r)+',
    //     E'TQ\r\n.?<5000267>Test already stopped\r\n', 'EP');
    let rows = [
        vec![text("2"), text("REG_UBBS"), text("REG_UNONPOSIX")],
        vec![
            text("\r\n.?<5000267>Test already stopped\r\n"),
            text("\r\n"),
            text("\n"),
        ],
    ];
    assert_eq!(
        print(Ok(rows.to_vec())),
        [
            "            test_regex             ",
            "-----------------------------------",
            " {2,REG_UBBS,REG_UNONPOSIX}",
            " {\"\\r                             +",
            " .?<5000267>Test already stopped\\r+",
            " \",\"\\r                            +",
            " \",\"                              +",
            " \"}",
            "(2 rows)",
        ]
    );
    let error = "invalid regular expression: quantifier operand invalid".to_string();
    assert_eq!(
        print(Err(error)),
        ["ERROR:  invalid regular expression: quantifier operand invalid"]
    );
}

#[test]
fn replays_test_regex() {
    replay("test_regex.out", TEST_REGEX, &[]);
}

#[test]
fn replays_test_regex_utf8() {
    replay("test_regex_utf8.out", TEST_REGEX_UTF8, C_LOCALE);
}

/// What an expected file has.
#[derive(Debug, PartialEq, Eq)]
struct Counts {
    statements: usize,
    /// Calls of `test_regex`.
    calls: usize,
    /// Calls of `test_regex` whose expected output is an error.
    errors: usize,
    /// Statements that print a table and are not calls of `test_regex`. The
    /// tests do not run them: they call functions of `regexp.c`.
    other_tables: usize,
}

/// Parses `text` completely and counts what it has. Panics when a statement
/// or an expected output is not of a form that the harness knows.
fn counts_of(text: &str) -> Counts {
    let statements = parse_file(text).unwrap();
    let mut counts = Counts {
        statements: statements.len(),
        calls: 0,
        errors: 0,
        other_tables: 0,
    };
    for statement in &statements {
        let line = statement.line;
        let Some(arguments) = test_regex_arguments(&statement.tokens) else {
            if !statement.output.is_empty() {
                counts.other_tables += 1;
            }
            continue;
        };
        arguments.unwrap_or_else(|error| panic!("line {line}: {error}"));
        counts.calls += 1;
        match statement.output.as_slice() {
            [error] if error.starts_with("ERROR:  ") => counts.errors += 1,
            [header, rule, rows @ .., footer] => {
                assert_eq!(header.trim(), "test_regex", "line {line}");
                assert_eq!(header.chars().count(), rule.len(), "line {line}");
                // A row is an array, so its last line ends with a brace. A
                // line before that ends with the mark of a line break.
                let row_count = rows.iter().filter(|row| row.ends_with('}')).count();
                assert!(
                    rows.iter()
                        .all(|row| row.starts_with(' ')
                            && (row.ends_with('}') || row.ends_with('+'))),
                    "line {line}"
                );
                assert!(rows.last().is_some_and(|row| row.ends_with('}')));
                assert_eq!(*footer, footer_of(row_count), "line {line}");
                // The table is what psql_table prints for its own values.
                let mut values = vec![String::new()];
                for row in rows {
                    let value = values.last_mut().expect("the values are not empty");
                    if row.ends_with('}') {
                        value.push_str(&row[1..]);
                        values.push(String::new());
                    } else {
                        value.push_str(&row[1..row.len() - 1]);
                        value.push('\n');
                    }
                }
                assert_eq!(values.pop().as_deref(), Some(""));
                assert_eq!(psql_table(&values), statement.output, "line {line}");
            }
            other => panic!("line {line}: the output {other:?} is not an error or a table"),
        }
    }
    counts
}

/// Runs each call of `test_regex` of the expected file `text` and compares
/// what it prints with the file. Panics with every statement that prints
/// something else.
fn replay(name: &str, text: &str, c_locale: &[CLocale]) {
    struct Case {
        line: usize,
        sql: String,
        arguments: [String; 3],
        expected: Vec<String>,
    }

    let mut cases = Vec::new();
    for statement in parse_file(text).unwrap() {
        let Some(arguments) = test_regex_arguments(&statement.tokens) else {
            continue;
        };
        let expected = match c_locale.iter().find(|entry| entry.line == statement.line) {
            Some(entry) => {
                let rows: Vec<String> = entry.rows.iter().map(|row| row.to_string()).collect();
                psql_table(&rows)
            }
            None => statement.output,
        };
        cases.push(Case {
            line: statement.line,
            sql: statement.sql,
            arguments: arguments.unwrap(),
            expected,
        });
    }

    // Another thread runs the statements, so that this one can tell a
    // statement that does not end.
    let (sender, receiver) = mpsc::channel();
    let arguments: Vec<[String; 3]> = cases.iter().map(|case| case.arguments.clone()).collect();
    std::thread::Builder::new()
        .stack_size(STACK_SIZE)
        .spawn(move || {
            for [pattern, string, flags] in &arguments {
                let printed =
                    std::panic::catch_unwind(|| print(test_regex(pattern, string, flags)))
                        .unwrap_or_else(|panic| vec![format!("PANIC: {}", panic_message(&*panic))]);
                if sender.send(printed).is_err() {
                    return;
                }
            }
        })
        .unwrap();

    let mut failures = Vec::new();
    let mut run = 0;
    for case in &cases {
        let got = match receiver.recv_timeout(TIMEOUT) {
            Ok(got) => got,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                failures.push(format!(
                    "{name}:{}: {}\nthe statement did not end in {TIMEOUT:?}. \
                     The statements after it did not run.",
                    case.line, case.sql
                ));
                break;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("{name}:{}: the thread of the statements ended", case.line)
            }
        };
        run += 1;
        if got != case.expected {
            failures.push(format!(
                "{name}:{}: {}\nexpected:\n{}\ngot:\n{}",
                case.line,
                case.sql,
                case.expected.join("\n"),
                got.join("\n")
            ));
        }
    }
    println!(
        "{name}: {run} of {} statements ran, {} failed",
        cases.len(),
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{name}: {} of {} statements failed ({run} ran). The first {}:\n\n{}",
        failures.len(),
        cases.len(),
        failures.len().min(REPORTED_FAILURES),
        failures
            .iter()
            .take(REPORTED_FAILURES)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n\n")
    );
}

/// The message of a panic.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    if let Some(message) = panic.downcast_ref::<&str>() {
        message
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message
    } else {
        "a panic with no message"
    }
}

/// What psql prints for the result of a statement `select * from
/// test_regex(..)`: the lines of the table, or the line of the error.
fn print(result: Result<Vec<Vec<Option<String>>>, String>) -> Vec<String> {
    match result {
        Ok(rows) => {
            let rows: Vec<String> = rows.iter().map(|row| array_out(row)).collect();
            psql_table(&rows)
        }
        Err(message) => vec![format!("ERROR:  {message}")],
    }
}

/// The lines that psql prints, in its aligned format, for a result with the
/// one column `test_regex` and the values `rows`.
fn psql_table(rows: &[String]) -> Vec<String> {
    const HEADER: &str = "test_regex";
    let cells: Vec<Vec<String>> = rows.iter().map(|row| display_lines(row)).collect();
    let width = cells
        .iter()
        .flatten()
        .map(|line| line.chars().count())
        .max()
        .unwrap_or(0)
        .max(HEADER.len());
    let space = width - HEADER.len();
    let mut lines = vec![
        format!(
            " {}{HEADER}{} ",
            " ".repeat(space / 2),
            " ".repeat(space.div_ceil(2))
        ),
        "-".repeat(width + 2),
    ];
    for cell in &cells {
        let (last, before) = cell.split_last().expect("a value has a line");
        // psql pads a line that the value continues after, and marks the
        // line break with a plus sign. It does not pad the last column
        // otherwise.
        for line in before {
            lines.push(format!(" {line:width$}+"));
        }
        lines.push(format!(" {last}"));
    }
    lines.push(footer_of(rows.len()));
    lines
}

/// The last line of a table of `rows` rows.
fn footer_of(rows: usize) -> String {
    if rows == 1 {
        "(1 row)".to_string()
    } else {
        format!("({rows} rows)")
    }
}

/// The lines that psql shows for one value: psql's `pg_wcsformat` for a
/// client whose encoding is UTF-8. Each character that the lines have takes
/// one column. No value of the expected files has a character that takes
/// two columns or none.
fn display_lines(value: &str) -> Vec<String> {
    let mut lines = vec![String::new()];
    // The columns of the current line.
    let mut width = 0;
    for c in value.chars() {
        let line = lines.last_mut().expect("the lines are not empty");
        match c {
            '\n' => {
                lines.push(String::new());
                width = 0;
            }
            '\r' => {
                line.push_str("\\r");
                width += 2;
            }
            '\t' => loop {
                line.push(' ');
                width += 1;
                if width % 8 == 0 {
                    break;
                }
            },
            c if c.is_ascii_control() => {
                line.push_str(&format!("\\x{:02X}", u32::from(c)));
                width += 4;
            }
            c if c.is_control() => {
                line.push_str(&format!("\\u{:04X}", u32::from(c)));
                width += 6;
            }
            c => {
                line.push(c);
                width += 1;
            }
        }
    }
    lines
}

/// The text of a `text[]` value with one dimension and the elements
/// `elements`: PostgreSQL's `array_out`.
fn array_out(elements: &[Option<String>]) -> String {
    let mut out = String::from("{");
    for (n, element) in elements.iter().enumerate() {
        if n > 0 {
            out.push(',');
        }
        let Some(element) = element else {
            out.push_str("NULL");
            continue;
        };
        let quote = element.is_empty()
            || element.eq_ignore_ascii_case("NULL")
            || element.chars().any(|c| {
                matches!(
                    c,
                    '"' | '\\' | '{' | '}' | ',' | ' ' | '\t' | '\n' | '\r' | '\u{b}' | '\u{c}'
                )
            });
        if !quote {
            out.push_str(element);
            continue;
        }
        out.push('"');
        for c in element.chars() {
            if c == '"' || c == '\\' {
                out.push('\\');
            }
            out.push(c);
        }
        out.push('"');
    }
    out.push('}');
    out
}

/// One statement of an expected file and what psql printed for it.
struct Statement {
    /// The line of the file where the statement starts. The first line is 1.
    line: usize,
    /// The text of the statement.
    sql: String,
    tokens: Vec<Token>,
    /// The lines that psql printed: nothing, the line of an error, or a
    /// table from its header to its row count.
    output: Vec<String>,
}

/// The statements of the expected file `text`, in order. Comments and the
/// commands of psql are not statements.
fn parse_file(text: &str) -> Result<Vec<Statement>, String> {
    let lines: Vec<&str> = text.split('\n').collect();
    // The offset in `text` of the start of each line.
    let mut starts = Vec::with_capacity(lines.len());
    let mut offset = 0;
    for line in &lines {
        starts.push(offset);
        offset += line.len() + 1;
    }

    let mut statements = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if line.is_empty() || line.starts_with("--") || line.starts_with('\\') {
            i += 1;
            continue;
        }
        if line.starts_with("/*") {
            while !lines.get(i).ok_or("a comment does not end")?.contains("*/") {
                i += 1;
            }
            i += 1;
            continue;
        }
        if !line.starts_with(|c: char| c.is_ascii_alphabetic()) {
            return Err(format!("line {}: not a statement: {line}", i + 1));
        }

        let mut lexer = Lexer {
            text,
            pos: starts[i],
        };
        let tokens = lexer
            .statement()
            .map_err(|error| format!("line {}: {error}", i + 1))?;
        // The line that has the character that ends the statement. psql
        // prints the output of the statement after that line.
        let last = starts.partition_point(|&start| start < lexer.pos) - 1;
        let sql = text[starts[i]..starts[last] + lines[last].len()].to_string();

        let first_output = last + 1;
        let mut next = first_output;
        let is_rule = |line: &&str| !line.is_empty() && line.chars().all(|c| c == '-');
        if lines
            .get(next)
            .is_some_and(|line| line.starts_with("ERROR:  "))
        {
            next += 1;
        } else if lines.get(next).is_some_and(|line| line.starts_with(' '))
            && lines.get(next + 1).is_some_and(is_rule)
        {
            next += 2;
            loop {
                let line = lines
                    .get(next)
                    .ok_or_else(|| format!("line {}: the table does not end", i + 1))?;
                next += 1;
                if is_footer(line) {
                    break;
                }
            }
        }
        statements.push(Statement {
            line: i + 1,
            sql,
            tokens,
            output: lines[first_output..next]
                .iter()
                .map(|line| line.to_string())
                .collect(),
        });
        i = next;
    }
    Ok(statements)
}

/// Whether `line` is the row count that ends a table: `(1 row)` or
/// `(2 rows)`.
fn is_footer(line: &str) -> bool {
    let count = line.strip_prefix('(').and_then(|rest| {
        rest.strip_suffix(" rows)")
            .or_else(|| rest.strip_suffix(" row)"))
    });
    count.is_some_and(|count| !count.is_empty() && count.chars().all(|c| c.is_ascii_digit()))
}

/// The three arguments of a statement `select * from test_regex(..)`, or
/// None when the statement is not one. The error says why the harness
/// cannot compute an argument.
fn test_regex_arguments(tokens: &[Token]) -> Option<Result<[String; 3], String>> {
    let call = [
        Token::Word("select".to_string()),
        Token::Punct('*'),
        Token::Word("from".to_string()),
        Token::Word("test_regex".to_string()),
        Token::Punct('('),
    ];
    let mut tokens = tokens.strip_prefix(call.as_slice())?;
    let mut arguments = Vec::new();
    loop {
        let (value, rest) = match expression(tokens) {
            Ok(parsed) => parsed,
            Err(error) => return Some(Err(error)),
        };
        arguments.push(value);
        match rest {
            [Token::Punct(','), rest @ ..] => tokens = rest,
            [Token::Punct(')')] => break,
            other => return Some(Err(format!("{other:?} after an argument"))),
        }
    }
    Some(
        <[String; 3]>::try_from(arguments)
            .map_err(|arguments| format!("{} arguments", arguments.len())),
    )
}

/// The value of the expression at the start of `tokens`, and the tokens
/// after it. The expected files have string constants and calls of
/// `repeat`.
fn expression(tokens: &[Token]) -> Result<(String, &[Token]), String> {
    match tokens {
        [Token::String(value), rest @ ..] => Ok((value.clone(), rest)),
        [Token::Word(function), Token::Punct('('), Token::String(value), Token::Punct(','), Token::Number(count), Token::Punct(')'), rest @ ..]
            if function == "repeat" =>
        {
            let count: usize = count.parse().map_err(|_| format!("the count {count}"))?;
            Ok((value.repeat(count), rest))
        }
        other => Err(format!(
            "an expression that the harness does not know: {other:?}"
        )),
    }
}

/// One token of a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    /// A key word or a name, in lowercase.
    Word(String),
    /// The value of a string constant.
    String(String),
    Number(String),
    Punct(char),
}

/// Reads the tokens of a statement of PostgreSQL in a session whose
/// `standard_conforming_strings` is on.
struct Lexer<'a> {
    text: &'a str,
    /// The offset in `text` of the next character.
    pos: usize,
}

impl Lexer<'_> {
    /// The tokens of the statement that starts at the position. A semicolon
    /// ends a statement, and so does a backslash, which starts a command of
    /// psql such as `\gset`. The position is then after that character.
    fn statement(&mut self) -> Result<Vec<Token>, String> {
        let mut tokens = Vec::new();
        loop {
            let c = self.peek().ok_or("the statement does not end")?;
            if c.is_whitespace() {
                self.bump();
            } else if self.rest().starts_with("--") {
                let rest = self.rest();
                self.pos += rest.find('\n').unwrap_or(rest.len());
            } else if self.rest().starts_with("/*") {
                let end = self.rest().find("*/").ok_or("a comment does not end")?;
                self.pos += end + 2;
            } else if c == ';' || c == '\\' {
                self.bump();
                return Ok(tokens);
            } else if c == '\'' {
                tokens.push(Token::String(self.quoted(false)?));
            } else if (c == 'E' || c == 'e') && self.rest()[1..].starts_with('\'') {
                self.bump();
                tokens.push(Token::String(self.quoted(true)?));
            } else if c == '$' {
                match self.dollar_quoted()? {
                    Some(value) => tokens.push(Token::String(value)),
                    None => {
                        self.bump();
                        tokens.push(Token::Punct(c));
                    }
                }
            } else if c.is_ascii_alphabetic() || c == '_' {
                let word = self.take_while(|c| c.is_ascii_alphanumeric() || c == '_');
                tokens.push(Token::Word(word.to_ascii_lowercase()));
            } else if c.is_ascii_digit() {
                let number = self.take_while(|c| c.is_ascii_digit());
                tokens.push(Token::Number(number.to_string()));
            } else {
                self.bump();
                tokens.push(Token::Punct(c));
            }
        }
    }

    /// The value of the string constant in single quotes at the position.
    /// `escapes` says that the constant is of the form `E'..'`, where a
    /// backslash starts an escape.
    fn quoted(&mut self, escapes: bool) -> Result<String, String> {
        assert_eq!(self.bump(), Some('\''));
        let mut value = String::new();
        loop {
            match self.bump().ok_or("a string constant does not end")? {
                '\'' if self.peek() == Some('\'') => {
                    self.bump();
                    value.push('\'');
                }
                '\'' => return Ok(value),
                '\\' if escapes => value.push(self.escape()?),
                c => value.push(c),
            }
        }
    }

    /// The character of the escape whose backslash is before the position:
    /// the rules of PostgreSQL's `scan.l` for a string `E'..'`.
    fn escape(&mut self) -> Result<char, String> {
        let c = self.bump().ok_or("a string constant does not end")?;
        let code = match c {
            'b' => 0x08,
            'f' => 0x0c,
            'n' => 0x0a,
            'r' => 0x0d,
            't' => 0x09,
            'v' => 0x0b,
            '0'..='7' => {
                // The first digit is read. Two more can follow.
                self.pos -= 1;
                let digits = self.take_digits(8, 3);
                let byte = u32::from_str_radix(digits, 8).expect("octal digits");
                return ascii_byte(byte);
            }
            'x' => {
                let digits = self.take_digits(16, 2);
                if digits.is_empty() {
                    return Ok('x');
                }
                let byte = u32::from_str_radix(digits, 16).expect("hexadecimal digits");
                return ascii_byte(byte);
            }
            'u' | 'U' => {
                let length = if c == 'u' { 4 } else { 8 };
                let digits = self.take_digits(16, length);
                if digits.len() != length {
                    return Err(format!("invalid Unicode escape \\{c}{digits}"));
                }
                u32::from_str_radix(digits, 16).expect("hexadecimal digits")
            }
            other => return Ok(other),
        };
        // A surrogate is not a character. The expected files have none.
        char::from_u32(code).ok_or_else(|| format!("the escape \\{c} of U+{code:04X}"))
    }

    /// The value of the dollar-quoted string constant at the position, or
    /// None when the dollar sign there does not start one.
    fn dollar_quoted(&mut self) -> Result<Option<String>, String> {
        let rest = self.rest();
        let tag_length = rest[1..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len() - 1);
        if !rest[1 + tag_length..].starts_with('$') {
            return Ok(None);
        }
        let delimiter = &rest[..tag_length + 2];
        let body = &rest[delimiter.len()..];
        let end = body
            .find(delimiter)
            .ok_or("a dollar-quoted string constant does not end")?;
        let value = body[..end].to_string();
        self.pos += delimiter.len() * 2 + end;
        Ok(Some(value))
    }

    /// Reads at most `most` digits of the base `radix`.
    fn take_digits(&mut self, radix: u32, most: usize) -> &str {
        let mut taken = 0;
        self.take_while(|c| {
            taken += 1;
            taken <= most && c.is_digit(radix)
        })
    }

    /// Reads the characters at the position that `keep` accepts.
    fn take_while(&mut self, mut keep: impl FnMut(char) -> bool) -> &str {
        let rest = &self.text[self.pos..];
        let length = rest.find(|c| !keep(c)).unwrap_or(rest.len());
        self.pos += length;
        &rest[..length]
    }

    /// The text from the position.
    fn rest(&self) -> &str {
        &self.text[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }
}

/// The character of an octal or hexadecimal escape with the value `byte`.
/// Such an escape gives one byte of the string. A byte above 127 is a part
/// of a character in UTF-8, and the expected files have no such escape.
fn ascii_byte(byte: u32) -> Result<char, String> {
    char::from_u32(byte)
        .filter(char::is_ascii)
        .ok_or_else(|| format!("an escape of the byte {byte}, which is not ASCII"))
}

// The rest of the file is the port of `test_regex.c`. A function has the
// name of its C function.

/// `test_re_flags`: all the options of interest for regex functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TestReFlags {
    /// Compile flags for the engine.
    cflags: i32,
    /// Execute flags for the engine.
    eflags: i32,
    /// The `re_info` bits that the test expects.
    info: i32,
    /// Find each match, not only the first.
    glob: bool,
    /// Report the places of the matches, not their text.
    indices: bool,
    /// Expect a partial match.
    partial: bool,
}

/// `test_regex_ctx`: what the matching found.
struct TestRegexCtx {
    re_flags: TestReFlags,
    /// The details of the last execution.
    details: RmDetail,
    /// The number of places where the pattern matched.
    nmatches: usize,
    /// The number of subpatterns that capture, plus one for the match.
    npatterns: usize,
    /// The start and the end of each subpattern of each match, in
    /// characters from 0: `nmatches * npatterns * 2` entries.
    match_locs: Vec<isize>,
}

/// `test_regex(pattern text, string text, flags text) returns setof
/// text[]`: all the rows of one call, or the message of its error. The
/// first row describes the compiled expression. Each row after it describes
/// one match.
fn test_regex(
    pattern: &str,
    string: &str,
    flags: &str,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let re_flags = parse_test_flags(flags)?;
    let cpattern = test_re_compile(pattern, re_flags.cflags)?;
    let wide_str: Vec<Chr> = string.chars().map(Chr::from).collect();
    let matchctx = setup_test_matches(&wide_str, &cpattern, &re_flags, true)?;

    let mut rows = vec![build_test_info_result(&cpattern, &re_flags)];
    for next_match in 0..matchctx.nmatches {
        rows.push(build_test_match_result(&matchctx, &wide_str, next_match));
    }
    Ok(rows)
}

/// Compiles the pattern `text_re` with the compile flags `cflags`.
fn test_re_compile(text_re: &str, cflags: i32) -> Result<RegexT, String> {
    let pattern: Vec<Chr> = text_re.chars().map(Chr::from).collect();
    pg_regcomp(&pattern, cflags, RegexLocale::C).map_err(|regcomp_result| {
        format!(
            "invalid regular expression: {}",
            pg_regerror(regcomp_result)
        )
    })
}

/// Runs `re` on `data`. The arguments are those of `pg_regexec`. Returns
/// whether the expression matched.
fn test_re_execute(
    re: &RegexT,
    data: &[Chr],
    start_search: usize,
    details: &mut RmDetail,
    pmatch: &mut [RegMatch],
    eflags: i32,
) -> Result<bool, String> {
    // Initialize the places of the matches in case the engine does not.
    details.rm_extend = RegMatch::UNSET;
    pmatch.fill(RegMatch::UNSET);

    let regexec_result = pg_regexec(re, data, start_search, Some(details), pmatch, eflags);
    if regexec_result != REG_OKAY && regexec_result != REG_NOMATCH {
        return Err(format!(
            "regular expression failed: {}",
            pg_regerror(regexec_result)
        ));
    }
    Ok(regexec_result == REG_OKAY)
}

/// Parses the flags argument `opts`.
fn parse_test_flags(opts: &str) -> Result<TestReFlags, String> {
    // These defaults must match those of Tcl.
    let mut cflags = REG_ADVANCED;
    let mut eflags = 0;
    let mut info = 0;
    let mut glob = false;
    let mut indices = false;
    let mut partial = false;

    for opt in opts.chars() {
        match opt {
            // Allowed, and does nothing.
            '-' => {}
            '!' => partial = true,
            // The test requires Unicode. Ignored here.
            '*' => {}
            '0' => indices = true,

            // These flags are options of regular expressions that a user
            // can give.
            'g' => glob = true,
            'i' => cflags |= REG_ICASE,
            'n' => cflags |= REG_NEWLINE,
            'p' => {
                cflags |= REG_NLSTOP;
                cflags &= !REG_NLANCH;
            }
            'w' => {
                cflags &= !REG_NLSTOP;
                cflags |= REG_NLANCH;
            }
            'x' => cflags |= REG_EXPANDED,

            // These flags are the options of Tcl's `-xflags`.
            'a' => cflags |= REG_ADVF,
            'b' => cflags &= !REG_ADVANCED,
            'c' => {
                // Tcl names this TCL_REG_CANMATCH, but it is REG_EXPECT.
                // The partial and indices flags make setup_test_matches and
                // build_test_match_result give the data.
                cflags |= REG_EXPECT;
                partial = true;
                indices = true;
            }
            'e' => {
                cflags &= !REG_ADVANCED;
                cflags |= REG_EXTENDED;
            }
            'q' => {
                cflags &= !REG_ADVANCED;
                cflags |= REG_QUOTE;
            }
            'o' => cflags |= REG_NOSUB,
            's' => cflags |= REG_BOSONLY,
            '+' => cflags |= REG_FAKE,
            ',' => cflags |= REG_PROGRESS,
            '.' => cflags |= REG_DUMP,
            ':' => eflags |= REG_MTRACE,
            ';' => eflags |= REG_FTRACE,
            '^' => eflags |= REG_NOTBOL,
            '$' => eflags |= REG_NOTEOL,
            't' => cflags |= REG_EXPECT,
            '%' => eflags |= REG_SMALL,

            // These flags say which info bits the test expects.
            'A' => info |= REG_UBSALNUM,
            'B' => info |= REG_UBRACES,
            'E' => info |= REG_UBBS,
            'H' => info |= REG_ULOOKAROUND,
            'I' => info |= REG_UIMPOSSIBLE,
            'L' => info |= REG_ULOCALE,
            'M' => info |= REG_UUNPORT,
            'N' => info |= REG_UEMPTYMATCH,
            'P' => info |= REG_UNONPOSIX,
            'Q' => info |= REG_UBOUNDS,
            'R' => info |= REG_UBACKREF,
            'S' => info |= REG_UUNSPEC,
            'T' => info |= REG_USHORTEST,
            'U' => info |= REG_UPBOTCH,

            other => {
                return Err(format!(
                    "invalid regular expression test option: \"{other}\""
                ))
            }
        }
    }
    Ok(TestReFlags {
        cflags,
        eflags,
        info,
        glob,
        indices,
        partial,
    })
}

/// Does all the matching of `cpattern` on `wide_str`, and returns the
/// places of all the substrings that match.
///
/// C limits the size of `match_locs` to what one allocation can hold
/// ("too many regular expression matches"). No test comes near that limit,
/// and this port does not have it.
fn setup_test_matches(
    wide_str: &[Chr],
    cpattern: &RegexT,
    re_flags: &TestReFlags,
    use_subpatterns: bool,
) -> Result<TestRegexCtx, String> {
    let wide_len = wide_str.len();

    // Do we want to remember subpatterns?
    let npatterns = if use_subpatterns && cpattern.re_nsub > 0 {
        cpattern.re_nsub + 1
    } else {
        1
    };
    let mut matchctx = TestRegexCtx {
        re_flags: *re_flags,
        details: RmDetail {
            rm_extend: RegMatch::UNSET,
        },
        nmatches: 0,
        npatterns,
        match_locs: Vec::new(),
    };

    // The output space of the engine.
    let mut pmatch = vec![RegMatch::UNSET; npatterns];

    // Search for the pattern, perhaps repeatedly.
    let mut start_search = 0;
    while test_re_execute(
        cpattern,
        wide_str,
        start_search,
        &mut matchctx.details,
        &mut pmatch,
        re_flags.eflags,
    )? {
        // Save the places of this match.
        for place in &pmatch {
            matchctx.match_locs.push(place.rm_so);
            matchctx.match_locs.push(place.rm_eo);
        }
        matchctx.nmatches += 1;
        let prev_match_end = pmatch[0].rm_eo;

        // If not glob, stop after one match.
        if !re_flags.glob {
            break;
        }

        // The next search starts at the end of this match. After a match of
        // length zero it starts one character later, or it would find the
        // same match again.
        start_search = usize::try_from(prev_match_end).expect("a match has an end");
        if pmatch[0].rm_so == pmatch[0].rm_eo {
            start_search += 1;
        }
        if start_search > wide_len {
            break;
        }
    }

    // If we had no match, but "partial" and "indices" are set, emit the
    // details.
    if matchctx.nmatches == 0 && re_flags.partial && re_flags.indices {
        matchctx.match_locs.push(matchctx.details.rm_extend.rm_so);
        matchctx.match_locs.push(matchctx.details.rm_extend.rm_eo);
        // We have no pmatch data, so emit -1.
        for _ in 1..npatterns {
            matchctx.match_locs.push(-1);
            matchctx.match_locs.push(-1);
        }
        matchctx.nmatches += 1;
    }

    Ok(matchctx)
}

/// The array that describes the compiled expression: the number of
/// subexpressions, then the name of each info bit that the expression has.
/// A bit that `flags` does not expect is "unexpected", and an expected bit
/// that the expression does not have is "missing".
fn build_test_info_result(cpattern: &RegexT, flags: &TestReFlags) -> Vec<Option<String>> {
    const INFONAMES: &[(i32, &str)] = &[
        (REG_UBACKREF, "REG_UBACKREF"),
        (REG_ULOOKAROUND, "REG_ULOOKAROUND"),
        (REG_UBOUNDS, "REG_UBOUNDS"),
        (REG_UBRACES, "REG_UBRACES"),
        (REG_UBSALNUM, "REG_UBSALNUM"),
        (REG_UPBOTCH, "REG_UPBOTCH"),
        (REG_UBBS, "REG_UBBS"),
        (REG_UNONPOSIX, "REG_UNONPOSIX"),
        (REG_UUNSPEC, "REG_UUNSPEC"),
        (REG_UUNPORT, "REG_UUNPORT"),
        (REG_ULOCALE, "REG_ULOCALE"),
        (REG_UEMPTYMATCH, "REG_UEMPTYMATCH"),
        (REG_UIMPOSSIBLE, "REG_UIMPOSSIBLE"),
        (REG_USHORTEST, "REG_USHORTEST"),
    ];

    // First, the number of subexpressions.
    let mut elems = vec![Some(cpattern.re_nsub.to_string())];

    // Report the state of each info bit.
    for &(bit, text) in INFONAMES {
        if cpattern.re_info & bit != 0 {
            if flags.info & bit != 0 {
                elems.push(Some(text.to_string()));
            } else {
                elems.push(Some(format!("unexpected {text}!")));
            }
        } else if flags.info & bit != 0 {
            elems.push(Some(format!("missing {text}!")));
        }
    }
    elems
}

/// The array of the match `next_match`: the text of each subpattern, or its
/// place when the indices flag is set.
fn build_test_match_result(
    matchctx: &TestRegexCtx,
    wide_str: &[Chr],
    next_match: usize,
) -> Vec<Option<String>> {
    let indices = matchctx.re_flags.indices;
    // Tcl reports the last character of a match, not the character after
    // it.
    let place = |so: isize, eo: isize| format!("{so} {}", if so < 0 { eo } else { eo - 1 });

    let first = next_match * matchctx.npatterns * 2;
    let locs = &matchctx.match_locs[first..first + matchctx.npatterns * 2];
    let mut elems = Vec::with_capacity(matchctx.npatterns + 1);
    for loc in locs.chunks_exact(2) {
        let (so, eo) = (loc[0], loc[1]);
        if indices {
            elems.push(Some(place(so, eo)));
        } else if so < 0 || eo < 0 {
            elems.push(None);
        } else {
            let substring = wide_str[so as usize..eo as usize]
                .iter()
                .map(|&c| char::from_u32(c).expect("the subject has characters"))
                .collect();
            elems.push(Some(substring));
        }
    }

    // In EXPECT indices mode, also report the "details".
    if indices && matchctx.re_flags.cflags & REG_EXPECT != 0 {
        let extend = matchctx.details.rm_extend;
        elems.push(Some(place(extend.rm_so, extend.rm_eo)));
    }
    elems
}
