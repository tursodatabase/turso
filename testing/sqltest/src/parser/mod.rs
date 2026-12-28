pub mod ast;
pub mod lexer;
mod sql_complete;
mod wire;

use ast::*;
use lexer::{SpannedToken, Token, tokenize};
use miette::{Diagnostic, SourceSpan};
use sql_complete::count_sql_statements;
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;

const SQLSTATE_PLACEMENT_ERROR: &str =
    "@sqlstate must come directly before an `expect error` block";

/// Helper enum for parsing test, snapshot or matrix blocks with decorators
enum TestOrSnapshot {
    Test(TestCase),
    Snapshot(SnapshotCase),
    Matrix(MatrixCase),
    Setup(String, Setup),
}

/// A check that a caller of [`parse_with_lint`] runs on each test of a parsed
/// file. It returns the message of a broken rule.
pub(crate) type TestLint<'a> = &'a (dyn Fn(&TestFile, &TestCase) -> Result<(), String> + Sync);

/// Parse a `.sqltest` file from source. A test with `@compat-gap` is an error:
/// gap tests need the gap lints, which [`parse_with_lint`] runs.
pub fn parse(input: &str) -> Result<TestFile, ParseError> {
    parse_with_lint(input, &reject_compat_gap)
}

/// Parse a `.sqltest` file from source and run `lint` on each test. A lint
/// error points at the name of the test.
pub(crate) fn parse_with_lint(input: &str, lint: TestLint<'_>) -> Result<TestFile, ParseError> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let file = parser.parse()?;
    for test in &file.tests {
        if let Err(message) = lint(&file, test) {
            return Err(ParseError::ValidationError {
                message: format!("test '{}': {message}", test.name),
                span: Some(SourceSpan::new(
                    test.name_span.start.into(),
                    test.name_span.len(),
                )),
                help: None,
            });
        }
    }
    Ok(file)
}

/// The lint of [`parse`]: a `@compat-gap` test is an error.
pub(crate) fn reject_compat_gap(_file: &TestFile, test: &TestCase) -> Result<(), String> {
    match test.gap {
        Some(_) => Err(
            "a @compat-gap test needs the gap lints: run sqltest with --compat-gaps".to_string(),
        ),
        None => Ok(()),
    }
}

fn eval_block_macro_count(expr: &str) -> Result<usize, String> {
    let expr = expr
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>();

    if expr == "expr_depth_limit" {
        return Ok(turso_parser::MAX_EXPR_DEPTH);
    }

    if let Some(rest) = expr.strip_prefix("expr_depth_limit+") {
        let delta = rest
            .parse::<usize>()
            .map_err(|_| format!("invalid repeat count expression: {expr}"))?;
        return Ok(turso_parser::MAX_EXPR_DEPTH + delta);
    }

    if let Some(rest) = expr.strip_prefix("expr_depth_limit-") {
        let delta = rest
            .parse::<usize>()
            .map_err(|_| format!("invalid repeat count expression: {expr}"))?;
        return turso_parser::MAX_EXPR_DEPTH
            .checked_sub(delta)
            .ok_or_else(|| format!("repeat count underflow in expression: {expr}"));
    }

    expr.parse::<usize>()
        .map_err(|_| format!("invalid repeat count expression: {expr}"))
}

fn expand_block_macros(content: &str) -> Result<String, String> {
    let mut expanded = String::with_capacity(content.len());
    let mut rest = content;

    while let Some(start) = rest.find("{{") {
        expanded.push_str(&rest[..start]);
        let after_start = &rest[start + 2..];
        let Some(end) = after_start.find("}}") else {
            return Err("unterminated block macro".to_string());
        };

        let macro_body = after_start[..end].trim();
        if let Some(args) = macro_body.strip_prefix("repeat:") {
            let mut parts = args.splitn(2, ':');
            let count_expr = parts
                .next()
                .ok_or_else(|| "repeat macro is missing a count".to_string())?;
            let text = parts
                .next()
                .ok_or_else(|| "repeat macro is missing text to repeat".to_string())?;
            expanded.push_str(&text.repeat(eval_block_macro_count(count_expr)?));
        } else {
            expanded.push_str(&eval_block_macro_count(macro_body)?.to_string());
        }

        rest = &after_start[end + 2..];
    }

    expanded.push_str(rest);
    Ok(expanded)
}

struct Parser {
    tokens: Vec<SpannedToken>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<SpannedToken>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn parse(&mut self) -> Result<TestFile, ParseError> {
        let mut databases = Vec::new();
        let mut setups = HashMap::new();
        let mut tests = Vec::new();
        let mut snapshots = Vec::new();
        let mut matrices = Vec::new();
        let mut global_skip = Vec::new();
        let mut global_requires = Vec::new();
        let mut verify_materialized_views = false;

        while !self.is_at_end() {
            self.skip_newlines_and_comments();

            if self.is_at_end() {
                break;
            }

            match self.peek() {
                Some(Token::AtDatabase) => {
                    databases.push(self.parse_database()?);
                }
                // Global @skip-file or @skip-file-if: applies to all tests in the file
                Some(Token::AtSkipFile) => {
                    global_skip.push(self.parse_global_skip()?);
                }
                Some(Token::AtSkipFileIf) => {
                    global_skip.push(self.parse_global_skip_if()?);
                }
                // Global @requires-file: applies to all tests in the file
                Some(Token::AtRequiresFile) => {
                    global_requires.push(self.parse_global_requires()?);
                }
                Some(Token::AtVerifyMaterializedViews) => {
                    if verify_materialized_views {
                        return Err(self
                            .error("duplicate @verify-materialized-views directive".to_string()));
                    }
                    self.advance();
                    verify_materialized_views = true;
                }
                Some(Token::Setup) => {
                    let (name, setup) = self.parse_setup(None)?;
                    self.add_setup(&mut setups, name, setup)?;
                }
                Some(
                    Token::AtSetup
                    | Token::AtSkip
                    | Token::AtSkipIf
                    | Token::AtRequires
                    | Token::AtBackend
                    | Token::AtCrossCheckIntegrity
                    | Token::AtSqliteReference
                    | Token::AtGap
                    | Token::AtIssue
                    | Token::AtWire(_)
                    | Token::AtParams(_)
                    | Token::AtStartup(_)
                    | Token::AtVar
                    | Token::Test
                    | Token::Snapshot
                    | Token::SnapshotEqp
                    | Token::Matrix,
                ) => {
                    // Could be test, snapshot or matrix with decorators
                    let item = self.parse_test_or_snapshot()?;
                    match item {
                        TestOrSnapshot::Test(t) => tests.push(t),
                        TestOrSnapshot::Snapshot(s) => snapshots.push(s),
                        TestOrSnapshot::Matrix(m) => matrices.push(m),
                        TestOrSnapshot::Setup(name, setup) => {
                            self.add_setup(&mut setups, name, setup)?
                        }
                    }
                }
                Some(Token::AtSqlstate) => {
                    return Err(self.error(SQLSTATE_PLACEMENT_ERROR.to_string()));
                }
                Some(token) => {
                    return Err(self.error(format!("unexpected token: {token}")));
                }
                None => break,
            }
        }

        let test_file = TestFile {
            databases,
            verify_materialized_views,
            setups,
            tests,
            snapshots,
            matrices,
            global_skip,
            global_requires,
        };

        self.validate(&test_file)?;

        Ok(test_file)
    }

    fn parse_database(&mut self) -> Result<DatabaseConfig, ParseError> {
        self.expect_token(Token::AtDatabase)?;

        match self.peek() {
            Some(Token::Memory) => {
                self.advance();
                Ok(DatabaseConfig {
                    location: DatabaseLocation::Memory,
                    readonly: false,
                })
            }
            Some(Token::TempFile) => {
                self.advance();
                Ok(DatabaseConfig {
                    location: DatabaseLocation::TempFile,
                    readonly: false,
                })
            }
            Some(Token::Default) => {
                self.advance();
                Ok(DatabaseConfig {
                    location: DatabaseLocation::Default,
                    readonly: true,
                })
            }
            Some(Token::DefaultNoRowidAlias) => {
                self.advance();
                Ok(DatabaseConfig {
                    location: DatabaseLocation::DefaultNoRowidAlias,
                    readonly: true,
                })
            }
            Some(Token::Path(path)) => {
                let path = path.clone();
                self.advance();

                let readonly = if matches!(self.peek(), Some(Token::Readonly)) {
                    self.advance();
                    true
                } else {
                    false
                };

                Ok(DatabaseConfig {
                    location: DatabaseLocation::Path(PathBuf::from(path)),
                    readonly,
                })
            }
            Some(token) => Err(self.error(format!(
                "expected database specifier (:memory:, :temp:, :default:, :default-no-rowidalias:, or path), got {token}"
            ))),
            None => Err(self.error("expected database specifier, got EOF".to_string())),
        }
    }

    fn parse_global_skip(&mut self) -> Result<ast::Skip, ParseError> {
        self.expect_token(Token::AtSkipFile)?;
        let reason = self.expect_string()?;
        Ok(ast::Skip {
            reason,
            condition: None,
        })
    }

    fn parse_global_skip_if(&mut self) -> Result<ast::Skip, ParseError> {
        self.expect_token(Token::AtSkipFileIf)?;
        let condition = self.parse_skip_condition()?;
        let reason = self.expect_string()?;
        Ok(ast::Skip {
            reason,
            condition: Some(condition),
        })
    }

    fn parse_global_requires(&mut self) -> Result<ast::Requirement, ParseError> {
        self.expect_token(Token::AtRequiresFile)?;
        let capability = self.parse_capability()?;
        let reason = self.expect_string()?;
        Ok(ast::Requirement { capability, reason })
    }

    fn add_setup(
        &self,
        setups: &mut HashMap<String, Setup>,
        name: String,
        setup: Setup,
    ) -> Result<(), ParseError> {
        if setups.contains_key(&name) {
            return Err(self.error(format!("duplicate setup name: {name}")));
        }
        setups.insert(name, setup);
        Ok(())
    }

    fn parse_setup(&mut self, backend: Option<Backend>) -> Result<(String, Setup), ParseError> {
        self.expect_token(Token::Setup)?;

        let name = self.expect_identifier()?;
        let sql = self.expect_block_content()?.trim().to_string();

        Ok((name, Setup { sql, backend }))
    }

    fn parse_test_or_snapshot(&mut self) -> Result<TestOrSnapshot, ParseError> {
        let mut test_setups = Vec::new();
        let mut skip = vec![];
        let mut backend = None;
        let mut requires = Vec::new();
        let mut cross_check_integrity = false;
        let mut sqlite_reference = false;
        let mut matrix_vars: Vec<MatrixVar> = Vec::new();
        let mut gap: Option<String> = None;
        let mut issue: Option<u64> = None;
        let mut wire: Option<String> = None;
        let mut wire_params: Option<Vec<String>> = None;
        let mut wire_startup: Option<Vec<(String, String)>> = None;

        // Parse decorators
        loop {
            match self.peek() {
                Some(Token::AtVar) => {
                    self.advance();
                    let name = self.expect_identifier()?;
                    if matrix_vars.iter().any(|v| v.name == name) {
                        return Err(self.error(format!("duplicate @var name: {name}")));
                    }
                    let content = self.expect_block_content()?;
                    let values: Vec<String> =
                        content.split('|').map(|v| v.trim().to_string()).collect();
                    matrix_vars.push(MatrixVar { name, values });
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtSetup) => {
                    let at_setup_span_start = self.current_span().start;
                    self.advance();
                    let (setup_name, name_span) = self.expect_identifier_with_span()?;
                    test_setups.push(SetupRef {
                        name: setup_name,
                        span: at_setup_span_start..name_span.end,
                    });
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtSkip) => {
                    self.advance();
                    let reason = self.expect_string()?;
                    skip.push(ast::Skip {
                        reason,
                        condition: None,
                    });
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtSkipIf) => {
                    self.advance();
                    let condition = self.parse_skip_condition()?;
                    let reason = self.expect_string()?;
                    skip.push(ast::Skip {
                        reason,
                        condition: Some(condition),
                    });
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtRequires) => {
                    self.advance();
                    let capability = self.parse_capability()?;
                    let reason = self.expect_string()?;
                    requires.push(ast::Requirement { capability, reason });
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtBackend) => {
                    self.advance();
                    let backend_name = self.expect_identifier()?;
                    backend = Some(
                        backend_name
                            .parse::<ast::Backend>()
                            .map_err(|e| self.error(e))?,
                    );
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtCrossCheckIntegrity) => {
                    self.advance();
                    cross_check_integrity = true;
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtSqliteReference) => {
                    self.advance();
                    sqlite_reference = true;
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtGap) => {
                    self.advance();
                    if gap.is_some() {
                        return Err(self.error("a test takes one @compat-gap label".to_string()));
                    }
                    gap = Some(self.expect_string()?);
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtIssue) => {
                    self.advance();
                    if issue.is_some() {
                        return Err(self.error("a test takes one @issue number".to_string()));
                    }
                    issue = Some(self.expect_issue_number()?);
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtWire(arg)) => {
                    let arg = arg.clone();
                    if wire.is_some() {
                        return Err(self.error("a test takes one @wire".to_string()));
                    }
                    if !arg.is_empty() && arg != "messages" {
                        return Err(self.error(format!(
                            "@wire takes no argument or `messages`, got `{arg}`"
                        )));
                    }
                    self.advance();
                    wire = Some(arg);
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtParams(arg)) => {
                    let parsed = wire::parse_params(arg).map_err(|e| self.error(e))?;
                    if wire_params.replace(parsed).is_some() {
                        return Err(self.error("a test takes one @params".to_string()));
                    }
                    self.advance();
                    self.skip_newlines_and_comments();
                }
                Some(Token::AtStartup(arg)) => {
                    let parsed = wire::parse_startup(arg).map_err(|e| self.error(e))?;
                    if wire_startup.replace(parsed).is_some() {
                        return Err(self.error("a test takes one @startup".to_string()));
                    }
                    self.advance();
                    self.skip_newlines_and_comments();
                }
                _ => break,
            }
        }

        if gap.is_some() && !matches!(self.peek(), Some(Token::Test)) {
            return Err(self.error("@compat-gap is only valid before a test".to_string()));
        }
        if issue.is_some() && !matches!(self.peek(), Some(Token::Test)) {
            return Err(self.error("@issue is only valid before a test".to_string()));
        }
        if wire.is_some() && !matches!(self.peek(), Some(Token::Test)) {
            return Err(self.error("@wire is only valid before a test".to_string()));
        }
        if wire.is_none() && (wire_params.is_some() || wire_startup.is_some()) {
            return Err(self.error("@params and @startup need @wire".to_string()));
        }
        if issue.is_some() && gap.is_some() {
            return Err(self.error(
                "a test cannot have both @issue and @compat-gap: a gap records a difference \
                 from PostgreSQL, an issue records a bug that a fix removes"
                    .to_string(),
            ));
        }
        // Now check if it's a test, snapshot or matrix
        if !matrix_vars.is_empty() && !matches!(self.peek(), Some(Token::Matrix)) {
            return Err(self.error("@var decorators are only valid before a matrix".to_string()));
        }
        match self.peek() {
            Some(Token::Setup) => {
                if !test_setups.is_empty()
                    || !skip.is_empty()
                    || !requires.is_empty()
                    || cross_check_integrity
                    || sqlite_reference
                {
                    return Err(
                        self.error("only @backend can come before a setup block".to_string())
                    );
                }
                let (name, setup) = self.parse_setup(backend)?;
                Ok(TestOrSnapshot::Setup(name, setup))
            }
            Some(Token::Matrix) => {
                if sqlite_reference {
                    return Err(self.error("@sqlite-reference requires a snapshot".to_string()));
                }
                self.advance();
                let (name, name_span) = self.expect_identifier_with_span()?;
                let sql_template = self.expect_block_content()?.trim().to_string();

                self.skip_newlines_and_comments();

                if matches!(self.peek(), Some(Token::Expect)) {
                    return Err(self.error(
                        "matrix cases take no expect blocks — every expansion is \
                         verified against the bundled SQLite oracle at run time"
                            .to_string(),
                    ));
                }
                if matrix_vars.is_empty() {
                    return Err(self.error("matrix requires at least one @var".to_string()));
                }

                Ok(TestOrSnapshot::Matrix(MatrixCase {
                    name,
                    name_span,
                    sql_template,
                    vars: matrix_vars,
                    modifiers: CaseModifiers {
                        setups: test_setups,
                        skip,
                        backend,
                        requires,
                        cross_check_integrity,
                    },
                }))
            }
            Some(Token::Snapshot | Token::SnapshotEqp) => {
                let eqp_only = matches!(self.peek(), Some(Token::SnapshotEqp));
                self.advance();
                let (name, name_span) = self.expect_identifier_with_span()?;
                let sql = self.expect_block_content()?.trim().to_string();

                self.skip_newlines_and_comments();

                Ok(TestOrSnapshot::Snapshot(SnapshotCase {
                    name,
                    name_span,
                    sql,
                    eqp_only,
                    sqlite_reference,
                    modifiers: CaseModifiers {
                        setups: test_setups,
                        skip,
                        backend,
                        requires,
                        cross_check_integrity,
                    },
                }))
            }
            Some(Token::Test) => {
                if sqlite_reference {
                    return Err(self.error("@sqlite-reference requires a snapshot".to_string()));
                }
                // Parse test as before
                self.expect_token(Token::Test)?;
                let (name, name_span) = self.expect_identifier_with_span()?;
                let sql = self.expect_block_content()?.trim().to_string();
                let wire = match wire {
                    Some(arg) => Some(WireTest {
                        steps: wire::parse_body(&sql).map_err(|e| self.error(e))?,
                        show_messages: arg == "messages",
                        params: wire_params.unwrap_or_default(),
                        startup: wire_startup.unwrap_or_default(),
                    }),
                    None => None,
                };

                self.skip_newlines_and_comments();

                // Parse expect blocks (at least one required, with optional backend-specific overrides)
                let mut default_expectation: Option<Expectation> = None;
                let mut overrides: HashMap<ast::Backend, Expectation> = HashMap::new();

                while matches!(self.peek(), Some(Token::Expect | Token::AtSqlstate)) {
                    let sqlstate = self.parse_sqlstate_directive()?;
                    self.expect_token(Token::Expect)?;

                    // Check for backend qualifier: expect @js { ... }
                    let backend_qualifier =
                        if let Some(Token::AtIdentifier(backend_name)) = self.peek() {
                            let backend_name = backend_name.clone();
                            self.advance();
                            let b = backend_name
                                .parse::<ast::Backend>()
                                .map_err(|e| self.error(e))?;
                            Some(b)
                        } else {
                            None
                        };

                    let expectation = self.parse_expectation(sqlstate)?;
                    if let Expectation::AbnormalEnd(end) = expectation {
                        self.check_abnormal_end_block(end, backend_qualifier, issue)?;
                    }

                    if let Some(b) = backend_qualifier {
                        if overrides.contains_key(&b) {
                            return Err(
                                self.error(format!("duplicate expect block for backend '{b}'"))
                            );
                        }
                        overrides.insert(b, expectation);
                    } else {
                        if default_expectation.is_some() {
                            return Err(
                                self.error("multiple default expect blocks (use @backend qualifier for backend-specific expectations)".to_string()),
                            );
                        }
                        default_expectation = Some(expectation);
                    }

                    self.skip_newlines_and_comments();
                }

                // Validate at least one default expectation
                let default = default_expectation.ok_or_else(|| {
                    self.error(
                        "at least one default expect block (without @backend qualifier) is required"
                            .to_string(),
                    )
                })?;

                Ok(TestOrSnapshot::Test(TestCase {
                    name,
                    name_span,
                    sql,
                    expectations: Expectations { default, overrides },
                    gap,
                    issue,
                    wire,
                    modifiers: CaseModifiers {
                        setups: test_setups,
                        skip,
                        backend,
                        requires,
                        cross_check_integrity,
                    },
                }))
            }
            Some(Token::AtSqlstate) => Err(self.error(SQLSTATE_PLACEMENT_ERROR.to_string())),
            Some(token) => Err(self.error(format!(
                "expected 'test', 'snapshot' or 'matrix' after decorators, got {token}"
            ))),
            None => Err(self.error(
                "expected 'test', 'snapshot' or 'matrix' after decorators, got EOF".to_string(),
            )),
        }
    }

    /// Parses an optional `@sqlstate <code>` line before an `expect` block.
    fn parse_sqlstate_directive(&mut self) -> Result<Option<String>, ParseError> {
        if !matches!(self.peek(), Some(Token::AtSqlstate)) {
            return Ok(None);
        }
        self.advance();
        let code = self.expect_sqlstate_code()?;
        self.skip_newlines_and_comments();
        if !matches!(self.peek(), Some(Token::Expect)) {
            return Err(self.error(SQLSTATE_PLACEMENT_ERROR.to_string()));
        }
        Ok(Some(code))
    }

    fn expect_issue_number(&mut self) -> Result<u64, ParseError> {
        let word = match self.peek() {
            Some(Token::DigitWord(word)) => word.clone(),
            Some(token) => {
                return Err(self.error(format!(
                    "expected a positive issue number after @issue, got {token}"
                )));
            }
            None => {
                return Err(self
                    .error("expected a positive issue number after @issue, got EOF".to_string()));
            }
        };
        match word.parse::<u64>() {
            Ok(number) if number > 0 => {
                self.advance();
                Ok(number)
            }
            _ => Err(self.error(format!(
                "invalid issue number '{word}': an issue number is a positive integer"
            ))),
        }
    }

    fn expect_sqlstate_code(&mut self) -> Result<String, ParseError> {
        let code = match self.peek() {
            Some(Token::DigitWord(code) | Token::Identifier(code)) => code.clone(),
            Some(token) => {
                return Err(self.error(format!("expected a SQLSTATE after @sqlstate, got {token}")));
            }
            None => {
                return Err(self.error("expected a SQLSTATE after @sqlstate, got EOF".to_string()));
            }
        };
        let is_sqlstate = code.len() == 5
            && code
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase());
        if !is_sqlstate {
            return Err(self.error(format!(
                "invalid SQLSTATE '{code}': a SQLSTATE has 5 characters, each 0-9 or A-Z"
            )));
        }
        self.advance();
        Ok(code)
    }

    fn parse_expectation(&mut self, sqlstate: Option<String>) -> Result<Expectation, ParseError> {
        if sqlstate.is_some() && !matches!(self.peek(), Some(Token::Error)) {
            return Err(self.error(SQLSTATE_PLACEMENT_ERROR.to_string()));
        }
        match self.peek() {
            Some(Token::Error) => {
                self.advance();
                let content = self.expect_block_content()?.trim().to_string();
                let pattern = if content.is_empty() {
                    None
                } else {
                    Some(content)
                };
                Ok(Expectation::Error { sqlstate, pattern })
            }
            Some(Token::Pattern) => {
                self.advance();
                let content = self.expect_block_content()?.trim().to_string();
                Ok(Expectation::Pattern(content))
            }
            Some(Token::Unordered) => {
                self.advance();
                let content = self.expect_block_content()?;
                // Trim each line to handle indentation in expect blocks
                let rows = content
                    .trim()
                    .lines()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                Ok(Expectation::Unordered(rows))
            }
            Some(Token::Raw) => {
                self.advance();
                let content = self.expect_block_content()?;
                // Raw mode: preserve whitespace exactly
                let rows = content.split('\n').map(|s| s.to_string()).collect();
                Ok(Expectation::Exact(rows))
            }
            Some(Token::BlockContent(_)) => {
                let content = self.expect_block_content()?;
                // Trim each line for indentation, but preserve empty lines (for NULL values)
                let rows = content.split('\n').map(|s| s.trim().to_string()).collect();
                Ok(Expectation::Exact(rows))
            }
            Some(Token::Identifier(word)) if word == "crash" || word == "hang" => {
                let end = if word == "crash" {
                    ast::AbnormalEnd::Crash
                } else {
                    ast::AbnormalEnd::Hang
                };
                let word = word.clone();
                self.advance();
                if matches!(self.peek(), Some(Token::BlockContent(_)))
                    && !self.expect_block_content()?.trim().is_empty()
                {
                    return Err(self.error(format!(
                        "an `expect {word}` block must be empty: it records no output"
                    )));
                }
                Ok(Expectation::AbnormalEnd(end))
            }
            Some(token) => {
                Err(self.error(format!("expected expect modifier or block, got {token}")))
            }
            None => Err(self.error("expected expect block, got EOF".to_string())),
        }
    }

    /// Rejects an `expect crash` or `expect hang` block where it has no
    /// meaning. Such a block records how Turso ends today, so only an override
    /// of an `@issue` test for a backend that runs Turso can have it.
    fn check_abnormal_end_block(
        &self,
        end: ast::AbnormalEnd,
        backend: Option<ast::Backend>,
        issue: Option<u64>,
    ) -> Result<(), ParseError> {
        let word = match end {
            ast::AbnormalEnd::Crash => "crash",
            ast::AbnormalEnd::Hang => "hang",
        };
        let Some(backend) = backend else {
            return Err(self.error(format!(
                "`expect {word}` needs a backend, for example `expect @rust {word}`: the default \
                 block of an @issue test is the correct answer"
            )));
        };
        if matches!(backend, ast::Backend::Sqlite | ast::Backend::Postgres) {
            return Err(self.error(format!(
                "`expect @{backend} {word}` is not valid: the {backend} backend runs a reference \
                 engine, and a {word} block records how Turso ends"
            )));
        }
        if issue.is_none() {
            return Err(self.error(format!(
                "`expect @{backend} {word}` needs @issue: only an issue test records that Turso \
                 crashes or hangs"
            )));
        }
        Ok(())
    }

    fn parse_skip_condition(&mut self) -> Result<ast::SkipCondition, ParseError> {
        match self.peek() {
            Some(Token::Mvcc) => {
                self.advance();
                Ok(ast::SkipCondition::Mvcc)
            }
            Some(Token::Sqlite) => {
                self.advance();
                Ok(ast::SkipCondition::Sqlite)
            }
            Some(Token::Identifier(name)) if name == "postgres" => {
                self.advance();
                Ok(ast::SkipCondition::Postgres)
            }
            Some(Token::Identifier(name)) if name == "debug" => {
                self.advance();
                Ok(ast::SkipCondition::Debug)
            }
            Some(token) => Err(self.error(format!(
                "expected skip condition (mvcc, sqlite, postgres, debug), got {token}"
            ))),
            None => Err(self.error("expected skip condition, got EOF".to_string())),
        }
    }

    fn parse_capability(&mut self) -> Result<ast::Capability, ParseError> {
        match self.peek() {
            Some(Token::Trigger) => {
                self.advance();
                Ok(ast::Capability::Trigger)
            }
            Some(Token::Strict) => {
                self.advance();
                Ok(ast::Capability::Strict)
            }
            Some(Token::MaterializedViews) => {
                self.advance();
                Ok(ast::Capability::MaterializedViews)
            }
            Some(Token::CustomTypes) => {
                self.advance();
                Ok(ast::Capability::CustomTypes)
            }
            Some(Token::IndexMethod) => {
                self.advance();
                Ok(ast::Capability::IndexMethod)
            }
            Some(token) => Err(self.error(format!(
                "expected capability (trigger, strict, materialized_views, custom_types, index_method), got {token}"
            ))),
            None => Err(self.error("expected capability, got EOF".to_string())),
        }
    }

    fn expect_block_content(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Some(Token::BlockContent(content)) => {
                let content = content.clone();
                self.advance();
                expand_block_macros(&content).map_err(|message| self.error(message))
            }
            Some(token) => Err(self.error(format!("expected block {{...}}, got {token}"))),
            None => Err(self.error("expected block, got EOF".to_string())),
        }
    }

    fn expect_token(&mut self, expected: Token) -> Result<(), ParseError> {
        match self.peek() {
            Some(token) if std::mem::discriminant(token) == std::mem::discriminant(&expected) => {
                self.advance();
                Ok(())
            }
            Some(token) => Err(self.error(format!("expected {expected}, got {token}"))),
            None => Err(self.error(format!("expected {expected}, got EOF"))),
        }
    }

    fn expect_identifier(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Some(Token::Identifier(name)) => {
                let name = name.clone();
                self.advance();
                Ok(name)
            }
            Some(token) => Err(self.error(format!("expected identifier, got {token}"))),
            None => Err(self.error("expected identifier, got EOF".to_string())),
        }
    }

    fn expect_identifier_with_span(&mut self) -> Result<(String, Range<usize>), ParseError> {
        match self.peek() {
            Some(Token::Identifier(name)) => {
                let name = name.clone();
                let span = self.current_span();
                self.advance();
                Ok((name, span))
            }
            Some(token) => Err(self.error(format!("expected identifier, got {token}"))),
            None => Err(self.error("expected identifier, got EOF".to_string())),
        }
    }

    fn expect_string(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Some(Token::String(s)) => {
                let s = s.clone();
                self.advance();
                Ok(s)
            }
            Some(token) => Err(self.error(format!("expected string, got {token}"))),
            None => Err(self.error("expected string, got EOF".to_string())),
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos).map(|t| &t.token)
    }

    fn current_span(&self) -> Range<usize> {
        self.tokens
            .get(self.pos)
            .map(|t| t.span.clone())
            .unwrap_or(0..0)
    }

    fn advance(&mut self) {
        if !self.is_at_end() {
            self.pos += 1;
        }
    }

    fn is_at_end(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn skip_newlines_and_comments(&mut self) {
        while matches!(self.peek(), Some(Token::Newline | Token::Comment(_))) {
            self.advance();
        }
    }

    fn error(&self, message: String) -> ParseError {
        let span = self
            .tokens
            .get(self.pos)
            .map(|token| SourceSpan::new(token.span.start.into(), token.span.len()));

        ParseError::SyntaxError {
            message,
            span,
            help: None,
        }
    }

    fn validate(&self, file: &TestFile) -> Result<(), ParseError> {
        // Rule 1: At least one database required
        if file.databases.is_empty() {
            return Err(ParseError::ValidationError {
                message: "at least one @database declaration is required".to_string(),
                span: None,
                help: Some(
                    "Add a @database directive at the top of the file, e.g.: @database :memory:"
                        .to_string(),
                ),
            });
        }

        // Rule 2: Cannot mix readonly and writable databases
        let has_readonly = file.databases.iter().any(|db| db.readonly);
        let has_writable = file.databases.iter().any(|db| !db.readonly);

        if has_readonly && has_writable {
            return Err(ParseError::ValidationError {
                message: "cannot mix readonly and writable databases in the same file".to_string(),
                span: None,
                help: Some(
                    "Use either all readonly databases or all writable databases".to_string(),
                ),
            });
        }

        // Rule 3: Setup blocks not allowed in readonly database files
        if has_readonly && !file.setups.is_empty() {
            return Err(ParseError::ValidationError {
                message: "setup blocks are not allowed in readonly database files".to_string(),
                span: None,
                help: Some("Remove setup blocks or use a writable database".to_string()),
            });
        }

        // Rule 3b: Connections of one test, and a reopened database, share a database file
        let all_temp = file
            .databases
            .iter()
            .all(|db| matches!(db.location, DatabaseLocation::TempFile));
        if !all_temp
            && let Some(test) = file
                .tests
                .iter()
                .find(|t| crate::backends::needs_shared_file(&t.sql))
        {
            return Err(ParseError::ValidationError {
                message: format!(
                    "test '{}' uses @conn or @reopen, which need a database file",
                    test.name
                ),
                span: None,
                help: Some("Declare only `@database :temp:` in this file".to_string()),
            });
        }

        // Rule 4: All referenced setup names must exist (for tests and snapshots)
        for test in &file.tests {
            for setup_ref in &test.modifiers.setups {
                if !file.setups.contains_key(&setup_ref.name) {
                    let available: Vec<_> = file.setups.keys().collect();
                    let help = if available.is_empty() {
                        "No setup blocks are defined in this file".to_string()
                    } else {
                        format!(
                            "Available setups: {}",
                            available
                                .iter()
                                .map(|s| s.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    };
                    return Err(ParseError::ValidationError {
                        message: format!(
                            "test '{}' references undefined setup '{}'",
                            test.name, setup_ref.name
                        ),
                        span: Some(SourceSpan::new(
                            setup_ref.span.start.into(),
                            setup_ref.span.len(),
                        )),
                        help: Some(help),
                    });
                }
            }
        }

        // Rule 4b: All referenced setup names must exist for snapshots
        for snapshot in &file.snapshots {
            for setup_ref in &snapshot.modifiers.setups {
                if !file.setups.contains_key(&setup_ref.name) {
                    let available: Vec<_> = file.setups.keys().collect();
                    let help = if available.is_empty() {
                        "No setup blocks are defined in this file".to_string()
                    } else {
                        format!(
                            "Available setups: {}",
                            available
                                .iter()
                                .map(|s| s.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    };
                    return Err(ParseError::ValidationError {
                        message: format!(
                            "snapshot '{}' references undefined setup '{}'",
                            snapshot.name, setup_ref.name
                        ),
                        span: Some(SourceSpan::new(
                            setup_ref.span.start.into(),
                            setup_ref.span.len(),
                        )),
                        help: Some(help),
                    });
                }
            }
        }

        // Rule 5: Test names must be unique
        let mut seen_names: std::collections::HashMap<&str, Range<usize>> =
            std::collections::HashMap::new();
        for test in &file.tests {
            if let Some(first_span) = seen_names.get(test.name.as_str()) {
                return Err(ParseError::ValidationError {
                    message: format!("duplicate test name: {}", test.name),
                    span: Some(SourceSpan::new(
                        test.name_span.start.into(),
                        test.name_span.len(),
                    )),
                    help: Some(format!("First defined at offset {}", first_span.start)),
                });
            }
            seen_names.insert(&test.name, test.name_span.clone());
        }

        // Rule 6: Snapshot names must be unique
        let mut seen_snapshot_names: std::collections::HashMap<&str, Range<usize>> =
            std::collections::HashMap::new();
        for snapshot in &file.snapshots {
            if let Some(first_span) = seen_snapshot_names.get(snapshot.name.as_str()) {
                return Err(ParseError::ValidationError {
                    message: format!("duplicate snapshot name: {}", snapshot.name),
                    span: Some(SourceSpan::new(
                        snapshot.name_span.start.into(),
                        snapshot.name_span.len(),
                    )),
                    help: Some(format!("First defined at offset {}", first_span.start)),
                });
            }
            seen_snapshot_names.insert(&snapshot.name, snapshot.name_span.clone());
        }

        // Rule 8: Matrix invariants — unique names, defined setups, every
        // variable both non-empty and actually referenced by the template,
        // no unknown $vars, and a sane expansion count.
        let mut seen_matrix_names: std::collections::HashMap<&str, Range<usize>> =
            std::collections::HashMap::new();
        for matrix in &file.matrices {
            let err = |message: String, help: Option<String>| ParseError::ValidationError {
                message,
                span: Some(SourceSpan::new(
                    matrix.name_span.start.into(),
                    matrix.name_span.len(),
                )),
                help,
            };
            if seen_matrix_names
                .insert(&matrix.name, matrix.name_span.clone())
                .is_some()
            {
                return Err(err(format!("duplicate matrix name: {}", matrix.name), None));
            }
            for setup_ref in &matrix.modifiers.setups {
                if !file.setups.contains_key(&setup_ref.name) {
                    return Err(err(
                        format!(
                            "matrix '{}' references undefined setup '{}'",
                            matrix.name, setup_ref.name
                        ),
                        None,
                    ));
                }
            }
            for var in &matrix.vars {
                if var.values.iter().all(|v| v.is_empty()) {
                    return Err(err(
                        format!(
                            "matrix '{}' variable '{}' has no non-empty values",
                            matrix.name, var.name
                        ),
                        Some("List values separated by | inside the @var block".to_string()),
                    ));
                }
                if !matrix.sql_template.contains(&format!("${}", var.name)) {
                    return Err(err(
                        format!(
                            "matrix '{}' variable '{}' is never referenced in the SQL template",
                            matrix.name, var.name
                        ),
                        Some(format!("Reference it as ${} or remove the @var", var.name)),
                    ));
                }
            }
            // Any $ident left in a fully-substituted template is an unknown
            // variable (values themselves could reintroduce '$', so check
            // the template directly against the declared names).
            let mut rest = matrix.sql_template.as_str();
            while let Some(pos) = rest.find('$') {
                let ident: String = rest[pos + 1..]
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                if !ident.is_empty() && !matrix.vars.iter().any(|v| v.name == ident) {
                    return Err(err(
                        format!(
                            "matrix '{}' references undeclared variable '${ident}'",
                            matrix.name
                        ),
                        Some("Declare it with @var before the matrix".to_string()),
                    ));
                }
                rest = &rest[pos + 1..];
            }
            const MAX_EXPANSIONS: usize = 20_000;
            let count = matrix.expansion_count();
            if count > MAX_EXPANSIONS {
                return Err(err(
                    format!(
                        "matrix '{}' expands to {count} cases (limit {MAX_EXPANSIONS})",
                        matrix.name
                    ),
                    Some("Split the matrix or reduce variable values".to_string()),
                ));
            }
            let statement_count = count_sql_statements(&matrix.sql_template);
            if statement_count != 1 {
                return Err(err(
                    format!(
                        "matrix '{}' must contain exactly one SQL statement, found {statement_count}",
                        matrix.name
                    ),
                    None,
                ));
            }
        }

        // Rule 7: Snapshots must contain exactly one SQL statement
        for snapshot in &file.snapshots {
            let statement_count = count_sql_statements(&snapshot.sql);
            if statement_count == 0 {
                return Err(ParseError::ValidationError {
                    message: format!("snapshot '{}' contains no SQL statements", snapshot.name),
                    span: Some(SourceSpan::new(
                        snapshot.name_span.start.into(),
                        snapshot.name_span.len(),
                    )),
                    help: Some("Add a SQL statement to the snapshot block".to_string()),
                });
            }
            if statement_count > 1 {
                return Err(ParseError::ValidationError {
                    message: format!(
                        "snapshot '{}' contains {} SQL statements, but only 1 is allowed",
                        snapshot.name, statement_count
                    ),
                    span: Some(SourceSpan::new(
                        snapshot.name_span.start.into(),
                        snapshot.name_span.len(),
                    )),
                    help: Some(
                        "Snapshots can only contain a single SQL statement. Split into multiple snapshot blocks if needed."
                            .to_string(),
                    ),
                });
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, thiserror::Error, Diagnostic)]
pub enum ParseError {
    #[error(transparent)]
    #[diagnostic(transparent)]
    LexerError(#[from] lexer::LexerError),

    #[error("{message}")]
    #[diagnostic(code(sqltest::syntax))]
    SyntaxError {
        message: String,
        #[label("here")]
        span: Option<SourceSpan>,
        #[help]
        help: Option<String>,
    },

    #[error("{message}")]
    #[diagnostic(code(sqltest::validation))]
    ValidationError {
        message: String,
        #[label("here")]
        span: Option<SourceSpan>,
        #[help]
        help: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_file() {
        let input = r#"
@database :memory:

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.databases.len(), 1);
        assert_eq!(file.databases[0].location, DatabaseLocation::Memory);
        assert_eq!(file.tests.len(), 1);
        assert_eq!(file.tests[0].name, "select-1");
    }

    #[test]
    fn test_parse_materialized_view_verification_directive() {
        let input = r#"
@database :memory:
@verify-materialized-views

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert!(file.verify_materialized_views);
    }

    #[test]
    fn test_reject_duplicate_materialized_view_verification_directive() {
        let input = r#"
@database :memory:
@verify-materialized-views
@verify-materialized-views

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let error = parse(input).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate @verify-materialized-views directive")
        );
    }

    #[test]
    fn test_parse_with_setup() {
        let input = r#"
@database :memory:

setup users {
    CREATE TABLE users (id INTEGER);
}

@setup users
test select-users {
    SELECT * FROM users;
}
expect {
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.setups.len(), 1);
        assert!(file.setups.contains_key("users"));
        assert_eq!(file.tests[0].modifiers.setups.len(), 1);
        assert_eq!(file.tests[0].modifiers.setups[0].name, "users");
    }

    #[test]
    fn test_parse_setup_accepts_only_backend_as_decorator() {
        let input = r#"
@database :memory:

@skip "a setup cannot be skipped"
setup users {
    CREATE TABLE users (id INTEGER);
}
"#;

        let err = parse(input).unwrap_err();
        assert!(
            err.to_string()
                .contains("only @backend can come before a setup block"),
            "{err}"
        );
    }

    #[test]
    fn test_expand_expr_depth_macros() {
        let input = r#"
@database :memory:

test expr-depth {
    SELECT 1{{repeat:expr_depth_limit-1: OR 1}};
}
expect error {
    Expression tree is too large \(maximum depth {{expr_depth_limit}}\)
}
"#;

        let file = parse(input).unwrap();
        let test = &file.tests[0];
        assert!(test.sql.starts_with("SELECT 1 OR 1"));
        assert_eq!(
            test.sql.matches(" OR 1").count(),
            turso_parser::MAX_EXPR_DEPTH - 1
        );
        assert_eq!(
            test.expectations.default,
            Expectation::Error {
                sqlstate: None,
                pattern: Some(format!(
                    "Expression tree is too large \\(maximum depth {}\\)",
                    turso_parser::MAX_EXPR_DEPTH
                )),
            }
        );
    }

    #[test]
    fn test_parse_readonly_database() {
        let input = r#"
@database testing/test.db readonly

test select-count {
    SELECT COUNT(*) FROM users;
}
expect {
    100
}
"#;

        let file = parse(input).unwrap();
        assert!(file.databases[0].readonly);
        assert!(matches!(
            file.databases[0].location,
            DatabaseLocation::Path(_)
        ));
    }

    #[test]
    fn test_parse_expect_error() {
        let input = r#"
@database :memory:

test select-error {
    SELECT * FROM nonexistent;
}
expect error {
    no such table
}
"#;

        let file = parse(input).unwrap();
        assert!(matches!(
            file.tests[0].expectations.default,
            Expectation::Error {
                sqlstate: None,
                pattern: Some(_)
            }
        ));
    }

    #[test]
    fn test_parse_expect_pattern() {
        let input = r#"
@database :memory:

test select-random {
    SELECT random();
}
expect pattern {
    ^-?\d+$
}
"#;

        let file = parse(input).unwrap();
        assert!(matches!(
            file.tests[0].expectations.default,
            Expectation::Pattern(_)
        ));
    }

    #[test]
    fn test_parse_skip() {
        let input = r#"
@database :memory:

@skip "known bug"
test buggy {
    SELECT buggy();
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.tests[0].modifiers.skip,
            vec![ast::Skip {
                reason: "known bug".to_string(),
                condition: None,
            }]
        );
    }

    #[test]
    fn test_parse_skip_if_mvcc() {
        let input = r#"
@database :memory:

@skip-if mvcc "total_changes not supported in MVCC"
test total-changes {
    SELECT total_changes();
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.tests[0].modifiers.skip,
            vec![ast::Skip {
                reason: "total_changes not supported in MVCC".to_string(),
                condition: Some(ast::SkipCondition::Mvcc),
            }]
        );
    }

    #[test]
    fn test_parse_skip_if_sqlite() {
        let input = r#"
@database :memory:

@skip-if sqlite "sqlite has different error message"
test sqlite-error {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.tests[0].modifiers.skip,
            vec![ast::Skip {
                reason: "sqlite has different error message".to_string(),
                condition: Some(ast::SkipCondition::Sqlite),
            }]
        );
    }

    #[test]
    fn test_parse_skip_if_postgres() {
        let input = r#"
@database :memory:

@skip-if postgres "EXPLAIN shows the Turso query plan"
test explain-select {
    EXPLAIN SELECT 1;
}
expect {
    0|0|0|SCAN CONSTANT ROW
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.tests[0].modifiers.skip,
            vec![ast::Skip {
                reason: "EXPLAIN shows the Turso query plan".to_string(),
                condition: Some(ast::SkipCondition::Postgres),
            }]
        );
    }

    #[test]
    fn test_parse_postgres_is_still_an_identifier() {
        let input = r#"
@database :memory:

setup postgres {
    CREATE TABLE t (x int);
}

@setup postgres
@backend postgres
test postgres {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert!(file.setups.contains_key("postgres"));
        assert_eq!(file.tests[0].name, "postgres");
        assert_eq!(
            file.tests[0].modifiers.backend,
            Some(ast::Backend::Postgres)
        );
        assert!(matches!(
            file.tests[0].expectations.for_backend(ast::Backend::Postgres),
            Expectation::Exact(rows) if rows == &vec!["1".to_string()]
        ));
    }

    #[test]
    fn test_conn_needs_temp_database() {
        let test = "test t {\n    SELECT 1;\n    @conn other\n    SELECT 2;\n}\nexpect {\n    1\n    2\n}\n";
        let err = parse(&format!("@database :memory:\n\n{test}")).unwrap_err();
        assert!(err.to_string().contains("@conn"), "{err}");
        let reopen =
            "test r {\n    SELECT 1;\n    @reopen\n    SELECT 2;\n}\nexpect {\n    1\n    2\n}\n";
        assert!(parse(&format!("@database :memory:\n\n{reopen}")).is_err());
        assert!(parse(&format!("@database :temp:\n\n{reopen}")).is_ok());
        let file = parse(&format!("@database :temp:\n\n{test}")).unwrap();
        assert_eq!(file.tests.len(), 1);
    }

    #[test]
    fn test_parse_wire_test() {
        let input = "@database :memory:\n\n\
            @wire messages\n@params TimeZone\n@startup application_name=w\n\
            test w {\n    P \"\" \"SELECT $1::int4 \\{\\}\" 23\n    B \"\" \"\" \"42\"\n    E \"\"\n    S\n}\n\
            expect {\n    1\n}\n\
            test plain {\n    SELECT 1;\n}\nexpect {\n    1\n}\n";
        let file = parse(input).unwrap();
        let wire = file.tests[0].wire.as_ref().unwrap();
        assert!(wire.show_messages);
        assert_eq!(wire.params, ["TimeZone"]);
        assert_eq!(
            wire.startup,
            [("application_name".to_string(), "w".to_string())]
        );
        assert_eq!(wire.steps.len(), 4);
        assert!(matches!(
            &wire.steps[0],
            WireStep::Message { tag: b'P', body } if body.starts_with(b"\0SELECT $1::int4 {}\0")
        ));
        assert_eq!(file.tests[1].wire, None);
    }

    #[test]
    fn test_reject_bad_wire_tests() {
        let body = "test w {\n    Q SELECT 1\n}\nexpect {\n    1\n}\n";
        for decorators in [
            "@wire verbose\n",
            "@params TimeZone\n",
            "@wire\n@wire\n",
            "@wire\n@startup database=x\n",
        ] {
            let input = format!("@database :memory:\n\n{decorators}{body}");
            assert!(parse(&input).is_err(), "{decorators}");
        }
        let input = "@database :memory:\n\n@wire\ntest w {\n    P \"\" \"SELECT 1\"\n}\nexpect {\n    1\n}\n";
        let err = parse(input).unwrap_err();
        assert!(err.to_string().contains("`Q` or `S`"), "{err}");
        let input = "@database :memory:\n\n@wire\nsetup s {\n    SELECT 1;\n}\n";
        assert!(parse(input).is_err());
    }

    #[test]
    fn test_parse_expect_raw() {
        // Using explicit string to control whitespace precisely
        // The content "  hello  " has 2 leading and 2 trailing spaces
        let input = "@database :memory:\n\ntest select-spaces {\n    SELECT 1;\n}\nexpect raw {\n  hello  \n}\n";

        let file = parse(input).unwrap();
        // Raw mode preserves leading/trailing whitespace
        assert!(matches!(
            &file.tests[0].expectations.default,
            Expectation::Exact(rows) if rows == &vec!["  hello  ".to_string()]
        ));
    }

    #[test]
    fn test_parse_expect_raw_vs_normal() {
        // Normal mode trims whitespace
        let input_normal = r#"
@database :memory:

test select-1 {
    SELECT 1;
}
expect {
    hello world
}
"#;
        let file_normal = parse(input_normal).unwrap();
        assert!(matches!(
            &file_normal.tests[0].expectations.default,
            Expectation::Exact(rows) if rows == &vec!["hello world".to_string()]
        ));

        // Raw mode preserves whitespace (4 leading spaces, 2 trailing)
        let input_raw = "@database :memory:\n\ntest select-1 {\n    SELECT 1;\n}\nexpect raw {\n    hello world  \n}\n";
        let file_raw = parse(input_raw).unwrap();
        assert!(matches!(
            &file_raw.tests[0].expectations.default,
            Expectation::Exact(rows) if rows == &vec!["    hello world  ".to_string()]
        ));
    }

    #[test]
    fn test_validation_no_database() {
        let input = r#"
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
    }

    #[test]
    fn test_validation_mixed_databases() {
        let input = r#"
@database :memory:
@database testing/test.db readonly

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
    }

    #[test]
    fn test_validation_setup_in_readonly() {
        let input = r#"
@database testing/test.db readonly

setup users {
    CREATE TABLE users (id INTEGER);
}

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
    }

    #[test]
    fn test_validation_undefined_setup() {
        let input = r#"
@database :memory:

@setup nonexistent
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
    }

    #[test]
    fn test_parse_global_skip() {
        let input = r#"
@database :memory:
@skip-file "all tests skipped"

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "all tests skipped".to_string(),
                condition: None,
            }]
        );
        // Per-test skip should be None since we're using global skip
        assert!(file.tests[0].modifiers.skip.is_empty());
    }

    #[test]
    fn test_parse_global_skip_if_mvcc() {
        let input = r#"
@database :memory:
@skip-file-if mvcc "MVCC not supported for this file"

test select-1 {
    SELECT 1;
}
expect {
    1
}

test select-2 {
    SELECT 2;
}
expect {
    2
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "MVCC not supported for this file".to_string(),
                condition: Some(ast::SkipCondition::Mvcc),
            }]
        );
        // All tests should have no per-test skip
        assert!(file.tests[0].modifiers.skip.is_empty());
        assert!(file.tests[1].modifiers.skip.is_empty());
    }

    #[test]
    fn test_parse_global_skip_if_sqlite() {
        let input = r#"
@database :memory:
@skip-file-if sqlite "sqlite backend not supported"

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "sqlite backend not supported".to_string(),
                condition: Some(ast::SkipCondition::Sqlite),
            }]
        );
        assert!(file.tests[0].modifiers.skip.is_empty());
    }

    #[test]
    fn test_parse_global_skip_if_debug() {
        let input = r#"
@database :memory:
@skip-file-if debug "deep queries overflow the stack of a debug build"

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "deep queries overflow the stack of a debug build".to_string(),
                condition: Some(ast::SkipCondition::Debug),
            }]
        );
    }

    #[test]
    fn test_parse_global_skip_if_postgres() {
        let input = r#"
@database :memory:
@skip-file-if postgres "EXPLAIN shows the Turso query plan"

test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "EXPLAIN shows the Turso query plan".to_string(),
                condition: Some(ast::SkipCondition::Postgres),
            }]
        );
    }

    #[test]
    fn test_parse_skip_if_unknown_condition() {
        let input = r#"
@database :memory:

@skip-if mysql "not a skip condition"
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let err = parse(input).unwrap_err();
        assert!(
            err.to_string()
                .contains("expected skip condition (mvcc, sqlite, postgres, debug), got mysql"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_backend_specific_expectations() {
        let input = r#"
@database :memory:

test float-literal {
    SELECT 1.0;
}
expect {
    1.0
}
expect @js {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests.len(), 1);

        // Check default expectation
        assert!(matches!(
            &file.tests[0].expectations.default,
            Expectation::Exact(rows) if rows == &vec!["1.0".to_string()]
        ));

        // Check JS-specific override
        assert!(matches!(
            file.tests[0].expectations.for_backend(ast::Backend::Js),
            Expectation::Exact(rows) if rows == &vec!["1".to_string()]
        ));

        // Check Rust backend gets default (no override)
        assert!(matches!(
            file.tests[0].expectations.for_backend(ast::Backend::Rust),
            Expectation::Exact(rows) if rows == &vec!["1.0".to_string()]
        ));
    }

    #[test]
    fn test_parse_backend_specific_error_expectations() {
        let input = r#"
@database :memory:

test error-test {
    SELECT * FROM nonexistent;
}
expect error {
    no such table
}
expect @cli error {
    table not found
}
"#;

        let file = parse(input).unwrap();

        // Check default is Error
        assert!(matches!(
            &file.tests[0].expectations.default,
            Expectation::Error { pattern: Some(s), .. } if s.contains("no such table")
        ));

        // Check CLI-specific override
        assert!(matches!(
            file.tests[0].expectations.for_backend(ast::Backend::Cli),
            Expectation::Error { pattern: Some(s), .. } if s.contains("table not found")
        ));
    }

    #[test]
    fn test_parse_sqlstate_applies_to_the_next_expect_block() {
        let input = r#"
@database :memory:

test missing-table {
    SELECT * FROM missing;
}
@sqlstate 42P01
expect error {
    relation "missing" does not exist
}
@sqlstate 42P01
expect @tursopg error {
    no such table
}
expect @rust error {
    no such table
}
"#;

        let file = parse(input).unwrap();
        let expectations = &file.tests[0].expectations;
        assert_eq!(
            expectations.default,
            Expectation::Error {
                sqlstate: Some("42P01".to_string()),
                pattern: Some("relation \"missing\" does not exist".to_string()),
            }
        );
        assert_eq!(
            expectations.for_backend(ast::Backend::Tursopg),
            &Expectation::Error {
                sqlstate: Some("42P01".to_string()),
                pattern: Some("no such table".to_string()),
            }
        );
        assert_eq!(
            expectations.for_backend(ast::Backend::Rust),
            &Expectation::Error {
                sqlstate: None,
                pattern: Some("no such table".to_string()),
            }
        );
    }

    #[test]
    fn test_parse_sqlstate_rejects_a_code_that_is_not_five_digits_or_uppercase_letters() {
        for code in ["4201", "42P011", "42p01", "\"42P01\""] {
            let input = format!(
                "@database :memory:\n\ntest t {{\n    SELECT 1;\n}}\n@sqlstate {code}\nexpect error {{\n}}\n"
            );
            assert!(parse(&input).is_err(), "accepted @sqlstate {code}");
        }
    }

    #[test]
    fn test_parse_sqlstate_rejects_an_expect_block_that_is_not_an_error() {
        let input = r#"
@database :memory:

test t {
    SELECT 1;
}
@sqlstate 42P01
expect {
    1
}
"#;

        let error = parse(input).unwrap_err().to_string();
        assert!(error.contains("directly before"), "{error}");
    }

    #[test]
    fn test_parse_sqlstate_rejects_a_position_before_the_test() {
        let input = r#"
@database :memory:

@sqlstate 42P01
test t {
    SELECT * FROM missing;
}
expect error {
}
"#;

        let error = parse(input).unwrap_err().to_string();
        assert!(error.contains("directly before"), "{error}");
    }

    #[test]
    fn test_parse_sqlstate_rejects_a_position_without_an_expect_block_after_it() {
        let input = r#"
@database :memory:

test t {
    SELECT * FROM missing;
}
expect error {
}
@sqlstate 42P01

test u {
    SELECT 1;
}
expect {
    1
}
"#;

        let error = parse(input).unwrap_err().to_string();
        assert!(error.contains("directly before"), "{error}");
    }

    #[test]
    fn test_parse_invalid_backend_name() {
        let input = r#"
@database :memory:

test invalid-backend {
    SELECT 1;
}
expect {
    1
}
expect @invalid {
    1
}
"#;

        let result = parse(input);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_tursopg_backend() {
        let input = r#"
@database :memory:

@backend tursopg
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests[0].modifiers.backend, Some(ast::Backend::Tursopg));
        assert!(matches!(
            file.tests[0].expectations.for_backend(ast::Backend::Tursopg),
            Expectation::Exact(rows) if rows == &vec!["1".to_string()]
        ));
    }

    #[test]
    fn test_parse_duplicate_backend_expectation() {
        let input = r#"
@database :memory:

test duplicate-backend {
    SELECT 1;
}
expect {
    1
}
expect @js {
    1
}
expect @js {
    2
}
"#;

        let result = parse(input);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_missing_default_expectation() {
        let input = r#"
@database :memory:

test no-default {
    SELECT 1;
}
expect @js {
    1
}
"#;

        let result = parse(input);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_global_skip_with_per_test_override() {
        let input = r#"
@database :memory:
@skip-file-if mvcc "global skip reason"

test test-with-override {
    SELECT 1;
}
expect {
    1
}

@skip "per-test skip"
test test-overridden {
    SELECT 2;
}
expect {
    2
}
"#;

        let file = parse(input).unwrap();
        // Global skip should be set
        assert_eq!(
            file.global_skip,
            vec![ast::Skip {
                reason: "global skip reason".to_string(),
                condition: Some(ast::SkipCondition::Mvcc),
            }]
        );
        // First test has no per-test skip (uses global)
        assert!(file.tests[0].modifiers.skip.is_empty());
        // Second test has per-test skip (overrides global)
        assert_eq!(
            file.tests[1].modifiers.skip,
            vec![ast::Skip {
                reason: "per-test skip".to_string(),
                condition: None,
            }]
        );
    }

    #[test]
    fn test_parse_requires() {
        let input = r#"
@database :memory:

@requires trigger "test needs trigger support"
test trigger-test {
    CREATE TRIGGER test_trigger AFTER INSERT ON foo BEGIN SELECT 1; END;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests[0].modifiers.requires.len(), 1);
        assert_eq!(
            file.tests[0].modifiers.requires[0].capability,
            ast::Capability::Trigger
        );
        assert_eq!(
            file.tests[0].modifiers.requires[0].reason,
            "test needs trigger support"
        );
    }

    #[test]
    fn test_parse_requires_strict() {
        let input = r#"
@database :memory:

@requires strict "test needs strict tables"
test strict-test {
    CREATE TABLE foo (id INT) STRICT;
}
expect {
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests[0].modifiers.requires.len(), 1);
        assert_eq!(
            file.tests[0].modifiers.requires[0].capability,
            ast::Capability::Strict
        );
        assert_eq!(
            file.tests[0].modifiers.requires[0].reason,
            "test needs strict tables"
        );
    }

    #[test]
    fn test_parse_requires_file() {
        let input = r#"
@database :memory:
@requires-file trigger "all tests need triggers"

test trigger-test-1 {
    SELECT 1;
}
expect {
    1
}

test trigger-test-2 {
    SELECT 2;
}
expect {
    2
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.global_requires.len(), 1);
        assert_eq!(file.global_requires[0].capability, ast::Capability::Trigger);
        assert_eq!(file.global_requires[0].reason, "all tests need triggers");
        // Per-test requires should be empty
        assert!(file.tests[0].modifiers.requires.is_empty());
        assert!(file.tests[1].modifiers.requires.is_empty());
    }

    #[test]
    fn test_parse_multiple_requires() {
        let input = r#"
@database :memory:

@requires trigger "needs triggers"
@requires strict "needs strict tables"
test multi-require {
    SELECT 1;
}
expect {
    1
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests[0].modifiers.requires.len(), 2);
        assert!(
            file.tests[0]
                .modifiers
                .requires
                .iter()
                .any(|r| r.capability == ast::Capability::Trigger)
        );
        assert!(
            file.tests[0]
                .modifiers
                .requires
                .iter()
                .any(|r| r.capability == ast::Capability::Strict)
        );
    }

    #[test]
    fn test_parse_requires_file_and_per_test() {
        let input = r#"
@database :memory:
@requires-file trigger "file needs triggers"

test basic {
    SELECT 1;
}
expect {
    1
}

@requires strict "this test also needs strict"
test strict-test {
    SELECT 2;
}
expect {
    2
}
"#;

        let file = parse(input).unwrap();
        // Global requires
        assert_eq!(file.global_requires.len(), 1);
        assert_eq!(file.global_requires[0].capability, ast::Capability::Trigger);
        // First test has no per-test requires
        assert!(file.tests[0].modifiers.requires.is_empty());
        // Second test has per-test requires for strict
        assert_eq!(file.tests[1].modifiers.requires.len(), 1);
        assert_eq!(
            file.tests[1].modifiers.requires[0].capability,
            ast::Capability::Strict
        );
    }

    #[test]
    fn test_parse_snapshot() {
        let input = r#"
@database :memory:

snapshot query-plan {
    SELECT * FROM users WHERE id = 1;
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.snapshots.len(), 1);
        assert_eq!(file.snapshots[0].name, "query-plan");
        assert_eq!(file.snapshots[0].sql, "SELECT * FROM users WHERE id = 1;");
        assert!(file.snapshots[0].modifiers.setups.is_empty());
        assert!(file.snapshots[0].modifiers.skip.is_empty());
    }

    #[test]
    fn sqlite_reference_applies_only_to_snapshots() {
        let snapshot =
            parse("@database :memory:\n@sqlite-reference\nsnapshot plan { SELECT 1; }\n").unwrap();
        assert!(snapshot.snapshots[0].sqlite_reference);

        let test = parse(
            "@database :memory:\n@sqlite-reference\ntest result { SELECT 1; }\nexpect { 1 }\n",
        )
        .unwrap_err();
        assert!(
            test.to_string()
                .contains("@sqlite-reference requires a snapshot")
        );
    }

    #[test]
    fn test_parse_snapshot_with_setup() {
        let input = r#"
@database :memory:

setup schema {
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
}

@setup schema
snapshot query-plan {
    SELECT * FROM users WHERE id = 1;
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.snapshots.len(), 1);
        assert_eq!(file.snapshots[0].modifiers.setups.len(), 1);
        assert_eq!(file.snapshots[0].modifiers.setups[0].name, "schema");
    }

    #[test]
    fn test_parse_snapshot_with_skip() {
        let input = r#"
@database :memory:

@skip "not ready"
snapshot query-plan {
    SELECT * FROM users;
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.snapshots.len(), 1);
        assert_eq!(file.snapshots[0].modifiers.skip.len(), 1);
        assert_eq!(file.snapshots[0].modifiers.skip[0].reason, "not ready");
    }

    #[test]
    fn test_parse_mixed_tests_and_snapshots() {
        let input = r#"
@database :memory:

setup schema {
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
}

@setup schema
test select-user {
    SELECT * FROM users WHERE id = 1;
}
expect {
    1|Alice
}

@setup schema
snapshot query-plan {
    SELECT * FROM users WHERE id = 1;
}
"#;

        let file = parse(input).unwrap();
        assert_eq!(file.tests.len(), 1);
        assert_eq!(file.snapshots.len(), 1);
        assert_eq!(file.tests[0].name, "select-user");
        assert_eq!(file.snapshots[0].name, "query-plan");
    }

    #[test]
    fn test_snapshot_supports_backend() {
        let input = r#"
@database :memory:

@backend cli
snapshot query-plan {
    SELECT 1;
}
"#;

        let result = parse(input).unwrap();
        assert_eq!(result.snapshots.len(), 1);
        assert_eq!(
            result.snapshots[0].modifiers.backend,
            Some(ast::Backend::Cli)
        );
    }

    #[test]
    fn test_snapshot_supports_requires() {
        let input = r#"
@database :memory:

@requires trigger "test reason"
snapshot query-plan {
    SELECT 1;
}
"#;

        let result = parse(input).unwrap();
        assert_eq!(result.snapshots.len(), 1);
        assert_eq!(result.snapshots[0].modifiers.requires.len(), 1);
        assert_eq!(
            result.snapshots[0].modifiers.requires[0].capability,
            ast::Capability::Trigger
        );
        assert_eq!(
            result.snapshots[0].modifiers.requires[0].reason,
            "test reason"
        );
    }

    #[test]
    fn test_validation_duplicate_snapshot_name() {
        let input = r#"
@database :memory:

snapshot same-name {
    SELECT 1;
}

snapshot same-name {
    SELECT 2;
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
    }

    #[test]
    fn test_snapshot_single_statement_valid() {
        let input = r#"
@database :memory:

snapshot query-plan {
    SELECT * FROM users WHERE id = 1;
}
"#;

        let result = parse(input);
        assert!(result.is_ok());
    }

    #[test]
    fn test_snapshot_multiple_statements_invalid() {
        let input = r#"
@database :memory:

snapshot query-plan {
    CREATE TABLE t (id INTEGER);
    SELECT * FROM t;
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
        if let Err(ParseError::ValidationError { message, .. }) = result {
            assert!(message.contains("2 SQL statements"));
        }
    }

    #[test]
    fn test_snapshot_string_with_semicolon_valid() {
        // Semicolon inside a string should not count as statement separator
        let input = r#"
@database :memory:

snapshot query-plan {
    SELECT 'hello; world' FROM users;
}
"#;

        let result = parse(input);
        assert!(result.is_ok());
    }

    #[test]
    fn test_snapshot_comment_with_semicolon_valid() {
        // Semicolon inside a comment should not count as statement separator
        let input = r#"
@database :memory:

snapshot query-plan {
    SELECT * FROM users; -- this; is; a; comment
}
"#;

        // This has a semicolon after SELECT and then a comment with semicolons
        // The semicolon after users ends the statement, the comment ones don't count
        let result = parse(input);
        assert!(result.is_ok());
    }

    #[test]
    fn test_snapshot_block_comment_with_semicolon_valid() {
        let input = r#"
@database :memory:

snapshot query-plan {
    SELECT /* ; ; ; */ * FROM users;
}
"#;

        let result = parse(input);
        assert!(result.is_ok());
    }

    #[test]
    fn test_snapshot_trigger_single_statement_valid() {
        // A CREATE TRIGGER with internal semicolons is still one statement
        let input = r#"
@database :memory:

snapshot trigger-plan {
    CREATE TRIGGER log_insert AFTER INSERT ON users BEGIN
        INSERT INTO log VALUES('inserted');
        UPDATE stats SET count = count + 1;
    END;
}
"#;

        let result = parse(input);
        assert!(result.is_ok());
    }

    #[test]
    fn test_snapshot_trigger_followed_by_select_invalid() {
        // A CREATE TRIGGER followed by another statement is two statements
        let input = r#"
@database :memory:

snapshot trigger-plan {
    CREATE TRIGGER log_insert AFTER INSERT ON users BEGIN
        INSERT INTO log VALUES('inserted');
    END;
    SELECT 1;
}
"#;

        let result = parse(input);
        assert!(matches!(result, Err(ParseError::ValidationError { .. })));
        if let Err(ParseError::ValidationError { message, .. }) = result {
            assert!(message.contains("2 SQL statements"));
        }
    }

    #[test]
    fn issue_decorator_records_the_issue_number() {
        let file = parse(
            "@database :memory:\n\n@issue 1234\ntest t {\n    SELECT 1;\n}\nexpect {\n    1\n}\nexpect @rust {\n    2\n}\n",
        )
        .unwrap();
        assert_eq!(file.tests[0].issue, Some(1234));
        let file = parse("@database :memory:\n\ntest t {\n    SELECT 1;\n}\nexpect {\n    1\n}\n")
            .unwrap();
        assert_eq!(file.tests[0].issue, None);
    }

    #[test]
    fn issue_decorator_rejects_invalid_uses() {
        let cases = [
            ("@issue 0", "positive integer"),
            ("@issue 12a", "positive integer"),
            ("@issue 1.5", "positive issue number"),
            ("@issue abc", "positive issue number"),
            ("@issue \"12\"", "positive issue number"),
            ("@issue 99999999999999999999", "positive integer"),
            ("@issue 1\n@issue 2", "one @issue"),
            (
                "@issue 1\n@compat-gap \"type:bool\"",
                "both @issue and @compat-gap",
            ),
            (
                "@compat-gap \"type:bool\"\n@issue 1",
                "both @issue and @compat-gap",
            ),
        ];
        for (decorators, expected) in cases {
            let input = format!(
                "@database :memory:\n\n{decorators}\ntest t {{\n    SELECT 1;\n}}\nexpect {{\n    1\n}}\n"
            );
            let err = crate::gap::parse_with_gap_lints(&input)
                .expect_err(&format!("{decorators} must not parse"));
            assert!(format!("{err}").contains(expected), "{decorators}: {err}");
        }
        assert!(
            parse(
                "@database :memory:\n\n@issue -1\ntest t {\n    SELECT 1;\n}\nexpect {\n    1\n}\n"
            )
            .is_err()
        );
        let err = parse("@database :memory:\n\n@issue 1\nsnapshot s {\n    SELECT 1;\n}\n")
            .expect_err("@issue on a snapshot must not parse");
        assert!(
            format!("{err}").contains("only valid before a test"),
            "{err}"
        );
    }

    #[test]
    fn crash_and_hang_blocks_parse_in_issue_tests() {
        let cases = [
            (
                "expect @rust crash\n",
                Backend::Rust,
                ast::AbnormalEnd::Crash,
            ),
            (
                "expect @cli hang {}\n",
                Backend::Cli,
                ast::AbnormalEnd::Hang,
            ),
            (
                "expect @js crash {\n}\n",
                Backend::Js,
                ast::AbnormalEnd::Crash,
            ),
            (
                "expect @tursopg hang\n# comment\n",
                Backend::Tursopg,
                ast::AbnormalEnd::Hang,
            ),
        ];
        for (block, backend, end) in cases {
            let input = format!(
                "@database :memory:\n\n@issue 1\ntest t {{\n    SELECT 1;\n}}\nexpect {{\n    1\n}}\n{block}"
            );
            let file = parse(&input).unwrap_or_else(|err| panic!("{block}: {err}"));
            assert_eq!(
                file.tests[0].expectations.overrides.get(&backend),
                Some(&Expectation::AbnormalEnd(end)),
                "{block}"
            );
        }
        let input = "@database :memory:\n\n@issue 1\ntest t {\n    SELECT 1;\n}\nexpect {\n    1\n}\nexpect @rust crash\n\ntest u {\n    SELECT 2;\n}\nexpect {\n    2\n}\n";
        let file = parse(input).unwrap();
        assert_eq!(file.tests.len(), 2);
        assert_eq!(file.tests[1].issue, None);
    }

    #[test]
    fn crash_and_hang_blocks_are_rejected_outside_turso_overrides_of_issue_tests() {
        let cases = [
            (
                "@issue 1\n",
                "expect crash\n",
                "`expect crash` needs a backend",
            ),
            (
                "@issue 1\n",
                "expect hang {}\n",
                "`expect hang` needs a backend",
            ),
            (
                "",
                "expect @rust crash\n",
                "`expect @rust crash` needs @issue",
            ),
            ("", "expect @cli hang\n", "`expect @cli hang` needs @issue"),
            (
                "@issue 1\n",
                "expect @sqlite crash\n",
                "the sqlite backend runs a reference engine",
            ),
            (
                "@issue 1\n",
                "expect @postgres hang\n",
                "the postgres backend runs a reference engine",
            ),
            (
                "@issue 1\n",
                "expect @rust crash {\n    boom\n}\n",
                "an `expect crash` block must be empty",
            ),
            (
                "@issue 1\n",
                "@sqlstate 42P01\nexpect @rust crash\n",
                "@sqlstate",
            ),
        ];
        for (decorators, block, expected) in cases {
            let input = format!(
                "@database :memory:\n\n{decorators}test t {{\n    SELECT 1;\n}}\nexpect {{\n    1\n}}\n{block}"
            );
            let err = parse(&input).expect_err(&format!("{decorators}{block} must not parse"));
            assert!(format!("{err}").contains(expected), "{block}: {err}");
        }
    }
}
