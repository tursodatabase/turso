//! The parser of spec files.

use anyhow::{Context, Result, bail, ensure};

/// A query and the algebra expression that has the same rows.
pub(crate) struct Prop {
    pub(crate) name: String,
    pub(crate) params: Vec<Param>,
    /// The query. It has the name of a predicate parameter at each place where
    /// the predicate goes.
    pub(crate) sql: String,
    pub(crate) algebra: Algebra,
}

pub(crate) struct Param {
    pub(crate) name: String,
    pub(crate) domain: Domain,
}

/// The set of values that a parameter stands for.
#[derive(Clone)]
pub(crate) enum Domain {
    /// Each table with its rows.
    Relation,
    /// Each expression over the columns of the named relations that is true,
    /// false or NULL.
    Predicate(Vec<String>),
}

/// The algebra side of a property.
pub(crate) struct Algebra {
    /// The names that `let` lines give to expressions, in the order of the
    /// lines. An expression can use the names of the lines before it.
    pub(crate) lets: Vec<(String, Expr)>,
    pub(crate) result: Expr,
}

/// An expression in relational algebra. Its value is a bag of rows: the same
/// row can be there more than once.
pub(crate) enum Expr {
    /// A relation parameter, or the name of a `let` line.
    Relation(String),
    /// `l * r`: each row of `l` with each row of `r`.
    Product(Box<Expr>, Box<Expr>),
    /// `l + r`: the rows of `l` and the rows of `r`.
    Union(Box<Expr>, Box<Expr>),
    /// `nulls(r)`: one row with NULL in each column of `r`.
    Nulls(Box<Expr>),
    /// `r | where p`: the rows of `r` for which the predicate `p` is true.
    Where(Box<Expr>, String),
    /// `l | antijoin r on p`: the rows of `l` for which the predicate `p` is
    /// true with no row of `r`.
    Antijoin(Box<Expr>, Box<Expr>, String),
}

/// Parses the properties of a spec file. A line that starts with `#` is a
/// comment.
pub(crate) fn parse(text: &str) -> Result<Vec<Prop>> {
    let mut lines = text
        .lines()
        .map(str::trim)
        .enumerate()
        .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'));
    let mut props = Vec::new();
    while let Some((index, header)) = lines.next() {
        let mut body = Vec::new();
        loop {
            match lines.next() {
                Some((_, "}")) => break,
                Some((_, line)) => body.push(line),
                None => bail!("line {}: the property has no closing `}}`", index + 1),
            }
        }
        props.push(parse_prop(header, &body).with_context(|| format!("line {}", index + 1))?);
    }
    Ok(props)
}

fn parse_prop(header: &str, body: &[&str]) -> Result<Prop> {
    let (name, params) = header
        .strip_prefix("prop ")
        .and_then(|rest| rest.strip_suffix('{'))
        .and_then(|rest| rest.trim_end().strip_suffix(')'))
        .and_then(|rest| rest.split_once('('))
        .context("expected `prop <name>(<parameters>) {`")?;
    let mut sides = body.split(|line| *line == "==");
    let (Some(sql), Some(algebra), None) = (sides.next(), sides.next(), sides.next()) else {
        bail!("expected a query, a line with `==` and an algebra expression");
    };
    let prop = Prop {
        name: name.trim().to_string(),
        params: parse_params(params)?,
        sql: sql.join(" "),
        algebra: parse_algebra(algebra)?,
    };
    check(&prop)?;
    Ok(prop)
}

fn parse_params(text: &str) -> Result<Vec<Param>> {
    // The commas that are not in the parentheses of a domain separate the
    // parameters.
    let mut pieces = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (index, character) in text.char_indices() {
        match character {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                pieces.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    pieces.push(&text[start..]);

    let mut params = Vec::new();
    // The names that get the domain of a later parameter, as `a` in
    // `a, b: relation`.
    let mut pending = Vec::new();
    for piece in pieces {
        let Some((name, domain)) = piece.split_once(':') else {
            pending.push(piece.trim());
            continue;
        };
        let domain = parse_domain(domain.trim())?;
        for name in pending.drain(..).chain([name.trim()]) {
            ensure!(is_name(name), "`{name}` is not a parameter name");
            params.push(Param {
                name: name.to_string(),
                domain: domain.clone(),
            });
        }
    }
    ensure!(
        pending.is_empty(),
        "parameter `{}` has no domain",
        pending[0]
    );
    Ok(params)
}

fn parse_domain(text: &str) -> Result<Domain> {
    if text == "relation" {
        return Ok(Domain::Relation);
    }
    let relations = text
        .strip_prefix("predicate(")
        .and_then(|rest| rest.strip_suffix(')'))
        .with_context(|| format!("unknown domain `{text}`"))?;
    Ok(Domain::Predicate(
        relations
            .split(',')
            .map(|name| name.trim().to_string())
            .collect(),
    ))
}

/// Parses the lines after `==`: the `let` lines, each of which is one line,
/// and then the expression of the result.
fn parse_algebra(lines: &[&str]) -> Result<Algebra> {
    let mut lets = Vec::new();
    let mut rest = lines;
    while let Some((line, tail)) = rest.split_first() {
        let Some(binding) = line.strip_prefix("let ") else {
            break;
        };
        let (name, expr) = binding
            .split_once('=')
            .context("expected `let <name> = <expression>`")?;
        lets.push((name.trim().to_string(), parse_expr(expr)?));
        rest = tail;
    }
    Ok(Algebra {
        lets,
        result: parse_expr(&rest.join(" "))?,
    })
}

fn parse_expr(text: &str) -> Result<Expr> {
    let mut tokens = Tokens { rest: text };
    let expr = tokens.pipeline()?;
    if let Some(token) = tokens.peek() {
        bail!("unexpected `{token}` in the algebra expression");
    }
    Ok(expr)
}

/// The tokens of an algebra expression: names and single characters. The
/// operators bind in this order, from the weakest: `|`, `+`, `*`.
struct Tokens<'a> {
    rest: &'a str,
}

impl<'a> Tokens<'a> {
    fn pipeline(&mut self) -> Result<Expr> {
        let mut expr = self.sum()?;
        while self.eat("|") {
            let input = Box::new(expr);
            expr = match self.next() {
                Some("where") => Expr::Where(input, self.name()?),
                Some("antijoin") => {
                    let other = Box::new(self.atom()?);
                    ensure!(
                        self.eat("on"),
                        "expected `on` after the relation of `antijoin`"
                    );
                    Expr::Antijoin(input, other, self.name()?)
                }
                other => bail!("unknown operator `{}`", other.unwrap_or_default()),
            };
        }
        Ok(expr)
    }

    fn sum(&mut self) -> Result<Expr> {
        let mut expr = self.product()?;
        while self.eat("+") {
            expr = Expr::Union(Box::new(expr), Box::new(self.product()?));
        }
        Ok(expr)
    }

    fn product(&mut self) -> Result<Expr> {
        let mut expr = self.atom()?;
        while self.eat("*") {
            expr = Expr::Product(Box::new(expr), Box::new(self.atom()?));
        }
        Ok(expr)
    }

    fn atom(&mut self) -> Result<Expr> {
        if self.eat("(") {
            let expr = self.pipeline()?;
            ensure!(self.eat(")"), "expected `)`");
            return Ok(expr);
        }
        let name = self.name()?;
        if name == "nulls" && self.eat("(") {
            let expr = self.pipeline()?;
            ensure!(self.eat(")"), "expected `)`");
            return Ok(Expr::Nulls(Box::new(expr)));
        }
        Ok(Expr::Relation(name))
    }

    fn name(&mut self) -> Result<String> {
        match self.next() {
            Some(token) if is_name(token) => Ok(token.to_string()),
            other => bail!("expected a name, not `{}`", other.unwrap_or_default()),
        }
    }

    fn eat(&mut self, token: &str) -> bool {
        let found = self.peek() == Some(token);
        if found {
            self.next();
        }
        found
    }

    fn next(&mut self) -> Option<&'a str> {
        let token = self.peek()?;
        self.rest = &self.rest.trim_start()[token.len()..];
        Some(token)
    }

    fn peek(&self) -> Option<&'a str> {
        let rest = self.rest.trim_start();
        let first = rest.chars().next()?;
        let length = if is_word_character(first) {
            rest.find(|character| !is_word_character(character))
                .unwrap_or(rest.len())
        } else {
            first.len_utf8()
        };
        Some(&rest[..length])
    }
}

/// Checks that each name in the property is declared once and has the domain
/// that its place needs, and that each predicate reads only columns that its
/// rows have. The generator and the interpreter rely on this.
fn check(prop: &Prop) -> Result<()> {
    for (index, param) in prop.params.iter().enumerate() {
        ensure!(
            prop.params[..index]
                .iter()
                .all(|earlier| earlier.name != param.name),
            "parameter `{}` is declared twice",
            param.name
        );
        if let Domain::Predicate(relations) = &param.domain {
            for relation in relations {
                ensure!(
                    matches!(prop.domain(relation), Some(Domain::Relation)),
                    "`{relation}` is not a relation"
                );
            }
        }
    }
    let mut lets: Vec<(&str, Vec<String>)> = Vec::new();
    for (name, expr) in &prop.algebra.lets {
        ensure!(is_name(name), "`{name}` is not a name");
        ensure!(
            prop.domain(name).is_none() && lets.iter().all(|(earlier, _)| earlier != name),
            "`{name}` is declared twice"
        );
        let layout = layout(expr, prop, &lets)?;
        lets.push((name, layout));
    }
    layout(&prop.algebra.result, prop, &lets)?;
    Ok(())
}

/// The relation parameters whose columns the rows of `expr` have, in the
/// order of the columns. `lets` has this list for each `let` name.
fn layout(expr: &Expr, prop: &Prop, lets: &[(&str, Vec<String>)]) -> Result<Vec<String>> {
    Ok(match expr {
        Expr::Relation(name) => match lets.iter().find(|(bound, _)| bound == name) {
            Some((_, layout)) => layout.clone(),
            None => {
                ensure!(
                    matches!(prop.domain(name), Some(Domain::Relation)),
                    "`{name}` is not a relation"
                );
                vec![name.clone()]
            }
        },
        Expr::Product(left, right) => {
            let mut left = layout(left, prop, lets)?;
            let right = layout(right, prop, lets)?;
            ensure!(
                right.iter().all(|relation| !left.contains(relation)),
                "the two sides of `*` have the same relation"
            );
            left.extend(right);
            left
        }
        Expr::Union(left, right) => {
            let left = layout(left, prop, lets)?;
            ensure!(
                left == layout(right, prop, lets)?,
                "the two sides of `+` have different columns"
            );
            left
        }
        Expr::Nulls(inner) => layout(inner, prop, lets)?,
        Expr::Where(input, predicate) => {
            let input = layout(input, prop, lets)?;
            check_predicate(prop, predicate, &input)?;
            input
        }
        Expr::Antijoin(input, other, predicate) => {
            let input = layout(input, prop, lets)?;
            let other = layout(other, prop, lets)?;
            ensure!(
                other.iter().all(|relation| !input.contains(relation)),
                "the two sides of `antijoin` have the same relation"
            );
            check_predicate(prop, predicate, &[input.clone(), other].concat())?;
            input
        }
    })
}

/// Checks that `name` is a predicate over relations of `layout` only.
fn check_predicate(prop: &Prop, name: &str, layout: &[String]) -> Result<()> {
    let Some(Domain::Predicate(relations)) = prop.domain(name) else {
        bail!("`{name}` is not a predicate");
    };
    for relation in relations {
        ensure!(
            layout.contains(relation),
            "the predicate `{name}` reads `{relation}`, which its rows do not have"
        );
    }
    Ok(())
}

impl Prop {
    fn domain(&self, name: &str) -> Option<&Domain> {
        self.params
            .iter()
            .find(|param| param.name == name)
            .map(|param| &param.domain)
    }
}

fn is_name(text: &str) -> bool {
    !text.is_empty() && text.chars().all(is_word_character)
}

fn is_word_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}
