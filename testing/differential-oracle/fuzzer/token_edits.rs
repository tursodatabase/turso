//! Edits of one statement that make it smaller, as token lists.
//!
//! Each function returns the candidates of one kind of edit. The shrinker
//! runs a candidate and keeps it when the failure stays. The edits know no
//! grammar (see `tokens`), so they also apply to statements that the AST
//! edits of `engine_pair` do not cover: CREATE TABLE, CREATE TRIGGER, INSERT
//! rows and PostgreSQL statements. Many candidates are not valid SQL. Both
//! engines refuse those, which is not the failure, so the shrinker drops them.

use crate::tokens::{Nesting, Token, TokenKind, tokenize};

/// Keywords that end a list item or an expression at their bracket depth.
const ITEM_BOUNDARIES: &[&str] = &[
    "ALL",
    "AS",
    "ASC",
    "BY",
    "DESC",
    "DISTINCT",
    "ELSE",
    "EXCEPT",
    "FILTER",
    "FROM",
    "GROUP",
    "HAVING",
    "INTERSECT",
    "LIMIT",
    "NULLS",
    "OFFSET",
    "ON",
    "ORDER",
    "OVER",
    "RETURNING",
    "SELECT",
    "SET",
    "THEN",
    "UNION",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
];

/// Keywords that start a part of a statement which can often be deleted as
/// a whole: a clause of a query, a join, a constraint of a column, an arm
/// of a CASE.
const CLAUSE_STARTS: &[&str] = &[
    "ALWAYS",
    "AS",
    "ASC",
    "AUTOINCREMENT",
    "CHECK",
    "COLLATE",
    "CONSTRAINT",
    "CROSS",
    "DEFAULT",
    "DEFERRABLE",
    "DESC",
    "DISTINCT",
    "ELSE",
    "ESCAPE",
    "EXCEPT",
    "FILTER",
    "FULL",
    "GENERATED",
    "GROUP",
    "HAVING",
    "INDEXED",
    "INNER",
    "INTERSECT",
    "JOIN",
    "LEFT",
    "LIMIT",
    "NATURAL",
    "NOT",
    "NULLS",
    "OFFSET",
    "ON",
    "ORDER",
    "OVER",
    "PRIMARY",
    "REFERENCES",
    "RETURNING",
    "RIGHT",
    "STORED",
    "STRICT",
    "UNION",
    "UNIQUE",
    "USING",
    "VIRTUAL",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITHOUT",
];

/// Operator keywords with an expression on each side.
const OPERATOR_KEYWORDS: &[&str] = &[
    "AND", "BETWEEN", "GLOB", "IN", "IS", "LIKE", "MATCH", "OR", "REGEXP",
];

/// Whether `token` is a keyword that ends an expression or starts a
/// clause.
pub(crate) fn is_clause_keyword(token: &Token) -> bool {
    is_one_of(token, ITEM_BOUNDARIES) || is_one_of(token, CLAUSE_STARTS)
}

fn is_one_of(token: &Token, keywords: &[&str]) -> bool {
    token.kind == TokenKind::Word && keywords.iter().any(|keyword| token.is_keyword(keyword))
}

/// What ends an item: a comma, a semicolon, or, with `keywords`, a keyword
/// of [`ITEM_BOUNDARIES`].
fn is_boundary(token: &Token, keywords: bool) -> bool {
    token.is_punct(",") || token.is_punct(";") || (keywords && is_one_of(token, ITEM_BOUNDARIES))
}

/// The start of the item that ends before `end`: the index after the
/// nearest boundary at the depth of `end`, or after the bracket that opens
/// the item's list.
fn item_start(tokens: &[Token], nesting: &Nesting, end: usize, keywords: bool) -> usize {
    let depth = nesting.depth(end);
    let mut start = end;
    while start > 0 {
        let previous = start - 1;
        let previous_depth = nesting.depth(previous);
        if previous_depth < depth
            || (previous_depth == depth && is_boundary(&tokens[previous], keywords))
        {
            break;
        }
        start = previous;
    }
    start
}

/// The end of the item that starts at `start`: the index of the next
/// boundary at the depth `depth`, or of the bracket that closes the item's
/// list.
fn item_end(
    tokens: &[Token],
    nesting: &Nesting,
    start: usize,
    depth: usize,
    keywords: bool,
) -> usize {
    let mut end = start;
    while end < tokens.len() {
        let end_depth = nesting.depth(end);
        if end_depth < depth || (end_depth == depth && is_boundary(&tokens[end], keywords)) {
            break;
        }
        end += 1;
    }
    end
}

/// One edit of a token list: the tokens `from..to` are replaced by `with`.
/// A candidate is kept as an edit until the shrinker tries it, because a
/// long statement has thousands of candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Edit {
    from: usize,
    to: usize,
    with: Vec<Token>,
}

impl Edit {
    fn delete(from: usize, to: usize) -> Self {
        Self::replace(from, to, &[])
    }

    fn replace(from: usize, to: usize, with: &[Token]) -> Self {
        Self {
            from,
            to,
            with: with.to_vec(),
        }
    }

    /// `tokens` with the edit applied.
    pub(crate) fn apply(&self, tokens: &[Token]) -> Vec<Token> {
        let mut out = Vec::with_capacity(tokens.len() + self.with.len() - (self.to - self.from));
        out.extend_from_slice(&tokens[..self.from]);
        out.extend_from_slice(&self.with);
        out.extend_from_slice(&tokens[self.to..]);
        out
    }

    /// How many tokens the edit removes.
    fn removed(&self) -> usize {
        (self.to - self.from).saturating_sub(self.with.len())
    }
}

/// The edits that take tokens away: [`deletions`] and [`replacements`],
/// those that take the most tokens first. When a large edit is kept, the
/// many small edits inside the part that it removed need no run.
///
/// `values` are literals that can stand in place of a name, besides the
/// smallest literals: the values of the rows of the setup. With the value
/// of a row in place of a column, the failure often needs no table.
pub(crate) fn structural_edits(tokens: &[Token], values: &[Token]) -> Vec<Edit> {
    let mut edits = deletions(tokens);
    edits.extend(replacements(tokens, values));
    edits.sort_by_key(|edit| std::cmp::Reverse(edit.removed()));
    edits.dedup();
    edits
}

/// Candidates that delete a part of the statement: a clause, the WITH
/// clause in front, a list item, a bracket group, or one to three tokens.
fn deletions(tokens: &[Token]) -> Vec<Edit> {
    let nesting = Nesting::of(tokens);
    let mut candidates = Vec::new();
    let mut delete = |from: usize, to: usize| {
        if from < to && to - from < tokens.len() && nesting.is_balanced(from, to) {
            candidates.push(Edit::delete(from, to));
        }
    };

    // Clauses: from a keyword that starts one to each of the next
    // boundaries at its depth, because a clause can hold several keywords
    // (`LEFT JOIN t ON c`, `ORDER BY a`).
    const BOUNDARIES_TO_TRY: usize = 6;
    for (start, token) in tokens.iter().enumerate() {
        if !is_one_of(token, CLAUSE_STARTS) {
            continue;
        }
        let depth = nesting.depth(start);
        let mut end = start + 1;
        for _ in 0..BOUNDARIES_TO_TRY {
            while end < tokens.len()
                && nesting.depth(end) >= depth
                && !(nesting.depth(end) == depth
                    && (is_boundary(&tokens[end], true) || is_one_of(&tokens[end], CLAUSE_STARTS)))
            {
                end += 1;
            }
            delete(start, end);
            if end >= tokens.len() || nesting.depth(end) < depth {
                break;
            }
            end += 1;
        }
    }

    // The WITH clause in front of the statement, up to the keyword that
    // starts the statement itself. A write often does not use it.
    const STATEMENT_STARTS: &[&str] =
        &["SELECT", "VALUES", "INSERT", "REPLACE", "UPDATE", "DELETE"];
    if tokens.first().is_some_and(|token| token.is_keyword("WITH")) {
        let start = (1..tokens.len())
            .find(|&at| nesting.depth(at) == 0 && is_one_of(&tokens[at], STATEMENT_STARTS));
        if let Some(start) = start {
            delete(0, start);
        }
    }

    // List items: the item before each comma with the comma, and the comma
    // with the item after it. With and without keywords as boundaries,
    // because `ON` ends an item of a select list but not a column
    // definition.
    for (comma, token) in tokens.iter().enumerate() {
        if !token.is_punct(",") {
            continue;
        }
        let depth = nesting.depth(comma);
        for keywords in [true, false] {
            delete(item_start(tokens, &nesting, comma, keywords), comma + 1);
            delete(
                comma,
                item_end(tokens, &nesting, comma + 1, depth, keywords),
            );
        }
    }

    // Bracket groups, alone and with the word before them (`DEFAULT (1)`).
    for open in 0..tokens.len() {
        if let Some(close) = nesting.close_of(open) {
            if open > 0 {
                delete(open - 1, close + 1);
            }
            delete(open, close + 1);
        }
    }

    // Short runs of tokens: `NOT`, `- 1 +`, `PRIMARY KEY`, `ON CONFLICT x`.
    for length in (1..=3).rev() {
        for from in 0..tokens.len().saturating_sub(length - 1) {
            delete(from, from + length);
        }
    }
    candidates
}

/// Candidates that put a part of an expression in its place: an operand
/// for an operation, an argument for a call, a result for a CASE, the
/// content for a bracket group, or `1` or `NULL` for a list item.
fn replacements(tokens: &[Token], values: &[Token]) -> Vec<Edit> {
    let nesting = Nesting::of(tokens);
    let mut candidates = subexpressions(tokens);
    // The smallest literal of each type. The failure often needs a value
    // of one type, and not the column, call or subquery that gives it.
    let literals = [
        Token::number("0"),
        Token::new(TokenKind::Text, "''"),
        Token::new(TokenKind::Blob, "X''"),
        Token::number("0.0"),
    ];

    // A literal in place of a CASE, a bracket group, and a call.
    for open in 0..tokens.len() {
        let Some(close) = nesting.close_of(open) else {
            continue;
        };
        for literal in &literals {
            if is_call_group(tokens, open) {
                candidates.push(Edit::replace(
                    open - 1,
                    close + 1,
                    std::slice::from_ref(literal),
                ));
            }
            candidates.push(Edit::replace(
                open,
                close + 1,
                std::slice::from_ref(literal),
            ));
        }
    }

    // A literal in place of a name, which can be a column. Not in a CREATE
    // TABLE or CREATE INDEX statement: there the name mostly defines a
    // column, and `CREATE TABLE t0(c0, '')` is hard to read.
    let defines_names = tokens
        .first()
        .is_some_and(|token| token.is_keyword("CREATE"))
        && tokens
            .iter()
            .take(4)
            .any(|token| token.is_keyword("TABLE") || token.is_keyword("INDEX"));
    let mut at = if defines_names { tokens.len() } else { 0 };
    while at < tokens.len() {
        let is_name = |index: usize| {
            tokens.get(index).is_some_and(|token| {
                matches!(token.kind, TokenKind::Word | TokenKind::QuotedName)
                    && !is_one_of(token, ITEM_BOUNDARIES)
                    && !is_one_of(token, CLAUSE_STARTS)
                    && !is_one_of(token, OPERATOR_KEYWORDS)
            })
        };
        if !is_name(at) {
            at += 1;
            continue;
        }
        // A name with its qualifiers: `t0.c0`.
        let mut end = at + 1;
        while tokens.get(end).is_some_and(|token| token.is_punct(".")) && is_name(end + 1) {
            end += 2;
        }
        let is_call = tokens.get(end).is_some_and(|token| token.is_punct("("));
        if !is_call {
            for literal in literals.iter().chain(values) {
                candidates.push(Edit::replace(at, end, std::slice::from_ref(literal)));
            }
        }
        at = end;
    }

    // `1` or `NULL` in place of a list item.
    let one = Token::number("1");
    let null = Token::word("NULL");
    for start in 0..tokens.len() {
        let starts_item = !is_boundary(&tokens[start], true)
            && (start == 0
                || nesting.depth(start - 1) < nesting.depth(start)
                || is_boundary(&tokens[start - 1], true));
        if !starts_item {
            continue;
        }
        let depth = nesting.depth(start);
        let end = item_end(tokens, &nesting, start, depth, true);
        if end <= start || !nesting.is_balanced(start, end) {
            continue;
        }
        for replacement in [&one, &null] {
            if tokens[start..end] != [replacement.clone()] {
                candidates.push(Edit::replace(start, end, std::slice::from_ref(replacement)));
            }
        }
    }
    candidates
}

/// Whether the bracket group that opens at `open` holds the arguments of a
/// call.
fn is_call_group(tokens: &[Token], open: usize) -> bool {
    tokens[open].is_punct("(")
        && open > 0
        && matches!(
            tokens[open - 1].kind,
            TokenKind::Word | TokenKind::QuotedName
        )
        && !is_one_of(&tokens[open - 1], ITEM_BOUNDARIES)
        && !is_one_of(&tokens[open - 1], OPERATOR_KEYWORDS)
}

/// The expressions of a statement that can run as `SELECT <expression>`: the
/// items of each list and clause, and the conditions and results of each
/// CASE. The shortest come first.
pub(crate) fn expressions(tokens: &[Token]) -> Vec<Vec<Token>> {
    let nesting = Nesting::of(tokens);
    let mut found: Vec<Vec<Token>> = Vec::new();
    for mut start in 0..tokens.len() {
        let starts_item = !is_boundary(&tokens[start], true)
            && (start == 0
                || nesting.depth(start - 1) < nesting.depth(start)
                || is_boundary(&tokens[start - 1], true));
        if !starts_item {
            continue;
        }
        let end = item_end(tokens, &nesting, start, nesting.depth(start), true);
        // The condition of `WHEN <condition> THEN`.
        if tokens[start].is_keyword("WHEN") {
            start += 1;
        }
        let item = &tokens[start..end];
        let is_expression = !item.is_empty()
            && nesting.is_balanced(start, end)
            && !item
                .last()
                .is_some_and(|token| token.is_keyword("END") && item.len() == 1);
        if is_expression && !found.iter().any(|other| other == item) {
            found.push(item.to_vec());
        }
    }
    found.sort_by_key(Vec::len);
    found
}

/// `tokens` with `value` in each place of `expression`.
pub(crate) fn with_value(tokens: &[Token], expression: &[Token], value: &str) -> Vec<Token> {
    let value = tokenize(value);
    let mut replaced = Vec::new();
    let mut at = 0;
    while at < tokens.len() {
        if !expression.is_empty() && tokens[at..].starts_with(expression) {
            replaced.extend(value.iter().cloned());
            at += expression.len();
        } else {
            replaced.push(tokens[at].clone());
            at += 1;
        }
    }
    replaced
}

/// `tokens` as a statement that keeps equal rows: without the DISTINCT
/// after a SELECT, with UNION ALL for UNION, and without GROUP BY. Returns
/// `None` when the statement drops no equal rows, and when this function
/// cannot make it keep them: with INTERSECT, EXCEPT or HAVING, and with a
/// GROUP BY in a statement that has a call, because the call can be an
/// aggregate that needs the groups.
pub(crate) fn with_duplicates(tokens: &[Token]) -> Option<Vec<Token>> {
    let nesting = Nesting::of(tokens);
    if tokens
        .iter()
        .any(|token| is_one_of(token, &["INTERSECT", "EXCEPT", "HAVING"]))
    {
        return None;
    }
    let has_call = (0..tokens.len()).any(|open| is_call_group(tokens, open));
    let all = Token::new(TokenKind::Word, "ALL".to_string());
    let mut kept = Vec::new();
    let mut at = 0;
    while at < tokens.len() {
        let token = &tokens[at];
        let next_is = |keyword: &str| {
            tokens
                .get(at + 1)
                .is_some_and(|next| next.is_keyword(keyword))
        };
        if token.is_keyword("DISTINCT") && at > 0 && tokens[at - 1].is_keyword("SELECT") {
            at += 1;
        } else if token.is_keyword("UNION") && !next_is("ALL") {
            kept.extend([token.clone(), all.clone()]);
            at += 1;
        } else if token.is_keyword("GROUP") && next_is("BY") {
            if has_call {
                return None;
            }
            // The clause ends at the next clause or at the end of the
            // subquery.
            let depth = nesting.depth(at);
            at = (at + 2..tokens.len())
                .find(|&end| {
                    nesting.depth(end) < depth
                        || (nesting.depth(end) == depth
                            && is_one_of(&tokens[end], &["ORDER", "LIMIT", "WINDOW", "UNION"]))
                })
                .unwrap_or(tokens.len());
        } else {
            kept.push(token.clone());
            at += 1;
        }
    }
    (kept != tokens).then_some(kept)
}

/// Candidates that put a part of an expression in place of the expression:
/// an operand for an operation, an argument for a call, a result for a
/// CASE, the content for a bracket group, and the condition of a WHERE for
/// the result columns.
///
/// When the engines differ on an expression and also on one of its parts,
/// the part is nearer to the cause. The shrinker uses these edits to go from
/// `SELECT quote(X'' || X'') < 'a'` to `SELECT X'' || X''`, although the
/// kind of the difference changes on the way (see `shrinker::descend`).
pub(crate) fn subexpressions(tokens: &[Token]) -> Vec<Edit> {
    let nesting = Nesting::of(tokens);
    let mut candidates = Vec::new();

    for open in 0..tokens.len() {
        let Some(close) = nesting.close_of(open) else {
            continue;
        };
        let inner_depth = nesting.depth(open) + 1;
        let is_call = is_call_group(tokens, open);
        if tokens[open].is_keyword("CASE") {
            // Each THEN or ELSE result.
            for at in open + 1..close {
                if nesting.depth(at) == inner_depth
                    && (tokens[at].is_keyword("THEN") || tokens[at].is_keyword("ELSE"))
                {
                    let mut end = at + 1;
                    while end < close
                        && !(nesting.depth(end) == inner_depth
                            && is_one_of(&tokens[end], &["WHEN", "ELSE"]))
                    {
                        end += 1;
                    }
                    candidates.push(Edit::replace(open, close + 1, &tokens[at + 1..end]));
                }
            }
        } else if tokens[open].is_punct("(") {
            // Each item of the group, in place of the group and of a call
            // with the group as its arguments.
            let mut item = open + 1;
            while item < close {
                let end = item_end(tokens, &nesting, item, inner_depth, false);
                if end > item {
                    if is_call {
                        candidates.push(Edit::replace(open - 1, close + 1, &tokens[item..end]));
                    }
                    candidates.push(Edit::replace(open, close + 1, &tokens[item..end]));
                }
                item = end + 1;
            }
        }
    }

    // One side of an operator in place of the operation.
    for (at, token) in tokens.iter().enumerate() {
        let is_operator = match token.kind {
            TokenKind::Punct => !matches!(
                token.text.as_str(),
                "(" | ")" | "[" | "]" | "," | "." | ";" | "::"
            ),
            TokenKind::Word => is_one_of(token, OPERATOR_KEYWORDS),
            TokenKind::QuotedName | TokenKind::Text | TokenKind::Blob | TokenKind::Number => false,
        };
        if !is_operator {
            continue;
        }
        let depth = nesting.depth(at);
        let start = item_start(tokens, &nesting, at, true);
        let end = item_end(tokens, &nesting, at + 1, depth, true);
        if start < at {
            candidates.push(Edit::replace(start, end, &tokens[start..at]));
        }
        if at + 1 < end {
            candidates.push(Edit::replace(start, end, &tokens[at + 1..end]));
        }
    }

    // An argument, a group or a condition of a CASE as a statement of its
    // own: `SELECT max(a) FILTER (WHERE 2 * b > 1) FROM t` fails because
    // `SELECT 2 * b` fails. Only an expression without a column of the
    // statement can run this way.
    let select = Token::word("SELECT");
    let mut hoist = |from: usize, to: usize| {
        if from < to && to - from + 1 < tokens.len() && nesting.is_balanced(from, to) {
            let mut with = vec![select.clone()];
            with.extend_from_slice(&tokens[from..to]);
            candidates.push(Edit::replace(0, tokens.len(), &with));
        }
    };
    for open in 0..tokens.len() {
        let Some(close) = nesting.close_of(open) else {
            continue;
        };
        let inner_depth = nesting.depth(open) + 1;
        if tokens[open].is_keyword("CASE") {
            for at in open + 1..close {
                if nesting.depth(at) == inner_depth && tokens[at].is_keyword("WHEN") {
                    let then = (at + 1..close)
                        .find(|&i| nesting.depth(i) == inner_depth && tokens[i].is_keyword("THEN"))
                        .unwrap_or(close);
                    hoist(at + 1, then);
                }
            }
        } else if tokens[open].is_punct("(") {
            let mut item = open + 1;
            while item < close {
                let end = item_end(tokens, &nesting, item, inner_depth, true);
                // The item without a keyword in front of it, as in
                // `FILTER (WHERE x)`.
                let start = if is_clause_keyword(&tokens[item]) {
                    item + 1
                } else {
                    item
                };
                hoist(start, end);
                item = end + 1;
            }
        }
    }

    // The condition of a WHERE in place of the result columns: the rows
    // differ because the condition differs.
    for (at, token) in tokens.iter().enumerate() {
        if !token.is_keyword("WHERE") {
            continue;
        }
        let depth = nesting.depth(at);
        let at_depth = |index: usize| nesting.depth(index) == depth;
        let Some(select) = (0..at)
            .rev()
            .take_while(|&i| nesting.depth(i) >= depth)
            .find(|&i| at_depth(i) && tokens[i].is_keyword("SELECT"))
        else {
            continue;
        };
        let list_end = (select + 1..at)
            .find(|&i| at_depth(i) && tokens[i].is_keyword("FROM"))
            .unwrap_or(at);
        let mut end = at + 1;
        while end < tokens.len()
            && nesting.depth(end) >= depth
            && !(at_depth(end) && is_one_of(&tokens[end], ITEM_BOUNDARIES))
        {
            end += 1;
        }
        if end == at + 1 {
            continue;
        }
        // `SELECT <condition> <the FROM clause>`.
        let mut with = tokens[at + 1..end].to_vec();
        with.extend_from_slice(&tokens[list_end..at]);
        candidates.push(Edit::replace(select + 1, end, &with));
    }
    candidates
}

/// How far a literal is from the smallest literal of its kind: 0 for `0`,
/// `''` and `X''`, 1 for `1`, `0.0`, `1.0`, `'a'` and `X'00'`, 2 for all
/// others. The shrinker keeps a literal edit only when this number becomes
/// smaller or the literal becomes shorter, so literal edits end.
pub(crate) fn literal_rank(token: &Token) -> usize {
    let text = token.text.as_str();
    match token.kind {
        TokenKind::Number => match text {
            "0" => 0,
            "1" | "0.0" | "1.0" => 1,
            _ => 2,
        },
        TokenKind::Text => match text {
            "''" => 0,
            "'a'" => 1,
            _ => 2,
        },
        TokenKind::Blob => match text.to_ascii_uppercase().as_str() {
            "X''" => 0,
            "X'00'" => 1,
            _ => 2,
        },
        TokenKind::Word | TokenKind::QuotedName | TokenKind::Punct => 0,
    }
}

/// Candidates that put a smaller literal in place of a literal.
pub(crate) fn literal_shrinks(tokens: &[Token]) -> Vec<Edit> {
    let mut candidates = Vec::new();
    for (at, token) in tokens.iter().enumerate() {
        for smaller in smaller_literals(token) {
            if smaller != token.text {
                let replacement = Token::new(token.kind, smaller);
                candidates.push(Edit::replace(at, at + 1, &[replacement]));
            }
        }
    }
    candidates
}

/// Smaller literals of the kind of `token`, smallest first.
fn smaller_literals(token: &Token) -> Vec<String> {
    let text = token.text.as_str();
    if literal_rank(token) == 1 {
        return match token.kind {
            TokenKind::Number if text == "1.0" => vec!["0".to_string(), "1".to_string()],
            TokenKind::Number => vec!["0".to_string()],
            TokenKind::Text => vec!["''".to_string()],
            TokenKind::Blob => vec!["X''".to_string()],
            TokenKind::Word | TokenKind::QuotedName | TokenKind::Punct => Vec::new(),
        };
    }
    match token.kind {
        TokenKind::Number if literal_rank(token) == 2 => {
            let mut smaller = vec!["0".to_string(), "1".to_string()];
            // A real number stays a real number when the failure needs one.
            if text.contains(['.', 'e', 'E']) && !text.to_ascii_lowercase().starts_with("0x") {
                smaller.extend(["0.0".to_string(), "1.0".to_string()]);
            }
            // The digits before the fraction and the exponent, and half of
            // them.
            let digits: String = text.chars().take_while(char::is_ascii_digit).collect();
            if !digits.is_empty() && digits != text {
                smaller.push(digits.clone());
            }
            if digits.len() > 1 {
                smaller.push(digits[..digits.len() / 2].to_string());
            }
            smaller
        }
        TokenKind::Text if literal_rank(token) == 2 && text.starts_with('\'') => {
            let mut smaller = vec!["''".to_string(), "'a'".to_string()];
            let inner: Vec<char> = text[1..text.len() - 1].chars().collect();
            // A doubled quote must stay whole, so cut only text without one.
            if inner.len() > 1 && !inner.contains(&'\'') {
                let half = inner.len() / 2;
                smaller.push(format!("'{}'", inner[..half].iter().collect::<String>()));
                smaller.push(format!("'{}'", inner[half..].iter().collect::<String>()));
                smaller.push(format!("'{}'", inner[0]));
            }
            smaller
        }
        TokenKind::Blob if literal_rank(token) == 2 && text.len() > 3 => {
            let mut smaller = vec!["X''".to_string(), "X'00'".to_string()];
            let hex = &text[2..text.len() - 1];
            if hex.len() > 2 && hex.len() % 2 == 0 && hex.is_ascii() {
                let half = (hex.len() / 4).max(1) * 2;
                smaller.push(format!("X'{}'", &hex[..half]));
                smaller.push(format!("X'{}'", &hex[half..]));
                smaller.push(format!("X'{}'", &hex[..2]));
            }
            smaller
        }
        TokenKind::Number
        | TokenKind::Text
        | TokenKind::Blob
        | TokenKind::Word
        | TokenKind::QuotedName
        | TokenKind::Punct => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tokens::{render, tokenize};

    fn rendered(tokens: &[Token], edits: Vec<Edit>) -> Vec<String> {
        edits
            .iter()
            .map(|edit| render(&edit.apply(tokens)))
            .collect()
    }

    fn edits_of(sql: &str, edits: fn(&[Token]) -> Vec<Edit>) -> Vec<String> {
        let tokens = tokenize(sql);
        rendered(&tokens, edits(&tokens))
    }

    fn replacements(tokens: &[Token]) -> Vec<Edit> {
        super::replacements(tokens, &[Token::new(TokenKind::Blob, "X'FF80'")])
    }

    #[test]
    fn expressions_are_the_items_of_lists_clauses_and_cases() {
        let found: Vec<String> = expressions(&tokenize(
            "SELECT max(0) FILTER (WHERE CASE WHEN a > 1 THEN 2 * 3 ELSE b END IS NULL) \
             FROM t WHERE c IN (0 / 0) ORDER BY 4 * 5, d",
        ))
        .iter()
        .map(|tokens| render(tokens))
        .collect();
        for expected in [
            "a > 1",
            "2 * 3",
            "b",
            "0 / 0",
            "4 * 5",
            "c IN (0 / 0)",
            "CASE WHEN a > 1 THEN 2 * 3 ELSE b END IS NULL",
        ] {
            assert!(
                found.contains(&expected.to_string()),
                "{expected}: {found:#?}"
            );
        }
        assert!(
            found.windows(2).all(|pair| pair[0].len() <= pair[1].len()),
            "{found:#?}"
        );
    }

    #[test]
    fn subexpressions_are_parts_of_an_expression_and_never_a_new_literal() {
        let sql = "SELECT quote(a || b) < 'x' FROM t WHERE (c) BETWEEN 1 AND d ORDER BY 1";
        let candidates = edits_of(sql, subexpressions);
        for expected in [
            "SELECT quote(a || b) FROM t WHERE (c) BETWEEN 1 AND d ORDER BY 1",
            "SELECT a || b < 'x' FROM t WHERE (c) BETWEEN 1 AND d ORDER BY 1",
            "SELECT quote(a) < 'x' FROM t WHERE (c) BETWEEN 1 AND d ORDER BY 1",
            "SELECT quote(a || b) < 'x' FROM t WHERE c BETWEEN 1 AND d ORDER BY 1",
            "SELECT quote(a || b) < 'x' FROM t WHERE (c) ORDER BY 1",
            // The condition of the WHERE as the result column.
            "SELECT (c) BETWEEN 1 AND d FROM t ORDER BY 1",
            // An argument as a statement of its own.
            "SELECT a || b",
        ] {
            assert_has(&candidates, expected);
        }
        let candidates = edits_of(
            "UPDATE t SET a = max(1) FILTER (WHERE CASE WHEN 2 * 3 > b THEN 1 END IS NULL)",
            subexpressions,
        );
        assert_has(&candidates, "SELECT 2 * 3 > b");
        assert_has(&candidates, "SELECT CASE WHEN 2 * 3 > b THEN 1 END IS NULL");
        let tokens = tokenize(sql);
        for edit in subexpressions(&tokens) {
            assert!(
                edit.with.iter().all(|token| tokens.contains(token)),
                "{}",
                render(&edit.apply(&tokens))
            );
        }
    }

    fn assert_has(candidates: &[String], expected: &str) {
        let expected = render(&tokenize(expected));
        assert!(
            candidates.contains(&expected),
            "missing {expected:?} in {candidates:#?}"
        );
    }

    #[test]
    fn deletions_remove_items_clauses_and_constraints() {
        let candidates = edits_of(
            "SELECT a, f(b, c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY a, b LIMIT 3",
            deletions,
        );
        for expected in [
            "SELECT f(b, c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY a, b LIMIT 3",
            "SELECT a FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY a, b LIMIT 3",
            "SELECT a, f(c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY a, b LIMIT 3",
            "SELECT a, f(b, c) FROM t WHERE a > 1 ORDER BY a, b LIMIT 3",
            "SELECT a, f(b, c) FROM t LEFT JOIN u ON t.a = u.a ORDER BY a, b LIMIT 3",
            "SELECT a, f(b, c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 LIMIT 3",
            "SELECT a, f(b, c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY a, b",
            "SELECT a, f(b, c) FROM t LEFT JOIN u ON t.a = u.a WHERE a > 1 ORDER BY b LIMIT 3",
        ] {
            assert_has(&candidates, expected);
        }

        let candidates = edits_of(
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT NOT NULL DEFAULT ('x') UNIQUE, \
             c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
            deletions,
        );
        for expected in [
            "CREATE TABLE t (a INTEGER PRIMARY KEY, c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT NOT NULL DEFAULT ('x') UNIQUE, CHECK (a > 0))",
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT NOT NULL DEFAULT ('x') UNIQUE, c INT REFERENCES p(id) ON DELETE SET NULL)",
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT DEFAULT ('x') UNIQUE, c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT NOT NULL UNIQUE, c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
            "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT NOT NULL DEFAULT ('x'), c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
            "CREATE TABLE t (a INTEGER, b TEXT NOT NULL DEFAULT ('x') UNIQUE, c INT REFERENCES p(id) ON DELETE SET NULL, CHECK (a > 0))",
        ] {
            assert_has(&candidates, expected);
        }
    }

    #[test]
    fn deletions_remove_rows_of_an_insert() {
        let candidates = edits_of(
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            deletions,
        );
        assert_has(&candidates, "INSERT INTO t VALUES (2, 'b'), (3, 'c')");
        assert_has(&candidates, "INSERT INTO t VALUES (1, 'a'), (3, 'c')");
        assert_has(&candidates, "INSERT INTO t VALUES (1, 'a'), (2, 'b')");
    }

    #[test]
    fn deletions_keep_brackets_paired() {
        let tokens = tokenize("SELECT (a + (b)) FROM t WHERE CASE WHEN a THEN 1 END");
        for edit in deletions(&tokens) {
            let candidate = edit.apply(&tokens);
            let nesting = Nesting::of(&candidate);
            assert!(
                nesting.is_balanced(0, candidate.len()),
                "{}",
                render(&candidate)
            );
        }
    }

    #[test]
    fn replacements_take_operands_arguments_and_case_results() {
        let candidates = edits_of(
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(c + 1) FROM t WHERE (d) AND e",
            replacements,
        );
        for expected in [
            "SELECT x'01' || b AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT 2 AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' ELSE 2 END AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN b ELSE 2 END AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, c + 1 FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(c) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(c + 1) FROM t WHERE d AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(c + 1) FROM t WHERE (d)",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(c + 1) FROM t WHERE e",
            "SELECT 1 AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, NULL FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || X'' ELSE 2 END AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(0.0 + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, abs(X'FF80' + 1) FROM t WHERE (d) AND e",
            "SELECT '' AS e, abs(c + 1) FROM t WHERE (d) AND e",
            "SELECT CASE WHEN a THEN x'01' || b ELSE 2 END AS e, X'' FROM t WHERE (d) AND e",
        ] {
            assert_has(&candidates, expected);
        }
    }

    #[test]
    fn literals_shrink_toward_the_smallest_of_their_kind() {
        let candidates = edits_of("SELECT X'0A0B0C0D', 'hello', 12345.5", literal_shrinks);
        for expected in [
            "SELECT X'', 'hello', 12345.5",
            "SELECT X'00', 'hello', 12345.5",
            "SELECT X'0A0B', 'hello', 12345.5",
            "SELECT X'0A', 'hello', 12345.5",
            "SELECT X'0A0B0C0D', '', 12345.5",
            "SELECT X'0A0B0C0D', 'he', 12345.5",
            "SELECT X'0A0B0C0D', 'hello', 0",
            "SELECT X'0A0B0C0D', 'hello', 0.0",
            "SELECT X'0A0B0C0D', 'hello', 12345",
        ] {
            assert_has(&candidates, expected);
        }
        // The smallest literals have no candidates, so the edits end.
        assert!(literal_shrinks(&tokenize("SELECT X'', '', 0")).is_empty());
        let candidates = edits_of("SELECT 'a', 1, X'00'", literal_shrinks);
        assert_eq!(
            candidates,
            [
                "SELECT '', 1, X'00'",
                "SELECT 'a', 0, X'00'",
                "SELECT 'a', 1, X''"
            ]
        );
    }
}
