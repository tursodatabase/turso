//! Finds the names in Rust code that the tool does not compile, such as
//! doctests, exported macros and code for other platforms. Such code can use
//! an item that has the same name, so the tool does not report the item.

use std::collections::BTreeSet;

use rustc_lexer::{LiteralKind, TokenKind};

/// Adds the names in Rust code to `names`: the identifiers, and the numbers,
/// which can be the names of tuple fields. Comments, strings and attributes
/// are not code that uses items, so they add no names.
pub(crate) fn add_names(code: &str, names: &mut BTreeSet<String>) {
    let mut tokens = Vec::new();
    let mut pos = 0;
    for token in rustc_lexer::tokenize(code) {
        let text = &code[pos..pos + token.len as usize];
        pos += token.len as usize;
        match token.kind {
            TokenKind::Whitespace
            | TokenKind::LineComment { .. }
            | TokenKind::BlockComment { .. } => {}
            kind => tokens.push((kind, text)),
        }
    }
    let mut i = 0;
    while i < tokens.len() {
        let (kind, text) = tokens[i];
        i += 1;
        match kind {
            TokenKind::Pound => i = skip_attribute(&tokens, i),
            TokenKind::Ident => {
                names.insert(text.to_string());
            }
            TokenKind::RawIdent => {
                names.insert(text.trim_start_matches("r#").to_string());
            }
            // `x.0.1` has the float `0.1`.
            TokenKind::Literal {
                kind: LiteralKind::Int { .. } | LiteralKind::Float { .. },
                ..
            } => names.extend(text.split('.').map(str::to_string)),
            _ => {}
        }
    }
}

/// Returns the position after the attribute that starts after a `#` at
/// `start - 1`, or `start` if no attribute starts there.
fn skip_attribute(tokens: &[(TokenKind, &str)], start: usize) -> usize {
    let mut i = start;
    if matches!(tokens.get(i), Some((TokenKind::Bang, _))) {
        i += 1;
    }
    if !matches!(tokens.get(i), Some((TokenKind::OpenBracket, _))) {
        return start;
    }
    let mut depth = 0;
    for (offset, (kind, _)) in tokens[i..].iter().enumerate() {
        match kind {
            TokenKind::OpenBracket => depth += 1,
            TokenKind::CloseBracket => {
                depth -= 1;
                if depth == 0 {
                    return i + offset + 1;
                }
            }
            _ => {}
        }
    }
    tokens.len()
}

/// Returns the code of the doctests in a doc comment. Rustdoc compiles the
/// code blocks of the comment that are Rust. An indented line outside a fenced
/// block can be a code block too, so it counts as code.
pub(crate) fn doctest_code(doc: &str) -> String {
    // Rustdoc removes the indent that all lines have.
    let indent = doc
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.len() - line.trim_start().len())
        .min()
        .unwrap_or(0);
    let mut code = String::new();
    // The characters that close the current fenced block, and whether the
    // block is Rust.
    let mut fence: Option<(String, bool)> = None;
    for line in doc.lines() {
        let line = line.get(indent..).unwrap_or("");
        let trimmed = line.trim_start();
        if let Some((close, rust)) = &fence {
            if trimmed.starts_with(close.as_str())
                && trimmed.trim_end().chars().all(|c| close.starts_with(c))
            {
                fence = None;
            } else if *rust {
                code.push_str(line);
                code.push('\n');
            }
            continue;
        }
        let fence_len = ['`', '~']
            .iter()
            .map(|&c| trimmed.chars().take_while(|&t| t == c).count())
            .max()
            .unwrap_or(0);
        if fence_len >= 3 {
            let (close, info) = trimmed.split_at(fence_len);
            fence = Some((close.to_string(), is_rust(info)));
        } else if line.starts_with("    ") || line.starts_with('\t') {
            code.push_str(line);
            code.push('\n');
        }
    }
    code
}

/// Returns true if rustdoc compiles a fenced code block with this info
/// string as Rust: each word is a word that rustdoc knows, or a word is
/// `rust`.
fn is_rust(info: &str) -> bool {
    let words: Vec<&str> = info
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|word| !word.is_empty())
        .collect();
    let known = |word: &&str| {
        matches!(
            *word,
            "should_panic"
                | "no_run"
                | "ignore"
                | "test_harness"
                | "compile_fail"
                | "standalone_crate"
        ) || word.starts_with("edition")
            || word.starts_with("ignore-")
            || word.starts_with('{')
            || (word.starts_with('E') && word[1..].chars().all(|c| c.is_ascii_digit()))
    };
    words.contains(&"rust") || words.iter().all(known)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(code: &str) -> Vec<String> {
        let mut names = BTreeSet::new();
        add_names(code, &mut names);
        names.into_iter().collect()
    }

    #[test]
    fn finds_the_names_in_code() {
        let code = r#"
            #[cfg(windows)]
            #![allow(dead_code)]
            // helper is in a comment
            let r#type = crate::w::helper(x.0.1, "text"); /* other */
        "#;
        assert_eq!(
            names(code),
            ["0", "1", "crate", "helper", "let", "type", "w", "x"]
        );
    }

    #[test]
    fn finds_the_code_of_doctests() {
        let doc = "
 Text with a name.

 ```
 # use a::hidden;
 visible();
 ```

 ```text
 not_code();
 ```

 ```no_run,edition2021
 no_run();
 ```

 ~~~rust,ignore
 ignored();
 ~~~

     indented();
";
        let code = doctest_code(doc);
        assert_eq!(
            names(&code),
            ["a", "hidden", "ignored", "indented", "no_run", "use", "visible"]
        );
    }
}
