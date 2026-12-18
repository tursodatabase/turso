//! The SQL text of a statement with its bound values in place of its
//! parameter markers, as `sqlite3_expanded_sql` returns it.

use std::num::NonZero;
use turso_core::{Statement, Value};
use turso_parser::{lexer::Lexer, token::TokenType};

/// Returns the SQL text of `stmt` with every parameter marker replaced by the
/// literal of its currently bound value (NULL when unbound), following
/// SQLite's sqlite3_expanded_sql rendering. `stmt` is a statement of a
/// SQLite database, so its text is SQLite text. The lexer finds the markers,
/// so string literals, quoted identifiers and comments are never mistaken
/// for markers. Each marker resolves to its bind index from its own text:
/// `?N` carries the number, named markers are looked up in the parameter
/// table (the same marker can occur several times), and a bare `?` takes one
/// more than the largest number assigned so far, which is SQLite's numbering
/// rule.
pub fn expanded_sql(stmt: &Statement) -> String {
    let sql = stmt.get_sql();
    let mut out = String::with_capacity(sql.len());
    let mut max_index = 0usize;
    let mut copied_up_to = 0;
    for token in Lexer::new(sql.as_bytes()) {
        let Ok(token) = token else {
            // The statement already parsed once, so finding its markers
            // cannot fail; return the unexpanded SQL if it somehow does.
            return sql.to_string();
        };
        if token.token_type != TokenType::TK_VARIABLE {
            continue;
        }
        let start = token.value.as_ptr() as usize - sql.as_ptr() as usize;
        let end = start + token.value.len();
        out.push_str(&sql[copied_up_to..start]);
        copied_up_to = end;
        let text = &sql[start..end];
        let index = if let Some(digits) = text.strip_prefix('?') {
            if digits.is_empty() {
                max_index + 1
            } else {
                digits.parse().unwrap_or(0)
            }
        } else {
            stmt.parameter_index(text).map_or(0, |i| i.get())
        };
        max_index = max_index.max(index);
        let value = NonZero::new(index)
            .map(|i| stmt.parameter_value(i))
            .unwrap_or(Value::Null);
        append_expanded_literal(&mut out, &value);
    }
    out.push_str(&sql[copied_up_to..]);
    out
}

/// Appends `value` to `out` as a SQL literal, the way SQLite renders bound
/// parameters into expanded SQL: NULL, decimal integers, floats, single-quoted
/// text with embedded quotes doubled, and x'..' hex blobs.
///
/// This deliberately does not reuse Value::exec_quote: SQLite's quote() and
/// its expanded-SQL rendering differ (quote() emits X'..' uppercase blobs and
/// truncates text at an embedded NUL; expanded SQL emits x'..' lowercase).
fn append_expanded_literal(out: &mut String, value: &Value) {
    use std::fmt::Write;
    match value {
        Value::Null => out.push_str("NULL"),
        Value::Text(t) => {
            out.push('\'');
            for ch in t.as_str().chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
        }
        Value::Blob(b) => {
            out.push_str("x'");
            for byte in b.iter() {
                let _ = write!(out, "{byte:02x}");
            }
            out.push('\'');
        }
        other => {
            let _ = write!(out, "{other}");
        }
    }
}
