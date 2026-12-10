//! Tests of [splice]: how ALTER TABLE RENAME writes the new name in place of
//! the old one, as SQLite's renameEditSql does.

use super::{splice, NewName};

/// `sql` with `new` in place of each name that starts at a `|` mark. The
/// marks are taken out first. A name that starts at a `^` mark also keeps
/// its old name as a result column name.
fn renamed(marked_sql: &str, new: &str, quote: bool) -> String {
    let mut sql = String::new();
    let (mut positions, mut keep_names) = (Vec::new(), Vec::new());
    for c in marked_sql.chars() {
        // Name positions count from 1, as the parser gives them.
        let pos = u32::try_from(sql.len() + 1).unwrap();
        match c {
            '|' => positions.push(pos),
            '^' => {
                positions.push(pos);
                keep_names.push(pos);
            }
            c => sql.push(c),
        }
    }
    let new = NewName {
        stored: new,
        bare: new,
    };
    splice(&sql, positions, &new, quote, &keep_names)
}

#[test]
fn a_bare_name_stays_bare() {
    assert_eq!(
        renamed("SELECT |a, t.|a FROM t", "c", false),
        "SELECT c, t.c FROM t"
    );
}

#[test]
fn a_quoted_old_name_gives_a_quoted_new_name() {
    assert_eq!(
        renamed("SELECT |\"a\", |[a], |`a`, |'a' FROM t", "c", false),
        "SELECT \"c\", \"c\", \"c\", \"c\" FROM t"
    );
}

#[test]
fn a_quoted_new_name_is_always_quoted() {
    assert_eq!(
        renamed("SELECT |a FROM t", "c", true),
        "SELECT \"c\" FROM t"
    );
}

#[test]
fn a_quote_in_the_new_name_is_doubled() {
    assert_eq!(
        renamed("SELECT |a FROM t", "c\"d", true),
        "SELECT \"c\"\"d\" FROM t"
    );
}

#[test]
fn a_doubled_quote_is_part_of_the_old_name() {
    assert_eq!(
        renamed("SELECT |\"a\"\"b\" FROM t", "c", false),
        "SELECT \"c\" FROM t"
    );
}

#[test]
fn a_space_separates_the_new_name_from_a_quote_after_it() {
    assert_eq!(
        renamed("SELECT t.|a\"x\" FROM t", "c", true),
        "SELECT t.\"c\" \"x\" FROM t"
    );
}

#[test]
fn a_kept_name_follows_the_new_name() {
    assert_eq!(
        renamed("SELECT ^a, ^\"b\" FROM t", "c", false),
        "SELECT c AS a, \"c\" AS \"b\" FROM t"
    );
}

#[test]
fn a_name_at_two_positions_is_written_once() {
    let sql = "SELECT a FROM t";
    assert_eq!(
        splice(
            sql,
            [8, 8],
            &NewName {
                stored: "c",
                bare: "c"
            },
            false,
            &[]
        ),
        "SELECT c FROM t"
    );
}
