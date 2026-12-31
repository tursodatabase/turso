//! Writes the names of a statement in a different case than the statement holds them.
//!
//! The generator finds tables, columns and indexes by their exact name, so a
//! statement keeps the names as the schema stores them. Only the SQL text of
//! the statement changes.

use rand::Rng;

use crate::ast::{AlterTableAction, Stmt};
use crate::context::Context;
use crate::policy::{Dialect, Policy};

/// Returns the SQL text of `stmt`. In some statements a part of the names has
/// a different case than in the schema.
pub fn sql_with_name_case(stmt: &Stmt, policy: &Policy, ctx: &mut Context) -> String {
    let sql = stmt.to_string();
    let config = &policy.identifier_config;
    if !ctx.gen_bool_with_prob(config.other_case_statement_probability) {
        return sql;
    }
    let Some(keep) = names_to_keep(stmt, policy.dialect) else {
        return sql;
    };
    change_name_case(&sql, ctx.rng_mut(), |name| {
        has_generated_prefix(name) && !keep.contains(&name)
    })
}

/// The names in `stmt` whose case must not change. Returns `None` if the
/// statement must stay as it is.
fn names_to_keep(stmt: &Stmt, dialect: Dialect) -> Option<Vec<&str>> {
    // PostgreSQL folds a name without quotes to lower case, also where the
    // statement defines it, and the generator writes no quotes.
    if dialect == Dialect::Postgres {
        return Some(vec![]);
    }
    // SQLite stores a new name as the statement writes it. The generator
    // compares the names of a new foreign key with the schema, so CREATE
    // TABLE keeps every name.
    match stmt {
        Stmt::CreateTable(_) => None,
        Stmt::AlterTable(alter) => Some(match &alter.action {
            AlterTableAction::RenameTo(new_name) => vec![new_name],
            AlterTableAction::AddColumn(column) => vec![&column.name],
            AlterTableAction::RenameColumn { new_name, .. } => vec![new_name],
            AlterTableAction::DropColumn(_) => vec![],
        }),
        Stmt::CreateIndex(create) => Some(vec![unqualified(&create.name)]),
        Stmt::CreateTrigger(create) => Some(vec![unqualified(&create.name)]),
        _ => Some(vec![]),
    }
}

fn unqualified(name: &str) -> &str {
    name.rsplit_once('.').map_or(name, |(_, name)| name)
}

/// The names of generated tables, columns, indexes and triggers start with
/// one of these prefixes. Keywords, functions, aliases and database names do
/// not.
fn has_generated_prefix(name: &str) -> bool {
    ["tbl_", "col_", "idx_", "trg_"].iter().any(|prefix| {
        name.get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    })
}

/// Changes the case of about half of the words in `sql` that `may_change`
/// accepts. String literals stay as they are.
pub fn change_name_case(
    sql: &str,
    rng: &mut impl Rng,
    may_change: impl Fn(&str) -> bool,
) -> String {
    let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut changed = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(first) = rest.chars().next() {
        let len = if first == '\'' {
            // The text up to the next quote. A doubled quote starts another
            // literal here, which gives the same result.
            rest[1..].find('\'').map_or(rest.len(), |end| end + 2)
        } else if is_word(first) {
            rest.find(|c| !is_word(c)).unwrap_or(rest.len())
        } else {
            first.len_utf8()
        };
        let (token, tail) = rest.split_at(len);
        if is_word(first) && may_change(token) && rng.random_bool(0.5) {
            changed.push_str(&match rng.random_range(0..3) {
                0 => token.to_ascii_uppercase(),
                1 => token.to_ascii_lowercase(),
                _ => mixed_case(token, rng),
            });
        } else {
            changed.push_str(token);
        }
        rest = tail;
    }
    changed
}

/// Returns `name` with each letter in a random case.
pub(crate) fn mixed_case(name: &str, rng: &mut impl Rng) -> String {
    name.chars()
        .map(|c| {
            if rng.random_bool(0.5) {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::ast::AlterTableStmt;
    use crate::policy::IdentifierConfig;

    fn rename_column() -> Stmt {
        Stmt::AlterTable(AlterTableStmt {
            table: "aux.tbl_Red_fox".to_string(),
            action: AlterTableAction::RenameColumn {
                old_name: "col_old".to_string(),
                new_name: "col_new".to_string(),
            },
        })
    }

    fn texts(stmt: &Stmt, dialect: Dialect) -> Vec<String> {
        let policy = Policy {
            dialect,
            identifier_config: IdentifierConfig {
                other_case_statement_probability: 1.0,
                ..Default::default()
            },
            ..Default::default()
        };
        (0..50)
            .map(|seed| sql_with_name_case(stmt, &policy, &mut Context::new_with_seed(seed)))
            .collect()
    }

    #[test]
    fn only_the_case_of_references_changes() {
        let stmt = rename_column();
        let texts = texts(&stmt, Dialect::Sqlite);
        for text in &texts {
            assert!(text.eq_ignore_ascii_case(&stmt.to_string()), "{text}");
            assert!(text.starts_with("ALTER TABLE aux."), "{text}");
            assert!(text.ends_with(" TO col_new"), "{text}");
        }
        assert!(texts.iter().collect::<HashSet<_>>().len() > 10);
    }

    #[test]
    fn postgres_statements_also_change_the_names_they_define() {
        let texts = texts(&rename_column(), Dialect::Postgres);
        assert!(texts.iter().any(|text| !text.ends_with(" TO col_new")));
    }

    #[test]
    fn string_literals_keep_their_case() {
        let sql = "SELECT col_a FROM tbl_b WHERE col_a = 'it''s col_a' AND col_é = x'ab'";
        let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(1);
        for _ in 0..50 {
            let changed = change_name_case(sql, &mut rng, has_generated_prefix);
            assert!(changed.contains(" 'it''s col_a' "), "{changed}");
            assert!(changed.ends_with("x'ab'"), "{changed}");
        }
    }
}
