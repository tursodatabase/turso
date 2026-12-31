//! Writes the names of a query in a different case than the query holds them.
//!
//! The shadow model finds tables, columns and indexes by their exact name, so a query keeps
//! the names as the model stores them. Only the SQL text of the query changes.

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use sql_gen::change_name_case;
use sql_generation::model::query::alter_table::{AlterTable, AlterTableType};

use crate::model::Query;

/// Returns the SQL text of `query` with some references to tables, columns and indexes in a
/// different case. The same seed always gives the same text.
pub(super) fn sql_with_other_name_case(query: &Query, seed: u64) -> String {
    let sql = query.to_string();
    match names_to_keep(query) {
        Some(names) => {
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            change_name_case(&sql, &mut rng, |name| {
                is_generated_name(name) && !names.contains(&name)
            })
        }
        None => sql,
    }
}

/// The names that `query` defines. The database stores them as they are written, and the
/// simulator compares the stored table names with the model, so their case must not change.
/// Returns `None` if the query must stay as it is.
fn names_to_keep(query: &Query) -> Option<Vec<&str>> {
    match query {
        Query::Select(_)
        | Query::LateralSelect(_)
        | Query::Insert(_)
        | Query::Delete(_)
        | Query::Update(_)
        | Query::Drop(_)
        | Query::DropIndex(_) => Some(vec![]),
        Query::CreateIndex(create_index) => Some(vec![&create_index.index.index_name]),
        Query::CreateTrigger(create_trigger) => Some(vec![&create_trigger.name]),
        Query::AlterTable(AlterTable {
            alter_table_type, ..
        }) => Some(match alter_table_type {
            AlterTableType::RenameTo { new_name } => vec![new_name],
            AlterTableType::AddColumn { column } => vec![&column.name],
            AlterTableType::AlterColumn { new, .. } => vec![&new.name],
            AlterTableType::RenameColumn { new, .. } => vec![new],
            AlterTableType::DropColumn { .. } => vec![],
        }),
        Query::Create(_)
        | Query::CreateSequence(_)
        | Query::DropSequence(_)
        | Query::Nextval(_)
        | Query::Setval(_)
        | Query::Begin(_)
        | Query::Commit(_)
        | Query::Rollback(_)
        | Query::Savepoint(_)
        | Query::RollbackToSavepoint(_)
        | Query::ReleaseSavepoint(_)
        | Query::Pragma(_)
        | Query::Placeholder => None,
    }
}

/// Generated table, column and index names end with an underscore and a number. Keywords,
/// functions and database names do not.
fn is_generated_name(token: &str) -> bool {
    token.starts_with(|c: char| c.is_ascii_alphabetic())
        && token.rsplit_once('_').is_some_and(|(_, number)| {
            !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sql_generation::model::query::Drop;

    #[test]
    fn only_the_case_of_references_changes() {
        let query = Query::AlterTable(AlterTable {
            table_name: "aux0.red_fox_1".to_string(),
            alter_table_type: AlterTableType::RenameColumn {
                old: "Blue_cat_2".to_string(),
                new: "new_cat_3".to_string(),
            },
        });
        let mut texts = std::collections::HashSet::new();
        for seed in 0..50 {
            let text = sql_with_other_name_case(&query, seed);
            assert!(text.eq_ignore_ascii_case(&query.to_string()), "{text}");
            assert!(text.starts_with("ALTER TABLE aux0."), "{text}");
            assert!(text.ends_with(" TO new_cat_3"), "{text}");
            texts.insert(text);
        }
        assert!(texts.len() > 10, "{texts:?}");
    }

    #[test]
    fn the_seed_decides_the_text() {
        let query = Query::Drop(Drop {
            table: "Red_fox_1".into(),
        });
        let texts: Vec<_> = (0..20)
            .map(|seed| sql_with_other_name_case(&query, seed))
            .collect();
        assert!(texts.iter().any(|text| *text != query.to_string()));
        for (seed, text) in (0..).zip(&texts) {
            assert_eq!(*text, sql_with_other_name_case(&query, seed));
        }
    }
}
