//! The SQL statements of the workload.

use rand::Rng;

use crate::fts;
use crate::protocol::{Check, Column, Constraint, DataType, Schema, Table};
use crate::rng::CommandRng;
use crate::schema::random_identifier;

/// How a test command biases the statements that it makes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Profile {
    /// The weight of the INSERT statements.
    pub(crate) insert: u32,
    /// The weight of the UPDATE statements.
    pub(crate) update: u32,
    /// The weight of the DELETE statements.
    pub(crate) delete: u32,
    /// The weight of the statements that only read.
    pub(crate) read: u32,
    /// With a number, the statements use only this number of different keys.
    /// Thus the commands that run at the same time write the same rows.
    pub(crate) key_space: Option<u32>,
    /// True if each text value and each blob value is large.
    pub(crate) large_values: bool,
}

impl Profile {
    /// The same share for each type of statement, as a workload with no bias
    /// has.
    pub(crate) const MIXED: Profile = Profile {
        insert: 3,
        update: 3,
        delete: 3,
        read: 3,
        key_space: None,
        large_values: false,
    };
}

/// A statement of the workload.
pub(crate) enum Statement {
    /// A statement whose rows nobody reads.
    Plain(String),
    /// A query whose rows the server examines.
    Check(CheckQuery),
}

/// A query and the property that its rows must have.
pub(crate) struct CheckQuery {
    pub(crate) sql: String,
    pub(crate) check: Check,
}

#[derive(Clone, Copy)]
enum Operation {
    Insert,
    Update,
    Delete,
    Read,
}

pub(crate) fn random_statement(
    rng: &mut CommandRng,
    schema: &Schema,
    profile: &Profile,
) -> Statement {
    match schema {
        Schema::Tables(tables) => {
            let table = rng.choose(tables);
            let operation = *rng.choose_weighted(&[
                (Operation::Insert, profile.insert),
                (Operation::Update, profile.update),
                (Operation::Delete, profile.delete),
                (Operation::Read, profile.read),
            ]);
            Statement::Plain(match operation {
                Operation::Insert => generate_insert(rng, table, profile),
                Operation::Update => generate_update(rng, table, profile),
                Operation::Delete => generate_delete(rng, table, profile),
                Operation::Read => {
                    let unique = unique_columns(table);
                    // One read in four compares an index with its table.
                    // This query reads each value of the column, so it costs
                    // more than the other reads.
                    if !unique.is_empty() && rng.random_ratio(1, 4) {
                        let column = *rng.choose(&unique);
                        return Statement::Check(unique_check(table, column));
                    }
                    generate_read(rng, table, profile)
                }
            })
        }
        Schema::Fts { tables } => fts::random_statement(rng, *tables, profile),
    }
}

/// Generate a random INSERT statement for a table
fn generate_insert(rng: &mut CommandRng, table: &Table, profile: &Profile) -> String {
    let columns = table
        .columns
        .iter()
        .map(|col| col.name.clone())
        .collect::<Vec<_>>()
        .join(", ");

    let pk_column = table.primary_key();
    let values = table
        .columns
        .iter()
        .map(|col| {
            if col.name == pk_column.name {
                generate_key(rng, table, profile)
            } else {
                generate_random_value(rng, &col.data_type, profile)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    format!(
        "INSERT INTO {} ({}) VALUES ({});",
        table.name, columns, values
    )
}

/// Generate a random UPDATE statement for a table
fn generate_update(rng: &mut CommandRng, table: &Table, profile: &Profile) -> String {
    let pk_column = table.primary_key();

    // Get all non-primary key columns
    let non_pk_columns: Vec<_> = table
        .columns
        .iter()
        .filter(|col| col.name != pk_column.name)
        .collect();

    // If we have no non-PK columns, just update the primary key itself
    let set_clause = if non_pk_columns.is_empty() {
        format!(
            "{} = {}",
            pk_column.name,
            generate_random_value(rng, &pk_column.data_type, profile)
        )
    } else {
        non_pk_columns
            .iter()
            .map(|col| {
                format!(
                    "{} = {}",
                    col.name,
                    generate_random_value(rng, &col.data_type, profile)
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };

    format!(
        "UPDATE {} SET {} WHERE {} = {};",
        table.name,
        set_clause,
        pk_column.name,
        generate_key(rng, table, profile)
    )
}

/// Generate a random DELETE statement for a table
fn generate_delete(rng: &mut CommandRng, table: &Table, profile: &Profile) -> String {
    format!(
        "DELETE FROM {} WHERE {} = {};",
        table.name,
        table.primary_key().name,
        generate_key(rng, table, profile)
    )
}

/// Generate a read that scans many rows of a table.
fn generate_read(rng: &mut CommandRng, table: &Table, profile: &Profile) -> String {
    let column = rng.choose(&table.columns);
    if rng.random_ratio(1, 2) {
        format!(
            "SELECT count(*), sum(length({})) FROM {};",
            column.name, table.name
        )
    } else {
        let pk_column = table.primary_key();
        format!(
            "SELECT count(*), sum(length({})) FROM (SELECT * FROM {} WHERE {} >= {} ORDER BY {} LIMIT {});",
            column.name,
            table.name,
            pk_column.name,
            generate_key(rng, table, profile),
            pk_column.name,
            rng.random_range(1..200)
        )
    }
}

/// Give the columns of a table in which no value can occur two times: each
/// column with the UNIQUE constraint, and a primary key of one column.
pub(crate) fn unique_columns(table: &Table) -> Vec<&Column> {
    let is_key = |column: &&Column| column.constraints.contains(&Constraint::PrimaryKey);
    let keys = table.columns.iter().filter(is_key).count();
    table
        .columns
        .iter()
        .filter(|column| {
            column.constraints.contains(&Constraint::Unique) || (keys == 1 && is_key(column))
        })
        .collect()
}

/// Give the query that compares a unique column of a table with the table.
/// Its row has four numbers:
///
/// 1. The rows that a scan of the table gives.
/// 2. The rows that a scan in the order of the column gives. If the column
///    has an index, the engine reads the index for this scan.
/// 3. The values of the column that are not NULL.
/// 4. The different values of the column, in binary order.
///
/// The first two numbers are equal if the index has the rows of the table.
/// The last two numbers are equal if no value occurs two times. The index
/// of a key can have a collation that the column does not have. Values that
/// are equal in binary order are equal in each collation, so the count in
/// binary order is correct for each index. One statement gives the four
/// numbers, so that they are from one snapshot of the database.
pub(crate) fn unique_check(table: &Table, column: &Column) -> CheckQuery {
    let (table, column) = (&table.name, &column.name);
    CheckQuery {
        // The statement has no line break, so that it is one line of the SQL
        // log.
        sql: format!(
            "SELECT (SELECT count(*) FROM {table} NOT INDEXED), \
             (SELECT count(*) FROM (SELECT 1 FROM {table} ORDER BY {column})), \
             count({column}), count(DISTINCT {column} COLLATE BINARY) FROM {table}"
        ),
        check: Check::UniqueColumn {
            table: table.clone(),
            column: column.clone(),
        },
    }
}

/// Generate a value for the primary key of a table.
fn generate_key(rng: &mut CommandRng, table: &Table, profile: &Profile) -> String {
    let data_type = &table.primary_key().data_type;
    if !table.pk_values.is_empty() && rng.random_ratio(1, 2) {
        return rng.choose(&table.pk_values).clone();
    }
    let Some(key_space) = profile.key_space else {
        return generate_random_value(rng, data_type, profile);
    };
    let key = rng.random_range(0..key_space);
    match data_type {
        DataType::Integer | DataType::Numeric => key.to_string(),
        DataType::Real => format!("{key}.5"),
        DataType::Text => format!("'key_{key}'"),
        DataType::Blob => format!("x'{}'", hex::encode(format!("key_{key}"))),
    }
}

/// Generate a random value for a given data type
fn generate_random_value(rng: &mut CommandRng, data_type: &DataType, profile: &Profile) -> String {
    match data_type {
        DataType::Integer => rng.random_range(0..1000).to_string(),
        DataType::Real => format!("{:.2}", rng.random_range(0f32..100f32)),
        DataType::Text => {
            if profile.large_values {
                // A function makes the large part of the value, so that the
                // statement stays short in the SQL log.
                format!(
                    "'{}' || hex(zeroblob({}))",
                    random_identifier(rng),
                    rng.random_range(500..20_000)
                )
            } else if rng.random_ratio(1, 10) {
                // 10% chance of a text value large enough to spill into overflow
                // pages, also as a primary key or UNIQUE index key.
                let repeat = rng.random_range(20..400);
                format!("'{}'", random_identifier(rng).repeat(repeat))
            } else {
                format!("'{}'", random_identifier(rng))
            }
        }
        DataType::Blob => {
            if profile.large_values {
                format!("zeroblob({})", rng.random_range(1000..60_000))
            } else if rng.random_ratio(1, 5) {
                // 20% chance of generating a large blob via zeroblob() to trigger
                // page allocation (the pattern that exposed the savepoint rollback
                // bug in tursodatabase/turso#6176).
                let size = rng.random_range(1000..9000);
                format!("zeroblob({size})")
            } else {
                format!("x'{}'", hex::encode(random_identifier(rng)))
            }
        }
        DataType::Numeric => rng.random_range(0..1000).to_string(),
    }
}

#[cfg(all(test, not(antithesis)))]
mod tests {
    use std::collections::HashSet;

    use super::{random_statement, unique_columns, Profile, Statement};
    use crate::protocol::{Check, Column, Constraint, DataType, Schema, Table};
    use crate::rng::CommandRng;

    #[test]
    fn a_unique_column_has_the_unique_constraint_or_is_the_one_column_of_the_primary_key() {
        let one_key = table(&[
            ("k", &[Constraint::NotNull, Constraint::PrimaryKey]),
            ("n", &[Constraint::Unique]),
            ("x", &[Constraint::NotNull]),
            ("y", &[]),
        ]);
        assert_eq!(names(&unique_columns(&one_key)), ["k", "n"]);

        // One column of a primary key of two columns can have a value two
        // times. A reference database can have such a table.
        let two_keys = table(&[
            ("a", &[Constraint::PrimaryKey]),
            ("b", &[Constraint::PrimaryKey]),
            ("u", &[Constraint::Unique]),
        ]);
        assert_eq!(names(&unique_columns(&two_keys)), ["u"]);
    }

    #[test]
    fn one_read_in_four_compares_a_unique_column_with_its_table() {
        let schema = Schema::Tables(vec![table(&[
            ("k", &[Constraint::PrimaryKey]),
            ("n", &[Constraint::Unique]),
            ("x", &[]),
        ])]);
        let only_reads = Profile {
            insert: 0,
            update: 0,
            delete: 0,
            read: 1,
            ..Profile::MIXED
        };
        let mut rng = CommandRng::new(7);
        let mut checks = 0;
        let mut columns = HashSet::new();
        for _ in 0..2000 {
            match random_statement(&mut rng, &schema, &only_reads) {
                Statement::Plain(sql) => assert!(sql.starts_with("SELECT count(*), sum("), "{sql}"),
                Statement::Check(query) => {
                    checks += 1;
                    let Check::UniqueColumn { table, column } = query.check else {
                        panic!("the check is {:?}", query.check);
                    };
                    assert_eq!(table, "t");
                    let scans = [
                        "FROM t NOT INDEXED".to_string(),
                        format!("FROM t ORDER BY {column}"),
                        format!("count({column}), count(DISTINCT {column} COLLATE BINARY) FROM t"),
                    ];
                    for scan in scans {
                        assert!(query.sql.contains(&scan), "{}", query.sql);
                    }
                    columns.insert(column);
                }
            }
        }
        // The number of checks has a standard deviation of 19.
        assert!((400..600).contains(&checks), "{checks}");
        let expected: HashSet<String> = ["k", "n"].map(str::to_string).into();
        assert_eq!(columns, expected);
    }

    #[test]
    fn a_table_with_no_unique_column_gets_no_check() {
        let schema = Schema::Tables(vec![table(&[
            ("a", &[Constraint::PrimaryKey]),
            ("b", &[Constraint::PrimaryKey]),
        ])]);
        let mut rng = CommandRng::new(7);
        for _ in 0..200 {
            let statement = random_statement(&mut rng, &schema, &Profile::MIXED);
            assert!(matches!(statement, Statement::Plain(_)));
        }
    }

    /// Make the table `t` with integer columns.
    fn table(columns: &[(&str, &[Constraint])]) -> Table {
        Table {
            name: "t".to_string(),
            columns: columns
                .iter()
                .map(|(name, constraints)| Column {
                    name: name.to_string(),
                    data_type: DataType::Integer,
                    constraints: constraints.to_vec(),
                })
                .collect(),
            pk_values: Vec::new(),
        }
    }

    fn names<'a>(columns: &[&'a Column]) -> Vec<&'a str> {
        columns.iter().map(|column| column.name.as_str()).collect()
    }
}
