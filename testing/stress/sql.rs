//! The SQL statements of the workload.

use rand::Rng;

use crate::fts;
use crate::protocol::{DataType, Schema, Table};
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
    /// A query that compares the FTS index of a table with a scan of the
    /// table.
    FtsCheck { table: usize, token: &'static str },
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
                Operation::Read => generate_read(rng, table, profile),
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
