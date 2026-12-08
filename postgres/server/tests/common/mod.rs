//! What the differential tests share: a seeded generator, a seed, and one connection to PostgreSQL
//! and one to embedded tursopg that give back what a statement answered.

#![allow(dead_code)]

use turso_pg_client::{BackendEvent, ConnParams, PgConn};

pub struct Lcg(pub u64);

impl Lcg {
    pub fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    pub fn one_in(&mut self, n: u64) -> bool {
        self.next() % n == 0
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }

    pub fn ident(&mut self) -> String {
        format!("zz_{}", self.next() % 1_000_000)
    }
}

pub fn pick<'a>(r: &mut Lcg, options: &[&'a str]) -> &'a str {
    options[r.below(options.len())]
}

pub fn pick_owned(r: &mut Lcg, options: &[String]) -> String {
    options[r.below(options.len())].clone()
}

pub fn pick_seed() -> u64 {
    match std::env::var("SEED") {
        Ok(seed) => seed.parse().expect("SEED must be a number"),
        Err(_) => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64,
    }
}

/// What one statement answered: the rows it returned, or the SQLSTATE it failed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Rows(Vec<Vec<Option<String>>>),
    Error { sqlstate: String, message: String },
}

impl Answer {
    pub fn code(&self) -> &str {
        match self {
            Answer::Rows(_) => "ok",
            Answer::Error { sqlstate, .. } => sqlstate,
        }
    }
}

/// A connection to a real PostgreSQL server.
pub struct Postgres {
    conn: PgConn,
}

impl Postgres {
    pub fn connect(params: &ConnParams) -> Self {
        Self {
            conn: PgConn::connect(params, &[]).expect("connect to PostgreSQL"),
        }
    }

    pub fn run(&mut self, sql: &str) -> Answer {
        let events = match self.conn.simple_query(sql) {
            Ok(events) => events,
            Err(error) => {
                return Answer::Error {
                    sqlstate: "connection".to_string(),
                    message: format!("{error:?}"),
                }
            }
        };
        let mut rows = Vec::new();
        for event in events {
            match event {
                BackendEvent::ErrorResponse(fields) => {
                    return Answer::Error {
                        sqlstate: fields.get(&b'C').cloned().unwrap_or_default(),
                        message: fields.get(&b'M').cloned().unwrap_or_default(),
                    }
                }
                BackendEvent::DataRow(row) => rows.push(row),
                _ => {}
            }
        }
        Answer::Rows(rows)
    }
}

/// A connection to embedded tursopg.
pub struct Turso {
    conn: turso_pg::PgConnection,
}

impl Turso {
    pub fn open() -> Self {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .expect("open tursopg");
        Self {
            conn: turso_pg::PgConnection::connect(&db).expect("connect to tursopg"),
        }
    }

    pub fn run(&mut self, sql: &str) -> Answer {
        let mut rows = Vec::new();
        let statements: Vec<_> = self.conn.query_runner(sql.as_bytes()).collect();
        for statement in statements {
            let result = statement.and_then(|statement| match statement {
                Some(mut statement) => statement.run_collect_rows(),
                None => Ok(Vec::new()),
            });
            match result {
                Ok(collected) => {
                    rows = collected
                        .into_iter()
                        .map(|row| {
                            row.into_iter()
                                .map(|value| match value {
                                    turso_core::Value::Null => None,
                                    value => Some(value.to_string()),
                                })
                                .collect()
                        })
                        .collect();
                }
                Err(error) => {
                    return Answer::Error {
                        sqlstate: error.sqlstate.to_string(),
                        message: error.message.clone(),
                    }
                }
            }
        }
        Answer::Rows(rows)
    }
}
