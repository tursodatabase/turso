//! A connection to the PostgreSQL server that PG_DSN names.

use std::cell::RefCell;

use turso_pg_client::{BackendEvent, ConnParams, PgConn};

#[derive(Debug)]
pub(super) struct ServerError {
    pub(super) sqlstate: String,
    pub(super) message: String,
}

pub(super) struct LivePg {
    conn: RefCell<PgConn>,
}

impl LivePg {
    pub(super) fn connect_from_env() -> Option<LivePg> {
        let dsn = std::env::var("PG_DSN").ok()?;
        let params = ConnParams::parse(&dsn).expect("PG_DSN is a PostgreSQL URL");
        let conn = PgConn::connect(&params, &[]).expect("the server accepts the connection");
        Some(LivePg {
            conn: RefCell::new(conn),
        })
    }

    pub(super) fn query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, ServerError> {
        let events = self
            .conn
            .borrow_mut()
            .simple_query(sql)
            .expect("the connection works");
        let mut rows = Vec::new();
        for event in events {
            match event {
                BackendEvent::DataRow(row) => rows.push(row),
                BackendEvent::ErrorResponse(fields) => {
                    let field = |code: u8| fields.get(&code).cloned().unwrap_or_default();
                    return Err(ServerError {
                        sqlstate: field(b'C'),
                        message: field(b'M'),
                    });
                }
                _ => {}
            }
        }
        Ok(rows)
    }

    /// Return SELECT output OIDs and the inferred parameter OIDs, or the server error.
    pub(super) fn describe(&self, sql: &str) -> Result<(Vec<u32>, Vec<u32>), ServerError> {
        self.query("SAVEPOINT probe").unwrap();
        let result = self.query(&format!("PREPARE type_columns AS {sql}"));
        self.query("ROLLBACK TO probe; RELEASE probe").unwrap();
        if let Err(err) = result {
            assert_eq!(err.sqlstate.len(), 5);
            assert!(!matches!(&err.sqlstate[..2], "08" | "53" | "57"), "{err:?}");
            return Err(err);
        }
        let rows = self
            .query(
                "SELECT ARRAY(SELECT t::oid FROM unnest(result_types) t)::text,
                               ARRAY(SELECT t::oid FROM unnest(parameter_types) t)::text
                        FROM pg_prepared_statements WHERE name='type_columns'",
            )
            .unwrap();
        self.query("DEALLOCATE type_columns").unwrap();
        assert_eq!(rows.len(), 1);
        let ids = |i: usize| {
            rows[0][i]
                .as_ref()
                .unwrap()
                .trim_matches(['{', '}'])
                .split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.parse().unwrap())
                .collect()
        };
        Ok((ids(0), ids(1)))
    }
}
