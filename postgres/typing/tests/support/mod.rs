#[allow(dead_code)]
pub mod generator;
#[allow(dead_code)]
pub mod run;

use std::cell::RefCell;

use turso_pg_client::{BackendEvent, ConnParams, PgConn};
use turso_pg_typing::TypeFunctions;

#[derive(Debug)]
pub struct ServerError {
    pub sqlstate: String,
    pub message: String,
    pub hint: Option<String>,
    pub detail: Option<String>,
}

pub struct LivePg {
    conn: RefCell<PgConn>,
}

impl LivePg {
    pub fn connect_from_env() -> Option<LivePg> {
        let dsn = std::env::var("PG_DSN").ok()?;
        let params = ConnParams::parse(&dsn).expect("PG_DSN is a PostgreSQL URL");
        let conn = PgConn::connect(&params, &[]).expect("the server accepts the connection");
        Some(LivePg {
            conn: RefCell::new(conn),
        })
    }

    pub fn query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, ServerError> {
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
                        hint: fields.get(&b'H').cloned(),
                        detail: fields.get(&b'D').cloned(),
                    });
                }
                _ => {}
            }
        }
        Ok(rows)
    }

    fn scalar(&self, sql: &str) -> Result<Option<String>, ServerError> {
        let rows = self.query(sql)?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next().flatten()))
    }
}

impl TypeFunctions for LivePg {
    fn format_type(&self, type_id: i64, typmod: Option<i32>) -> Option<String> {
        let typmod = typmod.map_or("NULL".to_string(), |typmod| typmod.to_string());
        self.scalar(&format!("SELECT format_type({type_id}, {typmod})"))
            .ok()?
    }
}

#[allow(dead_code)]
/// The oids of the row type of the table `ty` that the fuzzers create, and of the array type
/// over it.
pub fn row_types_of_table(pg: &LivePg) -> (i64, i64) {
    let rows = pg
        .query(
            "SELECT t.oid, t.typarray FROM pg_class c JOIN pg_type t ON t.oid = c.reltype \
             WHERE c.oid = 'ty'::regclass",
        )
        .expect("the table has a row type");
    let oid = |index: usize| {
        rows[0][index]
            .clone()
            .unwrap_or_default()
            .parse()
            .expect("an oid")
    };
    (oid(0), oid(1))
}
