//! Differential identifier fuzzer: runs a seeded script of statements that
//! create, reference, rename and drop objects whose names differ only in
//! case or quoting, once on a real PostgreSQL server and once on embedded
//! tursopg, and fails when only one of them accepts a statement, when the
//! rows a query reads back differ, or on the names the catalog reports. The database of
//! tursopg is closed and opened again in the middle of a script, so names
//! that are stored and loaded again are compared too.
//! The test skips when PG_DSN is not set:
//!
//!   ./postgres/conformance/with-postgres.sh \
//!       cargo test -p turso_pg_server --test identifier_differential -- --nocapture
//!
//! SEED=<n> GEN_CASES=<n> reproduces a run. GEN_CASES is the number of
//! scripts (default 40).

use std::collections::BTreeMap;
use std::sync::Arc;

use turso_pg_client::{BackendEvent, ConnParams, PgConn};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
    code: String,
    rows: Vec<Vec<Option<String>>>,
}

impl Outcome {
    fn agrees_with(&self, other: &Self) -> bool {
        match (self.code == "ok", other.code == "ok") {
            (true, true) => self.rows == other.rows,
            (false, false) => true,
            _ => false,
        }
    }

    fn ok(rows: Vec<Vec<Option<String>>>) -> Self {
        Self {
            code: "ok".to_string(),
            rows,
        }
    }

    fn error(code: String) -> Self {
        Self {
            code,
            rows: Vec::new(),
        }
    }
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    fn below(&mut self, n: usize) -> usize {
        self.next() as usize % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.next() % n == 0
    }
}

const OTHER_BASES: &[&str] = &["s", "S", "sq", "sQ", "Sq", "i x", "ix", "iX", "I\"x", "Ü"];

const BASES: &[&str] = &[
    "a", "A", "ab", "aB", "Ab", "b", "B", "t1", "T1", "a b", "a\"b", "select", "é", "É",
];

/// A name as a script writes it: the base, and how the script quotes it.
#[derive(Clone)]
struct Name {
    base: &'static str,
}

#[derive(Clone, Copy)]
enum Style {
    Quoted,
    Unquoted,
    UnquotedUpper,
}

impl Name {
    fn can_be_unquoted(&self) -> bool {
        self.base != "select"
            && self
                .base
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !self.base.starts_with(|c: char| c.is_ascii_digit())
    }

    fn written(&self, style: Style) -> String {
        match style {
            Style::Unquoted if self.can_be_unquoted() => self.base.to_string(),
            Style::UnquotedUpper if self.can_be_unquoted() => self.base.to_ascii_uppercase(),
            _ => format!("\"{}\"", self.base.replace('"', "\"\"")),
        }
    }

    fn written_at_random(&self, r: &mut Lcg) -> String {
        let style = match r.below(3) {
            0 => Style::Quoted,
            1 => Style::Unquoted,
            _ => Style::UnquotedUpper,
        };
        self.written(style)
    }

    fn literal(&self) -> String {
        format!("'{}'", self.base.replace('\'', "''"))
    }
}

fn random_name(r: &mut Lcg) -> Name {
    Name {
        base: BASES[r.below(BASES.len())],
    }
}

fn random_other_name(r: &mut Lcg) -> Name {
    Name {
        base: OTHER_BASES[r.below(OTHER_BASES.len())],
    }
}

fn random_name_other_than(r: &mut Lcg, old: &Name) -> Name {
    loop {
        let name = random_name(r);
        if !name.base.eq_ignore_ascii_case(old.base) {
            return name;
        }
    }
}

#[derive(Clone)]
struct Table {
    schema: Option<Name>,
    name: Name,
    columns: Vec<Name>,
}

impl Table {
    fn reference(&self, r: &mut Lcg) -> String {
        match &self.schema {
            Some(schema) => format!(
                "{}.{}",
                schema.written_at_random(r),
                self.name.written_at_random(r)
            ),
            None => self.name.written_at_random(r),
        }
    }
}

enum Step {
    Run(String),
    Query(String),
    Restart,
}

const CATALOG_RELATIONS: &str = "SELECT n.nspname::text, c.relname::text, c.relkind::text \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') \
     AND c.relkind IN ('r', 'i', 'S') \
     ORDER BY 1, 2, 3";

const CATALOG_COLUMNS: &str = "SELECT n.nspname::text, c.relname::text, a.attname::text \
     FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE a.attnum > 0 AND NOT a.attisdropped AND c.relkind = 'r' \
     AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') \
     ORDER BY 1, 2, 3";

fn generate_script(r: &mut Lcg) -> Vec<Step> {
    let mut steps = Vec::new();
    let mut schemas: Vec<Name> = Vec::new();
    let mut tables: Vec<Table> = Vec::new();
    let mut indexes: Vec<Name> = Vec::new();
    let mut sequences: Vec<Name> = Vec::new();

    for _ in 0..14 {
        match r.below(14) {
            0 => {
                let schema = random_name(r);
                steps.push(Step::Run(format!(
                    "CREATE SCHEMA {}",
                    schema.written_at_random(r)
                )));
                schemas.push(schema);
            }
            1..=3 => {
                let schema = (!schemas.is_empty() && r.one_in(2))
                    .then(|| schemas[r.below(schemas.len())].clone());
                let name = random_name(r);
                let columns: Vec<Name> = (0..1 + r.below(3)).map(|_| random_name(r)).collect();
                let column_list = columns
                    .iter()
                    .map(|c| format!("{} int", c.written_at_random(r)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let table = Table {
                    schema,
                    name,
                    columns,
                };
                steps.push(Step::Run(format!(
                    "CREATE TABLE {} ({column_list})",
                    table.reference(r)
                )));
                tables.push(table);
            }
            4 | 5 if !tables.is_empty() => {
                let table = tables[r.below(tables.len())].clone();
                let column = &table.columns[r.below(table.columns.len())];
                steps.push(Step::Run(format!(
                    "INSERT INTO {} ({}) VALUES ({})",
                    table.reference(r),
                    column.written_at_random(r),
                    r.below(100)
                )));
            }
            6 if !tables.is_empty() => {
                let table = tables[r.below(tables.len())].clone();
                let column = &table.columns[r.below(table.columns.len())];
                let index = random_other_name(r);
                steps.push(Step::Run(format!(
                    "CREATE INDEX {} ON {} ({})",
                    index.written_at_random(r),
                    table.reference(r),
                    column.written_at_random(r)
                )));
                indexes.push(index);
            }
            7 => {
                let sequence = random_other_name(r);
                steps.push(Step::Run(format!(
                    "CREATE SEQUENCE {}",
                    sequence.written_at_random(r)
                )));
                sequences.push(sequence);
            }
            9 if !tables.is_empty() => {
                let table = tables[r.below(tables.len())].clone();
                let column = &table.columns[r.below(table.columns.len())];
                steps.push(Step::Query(format!(
                    "SELECT x.{}::text FROM {} AS x ORDER BY 1",
                    column.written_at_random(r),
                    table.reference(r)
                )));
            }
            10 if !tables.is_empty() => {
                let at = r.below(tables.len());
                let table = tables[at].clone();
                let new_name = random_name_other_than(r, &table.name);
                steps.push(Step::Run(format!(
                    "ALTER TABLE {} RENAME TO {}",
                    table.reference(r),
                    new_name.written_at_random(r)
                )));
                tables[at].name = new_name;
            }
            11 if !tables.is_empty() => {
                let at = r.below(tables.len());
                let table = tables[at].clone();
                let column_at = r.below(table.columns.len());
                let new_name = random_name_other_than(r, &table.columns[column_at]);
                steps.push(Step::Run(format!(
                    "ALTER TABLE {} RENAME COLUMN {} TO {}",
                    table.reference(r),
                    table.columns[column_at].written_at_random(r),
                    new_name.written_at_random(r)
                )));
                tables[at].columns[column_at] = new_name;
            }
            12 => {
                let drop = match r.below(5) {
                    0 if !tables.is_empty() => {
                        let at = r.below(tables.len());
                        let table = tables.remove(at);
                        format!("DROP TABLE {}", table.reference(r))
                    }
                    1 if !indexes.is_empty() => {
                        let at = r.below(indexes.len());
                        format!("DROP INDEX {}", indexes.remove(at).written_at_random(r))
                    }
                    3 if !sequences.is_empty() => {
                        let at = r.below(sequences.len());
                        format!(
                            "DROP SEQUENCE {}",
                            sequences.remove(at).written_at_random(r)
                        )
                    }
                    4 if !schemas.is_empty() => {
                        let at = r.below(schemas.len());
                        let schema = schemas.remove(at);
                        tables.retain(|t| t.schema.as_ref().is_none_or(|s| s.base != schema.base));
                        format!("DROP SCHEMA {} CASCADE", schema.written_at_random(r))
                    }
                    _ => continue,
                };
                steps.push(Step::Run(drop));
            }
            _ => {
                let probe = random_name(r);
                steps.push(Step::Query(format!(
                    "SELECT count(*)::text FROM pg_class WHERE relname = {}",
                    probe.literal()
                )));
            }
        }
        if r.one_in(5) {
            steps.push(Step::Restart);
        }
        steps.push(Step::Query(CATALOG_RELATIONS.to_string()));
        steps.push(Step::Query(CATALOG_COLUMNS.to_string()));
    }
    steps.push(Step::Restart);
    steps.push(Step::Query(CATALOG_RELATIONS.to_string()));
    steps.push(Step::Query(CATALOG_COLUMNS.to_string()));
    steps
}

struct PgSide {
    conn: PgConn,
}

impl PgSide {
    fn run(&mut self, sql: &str) -> Result<Outcome, String> {
        let events = self.conn.simple_query(sql).map_err(|e| format!("{e:?}"))?;
        let mut rows = Vec::new();
        for event in events {
            match event {
                BackendEvent::ErrorResponse(fields) => {
                    return Ok(Outcome::error(
                        fields.get(&b'C').cloned().unwrap_or_default(),
                    ));
                }
                BackendEvent::DataRow(columns) => rows.push(columns),
                _ => {}
            }
        }
        Ok(Outcome::ok(rows))
    }
}

struct TursoSide {
    path: String,
    db: Option<(Box<dyn std::any::Any>, Arc<turso_pg::Database>)>,
    conn: Option<turso_pg::PgConnection>,
}

impl TursoSide {
    fn open(path: String) -> Self {
        let mut side = Self {
            path,
            db: None,
            conn: None,
        };
        side.reopen();
        side
    }

    fn reopen(&mut self) {
        self.conn = None;
        self.db = None;
        let (io, db) = turso_pg::open_database(
            &self.path,
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        self.conn = Some(turso_pg::PgConnection::connect(&db).unwrap());
        self.db = Some((Box::new(io), db));
    }

    fn run(&mut self, sql: &str, reads_rows: bool) -> Outcome {
        let conn = self.conn.as_ref().unwrap();
        if !reads_rows {
            return match conn.execute(sql) {
                Ok(()) => Outcome::ok(Vec::new()),
                Err(e) => Outcome::error(e.sqlstate.to_string()),
            };
        }
        let mut stmt = match conn.prepare(sql) {
            Ok(stmt) => stmt,
            Err(e) => return Outcome::error(e.sqlstate.to_string()),
        };
        match stmt.run_collect_rows() {
            Ok(rows) => Outcome::ok(
                rows.iter()
                    .map(|row| {
                        row.iter()
                            .map(|value| value.to_text().map(str::to_string))
                            .collect()
                    })
                    .collect(),
            ),
            Err(e) => Outcome::error(e.sqlstate.to_string()),
        }
    }
}

fn pick_seed() -> u64 {
    match std::env::var("SEED") {
        Ok(seed) => seed.parse().expect("SEED must be a number"),
        Err(_) => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64,
    }
}

#[test]
fn identifier_differential_sweep() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN not set; skipping differential identifier sweep");
        return;
    };
    let seed = pick_seed();
    let scripts: usize = match std::env::var("GEN_CASES") {
        Ok(count) => count.parse().expect("GEN_CASES must be a number"),
        Err(_) => 40,
    };
    println!("seed: {seed}");
    println!(
        "rerun: SEED={seed} GEN_CASES={scripts} ./postgres/conformance/with-postgres.sh \
         cargo test -p turso_pg_server --test identifier_differential -- --nocapture"
    );

    let admin_params = ConnParams::parse(&dsn).unwrap();
    let mut admin = PgSide {
        conn: PgConn::connect(&admin_params, &[]).unwrap(),
    };
    let dir = tempfile::tempdir().unwrap();

    let mut agree = 0usize;
    let mut divergences: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    let mut r = Lcg(seed);
    for script_index in 0..scripts {
        let script_seed = r.next();
        let steps = generate_script(&mut Lcg(script_seed));

        let database = format!("identifier_sweep_{script_index}");
        admin
            .run(&format!("DROP DATABASE IF EXISTS {database}"))
            .unwrap();
        let created = admin.run(&format!("CREATE DATABASE {database}")).unwrap();
        assert_eq!(created.code, "ok", "could not create {database}");
        let mut params = admin_params.clone();
        params.database = database;
        let mut pg = PgSide {
            conn: PgConn::connect(&params, &[]).unwrap(),
        };
        let mut turso = TursoSide::open(
            dir.path()
                .join(format!("script{script_index}.db"))
                .to_string_lossy()
                .into_owned(),
        );

        let mut history: Vec<String> = Vec::new();
        for step in &steps {
            let (sql, reads_rows) = match step {
                Step::Restart => {
                    turso.reopen();
                    history.push("-- reopen the tursopg database".to_string());
                    continue;
                }
                Step::Run(sql) => (sql, false),
                Step::Query(sql) => (sql, true),
            };
            let pg_out = pg.run(sql).unwrap();
            let turso_out = turso.run(sql, reads_rows);
            history.push(sql.clone());
            if pg_out.agrees_with(&turso_out) {
                agree += 1;
                continue;
            }
            divergences
                .entry((pg_out.code.clone(), turso_out.code.clone()))
                .or_default()
                .push(format!(
                    "script seed {script_seed}, step: {sql}\n      postgres: {} {:?}\n      tursopg:  {} {:?}\n      script so far:\n        {}",
                    pg_out.code,
                    pg_out.rows,
                    turso_out.code,
                    turso_out.rows,
                    history.join("\n        ")
                ));
            break;
        }
    }

    println!("\n{agree} steps agree");
    if divergences.is_empty() {
        return;
    }
    let mut groups: Vec<_> = divergences.iter().collect();
    groups.sort_by_key(|(_, examples)| std::cmp::Reverse(examples.len()));
    println!("\ndivergences by (postgres, tursopg) code pair:");
    for ((pg_code, turso_code), examples) in &groups {
        println!(
            "\n{} x postgres={pg_code} tursopg={turso_code}",
            examples.len()
        );
        for example in examples.iter().take(3) {
            println!("    {example}");
        }
    }
    panic!(
        "{} script(s) diverged from PostgreSQL; rerun with SEED={seed} GEN_CASES={scripts}. \
         Fix the root cause and pin it with a test in pg-sqltests.",
        divergences.values().map(Vec::len).sum::<usize>()
    );
}
