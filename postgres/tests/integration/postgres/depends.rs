//! The stored rows of `pg_depend`: each statement that makes an object
//! writes the rows of its dependencies, and each statement that drops one
//! deletes them.

use std::collections::HashMap;

use crate::common::TempDatabase;
use turso_core::{Numeric, Value};
use turso_pg::PgConnection;

fn rows(pg: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    pg.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn integer(value: &Value) -> i64 {
    match value {
        Value::Numeric(Numeric::Integer(integer)) => *integer,
        other => panic!("an integer, got {other:?}"),
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::Text(text) => text.as_str().to_string(),
        other => panic!("text, got {other:?}"),
    }
}

/// The names of the objects of the catalog `catalog` by their oids, read
/// with `sql`, a query that gives the oid and the name of each one.
fn names(pg: &PgConnection, catalog: i64, sql: &str) -> HashMap<(i64, i64), String> {
    rows(pg, sql)
        .iter()
        .map(|row| ((catalog, integer(&row[0])), text(&row[1])))
        .collect()
}

/// The rows of `pg_depend` of the objects that statements made, each as
/// `object -> referenced object (deptype)`, in order. An object has the
/// name that its catalog gives it, and a column of a table is
/// `table.column`. A row that names an object that no catalog has is shown
/// with the oid of the catalog and of the object.
fn dependencies(pg: &PgConnection) -> Vec<String> {
    let mut objects = names(pg, 1259, "SELECT oid, relname FROM pg_class");
    objects.extend(names(pg, 2606, "SELECT oid, conname FROM pg_constraint"));
    objects.extend(names(
        pg,
        2604,
        "SELECT d.oid, 'default of ' || c.relname || '.' || a.attname FROM pg_attrdef d \
         JOIN pg_class c ON c.oid = d.adrelid \
         JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum",
    ));
    objects.extend(names(
        pg,
        2618,
        "SELECT r.oid, 'rule of ' || c.relname FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class",
    ));
    objects.extend(names(
        pg,
        2615,
        "SELECT oid, 'schema ' || nspname FROM pg_namespace",
    ));
    let columns: HashMap<(i64, i64), String> = rows(
        pg,
        "SELECT attrelid, attnum, attname FROM pg_attribute WHERE attrelid >= 16384",
    )
    .iter()
    .map(|row| ((integer(&row[0]), integer(&row[1])), text(&row[2])))
    .collect();
    let name = |catalog: i64, oid: i64, column: i64| {
        let object = objects
            .get(&(catalog, oid))
            .cloned()
            .unwrap_or_else(|| format!("missing {catalog}/{oid}"));
        match column {
            0 => object,
            column => match columns.get(&(oid, column)) {
                Some(column) => format!("{object}.{column}"),
                None => format!("{object}.missing {column}"),
            },
        }
    };
    let mut dependencies: Vec<String> = rows(
        pg,
        "SELECT classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype::text \
         FROM pg_depend WHERE objid >= 16384",
    )
    .iter()
    .map(|row| {
        let number = |position: usize| integer(&row[position]);
        format!(
            "{} -> {} ({})",
            name(number(0), number(1), number(2)),
            name(number(3), number(4), number(5)),
            text(&row[6])
        )
    })
    .collect();
    dependencies.sort();
    dependencies
}

/// The number of rows of the stored table of `pg_depend`.
fn stored_rows(db: &TempDatabase) -> i64 {
    let rows = db
        .connect_limbo()
        .prepare_engine_schema_statement("SELECT count(*) FROM pg_depend")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    integer(&rows[0][0])
}

fn create_objects(pg: &PgConnection) {
    for statement in [
        "CREATE TABLE parent (id int PRIMARY KEY, code text UNIQUE)",
        "CREATE SEQUENCE counter",
        "CREATE TABLE child (
            id serial,
            parent_id int REFERENCES parent (id),
            amount int DEFAULT 7 CHECK (amount > 0),
            ticket bigint DEFAULT nextval('counter') CHECK (ticket > 0),
            note text,
            CONSTRAINT child_code UNIQUE (parent_id, amount))",
        "CREATE INDEX child_note ON child (note, (amount + 1))",
        "ALTER TABLE child ADD CONSTRAINT child_amount_max CHECK (amount < 100)",
        "ALTER TABLE child ADD COLUMN extra int DEFAULT 1",
    ] {
        pg.execute(statement).unwrap();
    }
}

const OBJECT_DEPENDENCIES: [&str; 26] = [
    "child -> schema public (n)",
    "child_amount_check -> child.amount (a)",
    "child_amount_max -> child.amount (a)",
    "child_code -> child.amount (a)",
    "child_code -> child.parent_id (a)",
    "child_code -> child_code (i)",
    "child_id_not_null -> child.id (a)",
    "child_id_seq -> child.id (a)",
    "child_note -> child (a)",
    "child_note -> child.note (a)",
    "child_parent_id_fkey -> child.parent_id (a)",
    "child_parent_id_fkey -> parent.id (n)",
    "child_parent_id_fkey -> parent_pkey (n)",
    "child_ticket_check -> child.ticket (a)",
    "default of child.amount -> child.amount (a)",
    "default of child.extra -> child.extra (a)",
    "default of child.id -> child.id (a)",
    "default of child.id -> child_id_seq (n)",
    "default of child.ticket -> child.ticket (a)",
    "default of child.ticket -> counter (n)",
    "parent -> schema public (n)",
    "parent_code_key -> parent.code (a)",
    "parent_code_key -> parent_code_key (i)",
    "parent_id_not_null -> parent.id (a)",
    "parent_pkey -> parent.id (a)",
    "parent_pkey -> parent_pkey (i)",
];

#[turso_macros::test(mvcc)]
fn each_object_has_the_rows_of_its_dependencies(db: TempDatabase) {
    let pg = db.connect_postgres();
    create_objects(&pg);
    assert_eq!(dependencies(&pg), OBJECT_DEPENDENCIES);

    drop(pg);
    let db = db.reopen();
    let pg = db.connect_postgres();
    assert_eq!(dependencies(&pg), OBJECT_DEPENDENCIES);
}

/// The rows of `OBJECT_DEPENDENCIES` without those that `gone` matches.
fn dependencies_without(gone: impl Fn(&str) -> bool) -> Vec<&'static str> {
    OBJECT_DEPENDENCIES
        .into_iter()
        .filter(|row| !gone(row))
        .collect()
}

#[turso_macros::test(mvcc)]
fn a_dropped_column_takes_the_rows_that_name_it(db: TempDatabase) {
    let pg = db.connect_postgres();
    create_objects(&pg);

    // The engine refuses to drop a column of an index. The columns after
    // the dropped one get new numbers, and each row still names the same
    // column.
    pg.execute("DROP INDEX child_note").unwrap();
    pg.execute("ALTER TABLE child DROP COLUMN note").unwrap();
    let without_note = dependencies_without(|row| row.starts_with("child_note "));
    assert_eq!(dependencies(&pg), without_note);

    // The sequence, the default and the CHECK of a column go with it.
    pg.execute("ALTER TABLE child DROP COLUMN id").unwrap();
    pg.execute("ALTER TABLE child DROP COLUMN ticket").unwrap();
    let without_columns = dependencies_without(|row| {
        [
            "child_note ",
            "child_id_not_null ",
            "child_id_seq ",
            "default of child.id ",
            "child_ticket_check ",
        ]
        .iter()
        .any(|object| row.starts_with(object))
            || row.starts_with("default of child.ticket ")
    });
    assert_eq!(dependencies(&pg), without_columns);

    drop(pg);
    let db = db.reopen();
    assert_eq!(dependencies(&db.connect_postgres()), without_columns);
}

#[turso_macros::test(mvcc)]
fn a_dropped_object_takes_its_rows(db: TempDatabase) {
    let pg = db.connect_postgres();
    create_objects(&pg);

    pg.execute("DROP INDEX child_note").unwrap();
    let without_index = dependencies_without(|row| row.starts_with("child_note "));
    assert_eq!(dependencies(&pg), without_index);

    pg.execute("DROP TABLE child").unwrap();
    let parent_only = dependencies_without(|row| !row.starts_with("parent"));
    assert_eq!(dependencies(&pg), parent_only);
    assert_eq!(stored_rows(&db), parent_only.len() as i64);

    pg.execute("DROP TABLE parent").unwrap();
    pg.execute("DROP SEQUENCE counter").unwrap();
    assert!(dependencies(&pg).is_empty());
    assert_eq!(stored_rows(&db), 0);
}

#[turso_macros::test(mvcc)]
fn a_rollback_takes_the_rows_of_its_statements(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("BEGIN").unwrap();
    create_objects(&pg);
    assert_eq!(dependencies(&pg), OBJECT_DEPENDENCIES);
    pg.execute("ROLLBACK").unwrap();
    assert!(dependencies(&pg).is_empty());
    assert_eq!(stored_rows(&db), 0);

    create_objects(&pg);
    pg.execute("BEGIN").unwrap();
    pg.execute("ALTER TABLE child DROP COLUMN ticket").unwrap();
    pg.execute("DROP TABLE child").unwrap();
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(dependencies(&pg), OBJECT_DEPENDENCIES);
}

/// The PostgreSQL frontend has no CREATE VIEW yet. A statement of the
/// engine makes the view, as a test of the schemas does.
#[turso_macros::test]
fn the_rule_of_a_view_has_the_rows_of_the_relations_that_the_view_reads(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE a (x int)").unwrap();
    pg.execute("CREATE TABLE b (y int)").unwrap();
    let engine = db.connect_limbo();
    engine
        .execute("CREATE VIEW public.v AS SELECT a.x, b.y FROM public.a, public.b")
        .unwrap();
    let of_rule = |pg: &PgConnection| -> Vec<String> {
        dependencies(pg)
            .into_iter()
            .filter(|row| row.starts_with("rule of "))
            .collect()
    };
    assert_eq!(
        of_rule(&pg),
        [
            "rule of v -> a (n)",
            "rule of v -> b (n)",
            "rule of v -> v (i)"
        ]
    );

    engine.execute("DROP VIEW public.v").unwrap();
    assert!(of_rule(&pg).is_empty());
    // Each table has the row of its schema.
    assert_eq!(stored_rows(&db), 2);
}
