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
        1247,
        "SELECT oid, 'type ' || typname FROM pg_type",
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

const OBJECT_DEPENDENCIES: [&str; 36] = [
    "child -> schema public (n)",
    "child_amount_check -> child.amount (a)",
    "child_amount_check -> child.amount (n)",
    "child_amount_max -> child.amount (a)",
    "child_amount_max -> child.amount (n)",
    "child_code -> child.amount (a)",
    "child_code -> child.parent_id (a)",
    "child_code -> child_code (i)",
    "child_id_not_null -> child.id (a)",
    "child_id_seq -> child.id (a)",
    "child_id_seq -> schema public (n)",
    "child_note -> child (a)",
    "child_note -> child.amount (a)",
    "child_note -> child.note (a)",
    "child_parent_id_fkey -> child.parent_id (a)",
    "child_parent_id_fkey -> parent.id (n)",
    "child_parent_id_fkey -> parent_pkey (n)",
    "child_ticket_check -> child.ticket (a)",
    "child_ticket_check -> child.ticket (n)",
    "counter -> schema public (n)",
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
    "type _child -> type child (i)",
    "type _parent -> type parent (i)",
    "type child -> child (i)",
    "type parent -> parent (i)",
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
    // the dropped one keep their numbers, and each row still names the same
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
    let parent_only = dependencies_without(|row| {
        !["parent", "type parent ", "type _parent ", "counter "]
            .iter()
            .any(|object| row.starts_with(object))
    });
    assert_eq!(dependencies(&pg), parent_only);
    assert_eq!(stored_rows(&db), parent_only.len() as i64);

    pg.execute("DROP TABLE parent").unwrap();
    pg.execute("DROP SEQUENCE counter").unwrap();
    assert_eq!(dependencies(&pg), Vec::<String>::new());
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

/// The DETAIL of the error of `sql`, which PostgreSQL 18.7 gives too.
fn refusal(pg: &PgConnection, sql: &str) -> String {
    let error = pg.execute(sql).unwrap_err();
    assert_eq!(error.sqlstate, "2BP01", "{sql}");
    error
        .detail
        .clone()
        .expect("the error names the dependents")
}

#[turso_macros::test(mvcc)]
fn a_refused_drop_names_the_column_after_another_column_is_dropped(db: TempDatabase) {
    let pg = db.connect_postgres();
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad')",
        "CREATE SEQUENCE s",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        // The type is used by a column in the middle and by a last column.
        "CREATE TABLE middle (a int, m mood, c int)",
        "CREATE TABLE last (a int, b int, m mood)",
        "CREATE TABLE d (a int, b int DEFAULT f(), c int DEFAULT nextval('s'))",
        "ALTER TABLE middle DROP COLUMN a",
        "ALTER TABLE last DROP COLUMN a",
        "ALTER TABLE d DROP COLUMN a",
    ] {
        pg.execute(sql).unwrap();
    }

    assert_eq!(
        refusal(&pg, "DROP TYPE mood"),
        "column m of table middle depends on type mood\n\
         column m of table last depends on type mood"
    );
    assert_eq!(
        refusal(&pg, "DROP FUNCTION f()"),
        "default value for column b of table d depends on function f()"
    );
    assert_eq!(
        refusal(&pg, "DROP SEQUENCE s"),
        "default value for column c of table d depends on sequence s"
    );
}

#[turso_macros::test(mvcc)]
fn a_refused_drop_of_a_column_names_each_object_that_uses_it(db: TempDatabase) {
    let pg = db.connect_postgres();
    for sql in [
        "CREATE TABLE p (a int, b int)",
        "CREATE POLICY first ON p USING (a = 1)",
        "CREATE POLICY second ON p USING ((SELECT a) = 2)",
        // The CHECK constraint, the primary key and the index have their own refusals,
        // which must not hide the generated columns.
        "CREATE TABLE g (a int PRIMARY KEY, b int, x int GENERATED ALWAYS AS (a + 1) STORED, \
         y int GENERATED ALWAYS AS (a * 2) STORED, CHECK (a < b))",
    ] {
        pg.execute(sql).unwrap();
    }

    assert_eq!(
        refusal(&pg, "ALTER TABLE p DROP COLUMN a"),
        "policy first on table p depends on column a of table p\n\
         policy second on table p depends on column a of table p"
    );
    assert_eq!(
        refusal(&pg, "ALTER TABLE g DROP COLUMN a"),
        "column x of table g depends on column a of table g\n\
         column y of table g depends on column a of table g"
    );
}

#[turso_macros::test(mvcc)]
fn a_refused_drop_of_a_column_names_a_foreign_key_with_the_other_objects(db: TempDatabase) {
    let pg = db.connect_postgres();
    for sql in [
        "CREATE TABLE m (a int PRIMARY KEY, b int, g int GENERATED ALWAYS AS (a * 2) STORED)",
        "CREATE TABLE mc (x int REFERENCES m (a))",
        // PostgreSQL drops a foreign key of the table on itself with the column, so the
        // key must not hide the policy.
        "CREATE TABLE s (a int UNIQUE REFERENCES s (a), b int)",
        "CREATE POLICY q ON s USING (a = 1)",
    ] {
        pg.execute(sql).unwrap();
    }

    assert_eq!(
        refusal(&pg, "ALTER TABLE m DROP COLUMN a"),
        "column g of table m depends on column a of table m\n\
         constraint mc_x_fkey on table mc depends on column a of table m"
    );
    assert_eq!(
        refusal(&pg, "ALTER TABLE s DROP COLUMN a"),
        "policy q on table s depends on column a of table s"
    );
}

#[turso_macros::test(mvcc)]
fn a_refused_drop_of_a_column_names_an_object_that_uses_it_after_a_constant(db: TempDatabase) {
    let pg = db.connect_postgres();
    for sql in [
        // PostgreSQL's planner removes the comparison, but pg_depend has its column.
        "CREATE TABLE t (b int PRIMARY KEY, c int, \
         g bool GENERATED ALWAYS AS (false AND b = 1) STORED)",
        "CREATE TABLE p (b int, c int)",
        "CREATE POLICY q ON p USING (true OR (false AND b = 1))",
    ] {
        pg.execute(sql).unwrap();
    }

    assert_eq!(
        refusal(&pg, "ALTER TABLE t DROP COLUMN b"),
        "column g of table t depends on column b of table t"
    );
    assert_eq!(
        refusal(&pg, "ALTER TABLE p DROP COLUMN b"),
        "policy q on table p depends on column b of table p"
    );
}

#[turso_macros::test(mvcc)]
fn a_database_with_a_row_of_an_extension_member_opens(db: TempDatabase) {
    db.connect_limbo()
        .prepare_engine_schema_statement(
            "INSERT INTO pg_depend VALUES (1255, 16999, 0, 3079, 13643, 0, 'e')",
        )
        .unwrap()
        .run_ignore_rows()
        .unwrap();

    let db = db.reopen();
    let pg = db.connect_postgres();
    assert_eq!(
        rows(
            &pg,
            "SELECT deptype::text FROM pg_depend WHERE objid = 16999"
        ),
        [[Value::build_text("e")]]
    );
}
