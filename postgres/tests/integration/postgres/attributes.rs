//! `pg_attribute`: a stored table with one row for each column of the user
//! relations. A column keeps its number for as long as its table exists.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// What the catalogs say about the columns of the relations of the user.
fn columns(conn: &Connection) -> Vec<String> {
    [
        "SELECT c.relname, a.attnum, a.attname, a.atttypid, a.atttypmod, a.attcollation, \
         a.attndims, a.attnotnull, a.atthasdef, a.attidentity, a.attgenerated, a.attisdropped, \
         a.attacl FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
         WHERE c.oid >= 16384 ORDER BY c.relname, a.attnum",
        "SELECT c.relname, i.indkey FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.oid >= 16384 ORDER BY 1",
        "SELECT conname, conkey, confkey, pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE oid >= 16384 ORDER BY 1",
        "SELECT adnum, pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE oid >= 16384 ORDER BY 1",
        "SELECT ordinal_position, column_name, data_type FROM information_schema.columns \
         WHERE table_name = 't' ORDER BY 1",
    ]
    .iter()
    .flat_map(|sql| {
        conn.query(*sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap()
    })
    .map(|row| {
        row.iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
            .join("|")
    })
    .collect()
}

#[turso_macros::test(mvcc)]
fn columns_are_the_same_after_each_reload_and_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE ROLE bob",
        "CREATE TYPE mood AS ENUM ('sad', 'ok')",
        "CREATE TABLE p (gone int, id int PRIMARY KEY)",
        "ALTER TABLE p DROP COLUMN gone",
        "CREATE TABLE t (gone int, id int GENERATED ALWAYS AS IDENTITY, v varchar(5) NOT NULL, \
         n numeric(6,2) DEFAULT 1.5, m mood, l int[], c text COLLATE \"C\", s serial, \
         g int GENERATED ALWAYS AS (gone2 * 2) STORED, gone2 int, CHECK (n > 0))",
        "CREATE INDEX t_v ON t (v, lower(c), n)",
        "GRANT SELECT (v) ON t TO bob",
        "ALTER TABLE t DROP COLUMN gone",
        "ALTER TABLE t ADD CONSTRAINT t_fk FOREIGN KEY (gone2) REFERENCES p (id)",
        "ALTER TABLE t ADD COLUMN extra int",
        "ALTER TABLE t DROP COLUMN extra",
        "ALTER TABLE t ADD COLUMN extra text DEFAULT 'new'",
        "ALTER TABLE t RENAME COLUMN v TO v2",
        "ALTER TABLE t RENAME TO other",
        "ALTER TABLE other RENAME TO t",
        "ALTER TABLE t ADD CONSTRAINT t_unique UNIQUE (extra, v2)",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let before = columns(&conn);
        // A reload reads the numbers from the stored rows.
        conn.inner()
            .force_reparse_schema_without_publish()
            .unwrap_or_else(|e| panic!("reload after {sql}: {e}"));
        assert_eq!(columns(&conn), before, "{sql}");
    }
    let before = columns(&conn);
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(columns(&conn), before);

    // The reopened database knows which numbers were used.
    conn.execute("ALTER TABLE p ADD COLUMN last int").unwrap();
    assert!(columns(&conn)
        .iter()
        .any(|row| row.starts_with("p|3|last|")));
}
