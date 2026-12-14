//! The rows of `pg_attribute`: one for each column of each relation of a
//! database.
//!
//! `pg_attribute` is a catalog of [`crate::catalog_table`]. A statement
//! that creates a table, a view, an index or a sequence inserts the rows of
//! its columns in the stored table next to the class row of the relation.
//! A statement that drops the relation deletes them, and a statement that
//! changes the columns of a table writes the rows of the table again.
//!
//! The schema of the engine stays the source of truth for the columns of a
//! relation. The rows here are a copy of what [`crate::catalog`] computes
//! from that schema, written by the statement that changes it. The name of
//! an attribute of an index is the exception: as in PostgreSQL, it is the
//! name that the column had when the index was made.
//!
//! `pg_attribute` has no `oid` column. Its key is `(attrelid, attnum)`:
//! the oid of the relation and the number of the column. The number of a
//! column is its position in the relation, counted from 1.

use std::collections::HashMap;

use turso_core::schema::{RelationKind, Schema};
use turso_core::{
    CmpInsFlags, CollationSeq, Insn, LimboError, NamespaceId, Numeric, ProgramBuilder, Result,
    Value,
};
use turso_pg_catalog::{CatalogTable, PgAttribute};

use crate::catalog::Attribute;
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::classes::{ClassCatalog, FIRST_NORMAL_OBJECT_ID};

const ATTRELID_COLUMN: usize = 0;
const ATTNAME_COLUMN: usize = 1;
const ATTTYPID_COLUMN: usize = 2;
const ATTLEN_COLUMN: usize = 3;
const ATTNUM_COLUMN: usize = 4;
const ATTTYPMOD_COLUMN: usize = 5;
const ATTNDIMS_COLUMN: usize = 6;
const ATTBYVAL_COLUMN: usize = 7;
const ATTALIGN_COLUMN: usize = 8;
const ATTSTORAGE_COLUMN: usize = 9;
const ATTCOMPRESSION_COLUMN: usize = 10;
const ATTNOTNULL_COLUMN: usize = 11;
const ATTHASDEF_COLUMN: usize = 12;
const ATTHASMISSING_COLUMN: usize = 13;
const ATTIDENTITY_COLUMN: usize = 14;
const ATTGENERATED_COLUMN: usize = 15;
const ATTISDROPPED_COLUMN: usize = 16;
const ATTISLOCAL_COLUMN: usize = 17;
const ATTINHCOUNT_COLUMN: usize = 18;
const ATTCOLLATION_COLUMN: usize = 19;

/// The query that reads the relation and the name of each row of the stored
/// table of `pg_attribute`, in the order of the columns of each relation.
/// None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgAttribute::NAME)
        .then(|| {
            format!(
                "SELECT attrelid, attname FROM {} ORDER BY attrelid, attnum",
                PgAttribute::NAME
            )
        })
}

/// Checks that the stored rows `rows`, which [`schema_state_query`] read,
/// name the columns of each table of `classes` as `schema` has them, in the
/// same order. The schema and the rows are two copies of the columns of a
/// table, and a statement that changes one changes the other. So a
/// difference is corruption.
pub(crate) fn check_table_columns(
    schema: &Schema,
    classes: &ClassCatalog,
    rows: &[Vec<Value>],
) -> Result<()> {
    let mut stored: HashMap<i64, Vec<&str>> = HashMap::new();
    for row in rows {
        match row.as_slice() {
            [Value::Numeric(Numeric::Integer(relid)), Value::Text(name)] => {
                stored.entry(*relid).or_default().push(name.as_str());
            }
            _ => {
                return Err(LimboError::Corrupt(format!(
                    "{} has an invalid row: {row:?}",
                    PgAttribute::NAME
                )))
            }
        }
    }
    for class in classes.classes() {
        if class.oid < FIRST_NORMAL_OBJECT_ID || class.relkind != RelationKind::Table {
            continue;
        }
        let Some(table) = class
            .engine_name
            .as_deref()
            .and_then(|name| schema.get_btree_table(class.relnamespace, name))
        else {
            continue;
        };
        let columns: Vec<&str> = table
            .columns()
            .iter()
            .map(|column| column.name.as_deref().unwrap_or_default())
            .collect();
        let stored = stored.get(&class.oid).map_or(&[][..], Vec::as_slice);
        if stored != columns {
            return Err(LimboError::Corrupt(format!(
                "{} has the columns {stored:?} for the table \"{}\", which has the columns \
                 {columns:?}",
                PgAttribute::NAME,
                class.relname
            )));
        }
    }
    Ok(())
}

/// Emits the insert of the rows of `attributes`, the columns of a relation
/// in order. `relid_reg` holds the oid of the relation. A database without
/// the stored table gets no rows.
pub(crate) fn emit_new_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relid_reg: usize,
    attributes: &[Attribute],
) -> Result<()> {
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgAttribute>())? else {
        return Ok(());
    };
    emit_inserts(program, &writer, relid_reg, attributes);
    Ok(())
}

/// Emits the deletion of the rows of the relation with the oid `relid`.
pub(crate) fn emit_delete_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relid: i64,
) -> Result<()> {
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgAttribute>())? else {
        return Ok(());
    };
    let relid_reg = program.alloc_register();
    program.emit_int(relid, relid_reg);
    emit_deletes(program, &writer, relid_reg);
    Ok(())
}

/// Emits the change of the rows of the relation with the oid `relid` to
/// the rows of `attributes`, the columns that the relation has after the
/// statement.
pub(crate) fn emit_replace_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relid: i64,
    attributes: &[Attribute],
) -> Result<()> {
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgAttribute>())? else {
        return Ok(());
    };
    let relid_reg = program.alloc_register();
    program.emit_int(relid, relid_reg);
    emit_deletes(program, &writer, relid_reg);
    emit_inserts(program, &writer, relid_reg, attributes);
    Ok(())
}

fn emit_deletes(program: &mut ProgramBuilder, writer: &CatalogWriter, relid_reg: usize) {
    writer.for_each_row(program, |program, row, next| {
        program.emit_insn(Insn::Ne {
            lhs: row.column(ATTRELID_COLUMN),
            rhs: relid_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        writer.delete(program, row);
    });
}

fn emit_inserts(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    relid_reg: usize,
    attributes: &[Attribute],
) {
    for (position, attribute) in attributes.iter().enumerate() {
        let row = writer.alloc_row(program);
        program.emit_insn(Insn::NewRowid {
            cursor: writer.table_cursor(),
            rowid_reg: row.rowid,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: relid_reg,
            dst_reg: row.column(ATTRELID_COLUMN),
            extra_amount: 0,
        });
        program.emit_insn(Insn::String8 {
            value: attribute.name.clone(),
            dest: row.column(ATTNAME_COLUMN),
        });
        // FIXME(pg-catalog): attlen, attbyval, attalign and attcollation
        // are those of the type of the column in pg_type. The frontend does
        // not give the columns of a relation the types of pg_type yet, so
        // each row holds the same values here.
        let integers = [
            (ATTTYPID_COLUMN, attribute.type_oid),
            (ATTLEN_COLUMN, -1),
            (ATTNUM_COLUMN, position as i64 + 1),
            (ATTTYPMOD_COLUMN, attribute.typmod),
            (ATTNDIMS_COLUMN, attribute.dimensions),
            (ATTBYVAL_COLUMN, 1),
            (ATTALIGN_COLUMN, char_value("i")),
            (ATTSTORAGE_COLUMN, char_value(attribute.storage)),
            (ATTCOMPRESSION_COLUMN, char_value("")),
            (ATTNOTNULL_COLUMN, i64::from(attribute.not_null)),
            (ATTHASDEF_COLUMN, i64::from(attribute.has_default)),
            (ATTHASMISSING_COLUMN, 0),
            (ATTIDENTITY_COLUMN, char_value(attribute.identity_letter())),
            (
                ATTGENERATED_COLUMN,
                char_value(if attribute.stored_generated { "s" } else { "" }),
            ),
            (ATTISDROPPED_COLUMN, 0),
            (ATTISLOCAL_COLUMN, 1),
            (ATTINHCOUNT_COLUMN, 0),
            (ATTCOLLATION_COLUMN, 0),
        ];
        for (column, value) in integers {
            program.emit_int(value, row.column(column));
        }
        // attstattarget, attacl, attoptions, attfdwoptions and attmissingval
        // stay NULL, as PostgreSQL has them for a new column.
        writer.insert(program, &row);
    }
}

/// The stored value of the `"char"` whose text is `letter`: the byte of
/// the letter, and 0 for the empty text.
fn char_value(letter: &str) -> i64 {
    match letter.as_bytes() {
        [] => 0,
        [byte] => i64::from(*byte),
        _ => unreachable!("a \"char\" is one byte"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Connection, OpenFlags, TypingMode};
    use turso_core::Value;

    fn connect() -> Connection {
        let (_io, db) = crate::open_database_with_typing(
            ":memory:",
            None,
            OpenFlags::default(),
            crate::tursopg_database_opts(),
            TypingMode::Fallback,
        )
        .unwrap();
        Connection::connect(&db).unwrap()
    }

    /// The stored rows as `(attrelid, attnum, the values that an
    /// [`Attribute`] has)`, in the order of the key.
    fn stored(conn: &Connection) -> Vec<(i64, i64, Attribute)> {
        let rows = conn
            .inner()
            .prepare_engine_schema_statement(
                "SELECT attrelid, attnum, attname, atttypid, atttypmod, attndims, attstorage, \
                 attnotnull, atthasdef, attidentity, attgenerated FROM pg_attribute \
                 ORDER BY attrelid, attnum",
            )
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let integer = |value: &Value| value.as_int().unwrap();
        let letter = |value: &Value| match integer(value) {
            0 => "",
            112 => "p",
            109 => "m",
            120 => "x",
            101 => "e",
            other => panic!("unexpected \"char\" {other}"),
        };
        rows.iter()
            .map(|row| {
                let attribute = Attribute {
                    name: row[2].to_text().unwrap().to_string(),
                    type_oid: integer(&row[3]),
                    typmod: integer(&row[4]),
                    dimensions: integer(&row[5]),
                    storage: letter(&row[6]),
                    not_null: integer(&row[7]) != 0,
                    has_default: integer(&row[8]) != 0,
                    identity: match integer(&row[9]) {
                        0 => None,
                        97 => Some(turso_core::ast::IdentityKind::Always),
                        100 => Some(turso_core::ast::IdentityKind::ByDefault),
                        other => panic!("unexpected attidentity {other}"),
                    },
                    stored_generated: integer(&row[10]) != 0,
                };
                (integer(&row[0]), integer(&row[1]), attribute)
            })
            .collect()
    }

    /// The rows that the schema of `conn` gives, in the order of the key.
    fn computed(conn: &Connection) -> Vec<(i64, i64, Attribute)> {
        let mut relations = crate::catalog::user_relation_attributes(conn.inner());
        relations.sort_by_key(|(oid, _)| *oid);
        relations
            .into_iter()
            .flat_map(|(oid, attributes)| {
                attributes
                    .into_iter()
                    .enumerate()
                    .map(move |(position, attribute)| (oid, position as i64 + 1, attribute))
            })
            .collect()
    }

    /// Runs each statement and checks after it that the stored rows are the
    /// rows that the schema gives.
    fn assert_stored_rows_follow(statements: &[&str]) {
        let conn = connect();
        for statement in statements {
            conn.execute(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
            assert_eq!(stored(&conn), computed(&conn), "after {statement}");
        }
        assert!(!stored(&conn).is_empty());
    }

    #[test]
    fn create_and_drop_write_the_rows_of_each_kind_of_relation() {
        assert_stored_rows_follow(&[
            "CREATE TABLE t (id int4 PRIMARY KEY, name varchar(10) NOT NULL, tags text[], \
             price numeric(8, 2) DEFAULT 1, u int4 UNIQUE)",
            "CREATE TABLE k (a int4, b text, PRIMARY KEY (a, b), UNIQUE (b, a))",
            "CREATE TABLE s (id serial, g int4 GENERATED ALWAYS AS IDENTITY, \
             d int8 GENERATED BY DEFAULT AS IDENTITY)",
            "CREATE INDEX t_name ON t (name)",
            "CREATE UNIQUE INDEX t_lower ON t (lower(name), id DESC)",
            "CREATE SEQUENCE q",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE e (m mood, ms mood[])",
            "CREATE SCHEMA other",
            "CREATE TABLE other.t (a int4 PRIMARY KEY)",
            "CREATE TABLE c AS SELECT id, name FROM t",
            "DROP INDEX t_name",
            "DROP SEQUENCE q",
            "DROP TABLE k",
            "DROP TABLE s",
            "DROP TABLE other.t",
        ]);
    }

    #[test]
    fn alter_table_writes_the_rows_of_the_table_and_its_indexes() {
        assert_stored_rows_follow(&[
            "CREATE TABLE t (id int4 PRIMARY KEY, a text, b int4, c int4)",
            "CREATE INDEX t_a ON t (a)",
            "CREATE INDEX t_b_c ON t (b, c)",
            "CREATE INDEX t_expr ON t ((b + 1), a)",
            "ALTER TABLE t ADD COLUMN d varchar(5) DEFAULT 'x'",
            "DROP INDEX t_b_c",
            "ALTER TABLE t DROP COLUMN c",
            "ALTER TABLE t ADD CONSTRAINT t_d_key UNIQUE (d)",
            "ALTER TABLE t RENAME TO t2",
            "ALTER TABLE t2 ADD COLUMN z int4",
            "ALTER TABLE t2 DROP COLUMN z",
        ]);
    }

    /// PostgreSQL keeps the name of an index attribute when the column of
    /// the table gets a new name.
    #[test]
    fn a_renamed_column_keeps_the_names_of_the_index_attributes() {
        let conn = connect();
        for statement in [
            "CREATE TABLE t (id int4 PRIMARY KEY, a text)",
            "CREATE INDEX t_a ON t (a, id)",
            "ALTER TABLE t RENAME COLUMN a TO a2",
            "ALTER TABLE t RENAME COLUMN id TO key",
        ] {
            conn.execute(statement).unwrap();
        }
        let names: Vec<String> = stored(&conn)
            .into_iter()
            .map(|(_, number, attribute)| format!("{number} {}", attribute.name))
            .collect();
        // The table, the index of its primary key, and t_a.
        assert_eq!(names, ["1 key", "2 a2", "1 id", "1 a", "2 id"]);
    }

    #[test]
    fn a_rolled_back_statement_leaves_no_rows() {
        let conn = connect();
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE TABLE t (a int4)").unwrap();
        conn.execute("ROLLBACK").unwrap();
        assert!(stored(&conn).is_empty());
        assert!(computed(&conn).is_empty());
    }

    #[test]
    fn a_char_is_stored_as_its_byte() {
        assert_eq!(char_value("i"), 105);
        assert_eq!(char_value(""), 0);
    }
}
