//! The SQL of a catalog as a SQLite table: its `CREATE TABLE` statement and
//! its `CREATE INDEX` statements.
//!
//! The crate documentation gives the column type of each bki type.

use crate::bki::Catalog;
use crate::column::{ColumnKind, Field};

/// The SQL that stores a catalog in a SQLite table.
pub(crate) struct TableSql {
    /// The `CREATE TABLE` statement.
    pub(crate) create_sql: String,
    /// One `CREATE INDEX` statement for each index of the catalog, in the
    /// order of the file. The unique index on `oid` has no statement: it
    /// is the PRIMARY KEY of the table.
    pub(crate) index_sql: Vec<String>,
}

impl TableSql {
    /// The SQL of `catalog`, whose columns are `fields`. `oid_is_key` says
    /// that a unique index is on `oid` alone: `oid` is then the PRIMARY KEY
    /// of the table. Its type can be the rowid of a table, so the oid of a
    /// row is its rowid.
    pub(crate) fn of_catalog(
        catalog: &Catalog,
        fields: &[Field],
        oid_is_key: bool,
    ) -> Result<Self, String> {
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let column_type = column_type(field.kind);
            columns.push(if oid_is_key && field.name == "oid" {
                format!("{} {column_type} PRIMARY KEY", field.name)
            } else if field.nullable {
                format!("{} {column_type}", field.name)
            } else {
                format!("{} {column_type} NOT NULL", field.name)
            });
        }
        // The table is STRICT, so that each column holds only the values
        // of its type.
        let create_sql = format!(
            "CREATE TABLE {}({}) STRICT",
            catalog.name,
            columns.join(", ")
        );

        let mut index_sql = Vec::with_capacity(catalog.indexes.len());
        for index in &catalog.indexes {
            // The PRIMARY KEY is the index on `oid`.
            if oid_is_key && index.unique && index.columns == ["oid"] {
                continue;
            }
            for column in &index.columns {
                if !fields.iter().any(|field| field.name == column) {
                    return Err(format!(
                        "index {} is on {column}, which is not a column",
                        index.name
                    ));
                }
            }
            index_sql.push(format!(
                "CREATE {}INDEX {} ON {}({})",
                if index.unique { "UNIQUE " } else { "" },
                index.name,
                catalog.name,
                index.columns.join(", ")
            ));
        }
        Ok(Self {
            create_sql,
            index_sql,
        })
    }
}

/// The column type of a column of `kind`: the SQLite type of the values
/// that the built-in rows write for it.
fn column_type(kind: ColumnKind) -> &'static str {
    match kind {
        ColumnKind::Oid
        | ColumnKind::Xid
        | ColumnKind::Int2
        | ColumnKind::Int4
        | ColumnKind::Int8
        | ColumnKind::Bool => "INTEGER",
        ColumnKind::Float4 => "REAL",
        ColumnKind::Char
        | ColumnKind::Text
        | ColumnKind::Unread
        | ColumnKind::Oids
        | ColumnKind::Int2s
        | ColumnKind::Floats
        | ColumnKind::Chars
        | ColumnKind::Texts => "TEXT",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bki::parse;

    const PG_CAST: &str = "\
create pg_cast 2605
 (
 oid = oid ,
 castsource = oid ,
 casttarget = oid ,
 castfunc = oid ,
 castcontext = char ,
 castmethod = char
 )
open pg_cast
close pg_cast
declare unique index pg_cast_oid_index 2660 on pg_cast using btree(oid oid_ops)
declare unique index pg_cast_source_target_index 2661 on pg_cast using btree(castsource oid_ops, casttarget oid_ops)
declare index pg_cast_func_index 9999 on pg_cast using btree(castfunc oid_ops)
";

    fn table_sql(bki: &str) -> Result<TableSql, String> {
        let catalogs = parse(bki).unwrap();
        let fields = Field::of_catalog(&catalogs[0]).unwrap();
        TableSql::of_catalog(
            &catalogs[0],
            &fields,
            catalogs[0].has_unique_index_on("oid"),
        )
    }

    /// The unique index on `oid` is the PRIMARY KEY, and has no statement.
    #[test]
    fn the_oid_is_the_primary_key() {
        let sql = table_sql(PG_CAST).unwrap();
        assert_eq!(
            sql.create_sql,
            "CREATE TABLE pg_cast(oid INTEGER PRIMARY KEY, castsource INTEGER NOT NULL, \
             casttarget INTEGER NOT NULL, castfunc INTEGER NOT NULL, castcontext TEXT NOT NULL, \
             castmethod TEXT NOT NULL) STRICT"
        );
        assert_eq!(
            sql.index_sql,
            [
                "CREATE UNIQUE INDEX pg_cast_source_target_index ON pg_cast(castsource, casttarget)",
                "CREATE INDEX pg_cast_func_index ON pg_cast(castfunc)",
            ]
        );
    }

    #[test]
    fn a_column_that_can_be_null_has_no_not_null() {
        let bki = "create pg_proc 1255 bootstrap rowtype_oid 81\n (\n oid = oid ,\n \
                   proname = name ,\n procost = float4 ,\n prosecdef = bool ,\n \
                   proargtypes = oidvector FORCE NOT NULL ,\n proargnames = _text ,\n \
                   proargdefaults = pg_node_tree FORCE NULL ,\n probin = text\n )\n";
        let sql = table_sql(bki).unwrap();
        assert_eq!(
            sql.create_sql,
            "CREATE TABLE pg_proc(oid INTEGER NOT NULL, proname TEXT NOT NULL, \
             procost REAL NOT NULL, prosecdef INTEGER NOT NULL, proargtypes TEXT NOT NULL, \
             proargnames TEXT, proargdefaults TEXT, probin TEXT) STRICT"
        );
        assert!(sql.index_sql.is_empty());
    }

    #[test]
    fn an_index_on_a_column_that_does_not_exist_stops_the_generation() {
        let bki = "create pg_am 2601\n (\n oid = oid\n )\n\
                   declare index pg_am_name_index 2651 on pg_am using btree(amname name_ops)\n";
        let error = table_sql(bki).err().unwrap();
        assert_eq!(
            error,
            "index pg_am_name_index is on amname, which is not a column"
        );
    }
}
