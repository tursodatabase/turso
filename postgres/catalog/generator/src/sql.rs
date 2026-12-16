//! The SQL of a catalog as a SQLite table: its `CREATE TABLE` statement and
//! its `CREATE INDEX` statements.
//!
//! The crate documentation gives the column type of each bki type.

use crate::bki::Catalog;
use crate::column::Field;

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
    /// The SQL of `catalog`, whose columns are `fields`.
    pub(crate) fn of_catalog(catalog: &Catalog, fields: &[Field]) -> Result<Self, String> {
        // The column `oid` of a catalog with a unique index on `oid` alone
        // is the PRIMARY KEY of the table. Its type can be the rowid of a
        // table, so the oid of a row is its rowid.
        let oid_is_key = catalog
            .indexes
            .iter()
            .any(|index| is_oid_key(index.unique, &index.columns));
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let column_type = column_type(field.bki_type).ok_or_else(|| {
                format!(
                    "column {} has type {}, which has no column type",
                    field.name, field.bki_type
                )
            })?;
            columns.push(if oid_is_key && field.name == "oid" {
                format!("{} {column_type} PRIMARY KEY", field.name)
            } else if field.nullable {
                format!("{} {column_type}", field.name)
            } else {
                format!("{} {column_type} NOT NULL", field.name)
            });
        }
        // The table is STRICT, so that each column has the type that it
        // names and holds the values that the type stores.
        let create_sql = format!(
            "CREATE TABLE {}({}) STRICT",
            catalog.name,
            columns.join(", ")
        );

        let mut index_sql = Vec::with_capacity(catalog.indexes.len());
        for index in &catalog.indexes {
            // The PRIMARY KEY is the index on `oid`.
            if is_oid_key(index.unique, &index.columns) {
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

/// Whether an index is the unique index on `oid` alone.
fn is_oid_key(unique: bool, columns: &[impl AsRef<str>]) -> bool {
    unique && matches!(columns, [column] if column.as_ref() == "oid")
}

/// The column type of a bki type: a type of PostgreSQL that the frontend
/// registers. A bki type that the frontend does not register has the
/// registered type that stores its values as the built-in rows write them.
///
/// An array has the column type of its element and `[]`.
fn column_type(bki_type: &str) -> Option<&'static str> {
    Some(match bki_type {
        // FIXME(registered-types): The `oid` of the frontend has no
        // arithmetic and cannot be the rowid of a table. `int4` stores an oid
        // up to 2^31 - 1, and an oid goes up to 2^32 - 1. The column gets
        // the type `oid` when the frontend can use it here.
        "oid" | "regproc" => "int4",
        "bool" => "bool",
        // Without the quotes, `char` is the type `character(1)`.
        "char" => "\"char\"",
        "name" => "name",
        "text" => "text",
        "int2" => "int2",
        "int4" => "int4",
        "int8" => "int8",
        "float4" => "float4",
        "int2vector" => "int2vector",
        "oidvector" => "oidvector",
        "timestamptz" => "timestamptz",
        "bytea" => "bytea",
        // FIXME(registered-types): The frontend does not register `xid`,
        // the number of a transaction, which `int4` stores up to 2^31 - 1.
        // It gets its name here when the frontend has it.
        "xid" => "int4",
        "_oid" => "int4[]",
        "_int2" => "int2[]",
        "_float4" => "float4[]",
        "_char" => "\"char\"[]",
        "_text" => "text[]",
        // FIXME(registered-types): The frontend does not register these
        // types, and no array of them. A column of `text` holds the text
        // that PostgreSQL prints for a value. Each one gets its name here
        // when the frontend has it.
        "pg_node_tree" | "_aclitem" | "pg_lsn" | "anyarray" | "_pg_statistic" | "pg_ndistinct"
        | "pg_dependencies" | "pg_mcv_list" => "text",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bki::parse;
    use crate::column::ColumnKind;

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
        TableSql::of_catalog(&catalogs[0], &fields)
    }

    /// The unique index on `oid` is the PRIMARY KEY, and has no statement.
    #[test]
    fn the_oid_is_the_primary_key() {
        let sql = table_sql(PG_CAST).unwrap();
        assert_eq!(
            sql.create_sql,
            "CREATE TABLE pg_cast(oid int4 PRIMARY KEY, castsource int4 NOT NULL, \
             casttarget int4 NOT NULL, castfunc int4 NOT NULL, castcontext \"char\" NOT NULL, \
             castmethod \"char\" NOT NULL) STRICT"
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
            "CREATE TABLE pg_proc(oid int4 NOT NULL, proname name NOT NULL, \
             procost float4 NOT NULL, prosecdef bool NOT NULL, proargtypes oidvector NOT NULL, \
             proargnames text[], proargdefaults text, probin text) STRICT"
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

    /// Each bki type that the generator gives a Rust type also has a column
    /// type.
    #[test]
    fn each_known_type_has_a_column_type() {
        let types = [
            ("oid", "int4"),
            ("regproc", "int4"),
            ("xid", "int4"),
            ("int2", "int2"),
            ("int4", "int4"),
            ("int8", "int8"),
            ("bool", "bool"),
            ("float4", "float4"),
            ("char", "\"char\""),
            ("name", "name"),
            ("text", "text"),
            ("pg_node_tree", "text"),
            ("oidvector", "oidvector"),
            ("int2vector", "int2vector"),
            ("_oid", "int4[]"),
            ("_int2", "int2[]"),
            ("_float4", "float4[]"),
            ("_char", "\"char\"[]"),
            ("_text", "text[]"),
            ("_aclitem", "text"),
            ("timestamptz", "timestamptz"),
            ("pg_lsn", "text"),
            ("anyarray", "text"),
            ("_pg_statistic", "text"),
            ("pg_ndistinct", "text"),
            ("pg_dependencies", "text"),
            ("pg_mcv_list", "text"),
            ("bytea", "bytea"),
        ];
        for (bki_type, expected) in types {
            assert!(ColumnKind::of(bki_type).is_some(), "{bki_type}");
            assert_eq!(column_type(bki_type), Some(expected), "{bki_type}");
        }
        assert_eq!(column_type("float8"), None);
        // No column has a type of SQLite.
        for (_, column_type) in types {
            assert_ne!(column_type, column_type.to_uppercase(), "{column_type}");
        }

        // The file of PostgreSQL has no other type.
        let catalogs = parse(include_str!("../../upstream/postgres.bki")).unwrap();
        for catalog in &catalogs {
            for column in &catalog.columns {
                assert!(
                    types.iter().any(|(known, _)| *known == column.bki_type),
                    "{}.{} has type {}",
                    catalog.name,
                    column.name,
                    column.bki_type
                );
            }
        }
    }
}
