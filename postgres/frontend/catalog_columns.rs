//! The PostgreSQL types of the catalog columns, and the stored form of their
//! values. Catalog code writes each value as PostgreSQL prints it. The column
//! type's input function turns it into the stored form, as for a constant.

use std::sync::Arc;

use crate::functions::lsyscache::{OIDOID, TEXTOID};
use crate::typing::Oid;
use turso_core::native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule};
use turso_core::schema::{Column, ColumnTyping, FromDefinitionFlags};
use turso_core::types::IOResultOr;
use turso_core::{ast, Connection, IOResult, Numeric, Result, Value};
use turso_ext::{ConstraintInfo, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode};
use turso_pg_catalog::{BuiltinCatalog, PgType, RowSink, StoredValue};

use crate::catalog::PostgresDialect;
use crate::environment::input_function_call;
use crate::runtime::ConnectionSession;
use crate::typer::PgTyper;

/// `CREATE TABLE` for a virtual table with the columns of the catalog or system
/// view `name`. Each column gets its PostgreSQL type, and each column of the primary key is marked
/// with PRIMARY KEY. With `tableoid`, a hidden `tableoid` column follows them.
pub(crate) fn typed_schema(name: &str, tableoid: bool) -> String {
    let key = primary_key_of_catalog(name);
    let mut columns: Vec<String> = (1..)
        .zip(relation_columns(name))
        .map(|(number, (column, ty))| {
            let constraint = if key.contains(&number) {
                " PRIMARY KEY"
            } else {
                ""
            };
            format!("{column} {ty}{constraint}")
        })
        .collect();
    if tableoid {
        columns.push("tableoid oid HIDDEN".to_string());
    }
    format!("CREATE TABLE {name} ({})", columns.join(", "))
}

/// The `attnum` of each primary key column of the catalog `name`. Empty for a view and for a catalog
/// without a primary key, such as `pg_depend`.
fn primary_key_of_catalog(name: &str) -> &'static [i16] {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| catalog.name == name)
        .and_then(|catalog| {
            turso_pg_catalog::PG_INDEX
                .iter()
                .find(|index| index.indrelid == catalog.oid && index.indisprimary)
        })
        .map_or(&[], |index| index.indkey)
}

/// The name and the `postgres.bki` type of each column of the catalog or system
/// view `name`.
pub(crate) fn relation_columns(name: &str) -> &'static [(&'static str, &'static str)] {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| catalog.name == name)
        .map(|catalog| catalog.columns)
        .or_else(|| view_columns(name))
        .unwrap_or_else(|| panic!("{name} is neither a catalog nor a view of PostgreSQL"))
}

/// The integer range of `ty` when a built-in row stores it as an integer
/// (numbers, booleans and oids). None when it is stored as real or text.
fn integer_range(ty: &str) -> Option<(i64, i64)> {
    let unsigned32 = (0, i64::from(u32::MAX));
    match ty {
        "bool" => Some((0, 1)),
        "int2" => Some((i16::MIN.into(), i16::MAX.into())),
        "int4" => Some((i32::MIN.into(), i32::MAX.into())),
        "int8" => Some((i64::MIN, i64::MAX)),
        "oid" | "xid" | "cid" => Some(unsigned32),
        ty if is_reg_type(ty) => Some(unsigned32),
        _ => None,
    }
}

/// Whether `ty` is an oid type that prints as the object's name (`regclass` and so on).
fn is_reg_type(ty: &str) -> bool {
    matches!(
        ty,
        "regproc"
            | "regprocedure"
            | "regoper"
            | "regoperator"
            | "regclass"
            | "regtype"
            | "regrole"
            | "regnamespace"
            | "regconfig"
            | "regdictionary"
            | "regcollation"
    )
}

/// A cell that this frontend cannot fill. Reading it fails with 0A000, and a statement
/// that does not read it works. Catalog code never writes a blob, so a blob marks it.
pub(crate) fn unsupported_cell(what: &str) -> Value {
    Value::from_slice(what.as_bytes()).expect(turso_core::alloc::ALLOC_ERR_MSG)
}

/// The visible columns of a virtual table's `CREATE TABLE`, typed by the typer.
pub(crate) fn typed_columns(schema: &str) -> Vec<Column> {
    let typer = PgTyper::of_no_database();
    visible_definitions(schema)
        .iter()
        .map(|definition| {
            // Catalog columns have pg_catalog types, so no USAGE check is needed.
            let usage_role = turso_core::UsageRole::none();
            let typing = ColumnTyping {
                typer: Some(typer),
                search_order: &[],
                usage_role: &usage_role,
            };
            Column::from_definition(definition, FromDefinitionFlags::empty(), typing)
                .unwrap_or_else(|error| {
                    panic!(
                        "the catalog column {}: {error}",
                        definition.col_name.as_str()
                    )
                })
        })
        .collect()
}

fn visible_definitions(schema: &str) -> Vec<ast::ColumnDefinition> {
    let Ok(Some(ast::Cmd::Stmt(ast::Stmt::CreateTable {
        body: ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
        ..
    }))) = turso_core::dialect::parse_statement(&PostgresDialect, schema)
    else {
        panic!("the schema {schema:?} of a catalog is not a CREATE TABLE statement");
    };
    columns
        .into_iter()
        .filter(|column| {
            // The SQLite parser reads HIDDEN as part of the type name.
            !column.col_type.as_ref().is_some_and(|ty| {
                ty.name
                    .split(' ')
                    .any(|word| word.eq_ignore_ascii_case("HIDDEN"))
            })
        })
        .collect()
}

/// The columns of system view `name`, with `postgres.bki` type names.
// FIXME(pg-views): this frontend cannot run `system_views.sql`, so the types are copied
// from PostgreSQL 18's pg_attribute.
// FIXME(pg-information-schema): the information_schema domains do not exist, so a column
// has the base type. `is_nullable` is `yes_or_no`, varchar(3) in PostgreSQL, here varchar.
fn view_columns(name: &str) -> Option<&'static [(&'static str, &'static str)]> {
    Some(match name {
        "pg_information_schema_columns" => &[
            ("table_catalog", "name"),
            ("table_schema", "name"),
            ("table_name", "name"),
            ("column_name", "name"),
            ("ordinal_position", "int4"),
            ("column_default", "varchar"),
            ("is_nullable", "varchar"),
            ("data_type", "varchar"),
            ("character_maximum_length", "int4"),
            ("character_octet_length", "int4"),
            ("numeric_precision", "int4"),
            ("numeric_precision_radix", "int4"),
            ("numeric_scale", "int4"),
            ("datetime_precision", "int4"),
            ("interval_type", "varchar"),
            ("interval_precision", "int4"),
            ("character_set_catalog", "name"),
            ("character_set_schema", "name"),
            ("character_set_name", "name"),
            ("collation_catalog", "name"),
            ("collation_schema", "name"),
            ("collation_name", "name"),
            ("domain_catalog", "name"),
            ("domain_schema", "name"),
            ("domain_name", "name"),
            ("udt_catalog", "name"),
            ("udt_schema", "name"),
            ("udt_name", "name"),
            ("scope_catalog", "name"),
            ("scope_schema", "name"),
            ("scope_name", "name"),
            ("maximum_cardinality", "int4"),
            ("dtd_identifier", "name"),
            ("is_self_referencing", "varchar"),
            ("is_identity", "varchar"),
            ("identity_generation", "varchar"),
            ("identity_start", "varchar"),
            ("identity_increment", "varchar"),
            ("identity_maximum", "varchar"),
            ("identity_minimum", "varchar"),
            ("identity_cycle", "varchar"),
            ("is_generated", "varchar"),
            ("generation_expression", "varchar"),
            ("is_updatable", "varchar"),
        ],
        "pg_information_schema_column_privileges" => &[
            ("grantor", "name"),
            ("grantee", "name"),
            ("table_catalog", "name"),
            ("table_schema", "name"),
            ("table_name", "name"),
            ("column_name", "name"),
            ("privilege_type", "varchar"),
            ("is_grantable", "varchar"),
        ],
        "pg_indexes" => &[
            ("schemaname", "name"),
            ("tablename", "name"),
            ("indexname", "name"),
            ("tablespace", "name"),
            ("indexdef", "text"),
        ],
        "pg_policies" => &[
            ("schemaname", "name"),
            ("tablename", "name"),
            ("policyname", "name"),
            ("permissive", "text"),
            ("roles", "_name"),
            ("cmd", "text"),
            ("qual", "text"),
            ("with_check", "text"),
        ],
        "pg_roles" => &[
            ("rolname", "name"),
            ("rolsuper", "bool"),
            ("rolinherit", "bool"),
            ("rolcreaterole", "bool"),
            ("rolcreatedb", "bool"),
            ("rolcanlogin", "bool"),
            ("rolreplication", "bool"),
            ("rolconnlimit", "int4"),
            ("rolpassword", "text"),
            ("rolvaliduntil", "timestamptz"),
            ("rolbypassrls", "bool"),
            ("rolconfig", "_text"),
            ("oid", "oid"),
        ],
        "pg_seclabels" => &[
            ("objoid", "oid"),
            ("classoid", "oid"),
            ("objsubid", "int4"),
            ("objtype", "text"),
            ("objnamespace", "oid"),
            ("objname", "text"),
            ("provider", "text"),
            ("label", "text"),
        ],
        "pg_sequences" => &[
            ("schemaname", "name"),
            ("sequencename", "name"),
            ("sequenceowner", "name"),
            ("data_type", "regtype"),
            ("start_value", "int8"),
            ("min_value", "int8"),
            ("max_value", "int8"),
            ("increment_by", "int8"),
            ("cycle", "bool"),
            ("cache_size", "int8"),
            ("last_value", "int8"),
        ],
        "pg_settings" => &[
            ("name", "text"),
            ("setting", "text"),
            ("unit", "text"),
            ("category", "text"),
            ("short_desc", "text"),
            ("extra_desc", "text"),
            ("context", "text"),
            ("vartype", "text"),
            ("source", "text"),
            ("min_val", "text"),
            ("max_val", "text"),
            ("enumvals", "_text"),
            ("boot_val", "text"),
            ("reset_val", "text"),
            ("sourcefile", "text"),
            ("sourceline", "int4"),
            ("pending_restart", "bool"),
        ],
        "pg_tables" => &[
            ("schemaname", "name"),
            ("tablename", "name"),
            ("tableowner", "name"),
            ("tablespace", "name"),
            ("hasindexes", "bool"),
            ("hasrules", "bool"),
            ("hastriggers", "bool"),
            ("rowsecurity", "bool"),
        ],
        "pg_information_schema_schemata" => &[
            ("catalog_name", "name"),
            ("schema_name", "name"),
            ("schema_owner", "name"),
            ("default_character_set_catalog", "name"),
            ("default_character_set_schema", "name"),
            ("default_character_set_name", "name"),
            ("sql_path", "varchar"),
        ],
        "pg_information_schema_tables" => &[
            ("table_catalog", "name"),
            ("table_schema", "name"),
            ("table_name", "name"),
            ("table_type", "varchar"),
            ("self_referencing_column_name", "name"),
            ("reference_generation", "varchar"),
            ("user_defined_type_catalog", "name"),
            ("user_defined_type_schema", "name"),
            ("user_defined_type_name", "name"),
            ("is_insertable_into", "varchar"),
            ("is_typed", "varchar"),
            ("commit_action", "varchar"),
        ],
        _ => return None,
    })
}

const PG_NODE_TREEOID: Oid = 194;

/// How one column's value gets its stored form: the type's input function and
/// its type argument (getTypeInputInfo).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ColumnInput {
    input: Oid,
    ioparam: Oid,
    /// Set when the stored form is an integer (see [integer_range]).
    integer: Option<(i64, i64)>,
}

impl ColumnInput {
    /// The input of each visible column of a virtual table's `CREATE TABLE`.
    pub(crate) fn of_schema(schema: &str) -> Vec<Self> {
        let typer = PgTyper::of_no_database().typer();
        visible_definitions(schema)
            .iter()
            .map(|column| {
                let name = column.col_name.as_str();
                let ty = column
                    .col_type
                    .as_ref()
                    .unwrap_or_else(|| panic!("the catalog column {name} has no type"));
                let ty = typer.type_of_declaration(ty, None).unwrap_or_else(|error| {
                    panic!("the type of the catalog column {name}: {error}")
                });
                let row = PgType::by_oid(ty.ty.id.0).expect("a column type is a pg_type row");
                let integer = integer_range(row.typname);
                if is_reg_type(row.typname) {
                    // Catalog code writes the oid, which is the stored form, not the name that the
                    // input function reads.
                    let oid = PgType::by_oid(OIDOID).expect("pg_type has oid");
                    return Self {
                        input: oid.typinput,
                        ioparam: oid.oid,
                        integer,
                    };
                }
                if row.oid == PG_NODE_TREEOID {
                    // pg_node_tree has no input function. Its stored form is text.
                    let text = PgType::by_oid(TEXTOID).expect("pg_type has text");
                    return Self {
                        input: text.typinput,
                        ioparam: text.oid,
                        integer,
                    };
                }
                Self {
                    input: row.typinput,
                    ioparam: if row.typelem != 0 {
                        row.typelem
                    } else {
                        row.oid
                    },
                    integer,
                }
            })
            .collect()
    }

    /// The stored form of a value that catalog code wrote as PostgreSQL prints it.
    /// Fails with 0A000 when the input function has no port.
    pub(crate) fn stored(self, conn: &Connection, value: &Value) -> Result<Value> {
        match (self.integer, value) {
            // The input function returns these integers unchanged. Skipping the call made
            // catalog scans several times faster.
            (Some((low, high)), Value::Numeric(Numeric::Integer(integer)))
                if (low..=high).contains(integer) =>
            {
                return Ok(value.clone());
            }
            _ => {}
        }
        let text = match value {
            Value::Null => return Ok(Value::Null),
            Value::Text(text) => text.as_str().to_string(),
            Value::Numeric(Numeric::Integer(integer)) => integer.to_string(),
            Value::Numeric(Numeric::Float(float)) => f64::from(*float).to_string(),
            // See `unsupported_cell`.
            Value::Blob(message) => {
                return Err(crate::environment::unsupported(format!(
                    "{} is not supported",
                    String::from_utf8_lossy(message)
                )))
            }
        };
        input_function_call(
            &ConnectionSession::of(conn)?,
            self.input,
            Some(&text),
            self.ioparam,
            -1,
        )
    }
}

/// A catalog whose rows are only the built-in rows. No statement writes it.
#[derive(Clone)]
pub(crate) struct BuiltinCatalogTable {
    catalog: &'static BuiltinCatalog,
    inputs: Arc<[ColumnInput]>,
}

impl std::fmt::Debug for BuiltinCatalogTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltinCatalogTable")
            .field("name", &self.catalog.name)
            .finish()
    }
}

impl BuiltinCatalogTable {
    pub(crate) fn new(catalog: &'static BuiltinCatalog) -> Self {
        let inputs = ColumnInput::of_schema(&typed_schema(catalog.name, true));
        Self {
            catalog,
            inputs: inputs.into(),
        }
    }
}

impl VirtualTableModule for BuiltinCatalogTable {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(typed_schema(self.catalog.name, true))
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(self.clone())
    }

    fn innocuous(&self) -> bool {
        true
    }
}

impl VirtualTable for BuiltinCatalogTable {
    type Cursor = BuiltinCatalogCursor;

    fn open(&self, conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(BuiltinCatalogCursor {
            conn,
            table: self.clone(),
            position: 0,
            row: Vec::new(),
        })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> std::result::Result<IndexInfo, ResultCode> {
        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: self.catalog.rows.len() as f64,
            estimated_rows: u32::try_from(self.catalog.rows.len()).unwrap_or(u32::MAX),
            constraint_usages: constraints
                .iter()
                .map(|_| ConstraintUsage {
                    argv_index: None,
                    omit: false,
                })
                .collect(),
        })
    }
}

pub(crate) struct BuiltinCatalogCursor {
    conn: Arc<Connection>,
    table: BuiltinCatalogTable,
    position: usize,
    /// The row at `position`, as PostgreSQL prints it.
    row: Vec<Value>,
}

impl BuiltinCatalogCursor {
    fn load(&mut self) -> bool {
        self.row.clear();
        if self.position >= self.table.catalog.rows.len() {
            return false;
        }
        self.table
            .catalog
            .rows
            .row(self.position, &mut PrintedRow(&mut self.row));
        true
    }
}

impl VirtualTableCursor for BuiltinCatalogCursor {
    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> IOResultOr<bool> {
        self.position = 0;
        Ok(IOResult::Done(self.load()))
    }

    fn next(&mut self) -> IOResultOr<bool> {
        self.position += 1;
        Ok(IOResult::Done(self.load()))
    }

    fn rowid(&self) -> i64 {
        self.position as i64
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        let value = match self.row.get(column) {
            Some(value) => self.table.inputs[column].stored(&self.conn, value)?,
            // The column after the catalog's columns is `tableoid`.
            None if column == self.table.inputs.len() => {
                Value::from_i64(i64::from(self.table.catalog.oid))
            }
            None => Value::Null,
        };
        Ok(IOResult::Done(value))
    }
}

/// A built-in row's values, as the catalog holds them.
pub(crate) struct PrintedRow<'a>(pub(crate) &'a mut Vec<Value>);

impl RowSink for PrintedRow<'_> {
    fn null(&mut self) {
        self.0.push(Value::Null);
    }

    fn integer(&mut self, value: i64) {
        self.0.push(Value::from_i64(value));
    }

    fn real(&mut self, value: f64) {
        self.0.push(Value::from_f64(value));
    }

    fn text(&mut self, value: &'static str) {
        self.0.push(Value::from_text(value));
    }

    fn text_owned(&mut self, value: String) {
        self.0.push(Value::from_text(value));
    }
}

/// The values of a stored catalog row, as the structs of the catalogs read them. None when a
/// value is a blob.
pub(crate) fn stored_values(row: &[Value]) -> Option<Vec<StoredValue<'_>>> {
    row.iter()
        .map(|value| match value {
            Value::Null => Some(StoredValue::Null),
            Value::Numeric(Numeric::Integer(integer)) => Some(StoredValue::Integer(*integer)),
            Value::Numeric(Numeric::Float(float)) => Some(StoredValue::Real(f64::from(*float))),
            Value::Text(text) => Some(StoredValue::Text(text.as_str())),
            Value::Blob(_) => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_catalog_column_gets_the_type_of_postgresql() {
        assert_eq!(
            typed_schema("pg_am", true),
            "CREATE TABLE pg_am (oid oid PRIMARY KEY, amname name, amhandler regproc, \
             amtype char, tableoid oid HIDDEN)"
        );
    }
}
