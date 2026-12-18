//! The PostgreSQL types of the columns of the catalog tables that the
//! frontend serves, and the stored form of their values.
//!
//! A catalog of `turso_pg_catalog` names the type of each column
//! ([CatalogTable::COLUMN_TYPES]). The code that makes the rows of a catalog
//! writes each value as PostgreSQL prints it, and the input function of the
//! type of the column (pg_type.typinput) gives the stored form, as it does
//! for a constant of a statement.

use std::sync::Arc;

use crate::typing::Oid;
use turso_core::native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule};
use turso_core::schema::{Column, ColumnTyping, FromDefinitionFlags};
use turso_core::types::IOResultOr;
use turso_core::{ast, Connection, IOResult, Numeric, Result, Value};
use turso_ext::{ConstraintInfo, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode};
use turso_pg_catalog::{BuiltinCatalog, CatalogTable, PgType, RowSink};

use crate::catalog::PostgresDialect;
use crate::environment::input_function_call;
use crate::runtime::ConnectionSession;
use crate::typer::PgTyper;

/// The `CREATE TABLE` statement of a virtual table with the columns of
/// `sql`, which names a catalog table or a system view of PostgreSQL. A
/// column gets the type that PostgreSQL has for it, whatever type `sql`
/// writes. The system column `tableoid` is hidden.
pub(crate) fn typed_schema(sql: &str) -> String {
    let (name, columns) = split_create_table(sql);
    let catalog = catalog_columns(name);
    let view = view_columns(name);
    let columns: Vec<String> = columns
        .into_iter()
        .map(|column| {
            let mut words = column.split_whitespace();
            let column_name = words.next().expect("a column has a name");
            // The type that `sql` writes.
            words.next().expect("a column has a type");
            let hidden = words.any(|word| word == "HIDDEN");
            let ty = if column_name == "tableoid" && hidden {
                "oid".to_string()
            } else if let Some(catalog) = &catalog {
                let position = catalog
                    .names
                    .iter()
                    .position(|name| *name == column_name)
                    .unwrap_or_else(|| panic!("{name} of PostgreSQL has no column {column_name}"));
                type_name(catalog.types[position])
            } else if let Some(view) = view {
                let (_, ty) = view
                    .iter()
                    .find(|(name, _)| *name == column_name)
                    .unwrap_or_else(|| panic!("{name} of PostgreSQL has no column {column_name}"));
                type_name(ty)
            } else {
                panic!("{name} is neither a catalog nor a view of PostgreSQL, so its column {column_name} has no type")
            };
            let hidden = if hidden { " HIDDEN" } else { "" };
            format!("{column_name} {ty}{hidden}")
        })
        .collect();
    format!("CREATE TABLE {name} ({})", columns.join(", "))
}

/// The `CREATE TABLE` statement of the virtual table of the catalog `name`
/// of PostgreSQL: its columns with their types, and the hidden system
/// column `tableoid`.
pub(crate) fn catalog_schema(name: &str) -> String {
    let columns =
        catalog_columns(name).unwrap_or_else(|| panic!("{name} is not a catalog of PostgreSQL"));
    let mut list: Vec<String> = columns
        .names
        .iter()
        .zip(columns.types)
        .map(|(name, ty)| format!("{name} {}", type_name(ty)))
        .collect();
    list.push("tableoid oid HIDDEN".to_string());
    format!("CREATE TABLE {name} ({})", list.join(", "))
}

/// The `CREATE TABLE` statement of the table of the engine that holds the
/// rows that statements wrote to the catalog `C`. The statements of the
/// frontend that read and write it are statements of the engine, which has
/// no types of PostgreSQL. A column thus holds a value as a built-in row of
/// the catalog holds it (see [BuiltinRows::row]): an integer, a real or a
/// text. The constraints of each column are those of `C::CREATE_SQL`.
pub(crate) fn stored_table_sql<C: CatalogTable>() -> String {
    let (name, columns) = split_create_table(C::CREATE_SQL);
    let columns: Vec<String> = columns
        .into_iter()
        .zip(C::COLUMN_TYPES)
        .map(|(column, ty)| {
            let mut words = column.split_whitespace();
            let column_name = words.next().expect("a column has a name");
            // The type that the generator wrote.
            words.next().expect("a column has a type");
            let constraints: Vec<&str> = words.collect();
            let held = match *ty {
                "float4" | "float8" => "REAL",
                ty if integer_range(ty).is_some() => "INTEGER",
                _ => "TEXT",
            };
            if constraints.is_empty() {
                format!("{column_name} {held}")
            } else {
                format!("{column_name} {held} {}", constraints.join(" "))
            }
        })
        .collect();
    format!("CREATE TABLE {name} ({}) STRICT", columns.join(", "))
}

/// The values of the type that `postgres.bki` names `ty`, as the lowest and
/// the highest integer, when a built-in row holds a value of the type as an
/// integer: a number, a boolean as 0 or 1, and the oid of an object for an
/// oid and for a type that names an object by its oid. `None` when a row
/// holds the value as a real or as a text.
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

/// Whether `ty` is a type whose value is the oid of an object, which the
/// type prints as the name of the object.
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

/// The cell of a row of a catalog for a value that tursopg cannot give.
/// `what` names the value. A read of the cell fails with SQLSTATE 0A000,
/// and a statement that does not read the cell is not affected. The code of
/// a catalog writes no bytes as a value, so bytes mark the cell.
pub(crate) fn unsupported_cell(what: &str) -> Value {
    Value::from_slice(what.as_bytes()).expect(turso_core::alloc::ALLOC_ERR_MSG)
}

/// The columns of the `CREATE TABLE` statement `schema` of a virtual table
/// that are not hidden, with the types that the typer of the dialect gives.
pub(crate) fn typed_columns(schema: &str) -> Vec<Column> {
    let typer = PgTyper::of_no_database();
    visible_definitions(schema)
        .iter()
        .map(|definition| {
            // A column of a catalog has a type of pg_catalog.
            let usage_role = turso_core::UsageRole::none();
            // The engine does not check the rows of a virtual table.
            let typing = ColumnTyping {
                typer: Some(typer),
                search_order: &[],
                usage_role: &usage_role,
                primary_key_implies_not_null: false,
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

/// The definitions of the columns of the `CREATE TABLE` statement `schema`
/// of a virtual table that are not hidden.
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
            // The engine reads HIDDEN as a word of the type name.
            !column.col_type.as_ref().is_some_and(|ty| {
                ty.name
                    .split(' ')
                    .any(|word| word.eq_ignore_ascii_case("HIDDEN"))
            })
        })
        .collect()
}

/// The type that `postgres.bki` names `bki`, as the schema of a virtual
/// table names it: `_oid` is `oid[]`. The parser of the engine reads that
/// schema, and the typer finds a type by its name in pg_type, so `char` is
/// the type `"char"` and not `character`.
fn type_name(bki: &str) -> String {
    match bki.strip_prefix('_') {
        Some(element) => format!("{element}[]"),
        None => bki.to_string(),
    }
}

/// The name of the table and the text of each column of the `CREATE TABLE`
/// statement `sql`, which has no table constraints.
fn split_create_table(sql: &str) -> (&str, Vec<&str>) {
    let rest = sql
        .trim_start()
        .strip_prefix("CREATE TABLE")
        .unwrap_or_else(|| panic!("{sql:?} is not a CREATE TABLE statement"));
    let open = rest
        .find('(')
        .expect("a CREATE TABLE statement has columns");
    let close = rest.rfind(')').expect("the column list ends");
    let name = rest[..open].trim();
    let columns = rest[open + 1..close]
        .split(',')
        .map(str::trim)
        .filter(|column| !column.is_empty())
        .collect();
    (name, columns)
}

/// The names and the types of the columns of the system view of PostgreSQL
/// that the frontend serves as the table `name`, in the order of the view.
/// A type is written as `postgres.bki` names it. None for a name of no
/// system view.
// FIXME(pg-views): PostgreSQL defines each of these relations as a view in
// `system_views.sql` or `information_schema.sql`, and the query of the view
// gives each column its type. tursopg cannot run those files, so the types
// are written here as PostgreSQL 18 reports them in pg_attribute.
// FIXME(pg-information-schema): a column of information_schema has a domain
// as its type (sql_identifier, character_data, cardinal_number, yes_or_no).
// tursopg has no domains, so the column has the base type of the domain,
// and `yes_or_no` loses its length of 3.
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

/// The names and the types of the columns of a catalog of PostgreSQL.
struct CatalogColumns {
    names: Vec<&'static str>,
    types: &'static [&'static str],
}

impl CatalogColumns {
    fn of<C: CatalogTable>() -> Self {
        let (_, columns) = split_create_table(C::CREATE_SQL);
        let names: Vec<&str> = columns
            .into_iter()
            .map(|column| {
                column
                    .split_whitespace()
                    .next()
                    .expect("a column has a name")
            })
            .collect();
        assert_eq!(names.len(), C::COLUMN_TYPES.len(), "{}", C::NAME);
        Self {
            names,
            types: C::COLUMN_TYPES,
        }
    }
}

/// The columns of the catalog `name` of PostgreSQL. None for a name of no
/// catalog, such as a system view.
fn catalog_columns(name: &str) -> Option<CatalogColumns> {
    use turso_pg_catalog::*;
    macro_rules! catalogs {
        ($($catalog:ident),* $(,)?) => {
            $(if name == <$catalog as CatalogTable>::NAME {
                return Some(CatalogColumns::of::<$catalog>());
            })*
        };
    }
    catalogs!(
        PgAggregate,
        PgAm,
        PgAmop,
        PgAmproc,
        PgAttrdef,
        PgAttribute,
        PgAuthMembers,
        PgAuthid,
        PgCast,
        PgClass,
        PgCollation,
        PgConstraint,
        PgConversion,
        PgDatabase,
        PgDbRoleSetting,
        PgDefaultAcl,
        PgDepend,
        PgDescription,
        PgEnum,
        PgEventTrigger,
        PgExtension,
        PgForeignDataWrapper,
        PgForeignServer,
        PgForeignTable,
        PgIndex,
        PgInherits,
        PgInitPrivs,
        PgLanguage,
        PgLargeobject,
        PgLargeobjectMetadata,
        PgNamespace,
        PgOpclass,
        PgOperator,
        PgOpfamily,
        PgParameterAcl,
        PgPartitionedTable,
        PgPolicy,
        PgProc,
        PgPublication,
        PgPublicationNamespace,
        PgPublicationRel,
        PgRange,
        PgReplicationOrigin,
        PgRewrite,
        PgSeclabel,
        PgSequence,
        PgShdepend,
        PgShdescription,
        PgShseclabel,
        PgStatistic,
        PgStatisticExt,
        PgStatisticExtData,
        PgSubscription,
        PgSubscriptionRel,
        PgTablespace,
        PgTransform,
        PgTrigger,
        PgTsConfig,
        PgTsConfigMap,
        PgTsDict,
        PgTsParser,
        PgTsTemplate,
        PgType,
        PgUserMapping,
    );
    None
}

/// The oid of the type `oid` in pg_type.
const OIDOID: Oid = 26;
/// The oid of the type `text` in pg_type.
const TEXTOID: Oid = 25;
/// The oid of the type `pg_node_tree` in pg_type.
const PG_NODE_TREEOID: Oid = 194;

/// How the value of one column gets its stored form: the input function of
/// the type of the column and the type that the function gets
/// (getTypeInputInfo).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ColumnInput {
    input: Oid,
    ioparam: Oid,
    /// The values of the type when the stored form is an integer (see
    /// [integer_range]).
    integer: Option<(i64, i64)>,
}

impl ColumnInput {
    /// The input of each column of the `CREATE TABLE` statement `schema` of
    /// a virtual table that is not hidden. Each column names a type of
    /// pg_type.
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
                let ty = typer.column_type(ty, None).unwrap_or_else(|error| {
                    panic!("the type of the catalog column {name}: {}", error.message)
                });
                let row = PgType::by_oid(ty.ty.id.0).expect("a column type is a pg_type row");
                let integer = integer_range(row.typname);
                if is_reg_type(row.typname) {
                    // The code of a catalog writes the oid of the object,
                    // which is what the type stores, and not the name that
                    // the input function of the type reads.
                    let oid = PgType::by_oid(OIDOID).expect("pg_type has oid");
                    return Self {
                        input: oid.typinput,
                        ioparam: oid.oid,
                        integer,
                    };
                }
                if row.oid == PG_NODE_TREEOID {
                    // pg_node_tree has no input function, and its stored
                    // form is that of text. The code of a catalog writes
                    // the text of the expression.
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

    /// The stored form of `value`, which the code of a catalog wrote as
    /// PostgreSQL prints it: a number as itself, a boolean as 0 or 1, and
    /// every other value as its text. Fails with SQLSTATE 0A000 when the
    /// input function of the type has no port. The input function reads the
    /// catalog of the connection `conn`: the text of an aclitem names roles.
    pub(crate) fn stored(self, conn: &Connection, value: &Value) -> Result<Value> {
        match (self.integer, value) {
            // The input function of the type gives back each integer of
            // this range unchanged, so the integer is already the stored
            // form. A catalog read gets each cell of a scan here, and the
            // call of the input function made the scans of the catalogs
            // several times slower. The input function decides for an
            // integer outside the range: it fails or gives another value.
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
            &text,
            self.ioparam,
            -1,
        )
    }
}

/// A catalog of PostgreSQL whose rows are the built-in rows of the binary:
/// no statement of tursopg writes it.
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
        let inputs = ColumnInput::of_schema(&catalog_schema(catalog.name));
        Self {
            catalog,
            inputs: inputs.into(),
        }
    }
}

impl VirtualTableModule for BuiltinCatalogTable {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(catalog_schema(self.catalog.name))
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
    /// The values of the row at `position`, as PostgreSQL prints them.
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
            // The column after the columns of the catalog is `tableoid`.
            None if column == self.table.inputs.len() => {
                Value::from_i64(i64::from(self.table.catalog.oid))
            }
            None => Value::Null,
        };
        Ok(IOResult::Done(value))
    }
}

/// The values of a built-in row, as the catalog holds them.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_catalog_column_gets_the_type_of_postgresql() {
        let schema = typed_schema(
            "CREATE TABLE pg_am (oid INTEGER, amname name, amhandler INTEGER, \
             amtype char, tableoid INTEGER HIDDEN) STRICT",
        );
        assert_eq!(
            schema,
            "CREATE TABLE pg_am (oid oid, amname name, amhandler regproc, \
             amtype char, tableoid oid HIDDEN)"
        );
    }

    #[test]
    fn an_array_type_is_written_with_brackets() {
        assert_eq!(type_name("_oid"), "oid[]");
        assert_eq!(type_name("_char"), "char[]");
        assert_eq!(type_name("char"), "char");
    }
}
