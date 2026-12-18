//! The PostgreSQL types of the catalog columns, and the stored form of their
//! values. Catalog code writes each value as PostgreSQL prints it. The column
//! type's input function turns it into the stored form, as for a constant.

use std::sync::Arc;

use crate::typing::Oid;
use turso_core::native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule};
use turso_core::schema::{Column, ColumnTyping, FromDefinitionFlags};
use turso_core::types::IOResultOr;
use turso_core::{ast, Connection, IOResult, Numeric, Result, Value};
use turso_ext::{
    ConstraintInfo, ConstraintOp, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode,
};
use turso_pg_catalog::{BuiltinCatalog, CatalogTable, PgType, RowSink};

use crate::catalog::PostgresDialect;
use crate::environment::input_function_call;
use crate::runtime::ConnectionSession;
use crate::typer::PgTyper;

/// `CREATE TABLE` for a virtual table with the columns of the catalog or system
/// view `sql`. Each column gets its PostgreSQL type. `tableoid` is hidden.
pub(crate) fn typed_schema(sql: &str) -> String {
    let (name, columns) = split_create_table(sql);
    let catalog = catalog_columns(name);
    let view = view_columns(name);
    let columns: Vec<String> = columns
        .into_iter()
        .map(|column| {
            let mut words = column.split_whitespace();
            let column_name = words.next().expect("a column has a name");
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

/// `CREATE TABLE` for the virtual table of catalog `name`, with a hidden `tableoid`.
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

/// `CREATE TABLE` for the SQLite table that holds the rows that statements wrote
/// to `C`. SQLite has no PostgreSQL types, so values are stored as in the built-in
/// rows ([BuiltinRows::row]): integer, real or text.
pub(crate) fn stored_table_sql<C: CatalogTable>() -> String {
    let (name, columns) = split_create_table(C::CREATE_SQL);
    let columns: Vec<String> = columns
        .into_iter()
        .zip(C::COLUMN_TYPES)
        .map(|(column, ty)| {
            let mut words = column.split_whitespace();
            let column_name = words.next().expect("a column has a name");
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
            // Core does not check the rows of a virtual table.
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

/// The type name for a virtual table schema: `_oid` becomes `oid[]`, and `char`
/// becomes `"char"`, because the typer looks names up in pg_type.
fn type_name(bki: &str) -> String {
    match bki.strip_prefix('_') {
        Some(element) => format!("{element}[]"),
        None => bki.to_string(),
    }
}

/// The table name and the column texts of `sql`, which has no table constraints.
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

/// None when `name` is not a catalog, for example a system view.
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

const OIDOID: Oid = 26;
const TEXTOID: Oid = 25;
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
                let ty = typer.column_type(ty, None).unwrap_or_else(|error| {
                    panic!("the type of the catalog column {name}: {}", error.message)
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
            &text,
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
    keys: Arc<[usize]>,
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
        let schema = catalog_schema(catalog.name);
        let inputs = ColumnInput::of_schema(&schema);
        Self {
            catalog,
            keys: key_columns(Some(i64::from(catalog.oid)), &schema, &inputs),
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
            key: None,
        })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> std::result::Result<IndexInfo, ResultCode> {
        Ok(key_scan_info(
            &self.keys,
            constraints,
            self.catalog.rows.len() as f64,
            u32::try_from(self.catalog.rows.len()).unwrap_or(u32::MAX),
        ))
    }
}

pub(crate) struct BuiltinCatalogCursor {
    conn: Arc<Connection>,
    table: BuiltinCatalogTable,
    position: usize,
    /// The row at `position`, as PostgreSQL prints it.
    row: Vec<Value>,
    key: Option<KeyFilter>,
}

impl BuiltinCatalogCursor {
    /// Loads the next row from `position` that can match the key term.
    /// False when there is none.
    fn load(&mut self) -> bool {
        while self.position < self.table.catalog.rows.len() {
            self.row.clear();
            self.table
                .catalog
                .rows
                .row(self.position, &mut PrintedRow(&mut self.row));
            if self.key.is_none_or(|key| key.may_match(&self.row)) {
                return true;
            }
            self.position += 1;
        }
        self.row.clear();
        false
    }
}

impl VirtualTableCursor for BuiltinCatalogCursor {
    fn filter(&mut self, args: &[Value], _idx_str: Option<&str>, idx_num: i32) -> IOResultOr<bool> {
        self.key = KeyFilter::of_scan(&self.table.inputs, idx_num, args);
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

/// Returns the integer columns that lead an index of the catalog `oid` in pg_index, as
/// positions in the visible columns of `schema`. A scan skips rows on an `=` with one of them.
/// Example: `pg_attribute_relid_attnum_index` makes `attrelid` one. A view has none.
pub(crate) fn key_columns(oid: Option<i64>, schema: &str, inputs: &[ColumnInput]) -> Arc<[usize]> {
    let Some(oid) = oid else {
        return Arc::new([]);
    };
    let names: Vec<String> = visible_definitions(schema)
        .iter()
        .map(|column| column.col_name.as_str().to_string())
        .collect();
    let mut keys: Vec<usize> = turso_pg_catalog::PG_INDEX
        .iter()
        .filter(|index| i64::from(index.indrelid) == oid)
        .filter_map(|index| {
            let attnum = *index.indkey.first().expect("an index has a key column");
            let attribute = turso_pg_catalog::PG_ATTRIBUTE
                .iter()
                .find(|row| i64::from(row.attrelid) == oid && row.attnum == attnum)
                .expect("the key column of a catalog index is a column of the catalog");
            // The frontend can serve a catalog without some of its columns.
            names.iter().position(|name| name == attribute.attname)
        })
        .filter(|&column| inputs[column].integer.is_some())
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys.into()
}

/// Plans a scan that skips rows on the first usable `=` on a column of `keys`.
/// `idx_num` is `-(column + 1)` and the other operand is the one argument. The prefix plans
/// of the stored overlays use 0 and up. The term is not omitted, so core tests each row.
pub(crate) fn key_scan_info(
    keys: &[usize],
    constraints: &[ConstraintInfo],
    estimated_cost: f64,
    estimated_rows: u32,
) -> IndexInfo {
    let key = constraints.iter().position(|constraint| {
        constraint.usable
            && constraint.op == ConstraintOp::Eq
            && keys.contains(&(constraint.column_index as usize))
    });
    IndexInfo {
        idx_num: key.map_or(0, |key| -(constraints[key].column_index as i32 + 1)),
        idx_str: None,
        order_by_consumed: false,
        estimated_cost,
        estimated_rows,
        constraint_usages: (0..constraints.len())
            .map(|position| ConstraintUsage {
                argv_index: (Some(position) == key).then_some(1),
                omit: false,
            })
            .collect(),
    }
}

/// The `column = argument` term of a scan that [key_scan_info] planned.
#[derive(Clone, Copy, Debug)]
pub(crate) struct KeyFilter {
    pub(crate) column: usize,
    key: Key,
    /// The integers that [ColumnInput::stored] returns unchanged.
    range: (i64, i64),
}

impl KeyFilter {
    /// None when the plan `idx_num` has no key term.
    pub(crate) fn of_scan(inputs: &[ColumnInput], idx_num: i32, args: &[Value]) -> Option<Self> {
        let column = usize::try_from(-i64::from(idx_num)).ok()?.checked_sub(1)?;
        let [value] = args else {
            panic!("a key scan has one argument, not {}", args.len());
        };
        let range = inputs[column]
            .integer
            .expect("a key column of a catalog holds integers");
        Some(Self {
            column,
            key: key_of(value),
            range,
        })
    }

    /// False only when the term cannot be true for `row`. Core tests the rows that it keeps.
    /// The typer gives a scan a typed `=` only for a btree equality (`key_search`), which is
    /// true for two integers only when they are equal.
    /// Example: `a.attrelid = c.oid` skips the pg_attribute rows of the other tables.
    pub(crate) fn may_match(&self, row: &[Value]) -> bool {
        let value = match self.key {
            Key::Value(value) => value,
            Key::NoRow => return false,
            Key::AnyRow => return true,
        };
        match row.get(self.column) {
            Some(Value::Numeric(Numeric::Integer(cell)))
                if (self.range.0..=self.range.1).contains(cell) =>
            {
                *cell == value
            }
            _ => true,
        }
    }
}

/// The rows that a key lookup or a key scan reads for one argument (see [key_of]).
#[derive(Clone, Copy, Debug)]
pub(crate) enum Key {
    /// The rows whose key column has this value.
    Value(i64),
    /// No row: no integer is equal to the value.
    NoRow,
    /// Any row. Core compares each row with the value.
    AnyRow,
}

/// Returns the rows that an `=` on an integer key column can match for `value`.
/// NULL and a real with a fraction match no row. Text or blob can match after core converts
/// it, so it reads all rows. Example: `WHERE oid = NULL` reads no row.
pub(crate) fn key_of(value: &Value) -> Key {
    match value {
        Value::Null => Key::NoRow,
        Value::Numeric(Numeric::Integer(integer)) => Key::Value(*integer),
        Value::Numeric(Numeric::Float(real)) => {
            let real = f64::from(*real);
            // -2^63 and 2^63 are exact as f64. Every real in this range
            // that has no fraction is an i64.
            if real.fract() == 0.0
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&real)
            {
                Key::Value(real as i64)
            } else {
                Key::NoRow
            }
        }
        Value::Text(_) | Value::Blob(_) => Key::AnyRow,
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
