//! pg_proc functions whose C code reads backend state: session settings, the search path,
//! roles and the database catalogs.
//!
//! A port in `crate::functions` sees only its arguments and its
//! [crate::functions::Session], so these live here, next to that state.

use crate::functions::arrayfuncs::construct_array;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_NULL_VALUE_NOT_ALLOWED,
    ERRCODE_UNDEFINED_OBJECT,
};
use crate::functions::session::CatalogLookup;
use crate::functions::{Port, PortFn};
use turso_core::ast::RelationKind;
use turso_core::dialect::{CallContext, SequenceFunction, TableFuncRows};
use turso_core::namespace::mangle_name;
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::security::roles::RoleId;
use turso_core::types::Value;
use turso_core::{ast, NamespaceRef, MAIN_DB_ID};
use turso_core::{Connection, IOResult, LimboError, Register, Result, Statement, StorageStats};
use turso_pg_catalog::{Oid, MY_DATABASE_ID, UNSHARED_CATALOGS_BYTES};

use crate::catalog::{
    catalog_name_by_oid, current_database_name, database_exists, database_oid_by_name,
    pg_get_indexdef, role_name_by_oid, role_oid, role_oid_by_name, schema_name_of,
    sequence_state_query, IndexDefinitionPart,
};
use crate::catalog_functions::{role_name_in, table_is_visible};
use crate::classes::{class_catalog, role_has_relation_privilege, ClassCatalog};
use crate::error::{not_supported, sqlstate_error};
use crate::namespace::acl::{
    role_has_schema_privileges, schema_named, schema_of_oid, SchemaPrivilegeQuery,
};
use crate::roles::connection_roles;
use crate::ruleutils::{NamedRelation, PrintMode};
use crate::runtime::ConnectionSession;
use crate::settings::{find_parameter, Parameter, SettingScope};
use turso_pg_parser::errcodes::{
    ERRCODE_INTERNAL_ERROR, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE, ERRCODE_UNDEFINED_DATABASE,
    ERRCODE_WRONG_OBJECT_TYPE,
};

/// The oid of the `name` type.
const NAMEOID: Oid = 19;

/// The functions of this module by the C function that their pg_proc row names in `prosrc`.
// FIXME(pg-sequence-functions): lastval() has no code, because the session does not keep the
// last sequence that nextval used. The typer refuses it with 0A000.
pub(crate) const PORTS: &[Port] = &[
    Port::new("current_user", PortFn::Backend(current_user)),
    Port::new("session_user", PortFn::Backend(session_user)),
    Port::new("current_database", PortFn::Backend(current_database)),
    Port::new("current_schema", PortFn::Backend(current_schema)),
    Port::new("current_schemas", PortFn::Backend(current_schemas)),
    Port::new("pg_get_constraintdef", PortFn::Backend(get_constraintdef)),
    Port::new(
        "pg_get_constraintdef_ext",
        PortFn::Backend(get_constraintdef),
    ),
    Port::new("pg_get_expr", PortFn::Backend(get_expr)),
    Port::new("pg_get_expr_ext", PortFn::Backend(get_expr_ext)),
    Port::new("pg_get_userbyid", PortFn::Backend(get_userbyid)),
    Port::new("pg_backend_pid", PortFn::Backend(pg_backend_pid)),
    Port::new("pg_get_indexdef", PortFn::Backend(get_indexdef)),
    Port::new("pg_get_indexdef_ext", PortFn::Backend(get_indexdef_ext)),
    Port::new("show_config_by_name", PortFn::Backend(show_config_by_name)),
    Port::new(
        "show_config_by_name_missing_ok",
        PortFn::Backend(show_config_by_name_missing_ok),
    ),
    Port::new("set_config_by_name", PortFn::Backend(set_config_by_name)),
    Port::new("pg_table_is_visible", PortFn::Backend(pg_table_is_visible)),
    Port::new(
        "has_schema_privilege_name_name",
        PortFn::Backend(has_schema_privilege_of_role),
    ),
    Port::new(
        "has_schema_privilege_name_id",
        PortFn::Backend(has_schema_privilege_of_role),
    ),
    Port::new(
        "has_schema_privilege_id_name",
        PortFn::Backend(has_schema_privilege_of_role),
    ),
    Port::new(
        "has_schema_privilege_id_id",
        PortFn::Backend(has_schema_privilege_of_role),
    ),
    Port::new(
        "has_schema_privilege_name",
        PortFn::Backend(has_schema_privilege),
    ),
    Port::new(
        "has_schema_privilege_id",
        PortFn::Backend(has_schema_privilege),
    ),
    Port::new("currval_oid", PortFn::Backend(currval)),
    Port::new("pg_is_in_recovery", PortFn::Backend(pg_is_in_recovery)),
    Port::new(
        "pg_database_size_oid",
        PortFn::Backend(pg_database_size_oid),
    ),
    Port::new(
        "pg_database_size_name",
        PortFn::Backend(pg_database_size_name),
    ),
    Port::new(
        "pg_get_sequence_data",
        PortFn::BackendRow(pg_get_sequence_data),
    ),
    // Core runs nextval and setval with its own sequence code.
    Port::new("nextval_oid", PortFn::Sequence(SequenceFunction::NextVal)),
    Port::new("setval_oid", PortFn::Sequence(SequenceFunction::SetVal)),
    Port::new("setval3_oid", PortFn::Sequence(SequenceFunction::SetVal)),
];

/// [turso_core::dialect::DialectTyper::sequence_of]: the sequence that the regclass `value`
/// names, with PostgreSQL's errors.
pub(crate) fn sequence_of(
    classes: &ClassCatalog,
    value: &ast::Datum,
) -> Result<(NamespaceRef, String)> {
    let &ast::Datum::Integer(oid) = value else {
        panic!("a regclass constant is an integer, not {value:?}");
    };
    sequence_of_oid(classes, oid)
}

/// See [sequence_of].
fn sequence_of_oid(classes: &ClassCatalog, oid: i64) -> Result<(NamespaceRef, String)> {
    let Some(class) = classes.get_by_oid(oid) else {
        if let Some(name) = catalog_name_by_oid(oid) {
            // FIXME(pg-catalog): PostgreSQL's error names the catalog's relation kind, which we do
            // not have for catalogs that pg_class does not list.
            return Err(not_supported(format!(
                "a sequence function on the catalog \"{name}\""
            )));
        }
        // PostgreSQL's error when no relation has the oid: `SELECT currval(12345)`.
        return Err(sqlstate_error(
            ERRCODE_INTERNAL_ERROR,
            format!("could not open relation with OID {oid}"),
            None,
        ));
    };
    let kind = match class.relkind {
        RelationKind::Sequence => {
            return Ok((
                NamespaceRef {
                    database_id: MAIN_DB_ID,
                    id: class.relnamespace,
                },
                class.relname.clone(),
            ))
        }
        RelationKind::Table => "tables",
        RelationKind::View => "views",
        RelationKind::MaterializedView => "materialized views",
        RelationKind::Index => "indexes",
    };
    Err(sqlstate_error(
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("cannot open relation \"{}\"", class.relname),
        Some(format!("This operation is not supported for {kind}.")),
    ))
}

/// `currval(regclass)`: the value that the session's last nextval returned for the sequence.
fn currval(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let schema = conn.current_schema();
    let classes = class_catalog(&schema).expect("a database of the frontend has its relations");
    let (namespace, name) = sequence_of_oid(classes, oid)?;
    if !conn.may_read_sequence(namespace, &name) {
        return Err(LimboError::PermissionDenied(Box::new(
            PermissionDenied::privilege(Action::Read, Object::Sequence(name)),
        )));
    }
    match conn.get_sequence_currval(MAIN_DB_ID, &mangle_name(namespace.id, &name)) {
        Some(value) => Ok(Value::from_i64(value)),
        None => Err(sqlstate_error(
            ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!("currval of sequence \"{name}\" is not yet defined in this session"),
            None,
        )),
    }
}

/// `pg_get_sequence_data(regclass)`: `last_value` and `is_called`, for pg_dump.
/// Never fails: the row is NULL for a non-sequence, a missing oid, or no SELECT privilege.
fn pg_get_sequence_data(
    context: &CallContext<'_>,
    columns: &[ast::ValueType],
    args: &[Value],
) -> Result<TableFuncRows> {
    assert_eq!(columns.len(), 2, "the row is last_value and is_called");
    let conn = context.connection;
    let oid = i64::from(datum::get_oid(&args[0]));
    let schema = conn.current_schema();
    let classes = class_catalog(&schema).expect("a database of the frontend has its relations");
    let sequence = classes.get_by_oid(oid).filter(|class| {
        // Needs SELECT. USAGE, which is enough for currval, is not enough here.
        class.relkind == RelationKind::Sequence
            && (conn.current_role_is_superuser()
                || role_has_relation_privilege(
                    &schema,
                    class.relnamespace,
                    &class.relname,
                    conn.current_role(),
                    ast::Privilege::Select,
                ))
    });
    let statement = match sequence {
        Some(class) => Some(conn.prepare_internal(sequence_state_query(
            schema_name_of(&schema, class.relnamespace),
            &class.relname,
        ))?),
        None => None,
    };
    Ok(Box::new(SequenceDataRows {
        statement,
        row: Some(vec![Value::Null; 2]),
    }))
}

/// The one row of [pg_get_sequence_data]. The sequence state is in a SQLite table, so an engine
/// statement reads it, in the caller's transaction. It can wait for IO.
struct SequenceDataRows {
    /// None when the row is NULL, and after the statement is done.
    statement: Option<Statement>,
    /// None after the iterator returned it.
    row: Option<Vec<Value>>,
}

impl Iterator for SequenceDataRows {
    type Item = Result<IOResult<Vec<Value>>>;

    fn next(&mut self) -> Option<Self::Item> {
        let row = self.row.as_mut()?;
        if let Some(statement) = self.statement.as_mut() {
            let result = statement.run_with_row_callback_nonblock(|state| {
                row[0] = datum::int64(state.get::<i64>(0)?);
                row[1] = datum::bool(state.get::<i64>(1)? != 0);
                Ok(())
            });
            match result {
                Ok(IOResult::Done(())) => self.statement = None,
                Ok(IOResult::IO(io)) => return Some(Ok(IOResult::IO(io))),
                Err(error) => {
                    self.statement = None;
                    self.row = None;
                    return Some(Err(*error));
                }
            }
        }
        self.row.take().map(|row| Ok(IOResult::Done(row)))
    }
}

/// `current_user`.
pub(crate) fn current_user(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(role_name_in(
        &connection_roles(conn),
        conn.current_role(),
    )?))
}

/// `session_user`.
pub(crate) fn session_user(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(role_name_in(
        &connection_roles(conn),
        conn.session_role(),
    )?))
}

/// `current_database()`.
pub(crate) fn current_database(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(current_database_name(conn)))
}

/// `pg_is_in_recovery()`: always false. We have no standby, so we are always a primary.
fn pg_is_in_recovery(_conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::bool(false))
}

/// `current_schema()`: the first existing schema of the search path, or NULL.
pub(crate) fn current_schema(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(crate::session::current_schema(conn).map_or(Value::Null, datum::text))
}

/// `current_schemas(include_implicit)`: the existing search path schemas, as a `name[]`.
fn current_schemas(conn: &Connection, args: &[Register]) -> Result<Value> {
    let include_implicit = datum::get_bool(args[0].get_value());
    let names: Vec<Value> = crate::session::current_schemas(conn, include_implicit)
        .into_iter()
        .map(datum::text)
        .collect();
    construct_array(&names, NAMEOID)
}

/// `pg_get_constraintdef(oid [, pretty])`. NULL when no constraint has the oid.
fn get_constraintdef(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let mode = PrintMode {
        pretty: args
            .get(1)
            .is_some_and(|pretty| datum::get_bool(pretty.get_value())),
        indent: true,
        relation: NamedRelation::Own,
    };
    Ok(
        crate::constraints::constraint_definition(conn, oid, mode)?
            .map_or(Value::Null, datum::text),
    )
}

/// `pg_get_userbyid(oid)`.
fn get_userbyid(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    Ok(datum::text(
        role_name_by_oid(&connection_roles(conn), oid)
            .unwrap_or_else(|| format!("unknown (OID={oid})")),
    ))
}

/// `pg_backend_pid()` of pgstatfuncs.c.
fn pg_backend_pid(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::int32(
        crate::session::session_state(conn)?.backend_pid(),
    ))
}

/// `pg_get_indexdef(oid)`: NULL when no index has the oid.
fn get_indexdef(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let part = IndexDefinitionPart::Statement;
    Ok(pg_get_indexdef(conn, oid, part, false)?.map_or(Value::Null, datum::text))
}

/// `pg_get_indexdef(oid, column, pretty)`. Column 0 returns the whole CREATE INDEX statement.
fn get_indexdef_ext(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let pretty = datum::get_bool(args[2].get_value());
    let part = match datum::get_int32(args[1].get_value()) {
        0 => IndexDefinitionPart::Statement,
        column => IndexDefinitionPart::Key(i64::from(column)),
    };
    Ok(pg_get_indexdef(conn, oid, part, pretty)?.map_or(Value::Null, datum::text))
}

/// `current_setting(name)`.
fn show_config_by_name(conn: &Connection, args: &[Register]) -> Result<Value> {
    let name = datum::get_text(args[0].get_value());
    setting(conn, name)
        .map(datum::text)
        .ok_or_else(|| unrecognized_parameter(name))
}

/// `current_setting(name, missing_ok)`.
fn show_config_by_name_missing_ok(conn: &Connection, args: &[Register]) -> Result<Value> {
    let name = datum::get_text(args[0].get_value());
    let missing_ok = datum::get_bool(args[1].get_value());
    match setting(conn, name) {
        Some(value) => Ok(datum::text(value)),
        None if missing_ok => Ok(Value::Null),
        None => Err(unrecognized_parameter(name)),
    }
}

/// The setting `name` as SHOW prints it, or None if there is no such setting.
pub(crate) fn setting(conn: &Connection, name: &str) -> Option<String> {
    match find_parameter(name) {
        Some(Parameter::BuiltIn(parameter)) => Some(parameter.get(conn)),
        Some(Parameter::Custom(name)) => crate::session::custom_parameter(conn, name),
        None => None,
    }
}

/// `set_config(name, value, is_local)`. Not strict: a NULL value sets the default, and a
/// NULL `is_local` is false.
fn set_config_by_name(conn: &Connection, args: &[Register]) -> Result<Value> {
    let name = match args[0].get_value() {
        Value::Null => {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "SET requires parameter name",
            ))
        }
        name => datum::get_text(name),
    };
    let parameter = find_parameter(name).ok_or_else(|| unrecognized_parameter(name))?;
    let value = match args[1].get_value() {
        Value::Null => None,
        value => Some(datum::get_text(value)),
    };
    let scope = match args[2].get_value() {
        Value::Null => SettingScope::Session,
        is_local if datum::get_bool(is_local) => SettingScope::Transaction,
        _ => SettingScope::Session,
    };
    let new_value = match parameter {
        Parameter::BuiltIn(parameter) => parameter.set(conn, value, scope)?,
        Parameter::Custom(name) => crate::session::set_custom_parameter(conn, name, value, scope)?,
    };
    Ok(datum::text(new_value))
}

fn unrecognized_parameter(name: &str) -> LimboError {
    ereport(
        ERRCODE_UNDEFINED_OBJECT,
        format!("unrecognized configuration parameter \"{name}\""),
    )
}

/// `pg_table_is_visible(oid)`: NULL when no relation has the oid.
fn pg_table_is_visible(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    Ok(table_is_visible(conn, oid).map_or(Value::Null, datum::bool))
}

/// `has_schema_privilege(role, schema, privilege)`. Role and schema are a name or an oid.
fn has_schema_privilege_of_role(conn: &Connection, args: &[Register]) -> Result<Value> {
    let role = match args[0].get_value() {
        // As in PostgreSQL, the name is not lowercased, and `public` is PUBLIC.
        Value::Text(name) if name.as_str() == "public" => role_oid(RoleId::PUBLIC),
        Value::Text(name) => {
            role_oid_by_name(&connection_roles(conn), name.as_str()).ok_or_else(|| {
                ereport(
                    ERRCODE_UNDEFINED_OBJECT,
                    format!("role \"{}\" does not exist", name.as_str()),
                )
            })?
        }
        oid => i64::from(datum::get_oid(oid)),
    };
    schema_privilege(conn, role, args[1].get_value(), args[2].get_value())
}

/// `has_schema_privilege(schema, privilege)`: the role is the current role.
fn has_schema_privilege(conn: &Connection, args: &[Register]) -> Result<Value> {
    let role = role_oid(conn.current_role());
    schema_privilege(conn, role, args[0].get_value(), args[1].get_value())
}

/// Whether `role` has `privilege` on `schema` (a name or an oid). NULL when no schema has
/// the oid and the role is not a superuser.
fn schema_privilege(
    conn: &Connection,
    role: i64,
    schema: &Value,
    privilege: &Value,
) -> Result<Value> {
    let namespace = match schema {
        Value::Text(name) => Some(schema_named(conn, name.as_str())?),
        oid => schema_of_oid(conn, i64::from(datum::get_oid(oid))),
    };
    let privileges = SchemaPrivilegeQuery::parse(datum::get_text(privilege))?;
    let schema = conn.current_schema();
    Ok(
        role_has_schema_privileges(&schema, namespace, role, &privileges)
            .map_or(Value::Null, datum::bool),
    )
}

/// `pg_get_expr(expr, relid)`.
fn get_expr(conn: &Connection, args: &[Register]) -> Result<Value> {
    get_expr_worker(conn, args[0].get_value(), args[1].get_value(), false)
}

/// `pg_get_expr(expr, relid, pretty)`.
fn get_expr_ext(conn: &Connection, args: &[Register]) -> Result<Value> {
    let pretty = datum::get_bool(args[2].get_value());
    get_expr_worker(conn, args[0].get_value(), args[1].get_value(), pretty)
}

/// Port of `pg_get_expr_worker`. PostgreSQL stores a node tree in `adbin` and prints it.
/// This frontend stores a JSON reference to the expression, such as a column's DEFAULT,
/// and prints that expression. NULL when `relid` is not 0 and no relation has that oid.
fn get_expr_worker(conn: &Connection, expr: &Value, relid: &Value, pretty: bool) -> Result<Value> {
    let stored = datum::get_text(expr);
    let relid = datum::get_oid(relid);
    if relid != 0 && ConnectionSession::of(conn)?.get_rel_name(relid)?.is_none() {
        return Ok(Value::Null);
    }
    let mode = PrintMode {
        pretty,
        indent: true,
        relation: match relid {
            0 => NamedRelation::None,
            relid => NamedRelation::Oid(relid),
        },
    };
    if let Some(printed) = crate::catalog::stored_expression_text(conn, stored, mode) {
        return Ok(datum::text(&printed?));
    }
    if let Some(printed) = crate::catalog::index_expression_text(conn, stored, mode) {
        return Ok(datum::text(&printed?));
    }
    if let Some(printed) = crate::user_types::domain_default_text(conn, stored, mode) {
        return Ok(datum::text(&printed?));
    }
    let Some(text) = crate::policies::stored_condition_text(conn, stored, mode).transpose()? else {
        // FIXME(pg-ruleutils): PostgreSQL parses any text as a node tree. We store no node trees,
        // so a value that is not one of our stored forms is refused.
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "pg_get_expr of this value is not supported",
        ));
    };
    Ok(datum::text(&text))
}

/// `pg_database_size(oid)`.
fn pg_database_size_oid(conn: &Connection, args: &[Register]) -> Result<Value> {
    let database = datum::get_oid(args[0].get_value());

    if !database_exists(conn, database) {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("database with OID {database} does not exist"),
        ));
    }

    calculate_database_size(conn, database)
}

/// `pg_database_size(name)`.
fn pg_database_size_name(conn: &Connection, args: &[Register]) -> Result<Value> {
    let name = datum::get_text(args[0].get_value());
    let database = database_oid_by_name(conn, name).ok_or_else(|| {
        ereport(
            ERRCODE_UNDEFINED_DATABASE,
            format!("database \"{name}\" does not exist"),
        )
    })?;

    calculate_database_size(conn, database)
}

/// `calculate_database_size` of `dbsize.c`, for a database that `pg_database`
/// lists. NULL for a database without storage, which PostgreSQL gives for a
/// database without files.
fn calculate_database_size(conn: &Connection, database: Oid) -> Result<Value> {
    // FIXME(pg-database-acl): PostgreSQL refuses a role that has no CONNECT
    // privilege on the database and is not a member of pg_read_all_stats. No
    // statement changes the privileges on a database here, and the built-in
    // ones give CONNECT to PUBLIC, so no role is refused. A check of
    // pg_database.datacl replaces this when GRANT ... ON DATABASE exists.
    if database != MY_DATABASE_ID {
        // template0 and template1 are only rows of pg_database: they have no
        // storage.
        return Ok(Value::Null);
    }

    let stats = conn
        .storage_stats_without_io()?
        .ok_or_else(|| not_supported("pg_database_size of a database that is not in MVCC mode"))?;
    let size = i64::try_from(database_size(&stats))
        .expect("the pages have at most 2^48 bytes, and no disk holds a log near 2^63 bytes");

    Ok(datum::int64(size))
}

/// The size in bytes that `pg_database_size` gives for the database with the
/// storage counts `stats`:
///
/// - The pages in use. The free pages do not count, because the database uses
///   them again before it grows.
/// - The logical log, which holds the committed changes until a checkpoint has
///   copied them into pages.
/// - The built-in rows of the system catalogs, which PostgreSQL counts too.
///   They are in the binary and not in the pages, so this adds the size that
///   they would have in a database file. The catalogs that all databases of a
///   server share do not count.
///
/// An embedder that reads the counts with [`Connection::storage_stats`] gets
/// the same size from them.
pub fn database_size(stats: &StorageStats) -> u64 {
    stats.used_bytes() + stats.logical_log_bytes() + UNSHARED_CATALOGS_BYTES
}
