//! The functions of pg_proc whose C code reads the state of the backend:
//! the settings of the session, the search path, the roles and the catalogs
//! of the database.
//!
//! `crate::functions` has no port for them, because a port sees only its
//! arguments and its [crate::functions::Session]. The frontend holds that
//! state, so the code is here. Each function takes its arguments and gives
//! its result in the stored form of the types of its pg_proc row.

use std::sync::Arc;

use crate::functions::arrayfuncs::construct_array;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_NULL_VALUE_NOT_ALLOWED,
    ERRCODE_UNDEFINED_OBJECT,
};
use crate::functions::session::Session;
use turso_core::ast::RelationKind;
use turso_core::dialect::{CallContext, ScalarCode, SequenceFunction, SetRows, TableFunctionCode};
use turso_core::namespace::mangle_name;
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::security::roles::RoleId;
use turso_core::types::Value;
use turso_core::{ast, NamespaceRef, MAIN_DB_ID};
use turso_core::{Connection, IOResult, LimboError, Register, Result, Statement};
use turso_pg_catalog::Oid;
use turso_pg_parser::role_keyword::RoleKeyword;

use crate::catalog::{
    catalog_name_by_oid, current_database_name, pg_get_indexdef, role_name_by_oid, role_oid,
    role_oid_by_name, schema_name_of, sequence_state_query, IndexDefinitionPart,
};
use crate::catalog_functions::{role_keyword_name, table_is_visible};
use crate::classes::{class_catalog, role_has_relation_privilege, ClassCatalog};
use crate::error::{not_supported, sqlstate_error};
use crate::namespace::acl::{
    role_has_schema_privileges, schema_named, schema_of_oid, SchemaPrivilegeQuery,
};
use crate::roles::connection_roles;
use crate::ruleutils::{NamedRelation, PrintMode};
use crate::runtime::ConnectionSession;
use crate::settings::{find_parameter, Parameter, SettingScope};
use turso_pg_catalog::errcodes::{
    ERRCODE_INTERNAL_ERROR, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE, ERRCODE_WRONG_OBJECT_TYPE,
};

/// The oid of the type `name` in pg_type.
const NAMEOID: Oid = 19;

/// The code of the pg_proc row `function`, when it is a function of this
/// module.
pub(crate) fn backend_code(function: Oid) -> Option<Arc<dyn ScalarCode>> {
    let code: BackendFunction = match function {
        89 => version,
        745 => current_user,
        746 => session_user,
        861 => current_database,
        1402 => current_schema,
        1403 => current_schemas,
        1387 | 2508 => get_constraintdef,
        1716 => get_expr,
        2509 => get_expr_ext,
        1642 => get_userbyid,
        1643 => get_indexdef,
        2507 => get_indexdef_ext,
        2077 => show_config_by_name,
        3294 => show_config_by_name_missing_ok,
        2078 => set_config_by_name,
        2079 => pg_table_is_visible,
        2268..=2271 => has_schema_privilege_of_role,
        2272 | 2273 => has_schema_privilege,
        1575 => currval,
        3810 => pg_is_in_recovery,
        _ => return None,
    };
    Some(Arc::new(BackendCode(code)))
}

/// [turso_core::dialect::FunctionProperties::sequence]: the pg_proc rows of
/// nextval and setval, whose code is the engine's code for sequences.
// FIXME(pg-sequence-functions): lastval() (2559) has no code. It reads the
// sequence that the last nextval of the session used (last_used_seq in
// sequence.c), and the session does not keep it. The typer refuses its calls
// with 0A000, as for any function without code.
pub(crate) fn sequence_code(function: Oid) -> Option<SequenceFunction> {
    match function {
        // nextval(regclass)
        1574 => Some(SequenceFunction::NextVal),
        // setval(regclass, bigint) and setval(regclass, bigint, boolean)
        1576 | 1765 => Some(SequenceFunction::SetVal),
        _ => None,
    }
}

/// [turso_core::dialect::DialectTyper::sequence_of]: the sequence that the
/// regclass value `value` names in the relations `classes` of the main
/// database, with the errors of `init_sequence` in sequence.c.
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
            // FIXME(pg-catalog): PostgreSQL fails with the relation kind of
            // the catalog, which pg_class gives; the catalogs that pg_class
            // does not list here have no kind.
            return Err(not_supported(format!(
                "a sequence function on the catalog \"{name}\""
            )));
        }
        // relation_open fails so for an oid of no relation.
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
    // validate_relation_kind with errdetail_relkind_not_supported.
    Err(sqlstate_error(
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("cannot open relation \"{}\"", class.relname),
        Some(format!("This operation is not supported for {kind}.")),
    ))
}

/// `currval(regclass)` (currval_oid in sequence.c): the value that the last
/// nextval of the session gave for the sequence.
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

/// The code of the pg_proc row `function` in FROM, when it is a function of
/// this module that returns one row (a function that returns `record`).
pub(crate) fn backend_row_code(function: Oid) -> Option<Arc<dyn TableFunctionCode>> {
    match function {
        // pg_get_sequence_data(regclass)
        6427 => Some(Arc::new(SequenceData)),
        _ => None,
    }
}

/// `pg_get_sequence_data(regclass)` (sequence.c): `last_value` and
/// `is_called` of the sequence, which pg_dump reads for each sequence. The
/// row is NULL for a relation that is not a sequence, for an oid of no
/// relation, and for a role without the SELECT privilege on the sequence:
/// the function does not fail, so that pg_dump can call it for each row of
/// pg_sequence.
#[derive(Debug)]
struct SequenceData;

impl TableFunctionCode for SequenceData {
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        _definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<SetRows> {
        assert_eq!(columns.len(), 2, "the row is last_value and is_called");
        let conn = context.connection;
        let oid = i64::from(datum::get_oid(&args[0]));
        let schema = conn.current_schema();
        let classes = class_catalog(&schema).expect("a database of the frontend has its relations");
        let sequence = classes.get_by_oid(oid).filter(|class| {
            // pg_class_aclcheck with ACL_SELECT. USAGE, which is enough for
            // currval, is not enough here.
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
}

/// The one row of a call of [SequenceData]. The state of a sequence is in a
/// table of the engine, so a statement of the engine reads it. The statement
/// runs on the connection of the call, in the transaction of the statement
/// that calls the function, and it can wait for IO.
struct SequenceDataRows {
    /// The statement that reads the state. None when the row is NULL, and
    /// after the statement is done.
    statement: Option<Statement>,
    /// The row. None after the iterator gave it.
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

/// A function of this module: the connection and the arguments give the
/// result. The engine does not call a strict function with a NULL argument.
type BackendFunction = fn(&Connection, &[Register]) -> Result<Value>;

struct BackendCode(BackendFunction);

impl std::fmt::Debug for BackendCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BackendCode")
    }
}

impl ScalarCode for BackendCode {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        (self.0)(context.connection, args)
    }
}

/// `version()`. A client can read the version with a pattern such as
/// `^PostgreSQL ([\d.]+)`, so the text starts with the version number. The
/// server_version startup parameter that the server sends has the same
/// version.
fn version(_conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(format!(
        "PostgreSQL {} (Turso v{})",
        turso_pg_catalog::PG_VERSION,
        env!("CARGO_PKG_VERSION")
    )))
}

/// `current_user`: the function that pg_proc has for the keyword.
fn current_user(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(role_keyword_name(
        conn,
        RoleKeyword::CurrentUser,
    )?))
}

/// `session_user`: the function that pg_proc has for the keyword.
fn session_user(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(role_keyword_name(
        conn,
        RoleKeyword::SessionUser,
    )?))
}

/// `current_database()`.
fn current_database(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::text(current_database_name(conn)))
}

/// `pg_is_in_recovery()`: false. PostgreSQL returns RecoveryInProgress(),
/// which is false on a primary. tursopg has no standby and no WAL recovery
/// mode that runs queries, so it is always a primary.
fn pg_is_in_recovery(_conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(datum::bool(false))
}

/// `current_schema()`: the first schema of the search path that exists, or
/// NULL.
fn current_schema(conn: &Connection, _args: &[Register]) -> Result<Value> {
    Ok(crate::session::current_schema(conn).map_or(Value::Null, datum::text))
}

/// `current_schemas(include_implicit)`: the schemas of the search path that
/// exist, as a `name[]`.
fn current_schemas(conn: &Connection, args: &[Register]) -> Result<Value> {
    let include_implicit = datum::get_bool(args[0].get_value());
    let names: Vec<Value> = crate::session::current_schemas(conn, include_implicit)
        .into_iter()
        .map(datum::text)
        .collect();
    construct_array(&names, NAMEOID)
}

/// `pg_get_constraintdef(oid)` and `pg_get_constraintdef(oid, pretty)`.
/// NULL when no constraint has the oid.
fn get_constraintdef(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let mode = PrintMode {
        pretty: args
            .get(1)
            .is_some_and(|pretty| datum::get_bool(pretty.get_value())),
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

/// `pg_get_indexdef(oid)`: NULL when no index has the oid.
fn get_indexdef(conn: &Connection, args: &[Register]) -> Result<Value> {
    let oid = i64::from(datum::get_oid(args[0].get_value()));
    let part = IndexDefinitionPart::Statement;
    Ok(pg_get_indexdef(conn, oid, part, false)?.map_or(Value::Null, datum::text))
}

/// `pg_get_indexdef(oid, column, pretty)`: a column of 0 asks for the whole
/// statement.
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

/// The value of the setting `name`, as SHOW gives it, or None when the
/// session has no such setting.
pub(crate) fn setting(conn: &Connection, name: &str) -> Option<String> {
    match find_parameter(name) {
        Some(Parameter::BuiltIn(parameter)) => Some(parameter.get(conn)),
        Some(Parameter::Custom(name)) => crate::session::custom_parameter(conn, name),
        None => None,
    }
}

/// `set_config(name, value, is_local)`. The function is not strict: a NULL
/// value sets the default, and a NULL `is_local` is false.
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

/// `has_schema_privilege(role, schema, privilege)`: the role and the schema
/// are each a name or an oid.
fn has_schema_privilege_of_role(conn: &Connection, args: &[Register]) -> Result<Value> {
    let role = match args[0].get_value() {
        // As in PostgreSQL, the name is not folded to lowercase, and
        // `public` is PUBLIC.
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

/// Whether the role with the oid `role` has a privilege of `privilege` on
/// `schema`, which is a name or an oid. NULL when no schema has the oid and
/// the role is not a superuser.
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

/// `pg_get_expr(expr, relid)`: the text of an expression of the catalogs.
fn get_expr(conn: &Connection, args: &[Register]) -> Result<Value> {
    get_expr_worker(conn, args[0].get_value(), args[1].get_value(), false)
}

/// `pg_get_expr(expr, relid, pretty)`.
fn get_expr_ext(conn: &Connection, args: &[Register]) -> Result<Value> {
    let pretty = datum::get_bool(args[2].get_value());
    get_expr_worker(conn, args[0].get_value(), args[1].get_value(), pretty)
}

/// `pg_get_expr_worker`. PostgreSQL stores a node tree in `pg_attrdef.adbin`,
/// `pg_constraint.conbin`, `pg_index.indexprs`, `pg_index.indpred` and
/// `pg_policy.polqual`, and deparses it. tursopg stores in `adbin`, in
/// `conbin`, in `indexprs` and in `indpred` a form that names the expression
/// (`crate::catalog::stored_expression_text`,
/// `crate::catalog::index_expression_text`), and prints the expression
/// here. A condition of a policy is stored in the form of
/// `crate::policies`. Any other value is refused. NULL when `relid` is not 0
/// and no relation has it, as `try_relation_open` gives. A column has the
/// name of the column of the relation `relid` at the same position.
fn get_expr_worker(conn: &Connection, expr: &Value, relid: &Value, pretty: bool) -> Result<Value> {
    let stored = datum::get_text(expr);
    let relid = datum::get_oid(relid);
    if relid != 0 && ConnectionSession::of(conn)?.get_rel_name(relid)?.is_none() {
        return Ok(Value::Null);
    }
    let mode = PrintMode {
        pretty,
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
    // The stored form of a condition of a policy names the table of the
    // policy and has the condition.
    let Some(text) = crate::policies::stored_condition_text(conn, stored, mode).transpose()? else {
        // FIXME(pg-ruleutils): PostgreSQL reads any text as a node tree
        // (stringToNode) and prints it. No catalog of tursopg stores a
        // node tree, so a value that is not one of the stored forms is
        // refused.
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "pg_get_expr of this value is not supported",
        ));
    };
    Ok(datum::text(&text))
}
