use crate::acl::{acl_role_name, Privileges as AclPrivileges};
use crate::catalog::{
    regclass_text, role_name_by_oid, role_oid, role_oid_by_name, IndexDefinitionPart,
};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::namespace::acl::{
    role_has_schema_privileges, schema_named, schema_of_oid, SchemaPrivilegeQuery,
};
use crate::pg_type::StoredInterval;
use crate::pg_type::{
    built_in_type_named, char_text, lookup_type_name, regtype_text, type_input, NamedTypeKind,
};
use crate::settings::{find_parameter, Parameter, SettingScope};
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use turso_core::native_ext::{FunctionArity, ReturnType, ScalarCall, ScalarFunction, ScalarReturn};
use turso_core::security::roles::RoleId;

use crate::roles::{connection_roles, RoleCatalog};
use turso_core::dialect::ScalarFuncContext;
use turso_core::types::{IOResultOr, TextOutput};
use turso_core::{
    Connection, Decimal, ExternalFunc, IOResult, LimboError, Numeric, OpenOptions, Register,
    Result, Value, WallClockInstant,
};
use turso_pg_catalog::errcodes::{
    ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INTERNAL_ERROR,
    ERRCODE_INVALID_ESCAPE_SEQUENCE, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE, ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
    ERRCODE_STATEMENT_TOO_COMPLEX, ERRCODE_UNDEFINED_FUNCTION, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_UNTRANSLATABLE_CHARACTER,
};
pub(crate) use turso_pg_catalog::{float4_text, float8_text, float_numeric_text};
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::role_keyword::RoleKeyword;

/// Registers one native scalar function per name. Each body is a Rust
/// expression that can use `?`. The planner reads the SQL return type from the
/// Rust type of the body (see `ScalarReturn`), so it cannot drift from what
/// the body returns.
macro_rules! scalar_functions {
    ($options:expr, |$context:ident, $connection:ident, $args:ident| {
        $($($name:literal)|+ ($arity:expr, $deterministic:expr) => $body:expr,)*
    }) => {{
        let mut options = $options;
        $($(
            #[allow(unused_variables)]
            let step = |$context: &ScalarFuncContext<'_>, $args: &[Register]| -> Result<_> {
                let $connection = $context.connection;
                Ok($body)
            };
            options = options.extension_function(pg_scalar_function(
                $name,
                $arity,
                $deterministic,
                step,
            ));
        )+)*
        options
    }};
}

pub(crate) fn register_functions(options: OpenOptions) -> OpenOptions {
    let options = register_scalar_functions(options);
    let options = options.extension_function(resolved_function(
        "has_schema_privilege",
        FunctionArity::OneOf(&[2, 3]),
        false,
    ));
    let options = crate::pg_type::register_integer_operator_functions(options);
    let options = crate::pg_type::register_integer_cast_functions(options);
    let options = crate::pg_type::register_integer_comparison_functions(options);
    let options = crate::pg_type::register_float_operator_functions(options);
    let options = crate::pg_type::register_numeric_operator_functions(options);
    let options = crate::pg_type::register_date_operator_functions(options);
    let options = crate::pg_type::register_datetime_functions(options);
    let options = crate::pg_type::register_number_format_functions(options);
    let options = crate::pg_type::register_interval_operator_functions(options);
    let options = crate::pg_type::register_interval_aggregates(options);
    let options = crate::proc_functions::register_proc_functions(options);
    let options = crate::pg_type::register_bytea_functions(options);
    let options = crate::text_functions::register_text_functions(options);
    let options = crate::pg_type::register_network_functions(options);
    options
        .extension_function(
            pg_scalar_function(
                "array_to_json",
                FunctionArity::OneOf(&[1, 2]),
                true,
                |context, args| exec_array_to_json(context.connection, args),
            )
            .receiving_argument_types(),
        )
        // FIXME(pg-catalog): `taking_records` on to_json, to_jsonb and
        // row_to_json hand-codes that a row matches their proargtypes in
        // pg_proc: (anyelement) for to_json and to_jsonb, and (record) and
        // (record, boolean) for row_to_json. Function resolution in pg_proc
        // replaces it.
        .extension_function(
            pg_scalar_function("to_json", FunctionArity::Exact(1), true, |context, args| {
                exec_to_json(context.connection, args)
            })
            .receiving_argument_types()
            .taking_records(),
        )
        .extension_function(
            pg_scalar_function(
                "to_jsonb",
                FunctionArity::Exact(1),
                true,
                |context, args| exec_to_jsonb(context.connection, args),
            )
            .receiving_argument_types()
            .taking_records(),
        )
        .extension_function(
            pg_scalar_function(
                "row_to_json",
                FunctionArity::OneOf(&[1, 2]),
                true,
                |context, args| exec_row_to_json(context.connection, args),
            )
            .receiving_argument_types()
            .taking_records(),
        )
        // `->`, `#>` and jsonb_extract_path() give a value of the type of the
        // document, json or jsonb, so that to_json() and the casts of jsonb
        // read it as that type.
        .extension_function(
            pg_scalar_function("jsonb_field", FunctionArity::Exact(2), true, |_, args| {
                Ok(exec_jsonb_field(args[0].get_value(), args[1].get_value())?.into_value())
            })
            .returning_argument_type(0),
        )
        .extension_function(
            pg_scalar_function(
                "jsonb_extract_path",
                FunctionArity::Variadic,
                true,
                |_, args| Ok(exec_jsonb_extract_path(args)?.into_value()),
            )
            .returning_argument_type(0),
        )
        .extension_function(
            pg_scalar_function(
                "jsonb_extract_path_op",
                FunctionArity::Exact(2),
                true,
                |_, args| {
                    Ok(
                        exec_jsonb_extract_path_op(args[0].get_value(), args[1].get_value())?
                            .into_value(),
                    )
                },
            )
            .returning_argument_type(0),
        )
        .extension_function(pg_scalar_function(
            "age",
            FunctionArity::OneOf(&[1, 2]),
            false,
            exec_age,
        ))
}

/// `age(first, second)`, and `age(second)` as the age at midnight today. The
/// arguments are stored timestamps: `choose_function` casts a date and a
/// literal to one.
fn exec_age(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<StoredInterval>> {
    let operand = |index: usize| match args[index].get_value() {
        Value::Null => Ok(None),
        Value::Numeric(Numeric::Integer(micros)) => Ok(Some(*micros)),
        other => Err(LimboError::InternalError(format!(
            "{other} is not a timestamp"
        ))),
    };
    let (first, second) = if args.len() == 2 {
        (operand(0)?, operand(1)?)
    } else {
        let today = context.statement_times().transaction;
        let micros = crate::pg_type::timestamp_from_unix(today.secs, i64::from(today.micros));
        let midnight = crate::pg_type::truncate_timestamp(DatetimeUnit::Day, micros)?;
        (midnight, operand(0)?)
    };
    let (Some(first), Some(second)) = (first, second) else {
        return Ok(None);
    };
    crate::pg_type::timestamp_age(first, second).map(|age| Some(StoredInterval(age.to_value())))
}

fn register_scalar_functions(options: OpenOptions) -> OpenOptions {
    scalar_functions!(options, |context, connection, args| {
        "acldefault"(FunctionArity::Exact(2), true) => exec_acl_default(connection, args)?,
        "pg_get_userbyid"(FunctionArity::Exact(1), false) => {
            oid_arg(args, 0)?.map(|oid| exec_pg_get_user_by_id(connection, oid))
        },
        "pg_table_is_visible"(FunctionArity::Exact(1), false) => {
            oid_arg(args, 0)?.and_then(|oid| exec_pg_table_is_visible(connection, oid))
        },
        "pg_function_is_visible" | "pg_type_is_visible"(
            FunctionArity::Exact(1), true
        ) => oid_arg(args, 0)?.map(exec_pg_is_visible),
        "pg_encoding_to_char"(FunctionArity::Exact(1), true) => {
            exec_pg_encoding_to_char(int_arg(args, 0, 0))
        },
        "pg_get_function_result"
        | "pg_get_function_arguments"
        | "pg_get_statisticsobjdef_columns"(FunctionArity::Exact(1), true) => None::<String>,
        "pg_relation_is_publishable"(FunctionArity::Exact(1), true) => None::<Boolean>,
        "quote_ident"(FunctionArity::Exact(1), true) => match args[0].get_value() {
            Value::Null => None,
            _ => Some(turso_pg_parser::quote_identifier(&text_arg(args, 0))),
        },
        "quote_literal"(FunctionArity::Exact(1), true) => {
            exec_quote_literal(args[0].get_value())
        },
        "json_strip_nulls"(FunctionArity::Exact(1), true) => {
            exec_json_strip_nulls(args[0].get_value())?
        },
        "jsonb_field_text"(FunctionArity::Exact(2), true) => {
            exec_jsonb_field_text(args[0].get_value(), args[1].get_value())?
        },
        "jsonb_delete"(FunctionArity::Exact(2), true) => exec_jsonb_delete(&args[0], &args[1])?,
        "jsonb_contains"(FunctionArity::Exact(2), true) => {
            exec_jsonb_contains(args[0].get_value(), args[1].get_value())?
        },
        "jsonb_extract_path_text"(FunctionArity::Variadic, true) => {
            exec_jsonb_extract_path_text(args)?
        },
        "jsonb_extract_path_text_op"(FunctionArity::Exact(2), true) => {
            exec_jsonb_extract_path_text_op(args[0].get_value(), args[1].get_value())?
        },
        "jsonb_exists"(FunctionArity::Exact(2), true) => {
            exec_jsonb_exists(args[0].get_value(), args[1].get_value())?
        },
        "jsonb_exists_any"(FunctionArity::Exact(2), true) => {
            exec_jsonb_exists_keys(args[0].get_value(), args[1].get_value(), false)?
        },
        "jsonb_exists_all"(FunctionArity::Exact(2), true) => {
            exec_jsonb_exists_keys(args[0].get_value(), args[1].get_value(), true)?
        },
        "varchar"(FunctionArity::Exact(3), true) => crate::pg_type::length_coercion_function(
            crate::pg_type::varchar_length_coercion,
            args,
        )?,
        "numeric"(FunctionArity::Exact(2), true) => match (args[0].get_value(), args[1].get_value().as_int()) {
            (Value::Null, _) | (_, None) => Value::Null,
            (value, Some(typmod)) => crate::pg_type::numeric_modifier_coercion(value, typmod)?,
        },
        "bpchar"(FunctionArity::Exact(3), true) => crate::pg_type::length_coercion_function(
            crate::pg_type::bpchar_length_coercion,
            args,
        )?,
        "format_type"(FunctionArity::OneOf(&[1, 2]), true) => oid_arg(args, 0)?
            .map(|type_oid| format_type_in(connection, type_oid, typmod_arg(args, 1))),
        "pg_get_constraintdef"(FunctionArity::OneOf(&[1, 2]), false) => oid_arg(args, 0)?
            .and_then(|oid| crate::constraints::constraint_definition(connection, oid)),
        "pg_get_indexdef"(FunctionArity::OneOf(&[1, 3]), false) => {
            exec_pg_get_indexdef(connection, args)?
        },
        "pg_get_indexdef_ext"(FunctionArity::Exact(3), false) => {
            exec_pg_get_indexdef(connection, args)?
        },
        "pg_get_triggerdef"(FunctionArity::OneOf(&[1, 2]), false) => {
            exec_pg_get_triggerdef(connection, args)?
        },
        "pg_get_expr"(FunctionArity::OneOf(&[2, 3]), true) => exec_pg_get_expr(connection, args)?,
        "pg_input_is_valid"(FunctionArity::Exact(2), true) => {
            exec_pg_input_is_valid(connection, args[0].get_value(), args[1].get_value())?
        },
        "int8_out_of_range"(FunctionArity::Exact(0), false) => Err::<i64, _>(sqlstate_error(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "bigint out of range", None,
        ))?,
        "pg_cast"(FunctionArity::OneOf(&[3, 5]), true) => crate::cast_planning::exec_pg_cast(connection, args)?,
        "textlike"(FunctionArity::Exact(2), true) => exec_textlike(args, false)?,
        "~~*"(FunctionArity::Exact(2), true) => exec_textlike(args, true)?,
        "like_escape"(FunctionArity::Exact(2), true) => exec_like_escape(args)?,
        "similar_to_escape"(FunctionArity::OneOf(&[1, 2]), true) => exec_similar_to_escape(args)?,
        "booleq"(FunctionArity::Exact(2), true) => Boolean(args[0].get_value() == args[1].get_value()),
        "boolne"(FunctionArity::Exact(2), true) => Boolean(args[0].get_value() != args[1].get_value()),
        "set_config"(FunctionArity::Exact(3), false) => exec_set_config(connection, args)?,
        "current_setting"(FunctionArity::OneOf(&[1, 2]), false) => {
            exec_current_setting(connection, args)?
        },
        "version"(FunctionArity::Exact(0), true) => exec_version(),
        "current_database"(FunctionArity::Exact(0), false) => {
            crate::catalog::db_name_from_path(connection.db_file_path())
        },
        "current_schema"(FunctionArity::Exact(0), true) => {
            crate::session::current_schema(connection)
        },
        "current_schemas"(FunctionArity::Exact(1), false) => {
            exec_current_schemas(connection, args[0].get_value())?
        },
        "has_schema_privilege_name_name"(FunctionArity::Exact(3), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "has_schema_privilege_name_id"(FunctionArity::Exact(3), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "has_schema_privilege_id_name"(FunctionArity::Exact(3), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "has_schema_privilege_id_id"(FunctionArity::Exact(3), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "has_schema_privilege_name"(FunctionArity::Exact(2), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "has_schema_privilege_id"(FunctionArity::Exact(2), false) => {
            exec_has_schema_privilege(connection, args)?
        },
        "current_user"(FunctionArity::Exact(0), false) => {
            role_keyword_name(connection, RoleKeyword::CurrentUser)?
        },
        "session_user"(FunctionArity::Exact(0), false) => {
            role_keyword_name(connection, RoleKeyword::SessionUser)?
        },
        "pg_backend_pid"(FunctionArity::Exact(0), true) => std::process::id() as i64,
        // Temporary pg_dump compatibility: true, not the actual recovery state.
        "pg_is_in_recovery"(FunctionArity::Exact(0), false) => Boolean(true),
        "pg_lock_access_share"(FunctionArity::Exact(0), false) => {
            if connection.get_auto_commit() {
                return Err(LimboError::InvalidArgument(
                    "LOCK TABLE can only be used in transaction blocks".to_string(),
                ));
            }
            0i64
        },
        "pg_limit_value"(FunctionArity::Exact(2), true) => exec_pg_limit_value(args)?,
        // A double precision number in [0, 1), unlike SQLite's random integer.
        "random"(FunctionArity::Exact(0), false) => {
            exec_random(connection.get_pager().io.generate_random_number())
        },
        "gen_random_uuid"(FunctionArity::Exact(0), false) => {
            let io = &connection.get_pager().io;
            Uuid(crate::pg_type::random_uuid(
                io.generate_random_number(),
                io.generate_random_number(),
            ))
        },
        // The time the transaction started, or the statement outside a
        // transaction.
        "now" | "transaction_timestamp"(FunctionArity::Exact(0), false) => {
            timestamptz_at(context.statement_times().transaction)
        },
        // `timezone(zone, timestamp)`, which is `timestamp AT TIME ZONE zone`.
        "timestamp_zone"(FunctionArity::Exact(2), true) => {
            exec_zone(args, crate::pg_type::timestamp_at_zone)?.map(Timestamptz)
        },
        // `timezone(zone, timestamptz)`, which is `timestamptz AT TIME ZONE zone`.
        "timestamptz_zone"(FunctionArity::Exact(2), true) => {
            exec_zone(args, crate::pg_type::timestamptz_at_zone)?.map(Timestamp)
        },
        "statement_timestamp"(FunctionArity::Exact(0), false) => {
            timestamptz_at(context.statement_times().statement)
        },
        // The clock at each call.
        "clock_timestamp"(FunctionArity::Exact(0), false) => {
            timestamptz_at(context.current_time())
        },
    })
}

/// The result of a function of a zone and a stored timestamp, or `None` when
/// either is NULL.
fn exec_zone(args: &[Register], convert: fn(i64, &str) -> Result<i64>) -> Result<Option<i64>> {
    let (Value::Text(zone), Value::Numeric(Numeric::Integer(stored))) =
        (args[0].get_value(), args[1].get_value())
    else {
        return Ok(None);
    };
    convert(*stored, zone.as_str()).map(Some)
}

/// The timestamptz of `instant`, a reading of the system clock, with
/// microseconds as PostgreSQL keeps them.
fn timestamptz_at(instant: WallClockInstant) -> Timestamptz {
    Timestamptz(crate::pg_type::timestamp_from_unix(
        instant.secs,
        i64::from(instant.micros),
    ))
}

pub(crate) fn pg_scalar_function<O: ScalarReturn + 'static>(
    name: &'static str,
    arity: FunctionArity,
    deterministic: bool,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>,
) -> ExternalFunc {
    native_scalar_function(name, arity, deterministic, step, true)
}

/// The public name of a function that the resolver chooses the row of. The
/// engine looks up the name and the number of arguments when it binds a
/// statement, and the resolver then renames the call to the `prosrc` of its
/// row, so this function runs only for a call that the resolver did not choose.
pub(crate) fn resolved_function(
    name: &'static str,
    arity: FunctionArity,
    deterministic: bool,
) -> ExternalFunc {
    native_scalar_function(name, arity, deterministic, not_resolved, false)
}

fn not_resolved(_: &ScalarFuncContext<'_>, _: &[Register]) -> Result<Value> {
    Err(LimboError::InternalError(
        "the call was not resolved to a row of pg_proc".to_string(),
    ))
}

/// The value and the format of a call of `to_char`, which is strict: `None`
/// when an argument is NULL.
pub(crate) fn to_char_arguments(args: &[Register]) -> Result<Option<(&Value, &str)>> {
    let (value, format) = (args[0].get_value(), args[1].get_value());
    match (value, format) {
        (Value::Null, _) | (_, Value::Null) => Ok(None),
        (value, Value::Text(format)) => Ok(Some((value, format.as_str()))),
        (_, other) => Err(LimboError::InternalError(format!(
            "to_char got {other}, which is not a format"
        ))),
    }
}

/// A PostgreSQL function that takes the stored form of a registered type, a
/// numeric included. A blob argument reaches the function whatever it holds.
pub(crate) fn pg_stored_value_function<O: ScalarReturn + 'static>(
    name: &'static str,
    arity: FunctionArity,
    deterministic: bool,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>,
) -> ExternalFunc {
    native_scalar_function(name, arity, deterministic, step, false)
}

fn native_scalar_function<O: ScalarReturn + 'static>(
    name: &'static str,
    arity: FunctionArity,
    deterministic: bool,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>,
    rejects_stored_numeric: bool,
) -> ExternalFunc {
    assert!(
        crate::procs::may_register(name),
        "{name} is not a resolved function. Add its rows of pg_proc to PROCS and resolve it; see procs.rs"
    );
    ExternalFunc::new_native_scalar(
        name.to_string(),
        arity,
        deterministic,
        PgScalarFunction {
            name,
            step,
            rejects_stored_numeric,
        },
    )
    .expect("PostgreSQL function declarations have valid argument counts")
}

/// A PostgreSQL function that computes its result without I/O.
struct PgScalarFunction<O> {
    name: &'static str,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<O>,
    rejects_stored_numeric: bool,
}

impl<O> fmt::Debug for PgScalarFunction<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PgScalarFunction").field(&self.name).finish()
    }
}

impl<O: ScalarReturn + 'static> ScalarFunction for PgScalarFunction<O> {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(Self {
            name: self.name,
            step: self.step,
            rejects_stored_numeric: self.rejects_stored_numeric,
        })
    }
}

impl<O: ScalarReturn + 'static> ScalarCall for PgScalarFunction<O> {
    type Output = O;

    fn step(&mut self, context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<O> {
        if self.rejects_stored_numeric {
            crate::function_choice::reject_stored_numeric(self.name, args)?;
        }
        Ok(IOResult::Done((self.step)(context, args)?))
    }
}

/// A `numeric` in its stored form.
pub(crate) struct StoredNumeric(pub(crate) Value);

impl ScalarReturn for StoredNumeric {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("numeric"));

    fn into_value(self) -> Value {
        self.0
    }
}

/// A `timestamp` value in its stored form, the microseconds since 2000-01-01.
pub(crate) struct Timestamp(pub(crate) i64);

impl ScalarReturn for Timestamp {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("timestamp"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0)
    }
}

/// A `timestamptz` value in its stored form, the microseconds since
/// 2000-01-01. Returning one gives the function the type `timestamptz`, so
/// `now() + 1` is an error as in PostgreSQL.
pub(crate) struct Timestamptz(pub(crate) i64);

impl ScalarReturn for Timestamptz {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("timestamptz"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0)
    }
}

/// A `json` value in its text form. Returning one gives the function the type
/// `json`, as in PostgreSQL, instead of text.
struct Json(String);

impl ScalarReturn for Json {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("json"));

    fn into_value(self) -> Value {
        Value::build_text(self.0)
    }
}

/// A `jsonb` value in its text form. Returning one gives the function the
/// type `jsonb`, as in PostgreSQL, instead of text.
struct Jsonb(String);

impl ScalarReturn for Jsonb {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("jsonb"));

    fn into_value(self) -> Value {
        Value::build_text(self.0)
    }
}

/// A `boolean` value. Its stored form is the integer 0 or 1, so a function can
/// return it directly. Returning one gives the function the type `boolean`, as
/// in PostgreSQL, instead of integer.
pub(crate) struct Boolean(pub(crate) bool);

impl ScalarReturn for Boolean {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("boolean"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0 as i64)
    }
}

/// A `uuid` value as its 16 bytes.
struct Uuid([u8; 16]);

impl ScalarReturn for Uuid {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("uuid"));

    fn into_value(self) -> Value {
        Value::from_slice(&self.0).expect("16 bytes fit in memory")
    }
}

/// `has_schema_privilege([role,] schema, privilege)`, with each of the six
/// forms of PostgreSQL: the role and the schema are each a name or an oid,
/// and without the role it is the current role. NULL when an argument is
/// NULL, or when no schema has the oid and the role is not a superuser.
fn exec_has_schema_privilege(conn: &Connection, args: &[Register]) -> Result<Option<Boolean>> {
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let (role, schema, privilege) = match args {
        [schema, privilege] => (role_oid(conn.current_role()), schema, privilege),
        [role, schema, privilege] => (
            role_oid_of_argument(conn, role.get_value())?,
            schema,
            privilege,
        ),
        _ => unreachable!("has_schema_privilege takes 2 or 3 arguments"),
    };
    let namespace = match schema.get_value() {
        Value::Text(name) => Some(schema_named(conn, name.as_str())?),
        value => schema_of_oid(conn, oid_value(value)?),
    };
    let privileges = SchemaPrivilegeQuery::parse(&privilege.get_value().to_string())?;
    let schema = conn.current_schema();
    Ok(role_has_schema_privileges(&schema, namespace, role, &privileges).map(Boolean))
}

/// The oid of the role that an argument of a has_*_privilege function
/// names: an oid, or a role name, where `public` is PUBLIC. As in
/// PostgreSQL, the name is not folded to lowercase.
fn role_oid_of_argument(conn: &Connection, value: &Value) -> Result<i64> {
    let Value::Text(name) = value else {
        return oid_value(value);
    };
    if name.as_str() == "public" {
        return Ok(role_oid(RoleId::PUBLIC));
    }
    role_oid_by_name(&connection_roles(conn), name.as_str()).ok_or_else(|| {
        sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!("role \"{}\" does not exist", name.as_str()),
            None,
        )
    })
}

fn oid_value(value: &Value) -> Result<i64> {
    value.as_int().ok_or_else(|| {
        LimboError::ConversionError(format!("invalid input syntax for type oid: \"{value}\""))
    })
}

fn exec_current_schemas(conn: &Connection, argument: &Value) -> Result<Option<String>> {
    let include_implicit = match argument {
        Value::Null => return Ok(None),
        Value::Text(text) => parse_pg_bool(text.as_str()).ok_or_else(|| {
            sqlstate_error(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type boolean: \"{}\"",
                    text.as_str()
                ),
                None,
            )
        })?,
        value => match value.as_int() {
            Some(0) => false,
            Some(1) => true,
            _ => {
                return Err(undefined_function(
                    "current_schemas",
                    &[pg_type_name(value)],
                ))
            }
        },
    };
    let schemas = crate::session::current_schemas(conn, include_implicit);
    let mut result = String::from("{");
    for (i, schema) in schemas.iter().enumerate() {
        if i > 0 {
            result.push(',');
        }
        let quoted = schema.is_empty()
            || schema.eq_ignore_ascii_case("null")
            || schema
                .chars()
                .any(|c| c.is_ascii_whitespace() || matches!(c, ',' | '{' | '}' | '"' | '\\'));
        if quoted {
            result.push('"');
        }
        for c in schema.chars() {
            if matches!(c, '"' | '\\') {
                result.push('\\');
            }
            result.push(c);
        }
        if quoted {
            result.push('"');
        }
    }
    result.push('}');
    Ok(Some(result))
}

fn exec_acl_default(conn: &Connection, args: &[Register]) -> Result<Option<String>> {
    if matches!(args[0].get_value(), Value::Null) || matches!(args[1].get_value(), Value::Null) {
        return Ok(None);
    }

    let kind_code = match args[0].get_value() {
        Value::Text(value) => value.as_str().to_string(),
        Value::Numeric(Numeric::Integer(byte)) => {
            u8::try_from(*byte).map(char_text).unwrap_or_default()
        }
        _ => String::new(),
    };
    let owner = args[1].get_value().as_int().ok_or_else(|| {
        LimboError::InvalidArgument("acldefault owner must be an OID".to_string())
    })?;
    if !(0..=u32::MAX as i64).contains(&owner) {
        return Err(LimboError::InvalidArgument(
            "acldefault owner must be an OID".to_string(),
        ));
    }
    let kind = kind_code
        .get(..1)
        .unwrap_or("")
        .parse::<AclObjectKind>()
        // PostgreSQL raises this error with elog(), which gives SQLSTATE XX000.
        .map_err(|_| {
            sqlstate_error(
                ERRCODE_INTERNAL_ERROR,
                format!("unrecognized object type abbreviation: {kind_code}"),
                None,
            )
        })?;
    let (public_privileges, owner_privileges) = kind.default_privileges();

    let role = acl_role_name(
        &role_name_by_oid(&connection_roles(conn), owner).unwrap_or_else(|| owner.to_string()),
    );
    let mut entries = Vec::with_capacity(2);
    if !public_privileges.is_empty() {
        entries.push(format!("={public_privileges}/{role}"));
    }
    if !owner_privileges.is_empty() {
        let grantee = if owner == 0 { "" } else { &role };
        entries.push(format!("{grantee}={owner_privileges}/{role}"));
    }
    Ok(Some(turso_core::text_array_literal(
        entries.iter().map(String::as_str),
    )))
}

#[derive(strum::EnumString)]
enum AclObjectKind {
    #[strum(serialize = "c")]
    Column,
    #[strum(serialize = "r")]
    Table,
    #[strum(serialize = "s")]
    Sequence,
    #[strum(serialize = "d")]
    Database,
    #[strum(serialize = "f")]
    Function,
    #[strum(serialize = "l")]
    Language,
    #[strum(serialize = "L")]
    LargeObject,
    #[strum(serialize = "n")]
    Schema,
    #[strum(serialize = "p")]
    Parameter,
    #[strum(serialize = "t")]
    Tablespace,
    #[strum(serialize = "F")]
    ForeignDataWrapper,
    #[strum(serialize = "S")]
    ForeignServer,
    #[strum(serialize = "T")]
    Type,
}

impl AclObjectKind {
    fn default_privileges(&self) -> (AclPrivileges, AclPrivileges) {
        let no_privileges = AclPrivileges::empty();
        match self {
            Self::Column => (no_privileges, no_privileges),
            Self::Table => (no_privileges, AclPrivileges::RELATION),
            Self::Sequence => (no_privileges, AclPrivileges::SEQUENCE),
            Self::Database => (
                AclPrivileges::TEMPORARY | AclPrivileges::CONNECT,
                AclPrivileges::CREATE | AclPrivileges::TEMPORARY | AclPrivileges::CONNECT,
            ),
            Self::Function => (AclPrivileges::EXECUTE, AclPrivileges::EXECUTE),
            Self::Language => (AclPrivileges::USAGE, AclPrivileges::USAGE),
            Self::LargeObject => (no_privileges, AclPrivileges::SELECT | AclPrivileges::UPDATE),
            Self::Schema => (no_privileges, AclPrivileges::USAGE | AclPrivileges::CREATE),
            Self::Parameter => (
                no_privileges,
                AclPrivileges::SET | AclPrivileges::ALTER_SYSTEM,
            ),
            Self::Tablespace => (no_privileges, AclPrivileges::CREATE),
            Self::ForeignDataWrapper | Self::ForeignServer => (no_privileges, AclPrivileges::USAGE),
            Self::Type => (AclPrivileges::USAGE, AclPrivileges::USAGE),
        }
    }
}

fn int_arg(args: &[Register], i: usize, default: i64) -> i64 {
    args.get(i)
        .and_then(|arg| arg.get_value().as_int())
        .unwrap_or(default)
}

/// The type modifier that `format_type` is given: `None` when the call leaves
/// it out or gives NULL, as PostgreSQL treats a modifier that is not given.
fn typmod_arg(args: &[Register], i: usize) -> Option<i64> {
    match args.get(i).map(Register::get_value) {
        None | Some(Value::Null) => None,
        Some(_) => Some(int_arg(args, i, -1)),
    }
}

fn oid_arg(args: &[Register], i: usize) -> Result<Option<i64>> {
    let value = args[i].get_value();
    match value {
        Value::Null => Ok(None),
        Value::Text(text) => Ok(crate::pg_type::oid_input(text.as_str())?.as_int()),
        value => value.as_int().map(Some).ok_or_else(|| {
            LimboError::ConversionError(format!("invalid input syntax for type oid: \"{value}\""))
        }),
    }
}

fn text_arg(args: &[Register], i: usize) -> String {
    match args.get(i).map(Register::get_value) {
        Some(Value::Text(t)) => t.as_str().to_string(),
        _ => String::new(),
    }
}

fn exec_set_config(conn: &Connection, args: &[Register]) -> Result<String> {
    let name = match args[0].get_value() {
        Value::Text(name) => name.as_str(),
        Value::Null => {
            return Err(LimboError::InvalidArgument(
                "SET requires parameter name".to_string(),
            ));
        }
        _ => {
            return Err(LimboError::InvalidArgument(
                "set_config requires a text parameter name".to_string(),
            ));
        }
    };
    let parameter = find_parameter(name).ok_or_else(|| unrecognized_parameter(name))?;
    let value = match args[1].get_value() {
        Value::Text(value) => Some(value.as_str()),
        Value::Null => None,
        _ => {
            return Err(LimboError::InvalidArgument(
                "set_config requires a text value".to_string(),
            ));
        }
    };
    let scope = match args[2].get_value() {
        Value::Null => SettingScope::Session,
        value => match value.as_int() {
            Some(0) => SettingScope::Session,
            Some(1) => SettingScope::Transaction,
            _ => {
                return Err(LimboError::InvalidArgument(
                    "set_config requires a boolean".to_string(),
                ));
            }
        },
    };
    match parameter {
        Parameter::BuiltIn(parameter) => parameter.set(conn, value, scope),
        Parameter::Custom(name) => crate::session::set_custom_parameter(conn, name, value, scope),
    }
}

fn exec_current_setting(conn: &Connection, args: &[Register]) -> Result<Option<String>> {
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let Value::Text(name) = args[0].get_value() else {
        let mut arg_types = vec![pg_type_name(args[0].get_value())];
        arg_types.extend(args[1..].iter().map(|_| "boolean"));
        return Err(undefined_function("current_setting", &arg_types));
    };
    let name = name.as_str();
    let missing_ok = match args.get(1).map(Register::get_value) {
        None => false,
        Some(Value::Text(text)) => parse_pg_bool(text.as_str()).ok_or_else(|| {
            sqlstate_error(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type boolean: \"{}\"",
                    text.as_str()
                ),
                None,
            )
        })?,
        Some(value) => match value.as_int() {
            Some(0) => false,
            Some(1) => true,
            _ => {
                return Err(LimboError::InvalidArgument(
                    "current_setting requires a boolean".to_string(),
                ));
            }
        },
    };
    let setting = match find_parameter(name) {
        Some(Parameter::BuiltIn(parameter)) => Some(parameter.get(conn)),
        Some(Parameter::Custom(name)) => crate::session::custom_parameter(conn, name),
        None => None,
    };
    match setting {
        Some(setting) => Ok(Some(setting)),
        None if missing_ok => Ok(None),
        None => Err(unrecognized_parameter(name)),
    }
}

fn unrecognized_parameter(name: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_UNDEFINED_OBJECT,
        format!("unrecognized configuration parameter \"{name}\""),
        None,
    )
}

/// Turns 64 random bits into a number in [0, 1). A double holds 53 bits of
/// precision, so only the top 53 bits are used.
fn exec_random(bits: i64) -> f64 {
    let mantissa = (bits as u64) >> 11;
    mantissa as f64 / (1_u64 << 53) as f64
}

/// Converts a LIMIT or OFFSET value to bigint the way PostgreSQL does, rounding
/// fractions half away from zero, and rejects negative values.
fn exec_pg_limit_value(args: &[Register]) -> Result<Option<i64>> {
    let value = match args[0].get_value() {
        Value::Null => return Ok(None),
        Value::Numeric(Numeric::Integer(value)) => *value,
        Value::Numeric(Numeric::Float(value)) => {
            let rounded = f64::from(*value).round();
            if !(i64::MIN as f64..i64::MAX as f64).contains(&rounded) {
                return Err(sqlstate_error(
                    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
                    "bigint out of range",
                    None,
                ));
            }
            rounded as i64
        }
        Value::Text(text) => text.as_str().trim().parse().map_err(|_| {
            sqlstate_error(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type bigint: \"{}\"",
                    text.as_str()
                ),
                None,
            )
        })?,
        Value::Blob(_) => return Err(LimboError::InvalidArgument("datatype mismatch".to_string())),
    };
    if value < 0 {
        let clause = text_arg(args, 1);
        let sqlstate = if clause == "OFFSET" {
            ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE
        } else {
            ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE
        };
        return Err(sqlstate_error(
            sqlstate,
            format!("{clause} must not be negative"),
            None,
        ));
    }
    Ok(Some(value))
}

/// The name of the role that `keyword` stands for. CURRENT_USER, CURRENT_ROLE
/// and USER are the same role in PostgreSQL.
pub(crate) fn role_keyword_name(conn: &Connection, keyword: RoleKeyword) -> Result<String> {
    let role = match keyword {
        RoleKeyword::CurrentUser | RoleKeyword::CurrentRole | RoleKeyword::User => {
            conn.current_role()
        }
        RoleKeyword::SessionUser => conn.session_role(),
    };
    role_name(conn, role)
}

fn role_name(conn: &Connection, role: RoleId) -> Result<String> {
    role_name_in(&connection_roles(conn), role)
}

/// The role of a connection is normally in the catalog, but it may have been
/// dropped by another connection since the connection was opened.
pub(crate) fn role_name_in(roles: &RoleCatalog, role: RoleId) -> Result<String> {
    match crate::catalog::postgres_roles(roles).find(|found| found.id == role) {
        Some(role) => Ok(role.name),
        None => Err(sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!("invalid role OID: {}", role_oid(role)),
            None,
        )),
    }
}

fn exec_pg_get_user_by_id(conn: &Connection, oid: i64) -> String {
    role_name_by_oid(&connection_roles(conn), oid).unwrap_or_else(|| format!("unknown (OID={oid})"))
}

fn exec_pg_table_is_visible(conn: &Connection, oid: i64) -> Option<Boolean> {
    table_is_visible(conn, oid).map(Boolean)
}

/// Whether the search path finds the relation with this oid by its name
/// alone. None when no relation has this oid.
pub(crate) fn table_is_visible(conn: &Connection, oid: i64) -> Option<bool> {
    let schema = conn.current_schema();
    let catalog = crate::classes::class_catalog(&schema)?;
    let relation = catalog.get_by_oid(oid)?;
    for name in crate::session::current_schemas(conn, true) {
        let namespace = if name == "pg_catalog" {
            turso_core::namespace::NamespaceId::ROOT
        } else {
            let Some(qualifier) = conn.qualifier(&name) else {
                continue;
            };
            qualifier.target.id
        };
        if namespace == relation.relnamespace {
            return Some(true);
        }
        // Any earlier relation with the same SQL name hides this one, even
        // when the earlier relation has a different kind.
        if catalog.name_is_taken(namespace, &relation.relname) {
            return Some(false);
        }
    }
    Some(false)
}

fn exec_pg_is_visible(_oid: i64) -> Boolean {
    Boolean(true)
}

/// The PostgreSQL version that version() and the `server_version` startup
/// parameter of the server give. It is the version in `postgres/version`,
/// which the catalogs of `turso_pg_catalog` come from. A client such as
/// psql chooses the catalog columns that it reads by this version, so it
/// must be the version of the catalogs.
pub const SERVER_VERSION: &str = "18.7";

/// Clients sometimes gate connection setup on this string: knex and TypeORM regex
/// parse it as `^PostgreSQL ([\d.]+)`, so it must lead with a numeric version.
fn exec_version() -> String {
    format!(
        "PostgreSQL {SERVER_VERSION} (Turso v{})",
        env!("CARGO_PKG_VERSION")
    )
}

/// PostgreSQL's quote_literal(): wrap a value in single quotes for inclusion
/// in SQL, doubling embedded quotes. Backslashes force the E'' escape-string
/// form so the result reads back identically regardless of
/// standard_conforming_strings.
fn exec_quote_literal(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Text(t) => Some(quote_literal(t.as_str())),
        other => Some(quote_literal(&other.to_string())),
    }
}

/// `text` as PostgreSQL's quote_literal() writes it: in single quotes, with
/// quotes doubled, and as an escape string when it has a backslash.
pub(crate) fn quote_literal(text: &str) -> String {
    if text.contains('\\') {
        format!("E'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
    } else {
        format!("'{}'", text.replace('\'', "''"))
    }
}

/// PostgreSQL's json_strip_nulls(json): drops object fields whose value is null,
/// keeping number text and duplicate keys as the json type does.
fn exec_json_strip_nulls(value: &Value) -> Result<Option<Json>> {
    let json = match value {
        Value::Null => return Ok(None),
        Value::Text(text) => text.as_str(),
        other => {
            return Err(undefined_function(
                "json_strip_nulls",
                &[pg_type_name(other)],
            ))
        }
    };
    // Validate first, so the walk below can assume well-formed input.
    serde_json::from_str::<serde::de::IgnoredAny>(json).map_err(|_| invalid_json())?;
    let mut stripped = String::with_capacity(json.len());
    copy_without_null_fields(json, &mut 0, 0, &mut stripped)?;
    Ok(Some(Json(stripped)))
}

/// Appends the rows of PostgreSQL's json_each(json): the key of each member
/// unescaped and the text of its value as the input writes it, in the order of
/// the input and with repeated keys kept. The engine's json_each() is SQLite's,
/// which turns a number member into a SQL value and writes it again.
pub(crate) fn exec_json_each(value: &Value, rows: &mut Vec<Vec<Value>>) -> Result<()> {
    let json = match value {
        Value::Null => return Ok(()),
        Value::Text(text) => text.as_str(),
        other => return Err(undefined_function("json_each", &[pg_type_name(other)])),
    };
    // Validate first, so the walk below can assume well-formed input.
    serde_json::from_str::<serde::de::IgnoredAny>(json).map_err(|_| invalid_json())?;
    let bytes = json.as_bytes();
    let mut pos = 0;
    skip_json_whitespace(bytes, &mut pos);
    match bytes[pos] {
        b'{' => {}
        b'[' => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot deconstruct an array as an object",
                None,
            ))
        }
        _ => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot deconstruct a scalar",
                None,
            ))
        }
    }
    walk_json_members(json, |key, value| {
        let key = key.expect("every member of an object has a key");
        rows.push(vec![
            Value::build_text(key),
            Value::build_text(value.to_string()),
        ]);
    })
}

/// What `jsonb - x` deletes from a jsonb value.
enum JsonDeletion {
    /// The fields of an object with these names, or the string elements of
    /// an array that are equal to one of them.
    Keys(Vec<String>),
    /// The element at this index of an array. A negative index counts from
    /// the end.
    Index(i32),
}

/// PostgreSQL's `jsonb - text`, `jsonb - integer` and `jsonb - text[]`, which
/// are also its function jsonb_delete(): the jsonb value `json` without what
/// `name` names (see `JsonDeletion`). A text array names each of its
/// elements, and a NULL element names nothing. Only the top level counts.
/// The dialect chooses the operator, and core gives this function the value
/// of the right operand, whose kind chooses what is deleted.
///
/// A scalar fails with 22023, and an integer on an object too. An empty
/// object or array gives the value unchanged.
fn exec_jsonb_delete(json: &Register, name: &Register) -> Result<Option<Jsonb>> {
    let json = match json.get_value() {
        Value::Null => return Ok(None),
        Value::Text(json) => json.as_str(),
        // The operator gives the function a jsonb value, which reads as text.
        other => {
            return Err(undefined_function(
                "jsonb_delete",
                &[pg_type_name(other), "text"],
            ));
        }
    };
    let Some(deletion) = json_deletion(name.get_value())? else {
        return Ok(None);
    };
    let mut document = read_json_document(json)?;
    match (&mut document, deletion) {
        (JsonNode::Null | JsonNode::Bool(_) | JsonNode::Number(_) | JsonNode::String(_), _) => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot delete from scalar",
                None,
            ));
        }
        (JsonNode::Object(_), JsonDeletion::Index(_)) => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot delete from object using integer index",
                None,
            ));
        }
        (JsonNode::Object(fields), JsonDeletion::Keys(keys)) => {
            fields.retain(|(field_name, _)| !keys.contains(field_name))
        }
        (JsonNode::Array(elements), JsonDeletion::Keys(keys)) => elements.retain(
            |element| !matches!(element, JsonNode::String(string) if keys.contains(string)),
        ),
        (JsonNode::Array(elements), JsonDeletion::Index(index)) => {
            let count = elements.len() as i64;
            let index = i64::from(index);
            // An index before the first element deletes nothing, as one past
            // the last does.
            let index = if index < 0 { count + index } else { index };
            if (0..count).contains(&index) {
                elements.remove(index as usize);
            }
        }
    }
    let mut text = String::new();
    write_jsonb_text(&document, &mut text);
    Ok(Some(Jsonb(text)))
}

/// What the right operand `name` of `jsonb - name` deletes, or None for NULL.
/// Its kind chooses, as its type does in PostgreSQL: a text is a key, an
/// integer an index, and a text array a list of keys.
fn json_deletion(name: &Value) -> Result<Option<JsonDeletion>> {
    Ok(Some(match name {
        Value::Null => return Ok(None),
        Value::Text(name) => JsonDeletion::Keys(vec![name.as_str().to_string()]),
        Value::Numeric(Numeric::Integer(index)) => match i32::try_from(*index) {
            Ok(index) => JsonDeletion::Index(index),
            // PostgreSQL has `jsonb - integer` and no `jsonb - bigint`.
            Err(_) => return Err(undefined_operator("jsonb", "-", "bigint")),
        },
        Value::Numeric(Numeric::Float(_)) => {
            return Err(undefined_operator("jsonb", "-", "numeric"));
        }
        Value::Blob(_) => {
            let Some(elements) = turso_core::array_values_from_any(name) else {
                return Err(undefined_operator("jsonb", "-", "bytea"));
            };
            let mut keys = Vec::with_capacity(elements.len());
            for element in elements {
                match element {
                    Value::Null => {}
                    Value::Text(key) => keys.push(key.as_str().to_string()),
                    // An element that is an array: the array has more than one
                    // dimension.
                    Value::Blob(_) => {
                        return Err(sqlstate_error(
                            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                            "wrong number of array subscripts",
                            None,
                        ));
                    }
                    other => {
                        return Err(undefined_operator(
                            "jsonb",
                            "-",
                            &format!("{}[]", pg_type_name(&other)),
                        ));
                    }
                }
            }
            JsonDeletion::Keys(keys)
        }
    }))
}

/// PostgreSQL's `json -> key` and `jsonb -> key`: the JSON text of the field
/// `key` of an object, or of the element at index `key` of an array. The
/// translator turns the operator into this function.
fn exec_jsonb_field(json: &Value, key: &Value) -> Result<Option<String>> {
    find_json_field(json, key, "->")
}

/// PostgreSQL's `json ->> key` and `jsonb ->> key`: the value that `->` finds,
/// as text. A string has no quotes and no escapes, a number is written as
/// jsonb writes it, and a JSON null is NULL.
fn exec_jsonb_field_text(json: &Value, key: &Value) -> Result<Option<String>> {
    match find_json_field(json, key, "->>")? {
        Some(field) => json_value_text(&field),
        None => Ok(None),
    }
}

/// PostgreSQL's functions json_extract_path() and jsonb_extract_path(): the
/// JSON text of the value at a path in a JSON document. The arguments after
/// the document are the elements of the path, as PostgreSQL's VARIADIC
/// parameter gives them.
fn exec_jsonb_extract_path(args: &[Register]) -> Result<Option<String>> {
    Ok(find_json_path("jsonb_extract_path", "#>", args)?.map(str::to_string))
}

/// PostgreSQL's functions json_extract_path_text() and
/// jsonb_extract_path_text(): the value that jsonb_extract_path() finds, as
/// text, as `->>` gives it.
fn exec_jsonb_extract_path_text(args: &[Register]) -> Result<Option<String>> {
    match find_json_path("jsonb_extract_path_text", "#>>", args)? {
        Some(value) => json_value_text(value),
        None => Ok(None),
    }
}

/// PostgreSQL's `json #> path` and `jsonb #> path`: the value that
/// jsonb_extract_path() finds at the text array `path` in the JSON document
/// `json`. The translator turns the operator into a call of this function.
fn exec_jsonb_extract_path_op(json: &Value, path: &Value) -> Result<Option<String>> {
    Ok(find_json_path_of_array("jsonb_extract_path", "#>", json, path)?.map(str::to_string))
}

/// PostgreSQL's `json #>> path` and `jsonb #>> path`: the value that `#>`
/// finds, as text, as `->>` gives it.
fn exec_jsonb_extract_path_text_op(json: &Value, path: &Value) -> Result<Option<String>> {
    match find_json_path_of_array("jsonb_extract_path_text", "#>>", json, path)? {
        Some(value) => json_value_text(value),
        None => Ok(None),
    }
}

/// PostgreSQL's `jsonb ? key`, which is also its function jsonb_exists():
/// whether the text `key` is the name of a field of the object `json`, or a
/// string element of the array `json`. Only the top level counts. jsonb
/// stores a scalar document as an array with one element, so `'"a"' ? 'a'`
/// is true.
fn exec_jsonb_exists(json: &Value, key: &Value) -> Result<Option<Boolean>> {
    let Some(document) = json_document(json, "?", "text")? else {
        return Ok(None);
    };
    let key = match key {
        Value::Null => return Ok(None),
        Value::Text(key) => key.as_str(),
        other => {
            return Err(undefined_function(
                "jsonb_exists",
                &["jsonb", pg_type_name(other)],
            ))
        }
    };
    let keys = json_top_level_keys(document)?;
    Ok(Some(Boolean(keys.contains(key))))
}

/// PostgreSQL's `jsonb ?| keys` and `jsonb ?& keys`, which are also its
/// functions jsonb_exists_any() and jsonb_exists_all(): whether any element,
/// or every element, of the text array `keys` is a key of `json` as `?` finds
/// it: every element when `every_key` is true. A NULL element does not count,
/// so `?|` is false and `?&` is true when `keys` has no other element.
fn exec_jsonb_exists_keys(json: &Value, keys: &Value, every_key: bool) -> Result<Option<Boolean>> {
    let (func, op) = if every_key {
        ("jsonb_exists_all", "?&")
    } else {
        ("jsonb_exists_any", "?|")
    };
    let Some(document) = json_document(json, op, "text[]")? else {
        return Ok(None);
    };
    let Some(wanted) = text_array_elements(func, keys)? else {
        return Ok(None);
    };
    let keys = json_top_level_keys(document)?;
    let mut wanted = wanted.iter().flatten();
    Ok(Some(Boolean(if every_key {
        wanted.all(|key| keys.contains(key.as_str()))
    } else {
        wanted.any(|key| keys.contains(key.as_str()))
    })))
}

/// The text that `->>` gives for the JSON value `value`, which must be valid
/// JSON: a string without quotes and escapes, a number as jsonb writes it, and
/// NULL for a JSON null. A boolean, an object and an array are their JSON
/// text.
fn json_value_text(value: &str) -> Result<Option<String>> {
    if value.starts_with('"') {
        return decode_json_string(value, &mut 0).map(Some);
    }
    if value.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
        // A valid JSON number fails only when it has more digits than numeric
        // allows. PostgreSQL then fails when it makes the jsonb value.
        return turso_core::format_numeric_text(value)
            .map(Some)
            .map_err(|_| {
                sqlstate_error(
                    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
                    "value overflows numeric format",
                    None,
                )
            });
    }
    Ok((value != "null").then(|| value.to_string()))
}

/// The JSON text of the value at a path in a JSON document, for
/// jsonb_extract_path() and jsonb_extract_path_text(). `args` are the document
/// and one text argument for each element of the path. `func` and `op` name
/// the function and its operator, for errors.
fn find_json_path<'a>(func: &str, op: &str, args: &'a [Register]) -> Result<Option<&'a str>> {
    let Some((json, path_args)) = args.split_first().filter(|(_, path)| !path.is_empty()) else {
        let arg_types = vec!["jsonb"; args.len()];
        return Err(undefined_function(func, &arg_types));
    };
    let Some(document) = json_document(json.get_value(), op, "text[]")? else {
        return Ok(None);
    };
    let path = path_args
        .iter()
        .map(|arg| match arg.get_value() {
            Value::Null => Ok(None),
            Value::Text(element) => Ok(Some(element.as_str().to_string())),
            // PostgreSQL reads a text array as the path only after the
            // keyword VARIADIC, which the translator rejects.
            other => Err(undefined_function(func, &["jsonb", pg_type_name(other)])),
        })
        .collect::<Result<_>>()?;
    json_path_value(document, path)
}

/// The JSON text of the value at the text array `path` in the JSON document
/// `json`, for `#>` and `#>>`. `func` and `op` name the function and the
/// operator, for errors.
fn find_json_path_of_array<'a>(
    func: &str,
    op: &str,
    json: &'a Value,
    path: &Value,
) -> Result<Option<&'a str>> {
    let Some(document) = json_document(json, op, "text[]")? else {
        return Ok(None);
    };
    match text_array_elements(func, path)? {
        Some(path) => json_path_value(document, path),
        None => Ok(None),
    }
}

/// The JSON text of the value at `path` in `document`, which must be valid
/// JSON. Each element of the path is the name of a field of an object, or the
/// index of an element of an array (see `json_path_index`). None when the
/// document has no value at the path, or when an element is NULL. A scalar
/// has no value at a path that is not empty, and the empty path gives the
/// whole document.
fn json_path_value(document: &str, path: Vec<Option<String>>) -> Result<Option<&str>> {
    // A NULL element gives NULL, as a NULL key of `->` does.
    let Some(path) = path.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let mut value = document.trim_matches(|c| matches!(c, ' ' | '\t' | '\n' | '\r'));
    if path.is_empty() {
        // The walk reads the whole document, so that a bad escape or deep
        // nesting anywhere in it errors as it does for a path that is not
        // empty.
        walk_json_members(value, |_, _| {})?;
    }
    for element in &path {
        let key = match value.as_bytes()[0] {
            b'{' => JsonKey::Field(element),
            b'[' => match json_path_index(element) {
                Some(index) => JsonKey::Index(index),
                None => return Ok(None),
            },
            _ => return Ok(None),
        };
        match json_field_span(value, &key)? {
            Some(found) => value = found,
            None => return Ok(None),
        }
    }
    Ok(Some(value))
}

/// The index of an array element that the path element `text` of `#>` gives,
/// as PostgreSQL reads it with strtoint(): a decimal integer that fits in 32
/// bits, after white space and an optional sign. None when `text` is not one,
/// and then the path leads to no value.
fn json_path_index(text: &str) -> Option<i64> {
    let number = text.trim_start_matches([' ', '\t', '\n', '\u{b}', '\u{c}', '\r']);
    let digits = number.strip_prefix(['+', '-']).unwrap_or(number);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    number.parse::<i32>().ok().map(i64::from)
}

/// The names of the fields of the object `json`, or the string elements of
/// the array `json`: the keys that `?` finds. A scalar string is an array
/// with one element in jsonb, and another scalar has no keys. `json` must be
/// valid JSON.
fn json_top_level_keys(json: &str) -> Result<HashSet<String>> {
    let bytes = json.as_bytes();
    let mut pos = 0;
    skip_json_whitespace(bytes, &mut pos);
    if bytes[pos] == b'"' {
        return Ok(HashSet::from([decode_json_string(json, &mut pos)?]));
    }
    let mut keys = HashSet::new();
    let mut strings = Vec::new();
    walk_json_members(json, |name, value| match name {
        Some(name) => {
            keys.insert(name);
        }
        None if value.starts_with('"') => strings.push(value),
        None => {}
    })?;
    for string in strings {
        keys.insert(decode_json_string(string, &mut 0)?);
    }
    Ok(keys)
}

/// The elements of the text array `value`, an argument of `func`, with None
/// for a NULL element, or None when `value` is NULL. A text value, such as a
/// string literal on the right of `?|`, `?&`, `#>` and `#>>`, is read as an
/// array literal, such as `{a,b}`, as PostgreSQL reads a string literal for a
/// text array.
fn text_array_elements(func: &str, value: &Value) -> Result<Option<Vec<Option<String>>>> {
    let elements = match value {
        Value::Null => return Ok(None),
        // FIXME(pg-catalog): This reads each text value as a text array literal, because a value does not carry its PostgreSQL type. PostgreSQL reads only a string literal or a parameter without a type so: pg_operator has `?|`, `?&`, `#>` and `#>>` only with a text[] right operand, so `j ?| '{a}'::text` fails with 42883. An expression tree that carries PostgreSQL types replaces this.
        Value::Text(text) => turso_core::read_text_array_of_texts(text.as_str())
            .map_err(|error| error.into_error(text.as_str()))?
            .leaves()?,
        Value::Blob(_) => turso_core::array_leaves(value)
            .ok_or_else(|| undefined_function(func, &["jsonb", "bytea"]))?,
        Value::Numeric(_) => return Err(undefined_function(func, &["jsonb", pg_type_name(value)])),
    };
    elements
        .into_iter()
        .map(|element| match element {
            Value::Null => Ok(None),
            Value::Text(text) => Ok(Some(text.as_str().to_string())),
            // An array of numbers or of arrays: PostgreSQL has these
            // functions only for text arrays.
            other => Err(undefined_function(
                func,
                &["jsonb", &format!("{}[]", pg_type_name(&other))],
            )),
        })
        .collect::<Result<_>>()
        .map(Some)
}

/// The field or array element that `->`, `->>`, `#>` and `#>>` look up.
enum JsonKey<'a> {
    /// The field with this name of an object.
    Field(&'a str),
    /// The element at this index of an array. A negative index counts from
    /// the end.
    Index(i64),
}

/// The JSON text of the value at `key` in the JSON document `json`, or None
/// when the document has no such value. `op` is the operator, for errors.
fn find_json_field(json: &Value, key: &Value, op: &str) -> Result<Option<String>> {
    let Some(json) = json_document(json, op, pg_type_name(key))? else {
        return Ok(None);
    };
    let key = match key {
        Value::Null => return Ok(None),
        Value::Text(name) => JsonKey::Field(name.as_str()),
        Value::Numeric(Numeric::Integer(index)) => JsonKey::Index(*index),
        other => return Err(undefined_operator("jsonb", op, pg_type_name(other))),
    };
    Ok(json_field_span(json, &key)?.map(str::to_string))
}

/// The JSON document that `value`, the left operand of the JSON operator
/// `op`, holds, or None when `value` is NULL. The document is checked, so
/// that the code that reads it can assume valid JSON. A json or jsonb value
/// reads as text. A number, or a blob, which is a bytea, has no JSON
/// operators in PostgreSQL. `right_type` is the type of the right operand,
/// for that error.
fn json_document<'a>(value: &'a Value, op: &str, right_type: &str) -> Result<Option<&'a str>> {
    let json = match value {
        Value::Null => return Ok(None),
        Value::Text(text) => text.as_str(),
        Value::Numeric(_) | Value::Blob(_) => {
            return Err(undefined_operator(pg_type_name(value), op, right_type))
        }
    };
    serde_json::from_str::<serde::de::IgnoredAny>(json).map_err(|_| invalid_json())?;
    Ok(Some(json))
}

/// The JSON text of the value at `key` in `json`, which must be valid JSON.
/// When an object has two fields with the name, the last one counts, as in
/// PostgreSQL.
fn json_field_span<'a>(json: &'a str, key: &JsonKey) -> Result<Option<&'a str>> {
    // The walk covers the whole document, also when the key cannot match, so
    // that a bad escape or deep nesting anywhere in it errors as in PostgreSQL.
    let mut found = None;
    let mut elements = Vec::new();
    walk_json_members(json, |member_key, value| match (member_key, key) {
        (Some(name), JsonKey::Field(field)) if name == *field => found = Some(value),
        (None, JsonKey::Index(_)) => elements.push(value),
        // A name on an array or an index on an object.
        _ => {}
    })?;
    let JsonKey::Index(index) = key else {
        return Ok(found);
    };
    let index = if *index < 0 {
        *index + elements.len() as i64
    } else {
        *index
    };
    Ok(usize::try_from(index)
        .ok()
        .and_then(|index| elements.get(index).copied()))
}

/// Calls `visit` with the key and the text of the value of each member of the
/// JSON object `json`, or with None and the text of each element of the JSON
/// array `json`. A scalar has no members. `json` must be valid JSON.
fn walk_json_members<'a>(
    json: &'a str,
    mut visit: impl FnMut(Option<String>, &'a str),
) -> Result<()> {
    let bytes = json.as_bytes();
    let mut pos = 0;
    skip_json_whitespace(bytes, &mut pos);
    // copy_without_null_fields decodes every string of a value and counts its
    // nesting, so a \u0000, a lone surrogate or nesting deeper than
    // MAX_JSON_DEPTH errors as in PostgreSQL. Its copy of the value is not used.
    let mut walked_value = String::new();
    let is_object = match bytes[pos] {
        b'{' => true,
        b'[' => false,
        _ => return copy_without_null_fields(json, &mut pos, 0, &mut walked_value),
    };
    pos += 1;
    loop {
        skip_json_whitespace(bytes, &mut pos);
        match bytes[pos] {
            b'}' | b']' => break,
            b',' => {
                pos += 1;
                continue;
            }
            _ => {}
        }
        let key = if is_object {
            let key = decode_json_string(json, &mut pos)?;
            skip_json_whitespace(bytes, &mut pos);
            pos += 1; // ':'
            skip_json_whitespace(bytes, &mut pos);
            Some(key)
        } else {
            None
        };
        let start = pos;
        walked_value.clear();
        copy_without_null_fields(json, &mut pos, 1, &mut walked_value)?;
        visit(key, &json[start..pos]);
    }
    Ok(())
}

/// PostgreSQL's `jsonb @> jsonb`, which is also its function jsonb_contains():
/// whether `json` contains `template`. Core runs this function for `a @> b`
/// when neither operand has an array type, and the translator turns `a <@ b`
/// into `b @> a`.
///
/// Core does not know the type of each array: a column of a VALUES list has
/// no array type, and CREATE TABLE AS stores an array as text. Thus two
/// arrays that are not JSON documents are compared with the array function of
/// core, as `@>` compared them before it compared jsonb values.
///
/// FIXME(pg-catalog): This chooses between arraycontains and jsonb_contains from the values, because the type of a VALUES column or of a column that CREATE TABLE AS made does not say that it is an array. PostgreSQL chooses from the types, so it fails with 22P02 for `'{}'::jsonb @> '{a}'`, where this gives false. An expression tree that carries PostgreSQL types replaces this.
fn exec_jsonb_contains(json: &Value, template: &Value) -> Result<Option<bool>> {
    match (json, template) {
        (Value::Null, _) | (_, Value::Null) => Ok(None),
        // A json or jsonb column reads as text.
        (Value::Text(json_text), Value::Text(template_text)) => {
            let documents = read_json_document(json_text.as_str())
                .and_then(|json| Ok((json, read_json_document(template_text.as_str())?)));
            match documents {
                Ok((json, template)) => Ok(Some(json_document_contains(&json, &template))),
                // `{a}` is an array, not JSON. A JSON object such as `{"a":1}`
                // is not an array, so a jsonb value keeps the JSON error.
                Err(error) => turso_core::array_contains_all(json, template)
                    .map(Some)
                    .ok_or(error),
            }
        }
        _ if holds_array(json) || holds_array(template) => {
            Ok(turso_core::array_contains_all(json, template))
        }
        // A number or a bytea has no @> for jsonb in PostgreSQL.
        _ => Err(undefined_operator(
            pg_type_name(json),
            "@>",
            pg_type_name(template),
        )),
    }
}

/// Whether `value` is a blob that holds an array. An array is stored as a
/// blob, and a bytea is a blob too.
fn holds_array(value: &Value) -> bool {
    matches!(value, Value::Blob(_)) && turso_core::array_values_from_any(value).is_some()
}

/// A JSON value as jsonb compares it. A number is its exact decimal value, so
/// `1.5` and `1.50` are equal. An object has one field for each name, sorted
/// by name.
enum JsonNode {
    Null,
    Bool(bool),
    Number(Decimal),
    String(String),
    Array(Vec<JsonNode>),
    Object(Vec<(String, JsonNode)>),
}

/// Reads the JSON document `json` into a tree, with the errors of PostgreSQL's
/// jsonb input.
///
/// A loop with its own list of open objects and arrays reads the document,
/// not a function that calls itself for each level: the server runs
/// statements on threads with small stacks, and 1000 levels of such calls
/// do not fit in them.
fn read_json_document(json: &str) -> Result<JsonNode> {
    // Validate first, so the reading below can assume well-formed input.
    serde_json::from_str::<serde::de::IgnoredAny>(json).map_err(|_| invalid_json())?;
    let bytes = json.as_bytes();
    let mut pos = 0;
    // The objects and arrays that are open, innermost last, each with the
    // name of the field that it is the value of, if it is in an object.
    let mut open: Vec<(Option<String>, OpenJsonContainer)> = Vec::new();
    // The name of the field whose value comes next.
    let mut name: Option<String> = None;
    loop {
        skip_json_whitespace(bytes, &mut pos);
        let value = match bytes[pos] {
            b',' => {
                pos += 1;
                continue;
            }
            b'{' | b'[' => {
                if open.len() == MAX_JSON_DEPTH {
                    return Err(sqlstate_error(
                        ERRCODE_STATEMENT_TOO_COMPLEX,
                        "stack depth limit exceeded",
                        None,
                    ));
                }
                let container = if bytes[pos] == b'{' {
                    OpenJsonContainer::Object(Vec::new())
                } else {
                    OpenJsonContainer::Array(Vec::new())
                };
                pos += 1;
                open.push((name.take(), container));
                continue;
            }
            b'}' | b']' => {
                pos += 1;
                let (field_name, container) =
                    open.pop().expect("a closing bracket has its opening one");
                name = field_name;
                container.into_node()
            }
            b'"' if name.is_none()
                && matches!(open.last(), Some((_, OpenJsonContainer::Object(_)))) =>
            {
                name = Some(decode_json_string(json, &mut pos)?);
                skip_json_whitespace(bytes, &mut pos);
                pos += 1; // ':'
                continue;
            }
            b'"' => JsonNode::String(decode_json_string(json, &mut pos)?),
            b't' => {
                pos += 4;
                JsonNode::Bool(true)
            }
            b'f' => {
                pos += 5;
                JsonNode::Bool(false)
            }
            b'n' => {
                pos += 4;
                JsonNode::Null
            }
            // The arms above match every other value, so this is a number.
            _ => {
                let start = pos;
                while matches!(
                    bytes.get(pos),
                    Some(b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                ) {
                    pos += 1;
                }
                // A JSON number is also valid numeric text, so the only error
                // is a number with more digits than numeric allows. jsonb
                // stores its numbers as numeric, so PostgreSQL fails then too.
                let number = json[start..pos].parse::<Decimal>().map_err(|_| {
                    sqlstate_error(
                        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
                        "value overflows numeric format",
                        None,
                    )
                })?;
                JsonNode::Number(number)
            }
        };
        match open.last_mut() {
            None => return Ok(value),
            Some((_, OpenJsonContainer::Array(elements))) => elements.push(value),
            Some((_, OpenJsonContainer::Object(fields))) => {
                fields.push((name.take().expect("a field value has a name"), value))
            }
        }
    }
}

/// An object or array that read_json_document has not read to its end yet.
enum OpenJsonContainer {
    Array(Vec<JsonNode>),
    Object(Vec<(String, JsonNode)>),
}

impl OpenJsonContainer {
    fn into_node(self) -> JsonNode {
        match self {
            Self::Array(elements) => JsonNode::Array(elements),
            Self::Object(mut fields) => {
                // Of two fields with the same name, the last one counts, as in
                // jsonb. The sort is stable, so such fields keep their order.
                fields.sort_by(|a, b| a.0.cmp(&b.0));
                let mut unique: Vec<(String, JsonNode)> = Vec::with_capacity(fields.len());
                for field in fields {
                    match unique.last_mut() {
                        Some(last) if last.0 == field.0 => *last = field,
                        _ => unique.push(field),
                    }
                }
                JsonNode::Object(unique)
            }
        }
    }
}

/// Whether the document `json` contains the document `template`. Only at this
/// level does an array also contain a scalar that is one of its elements:
/// jsonb stores a scalar document as an array with one element.
fn json_document_contains(json: &JsonNode, template: &JsonNode) -> bool {
    match (json, template) {
        (
            JsonNode::Array(elements),
            JsonNode::Null | JsonNode::Bool(_) | JsonNode::Number(_) | JsonNode::String(_),
        ) => elements
            .iter()
            .any(|element| json_contains(element, template)),
        _ => json_contains(json, template),
    }
}

/// Whether `json` contains `template`: each field of an object in `template`
/// is in `json` with a value that contains it, and each element of an array
/// in `template` is contained by an element of the array in `json`, in any
/// order. Scalars must be equal.
fn json_contains(json: &JsonNode, template: &JsonNode) -> bool {
    match (json, template) {
        (JsonNode::Object(fields), JsonNode::Object(wanted)) => {
            wanted.iter().all(|(name, wanted_value)| {
                fields
                    .binary_search_by(|(field_name, _)| field_name.cmp(name))
                    .is_ok_and(|index| json_contains(&fields[index].1, wanted_value))
            })
        }
        (JsonNode::Array(elements), JsonNode::Array(wanted)) => {
            wanted.iter().all(|wanted_element| {
                elements
                    .iter()
                    .any(|element| json_contains(element, wanted_element))
            })
        }
        (JsonNode::Null, JsonNode::Null) => true,
        (JsonNode::Bool(a), JsonNode::Bool(b)) => a == b,
        (JsonNode::Number(a), JsonNode::Number(b)) => a == b,
        (JsonNode::String(a), JsonNode::String(b)) => a == b,
        _ => false,
    }
}

/// `array_to_json(array [, pretty])`: the array as a JSON array, with line
/// feeds between its elements when `pretty` is true. After the arguments come
/// their type names, such as `boolean[]`, because an element's stored value
/// doesn't tell its type: a boolean is stored as 1, and a bytea like a nested
/// array, as a blob.
fn exec_array_to_json(connection: &Connection, args: &[Register]) -> Result<Option<Json>> {
    let (args, types) = args.split_at(args.len() / 2);
    let array = args[0].get_value();
    let Some(pretty) = pretty_argument(args.get(1).map(Register::get_value))? else {
        return Ok(None);
    };
    if matches!(array, Value::Null) {
        return Ok(None);
    }
    let array_type = types[0].get_value().to_string();
    // A record is stored as an array, but it is not one.
    if record_fields(&array_type).is_some() {
        return Err(undefined_function("array_to_json", &["record"]));
    }
    let (element, dimensions, output) = json_array_layout(connection, &array_type);
    let mut json = String::new();
    write_json_array(
        connection,
        array,
        &JsonArrayLayout {
            element,
            dimensions,
            output,
            separator: if pretty { ",\n " } else { "," },
        },
        &mut json,
    )?;
    Ok(Some(Json(json)))
}

/// The `pretty` argument of array_to_json() and row_to_json(): false when it
/// is not given, and None when it is NULL, which makes the result NULL.
fn pretty_argument(pretty: Option<&Value>) -> Result<Option<bool>> {
    Ok(Some(match pretty {
        None => false,
        Some(Value::Null) => return Ok(None),
        Some(Value::Text(text)) => parse_pg_bool(text.as_str()).ok_or_else(|| {
            sqlstate_error(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type boolean: \"{}\"",
                    text.as_str()
                ),
                None,
            )
        })?,
        Some(pretty) => !matches!(pretty, Value::Numeric(Numeric::Integer(0))),
    }))
}

/// `row_to_json(record [, pretty])`: the record as a JSON object with a field
/// for each field of the record, as to_json() writes it: `{"id":1,"s":"a"}`.
/// There is a line feed and a space after each comma when `pretty` is true.
/// After the arguments come their types.
fn exec_row_to_json(connection: &Connection, args: &[Register]) -> Result<Option<Json>> {
    let (args, types) = args.split_at(args.len() / 2);
    let Some(pretty) = pretty_argument(args.get(1).map(Register::get_value))? else {
        return Ok(None);
    };
    let record = args[0].get_value();
    if matches!(record, Value::Null) {
        return Ok(None);
    }
    let record_type = types[0].get_value().to_string();
    let Some(fields) = record_fields(&record_type) else {
        // choose_function leaves a value whose type is not known where the
        // call is written, such as a column of a function in FROM.
        let types: Vec<String> = types.iter().map(|ty| ty.get_value().to_string()).collect();
        let types: Vec<&str> = types.iter().map(String::as_str).collect();
        return Err(undefined_function("row_to_json", &types));
    };
    let mut json = String::new();
    let separator = if pretty { ",\n " } else { "," };
    write_json_record(connection, record, &fields, separator, &mut json)?;
    Ok(Some(Json(json)))
}

/// `to_json(value)`: the value as JSON, written by its type as array_to_json
/// writes an element, and an array as array_to_json writes it. After the
/// argument comes its type name, because a stored value doesn't tell its type.
fn exec_to_json(connection: &Connection, args: &[Register]) -> Result<Option<Json>> {
    let [value, type_name] = args else {
        unreachable!("to_json takes one argument and its type name");
    };
    let value = value.get_value();
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let mut json = String::new();
    write_json_of_type(
        connection,
        value,
        &type_name.get_value().to_string(),
        &mut json,
    )?;
    Ok(Some(Json(json)))
}

/// `to_jsonb(value)`: the JSON that to_json gives, as a jsonb value. jsonb
/// keeps one field of each name, orders the fields, and writes numbers as
/// numeric does, so `to_jsonb(1e20::float8)` is `100000000000000000000`.
fn exec_to_jsonb(connection: &Connection, args: &[Register]) -> Result<Option<Jsonb>> {
    let Some(Json(json)) = exec_to_json(connection, args)? else {
        return Ok(None);
    };
    Ok(Some(Jsonb(jsonb_text(&json)?)))
}

/// Writes `value`, whose type is `type_name`, as JSON. An array type such as
/// `integer[]` gives a JSON array, and a record gives a JSON object. When the
/// type is not known, a blob that holds an array is written as an array too.
fn write_json_of_type(
    connection: &Connection,
    value: &Value,
    type_name: &str,
    json: &mut String,
) -> Result<()> {
    if let Some(fields) = record_fields(type_name) {
        return write_json_record(connection, value, &fields, ",", json);
    }
    let (element, dimensions, output) = json_array_layout(connection, type_name);
    if dimensions > 0 || (matches!(element, JsonElement::Unknown) && holds_array(value)) {
        let layout = JsonArrayLayout {
            element,
            dimensions,
            output,
            separator: ",",
        };
        return write_json_array(connection, value, &layout, json);
    }
    write_json_element(connection, value, element, output.as_ref(), json)
}

/// The fields of the record type `type_name`, each with its name and its type,
/// or None when the type is not a record. The engine gives the type of a
/// record argument with its fields, as `record("id" integer, "s" text[])`.
fn record_fields(type_name: &str) -> Option<Vec<(String, &str)>> {
    let mut rest = type_name.strip_prefix("record(")?.strip_suffix(')')?;
    let mut fields = Vec::new();
    while !rest.is_empty() {
        // The name is in double quotes, and a double quote in it is doubled.
        let quoted = rest.strip_prefix('"')?;
        let mut name = String::new();
        let mut chars = quoted.char_indices().peekable();
        let name_end = loop {
            match chars.next()? {
                (_, '"') if chars.next_if(|(_, c)| *c == '"').is_some() => name.push('"'),
                (i, '"') => break i,
                (_, c) => name.push(c),
            }
        };
        let after_name = quoted[name_end + 1..].strip_prefix(' ')?;
        // The type ends at the comma before the next field. A record type
        // has commas of its own, inside its parentheses.
        let (mut depth, mut in_quotes) = (0, false);
        let type_end = after_name
            .char_indices()
            .find(|(_, c)| {
                match c {
                    '"' => in_quotes = !in_quotes,
                    '(' if !in_quotes => depth += 1,
                    ')' if !in_quotes => depth -= 1,
                    _ => {}
                }
                *c == ',' && !in_quotes && depth == 0
            })
            .map_or(after_name.len(), |(i, _)| i);
        fields.push((name, &after_name[..type_end]));
        rest = after_name[type_end..].strip_prefix(", ").unwrap_or("");
    }
    Some(fields)
}

/// Writes `record`, which has the `fields`, as a JSON object with a field for
/// each of them, in their order. Each value is written by its type.
fn write_json_record(
    connection: &Connection,
    record: &Value,
    fields: &[(String, &str)],
    separator: &str,
    json: &mut String,
) -> Result<()> {
    // A record is stored as an array of the values of its fields.
    let values = turso_core::array_values_from_any(record)
        .filter(|values| values.len() == fields.len())
        .ok_or_else(|| LimboError::InternalError("a record does not have its fields".into()))?;
    json.push('{');
    for (i, ((name, field_type), value)) in fields.iter().zip(&values).enumerate() {
        if i > 0 {
            json.push_str(separator);
        }
        push_json_string(name, json);
        json.push(':');
        match value {
            Value::Null => json.push_str("null"),
            value => write_json_of_type(connection, value, field_type, json)?,
        }
    }
    json.push('}');
    Ok(())
}

/// How the elements of a value of the type `type_name` are written as JSON,
/// the number of dimensions of the type, which is 0 for a type that is not an
/// array, and the OUTPUT of the type when its elements are written as the text
/// that it gives. `integer[]` has one dimension, and so has int2vector.
fn json_array_layout(
    connection: &Connection,
    type_name: &str,
) -> (JsonElement, usize, Option<TextOutput>) {
    let element_type = type_name.trim_end_matches("[]");
    let dimensions = (type_name.len() - element_type.len()) / 2;
    // Vectors add a dimension. A fixed-length type such as name has
    // typelem too, but its subscripts address raw storage.
    let element_of_values =
        turso_pg_catalog::PgType::by_name(crate::procs::PG_CATALOG, element_type)
            .filter(|ty| ty.typcategory == 'A')
            .and_then(|ty| turso_pg_catalog::PgType::by_oid(ty.typelem))
            .map(|element| element.typname);
    let (element, dimensions) = match element_of_values {
        Some(element) => (JsonElement::of_type(element), dimensions + 1),
        None => (JsonElement::of_type(element_type), dimensions),
    };
    let output = match element {
        JsonElement::Text => connection.current_schema().type_output(element_type, true),
        _ => None,
    };
    (element, dimensions, output)
}

struct JsonArrayLayout {
    element: JsonElement,
    /// Writes an element of a `Text` type, such as an enum, as the text that
    /// the OUTPUT of its type gives.
    output: Option<TextOutput>,
    /// The number of array levels, or 0 when the argument's type doesn't say.
    dimensions: usize,
    separator: &'static str,
}

/// How an array element is written as JSON, which depends on its type.
#[derive(Clone, Copy)]
enum JsonElement {
    /// `true` or `false`.
    Boolean,
    /// A JSON number, or a JSON string for Infinity and -Infinity.
    Number,
    /// Like Number, for a float4, whose digits are those of a float4.
    Float4,
    /// The value as it is, since it is already JSON.
    Json,
    /// The value as jsonb writes it: `{"a": 1, "b": 2}`.
    Jsonb,
    /// `"\\x0102"`: the bytes in hex, as a string.
    Bytea,
    /// The canonical text of the 16 bytes, as a JSON string.
    Uuid,
    /// The name of the relation that has the value as its oid, as a JSON
    /// string.
    RegClass,
    /// The name of the type that has the value as its oid, as a JSON string.
    RegType,
    /// A JSON string with the date as `2024-01-05`.
    Date,
    /// A JSON string with the time as `10:00:00`.
    Time,
    /// A JSON string with a `T` between the date and the time.
    Timestamp,
    /// Like Timestamp, followed by the UTC offset `+00:00`.
    Timestamptz,
    /// A JSON string with the interval as `1 day 02:00:00`.
    Interval,
    /// The value's text, as a JSON string.
    Text,
    /// The argument's type doesn't say: numbers are written as numbers, text as
    /// strings and a blob as a nested array.
    Unknown,
}

impl JsonElement {
    // FIXME(pg-catalog): PostgreSQL also picks how to_json writes a value by type oid (json_categorize_type), so the named arms stay, except those of regclass and regtype. These two arms and the last arm stand in for the cast to json in pg_cast of a type that has one, and for the typoutput function in pg_type of the others. A pg_cast and pg_type lookup replaces them.
    fn of_type(name: &str) -> Self {
        match name {
            "boolean" => Self::Boolean,
            "integer" | "smallint" | "bigint" | "int2" | "int4" | "int8" | "real" | "float8"
            | "numeric" => Self::Number,
            "float4" => Self::Float4,
            "json" => Self::Json,
            "jsonb" => Self::Jsonb,
            // A cast to bytea is a cast to blob, so a blob is a bytea.
            "bytea" | "blob" => Self::Bytea,
            "uuid" => Self::Uuid,
            "regclass" => Self::RegClass,
            "regtype" => Self::RegType,
            "date" => Self::Date,
            "time" => Self::Time,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            "interval" => Self::Interval,
            "anyarray" | "any" | "unknown" | "null" => Self::Unknown,
            _ => Self::Text,
        }
    }
}

fn write_json_array(
    connection: &Connection,
    array: &Value,
    layout: &JsonArrayLayout,
    json: &mut String,
) -> Result<()> {
    write_json_array_level(connection, array, layout, layout.separator, 1, json)
}

fn write_json_array_level(
    connection: &Connection,
    array: &Value,
    layout: &JsonArrayLayout,
    separator: &str,
    level: usize,
    json: &mut String,
) -> Result<()> {
    let elements = turso_core::array_values_from_any(array)
        .ok_or_else(|| undefined_function("array_to_json", &[pg_type_name(array)]))?;
    json.push('[');
    for (i, element) in elements.iter().enumerate() {
        if i > 0 {
            json.push_str(separator);
        }
        let inner_level = level < layout.dimensions
            || (matches!(element, Value::Blob(_))
                && !matches!(layout.element, JsonElement::Bytea | JsonElement::Uuid));
        match element {
            Value::Null => json.push_str("null"),
            // Only the outermost level gets line feeds, as in PostgreSQL.
            _ if inner_level => {
                write_json_array_level(connection, element, layout, ",", level + 1, json)?
            }
            _ => write_json_element(
                connection,
                element,
                layout.element,
                layout.output.as_ref(),
                json,
            )?,
        }
    }
    json.push(']');
    Ok(())
}

fn write_json_element(
    connection: &Connection,
    element: &Value,
    kind: JsonElement,
    output: Option<&TextOutput>,
    json: &mut String,
) -> Result<()> {
    if let (JsonElement::Text, Some(output), false) = (kind, output, matches!(element, Value::Null))
    {
        write_json_string(&output.write(element)?, json);
        return Ok(());
    }
    match (kind, element) {
        // A regclass and a regtype are stored as the oid and written as the
        // name, as their output functions write them.
        (JsonElement::RegClass, Value::Numeric(Numeric::Integer(oid))) => {
            write_json_string(&regclass_text(connection, *oid), json)
        }
        (JsonElement::RegType, Value::Numeric(Numeric::Integer(oid))) => {
            write_json_string(&regtype_text(connection, *oid), json)
        }
        (JsonElement::Boolean, Value::Numeric(Numeric::Integer(0))) => json.push_str("false"),
        (JsonElement::Boolean, Value::Numeric(_)) => json.push_str("true"),
        // An array that a subquery gives has its elements in their text form,
        // and the text of a boolean is `t` or `f`.
        (JsonElement::Boolean, Value::Text(text)) => match parse_pg_bool(text.as_str()) {
            Some(true) => json.push_str("true"),
            Some(false) => json.push_str("false"),
            None => write_json_string(text.as_str(), json),
        },
        (JsonElement::Uuid, Value::Blob(_)) => {
            write_json_string(&crate::pg_type::uuid_output(element)?, json)
        }
        (JsonElement::Json, Value::Text(text)) => json.push_str(text.as_str()),
        // A jsonb value that a column stores is in the form jsonb_out writes
        // it. The value is read and written again all the same, so that a
        // function whose jsonb result has another form does not give other
        // JSON here.
        (JsonElement::Jsonb, Value::Text(text)) => {
            write_jsonb_text(&read_json_document(text.as_str())?, json)
        }
        (JsonElement::Date, Value::Numeric(Numeric::Integer(days))) => {
            let date = i32::try_from(*days)
                .map(crate::pg_type::date_text)
                .map_err(|_| LimboError::InternalError(format!("{days} is not a date")))?;
            write_json_string(&date, json)
        }
        (JsonElement::Time, Value::Numeric(Numeric::Integer(micros))) => {
            let text = crate::pg_type::time_text(*micros)
                .ok_or_else(|| LimboError::InternalError(format!("{micros} is not a time")))?;
            write_json_string(&text, json)
        }
        (JsonElement::Timestamp, Value::Numeric(Numeric::Integer(micros))) => {
            let text = crate::pg_type::timestamp_json_text(*micros)
                .ok_or_else(|| LimboError::InternalError(format!("{micros} is not a timestamp")))?;
            write_json_string(&text, json)
        }
        (JsonElement::Timestamptz, Value::Numeric(Numeric::Integer(micros))) => {
            let text = crate::pg_type::timestamptz_json_text(*micros).ok_or_else(|| {
                LimboError::InternalError(format!("{micros} is not a timestamptz"))
            })?;
            write_json_string(&text, json)
        }
        (JsonElement::Interval, Value::Blob(stored)) => {
            let interval = crate::pg_type::Interval::from_bytes(stored)
                .ok_or_else(|| LimboError::InternalError("a stored interval is 16 bytes".into()))?;
            write_json_string(&crate::pg_type::interval_text(interval), json)
        }
        // A numeric value is read as its text, such as `1.50`, and written as
        // numeric writes it, which is also a JSON number. NaN and the
        // infinities are not numbers, so they are strings.
        (JsonElement::Number | JsonElement::Float4, Value::Text(text)) => {
            match turso_core::format_numeric_text(text.as_str()) {
                Ok(number) => json.push_str(&number),
                Err(_) => write_json_string(text.as_str(), json),
            }
        }
        (JsonElement::Number, Value::Blob(stored)) => {
            let text = turso_core::stored_numeric_text(stored)?;
            return write_json_element(connection, &Value::build_text(text), kind, None, json);
        }
        (JsonElement::Float4, Value::Numeric(Numeric::Float(number))) => {
            let text = float4_text(f64::from(*number) as f32);
            if number.is_finite() {
                json.push_str(&text);
            } else {
                write_json_string(&text, json);
            }
        }
        (JsonElement::Text, Value::Numeric(number)) => {
            write_json_string(&Value::Numeric(*number).to_string(), json)
        }
        (_, Value::Numeric(Numeric::Integer(number))) => json.push_str(&number.to_string()),
        (_, Value::Numeric(Numeric::Float(number))) => {
            let text = float8_text(f64::from(*number));
            if number.is_finite() {
                json.push_str(&text);
            } else {
                // JSON has no infinity, so PostgreSQL writes it as a string.
                write_json_string(&text, json);
            }
        }
        (_, Value::Text(text)) => write_json_string(text.as_str(), json),
        (_, Value::Blob(bytes)) => {
            write_json_string(&format!("\\x{}", hex::encode(bytes.as_slice())), json)
        }
        (_, Value::Null) => json.push_str("null"),
    }
    Ok(())
}

/// The JSON document `json` in the form PostgreSQL's jsonb_out writes it,
/// read with the errors of jsonb_in. It is the stored form of a jsonb value.
pub(crate) fn jsonb_text(json: &str) -> Result<String> {
    let mut text = String::new();
    write_jsonb_text(&read_json_document(json)?, &mut text);
    Ok(text)
}

/// Writes the jsonb value `node` as PostgreSQL's jsonb_out writes it: a space
/// after each `,` and `:`, the fields of an object ordered by the length of
/// their names and then by their bytes, and numbers as numeric writes them.
///
/// A list of the steps that are left does the work, not a function that calls
/// itself for each level, for the reason that read_json_document gives.
fn write_jsonb_text(node: &JsonNode, out: &mut String) {
    enum Step<'a> {
        Node(&'a JsonNode),
        Name(&'a str),
        Text(&'static str),
    }
    let mut steps = vec![Step::Node(node)];
    while let Some(step) = steps.pop() {
        let node = match step {
            Step::Node(node) => node,
            Step::Name(name) => {
                push_json_string(name, out);
                out.push_str(": ");
                continue;
            }
            Step::Text(text) => {
                out.push_str(text);
                continue;
            }
        };
        match node {
            JsonNode::Null => out.push_str("null"),
            JsonNode::Bool(true) => out.push_str("true"),
            JsonNode::Bool(false) => out.push_str("false"),
            JsonNode::Number(number) => out.push_str(&number.to_string()),
            JsonNode::String(string) => push_json_string(string, out),
            JsonNode::Array(elements) => {
                out.push('[');
                steps.push(Step::Text("]"));
                // The steps are taken from the end, so they are pushed in
                // reverse order.
                for (i, element) in elements.iter().enumerate().rev() {
                    steps.push(Step::Node(element));
                    if i > 0 {
                        steps.push(Step::Text(", "));
                    }
                }
            }
            JsonNode::Object(fields) => {
                out.push('{');
                steps.push(Step::Text("}"));
                let mut fields: Vec<&(String, JsonNode)> = fields.iter().collect();
                fields.sort_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
                for (i, (name, value)) in fields.iter().enumerate().rev() {
                    steps.push(Step::Node(value));
                    steps.push(Step::Name(name));
                    if i > 0 {
                        steps.push(Step::Text(", "));
                    }
                }
            }
        }
    }
}

fn write_json_string(text: &str, json: &mut String) {
    json.push_str(&serde_json::to_string(text).expect("a string serializes"));
}

/// The nesting limit of the walk below, the same as core's jsonb parser. Past
/// it PostgreSQL also errors, at a depth that depends on max_stack_depth.
const MAX_JSON_DEPTH: usize = 1000;

pub(crate) fn invalid_json() -> LimboError {
    sqlstate_error(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        "invalid input syntax for type json",
        None,
    )
}

fn unsupported_unicode_escape() -> LimboError {
    sqlstate_error(
        ERRCODE_UNTRANSLATABLE_CHARACTER,
        "unsupported Unicode escape sequence",
        None,
    )
}

/// Copies the JSON value at `pos` into `out`, leaving out object fields whose
/// value is null. `depth` is the number of objects and arrays around it.
fn copy_without_null_fields(
    json: &str,
    pos: &mut usize,
    depth: usize,
    out: &mut String,
) -> Result<()> {
    let bytes = json.as_bytes();
    skip_json_whitespace(bytes, pos);
    if matches!(bytes[*pos], b'{' | b'[') && depth == MAX_JSON_DEPTH {
        return Err(sqlstate_error(
            ERRCODE_STATEMENT_TOO_COMPLEX,
            "stack depth limit exceeded",
            None,
        ));
    }
    match bytes[*pos] {
        b'{' => {
            *pos += 1;
            out.push('{');
            let mut first = true;
            loop {
                skip_json_whitespace(bytes, pos);
                match bytes[*pos] {
                    b'}' => break,
                    b',' => {
                        *pos += 1;
                        continue;
                    }
                    _ => {}
                }
                // Decoded even when the field is dropped, so a bad escape in
                // its key errors as in PostgreSQL.
                let key = decode_json_string(json, pos)?;
                skip_json_whitespace(bytes, pos);
                *pos += 1; // ':'
                skip_json_whitespace(bytes, pos);
                if bytes[*pos..].starts_with(b"null") {
                    *pos += 4;
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                push_json_string(&key, out);
                out.push(':');
                copy_without_null_fields(json, pos, depth + 1, out)?;
            }
            *pos += 1;
            out.push('}');
        }
        b'[' => {
            *pos += 1;
            out.push('[');
            let mut first = true;
            loop {
                skip_json_whitespace(bytes, pos);
                match bytes[*pos] {
                    b']' => break,
                    b',' => {
                        *pos += 1;
                        continue;
                    }
                    _ => {}
                }
                if !first {
                    out.push(',');
                }
                first = false;
                copy_without_null_fields(json, pos, depth + 1, out)?;
            }
            *pos += 1;
            out.push(']');
        }
        b'"' => {
            let string = decode_json_string(json, pos)?;
            push_json_string(&string, out);
        }
        // A number, true, false or null: copied as written.
        _ => {
            let start = *pos;
            while !matches!(
                bytes.get(*pos),
                None | Some(b',' | b']' | b'}' | b' ' | b'\t' | b'\n' | b'\r')
            ) {
                *pos += 1;
            }
            out.push_str(&json[start..*pos]);
        }
    }
    Ok(())
}

pub(crate) fn skip_json_whitespace(bytes: &[u8], pos: &mut usize) {
    while matches!(bytes.get(*pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        *pos += 1;
    }
}

/// Decodes the string literal at `pos` and moves `pos` past its closing quote.
fn decode_json_string(json: &str, pos: &mut usize) -> Result<String> {
    let bytes = json.as_bytes();
    let start = *pos;
    *pos += 1;
    loop {
        match bytes[*pos] {
            b'\\' => *pos += 2,
            b'"' => break,
            _ => *pos += 1,
        }
    }
    *pos += 1;
    let decoded: String = serde_json::from_str(&json[start..*pos]).map_err(|_| invalid_json())?;
    if decoded.contains('\0') {
        return Err(unsupported_unicode_escape());
    }
    Ok(decoded)
}

/// Writes a string the way PostgreSQL's escape_json() does: only quotes,
/// backslashes and control characters are escaped.
fn push_json_string(string: &str, out: &mut String) {
    out.push('"');
    for c in string.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn exec_textlike(args: &[Register], ignore_case: bool) -> Result<Option<Boolean>> {
    let (Some(text), Some(pattern)) = (
        args[0].get_value().cast_text_ref(),
        args[1].get_value().cast_text_ref(),
    ) else {
        return Ok(None);
    };
    if ignore_case {
        return Ok(Some(Boolean(like_matches(
            String::from_utf8_lossy(text.as_bytes())
                .to_lowercase()
                .as_bytes(),
            String::from_utf8_lossy(pattern.as_bytes())
                .to_lowercase()
                .as_bytes(),
            utf8_char_len,
        )?)));
    }
    Ok(Some(Boolean(like_matches(
        text.as_bytes(),
        pattern.as_bytes(),
        utf8_char_len,
    )?)))
}

/// The length of the UTF-8 character that starts at `text[at]`.
fn utf8_char_len(text: &[u8], at: usize) -> usize {
    let len = match text[at] {
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xFF => 4,
        _ => 1,
    };
    len.min(text.len() - at)
}

/// PostgreSQL's LIKE (MatchText in like_match.c): case-sensitive, `%` and `_`
/// wildcards, and `\` makes the next pattern character literal. Literals are
/// compared byte by byte, and `_` steps over what `char_len` gives for the
/// position: one UTF-8 character for text and one byte for bytea. A `%` with
/// the wildcards after it is skipped at once; on a later mismatch, matching
/// resumes after it at the next text position that starts with the literal
/// following it. Only the last `%` needs this: once the pattern after it
/// reaches another `%`, no other position for the earlier one can do better.
pub(crate) fn like_matches(
    text: &[u8],
    pattern: &[u8],
    char_len: fn(&[u8], usize) -> usize,
) -> Result<bool> {
    let next_char = |t: usize| t + char_len(text, t);
    let trailing_escape = || {
        sqlstate_error(
            ERRCODE_INVALID_ESCAPE_SEQUENCE,
            "LIKE pattern must not end with escape character",
            None,
        )
    };
    let (mut p, mut t) = (0, 0);
    // The pattern position after the last `%` and the text position from
    // which to look for its next match.
    let mut resume: Option<(usize, usize)> = None;
    loop {
        if t == text.len() {
            return Ok(pattern[p..].iter().all(|&b| b == b'%'));
        }
        let matched = match pattern.get(p) {
            Some(b'%') => {
                p += 1;
                while let Some(&wildcard @ (b'%' | b'_')) = pattern.get(p) {
                    if wildcard == b'_' {
                        if t == text.len() {
                            return Ok(false);
                        }
                        t = next_char(t);
                    }
                    p += 1;
                }
                match &pattern[p..] {
                    [] => return Ok(true),
                    [b'\\'] => return Err(trailing_escape()),
                    _ => {}
                }
                resume = Some((p, t));
                false
            }
            Some(b'_') => {
                p += 1;
                t = next_char(t);
                true
            }
            Some(b'\\') => {
                let Some(&literal) = pattern.get(p + 1) else {
                    return Err(trailing_escape());
                };
                p += 2;
                t += 1;
                literal == text[t - 1]
            }
            Some(&literal) => {
                p += 1;
                t += 1;
                literal == text[t - 1]
            }
            None => false,
        };
        if matched {
            continue;
        }
        let Some((resume_p, search_from)) = resume else {
            return Ok(false);
        };
        let first = match pattern[resume_p] {
            b'\\' => pattern[resume_p + 1],
            literal => literal,
        };
        // `first` starts a character, so a text byte equal to it does too.
        let Some(offset) = text[search_from..].iter().position(|&b| b == first) else {
            return Ok(false);
        };
        p = resume_p;
        t = search_from + offset;
        resume = Some((resume_p, t + 1));
    }
}

/// Rewrites a `LIKE ... ESCAPE` pattern to use `\` as the escape character,
/// as PostgreSQL's like_escape() does.
fn exec_like_escape(args: &[Register]) -> Result<Option<String>> {
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let pattern = args[0].get_value().to_string();
    let escape = args[1].get_value().to_string();
    let mut escape_chars = escape.chars();
    let result = match (escape_chars.next(), escape_chars.next()) {
        (None, _) => pattern.replace('\\', "\\\\"),
        (Some('\\'), None) => pattern,
        (Some(escape), None) => {
            let mut result = String::with_capacity(pattern.len());
            let mut after_escape = false;
            for c in pattern.chars() {
                if c == escape && !after_escape {
                    result.push('\\');
                    after_escape = true;
                    continue;
                }
                if c == '\\' && !after_escape {
                    result.push('\\');
                }
                result.push(c);
                after_escape = false;
            }
            result
        }
        _ => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_ESCAPE_SEQUENCE,
                "invalid escape string: Escape string must be empty or one character.",
                None,
            ));
        }
    };
    Ok(Some(result))
}

/// Converts a SIMILAR TO pattern to a regular expression, as PostgreSQL's
/// similar_to_escape() does. Without an ESCAPE argument, `\` is the escape.
fn exec_similar_to_escape(args: &[Register]) -> Result<Option<String>> {
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let pattern = args[0].get_value().to_string();
    let escape = args
        .get(1)
        .map_or_else(|| "\\".to_string(), |arg| arg.get_value().to_string());
    turso_pg_parser::translator::similar_to_regex(&pattern, &escape)
        .map(Some)
        .map_err(crate::error::sql_parse_error)
}

fn exec_pg_encoding_to_char(encoding: i64) -> &'static str {
    match encoding {
        6 => "UTF8",
        0 => "SQL_ASCII",
        _ => "UTF8",
    }
}

/// The name of a type as `format_type` prints it, where the connection also
/// knows the types made by CREATE TYPE and CREATE DOMAIN.
fn format_type_in(connection: &Connection, type_oid: i64, typemod: Option<i64>) -> String {
    if type_oid == 0 {
        return "-".to_string();
    }
    crate::pg_type::type_format_name(Some(connection), type_oid, typemod)
        .unwrap_or_else(|| "???".to_string())
}

/// The name of a type as `format_type` prints it: `-` for the oid 0 and `???`
/// for an oid that no type of tursopg has.
pub(crate) fn format_type(type_oid: i64, typemod: Option<i64>) -> String {
    if type_oid == 0 {
        return "-".to_string();
    }
    crate::pg_type::type_format_name(None, type_oid, typemod).unwrap_or_else(|| "???".to_string())
}

/// pg_input_is_valid(text, type) → boolean
/// Returns true if the text is valid input for the given type.
fn exec_pg_input_is_valid(
    conn: &Arc<Connection>,
    input: &Value,
    type_name: &Value,
) -> Result<Option<Boolean>> {
    let Value::Text(type_name) = type_name else {
        return Ok(None);
    };
    let input = match input {
        Value::Text(text) => text.as_str().to_string(),
        Value::Null => return Ok(None),
        other => other.to_string(),
    };
    // FIXME(pg-class): Catalog row types are missing from type lookup. PostgreSQL
    // gives pg_class a composite row type whose INPUT is record_in, so
    // pg_input_is_valid('1', 'pg_class') returns false for a malformed record.
    // We instead raise 42704 before checking the input. The pg_class work must
    // register relation row types in pg_type, expose their field types, and
    // connect them to record_in. Then flip pg-input-is-valid-catalog-row-type
    // in postgres/conformance/pg-sqltests/functions.sqltest: keep PostgreSQL's
    // expected result and remove @compat-gap and the expect @tursopg block.
    let error = validate_pg_input(conn, &input, type_name.as_str())?;
    Ok(Some(Boolean(error.is_none())))
}

/// `pg_get_indexdef(index)` and `pg_get_indexdef(index, column, pretty)`.
/// A column of 0 asks for the whole statement.
fn exec_pg_get_indexdef(conn: &Connection, args: &[Register]) -> Result<Option<String>> {
    let Some(oid) = oid_arg(args, 0)? else {
        return Ok(None);
    };
    let part = match args {
        [_] => IndexDefinitionPart::Statement { pretty: false },
        [_, column, pretty] => {
            let (Some(column), Some(pretty)) = (
                column.get_value().as_int(),
                pretty_argument(Some(pretty.get_value()))?,
            ) else {
                return Ok(None);
            };
            match column {
                0 => IndexDefinitionPart::Statement { pretty },
                column => IndexDefinitionPart::Key(column),
            }
        }
        _ => unreachable!("pg_get_indexdef takes 1 or 3 arguments"),
    };
    Ok(crate::catalog::pg_get_indexdef(conn, oid, part))
}

/// `pg_get_triggerdef(oid [, pretty])`: the CREATE TRIGGER statement of a
/// trigger, NULL for an oid that no trigger has. The function is strict.
fn exec_pg_get_triggerdef(conn: &Connection, args: &[Register]) -> Result<Option<String>> {
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let Some(oid) = oid_arg(args, 0)? else {
        return Ok(None);
    };
    let pretty = args
        .get(1)
        .is_some_and(|arg| arg.get_value().as_int() == Some(1));
    Ok(crate::triggers::trigger_definition(conn, oid, pretty))
}

fn exec_pg_get_expr(conn: &Connection, args: &[Register]) -> Result<Option<String>> {
    match args.first().map(Register::get_value) {
        Some(Value::Text(expression)) => {
            if args[1..]
                .iter()
                .any(|arg| matches!(arg.get_value(), Value::Null))
            {
                return Ok(None);
            }
            // The expressions and the predicate of an index are stored as
            // the oid of the index. A user can write the same text, so the
            // relation must be the table of that index.
            if let Some(stored) = crate::indexes::index_expression(expression.as_str()) {
                let Some(relation) = oid_arg(args, 1)? else {
                    return Ok(None);
                };
                return Ok(crate::catalog::index_expression_text(
                    conn, stored, relation,
                ));
            }
            // A column default is stored as its oid. The default is
            // printed with the column names of its own table, whatever the
            // relation argument is.
            if let Some(oid) = crate::attrdefs::default_reference(expression.as_str()) {
                return Ok(crate::catalog::column_default_text(conn, oid));
            }
            // The expression of a CHECK is stored as the oid of its
            // constraint, and belongs to the table of that constraint.
            if let Some(oid) = crate::constraints::check_expression(expression.as_str()) {
                let Some(relation) = oid_arg(args, 1)? else {
                    return Ok(None);
                };
                return Ok(crate::constraints::check_expression_text(
                    conn, oid, relation,
                ));
            }
            // A condition of a policy is stored in a form that only the
            // frontend reads, as a pg_node_tree is. The form names the
            // table of the policy, so the relation argument is not used.
            if let Some(text) = crate::policies::stored_condition_text(conn, expression.as_str()) {
                return Ok(Some(text));
            }

            // Any other text is shown as it is.
            Ok(Some(expression.as_str().to_string()))
        }
        Some(Value::Null) => Ok(None),
        Some(expression) => {
            let arg_types = [pg_type_name(expression), "oid", "boolean"];
            Err(undefined_function("pg_get_expr", &arg_types[..args.len()]))
        }
        None => unreachable!("pg_get_expr takes 2 or 3 arguments"),
    }
}

/// The error of PostgreSQL for a call with arguments of types that no
/// function of this name accepts.
pub(crate) fn undefined_function(name: &str, arg_types: &[&str]) -> LimboError {
    sqlstate_error_with_hint(
        ERRCODE_UNDEFINED_FUNCTION,
        format!("function {name}({}) does not exist", arg_types.join(", ")),
        "No function matches the given name and argument types. You might need to add explicit type casts.",
    )
}

fn undefined_operator(left_type: &str, op: &str, right_type: &str) -> LimboError {
    undefined_operator_of(op, &[left_type, right_type])
}

/// The 42883 error for an operator with one operand (a prefix operator) or two.
pub(crate) fn undefined_operator_of(op: &str, operand_types: &[&str]) -> LimboError {
    let signature = match operand_types {
        [operand] => format!("{op} {operand}"),
        [left, right] => format!("{left} {op} {right}"),
        _ => unreachable!("an operator has one or two operands"),
    };
    sqlstate_error(
        ERRCODE_UNDEFINED_FUNCTION,
        format!("operator does not exist: {signature}"),
        None,
    )
}

/// FIXME(pg-catalog): This guesses the PostgreSQL type of an argument from the storage class of its value, because the arguments have no types. The typed expression tree replaces it.
/// The PostgreSQL type that a value of the engine has, for error messages.
fn pg_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "unknown",
        Value::Numeric(Numeric::Integer(_)) => "integer",
        Value::Numeric(Numeric::Float(_)) => "numeric",
        Value::Text(_) => "text",
        Value::Blob(_) => "bytea",
    }
}

/// What is wrong with text as input of a type: PostgreSQL's message and
/// SQLSTATE.
type InputError = (String, String);

/// What is wrong with `input` as text of the type that `type_name` names, or
/// None when the type reads it. `type_name` is resolved as a statement
/// resolves a type name (see `lookup_type_name`), so a name of no type fails
/// with 42704. `pg_input_is_valid` and `pg_input_error_info` both read this.
pub(crate) fn validate_pg_input(
    conn: &Arc<Connection>,
    input: &str,
    type_name: &str,
) -> Result<Option<InputError>> {
    let ty = lookup_type_name(conn, type_name)?;
    // FIXME(pg-catalog): The text of an array, of an enum or a domain, and of a row type is not checked, because none of them has an INPUT. An INPUT for each type made by CREATE TYPE and for arrays replaces this refusal (see `Type::input`).
    if let NamedTypeKind::BuiltIn { oid, .. } = ty.kind {
        if crate::pg_type::built_in_type(oid).is_none() {
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("type \"{}\" is not supported", ty.written_name),
                None,
            ));
        }
    }
    let element_name = match ty.kind {
        NamedTypeKind::BuiltIn { typname, .. } => typname,
        NamedTypeKind::Custom { .. } | NamedTypeKind::RowOfRelation => ty.written_name.as_str(),
    };
    let not_supported = || {
        sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "checking the input of type {element_name}{} is not supported",
                "[]".repeat(ty.array_dimensions as usize)
            ),
            None,
        )
    };
    let NamedTypeKind::BuiltIn { oid, typname } = ty.kind else {
        return Err(not_supported());
    };
    if ty.array_dimensions > 0 {
        return Err(not_supported());
    }
    let modifier = ty
        .modifiers
        .first()
        .and_then(|modifier| usize::try_from(*modifier).ok());
    if let Some(read) = type_input(oid) {
        let error = input_error_of(read(Some(conn), input));
        // FIXME(pg-catalog): An INPUT takes no type modifier, where PostgreSQL's input function takes the typmod, so the length of a varchar or bpchar is checked here, after the INPUT. An INPUT that takes the modifier replaces this.
        if error.is_none() && (typname == "varchar" || typname == "bpchar") {
            return Ok(hand_written_input_error(typname, modifier, input).flatten());
        }
        return Ok(error);
    }
    hand_written_input_error(typname, modifier, input).ok_or_else(not_supported)
}

/// What is wrong with `text` as input of the built-in type whose pg_type row
/// is named `typname`, for a caller that already holds the type. The caller
/// has no connection, so only a type that does not look at the database is
/// read by its INPUT.
pub(crate) fn built_in_input_error(typname: &str, text: &str) -> Option<InputError> {
    let read = built_in_type_named(typname)
        .filter(|(_, _, dimensions_of_name)| *dimensions_of_name == 0)
        .and_then(|(oid, _, _)| type_input(oid));
    match read {
        Some(read) => input_error_of(read(None, text)),
        None => hand_written_input_error(typname, None, text).flatten(),
    }
}

fn input_error_of(read: Result<Value>) -> Option<InputError> {
    match read {
        Ok(_) => None,
        Err(LimboError::Dialect(error)) => Some((error.message, error.code.to_string())),
        Err(other) => Some((
            other.to_string(),
            ERRCODE_INVALID_TEXT_REPRESENTATION.to_string(),
        )),
    }
}

/// FIXME(pg-catalog): This hand-codes the input function (typinput) of each built-in type that has no INPUT yet, by the name of its pg_type row. An arm goes away when its type gets an INPUT (see `type_input`).
/// What is wrong with `input` as text of the built-in type `typname`, with
/// the length `type_mod` when the type name gave one. The outer None is a
/// type this function does not read.
fn hand_written_input_error(
    typname: &str,
    type_mod: Option<usize>,
    input: &str,
) -> Option<Option<InputError>> {
    let trimmed = input.trim();
    Some(match typname {
        "numeric" => match trimmed.parse::<f64>() {
            Ok(v) if v.is_nan() || v.is_infinite() => Some((
                format!("invalid input syntax for type numeric: \"{input}\""),
                "22P02".to_string(),
            )),
            Ok(_) => None,
            Err(_) => Some((
                format!("invalid input syntax for type numeric: \"{input}\""),
                "22P02".to_string(),
            )),
        },
        "text" => None,
        "varchar" => {
            if let Some(max_len) = type_mod {
                if trimmed.chars().count() > max_len {
                    return Some(Some((
                        format!("value too long for type character varying({max_len})"),
                        "22001".to_string(),
                    )));
                }
            }
            None
        }
        "bpchar" => {
            if let Some(max_len) = type_mod {
                if trimmed.chars().count() > max_len {
                    return Some(Some((
                        format!("value too long for type character({max_len})"),
                        "22001".to_string(),
                    )));
                }
            }
            None
        }
        "json" | "jsonb" => {
            if is_valid_json(trimmed) {
                None
            } else {
                let type_label = if typname == "jsonb" { "jsonb" } else { "json" };
                Some((
                    format!("invalid input syntax for type {type_label}: \"{input}\""),
                    "22P02".to_string(),
                ))
            }
        }
        "bytea" => {
            // Accept \x hex format
            if let Some(hex) = trimmed.strip_prefix("\\x") {
                if hex.len() % 2 == 0 && hex.chars().all(|c| c.is_ascii_hexdigit()) {
                    None
                } else {
                    Some((
                        format!("invalid input syntax for type bytea: \"{input}\""),
                        "22P02".to_string(),
                    ))
                }
            } else {
                // Plain text is valid bytea input (escape format)
                None
            }
        }
        _ => return None,
    })
}

/// The value of a PostgreSQL boolean literal such as 'yes', ' off' or 'tr',
/// as PostgreSQL's boolean input (boolin) reads it: white space around the
/// text does not matter, and [`parse_bool`] reads the remaining text.
/// None when the text is not a boolean literal.
pub(crate) fn parse_pg_bool(text: &str) -> Option<bool> {
    // The white space is the white space of C's isspace, which includes the
    // vertical tab. Rust's is_ascii_whitespace does not include it.
    parse_bool(text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\u{b}'))
}

/// The value of `text` as PostgreSQL's parse_bool reads it: a prefix of true,
/// false, yes or no, a prefix of on or off with two letters or more, 1 or 0,
/// in any case. It does not remove white space. The input of the type boolean
/// and the Boolean settings both use it.
pub(crate) fn parse_bool(text: &str) -> Option<bool> {
    let word = text.to_ascii_lowercase();
    let is_prefix = |full: &str, min_len: usize| word.len() >= min_len && full.starts_with(&word);
    if is_prefix("true", 1) || is_prefix("yes", 1) || is_prefix("on", 2) || word == "1" {
        Some(true)
    } else if is_prefix("false", 1) || is_prefix("no", 1) || is_prefix("off", 2) || word == "0" {
        Some(false)
    } else {
        None
    }
}

/// Minimal JSON validation without requiring serde_json.
fn is_valid_json(s: &str) -> bool {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return false;
    }
    // Quick structural check: must start with {, [, ", digit, true, false, or null
    let first = trimmed.as_bytes()[0];
    match first {
        b'{' => trimmed.ends_with('}') && validate_json_braces(trimmed),
        b'[' => trimmed.ends_with(']') && validate_json_braces(trimmed),
        b'"' => trimmed.len() >= 2 && trimmed.ends_with('"'),
        b't' => trimmed == "true",
        b'f' => trimmed == "false",
        b'n' => trimmed == "null",
        b'0'..=b'9' | b'-' => trimmed.parse::<f64>().is_ok(),
        _ => false,
    }
}

/// Check that braces/brackets are balanced in a JSON string.
fn validate_json_braces(s: &str) -> bool {
    let mut stack = Vec::new();
    let mut in_string = false;
    let mut escape = false;

    for ch in s.chars() {
        if escape {
            escape = false;
            continue;
        }
        if ch == '\\' && in_string {
            escape = true;
            continue;
        }
        if ch == '"' {
            in_string = !in_string;
            continue;
        }
        if in_string {
            continue;
        }
        match ch {
            '{' => stack.push('}'),
            '[' => stack.push(']'),
            '}' | ']' => {
                if stack.pop() != Some(ch) {
                    return false;
                }
            }
            _ => {}
        }
    }
    stack.is_empty() && !in_string
}

mod call;
mod datum;
pub(crate) mod error;
mod numutils;
pub(crate) use numutils::pg_strtoint64;
pub(crate) mod session;

// src/backend/utils/adt, src/backend/access/nbtree/nbtcompare.c,
// src/backend/access/hash/hashfunc.c and src/common/hashfn.c.
mod acl;
mod array_userfuncs;
mod arrayfuncs;
pub(crate) mod arrayutils;
mod ascii;
mod bool;
mod cash;
mod char;
mod cryptohashfuncs;
mod date;
pub(crate) use date::anytime_typmod_check;
mod datetime;
mod dbsize;
mod domains;
mod encode;
mod enum_funcs;
mod float;
mod foreign;
mod format_type;
mod formatting;
mod geo_ops;
mod hashfn;
mod hashfunc;
mod int;
mod int8;
mod json;
mod jsonb;
mod jsonb_op;
mod jsonfuncs;
mod like;
pub(crate) mod lsyscache;
mod mac;
mod mac8;
mod mbutils;
mod misc;
mod multirangetypes;
mod name;
mod namespace;
mod nbtcompare;
mod network;
pub(crate) mod numeric;
mod oid;
mod oracle_compat;
mod orderedsetaggs;
mod partitionfuncs;
mod pg_crc;
pub(crate) mod pg_locale;
mod pg_lsn;
mod pg_publication;
mod pg_strong_random;
mod pqformat;
mod pseudorandomfuncs;
mod pseudotypes;
pub(crate) mod quote;
mod rangetypes;
mod regex;
mod regexp;
pub(crate) mod regproc;
mod rowtypes;
pub(crate) mod ruleutils;
mod tid;
mod timestamp;
pub(crate) use timestamp::anytimestamp_typmod_check;
mod uuid;
mod varbit;
mod varchar;
mod varlena;
mod version;
mod windowfuncs;
mod xid;

use std::collections::HashMap;
use std::sync::OnceLock;
use turso_pg_catalog::{Oid, PgProc};

pub(crate) use call::{oid_function_call, Call, Internal, ResultColumn, Site, INVALID_OID};
pub(crate) use session::{EnumLabel, EnumType, FixedSession, ProcDescription, Session};

/// A port of one C function of PostgreSQL that returns one value.
type PgFunction = fn(&Call<'_>) -> Result<Value>;

/// A port of one C function of PostgreSQL that returns a set: all the rows
/// of one call, in order. A row has one value, or one value for each column
/// when the function returns rows of several columns. The engine reads only
/// the rows that the statement needs.
type PgSetFunction = fn(&Call<'_>) -> Result<Rows>;

/// The rows of one call of a function that returns a set.
type Rows = Box<dyn Iterator<Item = Result<Vec<Value>>> + Send>;

/// A port and the name of the C function that it ports (pg_proc.prosrc).
struct Port {
    symbol: &'static str,
    function: PgFunction,
}

/// A port of a function that returns a set, and the name of its C function.
struct SetPort {
    symbol: &'static str,
    function: PgSetFunction,
}

/// A port of one C function of PostgreSQL that returns one composite value
/// (a function that returns `record`, with or without OUT parameters): the
/// value of each column, or None for a NULL row. The module has no stored
/// form of a composite value, so only a call in FROM, which gives each
/// column of the row as a column of the scan, runs such a port.
type PgRowFunction = fn(&Call<'_>) -> Result<Option<Vec<Value>>>;

/// A port of a function that returns one row, and the name of its C
/// function.
struct RowPort {
    symbol: &'static str,
    function: PgRowFunction,
}

/// Lists ports by the names of their Rust functions, which are the names of
/// the C functions.
macro_rules! ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::Port { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use ports;

/// [ports] for functions that return a set.
macro_rules! set_ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::SetPort { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use set_ports;

/// [ports] for functions that return one row.
macro_rules! row_ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::RowPort { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use row_ports;

/// The ports of each source file of PostgreSQL.
const FAMILIES: &[&[Port]] = &[
    acl::PORTS,
    array_userfuncs::PORTS,
    arrayfuncs::PORTS,
    ascii::PORTS,
    bool::PORTS,
    cash::PORTS,
    char::PORTS,
    cryptohashfuncs::PORTS,
    date::PORTS,
    dbsize::PORTS,
    domains::PORTS,
    encode::PORTS,
    enum_funcs::PORTS,
    float::PORTS,
    foreign::PORTS,
    format_type::PORTS,
    formatting::PORTS,
    geo_ops::PORTS,
    hashfunc::PORTS,
    int8::PORTS,
    int::PORTS,
    json::PORTS,
    jsonb::PORTS,
    jsonb_op::PORTS,
    jsonfuncs::PORTS,
    like::PORTS,
    mac8::PORTS,
    mac::PORTS,
    mbutils::PORTS,
    misc::PORTS,
    multirangetypes::PORTS,
    name::PORTS,
    namespace::PORTS,
    nbtcompare::PORTS,
    network::PORTS,
    numeric::PORTS,
    oid::PORTS,
    oracle_compat::PORTS,
    orderedsetaggs::PORTS,
    partitionfuncs::PORTS,
    pg_crc::PORTS,
    pg_lsn::PORTS,
    pseudorandomfuncs::PORTS,
    pseudotypes::PORTS,
    quote::PORTS,
    rangetypes::PORTS,
    regexp::PORTS,
    regproc::PORTS,
    rowtypes::PORTS,
    tid::PORTS,
    timestamp::PORTS,
    uuid::PORTS,
    varbit::PORTS,
    varchar::PORTS,
    varlena::PORTS,
    pg_publication::PORTS,
    ruleutils::PORTS,
    version::PORTS,
    windowfuncs::PORTS,
    xid::PORTS,
];

/// The ports of the functions that return a set, of each source file.
const SET_FAMILIES: &[&[SetPort]] = &[
    acl::SET_PORTS,
    array_userfuncs::SET_PORTS,
    arrayfuncs::SET_PORTS,
    ascii::SET_PORTS,
    bool::SET_PORTS,
    cash::SET_PORTS,
    char::SET_PORTS,
    cryptohashfuncs::SET_PORTS,
    date::SET_PORTS,
    dbsize::SET_PORTS,
    domains::SET_PORTS,
    encode::SET_PORTS,
    enum_funcs::SET_PORTS,
    float::SET_PORTS,
    foreign::SET_PORTS,
    format_type::SET_PORTS,
    formatting::SET_PORTS,
    geo_ops::SET_PORTS,
    hashfunc::SET_PORTS,
    int8::SET_PORTS,
    int::SET_PORTS,
    json::SET_PORTS,
    jsonb::SET_PORTS,
    jsonb_op::SET_PORTS,
    jsonfuncs::SET_PORTS,
    like::SET_PORTS,
    mac8::SET_PORTS,
    mac::SET_PORTS,
    mbutils::SET_PORTS,
    misc::SET_PORTS,
    multirangetypes::SET_PORTS,
    name::SET_PORTS,
    namespace::SET_PORTS,
    nbtcompare::SET_PORTS,
    network::SET_PORTS,
    numeric::SET_PORTS,
    oid::SET_PORTS,
    oracle_compat::SET_PORTS,
    orderedsetaggs::SET_PORTS,
    partitionfuncs::SET_PORTS,
    pg_crc::SET_PORTS,
    pg_lsn::SET_PORTS,
    pseudorandomfuncs::SET_PORTS,
    pseudotypes::SET_PORTS,
    quote::SET_PORTS,
    rangetypes::SET_PORTS,
    regexp::SET_PORTS,
    regproc::SET_PORTS,
    rowtypes::SET_PORTS,
    tid::SET_PORTS,
    timestamp::SET_PORTS,
    uuid::SET_PORTS,
    varbit::SET_PORTS,
    varchar::SET_PORTS,
    varlena::SET_PORTS,
    pg_publication::SET_PORTS,
    ruleutils::SET_PORTS,
    version::SET_PORTS,
    windowfuncs::SET_PORTS,
    xid::SET_PORTS,
];

/// The ports of the functions that return one row, of each source file
/// that has one.
const ROW_FAMILIES: &[&[RowPort]] = &[jsonfuncs::ROW_PORTS, misc::ROW_PORTS];

/// The language of a pg_proc row whose `prosrc` names a C function of the
/// server (pg_language row `internal`).
const INTERNAL_LANGUAGE: Oid = 12;

/// The port that runs the pg_proc row with the oid `function`, or None when
/// the row's C function has no port or returns a set. The typer refuses a
/// call of a function with no port (SQLSTATE 0A000). A built-in row written
/// in SQL (prolang `sql`) has no port, because it has no C function: name
/// binding puts its body in place of the call, as for a function of a user.
fn implementation(function: Oid) -> Option<PgFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

/// [implementation] for a row that returns a set (`proretset`).
fn set_implementation(function: Oid) -> Option<PgSetFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgSetFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            SET_FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

/// [implementation] for a row that returns one row of the type `record`
/// and no set.
fn row_implementation(function: Oid) -> Option<PgRowFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgRowFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            ROW_FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

/// The name of the C function of the pg_proc row with the oid `function`,
/// or None when the row is not of the language `internal`.
fn internal_symbol(function: Oid) -> Option<&'static str> {
    let row = PgProc::by_oid(function)?;
    (row.prolang == INTERNAL_LANGUAGE).then_some(row.prosrc)
}

fn by_symbol<F>(ports: impl Iterator<Item = (&'static str, F)>) -> HashMap<&'static str, F> {
    let mut by_symbol = HashMap::new();
    for (symbol, function) in ports {
        let previous = by_symbol.insert(symbol, function);
        assert!(previous.is_none(), "two ports of {symbol}");
    }
    by_symbol
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_name_of_a_role_that_is_not_in_the_catalog_is_an_error() {
        let with_alice = RoleCatalog::new(
            &[vec![
                Value::from_i64(1),
                Value::build_text("alice"),
                Value::from_i64(0),
                Value::from_i64(1),
                Value::from_i64(0),
            ]],
            &[],
        )
        .unwrap();
        let without_alice = RoleCatalog::new(&[], &[]).unwrap();
        let alice = with_alice.get_by_name("alice").unwrap().id;
        assert_eq!(role_name_in(&with_alice, alice).unwrap(), "alice");

        let error = role_name_in(&without_alice, alice).unwrap_err();
        assert_eq!(error.to_string(), "invalid role OID: 16385");
        assert_eq!(
            role_name_in(&without_alice, RoleId::SUPERUSER).unwrap(),
            "postgres"
        );
    }

    #[test]
    fn array_to_json_writes_nonfinite_floats_as_strings() {
        let record = turso_core::types::ImmutableRecord::from_values(
            &[
                Value::from_f64(f64::INFINITY),
                Value::from_f64(f64::NEG_INFINITY),
                Value::from_f64(f64::NAN),
                Value::from_f64(1.5),
            ],
            4,
        )
        .unwrap();
        let layout = JsonArrayLayout {
            element: JsonElement::Number,
            dimensions: 1,
            output: None,
            separator: ",",
        };
        let (io, db) = crate::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        drop(io);
        let connection = crate::PgConnection::connect(&db).unwrap();
        let mut json = String::new();
        write_json_array(
            connection.inner(),
            &Value::Blob(record.as_blob().clone()),
            &layout,
            &mut json,
        )
        .unwrap();
        assert_eq!(json, r#"["Infinity","-Infinity","NaN",1.5]"#);
    }

    use std::collections::HashSet;
    use turso_core::LimboError;
    use turso_pg_catalog::PG_PROC;

    /// A port must be the C function of some pg_proc row, or nothing can
    /// call it. A port in `PORTS` is of rows that return one value, and a
    /// port in `SET_PORTS` of rows that return a set.
    #[test]
    fn every_port_is_the_function_of_a_pg_proc_row() {
        let symbols = |set: bool| -> HashSet<&str> {
            PG_PROC
                .iter()
                .filter(|row| row.prolang == INTERNAL_LANGUAGE && row.proretset == set)
                .map(|row| row.prosrc)
                .collect()
        };
        let scalar = symbols(false);
        for port in FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(scalar.contains(symbol), "no pg_proc row runs {symbol}");
        }
        let set = symbols(true);
        for port in SET_FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(
                set.contains(symbol),
                "no pg_proc row that returns a set runs {symbol}"
            );
        }
        let row: HashSet<&str> = PG_PROC
            .iter()
            .filter(|row| {
                row.prolang == INTERNAL_LANGUAGE
                    && !row.proretset
                    && row.prorettype == lsyscache::RECORDOID
            })
            .map(|row| row.prosrc)
            .collect();
        for port in ROW_FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(
                row.contains(symbol),
                "no pg_proc row that returns one record runs {symbol}"
            );
        }
    }

    /// Prints how many pg_proc rows have a port. Run with `--nocapture`.
    #[test]
    fn coverage() {
        let ported = PG_PROC
            .iter()
            .filter(|row| {
                implementation(row.oid).is_some()
                    || set_implementation(row.oid).is_some()
                    || row_implementation(row.oid).is_some()
            })
            .count();
        println!("{ported} of {} pg_proc rows have a port", PG_PROC.len());
    }

    /// The first pg_proc row that the C function `symbol` runs.
    pub(super) fn row_of(symbol: &str) -> &'static PgProc {
        PG_PROC
            .iter()
            .find(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == symbol)
            .unwrap_or_else(|| panic!("no pg_proc row runs {symbol}"))
    }

    /// The result of the port of the C function `symbol` on `args`, in a
    /// [FixedSession] with its first settings, with no collation and no
    /// expression. A test that needs a collation, the types of an expression
    /// or other settings calls [oid_function_call] with them.
    pub(super) fn call(symbol: &str, args: &[Value]) -> Result<Value> {
        oid_function_call(
            row_of(symbol).oid,
            &Site::DIRECT,
            &FixedSession::default(),
            args,
        )
    }

    pub(super) fn run(symbol: &str, args: &[Value]) -> Value {
        call(symbol, args).unwrap()
    }

    /// The SQLSTATE and the message of the error of a call.
    pub(super) fn error_of(symbol: &str, args: &[Value]) -> (&'static str, String) {
        match call(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// The rows of the port of the C function `symbol`, which returns a
    /// set, on `args`. The session and the expression are those of [call].
    pub(super) fn call_set(symbol: &str, args: &[Value]) -> Result<Vec<Vec<Value>>> {
        let row = PG_PROC
            .iter()
            .find(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == symbol && row.proretset)
            .unwrap_or_else(|| panic!("no pg_proc row that returns a set runs {symbol}"));
        let port = set_implementation(row.oid).unwrap_or_else(|| panic!("no port of {symbol}"));
        let session = FixedSession::default();
        port(&Call::new(&Site::DIRECT, &session, args))?.collect()
    }

    pub(super) fn run_set(symbol: &str, args: &[Value]) -> Vec<Vec<Value>> {
        call_set(symbol, args).unwrap()
    }

    /// The SQLSTATE and the message of the error of a call of a function
    /// that returns a set.
    pub(super) fn set_error_of(symbol: &str, args: &[Value]) -> (&'static str, String) {
        match call_set(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// An integer datum.
    pub(super) fn i(value: impl Into<i64>) -> Value {
        Value::from_i64(value.into())
    }

    pub(super) fn int16(value: Value) -> i16 {
        datum::get_int16(&value)
    }

    pub(super) fn int32(value: Value) -> i32 {
        datum::get_int32(&value)
    }
}
