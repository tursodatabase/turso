//! The forms of a value outside the engine: the text and the binary form
//! that the pgwire server sends and receives, and the text that
//! `COPY` writes and reads.
//!
//! Each form is the work of a function of the type of the value, which
//! pg_type names: `typoutput` writes the text, `typsend` the binary form,
//! `typinput` reads the text and `typreceive` the binary form. The frontend
//! has no other code for the form of any type.

use std::sync::Arc;

use crate::functions::lsyscache::{
    get_base_type_and_typmod, get_element_type, get_multirange_range, get_range_subtype,
    get_typlen, BYTEAOID, FLOAT8OID, INT2OID, INT4OID, INT8OID, TYPTYPE_BASE, TYPTYPE_COMPOSITE,
    TYPTYPE_DOMAIN, TYPTYPE_ENUM, TYPTYPE_MULTIRANGE, TYPTYPE_PSEUDO, TYPTYPE_RANGE,
};
use crate::functions::session::Session;
use crate::functions::{datum, oid_function_call, Site, INVALID_OID};
use crate::typing::Oid;
use turso_core::{ast, Connection, Result, Value};
use turso_pg_catalog::{PgProc, PgType};

use crate::environment::{input_function_call, unsupported};
use crate::runtime::ConnectionSession;

/// The oid of the type `text` in pg_type.
const TEXTOID: Oid = 25;

/// The type of a result column, which says how its values are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextType(Option<ast::DialectType>);

impl TextType {
    /// The type of result column `index` of `stmt`.
    pub fn of_column(stmt: &crate::Statement, index: usize) -> Self {
        if stmt.get_query_mode() != turso_core::QueryMode::Normal {
            return Self::of_explain_column(stmt, index);
        }
        let info = stmt
            .get_column_type_info(index)
            .expect("the column is a column of the statement");
        Self(info.and_then(|info| info.dialect_type))
    }

    /// The type of result column `index` of an EXPLAIN, which prints the
    /// engine's plan.
    // FIXME(pg-explain): workaround for the missing printer of PostgreSQL
    // plans. EXPLAIN prints the engine's plan, whose columns have no type of
    // PostgreSQL. A column that the engine declares INTEGER is written as
    // int8, the others as text. PostgreSQL 18.7 returns one column
    // "QUERY PLAN" of type text. A printer of PostgreSQL plans replaces this.
    fn of_explain_column(stmt: &crate::Statement, index: usize) -> Self {
        let declared = stmt
            .get_column_type_name(index)
            .expect("the column is a column of the statement");
        Self((declared == "INTEGER").then_some(ast::DialectType {
            id: ast::TypeId(INT8OID),
            modifier: ast::TypeMod(-1),
        }))
    }

    /// The type that the typer gave each parameter of `stmt`, by the
    /// number of the parameter less 1.
    pub fn of_parameters(stmt: &crate::Statement) -> Vec<ast::DialectType> {
        stmt.parameters()
            .dialect_types()
            .map_or_else(Vec::new, <[ast::DialectType]>::to_vec)
    }

    /// The pg_type oid and the modifier of the column, as the row
    /// description of the wire protocol gives them.
    // FIXME(pg-typer-contract): a statement of the engine gives its columns
    // no type of the dialect. PostgreSQL has a type for each column of each
    // statement. Such a column holds text or NULL in the engine, so it is
    // described as `text`. A value of it that is not text is refused.
    pub(crate) fn oid_and_modifier(&self) -> (Oid, i32) {
        match self.0 {
            Some(ty) => (ty.id.0, ty.modifier.0),
            None => (TEXTOID, -1),
        }
    }

    /// The pg_type oid, the length (pg_type.typlen) and the modifier that
    /// the row description gives a column of this type. For a domain the
    /// oid and the modifier are the base type of the domain and the
    /// modifier that the domain gives it: SendRowDescriptionMessage calls
    /// getBaseTypeAndTypmod. The length of a domain is the length of its
    /// base type.
    pub fn described(&self, connection: &Connection) -> Result<(Oid, i16, i32)> {
        let (oid, modifier) = self.oid_and_modifier();
        let session = ConnectionSession::of(connection)?;
        let (base, modifier) = get_base_type_and_typmod(&session, oid, modifier)?;
        Ok((base, get_typlen(&session, base)?, modifier))
    }
}

/// The type `oid` of pg_type as a `Type` of the postgres-types crate, which
/// pgwire takes to describe a column or a parameter. pgwire sends only the
/// oid of it. A type that the crate does not list gets its name, its schema
/// and its kind from pg_type.
pub fn client_type(oid: Oid, connection: &Connection) -> Result<postgres_types::Type> {
    let session = ConnectionSession::of(connection)?;
    client_type_of(&session, oid)
}

fn client_type_of(session: &dyn Session, oid: Oid) -> Result<postgres_types::Type> {
    use postgres_types::{Kind, Type};
    if let Some(ty) = Type::from_oid(oid) {
        return Ok(ty);
    }
    let row = session
        .type_row(oid)?
        .unwrap_or_else(|| panic!("the type {oid} of a value is in pg_type"));
    let kind = match row.typtype {
        TYPTYPE_ENUM => {
            let labels = session
                .enum_type(oid)
                .unwrap_or_else(|| panic!("the enum {oid} has its rows of pg_enum"))
                .labels
                .iter()
                .map(|label| label.label.clone())
                .collect();
            Kind::Enum(labels)
        }
        TYPTYPE_DOMAIN => Kind::Domain(client_type_of(session, row.typbasetype)?),
        TYPTYPE_RANGE => Kind::Range(client_type_of(
            session,
            get_range_subtype(session, oid)?,
        )?),
        TYPTYPE_MULTIRANGE => Kind::Multirange(client_type_of(
            session,
            get_multirange_range(session, oid)?,
        )?),
        TYPTYPE_PSEUDO => Kind::Pseudo,
        // FIXME(pg-wire): workaround for the Type of the postgres-types
        // crate, which lists the fields of a composite type: the session
        // has no lookup of the attributes of a row type. PostgreSQL sends
        // only the oid, which pg_type has. A row description that takes the
        // oid itself replaces this refusal.
        TYPTYPE_COMPOSITE => {
            return Err(unsupported(format!(
                "a value of the composite type {} cannot be described to the client; this is not supported",
                row.typname
            )))
        }
        TYPTYPE_BASE => match get_element_type(session, oid)? {
            INVALID_OID => Kind::Simple,
            element => Kind::Array(client_type_of(session, element)?),
        },
        other => panic!("pg_type.typtype of the type {oid} is {other:?}"),
    };
    let schema = session
        .get_namespace_name(row.typnamespace)?
        .unwrap_or_else(|| panic!("the schema of the type {oid} is in pg_namespace"));
    Ok(Type::new(row.typname.into_owned(), oid, kind, schema))
}

/// The functions of pg_type that read and write the forms of a value of a
/// type, and the type that they get for its elements (getTypeIOParam).
struct TypeFunctions {
    /// pg_type.typtype: 'd' for a domain.
    typtype: char,
    input: Oid,
    output: Oid,
    receive: Oid,
    send: Oid,
    io_param: Oid,
}

/// The [TypeFunctions] of the type `oid`: of a built-in row, or of a row
/// of a user in the schema of `connection`.
fn type_functions(oid: Oid, connection: &Connection) -> TypeFunctions {
    if let Some(row) = PgType::by_oid(oid) {
        return TypeFunctions {
            typtype: row.typtype,
            input: row.typinput,
            output: row.typoutput,
            receive: row.typreceive,
            send: row.typsend,
            io_param: io_param(row.oid, row.typelem),
        };
    }
    connection
        .with_schema(turso_core::MAIN_DB_ID, |schema| {
            let stored = crate::schema_state::schema_state(schema)?
                .types
                .by_oid(oid)?;
            let [input, output, receive, send] = stored.io_functions();
            Some(TypeFunctions {
                typtype: stored.typtype,
                input,
                output,
                receive,
                send,
                io_param: io_param(stored.oid, stored.typelem),
            })
        })
        .unwrap_or_else(|| panic!("the type {oid} of a value is in pg_type"))
}

/// The text of `value` in a column of type `ty`, as the output function of
/// the type writes it (OutputFunctionCall). None for NULL.
pub fn value_text(
    value: &Value,
    ty: &TextType,
    connection: &Arc<Connection>,
) -> Result<Option<String>> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    if ty.0.is_none() && !matches!(value, Value::Text(_)) {
        return Err(unsupported(
            "a value that is not text in a column that has no type of PostgreSQL is not supported",
        ));
    }
    let session = ConnectionSession::of(connection)?;
    let (oid, _) = ty.oid_and_modifier();
    let text = oid_function_call(
        type_functions(oid, connection).output,
        &Site::DIRECT,
        &session,
        std::slice::from_ref(value),
    )?;
    Ok(Some(datum::get_text(&text).to_string()))
}

/// The text that the output function of the type `oid` writes for the
/// constant `value` (OidOutputFunctionCall), for the printer of
/// expressions. None for NULL.
pub(crate) fn datum_text(
    datum: &ast::Datum,
    oid: Oid,
    connection: &Connection,
) -> Result<Option<String>> {
    let value = match datum {
        ast::Datum::Null => return Ok(None),
        ast::Datum::Integer(value) => Value::from_i64(*value),
        ast::Datum::Float(bits) => Value::from_f64(f64::from_bits(*bits)),
        ast::Datum::Text(value) => Value::build_text(value.clone()),
        ast::Datum::Blob(value) => Value::from_slice(value)?,
    };
    let session = ConnectionSession::of(connection)?;
    let text = oid_function_call(
        type_functions(oid, connection).output,
        &Site::DIRECT,
        &session,
        std::slice::from_ref(&value),
    )?;
    Ok(Some(datum::get_text(&text).to_string()))
}

/// The binary form of `value` in a column of type `ty`, as the send
/// function of the type writes it (SendFunctionCall). None for NULL.
pub fn value_binary(
    value: &Value,
    ty: &TextType,
    connection: &Arc<Connection>,
) -> Result<Option<Vec<u8>>> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    if ty.0.is_none() && !matches!(value, Value::Text(_)) {
        return Err(unsupported(
            "a value that is not text in a column that has no type of PostgreSQL is not supported",
        ));
    }
    let session = ConnectionSession::of(connection)?;
    let (oid, _) = ty.oid_and_modifier();
    let bytes = oid_function_call(
        type_functions(oid, connection).send,
        &Site::DIRECT,
        &session,
        std::slice::from_ref(value),
    )?;
    Ok(Some(datum::get_bytea(&bytes).to_vec()))
}

/// The type that the input and the receive function of the type `oid`
/// whose elements are `typelem` get (getTypeIOParam).
fn io_param(oid: Oid, typelem: Oid) -> Oid {
    if typelem != 0 {
        typelem
    } else {
        oid
    }
}

/// The stored form of `value`, which a client of the embedded API binds to
/// a parameter of the type `ty`. The API has no formats, so the rule is:
/// - NULL is NULL.
/// - A blob is the binary form of bytea. Only bytea takes it.
/// - Each other value is the text format of a parameter (exec_bind_message):
///   the input function of `ty` reads its text, with the type modifier -1.
///   The text of an integer is its decimal digits (int8out), and the text of
///   a float is the shortest text that reads back as the same float
///   (float8out with extra_float_digits 1).
///
/// A shortcut below skips the text only where the input function gives the
/// same value: an integer in the range of int2, int4 or int8, and a float to
/// float8.
pub(crate) fn bound_value(
    value: Value,
    ty: ast::DialectType,
    connection: &Arc<Connection>,
) -> Result<Value> {
    let oid = ty.id.0;
    check_parameter_type(oid, connection)?;
    match value {
        Value::Null => Ok(Value::Null),
        Value::Blob(_) if oid == BYTEAOID => Ok(value),
        Value::Blob(_) => {
            // FIXME(pg-bind): the embedded API has no binary format with a
            // type, so a blob has one meaning, the value of bytea. A blob
            // bound to a parameter of another type has no exact meaning. A
            // binary format of the API, read by the receive function of the
            // type (typreceive), would replace this refusal.
            Err(unsupported(format!(
                "a blob bound to a parameter of type {} is not supported",
                type_name(oid, connection)?
            )))
        }
        Value::Numeric(turso_core::Numeric::Integer(integer)) => {
            let in_range = match oid {
                INT8OID => true,
                INT4OID => i32::try_from(integer).is_ok(),
                INT2OID => i16::try_from(integer).is_ok(),
                _ => false,
            };
            if in_range {
                Ok(value)
            } else {
                text_value(&integer.to_string(), ty, connection)
            }
        }
        Value::Numeric(turso_core::Numeric::Float(float)) => {
            if oid == FLOAT8OID {
                Ok(value)
            } else {
                let text = crate::functions::float::float8out_internal(f64::from(float), 1);
                text_value(&text, ty, connection)
            }
        }
        Value::Text(text) => text_value(text.as_str(), ty, connection),
    }
}

/// The stored form of the value of the type `ty` that `bytes` hold in the
/// binary form of the wire protocol, as the receive function of the type
/// reads it (OidReceiveFunctionCall).
pub(crate) fn binary_value(
    bytes: &[u8],
    ty: ast::DialectType,
    connection: &Arc<Connection>,
) -> Result<Value> {
    check_parameter_type(ty.id.0, connection)?;
    let functions = type_functions(ty.id.0, connection);
    let receive = PgProc::by_oid(functions.receive)
        .unwrap_or_else(|| panic!("pg_type names the receive function {}", functions.receive));
    let session = ConnectionSession::of(connection)?;
    // A receive function reads a StringInfo, which is of the type
    // `internal`. The ports take the bytes of the message.
    let message = datum::bytea(bytes.to_vec());
    // A receive function takes the message, then the type that its
    // elements have (an enum: the enum itself), then the type modifier.
    match receive.pronargs {
        1 => oid_function_call(functions.receive, &Site::DIRECT, &session, &[message]),
        2 => oid_function_call(
            functions.receive,
            &Site::DIRECT,
            &session,
            &[message, datum::oid(functions.io_param)],
        ),
        3 => oid_function_call(
            functions.receive,
            &Site::DIRECT,
            &session,
            &[
                message,
                datum::oid(functions.io_param),
                datum::int32(ty.modifier.0),
            ],
        ),
        count => panic!(
            "the receive function {} has {count} arguments",
            receive.proname
        ),
    }
}

/// Fails when a parameter cannot take a value of the type `oid` yet.
fn check_parameter_type(oid: Oid, connection: &Connection) -> Result<()> {
    if type_functions(oid, connection).typtype == 'd' {
        // FIXME(pg-domains): PostgreSQL reads a parameter of a domain type
        // with domain_in, which reads the text with the input function of
        // the base type and then checks the constraints of the domain.
        // tursopg does not check the constraints of a domain here yet. The
        // checks of the domain would replace this refusal.
        return Err(unsupported(format!(
            "a parameter of the domain type {} is not supported",
            type_name(oid, connection)?
        )));
    }
    Ok(())
}

/// The name of the type `oid` in a message, as format_type_be writes it.
fn type_name(oid: Oid, connection: &Connection) -> Result<String> {
    connection.with_schema(turso_core::MAIN_DB_ID, |schema| {
        crate::sql_functions::type_name(connection, schema, oid)
    })
}

/// The stored form of the value of the type `ty` that `text` writes, as
/// the input function of the type reads it (OidInputFunctionCall).
fn text_value(text: &str, ty: ast::DialectType, connection: &Arc<Connection>) -> Result<Value> {
    let functions = type_functions(ty.id.0, connection);
    let session = ConnectionSession::of(connection)?;
    input_function_call(
        &session,
        functions.input,
        text,
        functions.io_param,
        ty.modifier.0,
    )
}
