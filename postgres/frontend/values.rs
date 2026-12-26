//! Converts between stored values and the client's forms: the wire protocol's text and binary
//! forms, and COPY's text.
//!
//! Each conversion calls the type's I/O function from pg_type, and no other per-type code.
//! Example: an int4 goes to the client through `int4out`, and comes back through `int4in`.

use std::sync::Arc;

use crate::functions::lsyscache::{
    get_base_type_and_typmod, get_element_type, get_multirange_range, get_range_subtype,
    get_type_io_param, get_typlen, lookup_rowtype_tupdesc, BYTEAOID, FLOAT8OID, INT2OID, INT4OID,
    INT8OID, TEXTOID, TYPTYPE_BASE, TYPTYPE_COMPOSITE, TYPTYPE_DOMAIN, TYPTYPE_ENUM,
    TYPTYPE_MULTIRANGE, TYPTYPE_PSEUDO, TYPTYPE_RANGE,
};
use crate::functions::session::Session;
use crate::functions::{datum, oid_function_call, Site, INVALID_OID};
use crate::typing::{Builtins, Catalog as _, Oid};
use turso_core::{ast, Connection, Result, Value};
use turso_pg_catalog::PgProc;

use crate::environment::{input_function_call, unsupported};
use crate::runtime::ConnectionSession;

/// A result column's PostgreSQL type. Its output or send function writes the column's values.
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

    /// The type of result column `index` of an EXPLAIN, which prints core's plan.
    // FIXME(pg-explain): workaround. INTEGER columns go out as int8, the rest as text.
    // PostgreSQL returns one text column "QUERY PLAN". A PostgreSQL plan printer fixes it.
    fn of_explain_column(stmt: &crate::Statement, index: usize) -> Self {
        let declared = stmt
            .get_column_type_name(index)
            .expect("the column is a column of the statement");
        Self((declared == "INTEGER").then_some(ast::DialectType {
            id: ast::TypeId(INT8OID),
            modifier: ast::TypeMod(-1),
        }))
    }

    /// The type that the typer gave each parameter of `stmt`, by parameter number minus 1.
    pub fn of_parameters(stmt: &crate::Statement) -> Vec<ast::DialectType> {
        stmt.parameters()
            .dialect_types()
            .map_or_else(Vec::new, <[ast::DialectType]>::to_vec)
    }

    /// The pg_type oid and typmod for the wire protocol's row description.
    // FIXME(pg-typer-hooks): an engine statement's columns have no PostgreSQL type. They hold
    // text or NULL, so they are described as `text`, and a value that is not text is refused.
    pub(crate) fn oid_and_modifier(&self) -> (Oid, i32) {
        match self.0 {
            Some(ty) => (ty.id.0, ty.modifier.0),
            None => (TEXTOID, -1),
        }
    }

    /// The oid, typlen and typmod that the row description gives this type.
    /// A domain is described as its base type, with the domain's typmod.
    pub fn described(&self, connection: &Connection) -> Result<(Oid, i16, i32)> {
        let (oid, modifier) = self.oid_and_modifier();
        let session = ConnectionSession::of(connection)?;
        let (base, modifier) = get_base_type_and_typmod(&session, oid, modifier)?;
        Ok((base, get_typlen(&session, base)?, modifier))
    }
}

/// The postgres-types `Type` for `oid`, which pgwire uses to describe columns and parameters.
/// pgwire sends only the oid. A type the crate does not list gets its details from pg_type.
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
        TYPTYPE_RANGE => Kind::Range(client_type_of(session, get_range_subtype(session, oid)?)?),
        TYPTYPE_MULTIRANGE => Kind::Multirange(client_type_of(
            session,
            get_multirange_range(session, oid)?,
        )?),
        TYPTYPE_PSEUDO => Kind::Pseudo,
        // A postgres-types composite `Type` lists the fields: the columns of the type that are
        // not dropped, as a client reads them from pg_attribute.
        TYPTYPE_COMPOSITE => {
            let fields = lookup_rowtype_tupdesc(session, oid, -1)?
                .iter()
                .filter(|attribute| !attribute.attisdropped)
                .map(|attribute| {
                    let ty = client_type_of(session, attribute.atttypid)?;
                    Ok(postgres_types::Field::new(attribute.attname.clone(), ty))
                })
                .collect::<Result<_>>()?;
            Kind::Composite(fields)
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

/// The oids of a type's I/O functions from pg_type, and `io_param`, the type argument that
/// the input and receive functions get.
struct TypeFunctions {
    /// pg_type.typtype. 'd' for a domain.
    typtype: char,
    input: Oid,
    output: Oid,
    receive: Oid,
    send: Oid,
    io_param: Oid,
}

/// The [TypeFunctions] of `oid`: a built-in row, or a user's row in `connection`'s schema.
fn type_functions(oid: Oid, connection: &Connection) -> TypeFunctions {
    let row = Builtins
        .type_by_oid(oid)
        .or_else(|| {
            connection.with_schema(turso_core::MAIN_DB_ID, |schema| {
                Some(crate::typing::type_row(
                    crate::schema_state::schema_state(schema)?
                        .types
                        .by_oid(oid)?,
                ))
            })
        })
        .unwrap_or_else(|| panic!("the type {oid} of a value is in pg_type"));
    TypeFunctions {
        typtype: row.typtype,
        input: row.typinput,
        output: row.typoutput,
        receive: row.typreceive,
        send: row.typsend,
        io_param: get_type_io_param(&row),
    }
}

/// `value` as its type's output function writes it. None for NULL.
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

/// The constant `value` as the output function of `oid` writes it, for the expression
/// printer. None for NULL.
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

/// `value` as its type's send function writes it. None for NULL.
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

/// The stored value for `value` bound through the embedded API to a parameter of type `ty`.
/// NULL is NULL. A blob is bytea's binary form, so only bytea takes it. Any other value goes
/// through `ty`'s input function as text, except fast paths that give the same value.
pub(crate) fn bound_value(
    value: Value,
    ty: ast::DialectType,
    connection: &Arc<Connection>,
) -> Result<Value> {
    let oid = ty.id.0;
    check_parameter_type(oid, connection)?;
    match value {
        Value::Null => Ok(Value::Null),
        // A blob is the stored datum of bytea — and of every array type,
        // whose values this frontend stores as blobs too (a wire binary
        // text[] parameter arrives here as the blob `array_recv` made).
        Value::Blob(_) if oid == BYTEAOID || is_array_type(oid, connection) => Ok(value),
        Value::Blob(_) => {
            // FIXME(pg-bind): the embedded API has no typed binary format, so a blob means only
            // bytea or an array datum. A binary format read by the type's receive function
            // replaces this refusal.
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

/// Whether `oid` is an array type: its receive function is `array_recv`.
fn is_array_type(oid: Oid, connection: &Arc<Connection>) -> bool {
    PgProc::by_oid(type_functions(oid, connection).receive)
        .is_some_and(|proc_| proc_.proname == "array_recv")
}

/// The stored value of type `ty` from wire binary `bytes`, read by the type's receive function.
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
    // A receive function reads a StringInfo (`internal`). The ports take the message bytes.
    let message = datum::bytea(bytes.to_vec());
    // Arguments: the message, the element type (an enum: itself), the typmod.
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

/// Fails with 0A000 for a parameter of a domain type.
fn check_parameter_type(oid: Oid, connection: &Connection) -> Result<()> {
    if type_functions(oid, connection).typtype == 'd' {
        // FIXME(pg-domains): PostgreSQL reads a domain parameter with domain_in, which also runs
        // the domain's CHECK: `EXECUTE p(0)` of `PREPARE p(posint)` fails with 23514. Calling
        // domain_in here replaces this refusal.
        return Err(unsupported(format!(
            "a parameter of the domain type {} is not supported",
            type_name(oid, connection)?
        )));
    }
    Ok(())
}

/// The name of type `oid` for a message, as format_type_be writes it.
fn type_name(oid: Oid, connection: &Connection) -> Result<String> {
    connection.with_schema(turso_core::MAIN_DB_ID, |schema| {
        crate::sql_functions::type_name(connection, schema, oid)
    })
}

/// The stored value of type `ty` from `text`, read by the type's input function.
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
