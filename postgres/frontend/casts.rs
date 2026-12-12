//! Which casts PostgreSQL has between its types, and how they convert a value.
//!
//! `CASTS` lists the casts of `pg_cast`. A cast to text goes through the
//! output function of the source type, and a cast from text through the input
//! function of the target type, as in PostgreSQL. Any other pair of types is
//! refused with SQLSTATE 42846.
//!
//! Nothing here reads a statement: `resolve` and `convert` take the types as
//! `CastType`. cast_planning.rs finds the `CastType` of an expression.

use crate::catalog::regclass_text;
use crate::error::sqlstate_error;
use crate::functions::{float4_text, float8_text, float_numeric_text, format_type};
use crate::pg_type::{
    built_in_type, bytea_to_int, char_from_int4, char_text, char_to_int4, check_oid_range,
    convert_float, int_to_bytea, name_input, type_input, IntegerType, NumericType,
};
use crate::pg_type::{
    date_out_of_range, date_text, date_to_timestamp, inet_to_cidr, interval_text, interval_to_time,
    mac_address_text, network_text, regtype_text, time_out_of_range, time_text, time_to_interval,
    timestamp_out_of_range, timestamp_text, timestamp_to_date, timestamp_to_time, timestamptz_text,
    vector_text, Interval,
};
use crate::proc_functions::{proc_function, ProcFunction};
use crate::text::encode_bytea;
use std::sync::Arc;
use turso_core::dialect::CastContext;
use turso_core::types::Type;
use turso_core::{
    numeric_function, stored_numeric_from_text, stored_numeric_text, Connection, LimboError,
    Numeric, NumericFunction, Result, Value,
};
use turso_pg_parser::sqlstate::{
    SQLSTATE_CANNOT_COERCE, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_TEXT_REPRESENTATION,
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CastType {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Text,
    Varchar,
    BpChar,
    Name,
    Char,
    Bool,
    Oid,
    RegClass,
    Uuid,
    RegType,
    Int2Vector,
    OidVector,
    Bytea,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Money,
    Json,
    Jsonb,
    MacAddr,
    MacAddr8,
    Inet,
    Cidr,
}

impl CastType {
    /// Whether the type is one of the string types, which a value of any type
    /// casts to through its text.
    pub(crate) fn is_string(self) -> bool {
        matches!(self, Self::Text | Self::Varchar | Self::BpChar | Self::Name)
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Int2 => "int2",
            Self::Int4 => "int4",
            Self::Int8 => "int8",
            Self::Float4 => "float4",
            Self::Float8 => "float8",
            Self::Numeric => "numeric",
            Self::Text => "text",
            Self::Varchar => "varchar",
            Self::BpChar => "bpchar",
            Self::Name => "name",
            Self::Char => "char",
            Self::Bool => "bool",
            Self::Oid => "oid",
            Self::RegClass => "regclass",
            Self::Uuid => "uuid",
            Self::RegType => "regtype",
            Self::Int2Vector => "int2vector",
            Self::OidVector => "oidvector",
            Self::Bytea => "bytea",
            Self::Date => "date",
            Self::Time => "time",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamptz",
            Self::Interval => "interval",
            Self::Money => "money",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
            Self::MacAddr => "macaddr",
            Self::MacAddr8 => "macaddr8",
            Self::Inet => "inet",
            Self::Cidr => "cidr",
        }
    }

    /// The name of the type as PostgreSQL's format_type() writes it in an
    /// error, such as `integer` for int4.
    pub(crate) fn formatted_name(self) -> String {
        format_type(self.oid(), None)
    }

    pub(crate) fn oid(self) -> i64 {
        crate::catalog::pg_type_oid(self.name()).expect("every cast type has a pg_type oid")
    }

    /// The type with the name that `name()` gives.
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "int2" => Self::Int2,
            "int4" => Self::Int4,
            "int8" => Self::Int8,
            "float4" => Self::Float4,
            "float8" => Self::Float8,
            "numeric" => Self::Numeric,
            "text" => Self::Text,
            "varchar" => Self::Varchar,
            "bpchar" => Self::BpChar,
            "name" => Self::Name,
            "char" => Self::Char,
            "bool" => Self::Bool,
            "oid" => Self::Oid,
            "regclass" => Self::RegClass,
            "uuid" => Self::Uuid,
            "regtype" => Self::RegType,
            "int2vector" => Self::Int2Vector,
            "oidvector" => Self::OidVector,
            "bytea" => Self::Bytea,
            "date" => Self::Date,
            "time" => Self::Time,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::TimestampTz,
            "interval" => Self::Interval,
            "money" => Self::Money,
            "json" => Self::Json,
            "jsonb" => Self::Jsonb,
            "macaddr" => Self::MacAddr,
            "macaddr8" => Self::MacAddr8,
            "inet" => Self::Inet,
            "cidr" => Self::Cidr,
            _ => return None,
        })
    }

    pub(crate) fn is_integer(self) -> bool {
        self.integer_type().is_some()
    }

    fn integer_type(self) -> Option<IntegerType> {
        match self {
            Self::Int2 => Some(IntegerType::Int2),
            Self::Int4 => Some(IntegerType::Int4),
            Self::Int8 => Some(IntegerType::Int8),
            _ => None,
        }
    }

    /// The smallest number that a type of integers holds.
    fn smallest_integer(self) -> Option<i64> {
        match self {
            Self::Int2 => Some(i64::from(i16::MIN)),
            Self::Int4 => Some(i64::from(i32::MIN)),
            Self::Int8 => Some(i64::MIN),
            Self::Oid | Self::RegClass | Self::RegType => Some(0),
            _ => None,
        }
    }

    fn is_float(self) -> bool {
        matches!(self, Self::Float4 | Self::Float8)
    }
}

struct Cast {
    source: CastType,
    target: CastType,
    context: CastContext,
    /// The `oid` of the pg_proc row of the conversion function, 0 when pg_proc
    /// does not have the function.
    function: i64,
}

const fn cast(source: CastType, target: CastType, context: CastContext) -> Cast {
    cast_by(source, target, context, 0)
}

const fn cast_by(source: CastType, target: CastType, context: CastContext, function: i64) -> Cast {
    Cast {
        source,
        target,
        context,
        function,
    }
}

use CastContext::{Assignment as A, Explicit as E, Implicit as I};
use CastType::*;

const CASTS: &[Cast] = &[
    cast_by(BpChar, BpChar, I, 668),
    cast_by(Varchar, Varchar, I, 669),
    cast_by(Numeric, Numeric, I, 1703),
    cast_by(Name, Text, I, 406),
    cast(Text, Name, I),
    cast(Name, BpChar, A),
    cast(Name, Varchar, A),
    cast(BpChar, Name, I),
    cast(Varchar, Name, I),
    cast(Text, BpChar, I),
    cast(Text, Varchar, I),
    cast_by(BpChar, Text, I, 401),
    cast(BpChar, Varchar, I),
    cast(Varchar, Text, I),
    cast(Varchar, BpChar, I),
    cast_by(Char, Text, I, 946),
    cast_by(Char, Varchar, A, 946),
    cast_by(Char, BpChar, A, 860),
    cast_by(Text, Char, A, 944),
    cast_by(Varchar, Char, A, 944),
    cast_by(BpChar, Char, A, 944),
    cast_by(Char, Int4, E, 77),
    cast_by(Int4, Char, E, 78),
    cast(Varchar, RegClass, I),
    cast_by(Money, Numeric, A, 3823),
    cast_by(Numeric, Money, A, 3824),
    cast_by(Int4, Money, A, 3811),
    cast_by(Int8, Money, A, 3812),
    cast(Int2, Int4, I),
    cast(Int2, Int8, I),
    cast(Int4, Int8, I),
    cast(Int4, Int2, A),
    cast(Int8, Int2, A),
    cast(Int8, Int4, A),
    cast(Int2, Float4, I),
    cast(Int4, Float4, I),
    cast(Int8, Float4, I),
    cast(Int2, Float8, I),
    cast(Int4, Float8, I),
    cast(Int8, Float8, I),
    cast_by(Int2, Numeric, I, 1782),
    cast_by(Int4, Numeric, I, 1740),
    cast_by(Int8, Numeric, I, 1781),
    cast(Int2, Oid, I),
    cast(Int4, Oid, I),
    cast(Int8, Oid, I),
    cast(Oid, Int4, A),
    cast(Oid, Int8, A),
    cast(Int2, RegClass, I),
    cast(Int4, RegClass, I),
    cast(Int8, RegClass, I),
    cast(Oid, RegClass, I),
    cast(RegClass, Oid, I),
    cast(RegClass, Int4, A),
    cast(RegClass, Int8, A),
    cast(Text, RegClass, I),
    cast(Int2, RegType, I),
    cast(Int4, RegType, I),
    cast(Int8, RegType, I),
    cast(Oid, RegType, I),
    cast(RegType, Oid, I),
    cast(RegType, Int4, A),
    cast(RegType, Int8, A),
    cast_by(Int2, Bytea, E, 6367),
    cast_by(Int4, Bytea, E, 6368),
    cast_by(Int8, Bytea, E, 6369),
    cast_by(Bytea, Int2, E, 6370),
    cast_by(Bytea, Int4, E, 6371),
    cast_by(Bytea, Int8, E, 6372),
    cast(Int4, Bool, E),
    cast(Bool, Int4, E),
    cast(Bool, Text, A),
    cast(Float4, Float8, I),
    cast(Float8, Float4, A),
    cast(Float4, Int2, A),
    cast(Float4, Int4, A),
    cast(Float4, Int8, A),
    cast(Float8, Int2, A),
    cast(Float8, Int4, A),
    cast(Float8, Int8, A),
    cast_by(Float4, Numeric, A, 1742),
    cast_by(Float8, Numeric, A, 1743),
    cast(Numeric, Int2, A),
    cast(Numeric, Int4, A),
    cast(Numeric, Int8, A),
    cast(Numeric, Float4, I),
    cast(Numeric, Float8, I),
    cast(Date, Timestamp, I),
    cast(Date, TimestampTz, I),
    cast(Timestamp, Date, A),
    cast(TimestampTz, Date, A),
    cast(Timestamp, TimestampTz, I),
    cast(TimestampTz, Timestamp, A),
    cast(Timestamp, Time, A),
    cast(Time, Interval, I),
    cast(Interval, Time, A),
    cast(TimestampTz, Time, A),
    cast(Json, Jsonb, A),
    cast(Jsonb, Json, A),
    cast(Jsonb, Bool, E),
    cast(Jsonb, Int2, E),
    cast(Jsonb, Int4, E),
    cast(Jsonb, Int8, E),
    cast(Jsonb, Float4, E),
    cast(Jsonb, Float8, E),
    cast_by(Jsonb, Numeric, E, 3449),
    cast(Cidr, Inet, I),
    cast_by(Inet, Cidr, A, 1715),
];

/// The row of `pg_proc` of the function that the row of `pg_cast` from `ty` to
/// `ty` names, such as `varchar(varchar, int4, bool)` for varchar: the function
/// that casts a value to the type with a type modifier. `None` for a type
/// without such a row, or whose function pg_proc does not have.
pub(crate) fn modifier_coercion_function(ty: CastType) -> Option<&'static crate::procs::Proc> {
    let row = CASTS
        .iter()
        .find(|cast| cast.source == ty && cast.target == ty && cast.function != 0)?;
    crate::procs::PROCS
        .iter()
        .find(|proc| proc.oid == row.function)
}

/// Whether the implicit cast of a value of the type `oid` to text has a
/// conversion function in `pg_cast`, so that the text is not the value that the
/// engine holds: a bpchar loses the spaces that pad it, and a `"char"`, which
/// the engine holds as a number, is written as its character.
pub(crate) fn converts_to_text(oid: i64) -> bool {
    crate::catalog::pg_type_name(oid)
        .and_then(CastType::from_name)
        .is_some_and(|source| {
            CASTS.iter().any(|cast| {
                cast.source == source
                    && cast.target == Text
                    && cast.context == CastContext::Implicit
                    && cast.function != 0
            })
        })
}

/// The function that `pg_cast` names for the cast from `source` to `target`
/// (`castfunc`), when the frontend implements the `prosrc` of its row of
/// `pg_proc`.
pub(crate) fn cast_proc_function(
    source: CastType,
    target: CastType,
) -> Option<(&'static str, ProcFunction)> {
    let cast = CASTS
        .iter()
        .find(|cast| cast.source == source && cast.target == target && cast.function != 0)?;
    let proc = turso_pg_catalog::PgProc::by_oid(u32::try_from(cast.function).ok()?)?;
    Some((proc.prosrc, proc_function(proc.prosrc)?))
}

/// The `oid` of the first row of `pg_cast`.
pub(crate) const FIRST_CAST_OID: i64 = 10_000;

/// The casts whose conversion is a function of `pg_proc` that takes the value
/// of the source type: the oid of the function, and the types.
pub(crate) fn cast_functions() -> impl Iterator<Item = (i64, CastType, CastType)> {
    CASTS
        .iter()
        .filter(|cast| cast.function != 0 && cast.source != cast.target)
        .map(|cast| (cast.function, cast.source, cast.target))
}

/// A row of `pg_cast`.
pub(crate) struct CastRow {
    pub(crate) source: CastType,
    pub(crate) target: CastType,
    pub(crate) function: i64,
    pub(crate) context: &'static str,
    pub(crate) method: &'static str,
}

/// The rows of `pg_cast`. A cast between json and jsonb goes through the
/// output and input functions of the types, as in PostgreSQL, a cast of cidr to
/// inet as binary coercible, and every other cast in `CASTS` through a
/// conversion function.
pub(crate) fn cast_rows() -> impl Iterator<Item = CastRow> {
    CASTS.iter().map(|cast| {
        let context = match cast.context {
            CastContext::Implicit => "i",
            CastContext::Assignment => "a",
            CastContext::Explicit => "e",
        };
        let method = match (cast.source, cast.target) {
            (Json, Jsonb) | (Jsonb, Json) => "i",
            (Cidr, Inet) => "b",
            (Varchar, Varchar) | (BpChar, BpChar) | (Numeric, Numeric) => "f",
            (Text | Varchar, Text | Varchar | BpChar) => "b",
            _ => "f",
        };
        CastRow {
            source: cast.source,
            target: cast.target,
            function: cast.function,
            context,
            method,
        }
    })
}

/// Whether the cast of a value of `source` to `target` changes the number that
/// the engine stores, so that comparing the numbers as they are stored gives
/// another answer than comparing the cast values. `source` is `None` for a
/// value of unknown type, such as a parameter. A negative integer cast to a
/// type that holds no negative number wraps around to a large one.
pub(crate) fn wraps_negative_integers(source: Option<CastType>, target: CastType) -> bool {
    source != Some(target)
        && target.smallest_integer().is_some_and(|min| min >= 0)
        && source.is_none_or(|source| source.smallest_integer().is_some_and(|min| min < 0))
}

pub(crate) enum Resolution {
    Unchanged,
    Convert,
}

pub(crate) fn resolve(
    source: CastType,
    target: CastType,
    context: CastContext,
) -> Result<Resolution> {
    if source == target {
        return Ok(Resolution::Unchanged);
    }
    let listed = CASTS
        .iter()
        .any(|cast| cast.source == source && cast.target == target && cast.context <= context);
    let through_text = (target.is_string() && context >= CastContext::Assignment)
        || (source.is_string() && context == CastContext::Explicit);
    if listed || through_text {
        return Ok(Resolution::Convert);
    }
    let (sqlstate, message) = match context {
        CastContext::Assignment => (
            SQLSTATE_DATATYPE_MISMATCH,
            format!(
                "a value of type {} cannot be assigned to type {}",
                source.name(),
                target.name()
            ),
        ),
        _ => (
            SQLSTATE_CANNOT_COERCE,
            format!(
                "cannot cast type {} to {}",
                source.formatted_name(),
                target.formatted_name()
            ),
        ),
    };
    Err(sqlstate_error(sqlstate, message, None))
}

pub(crate) fn convert(
    connection: &Arc<Connection>,
    value: &Value,
    source: CastType,
    target: CastType,
) -> Result<Value> {
    let converted_text;
    let value = match (source, value) {
        (CastType::Numeric, Value::Blob(stored)) => {
            converted_text = Value::build_text(turso_core::stored_numeric_text(stored)?);
            &converted_text
        }
        (CastType::BpChar, Value::Text(text)) if target.is_string() && target != BpChar => {
            converted_text = Value::build_text(text.as_str().trim_end_matches(' ').to_string());
            &converted_text
        }
        _ => value,
    };
    if let (Value::Text(text), true, Some(read)) =
        (value, source.is_string(), type_input(target.oid()))
    {
        return read(Some(connection), text.as_str());
    }
    if let (Value::Numeric(number), true, Date | Time | Timestamp | TimestampTz) =
        (value, source.is_string(), target)
    {
        let read = type_input(target.oid()).expect("a date or time type has an INPUT");
        return read(Some(connection), &Value::Numeric(*number).to_string());
    }
    if let (Bytea, Some(target)) = (source, target.integer_type()) {
        return from_bytea(value, target);
    }
    if let (Some(source), Bytea) = (source.integer_type(), target) {
        return to_bytea(value, source);
    }
    if source == Jsonb && target != Json && !target.is_string() {
        return from_jsonb(connection, value, target);
    }
    if let (Value::Text(text), Json, Jsonb) = (value, source, target) {
        let read = type_input(target.oid()).expect("jsonb has an INPUT");
        return read(Some(connection), text.as_str());
    }
    if let Some(converted) = between_date_and_timestamps(value, source, target) {
        return converted;
    }
    if let Some(converted) = between_time_and_interval(value, source, target) {
        return converted;
    }
    if let (Inet, Cidr) = (source, target) {
        return inet_to_cidr(value);
    }
    if let (Char, Int4) = (source, target) {
        return char_to_int4(value);
    }
    if let (Value::Numeric(Numeric::Integer(number)), Int4, Char) = (value, source, target) {
        return char_from_int4(*number);
    }
    if target.is_integer() {
        return to_integer(value, source, target);
    }
    if target.is_float() {
        return to_float(value, source, target);
    }
    if matches!(target, Oid | RegClass | RegType) {
        return to_oid(value, source);
    }
    match target {
        Text | Varchar | BpChar => to_text(connection, value, source),
        Name => to_name(connection, value, source),
        Bool => to_bool(value),
        Numeric => to_numeric(value, source),
        _ => Ok(value.clone()),
    }
}

/// The cast between date, timestamp and timestamptz, for a value of the
/// stored form. The session time zone is UTC, so a timestamp and a timestamptz
/// store the same number.
fn between_date_and_timestamps(
    value: &Value,
    source: CastType,
    target: CastType,
) -> Option<Result<Value>> {
    let Value::Numeric(Numeric::Integer(stored)) = value else {
        return None;
    };
    match (source, target) {
        (Date, Timestamp | TimestampTz) => Some(
            i32::try_from(*stored)
                .map_err(|_| date_out_of_range())
                .and_then(date_to_timestamp)
                .map(Value::from_i64),
        ),
        (Timestamp | TimestampTz, Date) => {
            Some(timestamp_to_date(*stored).map(|days| Value::from_i64(i64::from(days))))
        }
        (Timestamp | TimestampTz, Time) => {
            Some(timestamp_to_time(*stored).map(|time| time.map_or(Value::Null, Value::from_i64)))
        }
        _ => None,
    }
}

/// The cast between time and interval: a time is the interval since midnight,
/// and an interval is the time of its fraction of a day.
fn between_time_and_interval(
    value: &Value,
    source: CastType,
    target: CastType,
) -> Option<Result<Value>> {
    match (source, target, value) {
        (Time, Interval, Value::Numeric(Numeric::Integer(stored))) => {
            Some(Ok(time_to_interval(*stored).to_value()))
        }
        (Interval, Time, Value::Blob(_)) => Some(
            crate::pg_type::Interval::from_value(value)
                .and_then(interval_to_time)
                .map(Value::from_i64),
        ),
        _ => None,
    }
}

/// The name that the output of `value` is, as the cast of a value to a string type goes
/// through the output function of its type.
fn to_name(connection: &Arc<Connection>, value: &Value, source: CastType) -> Result<Value> {
    if let (Value::Numeric(Numeric::Integer(n)), Bool) = (value, source) {
        return Ok(Value::build_text(
            if *n == 0 { "f" } else { "t" }.to_string(),
        ));
    }
    match to_text(connection, value, source)? {
        Value::Text(text) => name_input(text.as_str()),
        other => Ok(other),
    }
}

fn from_bytea(value: &Value, target: IntegerType) -> Result<Value> {
    match value {
        Value::Blob(bytes) => bytea_to_int(bytes, target).map(Value::from_i64),
        other => Ok(other.clone()),
    }
}

fn to_bytea(value: &Value, source: IntegerType) -> Result<Value> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => int_to_bytea(*number, source),
        other => Ok(other.clone()),
    }
}

/// The cast of a jsonb value to a number type or boolean: a JSON number is
/// cast as numeric is, true and false are booleans, and null is NULL. Any
/// other value fails, as in PostgreSQL.
fn from_jsonb(connection: &Arc<Connection>, value: &Value, target: CastType) -> Result<Value> {
    let Value::Text(text) = value else {
        return Ok(value.clone());
    };
    let json = text.as_str();
    let kind = match json.as_bytes().first() {
        Some(b'n') => return Ok(Value::Null),
        Some(b't' | b'f') if target == Bool => {
            return Ok(Value::from_i64(i64::from(json.starts_with('t'))))
        }
        Some(b't' | b'f') => "boolean",
        Some(b'"') => "string",
        Some(b'[') => "array",
        Some(b'{') => "object",
        _ if target == Bool => "numeric",
        // The stored form of a jsonb number is numeric text, which PostgreSQL
        // casts as a numeric: exactly, and not through a float8.
        _ if target.is_integer() => {
            let number = numeric_text_to_i64(json, target)?;
            check_integer_range(number, target)?;
            return Ok(Value::from_i64(number));
        }
        _ if target.is_float() => return convert(connection, value, Text, target),
        _ if target == Numeric => return to_numeric(value, Text),
        _ => return Ok(value.clone()),
    };
    Err(sqlstate_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!(
            "cannot cast jsonb {kind} to type {}",
            target.formatted_name()
        ),
        None,
    ))
}

fn to_oid(value: &Value, source: CastType) -> Result<Value> {
    match value {
        Value::Numeric(Numeric::Integer(n @ -0x8000_0000..=-1)) if source != Int8 => {
            Ok(Value::from_i64(n + (1 << 32)))
        }
        _ => check_oid_range(value),
    }
}

fn to_integer(value: &Value, source: CastType, target: CastType) -> Result<Value> {
    let number = match (value, source) {
        (Value::Text(text), CastType::Numeric) => numeric_text_to_i64(text.as_str(), target)?,
        (Value::Numeric(Numeric::Integer(n)), Oid | RegClass | RegType) if target == Int4 => {
            i64::from(*n as u32 as i32)
        }
        (Value::Numeric(Numeric::Integer(n)), _) => *n,
        // The server reads the text of a parameter with no type as a float
        // when it looks like one. As text it is not an integer.
        (Value::Numeric(Numeric::Float(f)), CastType::Text) => {
            let read = type_input(target.oid()).expect("an integer type has an INPUT");
            return read(None, &format!("{:?}", f64::from(*f)));
        }
        (Value::Numeric(Numeric::Float(f)), CastType::Numeric) => {
            float_to_i64(f64::from(*f).round(), target)?
        }
        (Value::Numeric(Numeric::Float(f)), _) => {
            float_to_i64(f64::from(*f).round_ties_even(), target)?
        }
        _ => return Ok(value.clone()),
    };
    check_integer_range(number, target)?;
    Ok(Value::from_i64(number))
}

fn to_bool(value: &Value) -> Result<Value> {
    match value {
        Value::Numeric(Numeric::Integer(n)) => Ok(Value::from_i64((*n != 0) as i64)),
        _ => Ok(value.clone()),
    }
}

fn float_to_i64(rounded: f64, target: CastType) -> Result<i64> {
    // 2^63 is not an i64, and every float at or past it is out of range.
    if !(-9223372036854775808.0..9223372036854775808.0).contains(&rounded) {
        return Err(out_of_range(target));
    }
    Ok(rounded as i64)
}

fn check_integer_range(number: i64, target: CastType) -> Result<()> {
    let fits = match target {
        Int2 => i16::try_from(number).is_ok(),
        Int4 => i32::try_from(number).is_ok(),
        _ => true,
    };
    if fits {
        Ok(())
    } else {
        Err(out_of_range(target))
    }
}

fn out_of_range(target: CastType) -> LimboError {
    let message = match target {
        Int2 => "smallint out of range",
        Int4 => "integer out of range",
        _ => "bigint out of range",
    };
    sqlstate_error(SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, message, None)
}

fn input_error(text: &str, type_name: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
        None,
    )
}

fn to_float(value: &Value, source: CastType, target: CastType) -> Result<Value> {
    let single = target == Float4;
    let number = match value {
        Value::Numeric(number) => *number,
        Value::Text(text) if source == CastType::Numeric => {
            let float = text
                .as_str()
                .trim()
                .parse()
                .map_err(|_| input_error(text.as_str(), "numeric"))?;
            Numeric::Float(turso_core::Double::new(float))
        }
        _ => return Ok(value.clone()),
    };
    let float = convert_float(number, single)?;
    // A numeric has no negative zero.
    Ok(Value::from_f64(
        if source == CastType::Numeric && float == 0.0 {
            0.0
        } else {
            float
        },
    ))
}

/// The numeric that a value of `source` casts to, in its stored form. A float keeps the 6 digits of a float4 and the 15 of a
/// float8, as `float4_numeric` and `float8_numeric` do.
fn to_numeric(value: &Value, source: CastType) -> Result<Value> {
    let text = match (value, source) {
        (Value::Numeric(Numeric::Integer(number)), _) => number.to_string(),
        (Value::Numeric(Numeric::Float(float)), Float4) => float_numeric_text(f64::from(*float), 6),
        (Value::Numeric(Numeric::Float(float)), Float8) => {
            float_numeric_text(f64::from(*float), 15)
        }
        (Value::Numeric(Numeric::Float(float)), _) => f64::from(*float).to_string(),
        (Value::Text(text), _) => text.as_str().to_string(),
        _ => return Ok(value.clone()),
    };
    let input = Type::input(&NumericType).expect("numeric reads text");
    input(None, &text)
}

/// The integer that the numeric `text` rounds to, half away from zero, as
/// PostgreSQL's numeric to integer casts do.
pub(crate) fn numeric_text_to_i64(text: &str, target: CastType) -> Result<i64> {
    let text = text.trim();
    let message = match text {
        "NaN" => Some("cannot convert NaN to "),
        "Infinity" | "-Infinity" => Some("cannot convert infinity to "),
        _ => None,
    };
    if let Some(message) = message {
        let kind = match target {
            Int2 => "smallint",
            Int4 => "integer",
            _ => "bigint",
        };
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("{message}{kind}"),
            None,
        ));
    }
    let rounded = numeric_function(
        NumericFunction::Round,
        &stored_numeric_from_text(text)?,
        None,
    )?;
    let Value::Blob(stored) = rounded else {
        return Err(out_of_range(target));
    };
    let number: i128 = stored_numeric_text(&stored)?
        .parse()
        .map_err(|_| out_of_range(target))?;
    i64::try_from(number).map_err(|_| out_of_range(target))
}

fn to_text(connection: &Arc<Connection>, value: &Value, source: CastType) -> Result<Value> {
    let output = built_in_type(source.oid()).and_then(|ty| ty.support.output());
    let text = match (value, source) {
        (Value::Numeric(Numeric::Integer(n)), CastType::Bool) => {
            if *n == 0 { "false" } else { "true" }.to_string()
        }
        (Value::Numeric(Numeric::Integer(n)), CastType::RegClass) => regclass_text(connection, *n),
        (Value::Numeric(Numeric::Integer(n)), CastType::RegType) => regtype_text(connection, *n),
        (Value::Numeric(Numeric::Integer(stored)), CastType::Date) => i32::try_from(*stored)
            .map(date_text)
            .map_err(|_| date_out_of_range())?,
        (Value::Numeric(Numeric::Integer(stored)), CastType::Time) => {
            time_text(*stored).ok_or_else(time_out_of_range)?
        }
        (Value::Numeric(Numeric::Integer(stored)), CastType::Timestamp) => {
            timestamp_text(*stored).ok_or_else(timestamp_out_of_range)?
        }
        (Value::Numeric(Numeric::Integer(stored)), CastType::TimestampTz) => {
            timestamptz_text(*stored).ok_or_else(timestamp_out_of_range)?
        }
        (Value::Numeric(Numeric::Integer(n)), CastType::Char) if u8::try_from(*n).is_ok() => {
            char_text(*n as u8)
        }
        (Value::Numeric(Numeric::Integer(n)), _) if output.is_none() => n.to_string(),
        (Value::Numeric(Numeric::Float(f)), CastType::Float4) => float4_text(f64::from(*f) as f32),
        (Value::Numeric(Numeric::Float(f)), CastType::Float8) => float8_text(f64::from(*f)),
        (Value::Blob(bytes), CastType::Bytea) => encode_bytea(bytes, false),
        (Value::Blob(bytes), CastType::MacAddr | CastType::MacAddr8) => mac_address_text(bytes),
        (Value::Blob(_), CastType::Inet | CastType::Cidr) => network_text(value)?,
        (Value::Blob(_), CastType::Uuid) => crate::pg_type::uuid_output(value)?,
        (Value::Blob(_), CastType::Interval) => interval_text(Interval::from_value(value)?),
        (Value::Blob(bytes), CastType::Int2Vector | CastType::OidVector) => {
            match vector_text(bytes) {
                Some(text) => text,
                None => return Ok(value.clone()),
            }
        }
        (value, _) => match output {
            Some(output) => output.write(value)?,
            None => return Ok(value.clone()),
        },
    };
    Ok(Value::build_text(text))
}
