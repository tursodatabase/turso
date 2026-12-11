//! The types of the PostgreSQL frontend: the built-in types that it registers
//! in place of the types of core, and the lookup of the types that are not
//! built in, which are the custom types of a schema and the row types of its
//! relations.

mod boolean;
mod bpchar;
mod byte_char;
mod bytea;
mod bytea_functions;
mod datetime;
mod float;
mod float_operators;
mod format_parser;
mod integer;
mod integer_casts;
mod integer_comparisons;
mod integer_operators;
mod json;
mod length;
mod macaddr;
mod name;
mod network;
mod network_functions;
mod number_format;
mod numeric;
mod numeric_operators;
mod oid;
mod oid_alias;
mod operator_function;
mod ordinal;
mod pseudo;
mod regclass;
mod regtype;
mod resolve;
mod text;
mod uuid;
mod varchar;
mod vector;

pub use bpchar::BpChar;
pub(crate) use byte_char::{char_from_int4, char_input, char_text, char_to_int4};
pub(crate) use bytea_functions::{bytea_to_int, int_to_bytea, register_bytea_functions};
pub(crate) use datetime::interval::{
    interval_text, interval_to_time, interval_truncate, register_interval_aggregates,
    register_interval_operator_functions, time_to_interval, timestamp_age, Interval,
    IntervalOperator, StoredInterval, INTERVAL_AVG, INTERVAL_SUM,
};
pub(crate) use datetime::{
    date_out_of_range, date_text, date_to_timestamp, register_date_operator_functions,
    register_datetime_functions, time_out_of_range, time_text, timestamp_from_unix,
    timestamp_json_text, timestamp_out_of_range, timestamp_text, timestamp_to_date,
    timestamp_to_time, timestamptz_json_text, timestamptz_text, truncate_timestamp, DateOperator,
};
pub(crate) use float::convert_float;
pub(crate) use float_operators::{register_float_operator_functions, FloatOperator, FloatType};
pub use integer::IntegerType;
pub(crate) use integer_casts::register_integer_cast_functions;
pub(crate) use integer_comparisons::register_integer_comparison_functions;
pub(crate) use integer_operators::{register_integer_operator_functions, IntegerOperator};
pub(crate) use length::{
    bpchar_length_coercion, length_coercion_function, varchar_length_coercion,
};
pub(crate) use macaddr::mac_address_text;
pub(crate) use name::name_input;
pub(crate) use network::{inet_to_cidr, network_text};
pub(crate) use network_functions::register_network_functions;
pub(crate) use number_format::register_number_format_functions;
pub(crate) use numeric::numeric_modifier_coercion;
pub use numeric::NumericType;
pub(crate) use numeric_operators::{
    numeric_function_name, numeric_function_takes, register_numeric_operator_functions,
    NUMERIC_AVG, NUMERIC_SUM,
};
pub(crate) use oid::{check_oid_range, oid_input};
pub(crate) use regclass::{parse_regclass, RegClassInput};
pub(crate) use regtype::{regtype_oid_of_text, regtype_text};
pub(crate) use resolve::{
    array_element_type, is_array_of_array, missing_type, resolve_type, resolve_user_type,
    type_exists, type_has_array, ResolvedType,
};
pub use text::Text;
pub(crate) use uuid::{random_uuid, uuid_output};
pub use varchar::Varchar;
pub(crate) use vector::{int2vector_value, oidvector_value, vector_text};

/// Whether `byte` is white space as C's `isspace` says in the C locale.
fn is_c_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

use crate::error::sqlstate_error;
use crate::type_catalog::TypeCatalog;
use std::sync::Arc;
use turso_core::schema::SchemaBuilder;
use turso_core::types::{Order, TextInput, Type};
use turso_core::{Connection, Result};
use turso_pg_catalog::{PgType, PG_CATALOG_NAMESPACE};
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_SYNTAX_ERROR};
use turso_pg_parser::WrittenTypeName;

/// What information_schema.columns says about the size of the values of a type: the
/// length, the precision, the scale and the radix of the digits.
///
/// FIXME(pg-information-schema): PostgreSQL keeps these facts in the helper functions of
/// `information_schema.sql` (`_pg_char_max_length`, `_pg_numeric_precision` and others), as
/// open lists of type oids, and `pg_type` has no column for them. They are on the row of
/// the type here, so that the one list of types says them. Running `information_schema.sql`
/// replaces them. The FIXME on `InformationSchemaColumnsTable` says what that needs.
#[derive(Clone, Copy)]
pub(crate) enum InformationSchemaFacts {
    None,
    /// A character type without a length.
    Text,
    /// A character type with a length, which is in the modifier.
    CharacterWithLength,
    /// An integer of `precision` bits.
    Integer {
        precision: i64,
    },
    /// A float with `precision` bits in its mantissa.
    Float {
        precision: i64,
    },
    Numeric,
    Date,
    /// A time with a fraction of a second, which has a precision in its modifier.
    Timestamp,
}

/// A row of `pg_type` for a built-in type that is not an array, and how
/// tursopg has the type.
pub(crate) struct BuiltInType {
    pub(crate) oid: i64,
    pub(crate) name: &'static str,
    pub(crate) is_preferred: bool,
    pub(crate) len: i64,
    pub(crate) by_value: bool,
    pub(crate) align: &'static str,
    pub(crate) storage: &'static str,
    /// Whether the frontend supports the array listed in pg_type.
    supports_array: bool,
    pub(crate) delimiter: &'static str,
    /// The type that the frontend registers in the schema, in place of the
    /// type that core registers under the same name. A pseudo-type is
    /// registered too, and says so with `Type::is_pseudo`.
    pub(crate) support: &'static dyn RegisteredType,
    pub(crate) information_schema: InformationSchemaFacts,
}

impl BuiltInType {
    pub(crate) fn catalog_row(&self) -> &'static PgType {
        TypeCatalog::by_oid(u32::try_from(self.oid).expect("a built-in oid fits in 32 bits"))
            .expect("each registered type has a pg_type row")
    }

    pub(crate) fn array_oid(&self) -> Option<i64> {
        self.supports_array.then(|| {
            let oid = self.catalog_row().typarray;
            assert_ne!(oid, 0, "a supported array must have a pg_type oid");
            i64::from(oid)
        })
    }

    /// The oid of the elements when the values of the type are arrays, else 0.
    pub(crate) fn element_oid(&self) -> i64 {
        self.support
            .array_element()
            .and_then(crate::catalog::pg_type_oid)
            .unwrap_or(0)
    }

    pub(crate) fn typtype(&self) -> &'static str {
        if self.support.is_pseudo() {
            "p"
        } else {
            "b"
        }
    }
}

/// How PostgreSQL prints the name of a type, as `format_type` does.
#[derive(Clone, Copy)]
pub(crate) enum FormatName {
    /// The same name for every modifier, such as `integer`.
    Plain(&'static str),
    /// The name and the length that the modifier holds, such as
    /// `character varying(5)`. The length is left out without a modifier.
    Length(&'static str),
    /// `numeric`, with the precision and the scale that the modifier holds.
    Numeric,
    /// `character(n)` for the length that the modifier holds, `bpchar` for a
    /// modifier that was given as -1, and `character` when none was given.
    BpChar,
}

impl FormatName {
    /// The name for the modifier `typmod`, which is `None` when the caller
    /// gives none, as `format_type(oid, NULL)` and a regtype do, and -1 when
    /// the type has no modifier.
    fn render(self, typmod: Option<i64>) -> String {
        let length = typmod.filter(|typmod| *typmod > 4).map(|typmod| typmod - 4);
        match (self, length) {
            (FormatName::Plain(name), _) => name.to_string(),
            (FormatName::Length(name), Some(length)) => format!("{name}({length})"),
            (FormatName::Length(name), None) => name.to_string(),
            (FormatName::Numeric, Some(modifier)) => {
                let precision = (modifier >> 16) & 0xffff;
                let scale = ((modifier & 0x7ff) ^ 0x400) - 0x400;
                format!("numeric({precision},{scale})")
            }
            (FormatName::Numeric, None) => "numeric".to_string(),
            (FormatName::BpChar, Some(length)) => format!("character({length})"),
            (FormatName::BpChar, None) if typmod.is_some() => "bpchar".to_string(),
            (FormatName::BpChar, None) => "character".to_string(),
        }
    }
}

/// The parameter `name` of a type, which takes values of the type `ty`.
fn type_param(name: &str, ty: &str) -> turso_core::ast::TypeParam {
    turso_core::ast::TypeParam {
        name: name.to_string(),
        ty: Some(ty.to_string()),
    }
}

/// A type that the frontend registers. It says how PostgreSQL prints its
/// name, because it is the one place that knows the type.
pub(crate) trait RegisteredType: Type {
    fn format_name(&self) -> FormatName;

    /// The type modifier that the modifiers written after the name of the type
    /// make, as the `typmodin` function of its pg_type row does: the 5 of
    /// `varchar(5)` make 9. `None` for a type that takes no modifier.
    ///
    /// FIXME(pg-catalog): The `typmodin` column of pg_type names a function for each type that takes a modifier (`varchartypmodin`, `numerictypmodin`), which tursopg does not have. This stands for them. The functions of pg_proc replace it.
    fn type_modifier(&self, _modifiers: &[i64]) -> Option<i64> {
        None
    }
}

/// The size in bytes of the header of a value (`VARHDRSZ`), which the type
/// modifier of a string type adds to its length.
pub(crate) const VARHDRSZ: i64 = 4;

/// The type modifier that the modifiers written after the type with the pg_type
/// oid `oid` make, `None` when the type takes none.
pub(crate) fn type_modifier(oid: i64, modifiers: &[i64]) -> Option<i64> {
    built_in_type(oid)?.support.type_modifier(modifiers)
}

macro_rules! built_in_types {
    ($((
        $oid:literal, $name:literal, $is_preferred:literal, $len:literal,
        $by_value:literal, $align:literal, $storage:literal, $supports_array:literal,
        $delimiter:literal, $support:expr, $information_schema:expr
    ),)*) => {
        [$(BuiltInType {
            oid: $oid,
            name: $name,
            is_preferred: $is_preferred,
            len: $len,
            by_value: $by_value,
            align: $align,
            storage: $storage,
            supports_array: $supports_array,
            delimiter: $delimiter,
            support: $support,
            information_schema: $information_schema,
        },)*]
    };
}

/// The built-in types that tursopg supports, with the values of their pg_type
/// rows in PostgreSQL 18: oid, typname, typispreferred, typlen,
/// typbyval, typalign, typstorage, array support and typdelim. The pg_type table
/// lists these rows and the row of the array of each type that has one.
///
/// A type has a row here only when tursopg supports it, so that pg_type says
/// which types tursopg has. A type that the translator only stores as
/// another type without reading its text, such as point, xml or money, and a
/// type that it refuses as the type of a column, such as time,
/// has no row.
pub(crate) static BUILT_IN_TYPES: [BuiltInType; 54] = built_in_types! {
    (16, "bool", true, 1, true, "c", "p", true, ",", &boolean::Boolean, InformationSchemaFacts::None),
    (17, "bytea", false, -1, false, "i", "x", true, ",", &bytea::Bytea, InformationSchemaFacts::None),
    (18, "char", false, 1, true, "c", "p", true, ",", &byte_char::ByteChar, InformationSchemaFacts::None),
    (19, "name", false, 64, false, "c", "p", true, ",", &name::Name, InformationSchemaFacts::None),
    (20, "int8", false, 8, true, "d", "p", true, ",", &IntegerType::Int8, InformationSchemaFacts::Integer { precision: 64 }),
    (21, "int2", false, 2, true, "s", "p", true, ",", &IntegerType::Int2, InformationSchemaFacts::Integer { precision: 16 }),
    // FIXME(registered-types): int2vector has no array yet: `int2vector[]` is refused, so typarray is 0 and not the 1006 of PostgreSQL.
    (22, "int2vector", false, -1, false, "i", "p", false, ",", &vector::Vector::Int2, InformationSchemaFacts::None),
    (23, "int4", false, 4, true, "i", "p", true, ",", &IntegerType::Int4, InformationSchemaFacts::Integer { precision: 32 }),
    (25, "text", true, -1, false, "i", "x", true, ",", &Text, InformationSchemaFacts::Text),
    (26, "oid", true, 4, true, "i", "p", true, ",", &oid::Oid, InformationSchemaFacts::None),
    // FIXME(registered-types): oidvector has no array yet: `oidvector[]` is refused, so typarray is 0 and not the 1013 of PostgreSQL.
    (30, "oidvector", false, -1, false, "i", "p", false, ",", &vector::Vector::Oid, InformationSchemaFacts::None),
    (114, "json", false, -1, false, "i", "x", true, ",", &json::Json, InformationSchemaFacts::None),
    (650, "cidr", false, -1, false, "i", "m", true, ",", &network::Network::Cidr, InformationSchemaFacts::None),
    (700, "float4", false, 4, true, "i", "p", true, ",", &float::Float4, InformationSchemaFacts::Float { precision: 24 }),
    // FIXME(pg-catalog): A function of a float4 or float8 has no registered result type, so its result is written as a plain REAL. Result types from pg_proc give it the type.
    (701, "float8", true, 8, true, "d", "p", true, ",", &float::Float8, InformationSchemaFacts::Float { precision: 53 }),
    (774, "macaddr8", false, 8, false, "i", "p", true, ",", &macaddr::MacAddress::Eight, InformationSchemaFacts::None),
    (829, "macaddr", false, 6, false, "i", "p", true, ",", &macaddr::MacAddress::Six, InformationSchemaFacts::None),
    (869, "inet", true, -1, false, "i", "m", true, ",", &network::Network::Inet, InformationSchemaFacts::None),
    (1042, "bpchar", false, -1, false, "i", "x", true, ",", &BpChar, InformationSchemaFacts::CharacterWithLength),
    (1043, "varchar", false, -1, false, "i", "x", true, ",", &Varchar, InformationSchemaFacts::CharacterWithLength),
    // FIXME(registered-types): date has no array yet: `date[]` is refused, so typarray is 0 and not the 1182 of PostgreSQL.
    (1082, "date", false, 4, true, "i", "p", false, ",", &datetime::DateTime::Date, InformationSchemaFacts::Date),
    // FIXME(registered-types): time has no array yet: `time[]` is refused, so typarray is 0 and not the 1183 of PostgreSQL.
    (1083, "time", false, 8, true, "d", "p", false, ",", &datetime::DateTime::Time, InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): timestamp has no array yet: `timestamp[]` is refused, so typarray is 0 and not the 1115 of PostgreSQL.
    (1114, "timestamp", false, 8, true, "d", "p", false, ",", &datetime::DateTime::Timestamp, InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): timestamptz has no array yet: `timestamptz[]` is refused, so typarray is 0 and not the 1185 of PostgreSQL.
    (1184, "timestamptz", true, 8, true, "d", "p", false, ",", &datetime::DateTime::TimestampTz, InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): interval has no array yet: `interval[]` is refused, so typarray is 0 and not the 1187 of PostgreSQL.
    (1186, "interval", false, 16, false, "d", "p", false, ",", &datetime::interval::IntervalType, InformationSchemaFacts::Timestamp),
    (1700, "numeric", false, -1, false, "i", "m", true, ",", &NumericType, InformationSchemaFacts::Numeric),
    (2205, "regclass", false, 4, true, "i", "p", true, ",", &oid_alias::OidAlias::RegClass, InformationSchemaFacts::None),
    (2206, "regtype", false, 4, true, "i", "p", true, ",", &oid_alias::OidAlias::RegType, InformationSchemaFacts::None),
    (32, "pg_ddl_command", false, 8, true, "d", "p", false, ",", &pseudo::Pseudo("pg_ddl_command"), InformationSchemaFacts::None),
    (269, "table_am_handler", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("table_am_handler"), InformationSchemaFacts::None),
    (325, "index_am_handler", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("index_am_handler"), InformationSchemaFacts::None),
    (705, "unknown", false, -2, false, "c", "p", false, ",", &pseudo::Pseudo("unknown"), InformationSchemaFacts::None),
    // FIXME(registered-types): record has no array yet: `record[]` is refused, so typarray is 0 and not the 2287 of PostgreSQL.
    (2249, "record", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("record"), InformationSchemaFacts::None),
    // FIXME(registered-types): cstring has no array yet: `cstring[]` is refused, so typarray is 0 and not the 1263 of PostgreSQL.
    (2275, "cstring", false, -2, false, "c", "p", false, ",", &pseudo::Pseudo("cstring"), InformationSchemaFacts::None),
    (2277, "anyarray", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anyarray"), InformationSchemaFacts::None),
    (2278, "void", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("void"), InformationSchemaFacts::None),
    (2279, "trigger", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("trigger"), InformationSchemaFacts::None),
    (2280, "language_handler", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("language_handler"), InformationSchemaFacts::None),
    (2281, "internal", false, 8, true, "d", "p", false, ",", &pseudo::Pseudo("internal"), InformationSchemaFacts::None),
    (2283, "anyelement", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("anyelement"), InformationSchemaFacts::None),
    (2776, "anynonarray", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("anynonarray"), InformationSchemaFacts::None),
    (3115, "fdw_handler", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("fdw_handler"), InformationSchemaFacts::None),
    (3310, "tsm_handler", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("tsm_handler"), InformationSchemaFacts::None),
    (3500, "anyenum", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("anyenum"), InformationSchemaFacts::None),
    (3831, "anyrange", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anyrange"), InformationSchemaFacts::None),
    (3838, "event_trigger", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("event_trigger"), InformationSchemaFacts::None),
    (4537, "anymultirange", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anymultirange"), InformationSchemaFacts::None),
    (4538, "anycompatiblemultirange", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anycompatiblemultirange"), InformationSchemaFacts::None),
    (5077, "anycompatible", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("anycompatible"), InformationSchemaFacts::None),
    (5078, "anycompatiblearray", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anycompatiblearray"), InformationSchemaFacts::None),
    (5079, "anycompatiblenonarray", false, 4, true, "i", "p", false, ",", &pseudo::Pseudo("anycompatiblenonarray"), InformationSchemaFacts::None),
    (5080, "anycompatiblerange", false, -1, false, "d", "x", false, ",", &pseudo::Pseudo("anycompatiblerange"), InformationSchemaFacts::None),
    (2950, "uuid", false, 16, false, "c", "p", true, ",", &uuid::Uuid, InformationSchemaFacts::None),
    (3802, "jsonb", false, -1, false, "i", "x", true, ",", &json::Jsonb, InformationSchemaFacts::None),
};

impl BuiltInType {
    /// The name that `format_type` prints for the type with the modifier
    /// `typmod` (see `FormatName::render`).
    fn format_name(&self, typmod: Option<i64>) -> String {
        self.support.format_name().render(typmod)
    }
}

/// The name that `format_type` prints for the type with the oid `oid` and the
/// modifier `typmod` (-1 when there is none), or None when tursopg has no
/// type with that oid. The array of a type is the name of the type and `[]`.
pub(crate) fn type_format_name(oid: i64, typmod: Option<i64>) -> Option<String> {
    if let Some(ty) = built_in_type(oid) {
        return Some(ty.format_name(typmod));
    }
    if let Some(element) = built_in_array_element(oid) {
        return Some(format!("{}[]", element.format_name(typmod)));
    }
    None
}

/// The built-in type whose pg_type row has `oid`.
pub(crate) fn built_in_type(oid: i64) -> Option<&'static BuiltInType> {
    BUILT_IN_TYPES.iter().find(|ty| ty.oid == oid)
}

/// The oid of the array of the type `element` (`typarray` of its pg_type row),
/// `None` when the frontend does not support that array.
pub(crate) fn array_type_oid(element: i64) -> Option<i64> {
    built_in_type(element).and_then(BuiltInType::array_oid)
}

/// The built-in type whose array has the pg_type row with `oid`.
pub(crate) fn built_in_array_element(oid: i64) -> Option<&'static BuiltInType> {
    let row = TypeCatalog::by_oid(u32::try_from(oid).ok()?)?;
    let element = built_in_type(i64::from(row.typelem))?;
    (element.array_oid() == Some(oid)).then_some(element)
}

/// Adds the types that the frontend registers to `builder`. Each one replaces
/// the type that core registered under the same name.
pub(crate) fn register_builtin_types(builder: SchemaBuilder) -> Result<SchemaBuilder> {
    BUILT_IN_TYPES
        .iter()
        .try_fold(builder, |builder, ty| builder.builtin_type(ty.support))
}

/// FIXME(pg-catalog): This finds the input function of a type (`typinput` of its pg_type row) in `BUILT_IN_TYPES`, for a caller that holds only the oid of a built-in type: the conversions of casts.rs, the parameters of the server and the check of a string literal. A caller that resolves a type name finds the INPUT in the definition of the type (`lookup_type_name`). A type without an INPUT is still read by hand (`hand_written_input_error`, the conversions of casts.rs, the parameters of the server). Each of those copies goes away when its type gets an INPUT, and a lookup of `typinput` in a pg_type table replaces this function (see `Type::input`).
/// The INPUT of the built-in type whose pg_type row has `oid`: the function
/// that reads text as a value of the type. None for a type that has no INPUT
/// yet.
pub fn type_input(oid: i64) -> Option<TextInput> {
    built_in_type(oid)?.support.input()
}

/// The INPUT of the built-in type that a column declared as `declared_type`
/// has, when the type does not store its values as text. None for a type
/// that stores text, such as `name`, and for a name of no built-in type.
pub(crate) fn input_of_type_that_stores_no_text(declared_type: &str) -> Option<TextInput> {
    let ty = built_in_type(crate::catalog::pg_type_oid(declared_type)?)?;
    (!ty.support.base().eq_ignore_ascii_case("text"))
        .then(|| ty.support.input())
        .flatten()
}

// FIXME(pg-catalog): `lookup_type_name` is the one place that says what a type name written as text is. The names written in a statement do not come here yet: the translator of turso_pg_parser maps them by its own lists (`map_pg_type`, `cast_target_type`, and `BASE_TYPES`, `PSEUDO_TYPES` and `POLYMORPHIC_TYPES` in create_function.rs) and passes a name it does not know on. A cast is the exception: the translator asks `resolve_user_type` what the name of its type means, which refuses `1::nosuchtype`. `pg_type_oid` of catalog.rs is not a lookup of a written name: it reads the type of a stored column, and knows names of SQLite such as `tinyint`. When casts, column types and function signatures resolve their type names here, those lists go away.

/// A type that a name written in SQL stands for.
#[derive(Debug)]
pub(crate) struct NamedType {
    /// The name of the type as PostgreSQL writes it in an error, with its
    /// schema when the name was written with one.
    pub(crate) written_name: String,
    /// The modifiers written after the name, such as 10 and 2 in
    /// `numeric(10, 2)`.
    pub(crate) modifiers: Vec<i64>,
    /// How many array dimensions the name has, for `int[]` and for `_int4`.
    pub(crate) array_dimensions: u32,
    pub(crate) kind: NamedTypeKind,
}

#[derive(Debug)]
pub(crate) enum NamedTypeKind {
    /// A type with a row in the pg_type of tursopg, and the typname of the
    /// row.
    BuiltIn { oid: i64, typname: &'static str },
    /// A type made by CREATE TYPE or CREATE DOMAIN, with its key.
    Custom { key: String },
    /// The row type of a table, a view or a sequence.
    RowOfRelation,
}

/// The type that `text` names, as PostgreSQL resolves a type name written as
/// text: its grammar reads the name (`parseTypeString`), and the name is
/// looked up in `pg_catalog` and then in the schemas of the search path.
/// Text that is not a type name fails with 42601, a name of no type with
/// 42704, and a type of PostgreSQL that tursopg does not have with 0A000.
pub(crate) fn lookup_type_name(conn: &Arc<Connection>, text: &str) -> Result<NamedType> {
    let written = turso_pg_parser::parse_type_name(text).map_err(crate::error::sql_parse_error)?;
    let written_name = written.qualified_name();
    let Some((kind, array_dimensions)) = lookup_type(conn, &written) else {
        let schema = written.schema.as_deref();
        let dimensions = written.array_dimensions as usize;
        let array_of_array = is_array_of_array(conn, schema, &written.name, dimensions);
        if let (false, Some(ResolvedType::OnlyInPostgres { .. })) =
            (array_of_array, resolve_type(conn, schema, &written.name))
        {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("type \"{written_name}\" is not supported"),
                None,
            ));
        }
        let written_name = match array_of_array {
            true => format!("{written_name}{}", "[]".repeat(dimensions)),
            false => written_name,
        };
        let (sqlstate, message) = missing_type(conn, schema, &written_name);
        return Err(sqlstate_error(sqlstate, message, None));
    };
    let takes_modifiers = match kind {
        NamedTypeKind::BuiltIn { oid, .. } => type_modifier_input(oid).is_some(),
        NamedTypeKind::Custom { .. } | NamedTypeKind::RowOfRelation => false,
    };
    if !written.modifiers.is_empty() && !takes_modifiers {
        return Err(sqlstate_error(
            SQLSTATE_SYNTAX_ERROR,
            format!("type modifier is not allowed for type \"{written_name}\""),
            None,
        ));
    }
    Ok(NamedType {
        written_name,
        modifiers: written.modifiers,
        array_dimensions,
        kind,
    })
}

/// `typmodin` of the pg_type row `oid` in PostgreSQL 18: the name of the
/// function that reads the modifiers written after the name of the type, such
/// as the 10 of `varchar(10)`. None for a type that takes no modifier.
pub(crate) fn type_modifier_input(oid: i64) -> Option<&'static str> {
    let row = TypeCatalog::by_oid(u32::try_from(oid).ok()?)?;
    turso_pg_catalog::PgProc::by_oid(row.typmodin).map(|function| function.proname)
}

/// Whether an array of the type with the pg_type oid `oid` can hold its
/// elements: they compare by their stored form, so a type with an order of
/// its own, such as numeric or bpchar, has no array.
pub(crate) fn has_array_form(oid: i64) -> bool {
    built_in_type(oid)
        .is_some_and(|ty| !ty.support.is_pseudo() && !matches!(ty.support.order(), Order::Own(_)))
}

/// Whether the type written `name` takes no modifier: its `typmodin` in
/// `pg_type` is 0, so a modifier after its name is a syntax error. An array
/// such as `text[]` is the row `_text`. False for a name that `pg_type` does
/// not have.
pub(crate) fn takes_no_type_modifier(name: &str) -> bool {
    let element = name.trim_end_matches("[]");
    let Some(mut row) = TypeCatalog::in_builtin_schemas(element) else {
        return false;
    };
    if element.len() != name.len() {
        let Some(array) = TypeCatalog::by_oid(row.typarray) else {
            return false;
        };
        row = array;
    }
    row.typmodin == 0
}

fn lookup_type(conn: &Arc<Connection>, written: &WrittenTypeName) -> Option<(NamedTypeKind, u32)> {
    let schema = written.schema.as_deref();
    let dimensions = written.array_dimensions as usize;
    if is_array_of_array(conn, schema, &written.name, dimensions) {
        return None;
    }
    if schema.is_none_or(|schema| schema == "pg_catalog") {
        if let Some((oid, typname, dimensions_of_name)) = built_in_type_named(&written.name) {
            return Some((
                NamedTypeKind::BuiltIn { oid, typname },
                written.array_dimensions + dimensions_of_name,
            ));
        }
    }
    let (resolved, dimensions_of_name) = match resolve_type(conn, schema, &written.name) {
        Some(resolved) => (resolved, 0),
        None => (array_element_type(conn, schema, &written.name)?, 1),
    };
    let kind = match resolved {
        ResolvedType::User(type_def) => NamedTypeKind::Custom {
            key: type_def.stored_name().to_string(),
        },
        ResolvedType::BuiltIn(_) | ResolvedType::OnlyInPostgres { .. } => return None,
        ResolvedType::RowOfRelation => NamedTypeKind::RowOfRelation,
    };
    Some((kind, written.array_dimensions + dimensions_of_name))
}

/// The oid and the typname of the built-in type whose pg_type row has the
/// name `typname`, and 1 when the name is that of the row of its array, such
/// as `_int4`: the oid and the typname are then those of the element type.
pub(crate) fn built_in_type_named(typname: &str) -> Option<(i64, &'static str, u32)> {
    let Some(row) = TypeCatalog::by_name(PG_CATALOG_NAMESPACE, typname) else {
        // Keep the unsupported-array error for spellings such as _void.
        let element = TypeCatalog::by_name(PG_CATALOG_NAMESPACE, typname.strip_prefix('_')?)?;
        let ty = built_in_type(i64::from(element.oid))?;
        return Some((ty.oid, element.typname, 1));
    };
    if let Some(ty) = built_in_type(i64::from(row.oid)) {
        return Some((ty.oid, row.typname, 0));
    }
    let element = built_in_type(i64::from(row.typelem))?;
    (element.catalog_row().typarray == row.oid).then_some((element.oid, element.name, 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_pseudo_type_of_postgres_is_registered_as_one() {
        for row in turso_pg_catalog::PG_TYPE.iter() {
            let is_array = row.typname.starts_with('_');
            if row.typtype != 'p' || is_array || row.typname == "any" {
                continue;
            }
            let ty = BUILT_IN_TYPES
                .iter()
                .find(|ty| ty.name == row.typname)
                .unwrap_or_else(|| panic!("{} has no row in BUILT_IN_TYPES", row.typname));
            assert!(
                ty.support.is_pseudo(),
                "{} is not a pseudo-type",
                row.typname
            );
        }
    }

    #[test]
    fn built_in_types_have_the_typtype_of_the_catalog() {
        for ty in BUILT_IN_TYPES.iter() {
            let row = turso_pg_catalog::PG_TYPE
                .iter()
                .find(|row| i64::from(row.oid) == ty.oid)
                .unwrap_or_else(|| panic!("{} is not in the catalog", ty.name));
            assert_eq!(ty.typtype(), row.typtype.to_string(), "{}", ty.name);
        }
    }

    #[test]
    fn registered_types_and_supported_arrays_match_the_catalog() {
        for ty in &BUILT_IN_TYPES {
            assert_eq!(built_in_type_named(ty.name), Some((ty.oid, ty.name, 0)));
            if let Some(oid) = ty.array_oid() {
                let array = TypeCatalog::by_oid(oid.try_into().unwrap()).unwrap();
                assert_eq!(
                    built_in_type_named(array.typname),
                    Some((ty.oid, ty.name, 1))
                );
                assert_eq!(built_in_array_element(oid).unwrap().oid, ty.oid);
            }
        }
    }

    #[test]
    fn catalog_arrays_do_not_enable_unsupported_types() {
        let (date, _, _) = built_in_type_named("_date").unwrap();
        assert!(built_in_type(date).unwrap().array_oid().is_none());
        assert!(built_in_array_element(1182).is_none());
        assert!(built_in_array_element(22).is_none());
        assert!(built_in_type_named("point").is_none());
        assert_eq!(built_in_type_named("_void"), Some((2278, "void", 1)));
        assert!(takes_no_type_modifier("int4[][]"));
        assert!(!takes_no_type_modifier("varchar[]"));
        assert!(!takes_no_type_modifier("void[]"));
    }

    #[test]
    fn a_pseudo_type_has_no_array_form() {
        for ty in BUILT_IN_TYPES.iter().filter(|ty| ty.support.is_pseudo()) {
            assert!(!has_array_form(ty.oid), "{}", ty.name);
        }
    }
}
