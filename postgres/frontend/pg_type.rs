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
mod integer;
mod integer_operators;
mod json;
mod length;
mod macaddr;
mod name;
mod network;
mod network_functions;
mod numeric;
mod numeric_operators;
mod oid;
mod oid_alias;
mod operator_function;
mod regclass;
mod regtype;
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
    time_out_of_range, time_text, timestamp_from_unix, timestamp_json_text, timestamp_out_of_range,
    timestamp_text, timestamp_to_date, timestamp_to_time, timestamptz_json_text, timestamptz_text,
    truncate_timestamp, DateOperator,
};
pub(crate) use float::convert_float;
pub(crate) use float_operators::{register_float_operator_functions, FloatOperator, FloatType};
pub use integer::IntegerType;
pub(crate) use integer_operators::{register_integer_operator_functions, IntegerOperator};
pub(crate) use length::{
    bpchar_length_coercion, length_coercion_function, varchar_length_coercion,
};
pub(crate) use macaddr::mac_address_text;
pub(crate) use name::name_input;
pub(crate) use network::{inet_to_cidr, network_text};
pub(crate) use network_functions::register_network_functions;
pub(crate) use numeric::numeric_modifier_coercion;
pub use numeric::NumericType;
pub(crate) use numeric_operators::{
    numeric_function_name, numeric_function_takes, register_numeric_operator_functions,
    NUMERIC_AVG, NUMERIC_SUM,
};
pub(crate) use oid::{check_oid_range, oid_input};
pub(crate) use regclass::{parse_regclass, RegClassInput};
pub(crate) use regtype::{regtype_oid_of_text, regtype_text};
pub use text::Text;
pub(crate) use uuid::{random_uuid, uuid_bytes, uuid_output};
pub use varchar::Varchar;
pub(crate) use vector::{int2vector_value, oidvector_value, vector_text};

/// Whether `byte` is white space as C's `isspace` says in the C locale.
fn is_c_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

use crate::error::sqlstate_error;
use crate::session::relation_lookup_namespaces;
use std::sync::Arc;
use turso_core::schema::{RelationKind, SchemaBuilder};
use turso_core::types::{Order, TextInput, TextOutput, Type};
use turso_core::{Connection, Result};
use turso_pg_parser::sqlstate::{
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_SCHEMA_NAME, SQLSTATE_SYNTAX_ERROR,
    SQLSTATE_UNDEFINED_OBJECT,
};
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
    pub(crate) category: &'static str,
    pub(crate) is_preferred: bool,
    pub(crate) len: i64,
    pub(crate) by_value: bool,
    pub(crate) align: &'static str,
    pub(crate) storage: &'static str,
    /// The oid of the pg_type row of the array of the type, which is named
    /// `_` and the name of the type. 0 when tursopg has no array of the type.
    pub(crate) array_oid: i64,
    pub(crate) delimiter: &'static str,
    pub(crate) support: Support,
    pub(crate) information_schema: InformationSchemaFacts,
}

impl BuiltInType {
    /// The oid of the elements when the values of the type are arrays, else 0.
    pub(crate) fn element_oid(&self) -> i64 {
        match &self.support {
            Support::Registered(ty) => ty
                .array_element()
                .and_then(crate::catalog::pg_type_oid)
                .unwrap_or(0),
            Support::Pseudo(_) => 0,
        }
    }

    pub(crate) fn typtype(&self) -> &'static str {
        match self.support {
            Support::Pseudo(_) => "p",
            Support::Registered(_) => "b",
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
    match &built_in_type(oid)?.support {
        Support::Registered(registered) => registered.type_modifier(modifiers),
        Support::Pseudo(_) => None,
    }
}

/// How tursopg has a built-in type.
pub(crate) enum Support {
    /// The frontend registers the type in the schema, in place of the type
    /// that core registers under the same name.
    Registered(&'static dyn RegisteredType),
    /// A pseudo-type, which is the type of an expression or of a function
    /// result and never the type of a column.
    Pseudo(FormatName),
}

macro_rules! built_in_types {
    ($((
        $oid:literal, $name:literal, $category:literal, $is_preferred:literal, $len:literal,
        $by_value:literal, $align:literal, $storage:literal, $array_oid:literal,
        $delimiter:literal, $support:expr, $information_schema:expr
    ),)*) => {
        [$(BuiltInType {
            oid: $oid,
            name: $name,
            category: $category,
            is_preferred: $is_preferred,
            len: $len,
            by_value: $by_value,
            align: $align,
            storage: $storage,
            array_oid: $array_oid,
            delimiter: $delimiter,
            support: $support,
            information_schema: $information_schema,
        },)*]
    };
}

/// The built-in types that tursopg supports, with the values of their pg_type
/// rows in PostgreSQL 18: oid, typname, typcategory, typispreferred, typlen,
/// typbyval, typalign, typstorage, typarray and typdelim. The pg_type table
/// lists these rows and the row of the array of each type that has one.
///
/// A type has a row here only when tursopg supports it, so that pg_type says
/// which types tursopg has. A type that the translator only stores as
/// another type without reading its text, such as point, xml or money, and a
/// type that it refuses as the type of a column, such as time,
/// has no row.
pub(crate) static BUILT_IN_TYPES: [BuiltInType; 37] = built_in_types! {
    (16, "bool", "B", true, 1, true, "c", "p", 1000, ",", Support::Registered(&boolean::Boolean), InformationSchemaFacts::None),
    (17, "bytea", "U", false, -1, false, "i", "x", 1001, ",", Support::Registered(&bytea::Bytea), InformationSchemaFacts::None),
    (18, "char", "Z", false, 1, true, "c", "p", 1002, ",", Support::Registered(&byte_char::ByteChar), InformationSchemaFacts::None),
    (19, "name", "S", false, 64, false, "c", "p", 1003, ",", Support::Registered(&name::Name), InformationSchemaFacts::None),
    (20, "int8", "N", false, 8, true, "d", "p", 1016, ",", Support::Registered(&IntegerType::Int8), InformationSchemaFacts::Integer { precision: 64 }),
    (21, "int2", "N", false, 2, true, "s", "p", 1005, ",", Support::Registered(&IntegerType::Int2), InformationSchemaFacts::Integer { precision: 16 }),
    // FIXME(registered-types): int2vector has no array yet: `int2vector[]` is refused, so typarray is 0 and not the 1006 of PostgreSQL.
    (22, "int2vector", "A", false, -1, false, "i", "p", 0, ",", Support::Registered(&vector::Vector::Int2), InformationSchemaFacts::None),
    (23, "int4", "N", false, 4, true, "i", "p", 1007, ",", Support::Registered(&IntegerType::Int4), InformationSchemaFacts::Integer { precision: 32 }),
    (25, "text", "S", true, -1, false, "i", "x", 1009, ",", Support::Registered(&Text), InformationSchemaFacts::Text),
    (26, "oid", "N", true, 4, true, "i", "p", 1028, ",", Support::Registered(&oid::Oid), InformationSchemaFacts::None),
    // FIXME(registered-types): oidvector has no array yet: `oidvector[]` is refused, so typarray is 0 and not the 1013 of PostgreSQL.
    (30, "oidvector", "A", false, -1, false, "i", "p", 0, ",", Support::Registered(&vector::Vector::Oid), InformationSchemaFacts::None),
    (114, "json", "U", false, -1, false, "i", "x", 199, ",", Support::Registered(&json::Json), InformationSchemaFacts::None),
    (650, "cidr", "I", false, -1, false, "i", "m", 651, ",", Support::Registered(&network::Network::Cidr), InformationSchemaFacts::None),
    (700, "float4", "N", false, 4, true, "i", "p", 1021, ",", Support::Registered(&float::Float4), InformationSchemaFacts::Float { precision: 24 }),
    // FIXME(pg-catalog): A function of a float4 or float8 has no registered result type, so its result is written as a plain REAL. Result types from pg_proc give it the type.
    (701, "float8", "N", true, 8, true, "d", "p", 1022, ",", Support::Registered(&float::Float8), InformationSchemaFacts::Float { precision: 53 }),
    (774, "macaddr8", "U", false, 8, false, "i", "p", 775, ",", Support::Registered(&macaddr::MacAddress::Eight), InformationSchemaFacts::None),
    (829, "macaddr", "U", false, 6, false, "i", "p", 1040, ",", Support::Registered(&macaddr::MacAddress::Six), InformationSchemaFacts::None),
    (869, "inet", "I", true, -1, false, "i", "m", 1041, ",", Support::Registered(&network::Network::Inet), InformationSchemaFacts::None),
    (1042, "bpchar", "S", false, -1, false, "i", "x", 1014, ",", Support::Registered(&BpChar), InformationSchemaFacts::CharacterWithLength),
    (1043, "varchar", "S", false, -1, false, "i", "x", 1015, ",", Support::Registered(&Varchar), InformationSchemaFacts::CharacterWithLength),
    // FIXME(registered-types): date has no array yet: `date[]` is refused, so typarray is 0 and not the 1182 of PostgreSQL.
    (1082, "date", "D", false, 4, true, "i", "p", 0, ",", Support::Registered(&datetime::DateTime::Date), InformationSchemaFacts::Date),
    // FIXME(registered-types): time has no array yet: `time[]` is refused, so typarray is 0 and not the 1183 of PostgreSQL.
    (1083, "time", "D", false, 8, true, "d", "p", 0, ",", Support::Registered(&datetime::DateTime::Time), InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): timestamp has no array yet: `timestamp[]` is refused, so typarray is 0 and not the 1115 of PostgreSQL.
    (1114, "timestamp", "D", false, 8, true, "d", "p", 0, ",", Support::Registered(&datetime::DateTime::Timestamp), InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): timestamptz has no array yet: `timestamptz[]` is refused, so typarray is 0 and not the 1185 of PostgreSQL.
    (1184, "timestamptz", "D", true, 8, true, "d", "p", 0, ",", Support::Registered(&datetime::DateTime::TimestampTz), InformationSchemaFacts::Timestamp),
    // FIXME(registered-types): interval has no array yet: `interval[]` is refused, so typarray is 0 and not the 1187 of PostgreSQL.
    (1186, "interval", "T", false, 16, false, "d", "p", 0, ",", Support::Registered(&datetime::interval::IntervalType), InformationSchemaFacts::Timestamp),
    (1700, "numeric", "N", false, -1, false, "i", "m", 1231, ",", Support::Registered(&NumericType), InformationSchemaFacts::Numeric),
    (2205, "regclass", "N", false, 4, true, "i", "p", 2210, ",", Support::Registered(&oid_alias::OidAlias::RegClass), InformationSchemaFacts::None),
    (2206, "regtype", "N", false, 4, true, "i", "p", 2211, ",", Support::Registered(&oid_alias::OidAlias::RegType), InformationSchemaFacts::None),
    (2277, "anyarray", "P", false, -1, false, "d", "x", 0, ",", Support::Pseudo(FormatName::Plain("anyarray")), InformationSchemaFacts::None),
    (2278, "void", "P", false, 4, true, "i", "p", 0, ",", Support::Pseudo(FormatName::Plain("void")), InformationSchemaFacts::None),
    (2283, "anyelement", "P", false, 4, true, "i", "p", 0, ",", Support::Pseudo(FormatName::Plain("anyelement")), InformationSchemaFacts::None),
    (2776, "anynonarray", "P", false, 4, true, "i", "p", 0, ",", Support::Pseudo(FormatName::Plain("anynonarray")), InformationSchemaFacts::None),
    (2950, "uuid", "U", false, 16, false, "c", "p", 2951, ",", Support::Registered(&uuid::Uuid), InformationSchemaFacts::None),
    (3802, "jsonb", "U", false, -1, false, "i", "x", 3807, ",", Support::Registered(&json::Jsonb), InformationSchemaFacts::None),
    (5077, "anycompatible", "P", false, 4, true, "i", "p", 0, ",", Support::Pseudo(FormatName::Plain("anycompatible")), InformationSchemaFacts::None),
    (5078, "anycompatiblearray", "P", false, -1, false, "d", "x", 0, ",", Support::Pseudo(FormatName::Plain("anycompatiblearray")), InformationSchemaFacts::None),
    (5079, "anycompatiblenonarray", "P", false, 4, true, "i", "p", 0, ",", Support::Pseudo(FormatName::Plain("anycompatiblenonarray")), InformationSchemaFacts::None),
};

impl BuiltInType {
    /// The name that `format_type` prints for the type with the modifier
    /// `typmod` (see `FormatName::render`).
    fn format_name(&self, typmod: Option<i64>) -> String {
        match self.support {
            Support::Registered(registered) => registered.format_name().render(typmod),
            Support::Pseudo(name) => name.render(typmod),
        }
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

/// The built-in type whose array has the pg_type row with `oid`.
pub(crate) fn built_in_array_element(oid: i64) -> Option<&'static BuiltInType> {
    BUILT_IN_TYPES
        .iter()
        .find(|ty| ty.array_oid != 0 && ty.array_oid == oid)
}

/// Adds the types that the frontend registers to `builder`. Each one replaces
/// the type that core registered under the same name.
pub(crate) fn register_builtin_types(builder: SchemaBuilder) -> Result<SchemaBuilder> {
    BUILT_IN_TYPES
        .iter()
        .try_fold(builder, |builder, ty| match ty.support {
            Support::Registered(registered) => builder.builtin_type(registered),
            Support::Pseudo(_) => Ok(builder),
        })
}

/// FIXME(pg-catalog): This finds the input function of a type (`typinput` of its pg_type row) in `BUILT_IN_TYPES`, for a caller that holds only the oid of a built-in type: the conversions of casts.rs, the parameters of the server and the check of a string literal. A caller that resolves a type name finds the INPUT in the definition of the type (`lookup_type_name`). A type without an INPUT is still read by hand (`hand_written_input_error`, the conversions of casts.rs, the parameters of the server). Each of those copies goes away when its type gets an INPUT, and a lookup of `typinput` in a pg_type table replaces this function (see `Type::input`).
/// The INPUT of the built-in type whose pg_type row has `oid`: the function
/// that reads text as a value of the type. None for a type that has no INPUT
/// yet.
pub fn type_input(oid: i64) -> Option<TextInput> {
    match built_in_type(oid)?.support {
        Support::Registered(registered) => registered.input(),
        Support::Pseudo(_) => None,
    }
}

/// FIXME(pg-catalog): As `type_input` finds `typinput`, this finds the output function of a type (`typoutput`) in `BUILT_IN_TYPES`. A lookup of `typoutput` in a pg_type table replaces it.
/// The OUTPUT of the built-in type whose pg_type row has `oid`: the function
/// that writes a value of the type as text. None for a type that has no
/// OUTPUT yet.
pub fn type_output(oid: i64) -> Option<TextOutput> {
    match built_in_type(oid)?.support {
        Support::Registered(registered) => registered.output(),
        Support::Pseudo(_) => None,
    }
}

// FIXME(pg-catalog): `lookup_type_name` is the one place that says what a type name written as text is. The names written in a statement do not come here yet: the translator of turso_pg_parser maps them by its own lists (`map_pg_type`, `pg_type_name_to_ast_type`, and `BASE_TYPES`, `PSEUDO_TYPES` and `POLYMORPHIC_TYPES` in create_function.rs) and passes a name it does not know on, so `1::nosuchtype` is not refused. `pg_type_oid` of catalog.rs is not a lookup of a written name: it reads the type of a stored column, and knows names of SQLite such as `tinyint`. When casts, column types and function signatures resolve their type names here, those lists go away.

/// A type that a name written in SQL stands for.
#[derive(Debug)]
pub(crate) struct NamedType {
    /// The name of the type as PostgreSQL writes it in an error, with its
    /// schema when the name was written with one.
    pub(crate) written_name: String,
    /// The name without its schema.
    pub(crate) name: String,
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
    /// A type made by CREATE TYPE or CREATE DOMAIN.
    Custom,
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
        let is_in_pg_catalog = written
            .schema
            .as_deref()
            .is_none_or(|schema| schema == "pg_catalog");
        if is_in_pg_catalog && only_postgres_has_type(&written.name) {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("type \"{written_name}\" is not supported"),
                None,
            ));
        }
        if let Some(schema) = written.schema.as_deref() {
            if schema != "pg_catalog" && conn.qualifier(schema).is_none() {
                return Err(sqlstate_error(
                    SQLSTATE_INVALID_SCHEMA_NAME,
                    format!("schema \"{schema}\" does not exist"),
                    None,
                ));
            }
        }
        return Err(sqlstate_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{written_name}\" does not exist"),
            None,
        ));
    };
    let takes_modifiers = match kind {
        NamedTypeKind::BuiltIn { oid, .. } => type_modifier_input(oid).is_some(),
        NamedTypeKind::Custom | NamedTypeKind::RowOfRelation => false,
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
        name: written.name,
        modifiers: written.modifiers,
        array_dimensions,
        kind,
    })
}

/// `typmodin` of the pg_type row `oid` in PostgreSQL 18: the name of the
/// function that reads the modifiers written after the name of the type, such
/// as the 10 of `varchar(10)`. None for a type that takes no modifier.
pub(crate) fn type_modifier_input(oid: i64) -> Option<&'static str> {
    let row = turso_pg_catalog::PgType::by_oid(u32::try_from(oid).ok()?)?;
    turso_pg_catalog::PgProc::by_oid(row.typmodin).map(|function| function.proname)
}

/// Whether an array of the type with the pg_type oid `oid` can hold its
/// elements: they compare by their stored form, so a type with an order of
/// its own, such as numeric or bpchar, has no array.
pub(crate) fn has_array_form(oid: i64) -> bool {
    built_in_type(oid).is_some_and(|ty| {
        matches!(&ty.support, Support::Registered(registered)
            if !matches!(registered.order(), Order::Own(_)))
    })
}

/// Whether the type written `name` takes no modifier: its `typmodin` in
/// `pg_type` is 0, so a modifier after its name is a syntax error. An array
/// such as `text[]` is the row `_text`. False for a name that `pg_type` does
/// not have.
pub(crate) fn takes_no_type_modifier(name: &str) -> bool {
    let element = name.trim_end_matches("[]");
    let typname = if element.len() == name.len() {
        element.to_string()
    } else {
        format!("_{element}")
    };
    turso_pg_catalog::PG_TYPE
        .iter()
        .find(|row| row.typname == typname)
        .is_some_and(|row| type_modifier_input(i64::from(row.oid)).is_none())
}

/// Whether `typname` is a type of `pg_catalog` in PostgreSQL that tursopg
/// has no pg_type row for, or the array of one.
fn only_postgres_has_type(typname: &str) -> bool {
    let element = typname.strip_prefix('_').unwrap_or(typname);
    TYPES_ONLY_POSTGRES_HAS.contains(&typname) || TYPES_ONLY_POSTGRES_HAS.contains(&element)
}

/// FIXME(pg-catalog): These are the types of `pg_catalog` in PostgreSQL 18 that have no row in `BUILT_IN_TYPES`, so that a name of one is refused as not supported and not as a type that does not exist. A name leaves this list when its type gets a row.
const TYPES_ONLY_POSTGRES_HAS: [&str; 73] = [
    "timetz",
    "point",
    "lseg",
    "path",
    "box",
    "polygon",
    "line",
    "circle",
    "regproc",
    "money",
    "regprocedure",
    "regoper",
    "regoperator",
    "regconfig",
    "regdictionary",
    "regnamespace",
    "regrole",
    "regcollation",
    "tid",
    "xid",
    "cid",
    "xml",
    "macaddr8",
    "aclitem",
    "refcursor",
    "txid_snapshot",
    "pg_lsn",
    "tsvector",
    "tsquery",
    "gtsvector",
    "jsonpath",
    "pg_snapshot",
    "xid8",
    "bit",
    "varbit",
    "pg_node_tree",
    "pg_ndistinct",
    "pg_dependencies",
    "pg_brin_bloom_summary",
    "pg_brin_minmax_multi_summary",
    "pg_mcv_list",
    "int4multirange",
    "nummultirange",
    "tsmultirange",
    "tstzmultirange",
    "datemultirange",
    "int8multirange",
    "pg_ddl_command",
    "table_am_handler",
    "index_am_handler",
    "record",
    "cstring",
    "any",
    "trigger",
    "language_handler",
    "internal",
    "_record",
    "anynonarray",
    "fdw_handler",
    "tsm_handler",
    "anyenum",
    "anyrange",
    "event_trigger",
    "anymultirange",
    "anycompatiblemultirange",
    "anycompatiblerange",
    "unknown",
    "int4range",
    "numrange",
    "tsrange",
    "tstzrange",
    "daterange",
    "int8range",
];

fn lookup_type(conn: &Arc<Connection>, written: &WrittenTypeName) -> Option<(NamedTypeKind, u32)> {
    let schema = written.schema.as_deref();
    if schema.is_none_or(|schema| schema == "pg_catalog") {
        if let Some((oid, typname, dimensions_of_name)) = built_in_type_named(&written.name) {
            return Some((
                NamedTypeKind::BuiltIn { oid, typname },
                written.array_dimensions + dimensions_of_name,
            ));
        }
    }
    if schema == Some("pg_catalog") {
        return None;
    }
    let kind = match type_in_schemas(conn, schema, &written.name)? {
        TypeInSchema::Registered { is_builtin: false } => NamedTypeKind::Custom,
        TypeInSchema::Registered { is_builtin: true } => return None,
        TypeInSchema::RowOfRelation => NamedTypeKind::RowOfRelation,
    };
    Some((kind, written.array_dimensions))
}

/// The oid and the typname of the built-in type whose pg_type row has the
/// name `typname`, and 1 when the name is that of the row of its array, such
/// as `_int4`: the oid and the typname are then those of the element type.
pub(crate) fn built_in_type_named(typname: &str) -> Option<(i64, &'static str, u32)> {
    let named = |name: &str| BUILT_IN_TYPES.iter().find(|ty| ty.name == name);
    if let Some(ty) = named(typname) {
        return Some((ty.oid, ty.name, 0));
    }
    let element = named(typname.strip_prefix('_')?)?;
    Some((element.oid, element.name, 1))
}

/// Whether `name` is a type that the schemas of `schema` have: the row type
/// of a table, view or sequence, or a type of the type registry.
pub(crate) fn type_exists(conn: &Arc<Connection>, schema: Option<&str>, name: &str) -> bool {
    type_in_schemas(conn, schema, name).is_some()
}

enum TypeInSchema {
    /// A type of the type registry: one that core or the frontend registers
    /// (`is_builtin`), or one made by CREATE TYPE or CREATE DOMAIN.
    Registered { is_builtin: bool },
    /// The row type of a table, a view or a sequence.
    RowOfRelation,
}

/// The type that `name` is in the first schema that has it, of the schema
/// `schema` or of the search path when there is none.
fn type_in_schemas(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
) -> Option<TypeInSchema> {
    relation_lookup_namespaces(conn, schema)
        .iter()
        .find_map(|namespace| {
            conn.with_schema(namespace.database_id(), |s| {
                if let Some(type_def) = s.get_type_def_unchecked(name) {
                    return Some(TypeInSchema::Registered {
                        is_builtin: type_def.is_builtin,
                    });
                }
                s.relation_kind(namespace.target.id, name)
                    .filter(|kind| *kind != RelationKind::Index)
                    .map(|_| TypeInSchema::RowOfRelation)
            })
        })
}
