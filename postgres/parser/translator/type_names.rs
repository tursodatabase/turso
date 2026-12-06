//! How the translator reads the name of a type.

use super::{check_array_dimensions, PostgreSQLTranslator};
use crate::names::{is_default_schema, object_name};
use crate::ParseError;
use turso_ast as ast;

/// A type name that the statement wrote, read once.
pub(super) struct WrittenType {
    base: String,
    dimensions: u32,
}

impl WrittenType {
    pub(super) fn base(&self) -> &str {
        &self.base
    }

    pub(super) fn dimensions(&self) -> u32 {
        self.dimensions
    }

    /// The name with a `[]` for each dimension.
    pub(super) fn sql_name(&self) -> String {
        format!("{}{}", self.base, "[]".repeat(self.dimensions as usize))
    }
}

impl PostgreSQLTranslator {
    pub(super) fn read_type_name(
        &self,
        type_name: &pg_query::protobuf::TypeName,
    ) -> Result<WrittenType, ParseError> {
        let dimensions = type_name.array_bounds.len();
        let base = object_name(&type_name.names, is_default_schema, "type")?;
        check_type_is_supported(&base, dimensions)?;
        Ok(WrittenType {
            base,
            dimensions: dimensions as u32,
        })
    }

    pub(super) fn column_type_name(
        &self,
        col_def: &pg_query::protobuf::ColumnDef,
    ) -> Result<String, ParseError> {
        let type_name = col_def
            .type_name
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("column missing type"))?;
        Ok(self.read_type_name(type_name)?.sql_name())
    }
}

/// Whether a CAST to `written` may write a type modifier.
pub(super) fn takes_modifier_in_cast(written: &WrittenType) -> bool {
    written.dimensions == 0
        && ["varchar", "bpchar", "numeric"]
            .iter()
            .any(|takes| written.base.eq_ignore_ascii_case(takes))
}

/// FIXME(pg-catalog): This lowers PostgreSQL types to SQLite types in the parser (oid and the serial types to INTEGER; money to REAL; inet to TEXT; the element type of most arrays), so the PostgreSQL type is gone before the cast is checked. float4, float8, text and uuid keep their PostgreSQL name, which the cast table of the frontend reads, and the integer types keep the name they are registered with. Once every type is registered, each cast keeps the name of its type and this map goes away.
/// The Turso type that a CAST to `written` names.
/// A type that the frontend registers, such as boolean, keeps its name, and
/// so do other names, so that enums and domains resolve to their custom type.
pub(super) fn cast_target_type(written: &WrittenType) -> Result<ast::Type, ParseError> {
    let pg_type = &written.base;
    let is_array = written.dimensions > 0;

    let name = match (pg_type.to_uppercase().as_str(), is_array) {
        // The dialect applies the casts to these types, and tells them apart
        // by their PostgreSQL names. An array keeps the SQLite name of its
        // element type, which is the name core's arrays know.
        ("REAL" | "FLOAT4", false) => "float4",
        ("DOUBLE PRECISION" | "FLOAT8", false) => "float8",
        ("TEXT", false) => "text",
        ("UUID", _) => "uuid",
        ("MACADDR", false) => "macaddr",
        ("MACADDR8", false) => "macaddr8",
        ("INET", false) => "inet",
        ("CIDR", false) => "cidr",
        ("OID", false) => "oid",
        ("NAME", _) => "name",
        ("REGCLASS", false) => "regclass",
        ("REGTYPE", false) => "regtype",
        ("SERIAL" | "SMALLSERIAL" | "OID" | "REGCLASS" | "REGTYPE", _) => "INTEGER",
        ("BIGSERIAL", _) => "BIGINT",
        ("NUMERIC" | "DECIMAL", _) => "numeric",
        ("REAL" | "FLOAT4" | "DOUBLE PRECISION" | "FLOAT8" | "MONEY", _) => "REAL",
        // The frontend registers these types, so the cast names the type
        // and converts the value as a column of the type does.
        ("SMALLINT" | "INT2", _) => "smallint",
        ("INTEGER" | "INT" | "INT4", _) => "int4",
        ("BIGINT" | "INT8", _) => "bigint",
        ("BOOLEAN" | "BOOL", _) => "boolean",
        ("DATE", _) => "date",
        ("TIME", _) => "time",
        ("TIMESTAMP", _) => "timestamp",
        ("TIMESTAMPTZ", _) => "timestamptz",
        // A json or jsonb value is checked and stored as a column of the type
        // does, and the cast gives the value that type, which to_json() and
        // the operators read. A cast to an array of json or jsonb converts
        // each element so, and the operators see an array of that type.
        ("JSON", _) => "json",
        ("JSONB", _) => "jsonb",
        // For CAST expressions, map all text-like PG types to TEXT.
        ("VARCHAR", _) => "varchar",
        ("BPCHAR", _) => "bpchar",
        ("CHAR", false) => "char",
        ("TEXT" | "XML" | "BIT" | "VARBIT" | "TSVECTOR" | "TSQUERY", _) => "TEXT",
        ("BYTEA", false) => "bytea",
        ("BYTEA" | "BLOB", _) => "BLOB",
        _ => pg_type,
    };

    check_array_dimensions(written.dimensions)?;
    Ok(ast::Type {
        name: name.to_string(),
        size: None,
        array_dimensions: written.dimensions,
    })
}

/// Refuses the date and time types that tursopg does not support, and arrays
/// of every date and time type and of numeric, whose elements core cannot
/// order. `_name` is PostgreSQL's name for the array of
/// `name`. The names are compared without regard to case, so a quoted `"DATE"`
/// is refused too, although PostgreSQL would not find a type of that name.
pub(super) fn check_type_is_supported(
    name: &str,
    array_dimensions: usize,
) -> Result<(), ParseError> {
    const DATETIME_TYPES: &[&str] = &[
        "date",
        "time",
        "timetz",
        "timestamp",
        "timestamptz",
        "interval",
    ];
    // The date and time types tursopg supports, as scalars only.
    const SUPPORTED_DATETIME_TYPES: &[&str] =
        &["date", "time", "timestamp", "timestamptz", "interval"];
    let (element, is_array) = match name.strip_prefix('_') {
        Some(element) => (element, true),
        None => (name, array_dimensions > 0),
    };
    let element = element.to_ascii_lowercase();
    let is_supported = match element.as_str() {
        "numeric" | "decimal" => !is_array,
        _ => {
            !DATETIME_TYPES.contains(&element.as_str())
                || (!is_array && SUPPORTED_DATETIME_TYPES.contains(&element.as_str()))
        }
    };
    if is_supported {
        return Ok(());
    }
    Err(ParseError::not_supported(format!(
        "type \"{name}{}\"",
        "[]".repeat(array_dimensions)
    )))
}
