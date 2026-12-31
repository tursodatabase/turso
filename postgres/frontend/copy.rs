//! COPY text encoding and parsing.
//!
//! Implements PostgreSQL's default COPY text format:
//! - One row per line (`\n`)
//! - Columns separated by tab (`\t`) by default
//! - `\N` = NULL
//! - Backslash escapes: `\\` = `\`, `\t` = tab, `\n` = newline, `\r` = CR,
//!   `\NNN` = octal byte, `\xNN` = hex byte
//! - Empty field = empty string (not NULL)
//! - Lines starting with `\.` = end of data

use crate::error::{not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::session::{relation_lookup_namespaces, resolve_relation};
use crate::values::{value_text, TextType};
use std::sync::Arc;
use turso_core::alloc::TursoSliceExt;
use turso_core::schema::{RelationKind, RelationKinds, RelationObject};
use turso_core::{Connection, LimboError, Result, Row};
use turso_pg_parser::errcodes::{
    ERRCODE_BAD_COPY_FILE_FORMAT, ERRCODE_CHARACTER_NOT_IN_REPERTOIRE, ERRCODE_DUPLICATE_COLUMN,
    ERRCODE_INVALID_COLUMN_REFERENCE, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_TABLE,
    ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::{copy::CopyToStdout, quote_identifier};

pub struct CopyTextEncoder {
    columns: Vec<TextType>,
    connection: Arc<Connection>,
}

impl CopyTextEncoder {
    pub fn new(stmt: &crate::Statement) -> Self {
        let columns = (0..stmt.num_columns())
            .map(|index| TextType::of_column(stmt, index))
            .collect();
        Self {
            columns,
            connection: stmt.connection().clone(),
        }
    }

    /// Appends one COPY text record with its newline. Fails when a column's output function fails.
    pub fn encode_row(&self, row: &Row, output: &mut Vec<u8>) -> Result<()> {
        assert_eq!(row.len(), self.columns.len());
        for (index, (value, text_type)) in row.get_values().zip(&self.columns).enumerate() {
            if index > 0 {
                output.push(b'\t');
            }
            match value_text(value, text_type, &self.connection)? {
                None => output.extend_from_slice(b"\\N"),
                Some(text) => escape_copy_text(text.as_bytes(), output),
            }
        }
        output.push(b'\n');
        Ok(())
    }
}

fn escape_copy_text(bytes: &[u8], output: &mut Vec<u8>) {
    for byte in bytes {
        match byte {
            b'\\' => output.extend_from_slice(b"\\\\"),
            b'\t' => output.extend_from_slice(b"\\t"),
            b'\n' => output.extend_from_slice(b"\\n"),
            b'\r' => output.extend_from_slice(b"\\r"),
            8 => output.extend_from_slice(b"\\b"),
            12 => output.extend_from_slice(b"\\f"),
            11 => output.extend_from_slice(b"\\v"),
            byte => output.push(*byte),
        }
    }
}

pub(crate) fn prepare_copy_to_stdout(
    conn: &std::sync::Arc<turso_core::Connection>,
    spec: &CopyToStdout,
) -> Result<turso_core::Statement> {
    let target = CopyTarget::find(
        conn,
        CopyDirection::To,
        spec.schema.as_deref(),
        &spec.table,
        &spec.columns,
    )?;
    let columns = target
        .columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    // A query in PostgreSQL syntax, so that COPY TO gets PostgreSQL's names, types and errors.
    conn.prepare(format!("SELECT {columns} FROM {}", target.relation))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyDirection {
    From,
    To,
}

/// The table and columns of a COPY, found as PostgreSQL finds them, with its errors.
pub(crate) struct CopyTarget {
    /// Schema-qualified when it has a schema.
    pub(crate) relation: String,
    pub(crate) columns: Vec<String>,
    /// The view that COPY FROM names. PostgreSQL refuses it only after it opens the file, so the
    /// caller raises [view_copy_from_error] then.
    pub(crate) view: Option<String>,
}

impl CopyTarget {
    pub(crate) fn find(
        conn: &Arc<Connection>,
        direction: CopyDirection,
        schema: Option<&str>,
        table_name: &str,
        columns: &[String],
    ) -> Result<Self> {
        if let Some(schema) = schema {
            if conn.qualifier(schema).is_none() {
                return Err(crate::session::undefined_schema(schema));
            }
            // As in PostgreSQL, a role without USAGE on the schema learns that before the
            // kind of the relation.
            crate::namespace::acl::check_schema_usage(conn, schema)?;
        } else if crate::session::finds_catalog_relation(conn, table_name) {
            // FIXME(pg-copy): PostgreSQL copies a catalog table too. We copy only stored tables.
            return Err(not_supported("COPY of a catalog table"));
        }
        // As in PostgreSQL, the name means the first relation of any kind, so COPY does not
        // take a table of a later schema when a sequence or an index has the name.
        let namespaces = relation_lookup_namespaces(conn, schema);
        let Some((namespace, relation)) = resolve_relation(
            conn,
            &namespaces,
            table_name,
            RelationKinds::TABLES_AND_VIEWS,
        )?
        else {
            let name = match schema {
                Some(schema) => format!("{schema}.{table_name}"),
                None => table_name.to_string(),
            };
            return Err(sqlstate_error(
                ERRCODE_UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
                None,
            ));
        };
        let (is_view, relation_columns) = match (relation.kind, relation.object) {
            // As in PostgreSQL, COPY TO refuses a view before it checks the columns, COPY
            // FROM after.
            (RelationKind::View, _) if direction == CopyDirection::To => {
                return Err(sqlstate_error_with_hint(
                    ERRCODE_WRONG_OBJECT_TYPE,
                    format!("cannot copy from view \"{table_name}\""),
                    "Try the COPY (SELECT ...) TO variant.",
                ));
            }
            (RelationKind::View, RelationObject::View(view)) => (true, view.columns.clone()),
            // FIXME(pg-copy): PostgreSQL copies a materialized view to a file and refuses
            // COPY FROM after the column checks. We do not have a materialized view's
            // columns here.
            (RelationKind::MaterializedView, _) => {
                return Err(not_supported("COPY of a materialized view"));
            }
            (RelationKind::Table, RelationObject::Table(table)) => match table.btree() {
                Some(table) => (false, table.columns().try_to_vec()?),
                // FIXME(pg-copy): PostgreSQL copies a catalog table too. We copy only
                // stored tables.
                None => return Err(not_supported("COPY of a catalog table")),
            },
            (kind, _) => unreachable!("COPY does not accept {}", kind.with_article()),
        };
        let columns = if columns.is_empty() {
            relation_columns
                .iter()
                .filter(|column| !column.hidden() && !column.is_generated())
                .map(|column| column.name.to_string())
                .collect()
        } else {
            let mut listed: Vec<String> = Vec::with_capacity(columns.len());
            for name in columns {
                let Some(column) = relation_columns
                    .iter()
                    .find(|column| !column.hidden() && column.name == *name)
                else {
                    return Err(sqlstate_error(
                        ERRCODE_UNDEFINED_COLUMN,
                        format!("column \"{name}\" of relation \"{table_name}\" does not exist"),
                        None,
                    ));
                };
                if column.is_generated() {
                    return Err(sqlstate_error(
                        ERRCODE_INVALID_COLUMN_REFERENCE,
                        format!("column \"{name}\" is a generated column"),
                        Some("Generated columns cannot be used in COPY.".to_string()),
                    ));
                }
                if listed.contains(name) {
                    return Err(sqlstate_error(
                        ERRCODE_DUPLICATE_COLUMN,
                        format!("column \"{name}\" specified more than once"),
                        None,
                    ));
                }
                listed.push(name.clone());
            }
            listed
        };
        // An unqualified name finds a temporary table first, as the lookup above did.
        let relation = if namespace.database_id() == turso_core::TEMP_DB_ID {
            quote_identifier(table_name)
        } else {
            format!(
                "{}.{}",
                quote_identifier(&namespace.name),
                quote_identifier(table_name)
            )
        };
        Ok(Self {
            relation,
            columns,
            view: is_view.then(|| table_name.to_string()),
        })
    }
}

/// PostgreSQL's error for COPY FROM into a view.
pub(crate) fn view_copy_from_error(view: &str) -> LimboError {
    sqlstate_error_with_hint(
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("cannot copy to view \"{view}\""),
        "To enable copying to a view, provide an INSTEAD OF INSERT trigger.",
    )
}

/// A parsed row from COPY text format: each element is None for NULL, Some for a value.
type CopyRow = Vec<Option<String>>;

/// Parse COPY text format data into rows of column values.
pub(crate) fn parse_copy_text_format(
    data: &str,
    delimiter: char,
    null_string: &str,
    columns: &[String],
    header: bool,
) -> Result<Vec<CopyRow>> {
    let mut rows = Vec::new();

    for (line_num, line) in data.lines().enumerate() {
        // End-of-data marker (used in STDIN mode, but handle it for files too)
        if line == "\\." {
            break;
        }

        if header && line_num == 0 {
            continue;
        }

        // Skip empty lines at the end of file
        if line.is_empty() {
            continue;
        }

        let fields: Vec<&str> = line.split(delimiter).collect();
        // FIXME(pg-copy): PostgreSQL adds the CONTEXT "COPY t, line N: ...". We have no CONTEXT
        // field.
        if let Some(column) = columns.get(fields.len()) {
            return Err(sqlstate_error(
                ERRCODE_BAD_COPY_FILE_FORMAT,
                format!("missing data for column \"{column}\""),
                None,
            ));
        }
        if fields.len() > columns.len() {
            return Err(sqlstate_error(
                ERRCODE_BAD_COPY_FILE_FORMAT,
                "extra data after last expected column",
                None,
            ));
        }

        let row = fields
            .iter()
            .map(|field| {
                if *field == null_string {
                    Ok(None)
                } else {
                    unescape_copy_field(field).map(Some)
                }
            })
            .collect::<Result<CopyRow>>()?;

        rows.push(row);
    }

    Ok(rows)
}

/// Unescape backslash sequences in a COPY text field.
fn unescape_copy_field(field: &str) -> Result<String> {
    let mut result = Vec::with_capacity(field.len());
    let mut bytes = field.bytes().peekable();

    while let Some(b) = bytes.next() {
        if b != b'\\' {
            result.push(b);
            continue;
        }
        match bytes.next() {
            Some(b'\\') => result.push(b'\\'),
            Some(b't') => result.push(b'\t'),
            Some(b'n') => result.push(b'\n'),
            Some(b'r') => result.push(b'\r'),
            Some(b'b') => result.push(0x08),
            Some(b'f') => result.push(0x0C),
            Some(b'v') => result.push(0x0B),
            Some(first @ b'0'..=b'7') => {
                let mut value = first - b'0';
                for _ in 0..2 {
                    match bytes.next_if(|b| matches!(b, b'0'..=b'7')) {
                        Some(digit) => value = (value << 3).wrapping_add(digit - b'0'),
                        None => break,
                    }
                }
                result.push(value);
            }
            Some(b'x') if bytes.peek().is_some_and(u8::is_ascii_hexdigit) => {
                let mut value = 0;
                for _ in 0..2 {
                    match bytes.next_if(u8::is_ascii_hexdigit) {
                        Some(digit) => {
                            value = (value << 4) | (digit as char).to_digit(16).unwrap() as u8
                        }
                        None => break,
                    }
                }
                result.push(value);
            }
            Some(other) => result.push(other),
            None => result.push(b'\\'),
        }
    }

    let utf8_error = match std::str::from_utf8(&result) {
        Ok(_) => None,
        Err(e) => Some(e.valid_up_to()),
    };
    let nul = result.iter().position(|&b| b == 0);
    match utf8_error.into_iter().chain(nul).min() {
        None => Ok(String::from_utf8(result).expect("checked above")),
        Some(start) => Err(invalid_byte_sequence(&result[start..])),
    }
}

/// Builds PostgreSQL's error for a bad byte sequence. Like PostgreSQL, it names
/// every byte of the character the lead byte starts, not only the first one.
fn invalid_byte_sequence(bytes: &[u8]) -> LimboError {
    let char_len = match bytes[0] {
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf7 => 4,
        _ => 1,
    };
    let shown = bytes[..char_len.min(bytes.len())]
        .iter()
        .map(|b| format!("0x{b:02x}"))
        .collect::<Vec<_>>()
        .join(" ");
    sqlstate_error(
        ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
        format!("invalid byte sequence for encoding \"UTF8\": {shown}"),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::PgError;

    fn columns(count: usize) -> Vec<String> {
        ["a", "b", "c"][..count]
            .iter()
            .map(|name| name.to_string())
            .collect()
    }

    #[test]
    fn test_basic_tsv() {
        let data = "1\thello\n2\tworld\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], vec![Some("1".into()), Some("hello".into())]);
        assert_eq!(rows[1], vec![Some("2".into()), Some("world".into())]);
    }

    #[test]
    fn test_null_values() {
        let data = "1\t\\N\n\\N\thello\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows[0], vec![Some("1".into()), None]);
        assert_eq!(rows[1], vec![None, Some("hello".into())]);
    }

    #[test]
    fn test_empty_string() {
        let data = "1\t\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows[0], vec![Some("1".into()), Some(String::new())]);
    }

    #[test]
    fn test_backslash_escapes() {
        let data = "hello\\\\world\tline1\\nline2\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(
            rows[0],
            vec![Some("hello\\world".into()), Some("line1\nline2".into())]
        );
    }

    #[test]
    fn test_octal_and_hex_escapes() {
        let data = "a\\x41b\t\\101z\n\\xg\t\\x4\n\\1234\t\\303\\xA9\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows[0], vec![Some("aAb".into()), Some("Az".into())]);
        assert_eq!(rows[1], vec![Some("xg".into()), Some("\x04".into())]);
        assert_eq!(rows[2], vec![Some("S4".into()), Some("\u{e9}".into())]);
    }

    #[test]
    fn test_escapes_that_produce_invalid_utf8() {
        for (data, bad_bytes) in [
            ("\\377\n", "0xff"),
            ("\\xff\n", "0xff"),
            ("a\\0b\n", "0x00"),
            ("a\\377\\0\n", "0xff"),
            ("a\\0\\377\n", "0x00"),
            ("\\303(\n", "0xc3 0x28"),
            ("\\342\\202\n", "0xe2 0x82"),
            ("\\300\\200x\n", "0xc0 0x80"),
            ("\\360\\237\\230\n", "0xf0 0x9f 0x98"),
        ] {
            let result = parse_copy_text_format(data, '\t', "\\N", &columns(1), false);
            let expected = format!("invalid byte sequence for encoding \"UTF8\": {bad_bytes}");
            assert!(
                matches!(&result, Err(error) if PgError::expect(error).message == expected),
                "{data:?} gave {result:?}"
            );
        }
    }

    #[test]
    fn test_end_of_data_marker() {
        let data = "1\thello\n\\.\n2\tworld\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], vec![Some("1".into()), Some("hello".into())]);
    }

    #[test]
    fn test_wrong_column_count() {
        let data = "1\t2\t3\n";
        let result = parse_copy_text_format(data, '\t', "\\N", &columns(2), false);
        assert!(
            matches!(&result, Err(error) if PgError::expect(error).message == "extra data after last expected column"),
            "{result:?}"
        );
        let result = parse_copy_text_format("1\n", '\t', "\\N", &columns(2), false);
        assert!(
            matches!(&result, Err(error) if PgError::expect(error).message == "missing data for column \"b\""),
            "{result:?}"
        );
    }

    #[test]
    fn test_custom_delimiter() {
        let data = "1,hello\n2,world\n";
        let rows = parse_copy_text_format(data, ',', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows[0], vec![Some("1".into()), Some("hello".into())]);
    }

    #[test]
    fn test_custom_null_string() {
        let data = "1\tNULL\n";
        let rows = parse_copy_text_format(data, '\t', "NULL", &columns(2), false).unwrap();
        assert_eq!(rows[0], vec![Some("1".into()), None]);
    }

    #[test]
    fn test_header_skip() {
        let data = "id\tname\n1\thello\n";
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), false).unwrap();
        assert_eq!(rows.len(), 2);
        let rows = parse_copy_text_format(data, '\t', "\\N", &columns(2), true).unwrap();
        assert_eq!(rows, vec![vec![Some("1".into()), Some("hello".into())]]);
    }

    #[test]
    fn test_header_is_skipped_without_decoding() {
        for data in ["h\\377\nok\n", "h\\0\nok\n", "a\tb\tc\nok\n", "\nok\n"] {
            let rows = parse_copy_text_format(data, '\t', "\\N", &columns(1), true).unwrap();
            assert_eq!(rows, vec![vec![Some("ok".into())]], "{data:?}");
        }
    }

    #[test]
    fn test_end_of_data_marker_on_header_line() {
        let rows = parse_copy_text_format("\\.\nok\n", '\t', "\\N", &columns(1), true).unwrap();
        assert!(rows.is_empty());
    }
}
