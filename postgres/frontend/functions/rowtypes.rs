//! Ports of `src/backend/utils/adt/rowtypes.c`, and the stored form of a
//! composite value with the functions of `heaptuple.c` that make and read
//! one.
//!
//! # The stored form of a composite value
//!
//! A composite value is a blob. The integers in it are little-endian.
//!
//! ```text
//! bytes 0..4    the pg_type oid of the type of the row
//!               (HeapTupleHeaderGetTypeId)
//! bytes 4..8    the type modifier (HeapTupleHeaderGetTypMod)
//! bytes 8..12   the count of the fields
//! then          each field: one byte that says what it is, then its
//!               bytes:
//!                 0   NULL, no bytes
//!                 1   an integer of 8 bytes
//!                 2   a float of 8 bytes
//!                 3   a text: its length in 4 bytes, then its bytes
//!                 4   a blob: its length in 4 bytes, then its bytes
//! ```
//!
//! A field is the value of its type in the stored form of that type. The
//! blob does not hold the names and the types of the fields: they are the
//! attributes of the type of the row ([lookup_rowtype_tupdesc]), as in
//! PostgreSQL. It is PostgreSQL's composite datum without the layout of a
//! heap tuple, which no port reads.
//!
//! # Not here
//!
//! - `record_recv`, `record_send`, and the hash and ordering functions of
//!   `record`: no statement makes a value that needs them.

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{
    elements_equal, equality_function_with_collation, scanner_isspace, ArrayElement,
};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_DATATYPE_MISMATCH, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::lsyscache::{
    format_type_be, get_type_io_data, lookup_rowtype_tupdesc, FmgrInfo, IOFuncSelector, RECORDOID,
};
use crate::functions::session::Attribute;
use crate::functions::stack_depth::check_stack_depth;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![record_in, record_out, record_eq, record_ne];

/// The bytes before the fields.
const HEADER: usize = 12;

/// `heap_form_tuple` with `HeapTupleHeaderSetTypeId` and
/// `HeapTupleHeaderSetTypMod`: the composite value of the type `type_id`
/// with the type modifier `typmod` whose fields are `values`.
pub(crate) fn heap_form_tuple<'a>(
    type_id: Oid,
    typmod: i32,
    values: impl ExactSizeIterator<Item = &'a Value>,
) -> Value {
    let count = u32::try_from(values.len()).expect("a row has few fields");
    let mut bytes = Vec::with_capacity(HEADER);
    bytes.extend_from_slice(&type_id.to_le_bytes());
    bytes.extend_from_slice(&typmod.to_le_bytes());
    bytes.extend_from_slice(&count.to_le_bytes());
    for value in values {
        let mut put = |tag: u8, field: &[u8], with_length: bool| {
            bytes.push(tag);
            if with_length {
                let length = u32::try_from(field.len()).expect("a field is shorter than 4 GB");
                bytes.extend_from_slice(&length.to_le_bytes());
            }
            bytes.extend_from_slice(field);
        };
        match ArrayElement::of(value) {
            ArrayElement::Null => put(0, &[], false),
            ArrayElement::Integer(integer) => put(1, &integer.to_le_bytes(), false),
            ArrayElement::Float(float) => put(2, &float.to_le_bytes(), false),
            ArrayElement::Text(text) => put(3, text.as_bytes(), true),
            ArrayElement::Blob(blob) => put(4, blob, true),
        }
    }
    datum::blob(bytes)
}

/// A composite value, read in place (`HeapTupleHeader`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct HeapTupleHeader<'a>(&'a [u8]);

impl<'a> HeapTupleHeader<'a> {
    /// `DatumGetHeapTupleHeader`.
    pub(crate) fn from_bytes(bytes: &'a [u8]) -> Self {
        assert!(bytes.len() >= HEADER, "a composite datum has a header");
        Self(bytes)
    }

    /// `HeapTupleHeaderGetTypeId`.
    pub(crate) fn type_id(self) -> Oid {
        Oid::from_le_bytes(self.four(0))
    }

    /// `HeapTupleHeaderGetTypMod`.
    pub(crate) fn typmod(self) -> i32 {
        i32::from_le_bytes(self.four(4))
    }

    fn four(self, at: usize) -> [u8; 4] {
        self.0[at..at + 4]
            .try_into()
            .expect("a slice of four bytes")
    }

    /// `heap_deform_tuple`: each field, in the order of the attributes. A
    /// caller reads an attribute that the value does not have as NULL, as
    /// `heap_getattr` does for an attribute number above the count.
    pub(crate) fn fields(self) -> Vec<ArrayElement<'a>> {
        let count = u32::from_le_bytes(self.four(8)) as usize;
        let mut rest = &self.0[HEADER..];
        let mut take = |length: usize| {
            let (field, after) = rest.split_at(length);
            rest = after;
            field
        };
        let mut fields = Vec::with_capacity(count);
        for _ in 0..count {
            let eight = |bytes: &[u8]| -> [u8; 8] { bytes.try_into().expect("eight bytes") };
            let field = match take(1)[0] {
                0 => ArrayElement::Null,
                1 => ArrayElement::Integer(i64::from_le_bytes(eight(take(8)))),
                2 => ArrayElement::Float(f64::from_le_bytes(eight(take(8)))),
                tag @ (3 | 4) => {
                    let length = u32::from_le_bytes(take(4).try_into().expect("four bytes"));
                    let bytes = take(length as usize);
                    if tag == 3 {
                        ArrayElement::Text(
                            std::str::from_utf8(bytes).expect("a text field is UTF-8"),
                        )
                    } else {
                        ArrayElement::Blob(bytes)
                    }
                }
                tag => panic!("{tag} is not the tag of a field of a composite datum"),
            };
            fields.push(field);
        }
        fields
    }
}

/// `PG_GETARG_HEAPTUPLEHEADER`: the argument `n` of `call`, a composite
/// value.
pub(super) fn getarg_heaptupleheader<'a>(call: &Call<'a>, n: usize) -> HeapTupleHeader<'a> {
    HeapTupleHeader::from_bytes(datum::get_bytea(call.datum(n)))
}

/// `record_in`: a composite value from its text. The arguments are the text, the type of the row
/// and its type modifier.
fn record_in(call: &Call<'_>) -> Result<Value> {
    let string = call.cstring(0);
    let tup_type = call.oid(1);
    let tup_typmod = call.int32(2);

    if tup_type == RECORDOID && tup_typmod < 0 {
        return Err(
            Report::unsupported("input of anonymous composite types is not implemented").into(),
        );
    }
    let tupdesc = lookup_rowtype_tupdesc(call.session(), tup_type, tup_typmod)?;

    let malformed = |detail: &str| -> LimboError {
        Report::new(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("malformed record literal: \"{string}\""),
        )
        .detail(detail)
        .into()
    };
    let bytes = string.as_bytes();
    let at = |position: usize| bytes.get(position).copied().unwrap_or(0);

    let mut ptr = 0;
    // Allow leading whitespace.
    while at(ptr) != 0 && scanner_isspace(at(ptr)) {
        ptr += 1;
    }
    if at(ptr) != b'(' {
        return Err(malformed("Missing left parenthesis."));
    }
    ptr += 1;

    let mut values = Vec::with_capacity(tupdesc.len());
    let mut need_comma = false;
    for att in tupdesc.iter() {
        // Ignore dropped columns in datatype, but fill with nulls.
        if att.attisdropped {
            values.push(Value::Null);
            continue;
        }

        if need_comma {
            // Skip comma that separates prior field from this one.
            if at(ptr) == b',' {
                ptr += 1;
            } else {
                // `ptr` must be ')'.
                return Err(malformed("Too few columns."));
            }
        }

        // Check for null: completely empty input means null.
        let column_data = if at(ptr) == b',' || at(ptr) == b')' {
            None
        } else {
            // Extract string for this column.
            let mut in_quote = false;
            let mut buf = Vec::new();
            while in_quote || !(at(ptr) == b',' || at(ptr) == b')') {
                let ch = at(ptr);
                ptr += 1;
                if ch == 0 {
                    return Err(malformed("Unexpected end of input."));
                }
                if ch == b'\\' {
                    if at(ptr) == 0 {
                        return Err(malformed("Unexpected end of input."));
                    }
                    buf.push(at(ptr));
                    ptr += 1;
                } else if ch == b'"' {
                    if !in_quote {
                        in_quote = true;
                    } else if at(ptr) == b'"' {
                        // Doubled quote within quote sequence.
                        buf.push(at(ptr));
                        ptr += 1;
                    } else {
                        in_quote = false;
                    }
                } else {
                    buf.push(ch);
                }
            }
            Some(String::from_utf8(buf).expect("bytes of a text that is UTF-8, in order"))
        };

        // Convert the column value. The input function of a type that is not strict, such as
        // a domain, gets a null column too.
        let io = get_type_io_data(call.session(), att.atttypid, IOFuncSelector::Input)?;
        let inputproc = FmgrInfo::new(call, io.func, INVALID_OID);
        values.push(inputproc.call(&[
            column_data.map_or(Value::Null, datum::cstring),
            datum::oid(io.typioparam),
            datum::int32(att.atttypmod),
        ])?);

        // Prep for next column.
        need_comma = true;
    }

    if at(ptr) != b')' {
        return Err(malformed("Too many columns."));
    }
    ptr += 1;
    // Allow trailing whitespace.
    while at(ptr) != 0 && scanner_isspace(at(ptr)) {
        ptr += 1;
    }
    if at(ptr) != 0 {
        return Err(malformed("Junk after right parenthesis."));
    }

    Ok(heap_form_tuple(tup_type, tup_typmod, values.iter()))
}

/// `record_out`: the text of a composite value.
fn record_out(call: &Call<'_>) -> Result<Value> {
    let rec = getarg_heaptupleheader(call, 0);

    // Extract type info from the tuple itself.
    let tupdesc = lookup_rowtype_tupdesc(call.session(), rec.type_id(), rec.typmod())?;
    let values = rec.fields();

    let mut buf = String::from("(");
    let mut need_comma = false;
    for (i, att) in tupdesc.iter().enumerate() {
        // Ignore dropped columns in datatype.
        if att.attisdropped {
            continue;
        }
        if need_comma {
            buf.push(',');
        }
        need_comma = true;

        let attr = values.get(i).copied().unwrap_or(ArrayElement::Null);
        if attr.is_null() {
            // Emit nothing.
            continue;
        }

        // Convert the column value to text.
        let typiofunc =
            get_type_io_data(call.session(), att.atttypid, IOFuncSelector::Output)?.func;
        let output = call.oid_function_call(typiofunc, INVALID_OID, &[attr.to_value()])?;
        let value = datum::get_text(&output);

        // Detect whether we need double quotes for this value. An empty
        // string forces quotes. `isspace` of the C locale.
        let nq = value.is_empty()
            || value.bytes().any(|ch| {
                matches!(ch, b'"' | b'\\' | b'(' | b')' | b',')
                    || matches!(ch, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
            });

        // And emit the string.
        if nq {
            buf.push('"');
        }
        for ch in value.chars() {
            if ch == '"' || ch == '\\' {
                buf.push(ch);
            }
            buf.push(ch);
        }
        if nq {
            buf.push('"');
        }
    }
    buf.push(')');

    Ok(datum::cstring(buf))
}

/// `record_eq`: whether two rows have equal columns. Two NULLs are equal here.
fn record_eq(call: &Call<'_>) -> Result<Value> {
    // It recurses for a column that is a row.
    let _depth = check_stack_depth()?;
    let record1 = getarg_heaptupleheader(call, 0);
    let record2 = getarg_heaptupleheader(call, 1);
    let tupdesc1 = lookup_rowtype_tupdesc(call.session(), record1.type_id(), record1.typmod())?;
    let tupdesc2 = lookup_rowtype_tupdesc(call.session(), record2.type_id(), record2.typmod())?;
    let (values1, values2) = (record1.fields(), record2.fields());

    // The two rows can have dropped columns in different places.
    let live = |(_, att): &(usize, &Attribute)| !att.attisdropped;
    let mut columns1 = tupdesc1.iter().enumerate().filter(live);
    let mut columns2 = tupdesc2.iter().enumerate().filter(live);
    let mut column = 0;
    loop {
        let ((i1, att1), (i2, att2)) = match (columns1.next(), columns2.next()) {
            (Some(column1), Some(column2)) => (column1, column2),
            (None, None) => return Ok(datum::bool(true)),
            // As in PostgreSQL, rows with a different value before this place
            // are not equal, and give no error.
            _ => {
                return Err(ereport(
                    ERRCODE_DATATYPE_MISMATCH,
                    "cannot compare record types with different numbers of columns",
                ))
            }
        };
        column += 1;
        if att1.atttypid != att2.atttypid {
            return Err(ereport(
                ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "cannot compare dissimilar column types {} and {} at record column {column}",
                    format_type_be(call.session(), att1.atttypid)?,
                    format_type_be(call.session(), att2.atttypid)?,
                ),
            ));
        }
        // The equality function can refuse a comparison without a collation.
        let collation = if att1.attcollation == att2.attcollation {
            att1.attcollation
        } else {
            INVALID_OID
        };
        let eq = equality_function_with_collation(call, att1.atttypid, collation)?;
        let value1 = values1.get(i1).copied().unwrap_or(ArrayElement::Null);
        let value2 = values2.get(i2).copied().unwrap_or(ArrayElement::Null);
        let equal = match (value1.is_null(), value2.is_null()) {
            (true, true) => true,
            (false, false) => elements_equal(&eq, value1, value2)?,
            _ => false,
        };
        if !equal {
            return Ok(datum::bool(false));
        }
    }
}

/// `record_ne`.
fn record_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!datum::get_bool(&record_eq(call)?)))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::functions::tests::{error_of, run};

    /// The row type of the catalog pg_shdescription: `(objoid oid, classoid
    /// oid, description text)`.
    pub(in crate::functions) const PG_SHDESCRIPTION: Oid = 10062;

    /// A value of [PG_SHDESCRIPTION].
    pub(in crate::functions) fn shdescription(
        objoid: Option<u32>,
        classoid: Option<u32>,
        description: Option<&str>,
    ) -> Value {
        let fields = [
            objoid.map_or(Value::Null, datum::oid),
            classoid.map_or(Value::Null, datum::oid),
            description.map_or(Value::Null, datum::text),
        ];
        heap_form_tuple(PG_SHDESCRIPTION, -1, fields.iter())
    }

    fn out(row: Value) -> String {
        datum::get_text(&run("record_out", &[row])).to_string()
    }

    /// `select (1::oid, 2::oid, 'plain')::pg_shdescription::text` and the
    /// same with the other descriptions.
    #[test]
    fn record_out_writes_each_field() {
        let cases = [
            (Some("plain"), "(1,2,plain)"),
            (Some(""), "(1,2,\"\")"),
            (Some("a \"b\" c"), "(1,2,\"a \"\"b\"\" c\")"),
            (Some("a\\b(c),d"), "(1,2,\"a\\\\b(c),d\")"),
            (None, "(1,2,)"),
        ];
        for (description, expected) in cases {
            assert_eq!(out(shdescription(Some(1), Some(2), description)), expected);
        }
        assert_eq!(out(shdescription(None, None, None)), "(,,)");
    }

    fn record_in_of(text: &str) -> Value {
        run(
            "record_in",
            &[
                datum::cstring(text),
                datum::oid(PG_SHDESCRIPTION),
                datum::int32(-1),
            ],
        )
    }

    /// `select '(1,2,plain)'::pg_shdescription` and the other literals that write the same row.
    #[test]
    fn record_in_reads_each_field() {
        let expected = shdescription(Some(1), Some(2), Some("plain"));
        for text in [
            "(1,2,plain)",
            "  (1,2,plain)  ",
            "(1,2,\"plain\")",
            "(1,2,pl\\ain)",
        ] {
            assert_eq!(record_in_of(text), expected, "{text}");
        }
        assert_eq!(
            record_in_of("(,,\"\")"),
            shdescription(None, None, Some(""))
        );
        assert_eq!(
            record_in_of("(1,2,\"a \"\"b\"\", (c)\")"),
            shdescription(Some(1), Some(2), Some("a \"b\", (c)"))
        );
        assert_eq!(out(record_in_of("( 1 , 2 ,x)")), "(1,2,x)");
    }

    /// The literals that PostgreSQL refuses as malformed.
    #[test]
    fn record_in_refuses_a_malformed_literal() {
        for text in [
            "1,2,x)",
            "(1,2)",
            "(1,2,x,y)",
            "(1,2,x) y",
            "(1,2,\"x)",
            "(1,2,x\\",
            "",
        ] {
            assert_eq!(
                error_of(
                    "record_in",
                    &[
                        datum::cstring(text),
                        datum::oid(PG_SHDESCRIPTION),
                        datum::int32(-1),
                    ],
                ),
                ("22P02", format!("malformed record literal: \"{text}\"")),
                "{text}"
            );
        }
    }

    /// An anonymous record needs a type modifier.
    #[test]
    fn record_in_refuses_an_anonymous_record() {
        let error = error_of(
            "record_in",
            &[
                datum::cstring("(1)"),
                datum::oid(RECORDOID),
                datum::int32(-1),
            ],
        );
        assert_eq!(
            error,
            (
                "0A000",
                "input of anonymous composite types is not implemented".to_string()
            )
        );
    }

    /// A value has the fields that it was made with. A field that it does
    /// not have is NULL, as after `ALTER TABLE ... ADD COLUMN`.
    #[test]
    fn a_composite_value_gives_back_its_fields() {
        let fields = [
            Value::Null,
            datum::int64(-7),
            datum::float8(1.5),
            datum::text("é"),
            datum::bytea(vec![0, 1, 2]),
        ];
        let row = heap_form_tuple(PG_SHDESCRIPTION, 3, fields.iter());
        let header = HeapTupleHeader::from_bytes(datum::get_bytea(&row));
        assert_eq!(header.type_id(), PG_SHDESCRIPTION);
        assert_eq!(header.typmod(), 3);
        let read: Vec<Value> = header
            .fields()
            .into_iter()
            .map(ArrayElement::to_value)
            .collect();
        assert_eq!(read, fields);

        let short = heap_form_tuple(PG_SHDESCRIPTION, -1, [datum::oid(1)].iter());
        assert_eq!(out(short), "(1,,)");
    }

    /// A `record` whose type modifier the session did not give has no known
    /// fields, and a type that is not composite has none.
    #[test]
    fn record_out_refuses_a_value_whose_type_has_no_columns() {
        const RECORD: Oid = 2249;
        const INT4: Oid = 23;
        let record = heap_form_tuple(RECORD, -1, [datum::int32(1)].iter());
        assert_eq!(
            error_of("record_out", &[record]),
            ("42809", "record type has not been registered".to_string())
        );
        let integer = heap_form_tuple(INT4, -1, [datum::int32(1)].iter());
        assert_eq!(
            error_of("record_out", &[integer]),
            ("42809", "type integer is not composite".to_string())
        );
    }
}
