//! Ports of `src/backend/utils/adt/jsonb.c`: the functions of `jsonb` that
//! read, write and make a value.
//!
//! # The stored form
//!
//! A `jsonb` is a blob: the root `JsonbContainer` of PostgreSQL, without
//! the varlena header. Each number in it is 4 bytes, in little-endian
//! order.
//!
//! - A container starts with a header: the number of elements of an array
//!   or of pairs of an object in the low 28 bits, and the flags `JB_FSCALAR`
//!   (0x10000000), `JB_FOBJECT` (0x20000000) and `JB_FARRAY` (0x40000000).
//!   A scalar at the top level is in an array of one element that has the
//!   flag `JB_FSCALAR`.
//! - After the header is one `JEntry` for each element of an array, or for
//!   each key and then for each value of an object. The keys of an object
//!   are sorted by length and then by bytes. A `JEntry` has the type of the
//!   child in the bits 0x70000000 (string 0, number 1, false 2, true 3,
//!   null 4, container 5) and the length of its data in the low 28 bits.
//!   Each 32nd `JEntry` has the flag 0x80000000 and has the offset of the
//!   end of the data of its child in place of the length.
//! - After the `JEntry`s is the data of each child, in the same order: the
//!   bytes of a string (UTF8), the stored form of the `numeric` of a number
//!   (see `numeric.rs`), or a container.
//!
//! # Why this is not exactly PostgreSQL's `jsonb`
//!
//! PostgreSQL has two more things, and all the other bytes are the same:
//! - a varlena header of 4 bytes before the `numeric` of a number,
//! - alignment padding: zero bytes before a number and before a container, so
//!   that each starts at a multiple of 4 bytes. The length in the `JEntry`
//!   includes them.
//!
//! PostgreSQL needs them because C code reads the bytes in place as a
//! `NumericData` and a `JsonbContainer`. The code here reads bytes at any
//! offset, and the `JEntry` has the length of the number.
//!
//! The bytes of a `jsonb`, without its varlena header:
//!
//! | Value | Here | PostgreSQL |
//! |-------|------|------------|
//! | `{"a": 1, "b": [1, 2, 3]}` | 54 | 72 |
//! | an array of 100 integers from 1 to 99 | 804 | 1204 |
//! | an array of 768 numbers with 8 decimals | 7684 | 12290 |
//! | an object with only texts | the same | the same |
//!
//! The cost: the limit of 268435455 bytes for the children of one container
//! is reached a little later here, so a very large value that PostgreSQL
//! refuses can be accepted.
//!
//! The module `jsonb_util` (the port of `jsonb_util.c`) reads and writes
//! the form.
//!
//! Not here:
//! - `to_jsonb_is_immutable`, which only PostgreSQL's planner calls.
//! - `jsonb_from_text`: only the SQL/JSON constructors call it.
//! - `JsonbUnquote`, `JsonbTypeName` for the date and time types: only the
//!   jsonpath executor and the SQL/JSON functions call them.
//!
//! Not done:
//! - A value of a composite type in the functions here: see `json.rs`.

pub(super) mod jsonb_util;
#[cfg(test)]
pub(super) mod test_values;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{getarg_arraytype, ArrayElement, ArrayType};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::json::jsonapi::{JsonLexContext, JsonSemAction, JsonTokenType};
use crate::functions::json::{
    check_key_and_value_arrays, check_pairs_array, escape_json_with_len, extract_variadic_args,
    json_encode_date_time, VariadicArg,
};
use crate::functions::jsonfuncs::{
    json_categorize_type, make_json_lex_context, pg_parse_json_or_ereport, JsonTypeCategory,
};
use crate::functions::lsyscache::lookup_rowtype_tupdesc;
use crate::functions::numeric::numeric_in_internal;
use crate::functions::pqformat::{pq_getmsgbyte, pq_getmsgtext};
use crate::functions::rowtypes::HeapTupleHeader;
use crate::functions::stack_depth::check_stack_depth;
use crate::functions::varlena::enlarge_string_info;
use crate::functions::{ports, Port};
use jsonb_util::{
    convert_open_array, convert_open_object, jsonb_iterator_init, jsonb_iterator_next, jsonb_str,
    jsonb_value_to_jsonb, numeric_text, push_jsonb_value, with_numeric_datum, JbvType,
    JsonbContainer, JsonbIteratorToken, JsonbParseState, JsonbValue, JENTRY_OFFLENMASK,
};

pub(super) const PORTS: &[Port] = ports![
    jsonb_in,
    jsonb_recv,
    jsonb_out,
    jsonb_send,
    jsonb_typeof,
    to_jsonb,
    jsonb_build_object,
    jsonb_build_object_noargs,
    jsonb_build_array,
    jsonb_build_array_noargs,
    jsonb_object,
    jsonb_object_two_arg,
    jsonb_agg_transfn,
    jsonb_agg_strict_transfn,
    jsonb_agg_finalfn,
    jsonb_object_agg_transfn,
    jsonb_object_agg_strict_transfn,
    jsonb_object_agg_unique_transfn,
    jsonb_object_agg_unique_strict_transfn,
    jsonb_object_agg_finalfn,
    jsonb_bool,
    jsonb_numeric,
    jsonb_int2,
    jsonb_int4,
    jsonb_int8,
    jsonb_float4,
    jsonb_float8,
];

/// `DatumGetJsonbP`: the root container of a `jsonb` datum.
pub(super) fn get_jsonb(value: &Value) -> JsonbContainer<'_> {
    JsonbContainer::new(datum::get_bytea(value))
}

/// `JsonbPGetDatum`: the `jsonb` datum with the stored form `bytes`.
pub(super) fn jsonb_datum(bytes: Vec<u8>) -> Value {
    datum::blob(bytes)
}

/// `JsonbInState`: a `jsonb` value while it is made.
#[derive(Default)]
pub(super) struct JsonbInState<'a> {
    parse_state: JsonbParseState<'a>,
    /// The complete value, after the outermost array or object ends.
    res: Option<JsonbValue<'a>>,
    unique_keys: bool,
}

impl<'a> JsonbInState<'a> {
    /// `res = pushJsonbValue(&parseState, seq, jbval)`.
    pub(super) fn push(
        &mut self,
        seq: JsonbIteratorToken,
        jbval: Option<JsonbValue<'a>>,
    ) -> Result<()> {
        if let Some(res) = push_jsonb_value(&mut self.parse_state, seq, jbval)? {
            self.res = Some(res);
        }
        Ok(())
    }

    /// Adds the scalar `v`: as the array of one scalar when no array or
    /// object is open, and to the innermost open array or object when one
    /// is. `key` tells that the scalar is a key of an object.
    fn push_scalar(&mut self, v: JsonbValue<'a>, key: bool) -> Result<()> {
        if self.parse_state.is_null() {
            // A scalar at the top level.
            self.push(
                JsonbIteratorToken::BeginArray,
                Some(JsonbValue::raw_scalar_array()),
            )?;
            self.push(JsonbIteratorToken::Elem, Some(v))?;
            self.push(JsonbIteratorToken::EndArray, None)
        } else {
            match self.parse_state.top().cont_val.type_() {
                JbvType::Array => self.push(JsonbIteratorToken::Elem, Some(v)),
                JbvType::Object if key => self.push(JsonbIteratorToken::Key, Some(v)),
                JbvType::Object => self.push(JsonbIteratorToken::Value, Some(v)),
                _ => panic!("unexpected parent of nested structure"),
            }
        }
    }

    /// `JsonbValueToJsonb(res)`: the datum of the complete value.
    pub(super) fn into_datum(self) -> Result<Value> {
        let res = self.res.expect("a complete jsonb value");
        Ok(jsonb_datum(jsonb_value_to_jsonb(&res)?))
    }
}

/// The semantic actions of `jsonb_in`: `jsonb_in_object_start` and the
/// functions after it.
impl JsonSemAction for JsonbInState<'_> {
    fn object_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        self.push(JsonbIteratorToken::BeginObject, None)?;
        self.parse_state.top_mut().unique_keys = self.unique_keys;
        Ok(())
    }

    fn object_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        self.push(JsonbIteratorToken::EndObject, None)
    }

    fn array_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        self.push(JsonbIteratorToken::BeginArray, None)
    }

    fn array_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        self.push(JsonbIteratorToken::EndArray, None)
    }

    fn object_field_start(
        &mut self,
        _lex: &JsonLexContext<'_>,
        fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        let fname = fname.take().expect("the lexer keeps the texts of strings");
        check_string_len(fname.len())?;
        self.push(JsonbIteratorToken::Key, Some(JsonbValue::string(fname)))
    }

    fn scalar(
        &mut self,
        _lex: &JsonLexContext<'_>,
        token: Option<String>,
        tokentype: JsonTokenType,
    ) -> Result<()> {
        let v = match tokentype {
            JsonTokenType::String => {
                let token = token.expect("the lexer keeps the texts of strings");
                check_string_len(token.len())?;
                JsonbValue::string(token)
            }
            JsonTokenType::Number => {
                let token = token.expect("a number has its characters");
                JsonbValue::numeric(numeric_in_internal(&token, -1)?)
            }
            JsonTokenType::True => JsonbValue::Bool(true),
            JsonTokenType::False => JsonbValue::Bool(false),
            JsonTokenType::Null => JsonbValue::Null,
            _ => panic!("invalid json token type"),
        };

        self.push_scalar(v, false)
    }
}

/// `jsonb_in(cstring)`.
fn jsonb_in(call: &Call<'_>) -> Result<Value> {
    jsonb_from_cstring(call.cstring(0), false)
}

/// `jsonb_recv(internal)`.
///
/// The type is sent as text in binary mode, so that a client can use it
/// like a text. A version number is before the text, so that the form can
/// change.
fn jsonb_recv(call: &Call<'_>) -> Result<Value> {
    let buf = call.bytea(0);
    let version = pq_getmsgbyte(buf)?;

    if version != 1 {
        return Err(ereport(
            ERRCODE_INTERNAL_ERROR,
            format!("unsupported jsonb version number {version}"),
        ));
    }
    let str = pq_getmsgtext(&buf[1..])?;

    jsonb_from_cstring(str, false)
}

/// `jsonb_out(jsonb)`.
fn jsonb_out(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut out = String::new();
    jsonb_to_cstring(&mut out, jb, jb.as_bytes().len())?;
    Ok(datum::cstring(out))
}

/// `jsonb_send(jsonb)`: the version number 1 and then the text.
fn jsonb_send(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut jtext = String::new();
    jsonb_to_cstring(&mut jtext, jb, jb.as_bytes().len())?;

    let mut buf = Vec::with_capacity(jtext.len() + 1);
    buf.push(1);
    buf.extend_from_slice(jtext.as_bytes());
    Ok(datum::bytea(buf))
}

/// `JsonbContainerTypeName`: the name of the type of the value of a
/// container.
fn jsonb_container_type_name(jbc: JsonbContainer<'_>) -> &'static str {
    match jsonb_extract_scalar(jbc) {
        // `JsonbTypeName` for a scalar.
        Ok(JsonbValue::Numeric(_)) => "number",
        Ok(JsonbValue::String(_)) => "string",
        Ok(JsonbValue::Bool(_)) => "boolean",
        Ok(JsonbValue::Null) => "null",
        Ok(other) => panic!("unrecognized jsonb value type: {other:?}"),
        Err(JbvType::Array) => "array",
        Err(_) => "object",
    }
}

/// `jsonb_typeof(jsonb)`: the type of the outermost value, as a text.
fn jsonb_typeof(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    Ok(datum::text(jsonb_container_type_name(jb)))
}

/// `jsonb_from_cstring`: the `jsonb` datum of the JSON text `json`.
///
/// The lexer of JSON finds the parts of the text, and the semantic actions
/// of [JsonbInState] make the value from them.
fn jsonb_from_cstring(json: &str, unique_keys: bool) -> Result<Value> {
    let mut lex = make_json_lex_context(json, true);
    let mut state = JsonbInState {
        unique_keys,
        ..JsonbInState::default()
    };

    pg_parse_json_or_ereport(&mut lex, &mut state)?;

    // The parse was good. Make the stored form.
    state.into_datum()
}

/// `checkStringLen`: fails when a string of `len` bytes is too long for a
/// `jsonb`.
fn check_string_len(len: usize) -> Result<()> {
    if len > JENTRY_OFFLENMASK as usize {
        return Err(Report::new(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            "string too long to represent as jsonb string",
        )
        .detail(format!(
            "Due to an implementation restriction, jsonb strings cannot exceed {JENTRY_OFFLENMASK} bytes."
        ))
        .into());
    }
    Ok(())
}

/// `JsonbToCString`: adds the text of the container `in_` to `out`.
/// `estimated_len` is a guess of the length of the text.
pub(super) fn jsonb_to_cstring(
    out: &mut String,
    in_: JsonbContainer<'_>,
    estimated_len: usize,
) -> Result<()> {
    jsonb_to_cstring_worker(out, in_, estimated_len, false)
}

/// `JsonbToCStringIndent`: [jsonb_to_cstring] with each element and each
/// pair on a line of its own.
pub(super) fn jsonb_to_cstring_indent(
    out: &mut String,
    in_: JsonbContainer<'_>,
    estimated_len: usize,
) -> Result<()> {
    jsonb_to_cstring_worker(out, in_, estimated_len, true)
}

/// `JsonbToCStringWorker`.
fn jsonb_to_cstring_worker(
    out: &mut String,
    in_: JsonbContainer<'_>,
    estimated_len: usize,
    indent: bool,
) -> Result<()> {
    let mut first = true;
    let mut v = JsonbValue::Null;
    let mut type_ = JsonbIteratorToken::Done;
    let mut level: usize = 0;
    let mut redo_switch = false;

    // The separator is ", " without indentation and "," with it, where the
    // new line comes after the comma.
    let separator = if indent { "," } else { ", " };

    // The first token has no indentation.
    let mut use_indent = false;
    let mut raw_scalar = false;
    let mut last_was_key = false;

    enlarge_string_info(out.len(), estimated_len)?;
    out.reserve(estimated_len);

    let mut it = jsonb_iterator_init(in_);

    loop {
        if !redo_switch {
            type_ = jsonb_iterator_next(&mut it, &mut v, false);
            if type_ == JsonbIteratorToken::Done {
                break;
            }
        }
        redo_switch = false;
        match type_ {
            JsonbIteratorToken::BeginArray => {
                if !first {
                    append(out, separator)?;
                }

                if !v.raw_scalar() {
                    add_indent(out, use_indent && !last_was_key, level)?;
                    append(out, "[")?;
                } else {
                    raw_scalar = true;
                }

                first = true;
                level += 1;
            }
            JsonbIteratorToken::BeginObject => {
                if !first {
                    append(out, separator)?;
                }

                add_indent(out, use_indent && !last_was_key, level)?;
                append(out, "{")?;

                first = true;
                level += 1;
            }
            JsonbIteratorToken::Key => {
                if !first {
                    append(out, separator)?;
                }
                first = true;

                add_indent(out, use_indent, level)?;

                // The key and then the value, on one line.
                jsonb_put_escaped_value(out, &v)?;
                append(out, ": ")?;

                type_ = jsonb_iterator_next(&mut it, &mut v, false);
                if type_ == JsonbIteratorToken::Value {
                    first = false;
                    jsonb_put_escaped_value(out, &v)?;
                } else {
                    assert!(
                        type_ == JsonbIteratorToken::BeginObject
                            || type_ == JsonbIteratorToken::BeginArray
                    );

                    // The value is an array or an object. Run the loop
                    // again for the token that starts it.
                    redo_switch = true;
                }
            }
            JsonbIteratorToken::Elem => {
                if !first {
                    append(out, separator)?;
                }
                first = false;

                if !raw_scalar {
                    add_indent(out, use_indent, level)?;
                }
                jsonb_put_escaped_value(out, &v)?;
            }
            JsonbIteratorToken::EndArray => {
                level -= 1;
                if !raw_scalar {
                    add_indent(out, use_indent, level)?;
                    append(out, "]")?;
                }
                first = false;
            }
            JsonbIteratorToken::EndObject => {
                level -= 1;
                add_indent(out, use_indent, level)?;
                append(out, "}")?;
                first = false;
            }
            _ => panic!("unknown jsonb iterator token type"),
        }
        use_indent = indent;
        last_was_key = redo_switch;
    }

    assert!(level == 0);
    Ok(())
}

/// `jsonb_put_escaped_value`: adds the text of a scalar to `out`.
fn jsonb_put_escaped_value(out: &mut String, scalar_val: &JsonbValue<'_>) -> Result<()> {
    match scalar_val {
        JsonbValue::Null => append(out, "null"),
        JsonbValue::String(bytes) => escape_json_with_len(out, jsonb_str(bytes)),
        JsonbValue::Numeric(bytes) => append(out, &numeric_text(bytes)),
        JsonbValue::Bool(true) => append(out, "true"),
        JsonbValue::Bool(false) => append(out, "false"),
        _ => panic!("unknown jsonb scalar type"),
    }
}

/// `add_indent`: with `indent`, a new line and 4 spaces for each level.
fn add_indent(out: &mut String, indent: bool, level: usize) -> Result<()> {
    if indent {
        enlarge_string_info(out.len(), 1 + level * 4)?;
        out.push('\n');
        out.extend(std::iter::repeat_n(' ', level * 4));
    }
    Ok(())
}

/// `appendStringInfoString`.
fn append(out: &mut String, text: &str) -> Result<()> {
    crate::functions::json::append_string_info(out, text)
}

/// `to_jsonb(anyelement)`.
fn to_jsonb(call: &Call<'_>) -> Result<Value> {
    let val_type = call.arg_type(0);
    if val_type == INVALID_OID {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "could not determine input data type",
        ));
    }

    let (tcategory, outfuncoid) = json_categorize_type(call.session(), val_type, true)?;

    // `datum_to_jsonb`.
    let mut result = JsonbInState::default();
    datum_to_jsonb_internal(
        call,
        ArrayElement::of(call.datum(0)),
        &mut result,
        tcategory,
        outfuncoid,
        false,
    )?;
    result.into_datum()
}

/// `jsonb_build_object_worker`: the object whose keys and values are
/// `args`, a key and then its value. With `absent_on_null`, a pair whose
/// value is NULL is not in the object. With `unique_keys`, two equal keys
/// are an error.
fn jsonb_build_object_worker(
    call: &Call<'_>,
    args: &[VariadicArg<'_>],
    absent_on_null: bool,
    unique_keys: bool,
) -> Result<Value> {
    if args.len() % 2 != 0 {
        return Err(Report::new(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "argument list must have even number of elements",
        )
        .hint("The arguments of jsonb_build_object() must consist of alternating keys and values.")
        .into());
    }

    let mut result = JsonbInState::default();

    result.push(JsonbIteratorToken::BeginObject, None)?;
    result.parse_state.top_mut().unique_keys = unique_keys;
    result.parse_state.top_mut().skip_nulls = absent_on_null;

    for (i, pair) in args.chunks_exact(2).enumerate() {
        let (key, value) = (&pair[0], &pair[1]);

        if key.value.is_null() {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("argument {}: key must not be null", i * 2 + 1),
            ));
        }

        // With `absent_on_null`, a pair whose value is NULL is not in the
        // object. When the keys must be unique, the pair is added, so that
        // the end of the object tests its key and then removes it.
        let skip = absent_on_null && value.value.is_null();
        if skip && !unique_keys {
            continue;
        }

        add_jsonb(call, key.value, &mut result, key.type_oid, true)?;
        add_jsonb(call, value.value, &mut result, value.type_oid, false)?;
    }

    result.push(JsonbIteratorToken::EndObject, None)?;

    result.into_datum()
}

/// `jsonb_build_object(VARIADIC "any")`.
fn jsonb_build_object(call: &Call<'_>) -> Result<Value> {
    let Some(args) = extract_variadic_args(call)? else {
        return Ok(Value::Null);
    };
    jsonb_build_object_worker(call, &args, false, false)
}

/// `jsonb_build_object()`.
fn jsonb_build_object_noargs(_call: &Call<'_>) -> Result<Value> {
    let mut result = JsonbInState::default();

    result.push(JsonbIteratorToken::BeginObject, None)?;
    result.push(JsonbIteratorToken::EndObject, None)?;

    result.into_datum()
}

/// `jsonb_build_array_worker`: the array whose elements are `args`. With
/// `absent_on_null`, a NULL is not in the array.
fn jsonb_build_array_worker(
    call: &Call<'_>,
    args: &[VariadicArg<'_>],
    absent_on_null: bool,
) -> Result<Value> {
    let mut result = JsonbInState::default();

    result.push(JsonbIteratorToken::BeginArray, None)?;

    for arg in args {
        if absent_on_null && arg.value.is_null() {
            continue;
        }

        add_jsonb(call, arg.value, &mut result, arg.type_oid, false)?;
    }

    result.push(JsonbIteratorToken::EndArray, None)?;

    result.into_datum()
}

/// `jsonb_build_array(VARIADIC "any")`.
fn jsonb_build_array(call: &Call<'_>) -> Result<Value> {
    let Some(args) = extract_variadic_args(call)? else {
        return Ok(Value::Null);
    };
    jsonb_build_array_worker(call, &args, false)
}

/// `jsonb_build_array()`.
fn jsonb_build_array_noargs(_call: &Call<'_>) -> Result<Value> {
    let mut result = JsonbInState::default();

    result.push(JsonbIteratorToken::BeginArray, None)?;
    result.push(JsonbIteratorToken::EndArray, None)?;

    result.into_datum()
}

/// `add_jsonb`: adds `val`, which has the type `val_type`, to `result`. A
/// caller that adds many values of one type finds the category of the type
/// one time and calls [datum_to_jsonb_internal].
fn add_jsonb<'a>(
    call: &Call<'_>,
    val: ArrayElement<'a>,
    result: &mut JsonbInState<'a>,
    val_type: Oid,
    key_scalar: bool,
) -> Result<()> {
    if val_type == INVALID_OID {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "could not determine input data type",
        ));
    }

    let (tcategory, outfuncoid) = if val.is_null() {
        (JsonTypeCategory::Null, INVALID_OID)
    } else {
        json_categorize_type(call.session(), val_type, true)?
    };

    datum_to_jsonb_internal(call, val, result, tcategory, outfuncoid, key_scalar)
}

/// `datum_to_jsonb_internal`: adds `val` to `result`.
///
/// `tcategory` and `outfuncoid` are from [json_categorize_type]. They are
/// not read when `val` is NULL.
///
/// With `key_scalar`, the value is a key of an object: its type must be
/// one that a key can have, and it is stored as a string.
fn datum_to_jsonb_internal<'a>(
    call: &Call<'_>,
    val: ArrayElement<'a>,
    result: &mut JsonbInState<'a>,
    tcategory: JsonTypeCategory,
    outfuncoid: Oid,
    key_scalar: bool,
) -> Result<()> {
    let _depth = check_stack_depth()?;

    let output = |function: Oid| -> Result<Value> {
        call.oid_function_call(function, INVALID_OID, &[val.to_value()])
    };

    // The scalar to add, or None when the value is an array or an object
    // whose parts were added.
    let jb = if val.is_null() {
        assert!(!key_scalar);
        Some(JsonbValue::Null)
    } else if key_scalar
        && matches!(
            tcategory,
            JsonTypeCategory::Array
                | JsonTypeCategory::Composite
                | JsonTypeCategory::Json
                | JsonTypeCategory::Jsonb
        )
    {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "key value must be scalar, not array, composite, or json",
        ));
    } else {
        match tcategory {
            JsonTypeCategory::Array => {
                array_to_jsonb_internal(call, ArrayType::from_bytes(val.blob()), result)?;
                None
            }
            JsonTypeCategory::Composite => {
                composite_to_jsonb(call, HeapTupleHeader::from_bytes(val.blob()), result)?;
                None
            }
            JsonTypeCategory::Bool => {
                let value = val.integer() != 0;
                Some(if key_scalar {
                    JsonbValue::borrowed_string(if value { "true" } else { "false" })
                } else {
                    JsonbValue::Bool(value)
                })
            }
            JsonTypeCategory::Numeric => {
                let output = output(outfuncoid)?;
                let outputstr = datum::get_text(&output);
                if key_scalar {
                    // A key is a string.
                    Some(JsonbValue::string(outputstr))
                } else if outputstr.contains(['N', 'n']) {
                    // NaN and the infinities are not numbers of JSON. They
                    // are strings.
                    Some(JsonbValue::string(outputstr))
                } else {
                    // The text of the output function is a text of a
                    // numeric.
                    Some(JsonbValue::numeric(numeric_in_internal(outputstr, -1)?))
                }
            }
            JsonTypeCategory::Date
            | JsonTypeCategory::Timestamp
            | JsonTypeCategory::Timestamptz => Some(JsonbValue::string(json_encode_date_time(
                call, val, tcategory,
            )?)),
            JsonTypeCategory::Json => {
                // Parse the JSON text into the state.
                let mut lex = make_json_lex_context(val.text(), true);
                pg_parse_json_or_ereport(&mut lex, result)?;
                None
            }
            JsonTypeCategory::Jsonb => {
                let jsonb = JsonbContainer::new(val.blob());
                let mut it = jsonb_iterator_init(jsonb);
                let mut jb = JsonbValue::Null;

                if jsonb.is_scalar() {
                    jsonb_iterator_next(&mut it, &mut jb, true);
                    assert!(jb.type_() == JbvType::Array);
                    jsonb_iterator_next(&mut it, &mut jb, true);
                    Some(jb)
                } else {
                    loop {
                        let type_ = jsonb_iterator_next(&mut it, &mut jb, false);
                        if type_ == JsonbIteratorToken::Done {
                            break;
                        }
                        let with_value = type_ < JsonbIteratorToken::BeginArray;
                        result.push(type_, with_value.then(|| std::mem::take(&mut jb)))?;
                    }
                    None
                }
            }
            JsonTypeCategory::Null | JsonTypeCategory::Other => {
                let output = output(outfuncoid)?;
                let outputstr = datum::get_text(&output);
                check_string_len(outputstr.len())?;
                Some(JsonbValue::string(outputstr))
            }
        }
    };

    // An array or an object was added already.
    let Some(jb) = jb else {
        return Ok(());
    };
    result.push_scalar(jb, key_scalar)
}

/// `array_to_jsonb_internal`: adds the array `v` to `result`.
fn array_to_jsonb_internal<'a>(
    call: &Call<'_>,
    v: ArrayType<'a>,
    result: &mut JsonbInState<'a>,
) -> Result<()> {
    if v.nitems() == 0 {
        result.push(JsonbIteratorToken::BeginArray, None)?;
        return result.push(JsonbIteratorToken::EndArray, None);
    }

    let (tcategory, outfuncoid) = json_categorize_type(call.session(), v.elemtype(), true)?;

    array_dim_to_jsonb(call, result, v.dims(), &mut v.iter(), tcategory, outfuncoid)
}

/// `array_dim_to_jsonb`: adds one array of the first dimension of `dims`.
/// `vals` gives the elements of the whole value in the order of storage,
/// from the first one that is not added yet.
fn array_dim_to_jsonb<'a>(
    call: &Call<'_>,
    result: &mut JsonbInState<'a>,
    dims: &[i32],
    vals: &mut impl Iterator<Item = ArrayElement<'a>>,
    tcategory: JsonTypeCategory,
    outfuncoid: Oid,
) -> Result<()> {
    let (dim, inner_dims) = dims.split_first().expect("a dimension");

    result.push(JsonbIteratorToken::BeginArray, None)?;

    for _ in 0..*dim {
        if inner_dims.is_empty() {
            let val = vals.next().expect("an element for each position");
            datum_to_jsonb_internal(call, val, result, tcategory, outfuncoid, false)?;
        } else {
            array_dim_to_jsonb(call, result, inner_dims, vals, tcategory, outfuncoid)?;
        }
    }

    result.push(JsonbIteratorToken::EndArray, None)
}

/// `composite_to_jsonb`: adds the composite value `composite` to `result`
/// as an object with a key for each column of its type.
fn composite_to_jsonb<'a>(
    call: &Call<'_>,
    composite: HeapTupleHeader<'a>,
    result: &mut JsonbInState<'a>,
) -> Result<()> {
    // Extract rowtype info and find a tupdesc.
    let tupdesc = lookup_rowtype_tupdesc(call.session(), composite.type_id(), composite.typmod())?;
    let values = composite.fields();

    result.push(JsonbIteratorToken::BeginObject, None)?;

    for (i, att) in tupdesc.iter().enumerate() {
        if att.attisdropped {
            continue;
        }

        // The name of a column is shorter than the longest string of a
        // jsonb, so its length is not tested.
        let key = JsonbValue::string(att.attname.as_str());
        result.push(JsonbIteratorToken::Key, Some(key))?;

        // heap_getattr: an attribute after the last field is NULL.
        let val = values.get(i).copied().unwrap_or(ArrayElement::Null);

        let (tcategory, outfuncoid) = if val.is_null() {
            (JsonTypeCategory::Null, INVALID_OID)
        } else {
            json_categorize_type(call.session(), att.atttypid, true)?
        };

        datum_to_jsonb_internal(call, val, result, tcategory, outfuncoid, false)?;
    }

    result.push(JsonbIteratorToken::EndObject, None)
}

/// `jsonb_object(text[])`: the object whose keys and values are the
/// elements of the array, a key and then its value.
fn jsonb_object(call: &Call<'_>) -> Result<Value> {
    let in_array = getarg_arraytype(call, 0);
    check_pairs_array(in_array)?;
    let mut elements = in_array.iter();
    let pairs = std::iter::from_fn(|| Some((elements.next()?, elements.next()?)));
    jsonb_object_of_pairs(pairs)
}

/// `jsonb_object(text[], text[])`: the object whose keys are the elements
/// of the first array and whose values are the elements of the second.
fn jsonb_object_two_arg(call: &Call<'_>) -> Result<Value> {
    let key_array = getarg_arraytype(call, 0);
    let val_array = getarg_arraytype(call, 1);
    check_key_and_value_arrays(key_array, val_array)?;
    jsonb_object_of_pairs(key_array.iter().zip(val_array.iter()))
}

/// The part that [jsonb_object] and [jsonb_object_two_arg] have in common:
/// the object of the texts `pairs`, each a key and its value.
fn jsonb_object_of_pairs<'a>(
    pairs: impl Iterator<Item = (ArrayElement<'a>, ArrayElement<'a>)>,
) -> Result<Value> {
    let mut result = JsonbInState::default();

    result.push(JsonbIteratorToken::BeginObject, None)?;

    for (key, val) in pairs {
        if key.is_null() {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "null value not allowed for object key",
            ));
        }
        let key = JsonbValue::borrowed_string(key.text());
        result.push(JsonbIteratorToken::Key, Some(key))?;

        let v = if val.is_null() {
            JsonbValue::Null
        } else {
            JsonbValue::borrowed_string(val.text())
        };
        result.push(JsonbIteratorToken::Value, Some(v))?;
    }

    result.push(JsonbIteratorToken::EndObject, None)?;

    result.into_datum()
}

/// `JsonbAggState`: the state of the `jsonb` aggregates.
struct JsonbAggState {
    /// The open array or object of the aggregate.
    res: JsonbParseState<'static>,
    key_category: JsonTypeCategory,
    key_output_func: Oid,
    val_category: JsonTypeCategory,
    val_output_func: Oid,
}

/// `jsonb_agg_transfn(internal, anyelement)`.
fn jsonb_agg_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_agg_transfn_worker(call, false)
}

/// `jsonb_agg_strict_transfn(internal, anyelement)`.
fn jsonb_agg_strict_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_agg_transfn_worker(call, true)
}

/// `jsonb_agg_transfn_worker`: adds the value of one row to the array of
/// the aggregate. With `absent_on_null`, a NULL is not added.
fn jsonb_agg_transfn_worker(call: &Call<'_>, absent_on_null: bool) -> Result<Value> {
    assert!(
        call.is_aggregate_call(),
        "jsonb_agg_transfn called in non-aggregate context"
    );

    if call.internal::<JsonbAggState>().is_none() {
        let arg_type = call.arg_type(1);
        if arg_type == INVALID_OID {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "could not determine input data type",
            ));
        }
        let (val_category, val_output_func) = json_categorize_type(call.session(), arg_type, true)?;

        let mut res = JsonbParseState::default();
        push_jsonb_value(&mut res, JsonbIteratorToken::BeginArray, None)?;
        call.internal_or_insert_with(|| JsonbAggState {
            res,
            key_category: JsonTypeCategory::Null,
            key_output_func: INVALID_OID,
            val_category,
            val_output_func,
        });
    }
    let mut state = call
        .internal::<JsonbAggState>()
        .expect("the state of the aggregate");

    if absent_on_null && call.is_null(1) {
        return Ok(Value::Null);
    }

    // Make the value of the row as a jsonb.
    let mut elem = JsonbInState::default();
    datum_to_jsonb_internal(
        call,
        ArrayElement::of(call.datum(1)),
        &mut elem,
        state.val_category,
        state.val_output_func,
        false,
    )?;
    let jbelem = jsonb_value_to_jsonb(&elem.res.expect("a complete jsonb value"))?;

    // Add each part of the value to the array of the state.
    push_copy_of_value(&mut state.res, JsonbContainer::new(&jbelem), false)?;

    Ok(Value::Null)
}

/// Adds each part of the value of `container` to the open array or object
/// of an aggregate. The state keeps a copy of each string and of each
/// number. With `as_value`, a scalar is the value of a pair of the open
/// object.
fn push_copy_of_value(
    result: &mut JsonbParseState<'static>,
    container: JsonbContainer<'_>,
    as_value: bool,
) -> Result<()> {
    let mut single_scalar = false;
    let mut it = jsonb_iterator_init(container);
    let mut v = JsonbValue::Null;

    loop {
        let type_ = jsonb_iterator_next(&mut it, &mut v, false);
        match type_ {
            JsonbIteratorToken::Done => break,
            JsonbIteratorToken::BeginArray => {
                if v.raw_scalar() {
                    single_scalar = true;
                } else {
                    push_jsonb_value(result, type_, None)?;
                }
            }
            JsonbIteratorToken::EndArray => {
                if !single_scalar {
                    push_jsonb_value(result, type_, None)?;
                }
            }
            JsonbIteratorToken::BeginObject | JsonbIteratorToken::EndObject => {
                push_jsonb_value(result, type_, None)?;
            }
            JsonbIteratorToken::Elem | JsonbIteratorToken::Key | JsonbIteratorToken::Value => {
                let seq = if single_scalar && as_value {
                    JsonbIteratorToken::Value
                } else {
                    type_
                };
                let copy = std::mem::take(&mut v).into_owned_scalar();
                push_jsonb_value(result, seq, Some(copy))?;
            }
        }
    }
    Ok(())
}

/// `jsonb_agg_finalfn(internal)`.
fn jsonb_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());

    // The result of no rows is NULL.
    let Some(arg) = call.internal::<JsonbAggState>() else {
        return Ok(Value::Null);
    };

    // The result is the array of the state with its end. A final function
    // does not change the state: a window aggregate calls the transition
    // function again after it.
    Ok(jsonb_datum(convert_open_array(arg.res.top())?))
}

/// `jsonb_object_agg_transfn(internal, "any", "any")`.
fn jsonb_object_agg_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_object_agg_transfn_worker(call, false, false)
}

/// `jsonb_object_agg_strict_transfn(internal, "any", "any")`.
fn jsonb_object_agg_strict_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_object_agg_transfn_worker(call, true, false)
}

/// `jsonb_object_agg_unique_transfn(internal, "any", "any")`.
fn jsonb_object_agg_unique_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_object_agg_transfn_worker(call, false, true)
}

/// `jsonb_object_agg_unique_strict_transfn(internal, "any", "any")`.
fn jsonb_object_agg_unique_strict_transfn(call: &Call<'_>) -> Result<Value> {
    jsonb_object_agg_transfn_worker(call, true, true)
}

/// `jsonb_object_agg_transfn_worker`: adds the key and the value of one
/// row to the object of the aggregate. With `absent_on_null`, a pair whose
/// value is NULL is not in the result. With `unique_keys`, two equal keys
/// are an error of the final function.
fn jsonb_object_agg_transfn_worker(
    call: &Call<'_>,
    absent_on_null: bool,
    unique_keys: bool,
) -> Result<Value> {
    assert!(
        call.is_aggregate_call(),
        "jsonb_object_agg_transfn called in non-aggregate context"
    );

    if call.internal::<JsonbAggState>().is_none() {
        let category_of_argument = |n: usize| {
            let arg_type = call.arg_type(n);
            if arg_type == INVALID_OID {
                return Err(ereport(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    "could not determine input data type",
                ));
            }
            json_categorize_type(call.session(), arg_type, true)
        };
        let (key_category, key_output_func) = category_of_argument(1)?;
        let (val_category, val_output_func) = category_of_argument(2)?;

        let mut res = JsonbParseState::default();
        push_jsonb_value(&mut res, JsonbIteratorToken::BeginObject, None)?;
        res.top_mut().unique_keys = unique_keys;
        res.top_mut().skip_nulls = absent_on_null;
        call.internal_or_insert_with(|| JsonbAggState {
            res,
            key_category,
            key_output_func,
            val_category,
            val_output_func,
        });
    }
    let mut state = call
        .internal::<JsonbAggState>()
        .expect("the state of the aggregate");

    if call.is_null(1) {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "field name must not be null",
        ));
    }

    // With `absent_on_null`, a pair whose value is NULL is not in the
    // result. When the keys must be unique, the pair is added with a null,
    // so that the final function tests its key and then removes it.
    let skip = absent_on_null && call.is_null(2);
    if skip && !unique_keys {
        return Ok(Value::Null);
    }

    // Make the key and the value of the row as two jsonb values.
    let mut elem = JsonbInState::default();
    datum_to_jsonb_internal(
        call,
        ArrayElement::of(call.datum(1)),
        &mut elem,
        state.key_category,
        state.key_output_func,
        true,
    )?;
    let jbkey = jsonb_value_to_jsonb(&elem.res.expect("a complete jsonb value"))?;

    let mut elem = JsonbInState::default();
    datum_to_jsonb_internal(
        call,
        ArrayElement::of(call.datum(2)),
        &mut elem,
        state.val_category,
        state.val_output_func,
        false,
    )?;
    let jbval = jsonb_value_to_jsonb(&elem.res.expect("a complete jsonb value"))?;

    // The key is a string in the array of one scalar. The state keeps a
    // copy of it.
    let mut it = jsonb_iterator_init(JsonbContainer::new(&jbkey));
    let mut v = JsonbValue::Null;
    loop {
        match jsonb_iterator_next(&mut it, &mut v, false) {
            JsonbIteratorToken::Done => break,
            JsonbIteratorToken::BeginArray => {
                assert!(v.raw_scalar(), "unexpected structure for key");
            }
            JsonbIteratorToken::Elem => {
                if !matches!(v, JsonbValue::String(_)) {
                    return Err(ereport(
                        ERRCODE_INVALID_PARAMETER_VALUE,
                        "object keys must be strings",
                    ));
                }
                let key = std::mem::take(&mut v).into_owned_scalar();
                push_jsonb_value(&mut state.res, JsonbIteratorToken::Key, Some(key))?;

                if skip {
                    push_jsonb_value(
                        &mut state.res,
                        JsonbIteratorToken::Value,
                        Some(JsonbValue::Null),
                    )?;
                    return Ok(Value::Null);
                }
            }
            JsonbIteratorToken::EndArray => {}
            _ => panic!("unexpected structure for key"),
        }
    }

    // The value can be a scalar or an array or an object.
    push_copy_of_value(&mut state.res, JsonbContainer::new(&jbval), true)?;

    Ok(Value::Null)
}

/// `jsonb_object_agg_finalfn(internal)`.
fn jsonb_object_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());

    // The result of no rows is NULL.
    let Some(arg) = call.internal::<JsonbAggState>() else {
        return Ok(Value::Null);
    };

    // The result is the object of the state with its end. A final function
    // does not change the state: a window aggregate calls the transition
    // function again after it.
    Ok(jsonb_datum(convert_open_object(arg.res.top())?))
}

/// `JsonbExtractScalar`: the scalar of the array of one scalar `jbc`. When
/// the container is another array or an object, the error is its type.
fn jsonb_extract_scalar(jbc: JsonbContainer<'_>) -> std::result::Result<JsonbValue<'_>, JbvType> {
    if !jbc.is_array() || !jbc.is_scalar() {
        return Err(if jbc.is_array() {
            JbvType::Array
        } else {
            JbvType::Object
        });
    }

    // A scalar at the top level is the one element of an array.
    let mut it = jsonb_iterator_init(jbc);
    let mut tmp = JsonbValue::Null;
    let mut res = JsonbValue::Null;

    let tok = jsonb_iterator_next(&mut it, &mut tmp, true);
    assert!(tok == JsonbIteratorToken::BeginArray);
    assert!(tmp.count() == 1 && tmp.raw_scalar());

    let tok = jsonb_iterator_next(&mut it, &mut res, true);
    assert!(tok == JsonbIteratorToken::Elem);
    assert!(res.is_scalar());

    let tok = jsonb_iterator_next(&mut it, &mut tmp, true);
    assert!(tok == JsonbIteratorToken::EndArray);

    let tok = jsonb_iterator_next(&mut it, &mut tmp, true);
    assert!(tok == JsonbIteratorToken::Done);

    Ok(res)
}

/// `cannotCastJsonbValue`: the error of a cast of a value of the type
/// `type_` to the SQL type `sqltype`.
fn cannot_cast_jsonb_value(type_: JbvType, sqltype: &str) -> LimboError {
    let name = match type_ {
        JbvType::Null => "null",
        JbvType::String => "string",
        JbvType::Numeric => "numeric",
        JbvType::Bool => "boolean",
        JbvType::Array => "array",
        JbvType::Object => "object",
        JbvType::Binary => "array or object",
    };
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("cannot cast jsonb {name} to type {sqltype}"),
    )
}

/// The scalar of the argument of a cast function, for a cast to the SQL
/// type `sqltype`. None for a JSON null, whose cast is NULL.
fn scalar_to_cast<'a>(call: &Call<'a>, sqltype: &str) -> Result<Option<JsonbValue<'a>>> {
    let in_ = get_jsonb(call.datum(0));
    match jsonb_extract_scalar(in_) {
        Err(type_) => Err(cannot_cast_jsonb_value(type_, sqltype)),
        Ok(JsonbValue::Null) => Ok(None),
        Ok(v) => Ok(Some(v)),
    }
}

/// The result of the function with the pg_proc oid `function` on the
/// number of the argument of a cast function, for a cast to the SQL type
/// `sqltype`.
fn cast_of_numeric(call: &Call<'_>, sqltype: &str, function: Oid) -> Result<Value> {
    match scalar_to_cast(call, sqltype)? {
        None => Ok(Value::Null),
        Some(JsonbValue::Numeric(ref bytes)) => with_numeric_datum(bytes, |datum| {
            call.oid_function_call(function, INVALID_OID, std::slice::from_ref(datum))
        }),
        Some(ref v) => Err(cannot_cast_jsonb_value(v.type_(), sqltype)),
    }
}

/// The pg_proc rows of the casts of a `numeric` to the other number types.
const F_NUMERIC_INT2: Oid = 1783;
const F_NUMERIC_INT4: Oid = 1744;
const F_NUMERIC_INT8: Oid = 1779;
const F_NUMERIC_FLOAT4: Oid = 1745;
const F_NUMERIC_FLOAT8: Oid = 1746;

/// `jsonb_bool(jsonb)`: the cast to `boolean`.
fn jsonb_bool(call: &Call<'_>) -> Result<Value> {
    match scalar_to_cast(call, "boolean")? {
        None => Ok(Value::Null),
        Some(JsonbValue::Bool(value)) => Ok(datum::bool(value)),
        Some(v) => Err(cannot_cast_jsonb_value(v.type_(), "boolean")),
    }
}

/// `jsonb_numeric(jsonb)`: the cast to `numeric`.
fn jsonb_numeric(call: &Call<'_>) -> Result<Value> {
    match scalar_to_cast(call, "numeric")? {
        None => Ok(Value::Null),
        // The result is a copy of the number, which is in the argument.
        Some(JsonbValue::Numeric(ref bytes)) => Ok(datum::blob(bytes.to_vec())),
        Some(v) => Err(cannot_cast_jsonb_value(v.type_(), "numeric")),
    }
}

/// `jsonb_int2(jsonb)`: the cast to `smallint`.
fn jsonb_int2(call: &Call<'_>) -> Result<Value> {
    cast_of_numeric(call, "smallint", F_NUMERIC_INT2)
}

/// `jsonb_int4(jsonb)`: the cast to `integer`.
fn jsonb_int4(call: &Call<'_>) -> Result<Value> {
    cast_of_numeric(call, "integer", F_NUMERIC_INT4)
}

/// `jsonb_int8(jsonb)`: the cast to `bigint`.
fn jsonb_int8(call: &Call<'_>) -> Result<Value> {
    cast_of_numeric(call, "bigint", F_NUMERIC_INT8)
}

/// `jsonb_float4(jsonb)`: the cast to `real`.
fn jsonb_float4(call: &Call<'_>) -> Result<Value> {
    cast_of_numeric(call, "real", F_NUMERIC_FLOAT4)
}

/// `jsonb_float8(jsonb)`: the cast to `double precision`.
fn jsonb_float8(call: &Call<'_>) -> Result<Value> {
    cast_of_numeric(call, "double precision", F_NUMERIC_FLOAT8)
}

#[cfg(test)]
mod tests {
    use super::test_values::CASES;
    use super::*;
    use crate::functions::arrayfuncs::construct_md_array;
    use crate::functions::json::tests::{
        aggregate, call_typed, error_typed, jsonb, num, t, BOOL, BPCHAR, BYTEA, CHAR, FLOAT4,
        FLOAT8, INT2, INT4, INT8, JSON, JSONB, NAME, NUMERIC, OID, PG_SHDESCRIPTION_ARRAY, RECORD,
        TEXT, UNKNOWN, VARCHAR,
    };
    use crate::functions::rowtypes::heap_form_tuple;
    use crate::functions::rowtypes::tests::{shdescription, PG_SHDESCRIPTION};
    use crate::functions::tests::{error_of, i, run};

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
            .collect()
    }

    /// `select j::jsonb::text` for each value.
    #[test]
    fn jsonb_out_writes_the_text_of_postgresql() {
        for case in CASES {
            let value = run("jsonb_in", &[t(case.input)]);
            assert_eq!(run("jsonb_out", &[value]), t(case.out), "{}", case.input);
        }
    }

    /// `select encode(jsonb_send(j::jsonb), 'hex')` for each value.
    /// `jsonb_recv` is the inverse: no SQL can call it on the reference
    /// server.
    #[test]
    fn jsonb_send_and_jsonb_recv() {
        for case in CASES {
            let value = run("jsonb_in", &[t(case.input)]);
            let bytes = hex(case.send);
            assert_eq!(
                run("jsonb_send", &[value.clone()]),
                datum::bytea(bytes.clone()),
                "{}",
                case.input
            );
            assert_eq!(run("jsonb_recv", &[datum::bytea(bytes)]), value);
        }
        assert_eq!(
            error_of("jsonb_recv", &[datum::bytea(vec![2, b'1'])]),
            ("XX000", "unsupported jsonb version number 2".to_string())
        );
        assert_eq!(
            error_of("jsonb_recv", &[datum::bytea(vec![1, b'['])]),
            ("22P02", "invalid input syntax for type json".to_string())
        );
    }

    /// `select jsonb_typeof(j::jsonb)` for each value.
    #[test]
    fn jsonb_typeof_names_the_outermost_value() {
        for case in CASES {
            let value = run("jsonb_in", &[t(case.input)]);
            assert_eq!(
                run("jsonb_typeof", &[value]),
                t(case.type_),
                "{}",
                case.input
            );
        }
    }

    /// The text of a `jsonb` is a text of the same `jsonb`.
    #[test]
    fn the_output_is_an_input_of_the_same_value() {
        for case in CASES {
            let value = run("jsonb_in", &[t(case.input)]);
            assert_eq!(run("jsonb_in", &[t(case.out)]), value, "{}", case.input);
        }
    }

    /// The text of a `jsonb` datum.
    fn out(value: Value) -> String {
        datum::get_text(&run("jsonb_out", &[value])).to_string()
    }

    fn out_typed(symbol: &str, args: &[(Oid, Value)]) -> String {
        out(call_typed(symbol, args).unwrap())
    }

    /// `select '{"a":1,}'::jsonb`, `select '"\u0000"'::jsonb` and
    /// `select '1e1000000'::jsonb`.
    #[test]
    fn jsonb_in_refuses_a_bad_text() {
        assert_eq!(
            error_of("jsonb_in", &[t("{\"a\":1,}")]),
            ("22P02", "invalid input syntax for type json".to_string())
        );
        assert_eq!(
            error_of("jsonb_in", &[t("\"\\u0000\"")]),
            ("22P05", "unsupported Unicode escape sequence".to_string())
        );
        assert_eq!(
            error_of("jsonb_in", &[t("1e1000000")]),
            ("22003", "value overflows numeric format".to_string())
        );
    }

    /// The bytes that the module documentation specifies.
    #[test]
    fn a_stored_value_has_the_documented_bytes() {
        let stored = |text: &str| datum::get_bytea(&run("jsonb_in", &[t(text)])).to_vec();
        let number = |digit: u8| [0x00, 0x80, digit, 0x00];
        let array = [
            // JB_FARRAY and 3 elements.
            &[3, 0, 0, 0x40][..],
            // The first JEntry of a container has an offset, and the others have a length.
            &[4, 0, 0, 0x90],
            &[4, 0, 0, 0x10],
            &[4, 0, 0, 0x10],
            &number(1),
            &number(2),
            &number(3),
        ]
        .concat();
        let object = [
            // JB_FOBJECT and 2 pairs.
            &[2, 0, 0, 0x20][..],
            // The keys.
            &[1, 0, 0, 0x80],
            &[1, 0, 0, 0],
            // The number, and the array of 28 bytes.
            &[4, 0, 0, 0x10],
            &[28, 0, 0, 0x50],
            b"ab",
            &number(1),
            &array,
        ]
        .concat();
        assert_eq!(stored(r#"{"a": 1, "b": [1, 2, 3]}"#), object);
        assert_eq!(object.len(), 54);
        // The sizes in the module documentation.
        assert_eq!(
            stored(&format!("[{}]", vec!["7"; 100].join(","))).len(),
            804
        );
    }

    /// `select length((repeat('[', 300) || repeat(']', 300))::jsonb::text)`
    /// is 600, and
    /// `select length((repeat('{"a":', 300) || '1' || repeat('}', 300))::jsonb::text)`
    /// is 2101. PostgreSQL fails with the same error from about 16000
    /// levels, with its `max_stack_depth` of 2MB. The limit here is lower
    /// and is not the same in each build.
    #[test]
    fn a_value_with_many_levels() {
        let run_deep = |text: String| {
            crate::functions::tests::call("jsonb_in", &[t(&text)]).map(|value| out(value).len())
        };
        let arrays = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
        assert_eq!(run_deep(arrays(300)).unwrap(), 600);
        let objects = format!("{}1{}", "{\"a\":".repeat(300), "}".repeat(300));
        assert_eq!(run_deep(objects).unwrap(), 2101);
        match run_deep(arrays(1_000_000)).unwrap_err() {
            LimboError::Dialect(error) => {
                assert_eq!(
                    (error.code, error.message.as_str()),
                    ("54001", "stack depth limit exceeded")
                );
            }
            other => panic!("{other:?}"),
        }
    }

    /// `select to_jsonb(1::int4), to_jsonb(-5::int2), ..`.
    #[test]
    fn to_jsonb_stores_a_value_of_each_category() {
        let big = format!("1{}", "0".repeat(300));
        let cases: Vec<(Oid, Value, &str)> = vec![
            (INT4, i(1), "1"),
            (INT2, i(-5), "-5"),
            (INT8, i(123456789012i64), "123456789012"),
            (NUMERIC, num("1.50"), "1.50"),
            (NUMERIC, num("NaN"), "\"NaN\""),
            (NUMERIC, num("Infinity"), "\"Infinity\""),
            (FLOAT8, datum::float8(f64::INFINITY), "\"Infinity\""),
            (FLOAT4, datum::float4(f32::NEG_INFINITY), "\"-Infinity\""),
            (FLOAT4, datum::float4(1.5), "1.5"),
            (FLOAT8, datum::float8(1e300), &big),
            (BOOL, datum::bool(true), "true"),
            (BOOL, datum::bool(false), "false"),
            (TEXT, t("a\"b\\c"), "\"a\\\"b\\\\c\""),
            (TEXT, t("tab\there\nnl\u{1}"), "\"tab\\there\\nnl\\u0001\""),
            (VARCHAR, t("x"), "\"x\""),
            (BPCHAR, t("ab  "), "\"ab  \""),
            (NAME, t("n"), "\"n\""),
            (JSON, t("{\"a\": 1, \"a\": 2}"), "{\"a\": 2}"),
            (
                JSONB,
                jsonb("{\"b\":1,\"a\":[1,2]}"),
                "{\"a\": [1, 2], \"b\": 1}",
            ),
            (JSONB, jsonb("3"), "3"),
            (JSON, t(" \"s\" "), "\"s\""),
            (BYTEA, datum::bytea(vec![0xde, 0xad]), "\"\\\\xdead\""),
            (CHAR, datum::char(b'x'), "\"x\""),
            (OID, datum::oid(10), "\"10\""),
            (TEXT, t("é"), "\"é\""),
        ];
        for (oid, value, expected) in cases {
            assert_eq!(out_typed("to_jsonb", &[(oid, value)]), expected);
        }
        let error = error_typed("to_jsonb", &[(JSON, t("{\"a\":"))]);
        assert_eq!(
            (error.code, error.message.as_str(), error.detail.as_deref()),
            (
                "22P02",
                "invalid input syntax for type json",
                Some("The input string ended unexpectedly.")
            )
        );
    }

    /// `select to_jsonb(d), to_jsonb(array[d]) from (select (1::oid, null,
    /// 'x')::pg_shdescription as d)`.
    #[test]
    fn to_jsonb_stores_a_composite_value() {
        let row = shdescription(Some(1), None, Some("x"));
        let object = "{\"objoid\": \"1\", \"classoid\": null, \"description\": \"x\"}";
        assert_eq!(
            out_typed("to_jsonb", &[(PG_SHDESCRIPTION, row.clone())]),
            object
        );
        let rows = construct_md_array(&[row], &[1], &[1], PG_SHDESCRIPTION).unwrap();
        assert_eq!(
            out_typed("to_jsonb", &[(PG_SHDESCRIPTION_ARRAY, rows)]),
            format!("[{object}]")
        );
    }

    /// The session has no columns for a `record` with this type modifier.
    /// PostgreSQL uses the cast to `json` of a type that a user created.
    #[test]
    fn to_jsonb_refuses_the_types_whose_form_is_not_here() {
        let record = heap_form_tuple(RECORD, -1, [i(0)].iter());
        assert_eq!(error_typed("to_jsonb", &[(RECORD, record)]).code, "42809");
        assert_eq!(error_typed("to_jsonb", &[(16384, i(0))]).code, "0A000");
        let error = error_typed("to_jsonb", &[(INVALID_OID, i(0))]);
        assert_eq!(
            (error.code, error.message.as_str()),
            ("22023", "could not determine input data type")
        );
    }

    /// `select jsonb_build_array(1, 'a', null, true, 1.5, '{"x":1}'::json,
    /// '[1]'::jsonb, 'NaN'::float8, '7'::jsonb, 'null'::json)` and
    /// `select jsonb_build_object('a', 1, 'b', null, 3, 'c', true, false,
    /// 1.5::numeric, 'x', 'a', '{"z": [1]}'::jsonb, 'j', '"s"'::json)`.
    #[test]
    fn jsonb_build_array_and_jsonb_build_object() {
        assert_eq!(
            out_typed(
                "jsonb_build_array",
                &[
                    (INT4, i(1)),
                    (UNKNOWN, t("a")),
                    (UNKNOWN, Value::Null),
                    (BOOL, datum::bool(true)),
                    (NUMERIC, num("1.5")),
                    (JSON, t("{\"x\":1}")),
                    (JSONB, jsonb("[1]")),
                    (FLOAT8, datum::float8(f64::NAN)),
                    (JSONB, jsonb("7")),
                    (JSON, t("null")),
                ]
            ),
            "[1, \"a\", null, true, 1.5, {\"x\": 1}, [1], \"NaN\", 7, null]"
        );
        assert_eq!(
            out_typed(
                "jsonb_build_object",
                &[
                    (UNKNOWN, t("a")),
                    (INT4, i(1)),
                    (UNKNOWN, t("b")),
                    (UNKNOWN, Value::Null),
                    (INT4, i(3)),
                    (UNKNOWN, t("c")),
                    (BOOL, datum::bool(true)),
                    (BOOL, datum::bool(false)),
                    (NUMERIC, num("1.5")),
                    (UNKNOWN, t("x")),
                    (UNKNOWN, t("a")),
                    (JSONB, jsonb("{\"z\": [1]}")),
                    (UNKNOWN, t("j")),
                    (JSON, t("\"s\"")),
                ]
            ),
            "{\"3\": \"c\", \"a\": {\"z\": [1]}, \"b\": null, \"j\": \"s\", \"1.5\": \"x\", \"true\": false}"
        );
        assert_eq!(out(run("jsonb_build_object_noargs", &[])), "{}");
        assert_eq!(out(run("jsonb_build_array_noargs", &[])), "[]");
    }

    /// `select jsonb_build_object('a')`,
    /// `jsonb_build_object('a', 1, null, 1)`,
    /// `jsonb_build_object('{"a":1}'::json, 1)`,
    /// `jsonb_build_object('[1]'::jsonb, 1)` and
    /// `jsonb_build_object('"x"'::jsonb, 1)`.
    #[test]
    fn jsonb_build_object_refuses_a_bad_key() {
        let error = error_typed("jsonb_build_object", &[(UNKNOWN, t("a"))]);
        assert_eq!(
            (error.code, error.message.as_str(), error.hint.as_deref()),
            (
                "22023",
                "argument list must have even number of elements",
                Some(
                    "The arguments of jsonb_build_object() must consist of alternating keys and values."
                )
            )
        );
        let error = error_typed(
            "jsonb_build_object",
            &[
                (UNKNOWN, t("a")),
                (INT4, i(1)),
                (UNKNOWN, Value::Null),
                (INT4, i(1)),
            ],
        );
        assert_eq!(
            (error.code, error.message.as_str()),
            ("22023", "argument 3: key must not be null")
        );
        for (oid, key) in [
            (JSON, t("{\"a\":1}")),
            (JSONB, jsonb("[1]")),
            (JSONB, jsonb("\"x\"")),
        ] {
            let error = error_typed("jsonb_build_object", &[(oid, key), (INT4, i(1))]);
            assert_eq!(
                (error.code, error.message.as_str()),
                (
                    "22023",
                    "key value must be scalar, not array, composite, or json"
                )
            );
        }
    }

    fn agg_out(transition: &str, final_function: &str, types: &[Oid], rows: &[&[Value]]) -> String {
        let (result, _) = aggregate(transition, final_function, types, rows).unwrap();
        out(result)
    }

    /// The text of the result of the final function after each row: the
    /// results of a window aggregate with `over (order by i)`.
    fn agg_running(
        transition: &str,
        final_function: &str,
        types: &[Oid],
        rows: &[&[Value]],
    ) -> Vec<String> {
        let (_, running) = aggregate(transition, final_function, types, rows).unwrap();
        running.into_iter().map(out).collect()
    }

    fn agg_error(
        transition: &str,
        final_function: &str,
        types: &[Oid],
        rows: &[&[Value]],
    ) -> (&'static str, String) {
        match aggregate(transition, final_function, types, rows).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// `select jsonb_agg(x) from (values (1),(null),(3)) v(x)` and the
    /// queries like it.
    #[test]
    fn jsonb_agg_makes_an_array() {
        let finalfn = "jsonb_agg_finalfn";
        let ints: &[&[Value]] = &[&[i(1)], &[Value::Null], &[i(3)]];
        assert_eq!(
            agg_out("jsonb_agg_transfn", finalfn, &[INT4], ints),
            "[1, null, 3]"
        );
        assert_eq!(
            agg_out("jsonb_agg_strict_transfn", finalfn, &[INT4], ints),
            "[1, 3]"
        );
        assert_eq!(
            agg_out(
                "jsonb_agg_transfn",
                finalfn,
                &[TEXT],
                &[&[t("a\"")], &[Value::Null], &[t("c")]]
            ),
            "[\"a\\\"\", null, \"c\"]"
        );
        assert_eq!(
            agg_out(
                "jsonb_agg_strict_transfn",
                finalfn,
                &[INT4],
                &[&[Value::Null]]
            ),
            "[]"
        );
        let expected = "[{\"a\": 1, \"b\": 1}, [2, [3]], null, 5, \"s\"]";
        let texts = ["{\"b\":1, \"a\":1}", "[2, [3]]", "5", "\"s\""];
        assert_eq!(
            agg_out(
                "jsonb_agg_transfn",
                finalfn,
                &[JSON],
                &[
                    &[t(texts[0])],
                    &[t(texts[1])],
                    &[Value::Null],
                    &[t(texts[2])],
                    &[t(texts[3])]
                ]
            ),
            expected
        );
        assert_eq!(
            agg_out(
                "jsonb_agg_transfn",
                finalfn,
                &[JSONB],
                &[
                    &[jsonb(texts[0])],
                    &[jsonb(texts[1])],
                    &[Value::Null],
                    &[jsonb(texts[2])],
                    &[jsonb(texts[3])]
                ]
            ),
            expected
        );
        // No rows.
        let (result, _) = aggregate("jsonb_agg_transfn", finalfn, &[INT4], &[]).unwrap();
        assert_eq!(result, Value::Null);
        // `select jsonb_agg(v) over (order by i) from (values (1,1),
        // (2,null),(3,2),(4,7)) t(i,v)`.
        assert_eq!(
            agg_running(
                "jsonb_agg_transfn",
                finalfn,
                &[INT4],
                &[&[i(1)], &[Value::Null], &[i(2)], &[i(7)]]
            ),
            ["[1]", "[1, null]", "[1, null, 2]", "[1, null, 2, 7]"]
        );
    }

    /// `select jsonb_object_agg(k, v) from (values ('a',1),('b',null),
    /// ('a',3)) t(k,v)` and the queries like it.
    #[test]
    fn jsonb_object_agg_makes_an_object() {
        let rows: &[&[Value]] = &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("a"), i(3)]];
        let unique: &[&[Value]] = &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("c"), i(3)]];
        let types = &[TEXT, INT4];
        let finalfn = "jsonb_object_agg_finalfn";
        assert_eq!(
            agg_out("jsonb_object_agg_transfn", finalfn, types, rows),
            "{\"a\": 3, \"b\": null}"
        );
        assert_eq!(
            agg_out("jsonb_object_agg_strict_transfn", finalfn, types, rows),
            "{\"a\": 3}"
        );
        assert_eq!(
            agg_out("jsonb_object_agg_unique_transfn", finalfn, types, unique),
            "{\"a\": 1, \"b\": null, \"c\": 3}"
        );
        assert_eq!(
            agg_error("jsonb_object_agg_unique_transfn", finalfn, types, rows),
            ("22030", "duplicate JSON object key value".to_string())
        );
        // The key of a pair that is not in the object is tested too.
        assert_eq!(
            agg_error(
                "jsonb_object_agg_unique_strict_transfn",
                finalfn,
                types,
                &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("b"), i(3)]]
            ),
            ("22030", "duplicate JSON object key value".to_string())
        );
        assert_eq!(
            agg_out(
                "jsonb_object_agg_unique_strict_transfn",
                finalfn,
                types,
                unique
            ),
            "{\"a\": 1, \"c\": 3}"
        );
        assert_eq!(
            agg_out(
                "jsonb_object_agg_strict_transfn",
                finalfn,
                types,
                &[&[t("b"), Value::Null]]
            ),
            "{}"
        );
        assert_eq!(
            agg_out(
                "jsonb_object_agg_transfn",
                finalfn,
                &[INT4, BOOL],
                &[&[i(1), datum::bool(true)], &[i(2), datum::bool(false)]]
            ),
            "{\"1\": true, \"2\": false}"
        );
        assert_eq!(
            agg_out(
                "jsonb_object_agg_transfn",
                finalfn,
                &[BOOL, NUMERIC],
                &[
                    &[datum::bool(true), num("1.5")],
                    &[datum::bool(false), num("2.5")]
                ]
            ),
            "{\"true\": 1.5, \"false\": 2.5}"
        );
        assert_eq!(
            agg_error(
                "jsonb_object_agg_transfn",
                finalfn,
                types,
                &[&[Value::Null, i(1)]]
            ),
            ("22023", "field name must not be null".to_string())
        );
        for (oid, key) in [(JSON, t("{}")), (JSONB, jsonb("\"x\""))] {
            assert_eq!(
                agg_error(
                    "jsonb_object_agg_transfn",
                    finalfn,
                    &[oid, INT4],
                    &[&[key, i(1)]]
                ),
                (
                    "22023",
                    "key value must be scalar, not array, composite, or json".to_string()
                )
            );
        }
        let expected =
            "{\"k1\": {\"b\": [1, {\"c\": 2}]}, \"k2\": [1, 2], \"k3\": \"s\", \"k4\": null}";
        let texts = ["{\"b\":[1,{\"c\":2}]}", "[1,2]", "\"s\"", "null"];
        assert_eq!(
            agg_out(
                "jsonb_object_agg_transfn",
                finalfn,
                &[TEXT, JSONB],
                &[
                    &[t("k1"), jsonb(texts[0])],
                    &[t("k2"), jsonb(texts[1])],
                    &[t("k3"), jsonb(texts[2])],
                    &[t("k4"), jsonb(texts[3])]
                ]
            ),
            expected
        );
        assert_eq!(
            agg_out(
                "jsonb_object_agg_transfn",
                finalfn,
                &[TEXT, JSON],
                &[
                    &[t("k1"), t(texts[0])],
                    &[t("k2"), t(texts[1])],
                    &[t("k3"), t(texts[2])],
                    &[t("k4"), t(texts[3])]
                ]
            ),
            expected
        );
    }

    /// `select jsonb_object_agg(k, v) over (order by i) from (values
    /// (1,'a',1),(2,'b',null),(3,'a',2),(4,'d',7),(5,'b',5),(6,'a',9))
    /// t(i,k,v)` and the queries like it: the final function runs after
    /// each row and does not change the state.
    #[test]
    fn the_final_function_of_jsonb_object_agg_keeps_the_state() {
        let finalfn = "jsonb_object_agg_finalfn";
        let types = &[TEXT, INT4];
        assert_eq!(
            agg_running(
                "jsonb_object_agg_transfn",
                finalfn,
                types,
                &[
                    &[t("a"), i(1)],
                    &[t("b"), Value::Null],
                    &[t("a"), i(2)],
                    &[t("d"), i(7)],
                    &[t("b"), i(5)],
                    &[t("a"), i(9)]
                ]
            ),
            [
                "{\"a\": 1}",
                "{\"a\": 1, \"b\": null}",
                "{\"a\": 2, \"b\": null}",
                "{\"a\": 2, \"b\": null, \"d\": 7}",
                "{\"a\": 2, \"b\": 5, \"d\": 7}",
                "{\"a\": 9, \"b\": 5, \"d\": 7}"
            ]
        );
        assert_eq!(
            agg_running(
                "jsonb_object_agg_strict_transfn",
                finalfn,
                types,
                &[
                    &[t("a"), i(1)],
                    &[t("b"), Value::Null],
                    &[t("c"), i(2)],
                    &[t("d"), i(7)]
                ]
            ),
            [
                "{\"a\": 1}",
                "{\"a\": 1}",
                "{\"a\": 1, \"c\": 2}",
                "{\"a\": 1, \"c\": 2, \"d\": 7}"
            ]
        );
        assert_eq!(
            agg_running(
                "jsonb_object_agg_unique_transfn",
                finalfn,
                types,
                &[
                    &[t("bb"), i(1)],
                    &[t("a"), Value::Null],
                    &[t("c"), i(2)],
                    &[t("d"), i(7)]
                ]
            ),
            [
                "{\"bb\": 1}",
                "{\"a\": null, \"bb\": 1}",
                "{\"a\": null, \"c\": 2, \"bb\": 1}",
                "{\"a\": null, \"c\": 2, \"d\": 7, \"bb\": 1}"
            ]
        );
    }

    /// `select 'true'::jsonb::bool, 'false'::jsonb::bool, ..`.
    #[test]
    fn the_casts_of_a_scalar() {
        assert_eq!(run("jsonb_bool", &[jsonb("true")]), datum::bool(true));
        assert_eq!(run("jsonb_bool", &[jsonb("false")]), datum::bool(false));
        assert_eq!(run("jsonb_numeric", &[jsonb("1.5")]), num("1.5"));
        assert_eq!(run("jsonb_int2", &[jsonb("12")]), i(12));
        assert_eq!(run("jsonb_int4", &[jsonb("12.5")]), i(13));
        assert_eq!(run("jsonb_int8", &[jsonb("-12.5")]), i(-13));
        assert_eq!(run("jsonb_float4", &[jsonb("1.5")]), datum::float4(1.5));
        assert_eq!(run("jsonb_float8", &[jsonb("1e-3")]), datum::float8(0.001));
        // A JSON null is NULL.
        for symbol in [
            "jsonb_bool",
            "jsonb_numeric",
            "jsonb_int2",
            "jsonb_int4",
            "jsonb_int8",
            "jsonb_float4",
            "jsonb_float8",
        ] {
            assert_eq!(run(symbol, &[jsonb("null")]), Value::Null, "{symbol}");
        }
    }

    /// `select '"a"'::jsonb::bool` and the queries like it.
    #[test]
    fn a_cast_refuses_a_value_of_another_type() {
        let cases = [
            (
                "jsonb_bool",
                "\"a\"",
                "cannot cast jsonb string to type boolean",
            ),
            (
                "jsonb_bool",
                "1",
                "cannot cast jsonb numeric to type boolean",
            ),
            (
                "jsonb_bool",
                "[true]",
                "cannot cast jsonb array to type boolean",
            ),
            (
                "jsonb_bool",
                "{}",
                "cannot cast jsonb object to type boolean",
            ),
            (
                "jsonb_numeric",
                "true",
                "cannot cast jsonb boolean to type numeric",
            ),
            (
                "jsonb_int2",
                "\"1\"",
                "cannot cast jsonb string to type smallint",
            ),
            (
                "jsonb_int4",
                "[]",
                "cannot cast jsonb array to type integer",
            ),
            (
                "jsonb_int8",
                "{\"a\":1}",
                "cannot cast jsonb object to type bigint",
            ),
            (
                "jsonb_float4",
                "false",
                "cannot cast jsonb boolean to type real",
            ),
            (
                "jsonb_float8",
                "\"x\"",
                "cannot cast jsonb string to type double precision",
            ),
        ];
        for (symbol, json, message) in cases {
            assert_eq!(
                error_of(symbol, &[jsonb(json)]),
                ("22023", message.to_string()),
                "{symbol} of {json}"
            );
        }
        let big = format!(
            "\"1{}\" is out of range for type double precision",
            "0".repeat(400)
        );
        let range = [
            ("jsonb_int2", "100000", "smallint out of range".to_string()),
            ("jsonb_int4", "1e10", "integer out of range".to_string()),
            ("jsonb_int8", "1e20", "bigint out of range".to_string()),
            ("jsonb_float8", "1e400", big),
            (
                "jsonb_float4",
                "1e40",
                format!("\"1{}\" is out of range for type real", "0".repeat(40)),
            ),
        ];
        for (symbol, json, message) in range {
            assert_eq!(
                error_of(symbol, &[jsonb(json)]),
                ("22003", message),
                "{symbol} of {json}"
            );
        }
    }
}
