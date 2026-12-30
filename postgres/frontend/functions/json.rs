//! Ports of `src/backend/utils/adt/json.c`: the functions of `json` that
//! read, write and make a JSON text.
//!
//! A `json` is a text value: the text that the input had. `json_in` only
//! tests that the text is JSON.
//!
//! The parser is in [jsonapi], the port of `src/common/jsonapi.c`.
//!
//! Not here:
//! - `to_json_is_immutable`, which only PostgreSQL's planner calls.
//! - `json_validate` and the parse state that finds two equal keys: only
//!   the SQL/JSON predicate `IS JSON` calls them.
//! - `JsonEncodeDateTime` for `time` and `timetz`, and its argument `tzp`:
//!   only the jsonpath executor uses them.

pub(super) mod jsonapi;

use std::collections::HashSet;

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{getarg_arraytype, ArrayElement, ArrayType};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::date::date_not_finite;
use crate::functions::datetime::{
    encode_date_only, encode_date_time, encode_special_date, encode_special_timestamp, j2date,
    timestamp_out_of_range, PgTm, DATEORDER_YMD, MAXDATELEN, POSTGRES_EPOCH_JDATE, USE_XSD_DATES,
};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_DUPLICATE_JSON_OBJECT_KEY_VALUE,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_NULL_VALUE_NOT_ALLOWED,
};
use crate::functions::jsonfuncs::{
    json_categorize_type, json_errsave_error, make_json_lex_context, pg_parse_json_or_ereport,
    JsonTypeCategory,
};
use crate::functions::lsyscache::{lookup_rowtype_tupdesc, TEXTOID, UNKNOWNOID};
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::rowtypes::{getarg_heaptupleheader, HeapTupleHeader};
use crate::functions::stack_depth::check_stack_depth;
use crate::functions::timestamp::{timestamp2tm, timestamp2tm_zone, timestamp_not_finite};
use crate::functions::varlena::enlarge_string_info;
use crate::functions::{ports, Port};
use jsonapi::{json_lex, JsonTokenType, NullSemAction};

pub(super) const PORTS: &[Port] = ports![
    json_in,
    json_out,
    json_send,
    json_recv,
    array_to_json,
    array_to_json_pretty,
    row_to_json,
    row_to_json_pretty,
    to_json,
    json_agg_transfn,
    json_agg_strict_transfn,
    json_agg_finalfn,
    json_object_agg_transfn,
    json_object_agg_strict_transfn,
    json_object_agg_unique_transfn,
    json_object_agg_unique_strict_transfn,
    json_object_agg_finalfn,
    json_build_object,
    json_build_object_noargs,
    json_build_array,
    json_build_array_noargs,
    json_object,
    json_object_two_arg,
    json_typeof,
];

/// The pg_proc rows of the output functions of the text types.
const F_TEXTOUT: Oid = 47;
const F_VARCHAROUT: Oid = 1047;
const F_BPCHAROUT: Oid = 1045;

/// `json_in(cstring)`.
fn json_in(call: &Call<'_>) -> Result<Value> {
    let json = call.cstring(0);

    // Test that the text is JSON. The stored form is the text.
    let mut lex = make_json_lex_context(json, false);
    pg_parse_json_or_ereport(&mut lex, &mut NullSemAction)?;

    Ok(datum::text(json))
}

/// `json_out(json)`.
fn json_out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.text(0)))
}

/// `json_send(json)`.
fn json_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.text(0).as_bytes().to_vec()))
}

/// `json_recv(internal)`.
fn json_recv(call: &Call<'_>) -> Result<Value> {
    let str = pq_getmsgtext(call.bytea(0))?;

    // Test that the text is JSON.
    let mut lex = make_json_lex_context(str, false);
    pg_parse_json_or_ereport(&mut lex, &mut NullSemAction)?;

    Ok(datum::text(str))
}

/// `array_to_json(anyarray)`.
fn array_to_json(call: &Call<'_>) -> Result<Value> {
    let mut result = String::new();
    array_to_json_internal(call, getarg_arraytype(call, 0), &mut result, false)?;
    Ok(datum::text(result))
}

/// `array_to_json(anyarray, bool)`: [array_to_json], with each element of
/// the first dimension on a line of its own when the second argument is
/// true.
fn array_to_json_pretty(call: &Call<'_>) -> Result<Value> {
    let use_line_feeds = call.bool(1);
    let mut result = String::new();
    array_to_json_internal(call, getarg_arraytype(call, 0), &mut result, use_line_feeds)?;
    Ok(datum::text(result))
}

/// `row_to_json(record)`.
fn row_to_json(call: &Call<'_>) -> Result<Value> {
    let mut result = String::new();
    composite_to_json(call, getarg_heaptupleheader(call, 0), &mut result, false)?;
    Ok(datum::text(result))
}

/// `row_to_json(record, bool)`: [row_to_json], with each field on a line of
/// its own when the second argument is true.
fn row_to_json_pretty(call: &Call<'_>) -> Result<Value> {
    let use_line_feeds = call.bool(1);
    let mut result = String::new();
    composite_to_json(
        call,
        getarg_heaptupleheader(call, 0),
        &mut result,
        use_line_feeds,
    )?;
    Ok(datum::text(result))
}

/// `to_json(anyelement)`.
fn to_json(call: &Call<'_>) -> Result<Value> {
    let val_type = call.arg_type(0);
    if val_type == INVALID_OID {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "could not determine input data type",
        ));
    }

    let (tcategory, outfuncoid) = json_categorize_type(call.session(), val_type, false)?;

    // `datum_to_json`.
    let mut result = String::new();
    datum_to_json_internal(
        call,
        ArrayElement::of(call.datum(0)),
        &mut result,
        tcategory,
        outfuncoid,
        false,
    )?;
    Ok(datum::text(result))
}

/// `JsonUniqueBuilderState`: the keys of the object that is made, for the
/// test that each key is there one time.
#[derive(Default)]
struct JsonUniqueBuilderState {
    /// `check`: each key that the object has, in its JSON form.
    check: HashSet<String>,
    /// `skipped_keys`: the buffer for a key whose pair is not in the
    /// object, because its value is NULL.
    skipped_keys: String,
}

impl JsonUniqueBuilderState {
    /// `json_unique_check_key`: adds `key`. Fails when it is there already.
    fn check_key(&mut self, key: String) -> Result<()> {
        if self.check.contains(&key) {
            return Err(ereport(
                ERRCODE_DUPLICATE_JSON_OBJECT_KEY_VALUE,
                format!("duplicate JSON object key value: {key}"),
            ));
        }
        self.check.insert(key);
        Ok(())
    }
}

/// `JsonAggState`: the state of the JSON aggregates.
struct JsonAggState {
    str: String,
    key_category: JsonTypeCategory,
    key_output_func: Oid,
    val_category: JsonTypeCategory,
    val_output_func: Oid,
    /// None when the aggregate does not test that the keys are unique.
    unique_check: Option<JsonUniqueBuilderState>,
}

/// `json_agg_transfn(internal, anyelement)`.
fn json_agg_transfn(call: &Call<'_>) -> Result<Value> {
    json_agg_transfn_worker(call, false)
}

/// `json_agg_strict_transfn(internal, anyelement)`.
fn json_agg_strict_transfn(call: &Call<'_>) -> Result<Value> {
    json_agg_transfn_worker(call, true)
}

/// `json_agg_transfn_worker`: adds the value of one row to the JSON array
/// of the aggregate. With `absent_on_null`, a NULL is not added.
fn json_agg_transfn_worker(call: &Call<'_>, absent_on_null: bool) -> Result<Value> {
    assert!(
        call.is_aggregate_call(),
        "json_agg_transfn called in non-aggregate context"
    );

    let first_call = call.internal::<JsonAggState>().is_none();
    if first_call {
        let arg_type = call.arg_type(1);
        if arg_type == INVALID_OID {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "could not determine input data type",
            ));
        }
        let (val_category, val_output_func) =
            json_categorize_type(call.session(), arg_type, false)?;
        call.internal_or_insert_with(|| JsonAggState {
            str: "[".to_string(),
            key_category: JsonTypeCategory::Null,
            key_output_func: INVALID_OID,
            val_category,
            val_output_func,
            unique_check: None,
        });
    }
    let mut state = call
        .internal::<JsonAggState>()
        .expect("the state of the aggregate");
    let state = &mut *state;

    if absent_on_null && call.is_null(1) {
        return Ok(Value::Null);
    }

    if state.str.len() > 1 {
        append_string_info(&mut state.str, ", ")?;
    }

    // A NULL needs no category.
    if call.is_null(1) {
        append_string_info(&mut state.str, "null")?;
        return Ok(Value::Null);
    }

    // An array or a composite that is not the first value starts on a new
    // line.
    if !first_call
        && state.str.len() > 1
        && matches!(
            state.val_category,
            JsonTypeCategory::Array | JsonTypeCategory::Composite
        )
    {
        append_string_info(&mut state.str, "\n ")?;
    }

    datum_to_json_internal(
        call,
        ArrayElement::of(call.datum(1)),
        &mut state.str,
        state.val_category,
        state.val_output_func,
        false,
    )?;

    Ok(Value::Null)
}

/// `json_agg_finalfn(internal)`.
fn json_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());

    // The result of no rows is NULL, as for most aggregates.
    let Some(state) = call.internal::<JsonAggState>() else {
        return Ok(Value::Null);
    };

    // The state with the end of the array. A final function does not change
    // the state.
    Ok(datum::text(catenate_stringinfo_string(&state.str, "]")?))
}

/// `json_object_agg_transfn(internal, "any", "any")`.
fn json_object_agg_transfn(call: &Call<'_>) -> Result<Value> {
    json_object_agg_transfn_worker(call, false, false)
}

/// `json_object_agg_strict_transfn(internal, "any", "any")`.
fn json_object_agg_strict_transfn(call: &Call<'_>) -> Result<Value> {
    json_object_agg_transfn_worker(call, true, false)
}

/// `json_object_agg_unique_transfn(internal, "any", "any")`.
fn json_object_agg_unique_transfn(call: &Call<'_>) -> Result<Value> {
    json_object_agg_transfn_worker(call, false, true)
}

/// `json_object_agg_unique_strict_transfn(internal, "any", "any")`.
fn json_object_agg_unique_strict_transfn(call: &Call<'_>) -> Result<Value> {
    json_object_agg_transfn_worker(call, true, true)
}

/// `json_object_agg_transfn_worker`: adds the key and the value of one row
/// to the JSON object of the aggregate. With `absent_on_null`, a pair
/// whose value is NULL is not added. With `unique_keys`, two equal keys are
/// an error.
fn json_object_agg_transfn_worker(
    call: &Call<'_>,
    absent_on_null: bool,
    unique_keys: bool,
) -> Result<Value> {
    assert!(
        call.is_aggregate_call(),
        "json_object_agg_transfn called in non-aggregate context"
    );

    if call.internal::<JsonAggState>().is_none() {
        let category_of_argument = |n: usize| {
            let arg_type = call.arg_type(n);
            if arg_type == INVALID_OID {
                return Err(ereport(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!("could not determine data type for argument {n}"),
                ));
            }
            json_categorize_type(call.session(), arg_type, false)
        };
        let (key_category, key_output_func) = category_of_argument(1)?;
        let (val_category, val_output_func) = category_of_argument(2)?;
        call.internal_or_insert_with(|| JsonAggState {
            str: "{ ".to_string(),
            key_category,
            key_output_func,
            val_category,
            val_output_func,
            unique_check: unique_keys.then(JsonUniqueBuilderState::default),
        });
    }
    let mut state = call
        .internal::<JsonAggState>()
        .expect("the state of the aggregate");
    let state = &mut *state;

    // The arguments have the type "any", so the parser does not convert a
    // literal of the type unknown. `unknownout` writes such a value.

    if call.is_null(1) {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "null value not allowed for object key",
        ));
    }

    // With `absent_on_null`, a pair whose value is NULL is not in the
    // object. Its key is still tested when the keys must be unique: the key
    // goes to a buffer that is not kept.
    let skip = absent_on_null && call.is_null(2);
    if skip && !unique_keys {
        return Ok(Value::Null);
    }
    let out = match (&mut state.unique_check, skip) {
        (Some(unique_check), true) => {
            unique_check.skipped_keys.clear();
            &mut unique_check.skipped_keys
        }
        _ => {
            // A comma before each pair but the first, which is after the
            // first text "{ ".
            if state.str.len() > 2 {
                append_string_info(&mut state.str, ", ")?;
            }
            &mut state.str
        }
    };

    let key_offset = out.len();
    datum_to_json_internal(
        call,
        ArrayElement::of(call.datum(1)),
        out,
        state.key_category,
        state.key_output_func,
        true,
    )?;

    if unique_keys {
        let key = out[key_offset..].to_string();
        state
            .unique_check
            .as_mut()
            .expect("the aggregate tests its keys")
            .check_key(key)?;

        if skip {
            return Ok(Value::Null);
        }
    }

    append_string_info(&mut state.str, " : ")?;

    datum_to_json_internal(
        call,
        ArrayElement::of(call.datum(2)),
        &mut state.str,
        state.val_category,
        state.val_output_func,
        false,
    )?;

    Ok(Value::Null)
}

/// `json_object_agg_finalfn(internal)`.
fn json_object_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());

    // The result of no rows is NULL, as for most aggregates.
    let Some(state) = call.internal::<JsonAggState>() else {
        return Ok(Value::Null);
    };

    // The state with the end of the object.
    Ok(datum::text(catenate_stringinfo_string(&state.str, " }")?))
}

/// `catenate_stringinfo_string`: the text of `buffer` and then `addon`. A
/// final function of an aggregate does not change the state, so it does
/// not add to the buffer.
fn catenate_stringinfo_string(buffer: &str, addon: &str) -> Result<String> {
    let mut result = String::with_capacity(buffer.len() + addon.len());
    result.push_str(buffer);
    append_string_info(&mut result, addon)?;
    Ok(result)
}

/// `json_build_object_worker`: the JSON object whose keys and values are
/// `args`, a key and then its value. With `absent_on_null`, a pair whose
/// value is NULL is not in the object. With `unique_keys`, two equal keys
/// are an error.
fn json_build_object_worker(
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
        .hint("The arguments of json_build_object() must consist of alternating keys and values.")
        .into());
    }

    let mut result = String::from("{");
    let mut sep = "";
    let mut unique_check = unique_keys.then(JsonUniqueBuilderState::default);

    for pair in args.chunks_exact(2) {
        let (key, value) = (&pair[0], &pair[1]);

        // With `absent_on_null`, a pair whose value is NULL is not in the
        // object. Its key is still tested when the keys must be unique.
        let skip = absent_on_null && value.value.is_null();
        if skip && !unique_keys {
            continue;
        }
        let out = match (&mut unique_check, skip) {
            (Some(unique_check), true) => {
                unique_check.skipped_keys.clear();
                &mut unique_check.skipped_keys
            }
            _ => {
                append_string_info(&mut result, sep)?;
                sep = ", ";
                &mut result
            }
        };

        if key.value.is_null() {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "null value not allowed for object key",
            ));
        }

        let key_offset = out.len();
        add_json(call, key.value, out, key.type_oid, true)?;

        if unique_keys {
            let key = out[key_offset..].to_string();
            unique_check
                .as_mut()
                .expect("the function tests its keys")
                .check_key(key)?;

            if skip {
                continue;
            }
        }

        append_string_info(&mut result, " : ")?;

        add_json(call, value.value, &mut result, value.type_oid, false)?;
    }

    append_string_info(&mut result, "}")?;

    Ok(datum::text(result))
}

/// `json_build_object(VARIADIC "any")`.
fn json_build_object(call: &Call<'_>) -> Result<Value> {
    let Some(args) = extract_variadic_args(call)? else {
        return Ok(Value::Null);
    };
    json_build_object_worker(call, &args, false, false)
}

/// `json_build_object()`.
fn json_build_object_noargs(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::text("{}"))
}

/// `json_build_array_worker`: the JSON array whose elements are `args`.
/// With `absent_on_null`, a NULL is not in the array.
fn json_build_array_worker(
    call: &Call<'_>,
    args: &[VariadicArg<'_>],
    absent_on_null: bool,
) -> Result<Value> {
    let mut result = String::from("[");
    let mut sep = "";

    for arg in args {
        if absent_on_null && arg.value.is_null() {
            continue;
        }

        append_string_info(&mut result, sep)?;
        sep = ", ";
        add_json(call, arg.value, &mut result, arg.type_oid, false)?;
    }

    append_string_info(&mut result, "]")?;

    Ok(datum::text(result))
}

/// `json_build_array(VARIADIC "any")`.
fn json_build_array(call: &Call<'_>) -> Result<Value> {
    let Some(args) = extract_variadic_args(call)? else {
        return Ok(Value::Null);
    };
    json_build_array_worker(call, &args, false)
}

/// `json_build_array()`.
fn json_build_array_noargs(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::text("[]"))
}

/// `add_json`: adds the JSON text of `val`, which has the type `val_type`,
/// to `result`. A caller that writes many values of one type finds the
/// category of the type one time and calls [datum_to_json_internal].
fn add_json(
    call: &Call<'_>,
    val: ArrayElement<'_>,
    result: &mut String,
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
        json_categorize_type(call.session(), val_type, false)?
    };

    datum_to_json_internal(call, val, result, tcategory, outfuncoid, key_scalar)
}

/// `datum_to_json_internal`: adds the JSON text of `val` to `result`.
///
/// `tcategory` and `outfuncoid` are from [json_categorize_type]. They are
/// not read when `val` is NULL.
///
/// With `key_scalar`, the value is a key of an object: its type must be
/// one that a key can have, and its text is in quotes.
fn datum_to_json_internal(
    call: &Call<'_>,
    val: ArrayElement<'_>,
    result: &mut String,
    tcategory: JsonTypeCategory,
    outfuncoid: Oid,
    key_scalar: bool,
) -> Result<()> {
    let _depth = check_stack_depth()?;

    // A caller does not give a NULL key.
    assert!(!(key_scalar && val.is_null()));

    if val.is_null() {
        return append_string_info(result, "null");
    }

    if key_scalar
        && matches!(
            tcategory,
            JsonTypeCategory::Array | JsonTypeCategory::Composite | JsonTypeCategory::Json
        )
    {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "key value must be scalar, not array, composite, or json",
        ));
    }

    let output = |function: Oid| -> Result<Value> {
        call.oid_function_call(function, INVALID_OID, &[val.to_value()])
    };

    match tcategory {
        JsonTypeCategory::Array => {
            array_to_json_internal(call, ArrayType::from_bytes(val.blob()), result, false)
        }
        JsonTypeCategory::Composite => {
            composite_to_json(call, HeapTupleHeader::from_bytes(val.blob()), result, false)
        }
        JsonTypeCategory::Bool => {
            let text = if val.integer() != 0 { "true" } else { "false" };
            if key_scalar {
                append_string_info(result, "\"")?;
            }
            append_string_info(result, text)?;
            if key_scalar {
                append_string_info(result, "\"")?;
            }
            Ok(())
        }
        JsonTypeCategory::Numeric => {
            let output = output(outfuncoid)?;
            let outputstr = datum::get_text(&output);

            // A value that is not a key has no quotes when it is a number
            // of JSON: not "Infinity", "-Infinity" or "NaN". The text is
            // the output of a number type, so the first characters tell.
            let bytes = outputstr.as_bytes();
            let digit = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_digit);
            if !key_scalar && (digit(0) || (bytes.first() == Some(&b'-') && digit(1))) {
                append_string_info(result, outputstr)
            } else {
                append_string_info(result, "\"")?;
                append_string_info(result, outputstr)?;
                append_string_info(result, "\"")
            }
        }
        JsonTypeCategory::Date | JsonTypeCategory::Timestamp | JsonTypeCategory::Timestamptz => {
            append_string_info(result, "\"")?;
            append_string_info(result, &json_encode_date_time(call, val, tcategory)?)?;
            append_string_info(result, "\"")
        }
        JsonTypeCategory::Json => {
            // The output of JSON and of JSONB has its escapes already.
            let output = output(outfuncoid)?;
            append_string_info(result, datum::get_text(&output))
        }
        JsonTypeCategory::Null | JsonTypeCategory::Jsonb | JsonTypeCategory::Other => {
            // The text types need no call of their output function.
            if outfuncoid == F_TEXTOUT || outfuncoid == F_VARCHAROUT || outfuncoid == F_BPCHAROUT {
                escape_json_with_len(result, val.text())
            } else {
                let output = output(outfuncoid)?;
                escape_json(result, datum::get_text(&output))
            }
        }
    }
}

/// `JsonEncodeDateTime`: the text of a `date`, a `timestamp` or a
/// `timestamptz` in the form of ISO 8601 that XML Schema has. The setting
/// `DateStyle` does not change it.
pub(super) fn json_encode_date_time(
    call: &Call<'_>,
    value: ArrayElement<'_>,
    tcategory: JsonTypeCategory,
) -> Result<String> {
    // The order of the fields of a date is fixed in this style.
    let (style, order) = (USE_XSD_DATES, DATEORDER_YMD);
    let mut buf = String::with_capacity(MAXDATELEN + 1);

    if tcategory == JsonTypeCategory::Date {
        let date = i32::try_from(value.integer()).expect("a date datum");
        if date_not_finite(date) {
            return Ok(encode_special_date(date).to_string());
        }
        let (tm_year, tm_mon, tm_mday) = j2date(date.wrapping_add(POSTGRES_EPOCH_JDATE));
        let tm = PgTm {
            tm_year,
            tm_mon,
            tm_mday,
            ..PgTm::default()
        };
        encode_date_only(&tm, style, order, &mut buf);
        return Ok(buf);
    }

    let timestamp = value.integer();
    if timestamp_not_finite(timestamp) {
        return Ok(encode_special_timestamp(timestamp).to_string());
    }
    if tcategory == JsonTypeCategory::Timestamp {
        let (mut tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
        encode_date_time(&mut tm, fsec, false, 0, None, style, order, &mut buf);
    } else {
        assert!(tcategory == JsonTypeCategory::Timestamptz);
        let zone = call.session().time_zone();
        let (mut tm, fsec, tz, tzn) =
            timestamp2tm_zone(timestamp, zone.zone()).ok_or_else(timestamp_out_of_range)?;
        encode_date_time(&mut tm, fsec, true, tz, Some(tzn), style, order, &mut buf);
    }
    Ok(buf)
}

/// `array_to_json_internal`: adds the JSON text of the array `v` to
/// `result`. With `use_line_feeds`, each element of the first dimension is
/// on a line of its own.
fn array_to_json_internal(
    call: &Call<'_>,
    v: ArrayType<'_>,
    result: &mut String,
    use_line_feeds: bool,
) -> Result<()> {
    if v.nitems() == 0 {
        return append_string_info(result, "[]");
    }

    let (tcategory, outfuncoid) = json_categorize_type(call.session(), v.elemtype(), false)?;

    array_dim_to_json(
        call,
        result,
        v.dims(),
        &mut v.iter(),
        tcategory,
        outfuncoid,
        use_line_feeds,
    )
}

/// `array_dim_to_json`: adds one array of the first dimension of `dims`.
/// `vals` gives the elements of the whole value in the order of storage,
/// from the first one that is not written yet.
fn array_dim_to_json<'a>(
    call: &Call<'_>,
    result: &mut String,
    dims: &[i32],
    vals: &mut impl Iterator<Item = ArrayElement<'a>>,
    tcategory: JsonTypeCategory,
    outfuncoid: Oid,
    use_line_feeds: bool,
) -> Result<()> {
    let (dim, inner_dims) = dims.split_first().expect("a dimension");
    let sep = if use_line_feeds { ",\n " } else { "," };

    append_string_info(result, "[")?;

    for i in 0..*dim {
        if i > 0 {
            append_string_info(result, sep)?;
        }

        if inner_dims.is_empty() {
            let val = vals.next().expect("an element for each position");
            datum_to_json_internal(call, val, result, tcategory, outfuncoid, false)?;
        } else {
            // The arrays of the other dimensions are on one line.
            array_dim_to_json(call, result, inner_dims, vals, tcategory, outfuncoid, false)?;
        }
    }

    append_string_info(result, "]")
}

/// `composite_to_json`: adds the JSON object of the composite value
/// `composite` to `result`: a key for each column of its type. With
/// `use_line_feeds`, each key is on a line of its own.
fn composite_to_json(
    call: &Call<'_>,
    composite: HeapTupleHeader<'_>,
    result: &mut String,
    use_line_feeds: bool,
) -> Result<()> {
    let sep = if use_line_feeds { ",\n " } else { "," };

    // Extract rowtype info and find a tupdesc.
    let tupdesc = lookup_rowtype_tupdesc(call.session(), composite.type_id(), composite.typmod())?;
    let values = composite.fields();

    append_string_info(result, "{")?;

    let mut needsep = false;
    for (i, att) in tupdesc.iter().enumerate() {
        if att.attisdropped {
            continue;
        }

        if needsep {
            append_string_info(result, sep)?;
        }
        needsep = true;

        escape_json(result, &att.attname)?;
        append_string_info(result, ":")?;

        // heap_getattr: an attribute after the last field is NULL.
        let val = values.get(i).copied().unwrap_or(ArrayElement::Null);

        let (tcategory, outfuncoid) = if val.is_null() {
            (JsonTypeCategory::Null, INVALID_OID)
        } else {
            json_categorize_type(call.session(), att.atttypid, false)?
        };

        datum_to_json_internal(call, val, result, tcategory, outfuncoid, false)?;
    }

    append_string_info(result, "}")
}

/// One argument of a call with a `VARIADIC "any"` parameter.
pub(super) struct VariadicArg<'a> {
    pub(super) value: ArrayElement<'a>,
    pub(super) type_oid: Oid,
}

/// `extract_variadic_args` of `src/backend/utils/fmgr/funcapi.c`, with
/// `convert_unknown` set: the arguments of the call, each with its type, or
/// the elements of the array of a `VARIADIC` call. None when that array is
/// NULL.
pub(super) fn extract_variadic_args<'a>(call: &Call<'a>) -> Result<Option<Vec<VariadicArg<'a>>>> {
    if call.variadic() {
        assert!(call.nargs() == 1);

        if call.is_null(0) {
            return Ok(None);
        }

        let array_in = getarg_arraytype(call, 0);
        let type_oid = array_in.elemtype();
        let args = array_in
            .iter()
            .map(|value| VariadicArg { value, type_oid })
            .collect();
        return Ok(Some(args));
    }

    let nargs = call.nargs();
    assert!(nargs > 0);
    let mut args = Vec::with_capacity(nargs);

    for i in 0..nargs {
        let mut type_oid = call.arg_type(i);

        // A literal of the type unknown is a text. An unknown is a text
        // value here, so only the type changes.
        // FIXME(pg-fn-expr): PostgreSQL does this only when the argument is
        // a constant (`get_fn_expr_arg_stable`), and fails for an unknown
        // that is not. A call does not tell here whether an argument is a
        // constant. An accessor of `Call` that tells it replaces this.
        if type_oid == UNKNOWNOID {
            type_oid = TEXTOID;
        }

        if type_oid == INVALID_OID {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("could not determine data type for argument {}", i + 1),
            ));
        }

        args.push(VariadicArg {
            value: ArrayElement::of(call.datum(i)),
            type_oid,
        });
    }

    Ok(Some(args))
}

/// `json_object(text[])`: the JSON object whose keys and values are the
/// elements of the array, a key and then its value.
fn json_object(call: &Call<'_>) -> Result<Value> {
    let in_array = getarg_arraytype(call, 0);
    check_pairs_array(in_array)?;
    let mut elements = in_array.iter();
    let pairs = std::iter::from_fn(|| Some((elements.next()?, elements.next()?)));
    json_object_of_pairs(pairs)
}

/// `json_object(text[], text[])`: the JSON object whose keys are the
/// elements of the first array and whose values are the elements of the
/// second.
fn json_object_two_arg(call: &Call<'_>) -> Result<Value> {
    let key_array = getarg_arraytype(call, 0);
    let val_array = getarg_arraytype(call, 1);
    check_key_and_value_arrays(key_array, val_array)?;
    json_object_of_pairs(key_array.iter().zip(val_array.iter()))
}

/// The test that `json_object(text[])` and `jsonb_object(text[])` make of
/// their array: it is a list of keys and values, or a table of two columns.
pub(super) fn check_pairs_array(in_array: ArrayType<'_>) -> Result<()> {
    let message = match in_array.dims() {
        [] => return Ok(()),
        [n] if n % 2 != 0 => "array must have even number of elements",
        [_] => return Ok(()),
        [_, columns] if *columns != 2 => "array must have two columns",
        [_, _] => return Ok(()),
        _ => "wrong number of array subscripts",
    };
    Err(ereport(ERRCODE_ARRAY_SUBSCRIPT_ERROR, message))
}

/// The test that `json_object(text[], text[])` and
/// `jsonb_object(text[], text[])` make of their arrays: each has one
/// dimension, and the arrays have the same number of elements.
pub(super) fn check_key_and_value_arrays(
    key_array: ArrayType<'_>,
    val_array: ArrayType<'_>,
) -> Result<()> {
    let nkdims = key_array.ndim();
    if nkdims > 1 || nkdims != val_array.ndim() {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "wrong number of array subscripts",
        ));
    }
    if key_array.nitems() != val_array.nitems() {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "mismatched array dimensions",
        ));
    }
    Ok(())
}

/// The part that [json_object] and [json_object_two_arg] have in common:
/// the JSON object of the texts `pairs`, each a key and its value.
fn json_object_of_pairs<'a>(
    pairs: impl Iterator<Item = (ArrayElement<'a>, ArrayElement<'a>)>,
) -> Result<Value> {
    let mut result = String::from("{");

    for (i, (key, val)) in pairs.enumerate() {
        if key.is_null() {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "null value not allowed for object key",
            ));
        }

        if i > 0 {
            append_string_info(&mut result, ", ")?;
        }
        escape_json_with_len(&mut result, key.text())?;
        append_string_info(&mut result, " : ")?;
        if val.is_null() {
            append_string_info(&mut result, "null")?;
        } else {
            escape_json_with_len(&mut result, val.text())?;
        }
    }

    append_string_info(&mut result, "}")?;

    Ok(datum::text(result))
}

/// `escape_json`: adds `str` to `buf` as a JSON string, in quotes and with
/// escapes.
fn escape_json(buf: &mut String, str: &str) -> Result<()> {
    escape_json_with_len(buf, str)
}

/// `escape_json_with_len` and `escape_json_text`: [escape_json] for a text
/// whose length the caller has. PostgreSQL has two functions because the
/// first one reads to the NUL at the end of a C string.
pub(super) fn escape_json_with_len(buf: &mut String, str: &str) -> Result<()> {
    // The quotes and the text, when it needs no escape.
    enlarge_string_info(buf.len(), str.len() + 2)?;

    buf.push('"');
    // Add the characters before each character that needs an escape in one
    // step.
    let mut copypos = 0;
    for (i, &c) in str.as_bytes().iter().enumerate() {
        if c >= b' ' && c != b'"' && c != b'\\' {
            continue;
        }
        buf.push_str(&str[copypos..i]);
        copypos = i + 1;
        // `escape_json_char`.
        match c {
            0x08 => buf.push_str("\\b"),
            0x0c => buf.push_str("\\f"),
            b'\n' => buf.push_str("\\n"),
            b'\r' => buf.push_str("\\r"),
            b'\t' => buf.push_str("\\t"),
            b'"' => buf.push_str("\\\""),
            b'\\' => buf.push_str("\\\\"),
            _ => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                buf.push_str("\\u00");
                buf.push(char::from(HEX[usize::from(c >> 4)]));
                buf.push(char::from(HEX[usize::from(c & 0xf)]));
            }
        }
    }
    append_string_info(buf, &str[copypos..])?;
    append_string_info(buf, "\"")
}

/// `appendStringInfoString`: adds `text` to `buf`. Fails when the buffer
/// would be larger than a buffer of PostgreSQL can be.
pub(super) fn append_string_info(buf: &mut String, text: &str) -> Result<()> {
    enlarge_string_info(buf.len(), text.len())?;
    buf.push_str(text);
    Ok(())
}

/// `json_typeof(json)`: the type of the outermost JSON value, as a text.
fn json_typeof(call: &Call<'_>) -> Result<Value> {
    let json = call.text(0);

    // The first token tells the type.
    let mut lex = make_json_lex_context(json, false);
    if let Err(error) = json_lex(&mut lex) {
        return Err(json_errsave_error(error, &lex));
    }

    let type_ = match lex.token_type {
        JsonTokenType::ObjectStart => "object",
        JsonTokenType::ArrayStart => "array",
        JsonTokenType::String => "string",
        JsonTokenType::Number => "number",
        JsonTokenType::True | JsonTokenType::False => "boolean",
        JsonTokenType::Null => "null",
        other => panic!("unexpected json token: {other:?}"),
    };

    Ok(datum::text(type_))
}

#[cfg(test)]
mod test_values;

#[cfg(test)]
pub(super) mod tests {
    use std::cell::RefCell;

    use turso_core::{DialectError, LimboError};
    use turso_pg_catalog::PgType;

    use super::test_values::{ARRAYS, DATETIMES, OBJECTS, OBJECTS_OF_TWO_ARRAYS, VARIADIC};
    use super::*;
    use crate::functions::arrayfuncs::construct_md_array;
    use crate::functions::arrayfuncs::tests::{array, ints};
    use crate::functions::jsonfuncs::tests::assert_value;
    use crate::functions::numeric::numeric_in_internal;
    use crate::functions::rowtypes::heap_form_tuple;
    use crate::functions::rowtypes::tests::{shdescription, PG_SHDESCRIPTION};
    use crate::functions::tests::{call, error_of, i, row_of, run};
    use crate::functions::{oid_function_call, FixedSession, Internal, Site};

    pub(in crate::functions) const BOOL: Oid = 16;
    pub(in crate::functions) const BYTEA: Oid = 17;
    pub(in crate::functions) const CHAR: Oid = 18;
    pub(in crate::functions) const NAME: Oid = 19;
    pub(in crate::functions) const INT8: Oid = 20;
    pub(in crate::functions) const INT2: Oid = 21;
    pub(in crate::functions) const INT4: Oid = 23;
    pub(in crate::functions) const TEXT: Oid = 25;
    pub(in crate::functions) const OID: Oid = 26;
    pub(in crate::functions) const JSON: Oid = 114;
    pub(in crate::functions) const FLOAT4: Oid = 700;
    pub(in crate::functions) const FLOAT8: Oid = 701;
    pub(in crate::functions) const UNKNOWN: Oid = 705;
    const INT4ARRAY: Oid = 1007;
    pub(in crate::functions) const BPCHAR: Oid = 1042;
    pub(in crate::functions) const VARCHAR: Oid = 1043;
    const DATE: Oid = 1082;
    pub(in crate::functions) const NUMERIC: Oid = 1700;
    pub(in crate::functions) const RECORD: Oid = 2249;
    pub(in crate::functions) const JSONB: Oid = 3802;
    /// The array type of the row type of pg_shdescription.
    pub(in crate::functions) const PG_SHDESCRIPTION_ARRAY: Oid = 10061;

    pub(in crate::functions) fn t(value: &str) -> Value {
        datum::text(value)
    }

    pub(in crate::functions) fn num(value: &str) -> Value {
        numeric_in_internal(value, -1).unwrap()
    }

    pub(in crate::functions) fn jsonb(value: &str) -> Value {
        run("jsonb_in", &[t(value)])
    }

    /// The result of the port of `symbol` on arguments that have types.
    pub(in crate::functions) fn call_typed(symbol: &str, args: &[(Oid, Value)]) -> Result<Value> {
        let site = Site {
            arg_types: args.iter().map(|(oid, _)| *oid).collect(),
            ..Site::DIRECT
        };
        let values: Vec<Value> = args.iter().map(|(_, value)| value.clone()).collect();
        oid_function_call(row_of(symbol).oid, &site, &FixedSession::default(), &values)
    }

    /// The text of the result of the port of `symbol`.
    fn text_of(symbol: &str, args: &[(Oid, Value)]) -> String {
        datum::get_text(&call_typed(symbol, args).unwrap()).to_string()
    }

    /// The error of the port of `symbol`.
    pub(in crate::functions) fn error_typed(symbol: &str, args: &[(Oid, Value)]) -> DialectError {
        match call_typed(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => *error,
            other => panic!("{other:?}"),
        }
    }

    /// The result of the aggregate with the transition function
    /// `transition` and the final function `final_function` on `rows`,
    /// whose columns have the types `types`. The final function runs after
    /// each row too, as for a window aggregate, and the results of those
    /// calls are in the second part of the result.
    pub(in crate::functions) fn aggregate(
        transition: &str,
        final_function: &str,
        types: &[Oid],
        rows: &[&[Value]],
    ) -> Result<(Value, Vec<Value>)> {
        let session = FixedSession::default();
        let mut arg_types = vec![INVALID_OID];
        arg_types.extend_from_slice(types);
        let site = Site {
            arg_types,
            ..Site::DIRECT
        };
        let state: RefCell<Internal> = RefCell::new(None);
        let transition_row = row_of(transition);
        let port = crate::functions::implementation(transition_row.oid).unwrap();
        let final_row = row_of(final_function);
        let final_port = crate::functions::implementation(final_row.oid).unwrap();
        let final_args = [Value::Null];
        let finish = || final_port(&Call::new(&site, &session, &final_args).in_aggregate(&state));
        let mut running = Vec::new();
        for row in rows {
            let mut args = vec![Value::Null];
            args.extend(row.iter().cloned());
            let call = Call::new(&site, &session, &args).in_aggregate(&state);
            assert_eq!(port(&call)?, Value::Null);
            running.push(finish()?);
        }
        Ok((finish()?, running))
    }

    fn agg_text(
        transition: &str,
        final_function: &str,
        types: &[Oid],
        rows: &[&[Value]],
    ) -> String {
        let (result, _) = aggregate(transition, final_function, types, rows).unwrap();
        datum::get_text(&result).to_string()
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

    /// `json_in` keeps the text, with its white space.
    #[test]
    fn json_in_keeps_the_text() {
        for text in [
            " {\"a\" : [1, \"é\"]} ",
            "\"\\ud83d\"",
            "\"\\u0000\"",
            "1e5",
            "-0.5E-3",
            "[]",
            "\t\n\r null",
        ] {
            assert_eq!(run("json_in", &[t(text)]), t(text));
            assert_eq!(run("json_out", &[t(text)]), t(text));
        }
        assert_eq!(
            error_of("json_in", &[t("{\"a\":1,}")]),
            ("22P02", "invalid input syntax for type json".to_string())
        );
    }

    /// `select encode(json_send(' {"a" : [1, "é"]} '), 'hex')` gives the
    /// bytes. `json_recv` is the inverse: no SQL can call it on the
    /// reference server.
    #[test]
    fn json_send_and_json_recv() {
        let bytes = vec![
            0x20, 0x7b, 0x22, 0x61, 0x22, 0x20, 0x3a, 0x20, 0x5b, 0x31, 0x2c, 0x20, 0x22, 0xc3,
            0xa9, 0x22, 0x5d, 0x7d, 0x20,
        ];
        let text = " {\"a\" : [1, \"é\"]} ";
        assert_eq!(run("json_send", &[t(text)]), datum::bytea(bytes.clone()));
        assert_eq!(run("json_recv", &[datum::bytea(bytes)]), t(text));
        assert_eq!(
            error_of("json_recv", &[datum::bytea(b"{\"a\":}".to_vec())]),
            ("22P02", "invalid input syntax for type json".to_string())
        );
        assert_eq!(
            error_of("json_recv", &[datum::bytea(vec![0xff])]).0,
            "22021"
        );
    }

    /// `select json_typeof(j::json)`.
    #[test]
    fn json_typeof_names_the_first_token() {
        for (json, type_) in [
            ("{\"a\":1}", "object"),
            ("[1]", "array"),
            ("\"s\"", "string"),
            ("1.5", "number"),
            ("true", "boolean"),
            ("false", "boolean"),
            ("null", "null"),
            ("  [  ]", "array"),
        ] {
            assert_eq!(run("json_typeof", &[t(json)]), t(type_), "{json}");
        }
        assert_eq!(
            error_of("json_typeof", &[t("nul")]),
            ("22P02", "invalid input syntax for type json".to_string())
        );
    }

    /// `select to_json(1::int4), to_json(-5::int2), ..`.
    #[test]
    fn to_json_writes_a_value_of_each_category() {
        let cases: Vec<(Oid, Value, &str)> = vec![
            (INT4, i(1), "1"),
            (INT2, i(-5), "-5"),
            (INT8, i(123456789012i64), "123456789012"),
            (NUMERIC, num("1.50"), "1.50"),
            (NUMERIC, num("NaN"), "\"NaN\""),
            (FLOAT8, datum::float8(f64::INFINITY), "\"Infinity\""),
            (FLOAT4, datum::float4(f32::NEG_INFINITY), "\"-Infinity\""),
            (FLOAT4, datum::float4(1.5), "1.5"),
            (FLOAT8, datum::float8(1e300), "1e+300"),
            (BOOL, datum::bool(true), "true"),
            (BOOL, datum::bool(false), "false"),
            (TEXT, t("a\"b\\c"), "\"a\\\"b\\\\c\""),
            (TEXT, t("tab\there\nnl\u{1}"), "\"tab\\there\\nnl\\u0001\""),
            (VARCHAR, t("x"), "\"x\""),
            (BPCHAR, t("ab  "), "\"ab  \""),
            (NAME, t("n"), "\"n\""),
            (JSON, t("{\"a\": 1}"), "{\"a\": 1}"),
            (
                JSONB,
                jsonb("{\"b\":1,\"a\":[1,2]}"),
                "{\"a\": [1, 2], \"b\": 1}",
            ),
            (BYTEA, datum::bytea(vec![0xde, 0xad]), "\"\\\\xdead\""),
            (CHAR, datum::char(b'x'), "\"x\""),
            (OID, datum::oid(10), "\"10\""),
            (TEXT, t("é"), "\"é\""),
        ];
        for (oid, value, expected) in cases {
            assert_eq!(text_of("to_json", &[(oid, value)]), expected);
        }
    }

    /// `select row_to_json(d), row_to_json(d, true), to_json(d),
    /// to_json(array[d]) from (select (1::oid, 2::oid, 'a "b"
    /// c')::pg_shdescription as d)`, and the same with `(1::oid, null,
    /// null)`.
    #[test]
    fn row_to_json_and_to_json_write_a_composite_value() {
        let row = shdescription(Some(1), Some(2), Some("a \"b\" c"));
        let object = "{\"objoid\":\"1\",\"classoid\":\"2\",\"description\":\"a \\\"b\\\" c\"}";
        assert_eq!(
            text_of("row_to_json", &[(PG_SHDESCRIPTION, row.clone())]),
            object
        );
        assert_eq!(
            text_of(
                "row_to_json_pretty",
                &[(PG_SHDESCRIPTION, row.clone()), (BOOL, datum::bool(false))]
            ),
            object
        );
        assert_eq!(
            text_of(
                "row_to_json_pretty",
                &[(PG_SHDESCRIPTION, row.clone()), (BOOL, datum::bool(true))]
            ),
            "{\"objoid\":\"1\",\n \"classoid\":\"2\",\n \"description\":\"a \\\"b\\\" c\"}"
        );
        assert_eq!(
            text_of("to_json", &[(PG_SHDESCRIPTION, row.clone())]),
            object
        );
        let rows = construct_md_array(&[row], &[1], &[1], PG_SHDESCRIPTION).unwrap();
        assert_eq!(
            text_of("to_json", &[(PG_SHDESCRIPTION_ARRAY, rows)]),
            format!("[{object}]")
        );
        let nulls = shdescription(Some(1), None, None);
        assert_eq!(
            text_of("row_to_json", &[(PG_SHDESCRIPTION, nulls)]),
            "{\"objoid\":\"1\",\"classoid\":null,\"description\":null}"
        );
    }

    /// The session has no columns for a `record` with this type modifier.
    /// PostgreSQL uses the cast to `json` of a type that a user created.
    #[test]
    fn to_json_refuses_the_types_whose_form_is_not_here() {
        let record = heap_form_tuple(RECORD, -1, [i(0)].iter());
        let error = error_typed("to_json", &[(RECORD, record)]);
        assert_eq!(
            (error.code, error.message.as_str()),
            ("42809", "record type has not been registered")
        );
        // A type that is not built-in.
        assert_eq!(error_typed("to_json", &[(16384, i(0))]).code, "0A000");
        let error = error_typed("to_json", &[(INVALID_OID, i(0))]);
        assert_eq!(
            (error.code, error.message.as_str()),
            ("22023", "could not determine input data type")
        );
    }

    /// `select json_build_array(1, 'a', null, true, 1.5, '{"x":1}'::json,
    /// '[1]'::jsonb, 'NaN'::float8)` and
    /// `select json_build_object('a', 1, 'b', null, 3, 'c', true, false,
    /// 1.5::numeric, 'x')`.
    #[test]
    fn json_build_array_and_json_build_object() {
        assert_eq!(
            text_of(
                "json_build_array",
                &[
                    (INT4, i(1)),
                    (UNKNOWN, t("a")),
                    (UNKNOWN, Value::Null),
                    (BOOL, datum::bool(true)),
                    (NUMERIC, num("1.5")),
                    (JSON, t("{\"x\":1}")),
                    (JSONB, jsonb("[1]")),
                    (FLOAT8, datum::float8(f64::NAN)),
                ]
            ),
            "[1, \"a\", null, true, 1.5, {\"x\":1}, [1], \"NaN\"]"
        );
        assert_eq!(
            text_of(
                "json_build_object",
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
                ]
            ),
            "{\"a\" : 1, \"b\" : null, \"3\" : \"c\", \"true\" : false, \"1.5\" : \"x\"}"
        );
        assert_eq!(run("json_build_object_noargs", &[]), t("{}"));
        assert_eq!(run("json_build_array_noargs", &[]), t("[]"));
    }

    /// `select json_build_object('a')`, `json_build_object(null, 1)`,
    /// `json_build_object('{"a":1}'::json, 1)` and
    /// `json_build_object('[1]'::jsonb, 1)`.
    #[test]
    fn json_build_object_refuses_a_bad_key() {
        let error = error_typed("json_build_object", &[(UNKNOWN, t("a"))]);
        assert_eq!(
            (error.code, error.message.as_str(), error.hint.as_deref()),
            (
                "22023",
                "argument list must have even number of elements",
                Some(
                    "The arguments of json_build_object() must consist of alternating keys and values."
                )
            )
        );
        let error = error_typed("json_build_object", &[(UNKNOWN, Value::Null), (INT4, i(1))]);
        assert_eq!(
            (error.code, error.message.as_str()),
            ("22004", "null value not allowed for object key")
        );
        for (oid, key) in [(JSON, t("{\"a\":1}")), (JSONB, jsonb("[1]"))] {
            let error = error_typed("json_build_object", &[(oid, key), (INT4, i(1))]);
            assert_eq!(
                (error.code, error.message.as_str()),
                (
                    "22023",
                    "key value must be scalar, not array, composite, or json"
                )
            );
        }
        let error = error_typed("json_build_array", &[(INT4, i(1)), (INVALID_OID, i(1))]);
        assert_eq!(
            (error.code, error.message.as_str()),
            ("22023", "could not determine data type for argument 2")
        );
    }

    /// The value of the type `type_oid` that the text `text` is.
    fn input(type_oid: Oid, text: &str, session: &FixedSession) -> Value {
        let type_ = PgType::by_oid(type_oid).unwrap();
        let typioparam = if type_.typelem == INVALID_OID {
            type_oid
        } else {
            type_.typelem
        };
        let args = [
            datum::cstring(text),
            datum::oid(typioparam),
            datum::int32(-1),
        ];
        oid_function_call(type_.typinput, &Site::DIRECT, session, &args).unwrap()
    }

    /// Compares `to_json`, `array_to_json` with line feeds and `to_jsonb`
    /// on the array of each type with the reference server.
    #[test]
    fn an_array_of_each_type() {
        // The queries had these settings.
        let session = FixedSession::default()
            .set("TimeZone", "America/New_York")
            .set("DateStyle", "SQL, DMY");
        for (element_type, text, expected) in ARRAYS {
            let array_type = PgType::by_oid(*element_type).unwrap().typarray;
            let array = input(array_type, text, &session);
            let site = Site {
                arg_types: vec![array_type, BOOL],
                ..Site::DIRECT
            };
            let run = |symbol: &str, args: &[Value]| {
                oid_function_call(row_of(symbol).oid, &site, &session, args)
            };
            let what = format!("{text} of the type {element_type}");
            let to_json = run("to_json", &[array.clone()]);
            assert_value(to_json, &expected[0], &what);
            assert_value(run("array_to_json", &[array.clone()]), &expected[0], &what);
            for (use_line_feeds, expected) in [(false, &expected[0]), (true, &expected[1])] {
                let args = [array.clone(), datum::bool(use_line_feeds)];
                assert_value(run("array_to_json_pretty", &args), expected, &what);
            }
            assert_value(run("to_jsonb", &[array]), &expected[2], &what);
        }
    }

    /// Compares `to_json`, `to_jsonb` and a key of `jsonb_build_object` on
    /// dates and timestamps with the reference server.
    #[test]
    fn a_date_and_a_timestamp() {
        for (type_oid, text, time_zone, date_style, expected) in DATETIMES {
            let session = FixedSession::default()
                .set("TimeZone", time_zone)
                .set("DateStyle", date_style);
            let site = Site {
                arg_types: vec![*type_oid, INT4],
                ..Site::DIRECT
            };
            let run = |symbol: &str, args: &[Value]| {
                oid_function_call(row_of(symbol).oid, &site, &session, args)
            };
            let what = format!("{text} of the type {type_oid} in {time_zone}, {date_style}");
            let value = input(*type_oid, text, &session);
            assert_value(run("to_json", &[value.clone()]), &expected[0], &what);
            assert_value(run("to_jsonb", &[value.clone()]), &expected[1], &what);
            let object = run("jsonb_build_object", &[value, i(1)]);
            assert_value(object, &expected[2], &what);
        }
    }

    /// Compares `json_object` and `jsonb_object` on arrays with the
    /// reference server.
    #[test]
    fn json_object_of_arrays() {
        for (text, expected) in OBJECTS {
            let args = [array(text, TEXT)];
            assert_value(call("json_object", &args), &expected[0], text);
            assert_value(call("jsonb_object", &args), &expected[1], text);
        }
        for (keys, values, expected) in OBJECTS_OF_TWO_ARRAYS {
            let args = [array(keys, TEXT), array(values, TEXT)];
            let what = format!("{keys}, {values}");
            assert_value(call("json_object_two_arg", &args), &expected[0], &what);
            assert_value(call("jsonb_object_two_arg", &args), &expected[1], &what);
        }
    }

    /// Compares the functions with a `VARIADIC "any"` parameter on arrays
    /// with the reference server. `select json_build_array(variadic
    /// null::text[])` and the queries like it are NULL.
    #[test]
    fn a_variadic_array() {
        let symbols = [
            "json_build_array",
            "json_build_object",
            "jsonb_build_array",
            "jsonb_build_object",
        ];
        let session = FixedSession::default();
        let run = |symbol: &str, element_type: Oid, array: Value| {
            let site = Site {
                arg_types: vec![PgType::by_oid(element_type).unwrap().typarray],
                variadic: true,
                ..Site::DIRECT
            };
            oid_function_call(row_of(symbol).oid, &site, &session, &[array])
        };
        for (element_type, text, expected) in VARIADIC {
            for (symbol, expected) in symbols.iter().zip(expected) {
                let result = run(symbol, *element_type, array(text, *element_type));
                assert_value(result, expected, &format!("{symbol}({text})"));
            }
        }
        for symbol in symbols {
            assert_eq!(run(symbol, TEXT, Value::Null).unwrap(), Value::Null);
        }
    }

    /// `select json_agg(x) from (values ('{1,2}'::int[]),(null),('{3}'))
    /// v(x)`, and the same for `jsonb_agg` and for `json_object_agg` with
    /// dates as keys. `json_agg` starts a new line before an array.
    #[test]
    fn an_aggregate_of_arrays_and_dates() {
        let arrays: &[&[Value]] = &[&[ints("{1,2}")], &[Value::Null], &[ints("{3}")]];
        assert_eq!(
            agg_text("json_agg_transfn", "json_agg_finalfn", &[INT4ARRAY], arrays),
            "[[1,2], null, \n [3]]"
        );
        let (result, _) = aggregate(
            "jsonb_agg_transfn",
            "jsonb_agg_finalfn",
            &[INT4ARRAY],
            arrays,
        )
        .unwrap();
        assert_eq!(run("jsonb_out", &[result]), t("[[1, 2], null, [3]]"));

        let session = FixedSession::default();
        let date = |text: &str| input(DATE, text, &session);
        let pairs: &[&[Value]] = &[
            &[date("2020-01-01"), ints("{1,2}")],
            &[date("2020-01-02"), Value::Null],
        ];
        let types = &[DATE, INT4ARRAY];
        assert_eq!(
            agg_text(
                "json_object_agg_transfn",
                "json_object_agg_finalfn",
                types,
                pairs
            ),
            "{ \"2020-01-01\" : [1,2], \"2020-01-02\" : null }"
        );
        // An array is not a key.
        let args = [(INT4ARRAY, ints("{1}")), (INT4, i(1))];
        let error = error_typed("json_build_object", &args);
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                "22023",
                "key value must be scalar, not array, composite, or json"
            )
        );
    }

    /// `select json_agg(x) from (values (1),(null),(3)) v(x)` and the
    /// queries like it.
    #[test]
    fn json_agg_makes_an_array() {
        let ints: &[&[Value]] = &[&[i(1)], &[Value::Null], &[i(3)]];
        assert_eq!(
            agg_text("json_agg_transfn", "json_agg_finalfn", &[INT4], ints),
            "[1, null, 3]"
        );
        assert_eq!(
            agg_text("json_agg_strict_transfn", "json_agg_finalfn", &[INT4], ints),
            "[1, 3]"
        );
        assert_eq!(
            agg_text(
                "json_agg_transfn",
                "json_agg_finalfn",
                &[TEXT],
                &[&[t("a\"")], &[Value::Null], &[t("c")]]
            ),
            "[\"a\\\"\", null, \"c\"]"
        );
        assert_eq!(
            agg_text(
                "json_agg_strict_transfn",
                "json_agg_finalfn",
                &[INT4],
                &[&[Value::Null]]
            ),
            "[]"
        );
        assert_eq!(
            agg_text(
                "json_agg_transfn",
                "json_agg_finalfn",
                &[JSON],
                &[&[t("{\"a\":1}")], &[t("[2]")], &[Value::Null]]
            ),
            "[{\"a\":1}, [2], null]"
        );
        // No rows.
        let (result, _) = aggregate("json_agg_transfn", "json_agg_finalfn", &[INT4], &[]).unwrap();
        assert_eq!(result, Value::Null);
        // The final function does not change the state.
        let (_, running) =
            aggregate("json_agg_transfn", "json_agg_finalfn", &[INT4], ints).unwrap();
        assert_eq!(running, vec![t("[1]"), t("[1, null]"), t("[1, null, 3]")]);
    }

    /// `select json_object_agg(k, v) from (values ('a',1),('b',null),
    /// ('a',3)) t(k,v)` and the queries like it.
    #[test]
    fn json_object_agg_makes_an_object() {
        let rows: &[&[Value]] = &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("a"), i(3)]];
        let unique: &[&[Value]] = &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("c"), i(3)]];
        let types = &[TEXT, INT4];
        let finalfn = "json_object_agg_finalfn";
        assert_eq!(
            agg_text("json_object_agg_transfn", finalfn, types, rows),
            "{ \"a\" : 1, \"b\" : null, \"a\" : 3 }"
        );
        assert_eq!(
            agg_text("json_object_agg_strict_transfn", finalfn, types, rows),
            "{ \"a\" : 1, \"a\" : 3 }"
        );
        assert_eq!(
            agg_text("json_object_agg_unique_transfn", finalfn, types, unique),
            "{ \"a\" : 1, \"b\" : null, \"c\" : 3 }"
        );
        assert_eq!(
            agg_error("json_object_agg_unique_transfn", finalfn, types, rows),
            (
                "22030",
                "duplicate JSON object key value: \"a\"".to_string()
            )
        );
        // The key of a pair that is not in the object is tested too.
        assert_eq!(
            agg_error(
                "json_object_agg_unique_strict_transfn",
                finalfn,
                types,
                &[&[t("a"), i(1)], &[t("b"), Value::Null], &[t("b"), i(3)]]
            ),
            (
                "22030",
                "duplicate JSON object key value: \"b\"".to_string()
            )
        );
        assert_eq!(
            agg_text(
                "json_object_agg_unique_strict_transfn",
                finalfn,
                types,
                unique
            ),
            "{ \"a\" : 1, \"c\" : 3 }"
        );
        assert_eq!(
            agg_text(
                "json_object_agg_strict_transfn",
                finalfn,
                types,
                &[&[t("b"), Value::Null]]
            ),
            "{  }"
        );
        assert_eq!(
            agg_text(
                "json_object_agg_transfn",
                finalfn,
                &[INT4, BOOL],
                &[&[i(1), datum::bool(true)], &[i(2), datum::bool(false)]]
            ),
            "{ \"1\" : true, \"2\" : false }"
        );
        assert_eq!(
            agg_text(
                "json_object_agg_transfn",
                finalfn,
                &[BOOL, NUMERIC],
                &[
                    &[datum::bool(true), num("1.5")],
                    &[datum::bool(false), num("2.5")]
                ]
            ),
            "{ \"true\" : 1.5, \"false\" : 2.5 }"
        );
        assert_eq!(
            agg_error(
                "json_object_agg_transfn",
                finalfn,
                types,
                &[&[Value::Null, i(1)]]
            ),
            ("22004", "null value not allowed for object key".to_string())
        );
        assert_eq!(
            agg_error(
                "json_object_agg_transfn",
                finalfn,
                &[JSON, INT4],
                &[&[t("{}"), i(1)]]
            ),
            (
                "22023",
                "key value must be scalar, not array, composite, or json".to_string()
            )
        );
        assert_eq!(
            agg_error(
                "json_object_agg_transfn",
                finalfn,
                &[TEXT, INVALID_OID],
                &[&[t("a"), i(1)]]
            ),
            (
                "22023",
                "could not determine data type for argument 2".to_string()
            )
        );
    }
}
