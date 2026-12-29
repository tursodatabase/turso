//! Ports of `src/backend/utils/adt/jsonfuncs.c`: the functions that read
//! and change a `json` or a `jsonb` value.
//!
//! Not here:
//! - `jsonb_set_element`, with `push_null_elements`, `push_path` and the
//!   bits `JB_PATH_FILL_GAPS` and `JB_PATH_CONSISTENT_POSITION` of
//!   `setPath`: only the subscripting handler of `jsonb` (`jsonbsubs.c`)
//!   uses them.
//! - `iterate_jsonb_values`, `iterate_json_values`,
//!   `transform_jsonb_string_values`, `transform_json_string_values` and
//!   `parse_jsonb_index_flags`: only the functions of full text search call
//!   them.
//! - `json_get_first_token`: only the SQL/JSON predicate `IS JSON` calls
//!   it.
//!
//! Not done:
//! - `json_populate_record`, `jsonb_populate_record`,
//!   `jsonb_populate_record_valid`, `json_populate_recordset`,
//!   `jsonb_populate_recordset` and `json_populate_type`: they need the form
//!   of a composite value. `json_to_record` and its family run only in
//!   FROM, where the row is the columns of the scan.
//! - `populate_array` and `populate_domain`: a column of an array type with
//!   a JSON array, or of a domain type, is refused.

use std::collections::HashMap;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{getarg_arraytype, ArrayType};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::domains::domain_check_input;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_UNTRANSLATABLE_CHARACTER,
};
use crate::functions::json::jsonapi::{
    json_count_array_elements, json_errdetail, make_json_lex_context_cstring_len, pg_parse_json,
    JsonLexContext, JsonParseErrorType, JsonSemAction, JsonTokenType,
};
use crate::functions::json::{append_string_info, escape_json_with_len};
use crate::functions::jsonb::jsonb_util::{
    get_ith_jsonb_value_from_container, get_key_json_value_from_container, jsonb_iterator_init,
    jsonb_iterator_next, jsonb_str, jsonb_value_to_jsonb, numeric_text, JsonbContainer,
    JsonbIterator, JsonbIteratorToken, JsonbValue,
};
use crate::functions::jsonb::{
    get_jsonb, jsonb_datum, jsonb_to_cstring, jsonb_to_cstring_indent, JsonbInState,
};
use crate::functions::lsyscache::{
    get_base_type, get_base_type_and_typmod, get_type_input_info, get_type_io_data, get_typtype,
    type_is_array, type_is_rowtype, FmgrInfo, IOFuncSelector, ANYARRAYOID, ANYCOMPATIBLEARRAYOID,
    BOOLOID, DATEOID, FLOAT4OID, FLOAT8OID, INT2OID, INT4OID, INT8OID, JSONOID, NUMERICOID,
    RECORDARRAYOID, RECORDOID, TIMESTAMPOID, TIMESTAMPTZOID, TYPTYPE_COMPOSITE, TYPTYPE_DOMAIN,
};
use crate::functions::session::Session;
use crate::functions::stack_depth::check_stack_depth;
use crate::functions::varlena::NAMEDATALEN;
use crate::functions::{ports, Port, ResultColumn, Rows};

pub(super) const PORTS: &[Port] = ports![
    json_object_field,
    jsonb_object_field,
    json_object_field_text,
    jsonb_object_field_text,
    json_array_element,
    jsonb_array_element,
    json_array_element_text,
    jsonb_array_element_text,
    json_extract_path,
    json_extract_path_text,
    jsonb_extract_path,
    jsonb_extract_path_text,
    json_array_length,
    jsonb_array_length,
    json_strip_nulls,
    jsonb_strip_nulls,
    jsonb_pretty,
    jsonb_concat,
    jsonb_delete,
    jsonb_delete_array,
    jsonb_delete_idx,
    jsonb_set,
    jsonb_set_lax,
    jsonb_delete_path,
    jsonb_insert,
    ; set:
    jsonb_object_keys,
    json_object_keys,
    json_each,
    jsonb_each,
    json_each_text,
    jsonb_each_text,
    jsonb_array_elements,
    jsonb_array_elements_text,
    json_array_elements,
    json_array_elements_text,
    json_to_recordset,
    jsonb_to_recordset,
    ; row:
    json_to_record,
    jsonb_to_record,
];

/// `jsonb_object_keys(jsonb)`: one row for each key of the outermost
/// object.
fn jsonb_object_keys(call: &Call<'_>) -> Result<Rows> {
    let jb = get_jsonb(call.datum(0));

    if jb.is_scalar() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot call jsonb_object_keys on a scalar",
        ));
    } else if jb.is_array() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot call jsonb_object_keys on an array",
        ));
    }

    let mut result = Vec::with_capacity(jb.size() as usize);
    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;
    let mut skip_nested = false;
    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
        if r == JsonbIteratorToken::Done {
            break;
        }
        skip_nested = true;

        if r == JsonbIteratorToken::Key {
            result.push(vec![datum::text(jsonb_str(v.as_string()))]);
        }
    }

    Ok(rows(result))
}

/// `json_object_keys(json)`: one row for each key of the outermost object.
/// A key that the text has two times gives two rows.
fn json_object_keys(call: &Call<'_>) -> Result<Rows> {
    let mut lex = make_json_lex_context(call.text(0), true);
    let mut state = OkeysState { result: Vec::new() };
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(rows(state.result))
}

/// `OkeysState`: the rows of [json_object_keys].
struct OkeysState {
    result: Vec<Vec<Value>>,
}

impl JsonSemAction for OkeysState {
    /// `okeys_object_field_start`.
    fn object_field_start(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        // Only the keys of the outermost object.
        if lex.lex_level != 1 {
            return Ok(());
        }
        let fname = fname.take().expect("the lexer keeps the text of a string");
        self.result.push(vec![datum::text(fname)]);
        Ok(())
    }

    /// `okeys_array_start`.
    fn array_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot call json_object_keys on an array",
            ));
        }
        Ok(())
    }

    /// `okeys_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        _token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot call json_object_keys on a scalar",
            ));
        }
        Ok(())
    }
}

/// `json_object_field(json, text)`, the operator `->`: the value of a key
/// of an object, or NULL.
fn json_object_field(call: &Call<'_>) -> Result<Value> {
    let fname = [call.text(1)];
    let result = get_worker(call.text(0), Some(&fname), None, 1, false)?;
    Ok(result.map_or(Value::Null, datum::text))
}

/// `jsonb_object_field(jsonb, text)`, the operator `->`.
fn jsonb_object_field(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let key = call.text(1);

    if !jb.is_object() {
        return Ok(Value::Null);
    }

    match get_key_json_value_from_container(jb, key.as_bytes()) {
        Some(v) => Ok(jsonb_datum(jsonb_value_to_jsonb(&v)?)),
        None => Ok(Value::Null),
    }
}

/// `json_object_field_text(json, text)`, the operator `->>`: the value of
/// a key of an object as a text, or NULL. A string is without its quotes
/// and escapes, and a JSON null is NULL.
fn json_object_field_text(call: &Call<'_>) -> Result<Value> {
    let fname = [call.text(1)];
    let result = get_worker(call.text(0), Some(&fname), None, 1, true)?;
    Ok(result.map_or(Value::Null, datum::text))
}

/// `jsonb_object_field_text(jsonb, text)`, the operator `->>`.
fn jsonb_object_field_text(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let key = call.text(1);

    if !jb.is_object() {
        return Ok(Value::Null);
    }

    match get_key_json_value_from_container(jb, key.as_bytes()) {
        Some(v) => Ok(jsonb_value_as_text(&v)?.map_or(Value::Null, datum::text)),
        None => Ok(Value::Null),
    }
}

/// `json_array_element(json, int4)`, the operator `->`: an element of an
/// array, or NULL. A negative index counts from the end.
fn json_array_element(call: &Call<'_>) -> Result<Value> {
    let element = vec![call.int32(1)];
    let result = get_worker(call.text(0), None, Some(element), 1, false)?;
    Ok(result.map_or(Value::Null, datum::text))
}

/// `jsonb_array_element(jsonb, int4)`, the operator `->`.
fn jsonb_array_element(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    match jsonb_element_at(jb, call.int32(1)) {
        Some(v) => Ok(jsonb_datum(jsonb_value_to_jsonb(&v)?)),
        None => Ok(Value::Null),
    }
}

/// `json_array_element_text(json, int4)`, the operator `->>`.
fn json_array_element_text(call: &Call<'_>) -> Result<Value> {
    let element = vec![call.int32(1)];
    let result = get_worker(call.text(0), None, Some(element), 1, true)?;
    Ok(result.map_or(Value::Null, datum::text))
}

/// `jsonb_array_element_text(jsonb, int4)`, the operator `->>`.
fn jsonb_array_element_text(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    match jsonb_element_at(jb, call.int32(1)) {
        Some(v) => Ok(jsonb_value_as_text(&v)?.map_or(Value::Null, datum::text)),
        None => Ok(Value::Null),
    }
}

/// The part that `jsonb_array_element` and `jsonb_array_element_text` have
/// in common: the element `element` of the array `jb`, or None. A negative
/// index counts from the end.
fn jsonb_element_at(jb: JsonbContainer<'_>, element: i32) -> Option<JsonbValue<'_>> {
    if !jb.is_array() {
        return None;
    }

    let index = if element < 0 {
        let nelements = jb.size();
        if element.unsigned_abs() > nelements {
            return None;
        }
        nelements - element.unsigned_abs()
    } else {
        element.unsigned_abs()
    };

    get_ith_jsonb_value_from_container(jb, index)
}

/// `json_extract_path(json, VARIADIC text[])`, the operator `#>`: the
/// value at the end of a path of keys and indexes, or NULL.
fn json_extract_path(call: &Call<'_>) -> Result<Value> {
    get_path_all(call, false)
}

/// `json_extract_path_text(json, VARIADIC text[])`, the operator `#>>`:
/// [json_extract_path] with the value as a text.
fn json_extract_path_text(call: &Call<'_>) -> Result<Value> {
    get_path_all(call, true)
}

/// `get_path_all`.
fn get_path_all(call: &Call<'_>, as_text: bool) -> Result<Value> {
    let path = getarg_arraytype(call, 1);

    // A path with a NULL element matches nothing.
    if path.contains_nulls() {
        return Ok(Value::Null);
    }

    let tpath = texts(path);

    // An element of the path that is the text of an integer can also be
    // the index of an element of an array. `i32::MIN` is for an element
    // that is no such text.
    let ipath = tpath
        .iter()
        .map(|elem| strtoint_whole(elem).unwrap_or(i32::MIN))
        .collect();

    let result = get_worker(
        call.text(0),
        Some(&tpath),
        Some(ipath),
        tpath.len(),
        as_text,
    )?;
    Ok(result.map_or(Value::Null, datum::text))
}

/// `deconstruct_array_builtin` of a `text[]` that has no NULL element.
fn texts(array: ArrayType<'_>) -> Vec<&str> {
    array.iter().map(|elem| elem.text()).collect()
}

/// `get_worker`: the work of the functions that take a part of a `json`.
///
/// `tpath` has the keys to look for in objects, and `ipath` has the
/// indexes to look for in arrays. Each is None or has `npath` elements.
/// With `normalize_results`, the result is a text: a string is without its
/// quotes and escapes, and a JSON null is NULL.
///
/// The result is None when the value has no such part.
fn get_worker(
    json: &str,
    tpath: Option<&[&str]>,
    ipath: Option<Vec<i32>>,
    npath: usize,
    normalize_results: bool,
) -> Result<Option<String>> {
    let mut lex = make_json_lex_context(json, true);
    let mut pathok = vec![false; npath];
    if npath > 0 {
        pathok[0] = true;
    }
    let mut state = GetState {
        tresult: None,
        result_start: None,
        normalize_results,
        next_scalar: false,
        npath,
        path_names: tpath,
        path_indexes: ipath,
        pathok,
        array_cur_index: vec![0; npath],
    };

    pg_parse_json_or_ereport(&mut lex, &mut state)?;

    Ok(state.tresult)
}

/// `GetState`: the state of [get_worker].
struct GetState<'p> {
    tresult: Option<String>,
    /// The offset of the start of the result in the input.
    result_start: Option<usize>,
    normalize_results: bool,
    next_scalar: bool,
    /// The length of each of the vectors of the path.
    npath: usize,
    /// The keys to look for.
    path_names: Option<&'p [&'p str]>,
    /// The indexes to look for.
    path_indexes: Option<Vec<i32>>,
    /// Whether the path matches down to each depth.
    pathok: Vec<bool>,
    /// The index of the current element of the array at each depth.
    array_cur_index: Vec<i32>,
}

impl GetState<'_> {
    /// Whether the key `fname` at the depth `lex_level` is on the path.
    /// `get_object_field_start` and `get_object_field_end` make this test.
    fn field_is_on_path(&self, lex_level: usize, fname: Option<&str>) -> bool {
        let Some(path_names) = self.path_names else {
            return false;
        };
        lex_level <= self.npath
            && self.pathok[lex_level - 1]
            && fname == Some(path_names[lex_level - 1])
    }

    /// Whether the current element of the array at the depth `lex_level`
    /// is on the path. `get_array_element_start` and
    /// `get_array_element_end` make this test.
    fn element_is_on_path(&self, lex_level: usize) -> bool {
        let Some(path_indexes) = &self.path_indexes else {
            return false;
        };
        lex_level <= self.npath
            && self.pathok[lex_level - 1]
            && self.array_cur_index[lex_level - 1] == path_indexes[lex_level - 1]
    }

    /// The part of `get_object_field_start` and `get_array_element_start`
    /// for the value at the end of the path: notes where the value starts.
    fn result_starts(&mut self, lex: &JsonLexContext<'_>) {
        // This value replaces a value that matched before.
        self.tresult = None;
        self.result_start = None;

        if self.normalize_results && lex.token_type == JsonTokenType::String {
            // `scalar` sets the result, which is the text without escapes.
            self.next_scalar = true;
        } else {
            self.result_start = Some(lex.token_start());
        }
    }

    /// The part of `get_object_field_end` and `get_array_element_end` for
    /// the value at the end of the path: takes the text of the value.
    fn result_ends(&mut self, lex: &JsonLexContext<'_>, isnull: bool) {
        // For a string as a text, `scalar` did the work.
        let Some(start) = self.result_start.take() else {
            return;
        };
        // A JSON null as a text is NULL.
        self.tresult = if isnull && self.normalize_results {
            None
        } else {
            Some(lex.text_before_token(start).to_string())
        };
    }
}

impl JsonSemAction for GetState<'_> {
    /// `get_object_start`.
    fn object_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 && self.npath == 0 {
            // An empty path gives the whole object. Its text ends at the
            // end of the object.
            self.result_start = Some(lex.token_start());
        }
        Ok(())
    }

    /// `get_object_end`.
    fn object_end(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 && self.npath == 0 {
            let start = self.result_start.expect("the start of the object");
            self.tresult = Some(lex.text_before_token(start).to_string());
        }
        Ok(())
    }

    /// `get_object_field_start`.
    fn object_field_start(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        let lex_level = lex.lex_level as usize;
        if self.field_is_on_path(lex_level, fname.as_deref()) {
            if lex_level < self.npath {
                // Not at the end of the path.
                self.pathok[lex_level] = true;
            } else {
                self.result_starts(lex);
            }
        }
        Ok(())
    }

    /// `get_object_field_end`.
    fn object_field_end(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: Option<&str>,
        isnull: bool,
    ) -> Result<()> {
        let lex_level = lex.lex_level as usize;
        if self.field_is_on_path(lex_level, fname) {
            if lex_level < self.npath {
                // The key is done.
                self.pathok[lex_level] = false;
            } else {
                self.result_ends(lex, isnull);
            }
        }
        Ok(())
    }

    /// `get_array_start`.
    fn array_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        let lex_level = lex.lex_level as usize;

        if lex_level < self.npath {
            // PostgreSQL has this action only with indexes or with an
            // empty path.
            let Some(path_indexes) = &mut self.path_indexes else {
                return Ok(());
            };

            // No element of this array was seen.
            self.array_cur_index[lex_level] = -1;

            // `i32::MIN` is the index that matches nothing.
            let index = path_indexes[lex_level];
            if index < 0 && index != i32::MIN {
                // A negative index counts from the end.
                let nelements = json_count_array_elements(lex)
                    .map_err(|error| json_errsave_error(error, lex))?;
                if -index <= nelements {
                    path_indexes[lex_level] = index + nelements;
                }
            }
        } else if lex_level == 0 && self.npath == 0 {
            // An empty path gives the whole array. Its text ends at the
            // end of the array.
            self.result_start = Some(lex.token_start());
        }
        Ok(())
    }

    /// `get_array_end`.
    fn array_end(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 && self.npath == 0 {
            let start = self.result_start.expect("the start of the array");
            self.tresult = Some(lex.text_before_token(start).to_string());
        }
        Ok(())
    }

    /// `get_array_element_start`.
    fn array_element_start(&mut self, lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        // PostgreSQL has this action only with indexes.
        if self.path_indexes.is_none() {
            return Ok(());
        }
        let lex_level = lex.lex_level as usize;

        if lex_level <= self.npath {
            self.array_cur_index[lex_level - 1] += 1;
        }

        if self.element_is_on_path(lex_level) {
            if lex_level < self.npath {
                // Not at the end of the path.
                self.pathok[lex_level] = true;
            } else {
                self.result_starts(lex);
            }
        }
        Ok(())
    }

    /// `get_array_element_end`.
    fn array_element_end(&mut self, lex: &JsonLexContext<'_>, isnull: bool) -> Result<()> {
        let lex_level = lex.lex_level as usize;
        if self.element_is_on_path(lex_level) {
            if lex_level < self.npath {
                // The element is done.
                self.pathok[lex_level] = false;
            } else {
                self.result_ends(lex, isnull);
            }
        }
        Ok(())
    }

    /// `get_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        token: Option<String>,
        tokentype: JsonTokenType,
    ) -> Result<()> {
        // An empty path and a value that is one scalar.
        if lex.lex_level == 0 && self.npath == 0 {
            if self.normalize_results && tokentype == JsonTokenType::String {
                // The text without escapes.
                self.next_scalar = true;
            } else if self.normalize_results && tokentype == JsonTokenType::Null {
                self.tresult = None;
            } else {
                // The input to the end of the scalar. The white space
                // before the scalar is a part of the result.
                self.tresult = Some(lex.text_before_token(0).to_string());
            }
        }

        if self.next_scalar {
            self.tresult = token;
            // The next scalar must not replace the result.
            self.next_scalar = false;
        }
        Ok(())
    }

    fn has_object_field(&self) -> bool {
        self.path_names.is_some()
    }
}

/// `jsonb_extract_path(jsonb, VARIADIC text[])`, the operator `#>`.
fn jsonb_extract_path(call: &Call<'_>) -> Result<Value> {
    get_jsonb_path_all(call, false)
}

/// `jsonb_extract_path_text(jsonb, VARIADIC text[])`, the operator `#>>`.
fn jsonb_extract_path_text(call: &Call<'_>) -> Result<Value> {
    get_jsonb_path_all(call, true)
}

/// `get_jsonb_path_all`.
fn get_jsonb_path_all(call: &Call<'_>, as_text: bool) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let path = getarg_arraytype(call, 1);

    // A path with a NULL element matches nothing.
    if path.contains_nulls() {
        return Ok(Value::Null);
    }

    Ok(jsonb_get_element(jb, &texts(path), as_text)?.unwrap_or(Value::Null))
}

/// `jsonb_get_element`: the part of `jb` at the path `path`, as a `jsonb`
/// datum or, with `as_text`, as a text datum. The result is None for NULL.
fn jsonb_get_element(
    jb: JsonbContainer<'_>,
    path: &[&str],
    as_text: bool,
) -> Result<Option<Value>> {
    let mut container = jb;
    let mut jbvp = None;
    let mut have_object = false;
    let mut have_array = false;

    // Whether the value is an object, an array or a scalar.
    if jb.is_object() {
        have_object = true;
    } else if jb.is_array() && !jb.is_scalar() {
        have_array = true;
    } else {
        assert!(jb.is_array() && jb.is_scalar());
        // The scalar is the result of an empty path.
        if path.is_empty() {
            jbvp = get_ith_jsonb_value_from_container(container, 0);
        }
    }

    // An empty path gives the whole value. A scalar is already in `jbvp`,
    // and the code after the loop writes it.
    if path.is_empty() && jbvp.is_none() {
        if as_text {
            let mut out = String::new();
            jsonb_to_cstring(&mut out, container, jb.as_bytes().len())?;
            return Ok(Some(datum::text(out)));
        }
        return Ok(Some(jsonb_datum(jb.as_bytes().to_vec())));
    }

    for (i, subscr) in path.iter().enumerate() {
        if have_object {
            jbvp = get_key_json_value_from_container(container, subscr.as_bytes());
        } else if have_array {
            let Some(lindex) = strtoint_whole(subscr) else {
                return Ok(None);
            };

            let index = if lindex >= 0 {
                lindex.unsigned_abs()
            } else {
                // A negative index counts from the end.
                assert!(container.is_array(), "not a jsonb array");
                let nelements = container.size();
                if lindex == i32::MIN || lindex.unsigned_abs() > nelements {
                    return Ok(None);
                }
                nelements - lindex.unsigned_abs()
            };

            jbvp = get_ith_jsonb_value_from_container(container, index);
        } else {
            // A scalar has no parts.
            return Ok(None);
        }

        match &jbvp {
            None => return Ok(None),
            Some(_) if i == path.len() - 1 => break,
            Some(JsonbValue::Binary(inner)) => {
                container = *inner;
                have_object = container.is_object();
                have_array = container.is_array();
                assert!(!container.is_scalar());
            }
            Some(scalar) => {
                assert!(scalar.is_scalar());
                have_object = false;
                have_array = false;
            }
        }
    }

    let jbvp = jbvp.expect("a value at the end of the path");
    if as_text {
        // A JSON null as a text is NULL.
        return Ok(jsonb_value_as_text(&jbvp)?.map(datum::text));
    }
    Ok(Some(jsonb_datum(jsonb_value_to_jsonb(&jbvp)?)))
}

/// `JsonbValueAsText`: the text of a scalar or of a binary value. A string
/// is without quotes. The result is None for a JSON null.
fn jsonb_value_as_text(v: &JsonbValue<'_>) -> Result<Option<String>> {
    Ok(match v {
        JsonbValue::Null => None,
        JsonbValue::Bool(true) => Some("true".to_string()),
        JsonbValue::Bool(false) => Some("false".to_string()),
        JsonbValue::String(bytes) => Some(jsonb_str(bytes).to_string()),
        JsonbValue::Numeric(bytes) => Some(numeric_text(bytes)),
        JsonbValue::Binary(container) => {
            let mut jtext = String::new();
            jsonb_to_cstring(&mut jtext, *container, container.as_bytes().len())?;
            Some(jtext)
        }
        JsonbValue::Array { .. } | JsonbValue::Object { .. } => {
            panic!("unrecognized jsonb type: {:?}", v.type_())
        }
    })
}

/// `json_array_length(json)`: the number of elements of the outermost
/// array.
fn json_array_length(call: &Call<'_>) -> Result<Value> {
    let mut lex = make_json_lex_context(call.text(0), false);
    let mut state = AlenState { count: 0 };
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(datum::int32(state.count))
}

/// `jsonb_array_length(jsonb)`.
fn jsonb_array_length(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));

    if jb.is_scalar() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot get array length of a scalar",
        ));
    } else if !jb.is_array() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot get array length of a non-array",
        ));
    }

    // An array has at most `JB_CMASK` elements, which an `int4` can hold.
    Ok(datum::int32(jb.size() as i32))
}

/// `AlenState`: the state of [json_array_length].
struct AlenState {
    count: i32,
}

impl JsonSemAction for AlenState {
    /// `alen_object_start`.
    fn object_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot get array length of a non-array",
            ));
        }
        Ok(())
    }

    /// `alen_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        _token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot get array length of a scalar",
            ));
        }
        Ok(())
    }

    /// `alen_array_element_start`.
    fn array_element_start(&mut self, lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        // Only the elements of the outermost array.
        if lex.lex_level == 1 {
            self.count += 1;
        }
        Ok(())
    }

    fn has_object_field(&self) -> bool {
        false
    }
}

/// `json_each(json)`: one row for each pair of the outermost object, with
/// the key and the value.
fn json_each(call: &Call<'_>) -> Result<Rows> {
    each_worker(call, false)
}

/// `jsonb_each(jsonb)`.
fn jsonb_each(call: &Call<'_>) -> Result<Rows> {
    each_worker_jsonb(call, "jsonb_each", false)
}

/// `json_each_text(json)`: [json_each] with each value as a text. A string
/// is without its quotes and escapes, and a JSON null is NULL.
fn json_each_text(call: &Call<'_>) -> Result<Rows> {
    each_worker(call, true)
}

/// `jsonb_each_text(jsonb)`.
fn jsonb_each_text(call: &Call<'_>) -> Result<Rows> {
    each_worker_jsonb(call, "jsonb_each_text", true)
}

/// `each_worker_jsonb`.
fn each_worker_jsonb(call: &Call<'_>, funcname: &str, as_text: bool) -> Result<Rows> {
    let jb = get_jsonb(call.datum(0));

    if !jb.is_object() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("cannot call {funcname} on a non-object"),
        ));
    }

    let mut result = Vec::with_capacity(jb.size() as usize);
    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;
    let mut skip_nested = false;
    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
        if r == JsonbIteratorToken::Done {
            break;
        }
        skip_nested = true;

        if r == JsonbIteratorToken::Key {
            let key = datum::text(jsonb_str(v.as_string()));

            // The next token is the value of the key. The iterator does
            // not go into it, and so the token after it is a key again.
            let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
            assert!(r != JsonbIteratorToken::Done);

            let value = if as_text {
                // A JSON null as a text is NULL.
                jsonb_value_as_text(&v)?.map_or(Value::Null, datum::text)
            } else {
                jsonb_datum(jsonb_value_to_jsonb(&v)?)
            };
            result.push(vec![key, value]);
        }
    }

    Ok(rows(result))
}

/// `each_worker`.
fn each_worker(call: &Call<'_>, as_text: bool) -> Result<Rows> {
    let mut lex = make_json_lex_context(call.text(0), true);
    let mut state = EachState {
        rows: Vec::new(),
        result_start: 0,
        normalize_results: as_text,
        next_scalar: false,
        normalized_scalar: None,
    };
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(rows(state.rows))
}

/// `EachState`: the state of [each_worker].
struct EachState {
    rows: Vec<Vec<Value>>,
    /// The offset of the start of the current value in the input.
    result_start: usize,
    normalize_results: bool,
    next_scalar: bool,
    normalized_scalar: Option<String>,
}

impl JsonSemAction for EachState {
    /// `each_object_field_start`.
    fn object_field_start(
        &mut self,
        lex: &JsonLexContext<'_>,
        _fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        // Note where the value starts.
        if lex.lex_level == 1 {
            // A string as a text comes from `scalar`, which has the text
            // without escapes.
            if self.normalize_results && lex.token_type == JsonTokenType::String {
                self.next_scalar = true;
            } else {
                self.result_start = lex.token_start();
            }
        }
        Ok(())
    }

    /// `each_object_field_end`.
    fn object_field_end(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: Option<&str>,
        isnull: bool,
    ) -> Result<()> {
        // Only the pairs of the outermost object.
        if lex.lex_level != 1 {
            return Ok(());
        }

        let key = datum::text(fname.expect("the lexer keeps the text of a string"));
        let value = if isnull && self.normalize_results {
            Value::Null
        } else if self.next_scalar {
            self.next_scalar = false;
            let scalar = self.normalized_scalar.take();
            datum::text(scalar.expect("the text of the string"))
        } else {
            datum::text(lex.text_before_token(self.result_start))
        };
        self.rows.push(vec![key, value]);
        Ok(())
    }

    /// `each_array_start`.
    fn array_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot deconstruct an array as an object",
            ));
        }
        Ok(())
    }

    /// `each_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "cannot deconstruct a scalar",
            ));
        }

        // The text without escapes, for `object_field_end`.
        if self.next_scalar {
            self.normalized_scalar = token;
        }
        Ok(())
    }
}

/// `jsonb_array_elements(jsonb)`: one row for each element of the
/// outermost array.
fn jsonb_array_elements(call: &Call<'_>) -> Result<Rows> {
    elements_worker_jsonb(call, false)
}

/// `jsonb_array_elements_text(jsonb)`: [jsonb_array_elements] with each
/// element as a text. A JSON null is NULL.
fn jsonb_array_elements_text(call: &Call<'_>) -> Result<Rows> {
    elements_worker_jsonb(call, true)
}

/// `elements_worker_jsonb`. PostgreSQL also gives it the name of the
/// function, which it does not use.
fn elements_worker_jsonb(call: &Call<'_>, as_text: bool) -> Result<Rows> {
    let jb = get_jsonb(call.datum(0));

    if jb.is_scalar() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot extract elements from a scalar",
        ));
    } else if !jb.is_array() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot extract elements from an object",
        ));
    }

    let mut result = Vec::with_capacity(jb.size() as usize);
    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;
    let mut skip_nested = false;
    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
        if r == JsonbIteratorToken::Done {
            break;
        }
        skip_nested = true;

        if r == JsonbIteratorToken::Elem {
            let value = if as_text {
                // A JSON null as a text is NULL.
                jsonb_value_as_text(&v)?.map_or(Value::Null, datum::text)
            } else {
                jsonb_datum(jsonb_value_to_jsonb(&v)?)
            };
            result.push(vec![value]);
        }
    }

    Ok(rows(result))
}

/// `json_array_elements(json)`: one row for each element of the outermost
/// array.
fn json_array_elements(call: &Call<'_>) -> Result<Rows> {
    elements_worker(call, "json_array_elements", false)
}

/// `json_array_elements_text(json)`: [json_array_elements] with each
/// element as a text. A string is without its quotes and escapes, and a
/// JSON null is NULL.
fn json_array_elements_text(call: &Call<'_>) -> Result<Rows> {
    elements_worker(call, "json_array_elements_text", true)
}

/// `elements_worker`.
fn elements_worker(call: &Call<'_>, funcname: &'static str, as_text: bool) -> Result<Rows> {
    // Only the text results need the strings without escapes.
    let mut lex = make_json_lex_context(call.text(0), as_text);
    let mut state = ElementsState {
        function_name: funcname,
        rows: Vec::new(),
        result_start: 0,
        normalize_results: as_text,
        next_scalar: false,
        normalized_scalar: None,
    };
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(rows(state.rows))
}

/// `ElementsState`: the state of [elements_worker].
struct ElementsState {
    function_name: &'static str,
    rows: Vec<Vec<Value>>,
    /// The offset of the start of the current element in the input.
    result_start: usize,
    normalize_results: bool,
    next_scalar: bool,
    normalized_scalar: Option<String>,
}

impl JsonSemAction for ElementsState {
    /// `elements_array_element_start`.
    fn array_element_start(&mut self, lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        // Note where the element starts.
        if lex.lex_level == 1 {
            // A string as a text comes from `scalar`, which has the text
            // without escapes.
            if self.normalize_results && lex.token_type == JsonTokenType::String {
                self.next_scalar = true;
            } else {
                self.result_start = lex.token_start();
            }
        }
        Ok(())
    }

    /// `elements_array_element_end`.
    fn array_element_end(&mut self, lex: &JsonLexContext<'_>, isnull: bool) -> Result<()> {
        // Only the elements of the outermost array.
        if lex.lex_level != 1 {
            return Ok(());
        }

        let value = if isnull && self.normalize_results {
            Value::Null
        } else if self.next_scalar {
            self.next_scalar = false;
            let scalar = self.normalized_scalar.take();
            datum::text(scalar.expect("the text of the string"))
        } else {
            datum::text(lex.text_before_token(self.result_start))
        };
        self.rows.push(vec![value]);
        Ok(())
    }

    /// `elements_object_start`.
    fn object_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on a non-array", self.function_name),
            ));
        }
        Ok(())
    }

    /// `elements_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on a scalar", self.function_name),
            ));
        }

        // The text without escapes, for `array_element_end`.
        if self.next_scalar {
            self.normalized_scalar = token;
        }
        Ok(())
    }

    fn has_object_field(&self) -> bool {
        false
    }
}

/// `json_strip_nulls(json, bool)`: the value without white space and
/// without the fields of its objects that are null. The null elements of
/// arrays go too when the second argument is true.
fn json_strip_nulls(call: &Call<'_>) -> Result<Value> {
    let mut lex = make_json_lex_context(call.text(0), true);
    let mut state = StripnullState {
        strval: String::new(),
        skip_next_null: false,
        strip_in_arrays: call.nargs() == 2 && call.bool(1),
    };
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(datum::text(state.strval))
}

/// `StripnullState`: the state of [json_strip_nulls]. The actions write
/// what they read, but not a null that is a field of an object.
struct StripnullState {
    strval: String,
    skip_next_null: bool,
    strip_in_arrays: bool,
}

impl JsonSemAction for StripnullState {
    /// `sn_object_start`.
    fn object_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        append_string_info(&mut self.strval, "{")
    }

    /// `sn_object_end`.
    fn object_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        append_string_info(&mut self.strval, "}")
    }

    /// `sn_array_start`.
    fn array_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        append_string_info(&mut self.strval, "[")
    }

    /// `sn_array_end`.
    fn array_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        append_string_info(&mut self.strval, "]")
    }

    /// `sn_object_field_start`.
    fn object_field_start(
        &mut self,
        _lex: &JsonLexContext<'_>,
        fname: &mut Option<String>,
        isnull: bool,
    ) -> Result<()> {
        if isnull {
            // The next token is the null, so `scalar` clears the flag
            // before another array or object starts.
            self.skip_next_null = true;
            return Ok(());
        }

        if !self.strval.ends_with('{') {
            append_string_info(&mut self.strval, ",")?;
        }

        // The lexer does not keep the string with its escapes, so this
        // makes them again.
        let fname = fname
            .as_deref()
            .expect("the lexer keeps the text of a string");
        escape_json_with_len(&mut self.strval, fname)?;

        append_string_info(&mut self.strval, ":")
    }

    /// `sn_array_element_start`.
    fn array_element_start(&mut self, _lex: &JsonLexContext<'_>, isnull: bool) -> Result<()> {
        if isnull && self.strip_in_arrays {
            self.skip_next_null = true;
            return Ok(());
        }

        // No comma before the first element that is written.
        if !self.strval.is_empty() && !self.strval.ends_with('[') {
            append_string_info(&mut self.strval, ",")?;
        }
        Ok(())
    }

    /// `sn_scalar`.
    fn scalar(
        &mut self,
        _lex: &JsonLexContext<'_>,
        token: Option<String>,
        tokentype: JsonTokenType,
    ) -> Result<()> {
        if self.skip_next_null {
            assert!(tokentype == JsonTokenType::Null);
            self.skip_next_null = false;
            return Ok(());
        }

        let token = token.expect("the lexer keeps the text of a string");
        if tokentype == JsonTokenType::String {
            escape_json_with_len(&mut self.strval, &token)
        } else {
            append_string_info(&mut self.strval, &token)
        }
    }
}

/// `jsonb_strip_nulls(jsonb, bool)`: the value without the fields of its
/// objects that are null. The null elements of arrays go too when the
/// second argument is true.
fn jsonb_strip_nulls(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let strip_in_arrays = call.nargs() == 2 && call.bool(1);

    if jb.is_scalar() {
        return Ok(call.datum(0).clone());
    }

    let mut result = JsonbInState::default();
    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;
    // A key waits here until the next token tells whether its value is
    // null.
    let mut key = None;
    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, false);
        if r == JsonbIteratorToken::Done {
            break;
        }

        if r == JsonbIteratorToken::Key {
            assert!(key.is_none());
            key = Some(std::mem::take(&mut v));
            continue;
        }

        let is_null = matches!(v, JsonbValue::Null);
        if let Some(key) = key.take() {
            // Leave out a field whose value is null.
            if r == JsonbIteratorToken::Value && is_null {
                continue;
            }
            result.push(JsonbIteratorToken::Key, Some(key))?;
        }

        if strip_in_arrays && r == JsonbIteratorToken::Elem && is_null {
            continue;
        }

        push_token(&mut result, r, &mut v)?;
    }

    result.into_datum()
}

/// `jsonb_pretty(jsonb)`: the text of the value with each element and each
/// pair on a line of its own.
fn jsonb_pretty(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut str = String::new();
    jsonb_to_cstring_indent(&mut str, jb, jb.as_bytes().len())?;
    Ok(datum::text(str))
}

/// `jsonb_concat(jsonb, jsonb)`: the operator `||`.
fn jsonb_concat(call: &Call<'_>) -> Result<Value> {
    let jb1 = get_jsonb(call.datum(0));
    let jb2 = get_jsonb(call.datum(1));

    // When one value is empty, the result is the other one, if both are of
    // one kind and the other one is not a scalar. An empty array and an
    // object, or a scalar, go through the concatenation.
    if jb1.is_object() == jb2.is_object() {
        if jb1.size() == 0 && !jb2.is_scalar() {
            return Ok(call.datum(1).clone());
        } else if jb2.size() == 0 && !jb1.is_scalar() {
            return Ok(call.datum(0).clone());
        }
    }

    let mut state = JsonbInState::default();
    iterator_concat(
        &mut jsonb_iterator_init(jb1),
        &mut jsonb_iterator_init(jb2),
        &mut state,
    )?;
    state.into_datum()
}

/// `IteratorConcat`: makes one value of the values of two iterators that
/// are at their start. An iterator gives a scalar at the top level as an
/// array of one element, so each value is an array or an object.
fn iterator_concat<'a>(
    it1: &mut JsonbIterator<'a>,
    it2: &mut JsonbIterator<'a>,
    state: &mut JsonbInState<'a>,
) -> Result<()> {
    use JsonbIteratorToken::{BeginArray, BeginObject, EndArray};

    let mut v = JsonbValue::Null;
    let rk1 = jsonb_iterator_next(it1, &mut v, false);
    let rk2 = jsonb_iterator_next(it2, &mut v, false);

    match (rk1, rk2) {
        (BeginObject, BeginObject) => {
            // The pairs of both objects are in one object. The last pair of
            // two pairs with one key wins, so a value of the second object
            // replaces a value of the first.
            state.push(BeginObject, None)?;
            push_children(it1, state)?;
            push_children(it2, state)?;
            state.push(JsonbIteratorToken::EndObject, None)
        }
        (BeginArray, BeginArray) => {
            state.push(BeginArray, None)?;
            push_children(it1, state)?;
            push_children(it2, state)?;
            state.push(EndArray, None)
        }
        (BeginObject, BeginArray) => {
            // The object is the first element of the array.
            state.push(BeginArray, None)?;
            state.push(BeginObject, None)?;
            push_children(it1, state)?;
            state.push(JsonbIteratorToken::EndObject, None)?;
            push_children(it2, state)?;
            state.push(EndArray, None)
        }
        (BeginArray, BeginObject) => {
            // The object is the last element of the array.
            state.push(BeginArray, None)?;
            push_children(it1, state)?;
            state.push(BeginObject, None)?;
            push_children(it2, state)?;
            state.push(JsonbIteratorToken::EndObject, None)?;
            state.push(EndArray, None)
        }
        tokens => panic!("{tokens:?} do not start two jsonb values"),
    }
}

/// Adds the elements or the pairs that the outermost container of `it` has
/// left, and reads the token that ends the container.
fn push_children<'a>(it: &mut JsonbIterator<'a>, state: &mut JsonbInState<'a>) -> Result<()> {
    let mut v = JsonbValue::Null;
    loop {
        let r = jsonb_iterator_next(it, &mut v, true);
        if r == JsonbIteratorToken::EndArray || r == JsonbIteratorToken::EndObject {
            return Ok(());
        }
        push_token(state, r, &mut v)?;
    }
}

/// `jsonb_delete(jsonb, text)`, the operator `-`: the object without the
/// key, or the array without each string that is equal to the text.
fn jsonb_delete(call: &Call<'_>) -> Result<Value> {
    let in_ = get_jsonb(call.datum(0));
    let key = call.text(1).as_bytes();

    if in_.is_scalar() {
        return Err(cannot_delete_from_scalar());
    }

    if in_.size() == 0 {
        return Ok(call.datum(0).clone());
    }

    delete_strings(in_, |string| string == key)
}

/// `jsonb_delete(jsonb, VARIADIC text[])`, the operator `-`:
/// [jsonb_delete] for each element of the array that is not NULL.
fn jsonb_delete_array(call: &Call<'_>) -> Result<Value> {
    let in_ = get_jsonb(call.datum(0));
    let keys = getarg_arraytype(call, 1);

    check_one_dimension(keys)?;

    if in_.is_scalar() {
        return Err(cannot_delete_from_scalar());
    }

    if in_.size() == 0 || keys.nitems() == 0 {
        return Ok(call.datum(0).clone());
    }

    delete_strings(in_, |string| {
        keys.iter()
            .any(|key| !key.is_null() && key.text().as_bytes() == string)
    })
}

/// The loop that `jsonb_delete` and `jsonb_delete_array` each have: `in_`
/// without the keys and the string elements of the outermost container for
/// which `is_deleted` is true.
fn delete_strings(in_: JsonbContainer<'_>, is_deleted: impl Fn(&[u8]) -> bool) -> Result<Value> {
    let mut state = JsonbInState::default();
    let mut it = jsonb_iterator_init(in_);
    let mut v = JsonbValue::Null;
    let mut skip_nested = false;
    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
        if r == JsonbIteratorToken::Done {
            break;
        }
        skip_nested = true;

        if r == JsonbIteratorToken::Elem || r == JsonbIteratorToken::Key {
            if let JsonbValue::String(string) = &v {
                if is_deleted(string) {
                    // The value of the key goes too.
                    if r == JsonbIteratorToken::Key {
                        jsonb_iterator_next(&mut it, &mut v, true);
                    }
                    continue;
                }
            }
        }

        push_token(&mut state, r, &mut v)?;
    }

    state.into_datum()
}

/// `jsonb_delete(jsonb, int)`, the operator `-`: the array without the
/// element at an index. A negative index counts from the end.
fn jsonb_delete_idx(call: &Call<'_>) -> Result<Value> {
    let in_ = get_jsonb(call.datum(0));
    let idx = call.int32(1);

    if in_.is_scalar() {
        return Err(cannot_delete_from_scalar());
    }

    if in_.is_object() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot delete from object using integer index",
        ));
    }

    // No element is at the index. This is also so for an empty array.
    let n = in_.size();
    let idx = if idx >= 0 {
        Some(idx.unsigned_abs())
    } else {
        n.checked_sub(idx.unsigned_abs())
    };
    let Some(idx) = idx.filter(|idx| *idx < n) else {
        return Ok(call.datum(0).clone());
    };

    let mut state = JsonbInState::default();
    let mut it = jsonb_iterator_init(in_);
    let mut v = JsonbValue::Null;
    let mut i = 0;

    let r = jsonb_iterator_next(&mut it, &mut v, false);
    assert!(r == JsonbIteratorToken::BeginArray);
    push_token(&mut state, r, &mut v)?;

    loop {
        let r = jsonb_iterator_next(&mut it, &mut v, true);
        if r == JsonbIteratorToken::Done {
            break;
        }
        if r == JsonbIteratorToken::Elem {
            i += 1;
            if i - 1 == idx {
                continue;
            }
        }
        push_token(&mut state, r, &mut v)?;
    }

    state.into_datum()
}

fn cannot_delete_from_scalar() -> LimboError {
    ereport(ERRCODE_INVALID_PARAMETER_VALUE, "cannot delete from scalar")
}

/// `jsonb_set(jsonb, text[], jsonb, boolean)`: the first argument with the
/// value at the end of a path replaced. When the fourth argument is true,
/// the last key or index of the path can be new.
fn jsonb_set(call: &Call<'_>) -> Result<Value> {
    set_value(call, JsonbValue::Binary(get_jsonb(call.datum(2))))
}

/// `jsonb_set_lax(jsonb, text[], jsonb, boolean, text)`: [jsonb_set], where
/// the fifth argument tells what to do when the new value is NULL.
fn jsonb_set_lax(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) || call.is_null(1) || call.is_null(3) {
        return Ok(Value::Null);
    }

    let unknown_treatment = || {
        ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "null_value_treatment must be \"delete_key\", \"return_target\", \"use_json_null\", or \"raise_exception\"",
        )
    };

    if call.is_null(4) {
        return Err(unknown_treatment());
    }

    if !call.is_null(2) {
        return jsonb_set(call);
    }

    match call.text(4) {
        "raise_exception" => Err(Report::new(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "JSON value must not be null",
        )
        .detail("Exception was raised because null_value_treatment is \"raise_exception\".")
        .hint("To avoid, either change the null_value_treatment argument or ensure that an SQL NULL is not passed.")
        .into()),
        "use_json_null" => set_value(call, JsonbValue::Null),
        "delete_key" => jsonb_delete_path(call),
        "return_target" => Ok(call.datum(0).clone()),
        _ => Err(unknown_treatment()),
    }
}

/// The work of [jsonb_set] with the new value `newval`, which can be
/// another one than the third argument of the call.
fn set_value<'a>(call: &Call<'a>, newval: JsonbValue<'a>) -> Result<Value> {
    let create = call.bool(3);
    check_path_target(call, "cannot set path in scalar")?;

    if get_jsonb(call.datum(0)).size() == 0 && !create {
        return Ok(call.datum(0).clone());
    }

    let op = if create {
        PathOp::Create(newval)
    } else {
        PathOp::Replace(newval)
    };
    change_at_path(call, op)
}

/// `jsonb_delete_path(jsonb, text[])`, the operator `#-`: the value without
/// the field or the element at the end of a path.
fn jsonb_delete_path(call: &Call<'_>) -> Result<Value> {
    check_path_target(call, "cannot delete path in scalar")?;

    if get_jsonb(call.datum(0)).size() == 0 {
        return Ok(call.datum(0).clone());
    }

    change_at_path(call, PathOp::Delete)
}

/// `jsonb_insert(jsonb, text[], jsonb, boolean)`: the first argument with a
/// new field or a new element. The new element is before the element at the
/// end of the path, or after it when the fourth argument is true.
fn jsonb_insert(call: &Call<'_>) -> Result<Value> {
    let newval = JsonbValue::Binary(get_jsonb(call.datum(2)));
    check_path_target(call, "cannot set path in scalar")?;

    let op = if call.bool(3) {
        PathOp::InsertAfter(newval)
    } else {
        PathOp::InsertBefore(newval)
    };
    change_at_path(call, op)
}

/// The tests that each function with a path makes of its first two
/// arguments. `scalar_message` is the error for a scalar.
fn check_path_target(call: &Call<'_>, scalar_message: &str) -> Result<()> {
    check_one_dimension(getarg_arraytype(call, 1))?;

    if get_jsonb(call.datum(0)).is_scalar() {
        return Err(ereport(ERRCODE_INVALID_PARAMETER_VALUE, scalar_message));
    }
    Ok(())
}

fn check_one_dimension(array: ArrayType<'_>) -> Result<()> {
    if array.ndim() > 1 {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "wrong number of array subscripts",
        ));
    }
    Ok(())
}

/// The end of each function with a path: makes the change `op` in the
/// first argument of the call, at the path that is the second one.
fn change_at_path<'a>(call: &Call<'a>, op: PathOp<'a>) -> Result<Value> {
    let path: Vec<Option<&str>> = getarg_arraytype(call, 1)
        .iter()
        .map(|elem| (!elem.is_null()).then(|| elem.text()))
        .collect();

    if path.is_empty() {
        return Ok(call.datum(0).clone());
    }

    let mut walk = PathWalk {
        it: jsonb_iterator_init(get_jsonb(call.datum(0))),
        path: &path,
        st: JsonbInState::default(),
        op,
    };
    walk.set_path(0)?;
    walk.st.into_datum()
}

/// The `JB_PATH_*` bits that the functions here give to `setPath`, with
/// the new value.
enum PathOp<'a> {
    /// `JB_PATH_CREATE`: replace the value, or add it when the last key or
    /// index of the path is new.
    Create(JsonbValue<'a>),
    /// `JB_PATH_DELETE`.
    Delete,
    /// `JB_PATH_REPLACE`.
    Replace(JsonbValue<'a>),
    /// `JB_PATH_INSERT_BEFORE`. In an object, this and `InsertAfter` add a
    /// new key, and a key that exists is an error.
    InsertBefore(JsonbValue<'a>),
    /// `JB_PATH_INSERT_AFTER`.
    InsertAfter(JsonbValue<'a>),
}

impl<'a> PathOp<'a> {
    /// The new value when the operation has a bit of
    /// `JB_PATH_CREATE_OR_INSERT`: it adds a key or an index that does not
    /// exist.
    fn added_value(&self) -> Option<&JsonbValue<'a>> {
        match self {
            PathOp::Create(newval) | PathOp::InsertBefore(newval) | PathOp::InsertAfter(newval) => {
                Some(newval)
            }
            PathOp::Delete | PathOp::Replace(_) => None,
        }
    }
}

/// The arguments that `setPath`, `setPathObject` and `setPathArray` give to
/// each other.
struct PathWalk<'p, 'a> {
    it: JsonbIterator<'a>,
    /// The elements of the path. None is a NULL.
    path: &'p [Option<&'a str>],
    st: JsonbInState<'a>,
    op: PathOp<'a>,
}

impl PathWalk<'_, '_> {
    /// `setPath`: copies the next value of the iterator, with the change at
    /// the end of the path. `level` is the index of the path element for
    /// the value, and is always less than the length of the path.
    ///
    /// Each element of the path before the last one must exist. When one
    /// does not exist, the copy has no change.
    fn set_path(&mut self, level: usize) -> Result<()> {
        let _depth = check_stack_depth()?;

        let Some(pathelem) = self.path[level] else {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                format!("path element at position {} is null", level + 1),
            ));
        };

        let mut v = JsonbValue::Null;
        let r = jsonb_iterator_next(&mut self.it, &mut v, false);
        match r {
            JsonbIteratorToken::BeginArray => {
                self.st.push(r, None)?;
                self.set_path_array(level, pathelem, v.count())?;
                let r = jsonb_iterator_next(&mut self.it, &mut v, false);
                assert!(r == JsonbIteratorToken::EndArray);
                self.st.push(r, None)
            }
            JsonbIteratorToken::BeginObject => {
                self.st.push(r, None)?;
                self.set_path_object(level, pathelem, v.count())?;
                let r = jsonb_iterator_next(&mut self.it, &mut v, true);
                assert!(r == JsonbIteratorToken::EndObject);
                self.st.push(r, None)
            }
            // A scalar has no field and no element, so nothing changes.
            JsonbIteratorToken::Elem | JsonbIteratorToken::Value => self.st.push(r, Some(v)),
            other => panic!("unrecognized iterator result: {other:?}"),
        }
    }

    /// `setPathObject`: copies the `npairs` pairs of an object, with the
    /// change at the key `pathelem`.
    fn set_path_object(&mut self, level: usize, pathelem: &str, npairs: usize) -> Result<()> {
        let is_last = level == self.path.len() - 1;
        let mut done = false;

        if npairs == 0 && is_last {
            self.add_pair(pathelem)?;
        }

        for i in 0..npairs {
            let mut k = JsonbValue::Null;
            let mut v = JsonbValue::Null;
            let r = jsonb_iterator_next(&mut self.it, &mut k, true);
            assert!(r == JsonbIteratorToken::Key);

            if done || k.as_string() != pathelem.as_bytes() {
                if !done && is_last && i == npairs - 1 {
                    self.add_pair(pathelem)?;
                }
                self.st.push(r, Some(k))?;
                self.copy_value()?;
                continue;
            }

            done = true;
            if !is_last {
                self.st.push(r, Some(k))?;
                self.set_path(level + 1)?;
                continue;
            }

            let newval = match &self.op {
                // `jsonb_insert` does not replace a value.
                PathOp::InsertBefore(_) | PathOp::InsertAfter(_) => {
                    return Err(Report::new(
                        ERRCODE_INVALID_PARAMETER_VALUE,
                        "cannot replace existing key",
                    )
                    .hint("Try using the function jsonb_set to replace key value.")
                    .into());
                }
                PathOp::Delete => None,
                PathOp::Create(newval) | PathOp::Replace(newval) => Some(newval.clone()),
            };
            // Do not copy the old value.
            jsonb_iterator_next(&mut self.it, &mut v, true);
            if let Some(newval) = newval {
                self.st.push(JsonbIteratorToken::Key, Some(k))?;
                self.st.push(JsonbIteratorToken::Value, Some(newval))?;
            }
        }
        Ok(())
    }

    /// Adds a pair with the key `pathelem` and the new value, when the
    /// operation adds a key that does not exist.
    fn add_pair(&mut self, pathelem: &str) -> Result<()> {
        if let Some(newval) = self.op.added_value().cloned() {
            let newkey = JsonbValue::string(pathelem);
            self.st.push(JsonbIteratorToken::Key, Some(newkey))?;
            self.st.push(JsonbIteratorToken::Value, Some(newval))?;
        }
        Ok(())
    }

    /// `setPathArray`: copies the `nelems` elements of an array, with the
    /// change at the index that `pathelem` is the text of.
    fn set_path_array(&mut self, level: usize, pathelem: &str, nelems: usize) -> Result<()> {
        let is_last = level == self.path.len() - 1;

        let Some(idx) = strtoint_whole(pathelem) else {
            return Err(ereport(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!(
                    "path element at position {} is not an integer: \"{pathelem}\"",
                    level + 1
                ),
            ));
        };

        // A negative index counts from the end. None is an index before
        // the first element (PG_INT32_MIN in C). An index after the last
        // element is the end of the array.
        let distance = idx.unsigned_abs() as usize;
        let idx = if idx < 0 {
            nelems.checked_sub(distance)
        } else {
            Some(distance.min(nelems))
        };

        let mut done = false;

        // A new element for an index before the first element is the first
        // element.
        if (idx.is_none() || nelems == 0) && is_last {
            self.add_element()?;
            done = true;
        }

        for i in 0..nelems {
            if idx != Some(i) {
                self.copy_value()?;
                continue;
            }

            done = true;
            if !is_last {
                self.set_path(level + 1)?;
                continue;
            }

            let mut v = JsonbValue::Null;
            let r = jsonb_iterator_next(&mut self.it, &mut v, true);
            let (before, keep, after) = match &self.op {
                PathOp::Create(newval) => (Some(newval.clone()), false, None),
                PathOp::Delete => (None, false, None),
                PathOp::Replace(newval) => (None, false, Some(newval.clone())),
                PathOp::InsertBefore(newval) => (Some(newval.clone()), true, None),
                PathOp::InsertAfter(newval) => (None, true, Some(newval.clone())),
            };
            if let Some(newval) = before {
                self.st.push(JsonbIteratorToken::Elem, Some(newval))?;
            }
            if keep {
                self.st.push(r, Some(v))?;
            }
            if let Some(newval) = after {
                self.st.push(JsonbIteratorToken::Elem, Some(newval))?;
            }
        }

        if !done && is_last {
            self.add_element()?;
        }
        Ok(())
    }

    /// Adds the new value as an element, when the operation adds an index
    /// that does not exist.
    fn add_element(&mut self) -> Result<()> {
        if let Some(newval) = self.op.added_value().cloned() {
            self.st.push(JsonbIteratorToken::Elem, Some(newval))?;
        }
        Ok(())
    }

    /// Copies the next element, or the value of a pair whose key is read.
    /// PostgreSQL goes into an array or an object here and adds each token.
    /// [JsonbInState::push] does that for a binary value.
    fn copy_value(&mut self) -> Result<()> {
        let mut v = JsonbValue::Null;
        let r = jsonb_iterator_next(&mut self.it, &mut v, true);
        self.st.push(r, Some(v))
    }
}

/// `pushJsonbValue(&state, r, r < WJB_BEGIN_ARRAY ? &v : NULL)`: adds the
/// token `r` that an iterator gave, and takes its value `v`.
fn push_token<'a>(
    state: &mut JsonbInState<'a>,
    r: JsonbIteratorToken,
    v: &mut JsonbValue<'a>,
) -> Result<()> {
    let has_value = r < JsonbIteratorToken::BeginArray;
    state.push(r, has_value.then(|| std::mem::take(v)))
}

/// `json_to_record(json)`: the row that the column definition list of the
/// call describes, with the value of each column from the field of the
/// object that has the name of the column.
fn json_to_record(call: &Call<'_>) -> Result<Option<Vec<Value>>> {
    populate_record_worker(call, "json_to_record", true)
}

/// `jsonb_to_record(jsonb)`: [json_to_record] of a `jsonb` value.
fn jsonb_to_record(call: &Call<'_>) -> Result<Option<Vec<Value>>> {
    populate_record_worker(call, "jsonb_to_record", false)
}

/// `populate_record_worker` for the functions with no record argument
/// (`have_record_arg` false): the row of the object of argument 0, or None
/// for a NULL argument.
fn populate_record_worker(
    call: &Call<'_>,
    funcname: &str,
    is_json: bool,
) -> Result<Option<Vec<Value>>> {
    let tupdesc = get_record_type_from_query(call, funcname)?;

    // No JSON argument: the record is NULL.
    if call.is_null(0) {
        return Ok(None);
    }

    let jsv = if is_json {
        // The token type is not used by populate_composite.
        JsValue::Json {
            token: JsonTokenType::Invalid,
            text: Some(call.text(0)),
        }
    } else {
        JsValue::Jsonb(Some(JsonbValue::Binary(get_jsonb(call.datum(0)))))
    };

    // populate_composite with no default record and no domain.
    let obj = js_value_to_js_object(&jsv)?;
    populate_record(call, tupdesc, &obj).map(Some)
}

/// `get_record_type_from_query`: the columns of the rows that the call
/// expects, which the column definition list of the call in FROM gives.
fn get_record_type_from_query<'a>(call: &Call<'a>, funcname: &str) -> Result<&'a [ResultColumn]> {
    call.expected_desc().ok_or_else(|| {
        Report::new(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("could not determine row type for result of {funcname}"),
        )
        .hint(
            "Provide a non-null record argument, or call the function in the FROM clause using a column definition list.",
        )
        .into()
    })
}

/// `JsValue`: a JSON value that becomes the value of a column.
enum JsValue<'a> {
    /// A part of a `json` text: the type of its first token and its text,
    /// which is None for a missing field. A string is without its quotes
    /// and escapes.
    Json {
        token: JsonTokenType,
        text: Option<&'a str>,
    },
    /// A part of a `jsonb` value, or None for a missing field.
    Jsonb(Option<JsonbValue<'a>>),
}

impl JsValue<'_> {
    /// `JsValueIsNull`.
    fn is_null(&self) -> bool {
        match self {
            JsValue::Json { token, text } => text.is_none() || *token == JsonTokenType::Null,
            JsValue::Jsonb(jbv) => matches!(jbv, None | Some(JsonbValue::Null)),
        }
    }

    /// `JsValueIsString`.
    fn is_string(&self) -> bool {
        match self {
            JsValue::Json { token, .. } => *token == JsonTokenType::String,
            JsValue::Jsonb(jbv) => matches!(jbv, Some(JsonbValue::String(_))),
        }
    }
}

/// `JsonHashEntry`: a field of an object of a `json` text.
struct JsonHashEntry {
    /// The type of the first token of the value.
    token: JsonTokenType,
    /// The text of the value. A string is without its quotes and escapes.
    val: String,
}

/// `JsObject`: an object whose fields become the columns of a row.
enum JsObject<'a> {
    /// The fields of the outermost object of a `json` text, by name.
    Json(HashMap<String, JsonHashEntry>),
    /// An object of a `jsonb` value.
    Jsonb(JsonbContainer<'a>),
}

impl JsObject<'_> {
    /// `JsObjectGetField`: the value of the field `field`.
    fn get_field(&self, field: &str) -> JsValue<'_> {
        match self {
            JsObject::Json(hash) => match hash.get(field) {
                // A JSON null has no text.
                Some(entry) if entry.token != JsonTokenType::Null => JsValue::Json {
                    token: entry.token,
                    text: Some(&entry.val),
                },
                Some(_) => JsValue::Json {
                    token: JsonTokenType::Null,
                    text: None,
                },
                None => JsValue::Json {
                    token: JsonTokenType::Null,
                    text: None,
                },
            },
            JsObject::Jsonb(container) => JsValue::Jsonb(get_key_json_value_from_container(
                *container,
                field.as_bytes(),
            )),
        }
    }
}

/// `JsValueToJsObject`: the object that `jsv` is. Fails when `jsv` is a
/// scalar or an array.
fn js_value_to_js_object<'a>(jsv: &JsValue<'a>) -> Result<JsObject<'a>> {
    match jsv {
        JsValue::Json { text, .. } => {
            let json = text.expect("the caller tests the value for NULL");
            Ok(JsObject::Json(get_json_object_as_hash(
                json,
                "populate_composite",
            )?))
        }
        JsValue::Jsonb(Some(JsonbValue::Binary(container))) if container.is_object() => {
            Ok(JsObject::Jsonb(*container))
        }
        JsValue::Jsonb(jbv) => {
            let jbv = jbv.as_ref().expect("the caller tests the value for NULL");
            let is_scalar = jbv.is_scalar()
                || matches!(jbv, JsonbValue::Binary(container) if container.is_scalar());
            let message = if is_scalar {
                "cannot call populate_composite on a scalar"
            } else {
                "cannot call populate_composite on an array"
            };
            Err(ereport(ERRCODE_INVALID_PARAMETER_VALUE, message))
        }
    }
}

/// `populate_record` with no default record: the value of each column of
/// `tupdesc` from the field of `obj` that has the name of the column.
fn populate_record(
    call: &Call<'_>,
    tupdesc: &[ResultColumn],
    obj: &JsObject<'_>,
) -> Result<Vec<Value>> {
    let mut values = Vec::with_capacity(tupdesc.len());
    for att in tupdesc {
        let colname = att
            .name
            .as_deref()
            .expect("a function that returns record has a column definition list");
        let field = obj.get_field(colname);
        values.push(populate_record_field(
            call,
            att.type_oid,
            att.typmod,
            &field,
        )?);
    }
    Ok(values)
}

/// `TypeCat`: how a JSON value becomes a value of a type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TypeCat {
    Scalar,
    Array,
    Composite,
    Domain,
}

/// `prepare_column_cache`: the category of the type `typid`.
fn type_category(session: &dyn Session, typid: Oid) -> Result<TypeCat> {
    Ok(match get_typtype(session, typid)? {
        TYPTYPE_DOMAIN => TypeCat::Domain,
        TYPTYPE_COMPOSITE => TypeCat::Composite,
        _ if typid == RECORDOID => TypeCat::Composite,
        _ if type_is_array(session, typid)? => TypeCat::Array,
        _ => TypeCat::Scalar,
    })
}

/// `populate_record_field`: the value of the type `typid` with the
/// modifier `typmod` that `jsv` gives.
fn populate_record_field(
    call: &Call<'_>,
    typid: Oid,
    typmod: i32,
    jsv: &JsValue<'_>,
) -> Result<Value> {
    let mut typcat = type_category(call.session(), typid)?;
    let isnull = jsv.is_null();

    // A JSON string becomes a value of an array or a composite type
    // through the input function of the type.
    if jsv.is_string() && matches!(typcat, TypeCat::Array | TypeCat::Composite) {
        typcat = TypeCat::Scalar;
    }

    // A domain checks its constraints on a NULL too.
    if isnull && typcat != TypeCat::Domain {
        return Ok(Value::Null);
    }

    match typcat {
        TypeCat::Scalar => populate_scalar(call, typid, typmod, jsv),
        // FIXME(pg-json-populate): populate_array makes an array of the
        // elements of a JSON array, each with populate_record_field. It has
        // no port.
        TypeCat::Array => Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a JSON array as a value of an array column is not supported",
        )),
        // FIXME(pg-composite): populate_composite makes a composite value
        // of a JSON object. The module has no stored form of a composite
        // value.
        TypeCat::Composite => Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a JSON object as a value of a composite column is not supported",
        )),
        TypeCat::Domain => populate_domain(call, typid, jsv),
    }
}

/// `populate_domain`: converts the JSON value to the base type of the domain `typid`, then checks
/// the constraints of the domain.
fn populate_domain(call: &Call<'_>, typid: Oid, jsv: &JsValue<'_>) -> Result<Value> {
    let session = call.session();
    let value = if jsv.is_null() {
        Value::Null
    } else {
        let (base_typid, base_typmod) = get_base_type_and_typmod(session, typid, -1)?;
        populate_record_field(call, base_typid, base_typmod, jsv)?
    };
    domain_check_input(session, &value, typid)?;
    Ok(value)
}

/// `populate_scalar` with no error context and with the quotes of a string
/// kept: the value that the input function of the type `typid` reads from
/// the text of `jsv`, which is not NULL.
fn populate_scalar(call: &Call<'_>, typid: Oid, typmod: i32, jsv: &JsValue<'_>) -> Result<Value> {
    let str = match jsv {
        JsValue::Json { token, text } => {
            let json = text.expect("the value is not NULL");
            // A string becomes a JSON literal for json and jsonb.
            if (typid == JSONOID || typid == JSONBOID) && *token == JsonTokenType::String {
                let mut buf = String::new();
                escape_json_with_len(&mut buf, json)?;
                buf
            } else {
                json.to_string()
            }
        }
        JsValue::Jsonb(jbv) => {
            let jbv = jbv.as_ref().expect("the value is not NULL");
            if typid == JSONBOID {
                return Ok(jsonb_datum(jsonb_value_to_jsonb(jbv)?));
            }
            match jbv {
                // A scalar as json keeps the quotes of a string.
                _ if typid == JSONOID && !matches!(jbv, JsonbValue::Binary(_)) => {
                    let jsonb = jsonb_value_to_jsonb(jbv)?;
                    let mut str = String::new();
                    jsonb_to_cstring(&mut str, JsonbContainer::new(&jsonb), jsonb.len())?;
                    str
                }
                JsonbValue::String(bytes) => jsonb_str(bytes).to_string(),
                JsonbValue::Bool(true) => "true".to_string(),
                JsonbValue::Bool(false) => "false".to_string(),
                JsonbValue::Numeric(bytes) => numeric_text(bytes),
                JsonbValue::Binary(container) => {
                    let mut str = String::new();
                    jsonb_to_cstring(&mut str, *container, container.as_bytes().len())?;
                    str
                }
                JsonbValue::Null | JsonbValue::Array { .. } | JsonbValue::Object { .. } => {
                    panic!("unrecognized jsonb type: {:?}", jbv.type_())
                }
            }
        }
    };

    // InputFunctionCall.
    let (typiofunc, typioparam) = get_type_input_info(call.session(), typid)?;
    FmgrInfo::new(call, typiofunc, INVALID_OID).call(&[
        datum::cstring(str),
        datum::oid(typioparam),
        datum::int32(typmod),
    ])
}

/// `get_json_object_as_hash`: the fields of the outermost object of the
/// text `json`, by name. Fails when the text is not an object.
fn get_json_object_as_hash(
    json: &str,
    funcname: &'static str,
) -> Result<HashMap<String, JsonHashEntry>> {
    let mut state = JHashState {
        function_name: funcname,
        hash: HashMap::new(),
        saved_scalar: None,
        save_json_start: None,
        saved_token_type: JsonTokenType::Invalid,
        level: 1,
    };
    let mut lex = make_json_lex_context(json, true);
    pg_parse_json_or_ereport(&mut lex, &mut state)?;
    Ok(state.hash)
}

/// `JHashState`, and the part of `PopulateRecordsetState` that reads the
/// fields of one object into a hash: the state of the actions that read
/// the fields of the objects at the level `level`.
struct JHashState {
    function_name: &'static str,
    hash: HashMap<String, JsonHashEntry>,
    saved_scalar: Option<String>,
    /// The offset of the start of the value of the current field, when
    /// the value is an array or an object.
    save_json_start: Option<usize>,
    saved_token_type: JsonTokenType,
    /// The level of the values of the fields that are read: 1 for
    /// `get_json_object_as_hash`, 2 for the objects of an array.
    level: i32,
}

impl JHashState {
    /// `hash_object_field_start` and `populate_recordset_object_field_start`.
    fn field_start(&mut self, lex: &JsonLexContext<'_>) {
        if lex.lex_level > self.level {
            return;
        }

        // The type of the value.
        self.saved_token_type = lex.token_type;

        self.save_json_start = if matches!(
            lex.token_type,
            JsonTokenType::ArrayStart | JsonTokenType::ObjectStart
        ) {
            // The start of the text of the value.
            Some(lex.token_start())
        } else {
            // A scalar.
            None
        };
    }

    /// `hash_object_field_end` and `populate_recordset_object_field_end`.
    fn field_end(&mut self, lex: &JsonLexContext<'_>, fname: Option<&str>, isnull: bool) {
        // Not a field of the objects that are read.
        if lex.lex_level > self.level {
            return;
        }
        let fname = fname.expect("the lexer keeps the text of a string");

        // A name of NAMEDATALEN bytes or more is the name of no column.
        if fname.len() >= NAMEDATALEN {
            return;
        }

        assert_eq!(isnull, self.saved_token_type == JsonTokenType::Null);
        let val = match self.save_json_start {
            Some(start) => lex.text_before_token(start).to_string(),
            // A scalar.
            None => self
                .saved_scalar
                .take()
                .expect("the value of the field is a scalar"),
        };
        // A later field with the same name replaces the earlier one.
        self.hash.insert(
            fname.to_string(),
            JsonHashEntry {
                token: self.saved_token_type,
                val,
            },
        );
    }

    /// `hash_scalar` and `populate_recordset_scalar` at the level of the
    /// values of the fields.
    fn scalar(&mut self, lex: &JsonLexContext<'_>, token: Option<String>) {
        if lex.lex_level == self.level {
            self.saved_scalar = Some(token.expect("the lexer keeps the text of a string"));
        }
    }
}

impl JsonSemAction for JHashState {
    /// `hash_object_field_start`.
    fn object_field_start(
        &mut self,
        lex: &JsonLexContext<'_>,
        _fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        self.field_start(lex);
        Ok(())
    }

    /// `hash_object_field_end`.
    fn object_field_end(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: Option<&str>,
        isnull: bool,
    ) -> Result<()> {
        self.field_end(lex, fname, isnull);
        Ok(())
    }

    /// `hash_array_start`.
    fn array_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on an array", self.function_name),
            ));
        }
        Ok(())
    }

    /// `hash_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on a scalar", self.function_name),
            ));
        }
        JHashState::scalar(self, lex, token);
        Ok(())
    }
}

/// `json_to_recordset(json)`: one row for each object of the array, as
/// [json_to_record] makes it.
fn json_to_recordset(call: &Call<'_>) -> Result<Rows> {
    populate_recordset_worker(call, "json_to_recordset", true)
}

/// `jsonb_to_recordset(jsonb)`: [json_to_recordset] of a `jsonb` value.
fn jsonb_to_recordset(call: &Call<'_>) -> Result<Rows> {
    populate_recordset_worker(call, "jsonb_to_recordset", false)
}

/// `populate_recordset_worker` for the functions with no record argument
/// (`have_record_arg` false).
fn populate_recordset_worker(
    call: &Call<'_>,
    funcname: &'static str,
    is_json: bool,
) -> Result<Rows> {
    let tupdesc = get_record_type_from_query(call, funcname)?;

    // A NULL JSON value has no rows.
    if call.is_null(0) {
        return Ok(rows(Vec::new()));
    }

    let mut result = Vec::new();
    if is_json {
        let mut state = PopulateRecordsetState {
            call,
            tupdesc,
            fields: JHashState {
                function_name: funcname,
                hash: HashMap::new(),
                saved_scalar: None,
                save_json_start: None,
                saved_token_type: JsonTokenType::Invalid,
                level: 2,
            },
            rows: Vec::new(),
        };
        let mut lex = make_json_lex_context(call.text(0), true);
        pg_parse_json_or_ereport(&mut lex, &mut state)?;
        result = state.rows;
    } else {
        let jb = get_jsonb(call.datum(0));

        if jb.is_scalar() || !jb.is_array() {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {funcname} on a non-array"),
            ));
        }

        let mut it = jsonb_iterator_init(jb);
        let mut v = JsonbValue::Null;
        let mut skip_nested = false;
        loop {
            let r = jsonb_iterator_next(&mut it, &mut v, skip_nested);
            if r == JsonbIteratorToken::Done {
                break;
            }
            skip_nested = true;

            if r == JsonbIteratorToken::Elem {
                let JsonbValue::Binary(container) = v else {
                    return Err(not_an_array_of_objects(funcname));
                };
                if !container.is_object() {
                    return Err(not_an_array_of_objects(funcname));
                }
                result.push(populate_record(call, tupdesc, &JsObject::Jsonb(container))?);
            }
        }
    }
    Ok(rows(result))
}

/// The error of an element of the array of `funcname` that is not an
/// object.
fn not_an_array_of_objects(funcname: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("argument of {funcname} must be an array of objects"),
    )
}

/// `PopulateRecordsetState` of a `json` text: the rows of the objects of
/// the array.
struct PopulateRecordsetState<'c, 'a> {
    call: &'c Call<'a>,
    tupdesc: &'a [ResultColumn],
    /// The fields of the current object.
    fields: JHashState,
    rows: Vec<Vec<Value>>,
}

impl JsonSemAction for PopulateRecordsetState<'_, '_> {
    /// `populate_recordset_object_start`.
    fn object_start(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        // An object at the top level: the text must be an array.
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on an object", self.fields.function_name),
            ));
        }

        // An object in an object of the array needs nothing.
        if lex.lex_level > 1 {
            return Ok(());
        }

        // An object of the array: a new hash for its fields.
        self.fields.hash = HashMap::new();
        Ok(())
    }

    /// `populate_recordset_object_end`.
    fn object_end(&mut self, lex: &JsonLexContext<'_>) -> Result<()> {
        // An object in an object of the array needs nothing.
        if lex.lex_level > 1 {
            return Ok(());
        }

        // The row of an object of the array.
        let obj = JsObject::Json(std::mem::take(&mut self.fields.hash));
        self.rows
            .push(populate_record(self.call, self.tupdesc, &obj)?);
        Ok(())
    }

    /// `populate_recordset_array_element_start`.
    fn array_element_start(&mut self, lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        if lex.lex_level == 1 && lex.token_type != JsonTokenType::ObjectStart {
            return Err(not_an_array_of_objects(self.fields.function_name));
        }
        Ok(())
    }

    /// `populate_recordset_scalar`.
    fn scalar(
        &mut self,
        lex: &JsonLexContext<'_>,
        token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        if lex.lex_level == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("cannot call {} on a scalar", self.fields.function_name),
            ));
        }
        self.fields.scalar(lex, token);
        Ok(())
    }

    /// `populate_recordset_object_field_start`.
    fn object_field_start(
        &mut self,
        lex: &JsonLexContext<'_>,
        _fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        self.fields.field_start(lex);
        Ok(())
    }

    /// `populate_recordset_object_field_end`.
    fn object_field_end(
        &mut self,
        lex: &JsonLexContext<'_>,
        fname: Option<&str>,
        isnull: bool,
    ) -> Result<()> {
        self.fields.field_end(lex, fname, isnull);
        Ok(())
    }
}

/// The rows of a function that returns a set. PostgreSQL puts the rows in
/// a tuple store, or gives one row for each call of the function.
fn rows(rows: Vec<Vec<Value>>) -> Rows {
    Box::new(rows.into_iter().map(Ok))
}

/// `strtoint` of `src/common/string.c` with the test that each caller here
/// makes after it: the `int` that the whole of `text` is the text of, or
/// None. As `strtol`, it accepts white space and a sign before the digits.
fn strtoint_whole(text: &str) -> Option<i32> {
    let bytes = text.as_bytes();
    let mut at = 0;
    while bytes
        .get(at)
        .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))
    {
        at += 1;
    }
    let negative = match bytes.get(at) {
        Some(b'-') => {
            at += 1;
            true
        }
        Some(b'+') => {
            at += 1;
            false
        }
        _ => false,
    };

    let digits = &bytes[at..];
    if digits.is_empty() {
        return None;
    }
    let mut value: i64 = 0;
    for digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value * 10 + i64::from(digit - b'0');
        // The value is out of the range of an `int`.
        if value > i64::from(i32::MAX) + 1 {
            return None;
        }
    }
    i32::try_from(if negative { -value } else { value }).ok()
}

/// `pg_parse_json_or_ereport` and `pg_parse_json_or_errsave`:
/// [pg_parse_json] with the error of PostgreSQL for a text that is not
/// JSON. A caller that wants a soft error reads the `Err`.
pub(super) fn pg_parse_json_or_ereport(
    lex: &mut JsonLexContext<'_>,
    sem: &mut dyn JsonSemAction,
) -> Result<()> {
    pg_parse_json(lex, sem).map_err(|error| json_errsave_error(error, lex))
}

/// `makeJsonLexContext`: a lexer of the text `json`.
pub(super) fn make_json_lex_context(json: &str, need_escapes: bool) -> JsonLexContext<'_> {
    make_json_lex_context_cstring_len(json, need_escapes)
}

/// `json_errsave_error`: the error of PostgreSQL for the parse error
/// `error`, which the lexer `lex` found.
// FIXME(pg-errcontext): PostgreSQL adds the CONTEXT line of
// [report_json_context] to the two errors. An error here has no field for
// a context. Such a field in `DialectError` replaces this.
pub(super) fn json_errsave_error(
    error: JsonParseErrorType,
    lex: &JsonLexContext<'_>,
) -> LimboError {
    match error {
        JsonParseErrorType::UnicodeCodePointZero => Report::new(
            ERRCODE_UNTRANSLATABLE_CHARACTER,
            "unsupported Unicode escape sequence",
        )
        .detail(json_errdetail(&error, lex))
        .into(),
        // The semantic action has the error.
        JsonParseErrorType::SemActionFailed(error) => *error,
        _ => Report::new(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            "invalid input syntax for type json",
        )
        .detail(json_errdetail(&error, lex))
        .into(),
    }
}

/// `report_json_context`: the CONTEXT line of an error in a JSON text.
/// `lex.token_terminator` is the place of the error.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "an error has no field for a context")
)]
fn report_json_context(lex: &JsonLexContext<'_>) -> String {
    let input = lex.input.as_bytes();

    // The part of the input to show.
    let line_start = lex.line_start;
    let mut context_start = line_start;
    let context_end = lex.token_terminator;
    assert!(context_end >= context_start);

    // Go forward until the start is near the end.
    while context_end - context_start >= 50 {
        // To the next character.
        if input[context_start] >= 0x80 {
            let rest = &lex.input[context_start..context_end];
            context_start += rest.chars().next().map_or(1, char::len_utf8);
        } else {
            context_start += 1;
        }
    }

    // A "..." tells that the part does not start at the start of the line.
    // When at most 3 characters are before the part, show the whole line.
    if context_start - line_start <= 3 {
        context_start = line_start;
    }

    let ctxt = &lex.input[context_start..context_end];

    // A "..." before the part when it does not start at the start of the
    // line, and after it when it does not end at the end of the line.
    let prefix = if context_start > line_start {
        "..."
    } else {
        ""
    };
    let suffix = if lex.token_type != JsonTokenType::End
        && context_end < input.len()
        && input[context_end] != b'\n'
        && input[context_end] != b'\r'
    {
        "..."
    } else {
        ""
    };

    format!(
        "JSON data, line {}: {prefix}{ctxt}{suffix}",
        lex.line_number
    )
}

/// `JsonTypeCategory`: how a value of a type is written as JSON.
/// `JSONTYPE_CAST` is not here: see [json_categorize_type].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JsonTypeCategory {
    /// A NULL, whose type was not looked at.
    Null,
    Bool,
    Numeric,
    Date,
    Timestamp,
    Timestamptz,
    /// `json`, and `jsonb` when the result is not `jsonb`.
    Json,
    /// `jsonb` when the result is `jsonb`.
    Jsonb,
    Array,
    Composite,
    Other,
}

/// The pg_type row that [json_categorize_type] names and that
/// `lsyscache.rs` does not have.
const JSONBOID: Oid = 3802;

/// The pg_proc rows that [json_categorize_type] names.
const F_BOOLOUT: Oid = 1243;
const F_DATE_OUT: Oid = 1085;
const F_TIMESTAMP_OUT: Oid = 1313;
const F_TIMESTAMPTZ_OUT: Oid = 1151;
const F_ARRAY_OUT: Oid = 751;
const F_RECORD_OUT: Oid = 2291;

/// `json_categorize_type`: the category of the type `typoid` and the
/// output function of the type.
///
/// With `is_jsonb`, the result is for a conversion to `jsonb`.
///
/// For a type that is not built-in, PostgreSQL looks in pg_cast for a cast
/// to json and then uses its function (`JSONTYPE_CAST`). tursopg refuses
/// CREATE CAST, so pg_cast has no such cast, and such a type is in the
/// category of the other types, as in PostgreSQL when it has no cast.
pub(super) fn json_categorize_type(
    session: &dyn Session,
    typoid: Oid,
    is_jsonb: bool,
) -> Result<(JsonTypeCategory, Oid)> {
    // Look through a domain.
    let typoid = get_base_type(session, typoid)?;
    let output_function =
        || get_type_io_data(session, typoid, IOFuncSelector::Output).map(|io| io.func);

    Ok(match typoid {
        BOOLOID => (JsonTypeCategory::Bool, F_BOOLOUT),
        INT2OID | INT4OID | INT8OID | FLOAT4OID | FLOAT8OID | NUMERICOID => {
            (JsonTypeCategory::Numeric, output_function()?)
        }
        DATEOID => (JsonTypeCategory::Date, F_DATE_OUT),
        TIMESTAMPOID => (JsonTypeCategory::Timestamp, F_TIMESTAMP_OUT),
        TIMESTAMPTZOID => (JsonTypeCategory::Timestamptz, F_TIMESTAMPTZ_OUT),
        JSONOID => (JsonTypeCategory::Json, output_function()?),
        JSONBOID if is_jsonb => (JsonTypeCategory::Jsonb, output_function()?),
        JSONBOID => (JsonTypeCategory::Json, output_function()?),
        ANYARRAYOID | ANYCOMPATIBLEARRAYOID | RECORDARRAYOID => {
            (JsonTypeCategory::Array, F_ARRAY_OUT)
        }
        _ if type_is_array(session, typoid)? => (JsonTypeCategory::Array, F_ARRAY_OUT),
        _ if type_is_rowtype(session, typoid)? => (JsonTypeCategory::Composite, F_RECORD_OUT),
        // Another built-in type.
        _ => (JsonTypeCategory::Other, output_function()?),
    })
}

#[cfg(test)]
pub(super) mod test_values;

#[cfg(test)]
pub(super) mod tests {
    use super::test_values::{
        Error, Expected, ARRAY_ELEMENTS, CHANGES, EACH, ELEMENTS, FIELDS, KEYS, LENGTHS, PATHS,
    };
    use super::*;
    use crate::functions::arrayfuncs::construct_md_array;
    use crate::functions::arrayfuncs::tests::array;
    use crate::functions::json::tests::{jsonb, t};
    use crate::functions::lsyscache::{TEXTARRAYOID, TEXTOID};
    use crate::functions::tests::{call, call_set, i, row_of, run};

    /// An action that does nothing.
    struct NoAction;

    impl JsonSemAction for NoAction {}

    /// The SQLSTATE, the message, the DETAIL and the CONTEXT of the error
    /// of the JSON text `json`. `need_escapes` is set for `jsonb`.
    fn parse_error_of(json: &str, need_escapes: bool) -> (&'static str, String, String, String) {
        let mut lex = make_json_lex_context(json, need_escapes);
        let error = pg_parse_json(&mut lex, &mut NoAction).unwrap_err();
        let context = report_json_context(&lex);
        match json_errsave_error(error, &lex) {
            LimboError::Dialect(error) => (
                error.code,
                error.message,
                error.detail.unwrap_or_default(),
                context,
            ),
            other => panic!("{other:?}"),
        }
    }

    /// `select '..'::json` on the reference server gives each error:
    /// SQLSTATE 22P02, `invalid input syntax for type json`, and the DETAIL
    /// and the CONTEXT here.
    #[test]
    fn a_text_that_is_not_json_has_the_detail_and_the_context_of_postgresql() {
        let long_line = format!("{{\"a\": \"{}\", \"d\": tru}}", "x".repeat(60));
        let many_e = format!(
            "{{\"é\":1,\"{}{}\": x}}",
            "long ".repeat(16),
            "é ".repeat(16).trim_end()
        );
        let cases: &[(&str, &str, &str)] = &[
            (
                "{\"a\":1,}",
                "Expected string, but found \"}\".",
                "{\"a\":1,}",
            ),
            ("[1,2", "The input string ended unexpectedly.", "[1,2"),
            ("\"abc", "Token \"\"abc\" is invalid.", "\"abc"),
            (
                "\"a\tb\"",
                "Character with value 0x09 must be escaped.",
                "\"a...",
            ),
            (
                "{\"a\" 1}",
                "Expected \":\", but found \"1\".",
                "{\"a\" 1...",
            ),
            (
                "{1:2}",
                "Expected string or \"}\", but found \"1\".",
                "{1...",
            ),
            ("[1,]", "Expected JSON value, but found \"]\".", "[1,]"),
            ("nul", "Token \"nul\" is invalid.", "nul"),
            ("01", "Token \"01\" is invalid.", "01"),
            ("1.", "Token \"1.\" is invalid.", "1."),
            ("1e", "Token \"1e\" is invalid.", "1e"),
            ("-", "Token \"-\" is invalid.", "-"),
            ("1a", "Token \"1a\" is invalid.", "1a"),
            ("", "The input string ended unexpectedly.", ""),
            ("   ", "The input string ended unexpectedly.", "   "),
            ("{\"a\":1} x", "Token \"x\" is invalid.", "{\"a\":1} x"),
            (
                "\"\\u00\"",
                "\"\\u\" must be followed by four hexadecimal digits.",
                "\"\\u00\"",
            ),
            ("\"\\x\"", "Escape sequence \"\\x\" is invalid.", "\"\\x..."),
            (
                "[1 2]",
                "Expected \",\" or \"]\", but found \"2\".",
                "[1 2...",
            ),
            (
                "{\"a\":}",
                "Expected JSON value, but found \"}\".",
                "{\"a\":}",
            ),
            ("{\"a\"", "The input string ended unexpectedly.", "{\"a\""),
            ("{", "The input string ended unexpectedly.", "{"),
            ("[", "The input string ended unexpectedly.", "["),
            ("\"\\é\"", "Escape sequence \"\\é\" is invalid.", "\"\\é..."),
            ("é", "Token \"é\" is invalid.", "é"),
            (
                "{\"a\":1}}",
                "Expected end of input, but found \"}\".",
                "{\"a\":1}}",
            ),
            ("1 2", "Expected end of input, but found \"2\".", "1 2"),
            (
                "true false",
                "Expected end of input, but found \"false\".",
                "true false",
            ),
            ("+1", "Token \"+\" is invalid.", "+..."),
            (".5", "Token \".\" is invalid.", "...."),
            (
                &long_line,
                "Token \"tru\" is invalid.",
                "...xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\", \"d\": tru...",
            ),
            (
                &many_e,
                "Token \"x\" is invalid.",
                "... é é é é é é é é é é é é é é é\": x...",
            ),
        ];
        for (json, detail, context) in cases {
            let (code, message, got_detail, got_context) = parse_error_of(json, false);
            assert_eq!(code, "22P02", "{json}");
            assert_eq!(message, "invalid input syntax for type json", "{json}");
            assert_eq!(got_detail, *detail, "{json}");
            assert_eq!(
                got_context,
                format!("JSON data, line 1: {context}"),
                "{json}"
            );
        }
    }

    /// The reference server gives `JSON data, line 3: "c":"xx", "d": tru...`
    /// for this text.
    #[test]
    fn the_context_has_the_number_of_the_line() {
        let (.., context) = parse_error_of("{\"a\":1,\n\"b\":2,\n\"c\":\"xx\", \"d\": tru}", false);
        assert_eq!(context, "JSON data, line 3: \"c\":\"xx\", \"d\": tru...");
    }

    /// `select '..'::jsonb` on the reference server gives each error. A
    /// `json` keeps these texts.
    #[test]
    fn a_jsonb_refuses_the_escapes_that_a_text_cannot_have() {
        let low = "Unicode low surrogate must follow a high surrogate.";
        let cases: &[(&str, &str, &str, &str)] = &[
            ("\"\\ud83d\"", "22P02", low, "\"\\ud83d\""),
            ("\"\\ude04\"", "22P02", low, "\"\\ude04..."),
            (
                "\"\\ud83d\\ud83d\"",
                "22P02",
                "Unicode high surrogate must not follow a high surrogate.",
                "\"\\ud83d\\ud83d...",
            ),
            ("\"\\ud83dX\"", "22P02", low, "\"\\ud83dX..."),
            ("\"\\ud83d\\n\"", "22P02", low, "\"\\ud83d\\n..."),
            (
                "\"\\u0000\"",
                "22P05",
                "\\u0000 cannot be converted to text.",
                "\"\\u0000...",
            ),
        ];
        for (json, code, detail, context) in cases {
            let (got_code, message, got_detail, got_context) = parse_error_of(json, true);
            assert_eq!(got_code, *code, "{json}");
            let expected = if *code == "22P05" {
                "unsupported Unicode escape sequence"
            } else {
                "invalid input syntax for type json"
            };
            assert_eq!(message, expected, "{json}");
            assert_eq!(got_detail, *detail, "{json}");
            assert_eq!(
                got_context,
                format!("JSON data, line 1: {context}"),
                "{json}"
            );
            // The lexer of `json` does not read the escapes.
            let mut lex = make_json_lex_context(json, false);
            pg_parse_json(&mut lex, &mut NoAction).unwrap();
        }
    }

    /// The result of a call in the form of the expected values of
    /// `test_values.rs`.
    type Outcome<T> = std::result::Result<T, (String, String, String, String)>;

    fn outcome_of<T>(result: Result<T>) -> Outcome<T> {
        result.map_err(|error| match error {
            LimboError::Dialect(error) => (
                error.code.to_string(),
                error.message,
                error.detail.unwrap_or_default(),
                error.hint.unwrap_or_default(),
            ),
            other => panic!("{other:?}"),
        })
    }

    fn error_of_values(error: &Error) -> (String, String, String, String) {
        let (code, message, detail, hint) = *error;
        (
            code.to_string(),
            message.to_string(),
            detail.to_string(),
            hint.to_string(),
        )
    }

    /// A NULL as None, a text as it is, and a `jsonb` as its text.
    fn text_of_datum(value: Value) -> Option<String> {
        match value {
            Value::Null => None,
            Value::Text(_) => Some(datum::get_text(&value).to_string()),
            Value::Blob(_) => Some(datum::get_text(&run("jsonb_out", &[value])).to_string()),
            other => panic!("{other:?}"),
        }
    }

    /// Compares the result of a function that returns one value with the
    /// result of PostgreSQL.
    #[track_caller]
    pub(in crate::functions) fn assert_value(
        result: Result<Value>,
        expected: &Expected,
        what: &str,
    ) {
        let got = outcome_of(result).map(text_of_datum);
        let expected = expected
            .as_ref()
            .map(|value| value.map(str::to_string))
            .map_err(error_of_values);
        assert_eq!(got, expected, "{what}");
    }

    /// The four results of a row of `FIELDS`, `ELEMENTS` or `PATHS` are for
    /// `json`, `json` as a text, `jsonb`, and `jsonb` as a text.
    const JSON_THEN_JSONB: [bool; 4] = [false, false, true, true];

    #[test]
    fn the_value_of_a_key() {
        let symbols = [
            "json_object_field",
            "json_object_field_text",
            "jsonb_object_field",
            "jsonb_object_field_text",
        ];
        for (json, key, expected) in FIELDS {
            for n in 0..4 {
                let value = if JSON_THEN_JSONB[n] {
                    jsonb(json)
                } else {
                    t(json)
                };
                assert_value(
                    call(symbols[n], &[value, t(key)]),
                    &expected[n],
                    &format!("{}({json}, {key})", symbols[n]),
                );
            }
        }
    }

    #[test]
    fn the_element_at_an_index() {
        let symbols = [
            "json_array_element",
            "json_array_element_text",
            "jsonb_array_element",
            "jsonb_array_element_text",
        ];
        for (json, index, expected) in ELEMENTS {
            for n in 0..4 {
                let value = if JSON_THEN_JSONB[n] {
                    jsonb(json)
                } else {
                    t(json)
                };
                assert_value(
                    call(symbols[n], &[value, i(*index)]),
                    &expected[n],
                    &format!("{}({json}, {index})", symbols[n]),
                );
            }
        }
    }

    /// The `text[]` with the elements `path`.
    fn text_array(path: &[Option<&str>]) -> Value {
        let elems: Vec<Value> = path
            .iter()
            .map(|elem| elem.map_or(Value::Null, datum::text))
            .collect();
        construct_md_array(&elems, &[path.len() as i32], &[1], TEXTOID).unwrap()
    }

    #[test]
    fn the_value_at_a_path() {
        let symbols = [
            "json_extract_path",
            "json_extract_path_text",
            "jsonb_extract_path",
            "jsonb_extract_path_text",
        ];
        for (json, path, expected) in PATHS {
            for n in 0..4 {
                let value = if JSON_THEN_JSONB[n] {
                    jsonb(json)
                } else {
                    t(json)
                };
                assert_value(
                    call(symbols[n], &[value, text_array(path)]),
                    &expected[n],
                    &format!("{}({json}, {path:?})", symbols[n]),
                );
            }
        }
    }

    #[test]
    fn the_length_of_an_array() {
        for (json, expected) in LENGTHS {
            let length = |value: Value| datum::text(datum::get_int32(&value).to_string());
            assert_value(
                call("json_array_length", &[t(json)]).map(length),
                &expected[0],
                json,
            );
            assert_value(
                call("jsonb_array_length", &[jsonb(json)]).map(length),
                &expected[1],
                json,
            );
        }
    }

    #[test]
    fn the_keys_of_an_object() {
        for (json, expected) in KEYS {
            let calls = [
                ("json_object_keys", t(json)),
                ("jsonb_object_keys", jsonb(json)),
            ];
            for ((symbol, value), expected) in calls.into_iter().zip(expected) {
                let keys = outcome_of(call_set(symbol, &[value])).map(|rows| {
                    rows.into_iter()
                        .map(|row| {
                            let [key] = row.try_into().unwrap();
                            datum::get_text(&key).to_string()
                        })
                        .collect::<Vec<_>>()
                });
                let expected = expected
                    .map(|keys| keys.iter().map(|key| key.to_string()).collect::<Vec<_>>())
                    .map_err(|error| error_of_values(&error));
                assert_eq!(keys, expected, "{symbol}({json})");
            }
        }
    }

    #[test]
    fn the_pairs_of_an_object() {
        let symbols = [
            "json_each",
            "json_each_text",
            "jsonb_each",
            "jsonb_each_text",
        ];
        for (json, expected) in EACH {
            for n in 0..4 {
                let value = if JSON_THEN_JSONB[n] {
                    jsonb(json)
                } else {
                    t(json)
                };
                let rows = outcome_of(call_set(symbols[n], &[value])).map(|rows| {
                    rows.into_iter()
                        .map(|row| {
                            let [key, value] = row.try_into().unwrap();
                            (datum::get_text(&key).to_string(), text_of_datum(value))
                        })
                        .collect::<Vec<_>>()
                });
                let expected = expected[n]
                    .map(|rows| {
                        rows.iter()
                            .map(|(key, value)| (key.to_string(), value.map(str::to_string)))
                            .collect::<Vec<_>>()
                    })
                    .map_err(|error| error_of_values(&error));
                assert_eq!(rows, expected, "{}({json})", symbols[n]);
            }
        }
    }

    #[test]
    fn the_elements_of_an_array() {
        let symbols = [
            "json_array_elements",
            "json_array_elements_text",
            "jsonb_array_elements",
            "jsonb_array_elements_text",
        ];
        for (json, expected) in ARRAY_ELEMENTS {
            for n in 0..4 {
                let value = if JSON_THEN_JSONB[n] {
                    jsonb(json)
                } else {
                    t(json)
                };
                let rows = outcome_of(call_set(symbols[n], &[value])).map(|rows| {
                    rows.into_iter()
                        .map(|row| {
                            let [value] = row.try_into().unwrap();
                            text_of_datum(value)
                        })
                        .collect::<Vec<_>>()
                });
                let expected = expected[n]
                    .map(|rows| {
                        rows.iter()
                            .map(|value| value.map(str::to_string))
                            .collect::<Vec<_>>()
                    })
                    .map_err(|error| error_of_values(&error));
                assert_eq!(rows, expected, "{}({json})", symbols[n]);
            }
        }
    }

    /// The value of the type `type_oid` that the text `text` is.
    fn argument(type_oid: Oid, text: Option<&str>) -> Value {
        let Some(text) = text else {
            return Value::Null;
        };
        match type_oid {
            BOOLOID => datum::bool(text == "t"),
            INT4OID => datum::int32(text.parse().unwrap()),
            JSONOID | TEXTOID => t(text),
            JSONBOID => jsonb(text),
            TEXTARRAYOID => array(text, TEXTOID),
            other => panic!("no argument has the type {other}"),
        }
    }

    #[test]
    fn the_functions_that_change_a_value() {
        for (symbol, args, expected) in CHANGES {
            let types = row_of(symbol).proargtypes;
            assert_eq!(types.len(), args.len());
            let values: Vec<Value> = types
                .iter()
                .zip(*args)
                .map(|(type_oid, text)| argument(*type_oid, *text))
                .collect();
            let what = format!("{symbol}({args:?})");
            let result = call(symbol, &values);
            // The stored form is the one that `jsonb_in` makes.
            if let (Ok(result @ Value::Blob(_)), Ok(Some(text))) = (&result, expected) {
                assert_eq!(*result, jsonb(text), "{what}");
            }
            assert_value(result, expected, &what);
        }
    }

    /// `select json_strip_nulls('[1,null,{"a":null}]')`, and the same for
    /// `jsonb_strip_nulls`: the second argument can be missing in a call
    /// that does not go through the defaults of `pg_proc`.
    #[test]
    fn strip_nulls_with_one_argument() {
        let json = "[1,null,{\"a\":null}]";
        assert_eq!(run("json_strip_nulls", &[t(json)]), t("[1,null,{}]"));
        assert_eq!(
            run("jsonb_strip_nulls", &[jsonb(json)]),
            jsonb("[1, null, {}]")
        );
    }

    /// `strtol` of C on each text, and whether the whole text is a number
    /// in the range of `int`.
    #[test]
    fn strtoint_whole_reads_what_strtol_reads() {
        assert_eq!(strtoint_whole("12"), Some(12));
        assert_eq!(strtoint_whole(" \t\n-12"), Some(-12));
        assert_eq!(strtoint_whole("+7"), Some(7));
        assert_eq!(strtoint_whole("2147483647"), Some(i32::MAX));
        assert_eq!(strtoint_whole("-2147483648"), Some(i32::MIN));
        assert_eq!(strtoint_whole("2147483648"), None);
        assert_eq!(strtoint_whole("99999999999999999999999"), None);
        assert_eq!(strtoint_whole(""), None);
        assert_eq!(strtoint_whole("-"), None);
        assert_eq!(strtoint_whole("1 "), None);
        assert_eq!(strtoint_whole("1x"), None);
        assert_eq!(strtoint_whole("- 1"), None);
    }
}
