//! Ports of `src/backend/utils/adt/pseudotypes.c`: the input and output
//! functions of the pseudo-types, and of `pg_node_tree` and
//! `pg_ddl_command`.
//!
//! Most of them only raise an error, because a value of the type has no
//! text form. The C file makes those functions with macros, and so does
//! this module.
//!
//! # The stored form
//!
//! A `void` is the integer 0: the datum of `PG_RETURN_VOID`, which is not
//! NULL. [void] writes it. A `cstring` is a text ([crate::functions::datum]). The
//! other pseudo-types have no values of their own: a value of `anyarray`
//! is a value of an array type, and so on. A `pg_node_tree` has the form of
//! a `text`.

use turso_core::{Result, Value};
use turso_pg_catalog::{Oid, PgProc};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED};
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    cstring_in,
    cstring_out,
    cstring_recv,
    cstring_send,
    anyarray_in,
    anyarray_recv,
    anyarray_out,
    anyarray_send,
    anycompatiblearray_in,
    anycompatiblearray_recv,
    anycompatiblearray_out,
    anycompatiblearray_send,
    anyenum_in,
    anyenum_out,
    anyrange_in,
    anyrange_out,
    anycompatiblerange_in,
    anycompatiblerange_out,
    anymultirange_in,
    anymultirange_out,
    anycompatiblemultirange_in,
    anycompatiblemultirange_out,
    void_in,
    void_out,
    void_recv,
    void_send,
    shell_in,
    shell_out,
    pg_node_tree_in,
    pg_node_tree_recv,
    pg_node_tree_out,
    pg_node_tree_send,
    pg_ddl_command_in,
    pg_ddl_command_out,
    pg_ddl_command_recv,
    pg_ddl_command_send,
    any_in,
    any_out,
    trigger_in,
    trigger_out,
    event_trigger_in,
    event_trigger_out,
    language_handler_in,
    language_handler_out,
    fdw_handler_in,
    fdw_handler_out,
    table_am_handler_in,
    table_am_handler_out,
    index_am_handler_in,
    index_am_handler_out,
    tsm_handler_in,
    tsm_handler_out,
    internal_in,
    internal_out,
    anyelement_in,
    anyelement_out,
    anynonarray_in,
    anynonarray_out,
    anycompatible_in,
    anycompatible_out,
    anycompatiblenonarray_in,
    anycompatiblenonarray_out,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `PG_RETURN_VOID`: the value of the type `void`.
pub(super) fn void() -> Value {
    Value::from_i64(0)
}

// The pg_proc rows of the functions that an output function here runs in
// its place.
const F_TEXTOUT: Oid = 47;
const F_ARRAY_OUT: Oid = 751;
const F_ARRAY_SEND: Oid = 2401;
const F_TEXTSEND: Oid = 2415;
const F_ENUM_OUT: Oid = 3507;
const F_RANGE_OUT: Oid = 3835;
const F_MULTIRANGE_OUT: Oid = 4232;

/// The macros `PSEUDOTYPE_DUMMY_INPUT_FUNC` and
/// `PSEUDOTYPE_DUMMY_RECEIVE_FUNC`: a function that refuses each input.
macro_rules! pseudotype_dummy_input_func {
    ($($name:ident($typname:literal);)*) => {$(
        fn $name(_call: &Call<'_>) -> Result<Value> {
            Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                concat!("cannot accept a value of type ", $typname),
            ))
        }
    )*};
}

/// The output halves of the macros `PSEUDOTYPE_DUMMY_IO_FUNCS` and
/// `PSEUDOTYPE_DUMMY_BINARY_IO_FUNCS`: a function that refuses each value.
macro_rules! pseudotype_dummy_output_func {
    ($($name:ident($typname:literal);)*) => {$(
        fn $name(_call: &Call<'_>) -> Result<Value> {
            Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                concat!("cannot display a value of type ", $typname),
            ))
        }
    )*};
}

// `cstring` is a pseudo-type so that no table has a column of it. But it
// is a type that works, with a full set of input and output functions.
// They let a statement call the input function of a type by hand.

fn cstring_in(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.cstring(0)))
}

fn cstring_out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.cstring(0)))
}

fn cstring_recv(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(pq_getmsgtext(call.bytea(0))?))
}

// FIXME(pg-encoding): `pq_sendtext` converts the text from the encoding of
// the database to the encoding of the client. tursopg has UTF8 for both. A
// conversion when `client_encoding` is not UTF8 replaces the copy.
fn cstring_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.cstring(0).as_bytes().to_vec()))
}

// `anyarray` has an output function so that a statement can show a column
// of pg_statistic. It has no input.
pseudotype_dummy_input_func! {
    anyarray_in("anyarray");
    anyarray_recv("anyarray");
}

fn anyarray_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_ARRAY_OUT, call)
}

fn anyarray_send(call: &Call<'_>) -> Result<Value> {
    same_call(F_ARRAY_SEND, call)
}

pseudotype_dummy_input_func! {
    anycompatiblearray_in("anycompatiblearray");
    anycompatiblearray_recv("anycompatiblearray");
}

fn anycompatiblearray_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_ARRAY_OUT, call)
}

fn anycompatiblearray_send(call: &Call<'_>) -> Result<Value> {
    same_call(F_ARRAY_SEND, call)
}

pseudotype_dummy_input_func! {
    anyenum_in("anyenum");
}

fn anyenum_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_ENUM_OUT, call)
}

pseudotype_dummy_input_func! {
    anyrange_in("anyrange");
}

fn anyrange_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_RANGE_OUT, call)
}

pseudotype_dummy_input_func! {
    anycompatiblerange_in("anycompatiblerange");
}

fn anycompatiblerange_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_RANGE_OUT, call)
}

pseudotype_dummy_input_func! {
    anymultirange_in("anymultirange");
}

fn anymultirange_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_MULTIRANGE_OUT, call)
}

pseudotype_dummy_input_func! {
    anycompatiblemultirange_in("anycompatiblemultirange");
}

fn anycompatiblemultirange_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_MULTIRANGE_OUT, call)
}

// `void_in` exists so that a function of a procedural language can return
// `void`: the value that the language returns is ignored. `void_out` and
// `void_send` exist so that a SELECT can show the result of a function
// that returns `void`.

fn void_in(_call: &Call<'_>) -> Result<Value> {
    Ok(void())
}

fn void_out(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(""))
}

/// Reads no bytes. The caller refuses a message that has bytes left, so
/// only an empty message is a `void`.
fn void_recv(_call: &Call<'_>) -> Result<Value> {
    Ok(void())
}

fn void_send(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(Vec::new()))
}

// pg_type has `shell_in` and `shell_out` for a shell type: a type that is
// declared but not yet defined. Nothing reaches them when the code tests
// `typisdefined` first.

fn shell_in(_call: &Call<'_>) -> Result<Value> {
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "cannot accept a value of a shell type",
    ))
}

fn shell_out(_call: &Call<'_>) -> Result<Value> {
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "cannot display a value of a shell type",
    ))
}

// `pg_node_tree` is not a pseudo-type: a column of a table can have it.
// It has no input, because the functions that read such a value are not
// safe on a value that is not well formed. It has an output.
pseudotype_dummy_input_func! {
    pg_node_tree_in("pg_node_tree");
    pg_node_tree_recv("pg_node_tree");
}

fn pg_node_tree_out(call: &Call<'_>) -> Result<Value> {
    same_call(F_TEXTOUT, call)
}

fn pg_node_tree_send(call: &Call<'_>) -> Result<Value> {
    same_call(F_TEXTSEND, call)
}

// `pg_ddl_command` is not a pseudo-type either. It has no text form.
pseudotype_dummy_input_func! {
    pg_ddl_command_in("pg_ddl_command");
    pg_ddl_command_recv("pg_ddl_command");
}
pseudotype_dummy_output_func! {
    pg_ddl_command_out("pg_ddl_command");
    pg_ddl_command_send("pg_ddl_command");
}

// The other pseudo-types have no input and no output.
pseudotype_dummy_input_func! {
    any_in("any");
    trigger_in("trigger");
    event_trigger_in("event_trigger");
    language_handler_in("language_handler");
    fdw_handler_in("fdw_handler");
    table_am_handler_in("table_am_handler");
    index_am_handler_in("index_am_handler");
    tsm_handler_in("tsm_handler");
    internal_in("internal");
    anyelement_in("anyelement");
    anynonarray_in("anynonarray");
    anycompatible_in("anycompatible");
    anycompatiblenonarray_in("anycompatiblenonarray");
}
pseudotype_dummy_output_func! {
    any_out("any");
    trigger_out("trigger");
    event_trigger_out("event_trigger");
    language_handler_out("language_handler");
    fdw_handler_out("fdw_handler");
    table_am_handler_out("table_am_handler");
    index_am_handler_out("index_am_handler");
    tsm_handler_out("tsm_handler");
    internal_out("internal");
    anyelement_out("anyelement");
    anynonarray_out("anynonarray");
    anycompatible_out("anycompatible");
    anycompatiblenonarray_out("anycompatiblenonarray");
}

/// `return function(fcinfo)` of C: runs the port of the pg_proc row
/// `function` on the arguments and the call site of `call`. Fails with
/// SQLSTATE 0A000 when the function has no port, as
/// [crate::functions::oid_function_call] does.
pub(super) fn same_call(function: Oid, call: &Call<'_>) -> Result<Value> {
    match crate::functions::implementation(function) {
        Some(port) => port(call),
        None => {
            let row = PgProc::by_oid(function).expect("a built-in function");
            Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("function {} is not supported", row.proname),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{error_of, i, row_of, run};

    /// The names of the C functions of the rows above.
    #[test]
    fn the_functions_that_run_in_place_of_another() {
        for (oid, symbol) in [
            (F_TEXTOUT, "textout"),
            (F_ARRAY_OUT, "array_out"),
            (F_ARRAY_SEND, "array_send"),
            (F_TEXTSEND, "textsend"),
            (F_ENUM_OUT, "enum_out"),
            (F_RANGE_OUT, "range_out"),
            (F_MULTIRANGE_OUT, "multirange_out"),
        ] {
            assert_eq!(PgProc::by_oid(oid).unwrap().prosrc, symbol);
        }
    }

    #[test]
    fn cstring() {
        assert_eq!(
            run("cstring_in", &[datum::cstring("abc")]),
            datum::cstring("abc")
        );
        assert_eq!(
            run("cstring_out", &[datum::cstring("abc")]),
            datum::cstring("abc")
        );
        // select cstring_send('häßlich €')
        let wire = vec![
            0x68, 0xc3, 0xa4, 0xc3, 0x9f, 0x6c, 0x69, 0x63, 0x68, 0x20, 0xe2, 0x82, 0xac,
        ];
        assert_eq!(
            run("cstring_send", &[datum::cstring("häßlich €")]),
            datum::bytea(wire.clone())
        );
        assert_eq!(
            run("cstring_send", &[datum::cstring("")]),
            datum::bytea(Vec::new())
        );
        assert_eq!(
            run("cstring_recv", &[datum::bytea(wire)]),
            datum::cstring("häßlich €")
        );
        assert_eq!(
            error_of("cstring_recv", &[datum::bytea(vec![0x61, 0xff])]),
            (
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0xff".to_string()
            )
        );
    }

    /// `select void_in('anything') is null` is false, `void_out` gives an
    /// empty text and `void_send` no bytes.
    #[test]
    fn void_is_a_value() {
        let value = run("void_in", &[datum::cstring("anything")]);
        assert_eq!(value, void());
        assert_ne!(value, Value::Null);
        assert_eq!(run("void_out", &[value.clone()]), datum::cstring(""));
        assert_eq!(run("void_send", &[value]), datum::bytea(Vec::new()));
        assert_eq!(run("void_recv", &[datum::bytea(Vec::new())]), void());
    }

    /// Each function that the C file makes with a macro. The server gave
    /// the same messages for the input functions, in a loop over pg_proc,
    /// and for `any_out`, `anyelement_out`, `anynonarray_out`,
    /// `anycompatible_out` and `anycompatiblenonarray_out`. No statement
    /// can call the other output functions with a value.
    #[test]
    fn dummy_functions_refuse() {
        let dummy_output = [
            "pg_ddl_command",
            "any",
            "trigger",
            "event_trigger",
            "language_handler",
            "fdw_handler",
            "table_am_handler",
            "index_am_handler",
            "tsm_handler",
            "internal",
            "anyelement",
            "anynonarray",
            "anycompatible",
            "anycompatiblenonarray",
        ];
        let mut count = 0;
        for port in PORTS {
            let symbol = port.symbol;
            let (typname, input) = if let Some(typname) = symbol.strip_suffix("_in") {
                (typname, true)
            } else if let Some(typname) = symbol.strip_suffix("_recv") {
                (typname, true)
            } else if let Some(typname) = symbol.strip_suffix("_out") {
                (typname, false)
            } else if let Some(typname) = symbol.strip_suffix("_send") {
                (typname, false)
            } else {
                panic!("{symbol}");
            };
            if matches!(typname, "cstring" | "void" | "shell") {
                continue;
            }
            if !input && !dummy_output.contains(&typname) {
                continue;
            }
            // The argument is not read. The input functions of the range
            // types have three arguments.
            let args = vec![i(0); row_of(symbol).proargtypes.len()];
            let verb = if input { "accept" } else { "display" };
            assert_eq!(
                error_of(symbol, &args),
                ("0A000", format!("cannot {verb} a value of type {typname}")),
                "{symbol}"
            );
            count += 1;
        }
        // 22 input functions, 4 receive functions, 14 output functions and
        // 1 send function.
        assert_eq!(count, 41);
    }

    #[test]
    fn shell_types_refuse() {
        assert_eq!(
            error_of("shell_in", &[datum::cstring("x")]),
            ("0A000", "cannot accept a value of a shell type".to_string())
        );
        assert_eq!(
            error_of("shell_out", &[void()]),
            (
                "0A000",
                "cannot display a value of a shell type".to_string()
            )
        );
    }

    /// `pg_node_tree_out` is `textout` and `pg_node_tree_send` is
    /// `textsend`.
    #[test]
    fn pg_node_tree_has_the_output_of_text() {
        let tree = datum::text("{CONST :consttype 23}");
        assert_eq!(
            run("pg_node_tree_out", &[tree.clone()]),
            datum::cstring("{CONST :consttype 23}")
        );
        assert_eq!(
            run("pg_node_tree_send", &[tree]),
            datum::bytea(b"{CONST :consttype 23}".to_vec())
        );
    }

    /// An output function that runs the function of another family gives
    /// the result of that function, or says that the function has no port.
    #[test]
    fn polymorphic_output_runs_the_function_of_the_real_type() {
        for (symbol, function) in [
            ("anyarray_out", F_ARRAY_OUT),
            ("anycompatiblearray_out", F_ARRAY_OUT),
            ("anyarray_send", F_ARRAY_SEND),
            ("anycompatiblearray_send", F_ARRAY_SEND),
            ("anyenum_out", F_ENUM_OUT),
            ("anyrange_out", F_RANGE_OUT),
            ("anycompatiblerange_out", F_RANGE_OUT),
            ("anymultirange_out", F_MULTIRANGE_OUT),
            ("anycompatiblemultirange_out", F_MULTIRANGE_OUT),
        ] {
            if crate::functions::implementation(function).is_some() {
                continue;
            }
            let proname = PgProc::by_oid(function).unwrap().proname;
            assert_eq!(
                error_of(symbol, &[i(0)]),
                ("0A000", format!("function {proname} is not supported")),
                "{symbol}"
            );
        }
    }
}
