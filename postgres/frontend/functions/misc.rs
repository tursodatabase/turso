//! Ports of `src/backend/utils/adt/misc.c`.
//!
//! Not done:
//! - The functions that read server state (`current_database`,
//!   `current_query`, `pg_tablespace_*`, `pg_sleep`,
//!   `pg_get_catalog_foreign_keys`, `pg_relation_is_updatable`,
//!   `pg_column_is_updatable`, `pg_current_logfile`,
//!   `pg_get_replica_identity_index`, `pg_basetype`, `pg_collation_for`),
//!   and `parse_ident` and `pg_get_keywords`.

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{Oid, PgProc};

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    SoftResult, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_UNSAFE_NEW_ENUM_VALUE_USAGE,
};
use crate::functions::lsyscache::get_type_input_info;
use crate::functions::regproc::soft_input_function;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    pg_num_nulls,
    pg_num_nonnulls,
    pg_typeof,
    pg_input_is_valid,
    any_value_transfn,
    ; row:
    pg_input_error_info,
];

/// `num_nulls(VARIADIC "any")`: the number of NULL arguments.
fn pg_num_nulls(call: &Call<'_>) -> Result<Value> {
    Ok(match count_nulls(call) {
        Some((_, nulls)) => datum::int32(nulls),
        None => Value::Null,
    })
}

/// `num_nonnulls(VARIADIC "any")`: the number of arguments that are not
/// NULL.
fn pg_num_nonnulls(call: &Call<'_>) -> Result<Value> {
    Ok(match count_nulls(call) {
        Some((nargs, nulls)) => datum::int32(nargs - nulls),
        None => Value::Null,
    })
}

/// `count_nulls`: the number of arguments and the number of NULL
/// arguments, or None when the array of a `VARIADIC` call is NULL. Then
/// the number of elements is not known, as in `concat`.
fn count_nulls(call: &Call<'_>) -> Option<(i32, i32)> {
    let count = |nargs: usize, nulls: usize| {
        let nargs = i32::try_from(nargs).expect(
            "a call has at most FUNC_MAX_ARGS arguments and an array at most MaxArraySize elements",
        );
        let nulls = i32::try_from(nulls).expect("the NULL elements are some of the elements");
        (nargs, nulls)
    };
    if call.variadic() {
        assert!(call.nargs() == 1);
        if call.is_null(0) {
            return None;
        }
        let arr = getarg_arraytype(call, 0);
        let nitems = arr.nitems();
        let nulls = (0..nitems).filter(|&i| arr.is_null(i)).count();
        return Some(count(nitems, nulls));
    }
    let nulls = (0..call.nargs()).filter(|&i| call.is_null(i)).count();
    Some(count(call.nargs(), nulls))
}

/// `pg_typeof("any")`: the type of the argument in the expression that
/// calls the function.
fn pg_typeof(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(call.arg_type(0)))
}

/// `pg_input_is_valid(text, type_name)`: whether the input function of the
/// type reads the text without a soft error.
fn pg_input_is_valid(call: &Call<'_>) -> Result<Value> {
    let txt = call.text(0);
    let typname = call.text(1);
    Ok(datum::bool(
        pg_input_is_valid_common(call, txt, typname)?.is_ok(),
    ))
}

/// `pg_input_error_info(text, type_name)`: the message, the detail, the
/// hint and the SQLSTATE of the soft error of the input function of the
/// type on the text, or a row of NULLs when the text is valid.
fn pg_input_error_info(call: &Call<'_>) -> Result<Option<Vec<Value>>> {
    assert!(
        call.expected_desc().is_some(),
        "return type must be a row type"
    );
    let txt = call.text(0);
    let typname = call.text(1);
    let row = match pg_input_is_valid_common(call, txt, typname)? {
        Ok(()) => vec![Value::Null; 4],
        Err(LimboError::Dialect(error)) => {
            let optional = |text: Option<String>| text.map_or(Value::Null, datum::text);
            vec![
                datum::text(error.message),
                optional(error.detail),
                optional(error.hint),
                datum::text(error.code),
            ]
        }
        Err(error) => unreachable!("a soft error is an error of the dialect: {error:?}"),
    };
    Ok(Some(row))
}

/// `pg_input_is_valid_common`: the soft error of the input function of the
/// type `typname` on `txt`, as the inner `Err`. The type name is read with
/// no `ErrorSaveContext`, so an error in it is raised.
fn pg_input_is_valid_common(call: &Call<'_>, txt: &str, typname: &str) -> Result<SoftResult<()>> {
    let (typoid, typmod) = call.session().parse_type_string(typname, false)??;
    let (typiofunc, typioparam) = get_type_input_info(call.session(), typoid)?;
    Ok(input_function_call_safe(call, typiofunc, txt, typioparam, typmod)?.map(|_| ()))
}

/// `InputFunctionCallSafe` of `fmgr.c`: calls the input function `func` on
/// `str` with an `ErrorSaveContext`. The inner `Err` is the soft error.
fn input_function_call_safe(
    call: &Call<'_>,
    func: Oid,
    str: &str,
    typioparam: Oid,
    typmod: i32,
) -> Result<SoftResult<Value>> {
    let row = PgProc::by_oid(func).unwrap_or_else(|| panic!("pg_proc has no built-in row {func}"));
    if let Some(soft) = soft_input_function(row.prosrc) {
        return soft(call.session(), str);
    }
    // An input function takes one, two or three of these arguments.
    let args = [
        datum::cstring(str),
        datum::oid(typioparam),
        datum::int32(typmod),
    ];
    let nargs = usize::try_from(row.pronargs).expect("pronargs is not negative");
    match call.oid_function_call(func, INVALID_OID, &args[..nargs]) {
        Ok(value) => Ok(Ok(value)),
        // FIXME(pg-soft-errors): PostgreSQL decides at each error of an
        // input function whether the error is soft (ereturn) or not
        // (ereport). A port returns both as an `Err`. A port whose input
        // function has an error that PostgreSQL raises in spite of the
        // context has a soft form (soft_input_function). For every other
        // port, every error is soft, except SQLSTATE 55P04 of
        // `check_safe_enum_use`, and SQLSTATE 0A000, which is the
        // refusal of a port. So the one soft 0A000 error of a built-in
        // input function, "input of anonymous composite types is not
        // implemented" of record_in, is raised here, where PostgreSQL gives
        // false. A severity in the error of a port replaces this.
        Err(LimboError::Dialect(error))
            if ![
                ERRCODE_FEATURE_NOT_SUPPORTED,
                ERRCODE_UNSAFE_NEW_ENUM_VALUE_USAGE,
            ]
            .contains(&error.code) =>
        {
            Ok(Err(LimboError::Dialect(error)))
        }
        Err(error) => Err(error),
    }
}

/// `any_value_transfn`: returns the state, which is the group's first non-NULL value.
/// The function is strict and `any_value` has no initial value, so the executor stores the
/// first non-NULL input as the state without a call.
fn any_value_transfn(call: &Call<'_>) -> Result<Value> {
    Ok(call.datum(0).clone())
}

#[cfg(test)]
mod tests {
    use crate::functions::session::{FixedCatalog, FixedCatalogSession};
    use crate::functions::tests::row_of;
    use crate::functions::{datum, oid_function_call, FixedSession, Site};
    use turso_core::{LimboError, Result, Value};

    /// A session whose catalog finds the type names of the tests.
    fn session() -> FixedCatalogSession {
        FixedSession::default().with_catalog(
            FixedCatalog::default()
                .type_name("int4", 23, -1)
                .type_name("float4", 700, -1)
                .type_name("date", 1082, -1)
                .type_name("bool", 16, -1)
                .type_name("int4[]", 1007, -1)
                .type_name("varchar(4)", 1043, 8)
                .type_name("regclass", 2205, -1)
                .type_name("regtype", 2206, -1)
                .type_name("record", 2249, -1),
        )
    }

    fn is_valid(value: &str, type_name: &str) -> Result<Value> {
        oid_function_call(
            row_of("pg_input_is_valid").oid,
            &Site::DIRECT,
            &session(),
            &[datum::text(value), datum::text(type_name)],
        )
    }

    fn code(result: Result<Value>) -> &'static str {
        match result.unwrap_err() {
            LimboError::Dialect(error) => error.code,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn pg_input_is_valid_reads_the_soft_error() {
        // select pg_input_is_valid('1','int4'), pg_input_is_valid('abc','int4'),
        // pg_input_is_valid('1e39','float4'),
        // pg_input_is_valid('2024-02-30','date'), pg_input_is_valid(' on ','bool'),
        // pg_input_is_valid('{1,x}','int4[]'), pg_input_is_valid('{1,2}','int4[]'),
        // pg_input_is_valid('12345','varchar(4)'),
        // pg_input_is_valid('1234','varchar(4)');
        // select pg_input_is_valid('nosuch','regclass'),
        // pg_input_is_valid('pg_class','regclass'),
        // pg_input_is_valid('99999999999','regclass'),
        // pg_input_is_valid('"a','regclass'), pg_input_is_valid('nosuch','regtype');
        let cases = [
            ("1", "int4", true),
            ("abc", "int4", false),
            ("1e39", "float4", false),
            ("2024-02-30", "date", false),
            (" on ", "bool", true),
            ("{1,x}", "int4[]", false),
            ("{1,2}", "int4[]", true),
            ("12345", "varchar(4)", false),
            ("1234", "varchar(4)", true),
            ("nosuch", "regclass", false),
            ("99999999999", "regclass", false),
            ("\"a", "regclass", false),
            ("nosuch", "regtype", false),
            ("int4", "regtype", true),
        ];
        for (value, type_name, valid) in cases {
            assert_eq!(
                is_valid(value, type_name).unwrap(),
                datum::bool(valid),
                "{value} {type_name}"
            );
        }
    }

    #[test]
    fn pg_input_is_valid_raises_a_hard_error() {
        // select pg_input_is_valid('a.b.c.d','regclass'): improper relation
        // name (too many dotted names), SQLSTATE 42601.
        assert_eq!(code(is_valid("a.b.c.d", "regclass")), "42601");
        // A type name that names no type is raised: 42704.
        assert_eq!(code(is_valid("1", "nosuch")), "42704");
    }

    /// PostgreSQL gives false for `pg_input_is_valid('(1)', 'record')`,
    /// whose error is a soft 0A000. The port raises every 0A000.
    #[test]
    fn pg_input_is_valid_raises_0a000() {
        assert_eq!(code(is_valid("(1)", "record")), "0A000");
    }

    /// Calls `symbol` with the argument types `arg_types`.
    fn run(symbol: &str, arg_types: &[u32], variadic: bool, args: &[Value]) -> Value {
        let site = Site {
            arg_types: arg_types.to_vec(),
            variadic,
            ..Site::DIRECT
        };
        oid_function_call(row_of(symbol).oid, &site, &session(), args).unwrap()
    }

    /// The `int4[]` value of `text`.
    fn int4_array(text: &str) -> Value {
        let args = [datum::cstring(text), datum::oid(23), datum::int32(-1)];
        oid_function_call(row_of("array_in").oid, &Site::DIRECT, &session(), &args).unwrap()
    }

    #[test]
    fn num_nulls_and_num_nonnulls() {
        // select num_nulls(1,null,'a'), num_nonnulls(1,null,'a'),
        // num_nulls(variadic array[1,null,null]),
        // num_nonnulls(variadic array[1,null,null]),
        // num_nulls(variadic null::int[]) is null,
        // num_nulls(variadic '{}'::int[]),
        // num_nulls(variadic '{{1,null},{null,null}}'::int[])
        // -> 1|2|2|1|t|0|3
        let args = [datum::int32(1), Value::Null, datum::text("a")];
        let types = [23, 23, 25];
        assert_eq!(run("pg_num_nulls", &types, false, &args), datum::int32(1));
        assert_eq!(
            run("pg_num_nonnulls", &types, false, &args),
            datum::int32(2)
        );
        let array = [int4_array("{1,NULL,NULL}")];
        assert_eq!(run("pg_num_nulls", &[1007], true, &array), datum::int32(2));
        assert_eq!(
            run("pg_num_nonnulls", &[1007], true, &array),
            datum::int32(1)
        );
        assert_eq!(
            run("pg_num_nulls", &[1007], true, &[Value::Null]),
            Value::Null
        );
        assert_eq!(
            run("pg_num_nonnulls", &[1007], true, &[Value::Null]),
            Value::Null
        );
        let empty = [int4_array("{}")];
        assert_eq!(run("pg_num_nulls", &[1007], true, &empty), datum::int32(0));
        let matrix = [int4_array("{{1,NULL},{NULL,NULL}}")];
        assert_eq!(run("pg_num_nulls", &[1007], true, &matrix), datum::int32(3));
    }

    #[test]
    fn pg_typeof_gives_the_argument_type() {
        // select pg_typeof(1), pg_typeof(null::date), pg_typeof('x')
        // -> integer|date|unknown
        assert_eq!(
            run("pg_typeof", &[23], false, &[datum::int32(1)]),
            datum::oid(23)
        );
        assert_eq!(
            run("pg_typeof", &[1082], false, &[Value::Null]),
            datum::oid(1082)
        );
        let unknown = [datum::text("x")];
        assert_eq!(run("pg_typeof", &[705], false, &unknown), datum::oid(705));
    }
}
