//! Tests of the functions of `array_userfuncs.c`. Each expected value is the
//! result of the same statement on PostgreSQL 18, unless a comment says
//! otherwise.

use std::cell::RefCell;

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::tests::{
    array, error, hasnull, int, ints, oidvector, out, out_or_null, report, slice_of,
    type_with_no_port, vectors,
};
use crate::functions::arrayfuncs::{
    array_get_element, construct_array, construct_md_array, ArrayType,
};
use crate::functions::call::{Call, Internal, Site};
use crate::functions::lsyscache::{lookup_type_cache, INT2OID, INT4OID, OIDOID, OIDVECTOROID};
use crate::functions::session::FixedSession;
use crate::functions::tests::{call, i, row_of, run};
use crate::functions::{datum, implementation, oid_function_call};

const POINTOID: Oid = 600;
const INT4ARRAYOID: Oid = 1007;
const OIDVECTORARRAYOID: Oid = 1013;
const INTERNALOID: Oid = 2281;

/// A call whose arguments have the types `arg_types` in the statement.
fn call_at(symbol: &str, arg_types: &[Oid], args: &[Value]) -> Result<Value> {
    let site = Site {
        arg_types: arg_types.to_vec(),
        ..Site::DIRECT
    };
    oid_function_call(row_of(symbol).oid, &site, &FixedSession::default(), args)
}

/// `array_prepend(0, '[2147483646:2147483646]={1}'::int4[])`, which is
/// `[2147483646:2147483647]={0,1}`. Its upper bound is the largest integer.
fn largest_upper_bound() -> Value {
    run(
        "array_prepend",
        &[i(0), ints("[2147483646:2147483646]={1}")],
    )
}

fn integer_out_of_range() -> (&'static str, String) {
    ("22003", "integer out of range".to_string())
}

fn lower_bound_too_large() -> (&'static str, String) {
    (
        "54000",
        "array lower bound is too large: 2147483646".to_string(),
    )
}

fn not_one_dimensional() -> (&'static str, String) {
    (
        "22000",
        "argument must be empty or one-dimensional array".to_string(),
    )
}

/// `('{1,NULL,3}'::int4[])[1:1]`: an array with a null bitmap and no NULL.
fn bitmap_and_no_null() -> Value {
    let slice = slice_of(&ints("{1,NULL,3}"), &[(Some(1), Some(1))]).unwrap();
    assert!(hasnull(&slice));
    slice
}

#[test]
fn append() {
    let types = [INT4ARRAYOID, INT4OID];
    let append = |array: Value, element: Value| call_at("array_append", &types, &[array, element]);
    let appended = |text: &str, element: Value| out(&append(ints(text), element).unwrap());
    assert_eq!(appended("{1,2}", i(3)), "{1,2,3}");
    assert_eq!(appended("{}", i(3)), "{3}");
    assert_eq!(appended("{1,2}", Value::Null), "{1,2,NULL}");
    assert_eq!(appended("[5:6]={1,2}", i(3)), "[5:7]={1,2,3}");
    assert_eq!(appended("[-3:-3]={1}", i(3)), "[-3:-2]={1,3}");
    assert_eq!(
        appended("[2147483645:2147483645]={1}", i(0)),
        "[2147483645:2147483646]={1,0}"
    );
    // A NULL array is the empty array of the type of the argument.
    let array = append(Value::Null, i(3)).unwrap();
    assert_eq!(out(&array), "{3}");
    assert_eq!(ArrayType::from_datum(&array).elemtype(), INT4OID);
    assert_eq!(out(&append(Value::Null, Value::Null).unwrap()), "{NULL}");
    assert_eq!(
        out(&run(
            "array_append",
            &[vectors(r#"{"1 2"}"#), oidvector("3")]
        )),
        r#"{"1 2",3}"#
    );

    // The null bitmap of the results, which array_send shows.
    assert!(hasnull(&append(ints("{1,NULL}"), i(3)).unwrap()));
    assert!(hasnull(&append(bitmap_and_no_null(), i(3)).unwrap()));
    assert!(hasnull(&append(ints("{1}"), Value::Null).unwrap()));
    assert!(hasnull(&append(ints("{}"), Value::Null).unwrap()));
    assert!(!hasnull(&append(ints("{1}"), i(2)).unwrap()));
    assert!(!hasnull(&append(Value::Null, i(2)).unwrap()));

    assert_eq!(error(append(ints("{{1,2}}"), i(3))), not_one_dimensional());
    assert_eq!(
        error(append(ints("[2147483646:2147483646]={1}"), i(3))),
        lower_bound_too_large()
    );
    assert_eq!(
        error(append(largest_upper_bound(), i(5))),
        integer_out_of_range()
    );
}

#[test]
fn prepend() {
    let types = [INT4OID, INT4ARRAYOID];
    let prepend =
        |element: Value, array: Value| call_at("array_prepend", &types, &[element, array]);
    let prepended = |element: Value, text: &str| out(&prepend(element, ints(text)).unwrap());
    assert_eq!(prepended(i(0), "{1,2}"), "{0,1,2}");
    assert_eq!(prepended(i(0), "{}"), "{0}");
    assert_eq!(prepended(Value::Null, "{1,2}"), "{NULL,1,2}");
    // The lower bound of the array stays.
    assert_eq!(prepended(i(0), "[5:6]={1,2}"), "[5:7]={0,1,2}");
    assert_eq!(prepended(i(0), "[0:1]={1,2}"), "[0:2]={0,1,2}");
    assert_eq!(prepended(i(0), "[-5:-4]={1,2}"), "[-5:-3]={0,1,2}");
    assert_eq!(prepended(i(2), "[5:5]={1}"), "[5:6]={2,1}");
    assert_eq!(
        prepended(i(0), "[-2147483647:-2147483647]={1}"),
        "[-2147483647:-2147483646]={0,1}"
    );
    assert_eq!(
        prepended(i(0), "[2147483645:2147483645]={1}"),
        "[2147483645:2147483646]={0,1}"
    );
    assert_eq!(out(&prepend(i(0), Value::Null).unwrap()), "{0}");
    assert_eq!(out(&prepend(Value::Null, Value::Null).unwrap()), "{NULL}");
    assert_eq!(
        out(&run(
            "array_prepend",
            &[oidvector(""), vectors(r#"{"1 2"}"#)]
        )),
        r#"{"","1 2"}"#
    );

    // The null bitmap of the results, which array_send shows.
    assert!(hasnull(&prepend(i(3), ints("{1,NULL}")).unwrap()));
    assert!(hasnull(&prepend(i(3), bitmap_and_no_null()).unwrap()));
    assert!(hasnull(&prepend(Value::Null, ints("{1}")).unwrap()));
    assert!(hasnull(&prepend(Value::Null, ints("{}")).unwrap()));
    assert!(!hasnull(&prepend(i(2), ints("{1}")).unwrap()));
    assert!(!hasnull(&prepend(i(2), ints("[5:5]={1}")).unwrap()));

    assert_eq!(error(prepend(i(0), ints("{{1,2}}"))), not_one_dimensional());
    assert_eq!(
        error(prepend(i(0), ints("[-2147483648:-2147483648]={1}"))),
        integer_out_of_range()
    );
    // Nothing checks the upper bound of this result.
    let array = largest_upper_bound();
    assert_eq!(out(&array), "[2147483646:2147483647]={0,1}");
    assert_eq!(
        error(prepend(i(5), array)),
        (
            "54000",
            "array size exceeds the maximum allowed (134217727)".to_string()
        )
    );
}

// The parser of PostgreSQL gives each call an expression with an array
// type, so no statement reaches these errors. The texts are those of
// array_userfuncs.c.
#[test]
fn a_null_array_with_no_array_type() {
    let undetermined = ("22023", "could not determine input data type".to_string());
    assert_eq!(
        error(call("array_append", &[Value::Null, i(3)])),
        undetermined
    );
    assert_eq!(
        error(call("array_prepend", &[i(3), Value::Null])),
        undetermined
    );
    assert_eq!(
        error(call_at(
            "array_append",
            &[INT4OID, INT4OID],
            &[Value::Null, i(3)]
        )),
        ("42804", "input data type is not an array".to_string())
    );
}

#[test]
fn cat() {
    let cat = |a: &str, b: &str| call("array_cat", &[ints(a), ints(b)]);
    let joined = |a: &str, b: &str| out(&cat(a, b).unwrap());
    assert_eq!(joined("{1,2}", "{3}"), "{1,2,3}");
    assert_eq!(joined("{}", "{3}"), "{3}");
    assert_eq!(joined("{1}", "{}"), "{1}");
    assert_eq!(joined("{}", "{}"), "{}");
    assert_eq!(joined("[5:6]={1,2}", "[0:0]={3}"), "[5:7]={1,2,3}");
    assert_eq!(joined("{}", "[5:6]={1,2}"), "[5:6]={1,2}");
    assert_eq!(joined("[5:6]={1,2}", "{}"), "[5:6]={1,2}");
    assert_eq!(joined("{{1,2},{3,4}}", "{{5,6}}"), "{{1,2},{3,4},{5,6}}");
    assert_eq!(joined("{1,2}", "{{3,4},{5,6}}"), "{{1,2},{3,4},{5,6}}");
    assert_eq!(joined("{{1,2},{3,4}}", "{5,6}"), "{{1,2},{3,4},{5,6}}");
    assert_eq!(
        joined("[2:3][5:6]={{1,2},{3,4}}", "[5:6]={5,6}"),
        "[2:4][5:6]={{1,2},{3,4},{5,6}}"
    );
    assert_eq!(
        joined("[5:6]={5,6}", "[2:3][5:6]={{1,2},{3,4}}"),
        "[2:4][5:6]={{5,6},{1,2},{3,4}}"
    );
    assert_eq!(
        joined("[2:3][5:6]={{1,2},{3,4}}", "[7:7][5:6]={{5,6}}"),
        "[2:4][5:6]={{1,2},{3,4},{5,6}}"
    );
    assert_eq!(
        out(&run(
            "array_cat",
            &[vectors(r#"{"1 2"}"#), vectors("{3,NULL}")]
        )),
        r#"{"1 2",3,NULL}"#
    );

    // A NULL array is no array.
    let nulls = |a: Value, b: Value| out_or_null(run("array_cat", &[a, b]));
    assert_eq!(nulls(Value::Null, ints("{3}")).as_deref(), Some("{3}"));
    assert_eq!(nulls(ints("{1}"), Value::Null).as_deref(), Some("{1}"));
    assert_eq!(nulls(Value::Null, Value::Null), None);

    // The null bitmap of the results, which array_send shows.
    let flag = |a: Value, b: Value| hasnull(&run("array_cat", &[a, b]));
    assert!(flag(bitmap_and_no_null(), ints("{2}")));
    assert!(flag(ints("{1}"), ints("{NULL}")));
    assert!(!flag(ints("{1}"), ints("{2}")));
    assert!(flag(ints("{2}"), bitmap_and_no_null()));
    assert!(flag(ints("{}"), bitmap_and_no_null()));

    let incompatible = |a: &str, b: &str, detail: &str| {
        assert_eq!(
            report(cat(a, b)),
            (
                "2202E".to_string(),
                "cannot concatenate incompatible arrays".to_string(),
                Some(format!(
                    "Arrays {detail} are not compatible for concatenation."
                ))
            ),
            "{a} {b}"
        );
    };
    const ELEMENT_DIMENSIONS: &str = "with differing element dimensions";
    const DIMENSIONS: &str = "with differing dimensions";
    incompatible("{1,2}", "{{{1}}}", "of 1 and 3 dimensions");
    incompatible("{{{1}}}", "{1,2}", "of 3 and 1 dimensions");
    incompatible("{{1,2}}", "{{1,2,3}}", ELEMENT_DIMENSIONS);
    incompatible("{{1,2}}", "[1:1][2:3]={{1,2}}", ELEMENT_DIMENSIONS);
    incompatible("{1,2}", "{{1,2,3}}", DIMENSIONS);
    incompatible("{{1,2,3}}", "{1,2}", DIMENSIONS);
    incompatible("{1,2}", "[1:1][2:3]={{1,2}}", DIMENSIONS);
    incompatible("[1:1][2:3]={{1,2}}", "{1,2}", DIMENSIONS);
    assert_eq!(
        error(cat("[2147483646:2147483646]={1}", "{2}")),
        lower_bound_too_large()
    );

    let a = largest_upper_bound();
    let cat = |a: &Value, b: &Value| call("array_cat", &[a.clone(), b.clone()]);
    assert_eq!(error(cat(&a, &a)), lower_bound_too_large());
    assert_eq!(error(cat(&a, &ints("{1}"))), lower_bound_too_large());
    assert_eq!(out(&cat(&ints("{1}"), &a).unwrap()), "{1,0,1}");

    // The parser of PostgreSQL gives both arrays one type, so no statement
    // reaches this error. The text is that of array_userfuncs.c.
    assert_eq!(
        report(cat(&ints("{1}"), &array("{1}", INT2OID))),
        (
            "42804".to_string(),
            "cannot concatenate incompatible arrays".to_string(),
            Some(
                "Arrays with element types integer and smallint are not compatible for \
                 concatenation."
                    .to_string()
            )
        )
    );
}

#[test]
fn position() {
    let position = |text: &str, element: Value| int(run("array_position", &[ints(text), element]));
    assert_eq!(position("{1,2,3,2}", i(2)), Some(2));
    assert_eq!(position("{1,2,3,2}", i(5)), None);
    assert_eq!(position("{1,NULL,3}", Value::Null), Some(2));
    assert_eq!(position("{1,2,3}", Value::Null), None);
    assert_eq!(position("{}", i(1)), None);
    assert_eq!(position("[5:7]={1,2,3}", i(2)), Some(6));
    assert_eq!(position("{NULL,1}", i(1)), Some(2));
    assert_eq!(
        position("[2147483646:2147483646]={1}", i(1)),
        Some(2147483646)
    );
    assert_eq!(
        position("[-2147483648:-2147483648]={1}", i(1)),
        Some(-2147483648)
    );
    assert_eq!(position("[-2147483648:-2147483648]={1}", i(2)), None);
    assert_eq!(run("array_position", &[Value::Null, i(1)]), Value::Null);
    let a = largest_upper_bound();
    assert_eq!(
        int(run("array_position", &[a.clone(), i(1)])),
        Some(2147483647)
    );
    assert_eq!(int(run("array_position", &[a, i(0)])), Some(2147483646));

    let start = |array: Value, element: Value, start: Value| {
        call("array_position_start", &[array, element, start])
    };
    let from =
        |text: &str, element: Value, from: i32| int(start(ints(text), element, i(from)).unwrap());
    assert_eq!(from("{1,2,3,2}", i(2), 2), Some(2));
    assert_eq!(from("{1,2,3,2}", i(2), 3), Some(4));
    assert_eq!(from("{1,2,3,2}", i(2), 4), Some(4));
    assert_eq!(from("{1,2,3,2}", i(2), 5), None);
    assert_eq!(from("{1,2,3,2}", i(2), -5), Some(2));
    assert_eq!(from("{1,2,3,2}", i(2), 100), None);
    assert_eq!(from("[5:7]={1,2,3}", i(2), 7), None);
    assert_eq!(from("[5:7]={1,2,3}", i(2), 6), Some(6));
    assert_eq!(from("{1,NULL,3,NULL}", Value::Null, 3), Some(4));
    assert_eq!(from("{1,2,3}", i(3), 2147483647), None);
    assert_eq!(from("{1,2,3}", i(3), -2147483648), Some(3));
    assert_eq!(from("[2147483646:2147483646]={1}", i(1), 2147483647), None);

    // A NULL start is an error only when the search gets to it.
    let null_start = ("22004", "initial position must not be null".to_string());
    assert_eq!(error(start(ints("{1,2}"), i(1), Value::Null)), null_start);
    assert_eq!(
        error(start(ints("{1,NULL}"), Value::Null, Value::Null)),
        null_start
    );
    assert_eq!(start(ints("{}"), i(1), Value::Null).unwrap(), Value::Null);
    assert_eq!(
        start(ints("{1,2}"), Value::Null, Value::Null).unwrap(),
        Value::Null
    );
    assert_eq!(start(Value::Null, i(1), Value::Null).unwrap(), Value::Null);

    let multidimensional = (
        "0A000",
        "searching for elements in multidimensional arrays is not supported".to_string(),
    );
    assert_eq!(
        error(call("array_position", &[ints("{{1,2}}"), i(1)])),
        multidimensional
    );
    assert_eq!(
        error(start(ints("{{1,2}}"), i(1), Value::Null)),
        multidimensional
    );

    let vector_position = |text: &str, element: &str| {
        int(run("array_position", &[vectors(text), oidvector(element)]))
    };
    assert_eq!(vector_position(r#"{"1 2",3,"1 2"}"#, "1 2"), Some(1));
    assert_eq!(vector_position(r#"{"1 2",3}"#, "4"), None);
    assert_eq!(
        int(start(vectors(r#"{"1 2",3,"1 2"}"#), oidvector("1 2"), i(2)).unwrap()),
        Some(3)
    );
}

#[test]
fn positions() {
    let positions = |text: &str, element: Value| {
        out_or_null(run("array_positions", &[ints(text), element])).unwrap()
    };
    assert_eq!(positions("{1,2,3,2}", i(2)), "{2,4}");
    assert_eq!(positions("{1,2,3}", i(5)), "{}");
    assert_eq!(positions("{1,NULL,3,NULL}", Value::Null), "{2,4}");
    assert_eq!(positions("{1,2,3}", Value::Null), "{}");
    assert_eq!(positions("{}", i(1)), "{}");
    assert_eq!(positions("[5:7]={2,2,3}", i(2)), "{5,6}");
    assert_eq!(positions("{NULL,2}", i(2)), "{2}");
    assert_eq!(positions("{NULL,NULL}", Value::Null), "{1,2}");
    assert_eq!(positions("{NULL,NULL}", i(1)), "{}");
    assert_eq!(
        positions("[2147483646:2147483646]={1}", i(1)),
        "{2147483646}"
    );
    assert_eq!(
        positions("[-2147483648:-2147483647]={1,1}", i(1)),
        "{-2147483648,-2147483647}"
    );
    assert_eq!(run("array_positions", &[Value::Null, i(1)]), Value::Null);
    assert_eq!(
        out(&run("array_positions", &[largest_upper_bound(), i(1)])),
        "{2147483647}"
    );
    // The result is an array of int4 with no null bitmap.
    let result = run("array_positions", &[ints("{1,1}"), i(1)]);
    assert_eq!(ArrayType::from_datum(&result).elemtype(), INT4OID);
    assert!(!hasnull(&result));

    assert_eq!(
        error(call("array_positions", &[ints("{{1,2}}"), i(1)])),
        (
            "0A000",
            "searching for elements in multidimensional arrays is not supported".to_string()
        )
    );

    let vector_positions =
        |text: &str, element: Value| out(&run("array_positions", &[vectors(text), element]));
    assert_eq!(
        vector_positions(r#"{"1 2",3,"1 2"}"#, oidvector("1 2")),
        "{1,3}"
    );
    assert_eq!(vector_positions(r#"{"1 2",NULL,3}"#, Value::Null), "{2}");
}

/// `array[point '(1,2)', ...]` with the dimensions `dims`.
fn points(dims: &[i32]) -> Value {
    let count: i32 = dims.iter().product();
    let values: Vec<Value> = (0..count).map(|_| datum::bytea(vec![0; 16])).collect();
    construct_md_array(&values, dims, &[1, 1][..dims.len()], POINTOID).unwrap()
}

// `point` has no equality operator and no operator class.
#[test]
fn a_type_with_no_operator_class() {
    let point = datum::bytea(vec![0; 16]);
    let no_equality = (
        "42883",
        "could not identify an equality operator for type point".to_string(),
    );
    assert_eq!(
        error(call("array_position", &[points(&[1]), point.clone()])),
        no_equality
    );
    assert_eq!(
        error(call("array_positions", &[points(&[1]), point])),
        no_equality
    );

    let no_comparison = |code: &'static str| {
        (
            code,
            "could not identify a comparison function for type point".to_string(),
        )
    };
    // An array of one dimension has the SQLSTATE of array_sort. An array of
    // two has the one of the comparison of arrays.
    assert_eq!(
        error(call("array_sort", &[points(&[2])])),
        no_comparison("0A000")
    );
    assert_eq!(
        error(call("array_sort", &[points(&[2, 1])])),
        no_comparison("42883")
    );
    // Nothing is compared in an array of one item.
    assert_eq!(run("array_sort", &[points(&[1])]), points(&[1]));
    assert_eq!(run("array_sort", &[points(&[1, 1])]), points(&[1, 1]));
}

/// The result of the aggregate with the transition function `transfn` and
/// the final function `finalfn` on `values`, which have the type
/// `input_type`.
fn aggregate(transfn: &str, finalfn: &str, input_type: Oid, values: &[Value]) -> Result<Value> {
    let state: RefCell<Internal> = RefCell::new(None);
    let session = FixedSession::default();
    let site = Site {
        arg_types: vec![INTERNALOID, input_type],
        ..Site::DIRECT
    };
    let transition = implementation(row_of(transfn).oid).unwrap();
    for value in values {
        let args = [Value::Null, value.clone()];
        let result = transition(&Call::new(&site, &session, &args).in_aggregate(&state))?;
        assert_eq!(result, Value::Null);
    }
    let args = [Value::Null, Value::Null];
    let last = implementation(row_of(finalfn).oid).unwrap();
    last(&Call::new(&site, &session, &args).in_aggregate(&state))
}

#[test]
fn array_agg_of_values() {
    let agg = |values: &[Value]| {
        aggregate("array_agg_transfn", "array_agg_finalfn", INT4OID, values).unwrap()
    };
    let array = agg(&[i(1), Value::Null, i(3)]);
    assert_eq!(out(&array), "{1,NULL,3}");
    assert_eq!(ArrayType::from_datum(&array).elemtype(), INT4OID);
    assert!(hasnull(&array));
    assert!(!hasnull(&agg(&[i(1), i(2)])));
    assert_eq!(out(&agg(&[i(1), i(2)])), "{1,2}");
    assert_eq!(out(&agg(&[Value::Null])), "{NULL}");
    // No row gives NULL.
    assert_eq!(agg(&[]), Value::Null);
}

#[test]
fn array_agg_of_arrays() {
    let agg = |input_type: Oid, values: &[Value]| {
        aggregate(
            "array_agg_array_transfn",
            "array_agg_array_finalfn",
            input_type,
            values,
        )
    };
    let ints_agg = |texts: &[&str]| {
        let values: Vec<Value> = texts.iter().map(|text| ints(text)).collect();
        agg(INT4ARRAYOID, &values)
    };
    let array = ints_agg(&["{1,2}", "{3,4}"]).unwrap();
    assert_eq!(out(&array), "{{1,2},{3,4}}");
    assert_eq!(ArrayType::from_datum(&array).elemtype(), INT4OID);
    assert!(!hasnull(&array));
    assert_eq!(
        out(&ints_agg(&["[5:6]={1,2}", "[5:6]={3,4}"]).unwrap()),
        "[1:2][5:6]={{1,2},{3,4}}"
    );
    assert_eq!(
        out(&ints_agg(&["{{1,2},{3,4}}", "{{5,6},{7,8}}"]).unwrap()),
        "{{{1,2},{3,4}},{{5,6},{7,8}}}"
    );
    assert_eq!(agg(INT4ARRAYOID, &[]).unwrap(), Value::Null);
    // The result has a null bitmap when an array has one.
    assert!(hasnull(&ints_agg(&["{1,NULL}", "{3,4}"]).unwrap()));
    assert!(hasnull(
        &agg(INT4ARRAYOID, &[bitmap_and_no_null(), ints("{3}")]).unwrap()
    ));
    let array = agg(OIDVECTORARRAYOID, &[vectors("{1}"), vectors("{NULL}")]).unwrap();
    assert_eq!(out(&array), "{{1},{NULL}}");
    assert!(hasnull(&array));
    assert_eq!(
        out(&agg(OIDVECTORARRAYOID, &[vectors("{1,2}"), vectors("{3,4}")]).unwrap()),
        "{{1,2},{3,4}}"
    );

    let null_arrays = ("22004", "cannot accumulate null arrays".to_string());
    assert_eq!(
        error(agg(INT4ARRAYOID, &[ints("{1,2}"), Value::Null])),
        null_arrays
    );
    assert_eq!(error(agg(INT4ARRAYOID, &[Value::Null])), null_arrays);
    assert_eq!(
        error(ints_agg(&["{}"])),
        ("2202E", "cannot accumulate empty arrays".to_string())
    );
    let dimensionality = (
        "2202E",
        "cannot accumulate arrays of different dimensionality".to_string(),
    );
    for second in ["{3}", "{{3,4}}", "[0:1]={3,4}", "{}"] {
        assert_eq!(
            error(ints_agg(&["{1,2}", second])),
            dimensionality,
            "{second}"
        );
    }
    assert_eq!(
        error(ints_agg(&["{{{{{{1}}}}}}"])),
        (
            "54000",
            "number of array dimensions (7) exceeds the maximum allowed (6)".to_string()
        )
    );
    assert_eq!(
        error(agg(INT4ARRAYOID, &[largest_upper_bound()])),
        lower_bound_too_large()
    );
}

// A vector is an array, so `array_agg` of vectors gives an array of two
// dimensions with the type of the vector. Its output function refuses it.
#[test]
fn array_agg_of_vectors() {
    let agg = |texts: &[Option<&str>]| {
        let values: Vec<Value> = texts
            .iter()
            .map(|text| text.map_or(Value::Null, oidvector))
            .collect();
        aggregate(
            "array_agg_array_transfn",
            "array_agg_array_finalfn",
            OIDVECTOROID,
            &values,
        )
    };
    let shape = |texts: &[Option<&str>]| {
        let array = agg(texts).unwrap();
        let array = ArrayType::from_datum(&array);
        assert_eq!(array.elemtype(), OIDOID);
        assert!(!array.hasnull());
        (array.dims().to_vec(), array.lbound().to_vec())
    };
    let not_valid = ("42804", "array is not a valid oidvector".to_string());
    let array = agg(&[Some("1 2"), Some("3 4")]).unwrap();
    assert_eq!(error(call("oidvectorout", &[array.clone()])), not_valid);
    // `(array_agg(x)::oid[])[2][0]`.
    assert_eq!(
        array_get_element(ArrayType::from_datum(&array), &[2, 0]).to_value(),
        i(3)
    );
    assert_eq!(shape(&[Some("1 2"), Some("3 4")]), (vec![2, 2], vec![1, 0]));
    assert_eq!(shape(&[Some("7")]), (vec![1, 1], vec![1, 0]));
    // An empty vector has one dimension, so it is not an empty array here.
    assert_eq!(shape(&[Some("")]), (vec![1, 0], vec![1, 0]));
    assert_eq!(shape(&[Some(""), Some("")]), (vec![2, 0], vec![1, 0]));
    let array = agg(&[Some("")]).unwrap();
    assert_eq!(error(call("oidvectorout", &[array.clone()])), not_valid);
    assert_eq!(out(&array), "{}");

    assert_eq!(
        error(agg(&[Some("1 2"), None, Some("")])),
        ("22004", "cannot accumulate null arrays".to_string())
    );
    assert_eq!(
        error(agg(&[Some("1 2"), Some("3")])),
        (
            "2202E",
            "cannot accumulate arrays of different dimensionality".to_string()
        )
    );
}

// No statement reaches this error. The text is that of array_userfuncs.c.
#[test]
fn array_agg_with_no_input_type() {
    let state: RefCell<Internal> = RefCell::new(None);
    let session = FixedSession::default();
    let args = [Value::Null, i(1)];
    let site = Site::DIRECT;
    for transfn in ["array_agg_transfn", "array_agg_array_transfn"] {
        let transition = implementation(row_of(transfn).oid).unwrap();
        let call = Call::new(&site, &session, &args);
        assert_eq!(
            error(transition(&call.in_aggregate(&state))),
            ("22023", "could not determine input data type".to_string())
        );
    }
}

#[test]
fn reverse() {
    let reversed = |text: &str| out(&run("array_reverse", &[ints(text)]));
    assert_eq!(reversed("{1,2,3}"), "{3,2,1}");
    assert_eq!(reversed("{}"), "{}");
    assert_eq!(reversed("{1}"), "{1}");
    assert_eq!(reversed("[5:7]={1,NULL,3}"), "[5:7]={3,NULL,1}");
    assert_eq!(reversed("{1,2,3,4}"), "{4,3,2,1}");
    // Only the first dimension changes.
    assert_eq!(reversed("{{1,2},{3,4},{5,6}}"), "{{5,6},{3,4},{1,2}}");
    assert_eq!(
        reversed("[2:3][5:6]={{1,2},{3,4}}"),
        "[2:3][5:6]={{3,4},{1,2}}"
    );
    assert_eq!(reversed("{{1,2}}"), "{{1,2}}");
    assert_eq!(
        reversed("{{{1,2},{3,4}},{{5,6},{7,8}}}"),
        "{{{5,6},{7,8}},{{1,2},{3,4}}}"
    );
    assert_eq!(
        reversed("[0:1][5:6]={{1,NULL},{3,4}}"),
        "[0:1][5:6]={{3,4},{1,NULL}}"
    );
    assert_eq!(
        out(&run("array_reverse", &[vectors(r#"{"1 2",3,""}"#)])),
        r#"{"",3,"1 2"}"#
    );

    // The null bitmap of the results, which array_send shows. An array of
    // one item does not change, so it keeps its bitmap.
    let flag = |array: Value| hasnull(&run("array_reverse", &[array]));
    let slice = |text: &str, lower: i32, upper: i32| {
        slice_of(&ints(text), &[(Some(lower), Some(upper))]).unwrap()
    };
    assert!(!flag(slice("{1,NULL,3,4}", 3, 4)));
    assert!(flag(ints("{1,NULL}")));
    assert!(flag(slice("{1,NULL,3,4}", 3, 3)));
    assert!(flag(slice("{1,NULL}", 1, 1)));
    assert!(flag(ints("[0:1][5:6]={{1,NULL},{3,4}}")));
    assert!(!flag(slice("{{1,NULL},{3,4},{5,6}}", 2, 3)));

    assert_eq!(
        error(call("array_reverse", &[largest_upper_bound()])),
        lower_bound_too_large()
    );
}

#[test]
fn sort() {
    let sorted = |text: &str| out(&run("array_sort", &[vectors(text)]));
    assert_eq!(sorted("{3,1,2}"), "{1,2,3}");
    assert_eq!(sorted("{3,NULL,1}"), "{1,3,NULL}");
    assert_eq!(sorted("{2,NULL,1}"), "{1,2,NULL}");
    assert_eq!(sorted("{}"), "{}");
    assert_eq!(sorted("{5}"), "{5}");
    assert_eq!(sorted("[5:7]={3,1,2}"), "[5:7]={1,2,3}");
    assert_eq!(sorted(r#"{"1 2",9,"1 1",""}"#), r#"{"",9,"1 1","1 2"}"#);
    // An array of more dimensions: the order is that of its sub-arrays.
    assert_eq!(sorted("{{3,4},{1,2},{2,9}}"), "{{1,2},{2,9},{3,4}}");
    assert_eq!(
        sorted("[5:7][0:1]={{3,4},{1,NULL},{1,2}}"),
        "[5:7][0:1]={{1,2},{1,NULL},{3,4}}"
    );
    assert_eq!(sorted("{{{3}},{{1}}}"), "{{{1}},{{3}}}");
    assert_eq!(sorted("{{1,2}}"), "{{1,2}}");
    assert_eq!(
        sorted("[2:3][0:0][7:7]={{{3}},{{1}}}"),
        "[2:3][0:0][7:7]={{{1}},{{3}}}"
    );
    assert_eq!(sorted("{{3,NULL},{1,2}}"), "{{1,2},{3,NULL}}");
    assert_eq!(sorted("{{1,NULL},{1,2}}"), "{{1,2},{1,NULL}}");

    let ordered = |text: &str, descending: bool| {
        out(&run(
            "array_sort_order",
            &[vectors(text), datum::bool(descending)],
        ))
    };
    // A NULL comes first in falling order.
    assert_eq!(ordered("{3,NULL,1}", true), "{NULL,3,1}");
    assert_eq!(ordered("{3,NULL,1}", false), "{1,3,NULL}");
    assert_eq!(
        ordered(r#"{"1 2",9,"1 1",""}"#, true),
        r#"{"1 2","1 1",9,""}"#
    );
    assert_eq!(ordered("{{3,4},{1,2},{2,9}}", true), "{{3,4},{2,9},{1,2}}");
    assert_eq!(ordered("{{3,NULL},{1,2}}", true), "{{3,NULL},{1,2}}");
    assert_eq!(ordered("{{1,NULL},{1,2}}", true), "{{1,NULL},{1,2}}");

    let nulls = |text: &str, descending: bool, nulls_first: bool| {
        out(&run(
            "array_sort_order_nulls_first",
            &[
                vectors(text),
                datum::bool(descending),
                datum::bool(nulls_first),
            ],
        ))
    };
    assert_eq!(nulls("{3,NULL,1}", true, false), "{3,1,NULL}");
    assert_eq!(nulls("{3,NULL,1}", false, true), "{NULL,1,3}");
    // The place of a NULL array is not the place of a NULL in an array.
    assert_eq!(
        nulls("[5:7][0:1]={{3,4},{1,NULL},{1,2}}", true, false),
        "[5:7][0:1]={{3,4},{1,NULL},{1,2}}"
    );
    assert_eq!(nulls("{{1,NULL},{1,2}}", true, false), "{{1,NULL},{1,2}}");

    // The null bitmap of the results, which array_send shows. An array of
    // one item does not change, so it keeps its bitmap.
    let flag = |array: Value| hasnull(&run("array_sort", &[array]));
    let slice = |text: &str, lower: i32, upper: i32| {
        slice_of(&vectors(text), &[(Some(lower), Some(upper))]).unwrap()
    };
    assert!(!flag(slice("{3,NULL,1,2}", 3, 4)));
    assert!(!flag(slice("{{3,4},{1,2},{5,NULL}}", 1, 2)));
    assert!(flag(vectors("{{3,NULL},{1,2}}")));
    assert!(flag(vectors("{2,NULL,1}")));
    assert!(flag(slice("{3,NULL,1,2}", 3, 3)));

    // `array_prepend('0', '[2147483646:2147483646]={1}'::oidvector[])`. The
    // lower bound stays, and nothing checks the upper bound.
    let a = run(
        "array_prepend",
        &[oidvector("0"), vectors("[2147483646:2147483646]={1}")],
    );
    assert_eq!(
        out(&run("array_sort", &[a.clone()])),
        "[2147483646:2147483647]={0,1}"
    );
    assert_eq!(
        out(&run("array_sort_order", &[a, datum::bool(true)])),
        "[2147483646:2147483647]={1,0}"
    );
}

// The comparison functions are `btint4cmp`, `btint2cmp` and `btoidcmp`.
#[test]
fn sort_integers() {
    let sorted = |text: &str| out(&run("array_sort", &[ints(text)]));
    assert_eq!(sorted("{3,1,2}"), "{1,2,3}");
    assert_eq!(sorted("{3,NULL,1}"), "{1,3,NULL}");
    assert_eq!(sorted("{}"), "{}");
    assert_eq!(sorted("[5:7]={3,1,2}"), "[5:7]={1,2,3}");
    assert_eq!(sorted("{{3,4},{1,2},{2,9}}"), "{{1,2},{2,9},{3,4}}");
    assert_eq!(
        sorted("{-1,2147483647,-2147483648,0}"),
        "{-2147483648,-1,0,2147483647}"
    );
    let sorted_of =
        |text: &str, element_type: Oid| out(&run("array_sort", &[array(text, element_type)]));
    assert_eq!(sorted_of("{3,-1,2}", INT2OID), "{-1,2,3}");
    // An oid is not negative.
    assert_eq!(sorted_of("{4294967295,1,7}", OIDOID), "{1,7,4294967295}");

    let ordered = |text: &str, descending: bool| {
        out(&run(
            "array_sort_order",
            &[ints(text), datum::bool(descending)],
        ))
    };
    assert_eq!(ordered("{3,NULL,1}", true), "{NULL,3,1}");
    assert_eq!(ordered("{{3,1},{2,2}}", true), "{{3,1},{2,2}}");
    let nulls = |text: &str, descending: bool, nulls_first: bool| {
        out(&run(
            "array_sort_order_nulls_first",
            &[
                ints(text),
                datum::bool(descending),
                datum::bool(nulls_first),
            ],
        ))
    };
    assert_eq!(nulls("{3,NULL,1}", true, false), "{3,1,NULL}");
    assert_eq!(nulls("{3,NULL,1}", false, true), "{NULL,1,3}");
}

// Not from PostgreSQL, where each built-in function exists. `array_sort`
// does not hide the error of a comparison function with no port. The test
// checks nothing when each built-in type has its comparison function.
#[test]
fn the_error_of_a_comparison_function_with_no_port_passes_through() {
    let cmp_proc = |type_id: Oid| {
        lookup_type_cache(&FixedSession::default(), type_id)
            .unwrap()
            .cmp_proc
    };
    let Some(element_type) = type_with_no_port(cmp_proc) else {
        return;
    };
    // The function with no port is never called, so the form of the
    // elements does not matter.
    let array_of = |values: &[i32]| {
        let values: Vec<Value> = values.iter().map(|value| i(*value)).collect();
        construct_array(&values, element_type).unwrap()
    };
    assert_eq!(
        error(call("array_sort", &[array_of(&[3, 1, 2])])).0,
        "0A000"
    );
    // Nothing is compared in an array of one item.
    let one = array_of(&[3]);
    assert_eq!(run("array_sort", &[one.clone()]), one);
}
