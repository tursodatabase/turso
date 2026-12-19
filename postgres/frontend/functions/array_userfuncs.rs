//! Ports of `src/backend/utils/adt/array_userfuncs.c`: functions on arrays
//! that a user calls by name, and the transition and final functions of the
//! aggregate `array_agg`.
//!
//! # Not here
//!
//! - `array_append_support` and `array_prepend_support`: only PostgreSQL's
//!   planner calls them.
//! - `array_agg_combine`, `array_agg_serialize`, `array_agg_deserialize`,
//!   `array_agg_array_combine`, `array_agg_array_serialize` and
//!   `array_agg_array_deserialize`: they join the states of the workers of a
//!   parallel aggregate, which tursopg does not have.
//! - `array_shuffle` and `array_sample`: they take random numbers from the
//!   generator of the server process (`pg_global_prng_state`), and a
//!   `Session` has no source of random numbers.

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};

use crate::functions::arrayfuncs::{
    accum_array_result_any, array_set_element, construct_empty_array, construct_md_array_of,
    encode, equality_function, getarg_arraytype, init_array_result, init_array_result_arr,
    make_array_result, make_array_result_any, make_array_result_arr, make_md_array_result,
    ArrayBuildState, ArrayBuildStateArr, ArrayElement, ArrayType,
};
use crate::functions::arrayutils::{array_check_bounds, array_get_n_items, MAXDIM};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_DATATYPE_MISMATCH,
    ERRCODE_DATA_EXCEPTION, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, ERRCODE_UNDEFINED_OBJECT,
};
use crate::functions::lsyscache::{
    format_type_be, get_element_type, get_opfamily_proc, get_ordering_op_properties,
    lookup_type_cache, FmgrInfo, ARRAY_GT_OP, ARRAY_LT_OP, BTORDER_PROC,
    BT_GREATER_STRATEGY_NUMBER, INT4OID,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    array_append,
    array_prepend,
    array_cat,
    array_agg_transfn,
    array_agg_finalfn,
    array_agg_array_transfn,
    array_agg_array_finalfn,
    array_position,
    array_position_start,
    array_positions,
    array_reverse,
    array_sort,
    array_sort_order,
    array_sort_order_nulls_first,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `array_append`: the array of one dimension with the second argument
/// after its last element. A NULL array counts as an empty array.
fn array_append(call: &Call<'_>) -> Result<Value> {
    let array = fetch_array_arg_replace_nulls(call, 0)?;
    let array = ArrayType::from_datum(&array);
    let newelem = ArrayElement::of(call.datum(1));

    let indx = match array.ndim() {
        // Append the new element after the last one.
        1 => array.lbound()[0]
            .checked_add(array.dims()[0])
            .ok_or_else(integer_out_of_range)?,
        0 => 1,
        _ => return Err(not_one_dimensional()),
    };
    // PostgreSQL assigns to an expanded array here. For one subscript, that
    // assignment has the rules of array_set_element on a stored array.
    array_set_element(array, &[indx], newelem)
}

/// `array_prepend`: the array of one dimension with the first argument
/// before its first element. The lower bound of the array stays, so each
/// old element gets the next subscript. A NULL array counts as an empty
/// array.
fn array_prepend(call: &Call<'_>) -> Result<Value> {
    let newelem = ArrayElement::of(call.datum(0));
    let array = fetch_array_arg_replace_nulls(call, 1)?;
    let array = ArrayType::from_datum(&array);

    let (indx, lb0) = match array.ndim() {
        // Prepend the new element before the first one.
        1 => {
            let lb0 = array.lbound()[0];
            let indx = lb0.checked_sub(1).ok_or_else(integer_out_of_range)?;
            (indx, lb0)
        }
        0 => (1, 1),
        _ => return Err(not_one_dimensional()),
    };
    let result = array_set_element(array, &[indx], newelem)?;
    // Readjust the lower bound of the result to match the input's. Nothing
    // checks the upper bound that this gives, as in PostgreSQL.
    Ok(ArrayType::from_datum(&result).with_first_lbound(lb0))
}

/// `fetch_array_arg_replace_nulls`: the argument `argno`, which is an array.
/// When it is NULL, the result is the empty array of its type, which the
/// expression of the call gives.
fn fetch_array_arg_replace_nulls<'a>(call: &Call<'a>, argno: usize) -> Result<Cow<'a, Value>> {
    if !call.is_null(argno) {
        return Ok(Cow::Borrowed(call.datum(argno)));
    }
    // We have to look up the array type and the element type.
    let arr_typeid = call.arg_type(argno);
    if arr_typeid == INVALID_OID {
        return Err(could_not_determine_input_type());
    }
    let element_type = get_element_type(call.session(), arr_typeid)?;
    if element_type == INVALID_OID {
        return Err(ereport(
            ERRCODE_DATATYPE_MISMATCH,
            "input data type is not an array",
        ));
    }
    Ok(Cow::Owned(construct_empty_array(element_type)))
}

fn not_one_dimensional() -> LimboError {
    ereport(
        ERRCODE_DATA_EXCEPTION,
        "argument must be empty or one-dimensional array",
    )
}

fn integer_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range")
}

/// `array_cat`: the elements of the first array and then those of the
/// second. The arrays have the same number of dimensions, or one of them
/// has one dimension less and is one more element of the other. A NULL
/// array counts as an empty array, and two NULL arrays give NULL.
fn array_cat(call: &Call<'_>) -> Result<Value> {
    // Concatenating a null array is a no-op, just return the other input.
    if call.is_null(0) {
        if call.is_null(1) {
            return Ok(Value::Null);
        }
        return Ok(call.datum(1).clone());
    }
    if call.is_null(1) {
        return Ok(call.datum(0).clone());
    }
    let v1 = getarg_arraytype(call, 0);
    let v2 = getarg_arraytype(call, 1);
    let incompatible = |code: &'static str, detail: String| -> LimboError {
        Report::new(code, "cannot concatenate incompatible arrays")
            .detail(detail)
            .into()
    };

    let element_type = v1.elemtype();
    if element_type != v2.elemtype() {
        return Err(incompatible(
            ERRCODE_DATATYPE_MISMATCH,
            format!(
                "Arrays with element types {} and {} are not compatible for concatenation.",
                format_type_be(call.session(), element_type)?,
                format_type_be(call.session(), v2.elemtype())?
            ),
        ));
    }

    // We must have one of the following combinations of inputs:
    // 1) one empty array, and one non-empty array
    // 2) both arrays empty
    // 3) two arrays with ndims1 == ndims2
    // 4) ndims1 == ndims2 - 1
    // 5) ndims1 == ndims2 + 1
    let ndims1 = v1.ndim();
    let ndims2 = v2.ndim();
    // If one input array is empty, return the other one. If both are empty,
    // return the first.
    if ndims1 == 0 && ndims2 > 0 {
        return Ok(call.datum(1).clone());
    }
    if ndims2 == 0 {
        return Ok(call.datum(0).clone());
    }
    if ndims1 != ndims2 && ndims1 + 1 != ndims2 && ndims1 != ndims2 + 1 {
        return Err(incompatible(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            format!(
                "Arrays of {ndims1} and {ndims2} dimensions are not compatible for concatenation."
            ),
        ));
    }

    let (dims1, lbs1) = (v1.dims(), v1.lbound());
    let (dims2, lbs2) = (v2.dims(), v2.lbound());
    let differing_dimensions = || {
        incompatible(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            "Arrays with differing dimensions are not compatible for concatenation.".to_string(),
        )
    };
    let mut dims = [0; MAXDIM];
    let mut lbs = [0; MAXDIM];
    let ndims = if ndims1 == ndims2 {
        // The result has the same number of dimensions and the same lower
        // bounds as the first array. Its outer dimension is the sum of the
        // outer dimensions of the two.
        dims[0] = dims1[0] + dims2[0];
        lbs[0] = lbs1[0];
        for i in 1..ndims1 {
            if dims1[i] != dims2[i] || lbs1[i] != lbs2[i] {
                return Err(incompatible(
                    ERRCODE_ARRAY_SUBSCRIPT_ERROR,
                    "Arrays with differing element dimensions are not compatible for \
                     concatenation."
                        .to_string(),
                ));
            }
            dims[i] = dims1[i];
            lbs[i] = lbs1[i];
        }
        ndims1
    } else if ndims1 + 1 == ndims2 {
        // The first array is one more element of the second, which gives
        // the dimensions and the lower bounds.
        dims[..ndims2].copy_from_slice(dims2);
        lbs[..ndims2].copy_from_slice(lbs2);
        dims[0] += 1;
        for i in 0..ndims1 {
            if dims1[i] != dims[i + 1] || lbs1[i] != lbs[i + 1] {
                return Err(differing_dimensions());
            }
        }
        ndims2
    } else {
        // The second array is one more element of the first, which gives
        // the dimensions and the lower bounds.
        dims[..ndims1].copy_from_slice(dims1);
        lbs[..ndims1].copy_from_slice(lbs1);
        dims[0] += 1;
        for i in 0..ndims2 {
            if dims2[i] != dims[i + 1] || lbs2[i] != lbs[i + 1] {
                return Err(differing_dimensions());
            }
        }
        ndims1
    };
    let (dims, lbs) = (&dims[..ndims], &lbs[..ndims]);

    // Do this mainly for overflow checking.
    array_get_n_items(dims)?;
    array_check_bounds(dims, lbs)?;

    // The result has a null bitmap when one of the arrays has one.
    encode(
        element_type,
        dims,
        lbs,
        v1.hasnull() || v2.hasnull(),
        v1.iter().chain(v2.iter()),
    )
}

/// `array_agg_transfn`: the transition function of `array_agg` on values
/// that are not arrays. The state is an [ArrayBuildState].
fn array_agg_transfn(call: &Call<'_>) -> Result<Value> {
    let arg1_typeid = call.arg_type(1);
    if arg1_typeid == INVALID_OID {
        return Err(could_not_determine_input_type());
    }
    assert!(
        call.is_aggregate_call(),
        "array_agg_transfn called in non-aggregate context"
    );
    let mut state = call.internal_or_insert_with(|| init_array_result(arg1_typeid));
    state.accum(call.datum(1).clone())?;
    Ok(Value::Null)
}

/// `array_agg_finalfn`: the array of the values that `array_agg` got, or
/// NULL when it got none.
fn array_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());
    let Some(state) = call.internal::<ArrayBuildState>() else {
        // Returns null iff no input values.
        return Ok(Value::Null);
    };
    make_md_array_result(&state, &[state.nelems() as i32], &[1])
}

/// `array_agg_array_transfn`: the transition function of `array_agg` on
/// arrays. The state is an [ArrayBuildStateArr].
fn array_agg_array_transfn(call: &Call<'_>) -> Result<Value> {
    let arg1_typeid = call.arg_type(1);
    if arg1_typeid == INVALID_OID {
        return Err(could_not_determine_input_type());
    }
    assert!(
        call.is_aggregate_call(),
        "array_agg_array_transfn called in non-aggregate context"
    );
    if call.internal::<ArrayBuildStateArr>().is_none() {
        let state = init_array_result_arr(call.session(), arg1_typeid, INVALID_OID)?;
        call.internal_or_insert_with(|| state);
    }
    let mut state = call
        .internal::<ArrayBuildStateArr>()
        .expect("the state was made");
    state.accum(call.datum(1))?;
    Ok(Value::Null)
}

/// `array_agg_array_finalfn`: the array of the arrays that `array_agg` got,
/// or NULL when it got none.
fn array_agg_array_finalfn(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());
    let Some(state) = call.internal::<ArrayBuildStateArr>() else {
        // Returns null iff no input values.
        return Ok(Value::Null);
    };
    make_array_result_arr(&state)
}

fn could_not_determine_input_type() -> LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        "could not determine input data type",
    )
}

/// `array_position`: the subscript of the first element that is not
/// distinct from the second argument, or NULL.
fn array_position(call: &Call<'_>) -> Result<Value> {
    array_position_common(call)
}

/// `array_position_start`: [array_position] from the subscript of the third
/// argument.
fn array_position_start(call: &Call<'_>) -> Result<Value> {
    array_position_common(call)
}

/// `array_position_common`: the body of the two functions above.
fn array_position_common(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let array = getarg_arraytype(call, 0);
    // We refuse to search for elements in multi-dimensional arrays, since
    // we have no good way to report the element's location in the array.
    if array.ndim() > 1 {
        return Err(multidimensional_search());
    }
    // Searching in an empty array is well-defined, though: it always fails.
    if array.ndim() < 1 {
        return Ok(Value::Null);
    }
    let null_search = call.is_null(1);
    // Fast return when the array doesn't have nulls.
    if null_search && !array.contains_nulls() {
        return Ok(Value::Null);
    }
    let searched_element = call.datum(1);

    // PostgreSQL counts the position with wrapping arithmetic.
    let mut position = array.lbound()[0].wrapping_sub(1);
    // Figure out where to start.
    let position_min = if call.nargs() == 3 {
        if call.is_null(2) {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "initial position must not be null",
            ));
        }
        call.int32(2)
    } else {
        array.lbound()[0]
    };
    let eq = equality_function(call, array.elemtype())?;

    // Examine each array element until we find a match.
    for value in array.iter() {
        position = position.wrapping_add(1);
        // Skip initial elements if the caller requested so.
        if position < position_min {
            continue;
        }
        // Can't look at the array element's value if it's null; but if we
        // search for null, we have a hit and are done.
        if value.is_null() || null_search {
            if value.is_null() && null_search {
                return Ok(datum::int32(position));
            }
            continue;
        }
        // Not nulls, so run the equality function.
        if function_call_bool(&eq, searched_element, value)? {
            return Ok(datum::int32(position));
        }
    }
    Ok(Value::Null)
}

/// `array_positions`: the subscripts of all the elements that are not
/// distinct from the second argument, as an array of `int4`.
fn array_positions(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let array = getarg_arraytype(call, 0);
    // We refuse to search for elements in multi-dimensional arrays, since
    // we have no good way to report the element's location in the array.
    if array.ndim() > 1 {
        return Err(multidimensional_search());
    }
    let mut astate = init_array_result(INT4OID);
    if array.ndim() < 1 {
        return make_array_result(&astate);
    }
    let null_search = call.is_null(1);
    // Fast return when the array doesn't have nulls.
    if null_search && !array.contains_nulls() {
        return make_array_result(&astate);
    }
    let searched_element = call.datum(1);
    let mut position = array.lbound()[0].wrapping_sub(1);
    let eq = equality_function(call, array.elemtype())?;

    // Accumulate each array position iff the element matches the given
    // element.
    for value in array.iter() {
        position = position.wrapping_add(1);
        // Can't look at the array element's value if it's null; but if we
        // search for null, we have a hit.
        let hit = if value.is_null() || null_search {
            value.is_null() && null_search
        } else {
            // Not nulls, so run the equality function.
            function_call_bool(&eq, searched_element, value)?
        };
        if hit {
            astate.accum(datum::int32(position))?;
        }
    }
    make_array_result(&astate)
}

fn multidimensional_search() -> LimboError {
    ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "searching for elements in multidimensional arrays is not supported",
    )
}

/// `DatumGetBool(FunctionCall2Coll(..))` on the searched value and an
/// element, which are not NULL.
fn function_call_bool(
    function: &FmgrInfo<'_>,
    searched_element: &Value,
    value: ArrayElement<'_>,
) -> Result<bool> {
    let result = function.call(&[searched_element.clone(), value.to_value()])?;
    assert!(
        !matches!(result, Value::Null),
        "function {} returned NULL",
        function.fn_oid()
    );
    Ok(datum::get_bool(&result))
}

/// `array_reverse`: the array with the elements of its first dimension in
/// the opposite order.
fn array_reverse(call: &Call<'_>) -> Result<Value> {
    let array = getarg_arraytype(call, 0);
    // There is no point in reversing empty arrays or arrays with less than
    // two items.
    if array.ndim() < 1 || array.dims()[0] < 2 {
        return Ok(call.datum(0).clone());
    }
    // array_reverse_n. An item of the first dimension has `nelm` elements.
    let nitem = array.dims()[0] as usize;
    let nelm = array.nitems() / nitem;
    construct_md_array_of(
        (0..nitem)
            .rev()
            .flat_map(|item| (0..nelm).map(move |k| array.get(item * nelm + k))),
        array.dims(),
        array.lbound(),
        array.elemtype(),
    )
}

/// `array_sort`: the array with the elements of its first dimension in
/// rising order. A NULL element comes last.
fn array_sort(call: &Call<'_>) -> Result<Value> {
    array_sort_internal(call, false, false)
}

/// `array_sort_order`: [array_sort] in falling order when the second
/// argument is true. A NULL element then comes first.
fn array_sort_order(call: &Call<'_>) -> Result<Value> {
    let descending = call.bool(1);
    array_sort_internal(call, descending, descending)
}

/// `array_sort_order_nulls_first`: [array_sort_order], and the third
/// argument says whether a NULL element comes first.
fn array_sort_order_nulls_first(call: &Call<'_>) -> Result<Value> {
    array_sort_internal(call, call.bool(1), call.bool(2))
}

/// `array_sort_internal`: sorts the elements of an array of one dimension,
/// and the sub-arrays of an array of more dimensions.
fn array_sort_internal(call: &Call<'_>, descending: bool, nulls_first: bool) -> Result<Value> {
    let array = getarg_arraytype(call, 0);
    let ndim = array.ndim();
    // There is no point in sorting empty arrays or arrays with less than
    // two items.
    if ndim < 1 || array.dims()[0] < 2 {
        return Ok(call.datum(0).clone());
    }
    let (dims, lbs) = (array.dims(), array.lbound());
    let elmtyp = array.elemtype();
    let typentry = lookup_type_cache(call.session(), elmtyp)?;

    // Identify the sort operator to use.
    let (sort_typ, sort_opr) = if ndim == 1 {
        // For a 1-D array, sort the elements.
        let sort_opr = if descending {
            typentry.gt_opr
        } else {
            typentry.lt_opr
        };
        (elmtyp, sort_opr)
    } else {
        // Otherwise, sort the sub-arrays, which have the array type.
        if typentry.typarray == INVALID_OID {
            return Err(ereport(
                ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "could not find array type for data type {}",
                    format_type_be(call.session(), elmtyp)?
                ),
            ));
        }
        let sort_opr = if descending { ARRAY_GT_OP } else { ARRAY_LT_OP };
        (typentry.typarray, sort_opr)
    };
    // Fail if we don't know how to sort. The error message is chosen to
    // match what array_lt()/array_gt() will say in the multidimensional
    // case.
    if sort_opr == INVALID_OID {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "could not identify a comparison function for type {}",
                format_type_be(call.session(), elmtyp)?
            ),
        ));
    }

    // tuplesort_begin_datum: the comparison function of the operator's
    // B-tree operator family. PostgreSQL takes the sort support function of
    // the family when it has one, which gives the same order faster.
    let (opfamily, opcintype, strategy) = get_ordering_op_properties(sort_opr)
        .unwrap_or_else(|| panic!("operator {sort_opr} is not a valid ordering operator"));
    let cmp_proc = get_opfamily_proc(opfamily, opcintype, opcintype, BTORDER_PROC);
    assert!(
        cmp_proc != INVALID_OID,
        "missing support function {BTORDER_PROC}({opcintype},{opcintype}) in opfamily {opfamily}"
    );
    let sort = SortSupport {
        comparator: FmgrInfo::new(call, cmp_proc, call.collation()),
        reverse: strategy == BT_GREATER_STRATEGY_NUMBER,
        nulls_first,
    };

    // The values to sort: the elements, or the sub-arrays, which have the
    // other dimensions and their lower bounds.
    let nitem = dims[0] as usize;
    let nelm = array.nitems() / nitem;
    let mut values = Vec::with_capacity(nitem);
    for item in 0..nitem {
        values.push(if ndim == 1 {
            array.get(item).to_value()
        } else {
            construct_md_array_of(
                (0..nelm).map(|k| array.get(item * nelm + k)),
                &dims[1..],
                &lbs[1..],
                elmtyp,
            )?
        });
    }
    let order = sort.perform(&mut values)?;

    let mut astate = None;
    for position in order {
        astate = Some(accum_array_result_any(
            call.session(),
            astate,
            &values[position],
            sort_typ,
        )?);
    }
    let newarray = make_array_result_any(&astate.expect("an array of two or more items"))?;
    // Adjust the lower bound to match the input.
    Ok(ArrayType::from_datum(&newarray).with_first_lbound(lbs[0]))
}

/// How `array_sort` orders two values: what PostgreSQL's `SortSupport` holds
/// for a sort of datums.
struct SortSupport<'a> {
    /// The comparison function of the B-tree operator family.
    comparator: FmgrInfo<'a>,
    /// Whether the sort operator is the "greater than" of the family.
    reverse: bool,
    nulls_first: bool,
}

impl SortSupport<'_> {
    /// `tuplesort_performsort`: the positions of `values` in sorted order.
    ///
    /// This is a merge sort, so values that compare as equal keep their
    /// order. PostgreSQL does not say in which order its sort leaves them.
    /// A comparison can fail, so this is not the sort of the standard
    /// library.
    fn perform(&self, values: &mut [Value]) -> Result<Vec<usize>> {
        let mut order: Vec<usize> = (0..values.len()).collect();
        let mut scratch = order.clone();
        let mut width = 1;
        while width < order.len() {
            for start in (0..order.len()).step_by(2 * width) {
                let mid = (start + width).min(order.len());
                let end = (start + 2 * width).min(order.len());
                let (mut left, mut right) = (start, mid);
                for slot in scratch[start..end].iter_mut() {
                    let take_right = if left == mid {
                        true
                    } else if right == end {
                        false
                    } else {
                        self.compare(values, order[right], order[left])? == Ordering::Less
                    };
                    if take_right {
                        *slot = order[right];
                        right += 1;
                    } else {
                        *slot = order[left];
                        left += 1;
                    }
                }
            }
            std::mem::swap(&mut order, &mut scratch);
            width *= 2;
        }
        Ok(order)
    }

    /// `ApplySortComparator`: the order of the values at two positions.
    fn compare(&self, values: &mut [Value], a: usize, b: usize) -> Result<Ordering> {
        let nulls = |first: bool| {
            if first == self.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        };
        match (
            matches!(values[a], Value::Null),
            matches!(values[b], Value::Null),
        ) {
            (true, true) => return Ok(Ordering::Equal),
            (true, false) => return Ok(nulls(true)),
            (false, true) => return Ok(nulls(false)),
            (false, false) => {}
        }
        // The function takes its arguments as a slice. The two values move
        // into one for the call and then back, so that nothing is copied.
        let mut args = [
            std::mem::replace(&mut values[a], Value::Null),
            std::mem::replace(&mut values[b], Value::Null),
        ];
        let result = self.comparator.call(&args);
        values[a] = std::mem::replace(&mut args[0], Value::Null);
        values[b] = std::mem::replace(&mut args[1], Value::Null);
        let result = result?;
        assert!(
            !matches!(result, Value::Null),
            "function {} returned NULL",
            self.comparator.fn_oid()
        );
        let compare = datum::get_int32(&result).cmp(&0);
        Ok(if self.reverse {
            compare.reverse()
        } else {
            compare
        })
    }
}
