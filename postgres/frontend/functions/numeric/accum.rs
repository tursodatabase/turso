//! `NumericSumAccum`, the fast sum accumulator of `numeric.c`.

use super::var::{add_var, strip_var, NumericDigit, NumericVar, Sign, CONST_ZERO, NBASE};

/// The sum of many finite values.
///
/// The digits are 32 bits wide, so up to `NBASE - 1` values are added with
/// no propagation of carries. `num_uncarried` counts the values added since
/// the last propagation. The positive values and the negative values have a
/// sum each, of the same size, weight and scale, and [accum_sum_final] adds
/// the two.
///
/// When a new value has more digits or a larger weight, the sums grow. One
/// digit that is 0 is kept before the digits for the carry of a
/// propagation. `have_carry_space` is false after a propagation used it.
///
/// A new accumulator has all fields 0. It does not take NaN or an infinity.
#[derive(Debug, Default, Clone)]
pub(super) struct NumericSumAccum {
    ndigits: i32,
    weight: i32,
    dscale: i32,
    num_uncarried: i32,
    have_carry_space: bool,
    pos_digits: Vec<i32>,
    neg_digits: Vec<i32>,
}

/// `accum_sum_reset`: sets the sum to zero. The sizes do not change.
pub(super) fn accum_sum_reset(accum: &mut NumericSumAccum) {
    accum.dscale = 0;
    accum.pos_digits.fill(0);
    accum.neg_digits.fill(0);
}

/// `accum_sum_add`: adds a finite value.
pub(super) fn accum_sum_add(accum: &mut NumericSumAccum, val: &NumericVar) {
    // Propagate the carries before a digit can overflow.
    if accum.num_uncarried == NBASE - 1 {
        accum_sum_carry(accum);
    }

    // Change the weight or the scale of the sums so that they hold the new
    // value.
    accum_sum_rescale(accum, val);

    let accum_digits = if val.sign == Sign::Pos {
        &mut accum.pos_digits
    } else {
        &mut accum.neg_digits
    };
    let first = (accum.weight - val.weight) as usize;
    for (accum_digit, &val_digit) in accum_digits[first..].iter_mut().zip(val.digits()) {
        *accum_digit += i32::from(val_digit);
    }
    accum.num_uncarried += 1;
}

/// `accum_sum_rescale`: makes the sums large enough for `val`.
fn accum_sum_rescale(accum: &mut NumericSumAccum, val: &NumericVar) {
    let old_weight = accum.weight;
    let old_ndigits = accum.ndigits;
    let mut accum_weight = old_weight;
    let mut accum_ndigits = old_ndigits;

    // When the new value has a larger weight, the sums get zeros before
    // their digits. The weight of the accumulator is always one more than
    // the values need, so that the last propagation has a digit for its
    // carry.
    if val.weight >= accum_weight {
        accum_weight = val.weight + 1;
        accum_ndigits += accum_weight - old_weight;
    }
    // The new value is small, but the last propagation can have used the
    // digit for the carry. Then make another one.
    else if !accum.have_carry_space {
        accum_weight += 1;
        accum_ndigits += 1;
    }

    // Is the new value wider on the right side?
    let accum_rscale = accum_ndigits - accum_weight - 1;
    let val_rscale = val.ndigits - val.weight - 1;
    if val_rscale > accum_rscale {
        accum_ndigits += val_rscale - accum_rscale;
    }

    if accum_ndigits != old_ndigits || accum_weight != old_weight {
        let weightdiff = (accum_weight - old_weight) as usize;
        for digits in [&mut accum.pos_digits, &mut accum.neg_digits] {
            let mut new_digits = vec![0i32; accum_ndigits as usize];
            new_digits[weightdiff..weightdiff + digits.len()].copy_from_slice(digits);
            *digits = new_digits;
        }
        accum.weight = accum_weight;
        accum.ndigits = accum_ndigits;
        assert!(accum.pos_digits[0] == 0 && accum.neg_digits[0] == 0);
        accum.have_carry_space = true;
    }

    if val.dscale > accum.dscale {
        accum.dscale = val.dscale;
    }
}

/// `accum_sum_final`: the value of the sum.
pub(super) fn accum_sum_final(accum: &mut NumericSumAccum) -> NumericVar {
    if accum.ndigits == 0 {
        return CONST_ZERO.clone();
    }

    accum_sum_carry(accum);

    let narrow = |digits: &[i32], sign: Sign| -> NumericVar {
        let digits: Vec<NumericDigit> = digits
            .iter()
            .map(|&digit| {
                assert!(digit < NBASE);
                digit as NumericDigit
            })
            .collect();
        NumericVar::from_digits(&digits, accum.weight, sign, accum.dscale)
    };
    let pos_var = narrow(&accum.pos_digits, Sign::Pos);
    let neg_var = narrow(&accum.neg_digits, Sign::Neg);

    let mut result = add_var(&pos_var, &neg_var);
    strip_var(&mut result);
    result
}

/// `accum_sum_carry`: propagates the carries.
fn accum_sum_carry(accum: &mut NumericSumAccum) {
    // Nothing to do when no value was added since the last propagation.
    if accum.num_uncarried == 0 {
        return;
    }

    // The weight of the accumulator is one more than its value needs
    // before the propagation, so the first digit is free for a carry.
    assert!(accum.pos_digits[0] == 0 && accum.neg_digits[0] == 0);

    for dig in [&mut accum.pos_digits, &mut accum.neg_digits] {
        let mut carry: i32 = 0;
        let mut newdig: i32 = 0;
        for entry in dig.iter_mut().rev() {
            newdig = *entry + carry;
            if newdig >= NBASE {
                carry = newdig / NBASE;
                newdig -= carry * NBASE;
            } else {
                carry = 0;
            }
            *entry = newdig;
        }
        // The digit that was free for a carry is now in use.
        if newdig > 0 {
            accum.have_carry_space = false;
        }
    }
    accum.num_uncarried = 0;
}
