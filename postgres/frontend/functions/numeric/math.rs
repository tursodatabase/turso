//! The functions of `numeric.c` on `NumericVar` that are more than the four
//! operations: `ceil_var`, `floor_var`, `gcd_var`, `sqrt_var`, `exp_var`,
//! `ln_var`, `log_var` and `power_var`.

use std::cmp::{max, min};

use turso_core::Result;

use super::var::{
    add_var, cmp_abs, cmp_var, decimal_weight, div_mod_var, div_var, div_var_int,
    int128_to_numericvar, int64_to_numericvar, mod_var, mul_var, numericvar_to_double_no_overflow,
    numericvar_to_int64, round_var, strip_var, sub_var, trunc_var, value_overflows_numeric_format,
    NumericVar, Sign, CONST_ONE, CONST_ONE_POINT_ONE, CONST_TWO, CONST_ZERO, CONST_ZERO_POINT_NINE,
    DEC_DIGITS, NBASE, NUMERIC_MAX_DISPLAY_SCALE, NUMERIC_MIN_DISPLAY_SCALE,
    NUMERIC_MIN_SIG_DIGITS, NUMERIC_WEIGHT_MAX,
};
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INVALID_ARGUMENT_FOR_LOG,
    ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
};

/// `NUMERIC_MAX_PRECISION * 2`: a limit of the decimal weight and of the
/// scale of a result of [exp_var].
pub(super) const NUMERIC_MAX_RESULT_SCALE: i32 = 2000;

// The C functions have these literals for log10(e), log10(2) and ln(10). The
// first two are not the nearest `f64` to the constant, so the constants of
// `f64::consts` can give another scale.
#[allow(clippy::approx_constant)]
pub(super) const LOG10_E: f64 = 0.434294481903252;
#[allow(clippy::approx_constant)]
const LOG10_2: f64 = 0.301029995663981;
#[allow(clippy::approx_constant)]
const LN_10: f64 = 2.302585092994046;

/// `ceil_var`: the least integer that is not less than the value.
pub(super) fn ceil_var(var: &NumericVar) -> NumericVar {
    let mut tmp = var.clone();
    trunc_var(&mut tmp, 0);
    if var.sign == Sign::Pos && cmp_var(var, &tmp) != 0 {
        tmp = add_var(&tmp, &CONST_ONE);
    }
    tmp
}

/// `floor_var`: the greatest integer that is not more than the value.
pub(super) fn floor_var(var: &NumericVar) -> NumericVar {
    let mut tmp = var.clone();
    trunc_var(&mut tmp, 0);
    if var.sign == Sign::Neg && cmp_var(var, &tmp) != 0 {
        tmp = sub_var(&tmp, &CONST_ONE);
    }
    tmp
}

/// `gcd_var`: the greatest common divisor.
pub(super) fn gcd_var(var1: &NumericVar, var2: &NumericVar) -> Result<NumericVar> {
    let res_dscale = max(var1.dscale, var2.dscale);

    // `var1` is the number with the greater absolute value. The loop would
    // do that too, with one more modulo.
    let cmp = cmp_abs(var1, var2);
    let (var1, var2) = if cmp < 0 { (var2, var1) } else { (var1, var2) };

    // No modulo when the absolute values are equal or the smaller is zero.
    if cmp == 0 || var2.ndigits == 0 {
        let mut result = var1.clone();
        result.sign = Sign::Pos;
        result.dscale = res_dscale;
        return Ok(result);
    }

    // The Euclidean algorithm.
    let mut tmp_arg = var1.clone();
    let mut result = var2.clone();
    loop {
        let r#mod = mod_var(&tmp_arg, &result)?;
        if r#mod.ndigits == 0 {
            break;
        }
        tmp_arg = result;
        result = r#mod;
    }
    result.sign = Sign::Pos;
    result.dscale = res_dscale;
    Ok(result)
}

/// `log_var`: the logarithm of `num` in the base `base`. It chooses the
/// display scale of the result.
pub(super) fn log_var(base: &NumericVar, num: &NumericVar) -> Result<NumericVar> {
    // Estimates of the decimal weights of ln(base), ln(num) and the result.
    let ln_base_dweight = estimate_ln_dweight(base);
    let ln_num_dweight = estimate_ln_dweight(num);
    let result_dweight = ln_num_dweight - ln_base_dweight;

    // The result has at least NUMERIC_MIN_SIG_DIGITS significant digits,
    // and a scale that is not less than the display scale of an operand.
    let mut rscale = NUMERIC_MIN_SIG_DIGITS - result_dweight;
    rscale = max(rscale, base.dscale);
    rscale = max(rscale, num.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    // The two logarithms have more significant digits than the result.
    let mut ln_base_rscale = rscale + result_dweight - ln_base_dweight + 8;
    ln_base_rscale = max(ln_base_rscale, NUMERIC_MIN_DISPLAY_SCALE);
    let mut ln_num_rscale = rscale + result_dweight - ln_num_dweight + 8;
    ln_num_rscale = max(ln_num_rscale, NUMERIC_MIN_DISPLAY_SCALE);

    let ln_base = ln_var(base, ln_base_rscale)?;
    let ln_num = ln_var(num, ln_num_rscale)?;
    div_var(&ln_num, &ln_base, rscale, true, false)
}

/// `power_var`: `base` to the power of `exp`. It chooses the display scale
/// of the result.
pub(super) fn power_var(base: &NumericVar, exp: &NumericVar) -> Result<NumericVar> {
    // An exponent that is an integer in the range of `int` has its own
    // function.
    if exp.is_integral() {
        if let Some(expval64) = numericvar_to_int64(exp) {
            if let Ok(expval) = i32::try_from(expval64) {
                return power_var_int(base, expval, exp.dscale);
            }
        }
    }

    // This avoids log(0) for 0 to the power of a number that is not an
    // integer. `power_var_int` handles 0 ^ 0.
    if cmp_var(base, &CONST_ZERO) == 0 {
        return Ok(NumericVar::zero(NUMERIC_MIN_SIG_DIGITS));
    }

    // A negative base needs an exponent that is an integer. The result is
    // then negative when the exponent is odd.
    let abs_base;
    let (base, res_sign) = if base.sign == Sign::Neg {
        // The SQL standard defines this error code.
        if exp.ndigits > 0 && exp.ndigits > exp.weight + 1 {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
                "a negative number raised to a non-integer power yields a complex result",
            ));
        }
        let odd = exp.ndigits > 0
            && exp.ndigits == exp.weight + 1
            && (exp.digits()[exp.ndigits as usize - 1] & 1) != 0;
        let mut positive = base.clone();
        positive.sign = Sign::Pos;
        abs_base = positive;
        (&abs_base, if odd { Sign::Neg } else { Sign::Pos })
    } else {
        (base, Sign::Pos)
    };

    // The scale of the ln() calculation needs an estimate of the weight of
    // the result, from a first calculation of exp * ln(base) with few
    // digits:
    //
    //   result = e ^ (exp * ln(base))
    //   so the decimal weight is exp * ln(base) * log10(e)
    //
    // `exp_var` accepts arguments up to NUMERIC_MAX_RESULT_SCALE * 3. This
    // test for overflow has a small margin, and `exp_var` finds the exact
    // limit.
    let ln_dweight = estimate_ln_dweight(base);

    // About 8 significant digits of ln(base). `ln_dweight` can be as small
    // as minus the largest display scale, so this scale can be more than
    // NUMERIC_MAX_DISPLAY_SCALE.
    let mut local_rscale = 8 - ln_dweight;
    local_rscale = max(local_rscale, NUMERIC_MIN_DISPLAY_SCALE);

    let ln_base = ln_var(base, local_rscale)?;
    let ln_num = mul_var(&ln_base, exp, local_rscale);
    let mut val = numericvar_to_double_no_overflow(&ln_num);

    if val.abs() > f64::from(NUMERIC_MAX_RESULT_SCALE) * 3.01 {
        if val > 0.0 {
            return Err(value_overflows_numeric_format());
        }
        return Ok(NumericVar::zero(NUMERIC_MAX_DISPLAY_SCALE));
    }

    // The approximate decimal weight of the result.
    val *= LOG10_E;

    let mut rscale = NUMERIC_MIN_SIG_DIGITS - val as i32;
    rscale = max(rscale, base.dscale);
    rscale = max(rscale, exp.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    // The significant digits that the result needs.
    let mut sig_digits = rscale + val as i32;
    sig_digits = max(sig_digits, 0);

    // The scale of the real exp * ln(base) calculation.
    local_rscale = sig_digits - ln_dweight + 8;
    local_rscale = max(local_rscale, NUMERIC_MIN_DISPLAY_SCALE);

    let ln_base = ln_var(base, local_rscale)?;
    let ln_num = mul_var(&ln_base, exp, local_rscale);
    let mut result = exp_var(&ln_num, rscale)?;

    if res_sign == Sign::Neg && result.ndigits > 0 {
        result.sign = Sign::Neg;
    }
    Ok(result)
}

/// `exp_var`: e to the power of the argument, to `rscale` digits after the
/// decimal point.
pub(super) fn exp_var(arg: &NumericVar, rscale: i32) -> Result<NumericVar> {
    let mut x = arg.clone();

    // The decimal weight of the result, from floating point, gives the
    // scale of the calculation.
    let mut val = numericvar_to_double_no_overflow(&x);

    // The limit is also in `power_var`.
    if val.abs() >= f64::from(NUMERIC_MAX_RESULT_SCALE * 3) {
        if val > 0.0 {
            return Err(value_overflows_numeric_format());
        }
        return Ok(NumericVar::zero(rscale));
    }

    // decimal weight = log10(e^x) = x * log10(e)
    let dweight = (val * LOG10_E) as i32;

    // Divide x by 2^ndiv2 so that it is in -0.01..0.01, where the Taylor
    // series converges fast. The test above gives abs(x) < 6000, so ndiv2
    // is at most 20.
    let mut ndiv2: i32;
    if val.abs() > 0.01 {
        ndiv2 = 1;
        val /= 2.0;
        while val.abs() > 0.01 {
            ndiv2 += 1;
            val /= 2.0;
        }
        let local_rscale = x.dscale + ndiv2;
        x = div_var_int(&x, 1 << ndiv2, 0, local_rscale, true)?;
    } else {
        ndiv2 = 0;
    }

    // The result has dweight + rscale + 1 significant digits. Raising the
    // series to the power 2^ndiv2 adds an error of about log10(2^ndiv2)
    // digits, so the calculation has that many digits more, and a few.
    let mut sig_digits = 1 + dweight + rscale + (f64::from(ndiv2) * LOG10_2) as i32;
    sig_digits = max(sig_digits, 0) + 8;
    let mut local_rscale = sig_digits - 1;

    // The Taylor series exp(x) = 1 + x + x^2/2! + x^3/3! + ..., until a
    // term is less than the scale of the calculation.
    let mut result = add_var(&CONST_ONE, &x);
    let mut elem = mul_var(&x, &x, local_rscale);
    let mut ni: i32 = 2;
    elem = div_var_int(&elem, ni, 0, local_rscale, true)?;
    while elem.ndigits != 0 {
        result = add_var(&result, &elem);
        elem = mul_var(&elem, &x, local_rscale);
        ni += 1;
        elem = div_var_int(&elem, ni, 0, local_rscale, true)?;
    }

    // Square the result ndiv2 times. The weight doubles with each product,
    // so the scale of the products can get smaller.
    while ndiv2 > 0 {
        ndiv2 -= 1;
        local_rscale = sig_digits - result.weight * 2 * DEC_DIGITS;
        local_rscale = max(local_rscale, NUMERIC_MIN_DISPLAY_SCALE);
        result = mul_var(&result, &result, local_rscale);
    }

    round_var(&mut result, rscale);
    Ok(result)
}

/// `estimate_ln_dweight`: an estimate of the decimal weight of the most
/// significant digit of the natural logarithm, log10(abs(ln(var))). The
/// result is 0 for a value that has no logarithm.
pub(super) fn estimate_ln_dweight(var: &NumericVar) -> i32 {
    if var.sign != Sign::Pos {
        return 0;
    }

    if cmp_var(var, &CONST_ZERO_POINT_NINE) >= 0 && cmp_var(var, &CONST_ONE_POINT_ONE) <= 0 {
        // 0.9 <= var <= 1.1: ln(var) has a negative weight, which can be
        // very large. Estimate it with ln(1+x) ~= x.
        let x = sub_var(var, &CONST_ONE);
        if x.ndigits > 0 {
            // The weight of the most significant decimal digit of x.
            x.weight * DEC_DIGITS + decimal_weight(x.digits()[0])
        } else {
            // ln(1) = 0 exactly.
            0
        }
    } else if var.ndigits > 0 {
        // Estimate the logarithm from the first two digits. That is
        // accurate when the value is not close to 1.
        let var_digits = var.digits();
        let mut digits = i32::from(var_digits[0]);
        let mut dweight = var.weight * DEC_DIGITS;
        if var.ndigits > 1 {
            digits = digits * NBASE + i32::from(var_digits[1]);
            dweight -= DEC_DIGITS;
        }
        // var ~= digits * 10^dweight, so ln(var) ~= ln(digits) + dweight *
        // ln(10).
        let ln_var = f64::from(digits).ln() + f64::from(dweight) * LN_10;
        ln_var.abs().log10() as i32
    } else {
        0
    }
}

/// `ln_var`: the natural logarithm, to `rscale` digits after the decimal
/// point.
pub(super) fn ln_var(arg: &NumericVar, rscale: i32) -> Result<NumericVar> {
    let cmp = cmp_var(arg, &CONST_ZERO);
    if cmp == 0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_LOG,
            "cannot take logarithm of zero",
        ));
    } else if cmp < 0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_LOG,
            "cannot take logarithm of a negative number",
        ));
    }

    let mut x = arg.clone();
    let mut fact = CONST_TWO.clone();

    // Take square roots until 0.9 < x < 1.1. Each one halves the weight of
    // x, so the scale changes to keep about rscale + 6 significant digits,
    // and a few more. The scale can be negative here, which `sqrt_var`
    // allows.
    let mut nsqrt: i32 = 0;
    while cmp_var(&x, &CONST_ZERO_POINT_NINE) <= 0 {
        let local_rscale = rscale - x.weight * DEC_DIGITS / 2 + 8;
        x = sqrt_var(&x, local_rscale)?;
        fact = mul_var(&fact, &CONST_TWO, 0);
        nsqrt += 1;
    }
    while cmp_var(&x, &CONST_ONE_POINT_ONE) >= 0 {
        let local_rscale = rscale - x.weight * DEC_DIGITS / 2 + 8;
        x = sqrt_var(&x, local_rscale)?;
        fact = mul_var(&fact, &CONST_TWO, 0);
        nsqrt += 1;
    }

    // The Taylor series for 0.5 * ln((1+z)/(1-z)),
    //
    //   z + z^3/3 + z^5/5 + ...
    //
    // where z = (x-1)/(x+1) is in about -0.053..0.048. Its result is
    // multiplied by 2^(nsqrt+1), which has a decimal weight of
    // (nsqrt+1) * log10(2), so the calculation has that many digits more,
    // and a few.
    let local_rscale = rscale + (f64::from(nsqrt + 1) * LOG10_2) as i32 + 8;

    let mut result = sub_var(&x, &CONST_ONE);
    let elem = add_var(&x, &CONST_ONE);
    result = div_var(&result, &elem, local_rscale, true, false)?;
    let mut xx = result.clone();
    let x = mul_var(&result, &result, local_rscale);

    let mut ni: i32 = 1;
    loop {
        ni += 2;
        xx = mul_var(&xx, &x, local_rscale);
        let elem = div_var_int(&xx, ni, 0, local_rscale, true)?;
        if elem.ndigits == 0 {
            break;
        }
        result = add_var(&result, &elem);
        if elem.weight < (result.weight - local_rscale * 2 / DEC_DIGITS) {
            break;
        }
    }

    // Multiply by the factor of the square roots, and round.
    Ok(mul_var(&result, &fact, rscale))
}

/// `sqrt_var`: the square root, by the Karatsuba Square Root algorithm. A
/// negative `rscale` rounds before the decimal point.
pub(super) fn sqrt_var(arg: &NumericVar, rscale: i32) -> Result<NumericVar> {
    let stat = cmp_var(arg, &CONST_ZERO);
    if stat == 0 {
        return Ok(NumericVar::zero(rscale));
    }
    // SQL2003 defines sqrt() in terms of power, so the error code is that
    // of the power function.
    if stat < 0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            "cannot take square root of a negative number",
        ));
    }
    let arg_digits = arg.digits();
    // The digit `index` of the argument, or 0 after its last digit.
    let arg_digit = |index: i32| -> i64 {
        if index < arg.ndigits {
            i64::from(arg_digits[index as usize])
        } else {
            0
        }
    };

    // The weight of the result is half the weight of the argument, rounded
    // toward minus infinity.
    let res_weight = if arg.weight >= 0 {
        arg.weight / 2
    } else {
        -((-arg.weight - 1) / 2 + 1)
    };

    // The digits of base NBASE to compute: at least one more decimal digit
    // than `rscale`, for a correct rounding, and at least one digit.
    let mut res_ndigits = if rscale + 1 >= 0 {
        res_weight + 1 + (rscale + DEC_DIGITS) / DEC_DIGITS
    } else {
        res_weight + 1 - (-rscale - 1) / DEC_DIGITS
    };
    res_ndigits = max(res_ndigits, 1);

    // The digits of the argument that this precision needs: each digit
    // before the decimal point, and two for each digit of the result after
    // the decimal point.
    let mut src_ndigits = arg.weight + 1 + (res_ndigits - res_weight - 1) * 2;
    src_ndigits = max(src_ndigits, 1);

    // From here the argument and the result are integers. The algorithm is
    //
    //   SqrtRem(n = a3*b^3 + a2*b^2 + a1*b + a0):
    //     (s, r) = SqrtRem(a3*b + a2)
    //     (q, u) = DivRem(r*b + a1, 2*s)
    //     s = s*b + q
    //     r = u*b + a0 - q^2
    //     if r < 0: r = r + s, s = s - 1, r = r + s
    //
    // with b = NBASE^blen. It runs here from the innermost square root
    // outward, and reads each digit of the argument once. `ndigits[step]`
    // is the number of digits of the argument that are used at the end of
    // a step, the last step first.
    let mut ndigits = [0i32; 32];
    let mut step: i32 = 0;
    loop {
        ndigits[step as usize] = src_ndigits;
        if src_ndigits <= 4 {
            break;
        }
        // Choose b so that a3 >= b/4.
        let mut blen = src_ndigits / 4;
        if blen * 4 == src_ndigits && i32::from(arg_digits[0]) < NBASE / 4 {
            blen -= 1;
        }
        // The digits of the next step, the inner square root.
        src_ndigits -= 2 * blen;
        step += 1;
    }

    // The first step: the argument has at most 4 digits and fits in an
    // `int64`. Its square root is estimated in floating point.
    let mut arg_int64 = arg_digit(0);
    let mut src_idx: i32 = 1;
    while src_idx < src_ndigits {
        arg_int64 *= i64::from(NBASE);
        arg_int64 += arg_digit(src_idx);
        src_idx += 1;
    }
    let mut s_int64 = (arg_int64 as f64).sqrt() as i64;
    let mut r_int64 = arg_int64 - s_int64 * s_int64;

    // Newton's method corrects the estimate when the remainder shows that
    // it is wrong.
    while r_int64 < 0 || r_int64 > 2 * s_int64 {
        s_int64 = (s_int64 + arg_int64 / s_int64) / 2;
        r_int64 = arg_int64 - s_int64 * s_int64;
    }

    // The steps whose result still fits in an `int64`: 8 digits or fewer.
    step -= 1;
    while step >= 0 && ndigits[step as usize] <= 8 {
        src_ndigits = ndigits[step as usize];
        let blen = (src_ndigits - src_idx) / 2;

        // Take a1 and a0 from the argument, and compute b.
        let mut a0: i64 = 0;
        let mut a1: i64 = 0;
        let mut b: i64 = 1;
        for _ in 0..blen {
            b *= i64::from(NBASE);
            a1 = a1 * i64::from(NBASE) + arg_digit(src_idx);
            src_idx += 1;
        }
        for _ in 0..blen {
            a0 = a0 * i64::from(NBASE) + arg_digit(src_idx);
            src_idx += 1;
        }

        // (q, u) = DivRem(r*b + a1, 2*s)
        let numer = r_int64 * b + a1;
        let denom = 2 * s_int64;
        let q = numer / denom;
        let u = numer - q * denom;

        // s = s*b + q and r = u*b + a0 - q^2
        s_int64 = s_int64 * b + q;
        r_int64 = u * b + a0 - q * q;
        if r_int64 < 0 {
            // s is too large by 1.
            r_int64 += s_int64;
            s_int64 -= 1;
            r_int64 += s_int64;
        }
        assert_eq!(src_idx, src_ndigits);
        step -= 1;
    }

    // The steps whose result fits in 128 bits: 16 digits or fewer. In the
    // last step of all the remainder is not needed.
    let mut s_var;
    let mut r_var = NumericVar::zero(0);
    if step >= 0 {
        let mut s_int128 = i128::from(s_int64);
        let mut r_int128 = i128::from(r_int64);

        while step >= 0 && ndigits[step as usize] <= 16 {
            src_ndigits = ndigits[step as usize];
            let blen = (src_ndigits - src_idx) / 2;

            let mut a0: i64 = 0;
            let mut a1: i64 = 0;
            let mut b: i64 = 1;
            for _ in 0..blen {
                b *= i64::from(NBASE);
                a1 = a1 * i64::from(NBASE) + arg_digit(src_idx);
                src_idx += 1;
            }
            for _ in 0..blen {
                a0 = a0 * i64::from(NBASE) + arg_digit(src_idx);
                src_idx += 1;
            }

            let numer = r_int128 * i128::from(b) + i128::from(a1);
            let denom = 2 * s_int128;
            let q = numer / denom;
            let u = numer - q * denom;

            s_int128 = s_int128 * i128::from(b) + q;
            r_int128 = u * i128::from(b) + i128::from(a0) - q * q;
            if r_int128 < 0 {
                r_int128 += s_int128;
                s_int128 -= 1;
                r_int128 += s_int128;
            }
            assert_eq!(src_idx, src_ndigits);
            step -= 1;
        }

        s_var = int128_to_numericvar(s_int128);
        if step >= 0 {
            r_var = int128_to_numericvar(r_int128);
        }
    } else {
        s_var = int64_to_numericvar(s_int64);
    }

    // The other steps use numeric variables.
    while step >= 0 {
        src_ndigits = ndigits[step as usize];
        let blen = (src_ndigits - src_idx) / 2;

        // The `blen` digits of the argument from `src_idx`, as an integer.
        let part = |src_idx: i32| -> NumericVar {
            if src_idx < arg.ndigits {
                let tmp_len = min(blen, arg.ndigits - src_idx);
                let from = src_idx as usize;
                let mut part = NumericVar::from_digits(
                    &arg_digits[from..from + tmp_len as usize],
                    blen - 1,
                    Sign::Pos,
                    0,
                );
                strip_var(&mut part);
                part
            } else {
                NumericVar::zero(0)
            }
        };
        let a1_var = part(src_idx);
        src_idx += blen;
        let a0_var = part(src_idx);
        src_idx += blen;

        // (q, u) = DivRem(r*b + a1, 2*s)
        let mut q_var = r_var.clone();
        q_var.weight += blen;
        q_var = add_var(&q_var, &a1_var);
        let u_var = add_var(&s_var, &s_var);
        let (q_var, mut u_var) = div_mod_var(&q_var, &u_var)?;

        // s = s*b + q
        s_var.weight += blen;
        s_var = add_var(&s_var, &q_var);

        // r = u*b + a0 - q^2. The last step only needs to know whether r
        // is negative, so it compares.
        u_var.weight += blen;
        u_var = add_var(&u_var, &a0_var);
        let q_var = mul_var(&q_var, &q_var, 0);

        if step > 0 {
            r_var = sub_var(&u_var, &q_var);
            if r_var.sign == Sign::Neg {
                // s is too large by 1.
                r_var = add_var(&r_var, &s_var);
                s_var = sub_var(&s_var, &CONST_ONE);
                r_var = add_var(&r_var, &s_var);
            }
        } else if cmp_var(&u_var, &q_var) < 0 {
            s_var = sub_var(&s_var, &CONST_ONE);
        }
        assert_eq!(src_idx, src_ndigits);
        step -= 1;
    }

    // The result, rounded to the precision that the caller asked for.
    let mut result = s_var;
    result.weight = res_weight;
    result.sign = Sign::Pos;
    round_var(&mut result, rscale);
    strip_var(&mut result);
    Ok(result)
}

/// `power_var_int`: `base` to the power of the integer `exp`, whose display
/// scale is `exp_dscale`. It chooses the display scale of the result.
fn power_var_int(base: &NumericVar, exp: i32, exp_dscale: i32) -> Result<NumericVar> {
    // The scale of the result needs an estimate of its decimal weight,
    // from floating point. The same estimate finds a result that is sure
    // to overflow or to underflow.
    let f: f64 = if base.ndigits != 0 {
        // Choose f and p so that base ~= f * 10^p. Then
        // log10(result) = log10(base^exp) ~= exp * (log10(f) + p).
        let digits = base.digits();
        let mut f = f64::from(digits[0]);
        let mut p = base.weight * DEC_DIGITS;
        let mut i = 1;
        while i < base.ndigits && i * DEC_DIGITS < 16 {
            f = f * f64::from(NBASE) + f64::from(digits[i as usize]);
            p -= DEC_DIGITS;
            i += 1;
        }
        f64::from(exp) * (f.log10() + f64::from(p))
    } else {
        // The result is 0 or 1 (weight 0), or an error.
        0.0
    };

    if f > f64::from((NUMERIC_WEIGHT_MAX + 1) * DEC_DIGITS) {
        return Err(value_overflows_numeric_format());
    }
    if f + 1.0 < f64::from(-NUMERIC_MAX_DISPLAY_SCALE) {
        return Ok(NumericVar::zero(NUMERIC_MAX_DISPLAY_SCALE));
    }

    // The scale of the result, chosen as in `power_var`.
    let mut rscale = NUMERIC_MIN_SIG_DIGITS - f as i32;
    rscale = max(rscale, base.dscale);
    rscale = max(rscale, exp_dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    match exp {
        0 => {
            // 0 ^ 0 is 1, as SQL:2003 requires.
            let mut result = CONST_ONE.clone();
            result.dscale = rscale;
            return Ok(result);
        }
        1 => {
            let mut result = base.clone();
            round_var(&mut result, rscale);
            return Ok(result);
        }
        -1 => return div_var(&CONST_ONE, base, rscale, true, true),
        2 => return Ok(mul_var(base, base, rscale)),
        _ => {}
    }

    if base.ndigits == 0 {
        if exp < 0 {
            return Err(ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero"));
        }
        return Ok(NumericVar::zero(rscale));
    }

    // The general case multiplies `base` by the bits of `exp`. The scale
    // of each product keeps a fixed number of significant digits, enough
    // for the scale of the result.

    // About the number of significant digits of the result. The test for
    // underflow above and the choice of `rscale` make it more than 0.
    let mut sig_digits = 1 + rscale + f as i32;

    // The products can add an error of about log10(abs(exp)) digits, so
    // the calculation has that many digits more, and a few.
    sig_digits += f64::from(exp).abs().ln() as i32 + 8;

    let mut neg = exp < 0;
    let mut mask = exp.unsigned_abs();

    let mut base_prod = base.clone();
    let mut result = if mask & 1 != 0 {
        base.clone()
    } else {
        CONST_ONE.clone()
    };

    loop {
        mask >>= 1;
        if mask == 0 {
            break;
        }
        // The scales hold the products to the number of significant digits
        // that the result needs, and are not more than the scales of the
        // exact products.
        let mut local_rscale = sig_digits - 2 * base_prod.weight * DEC_DIGITS;
        local_rscale = min(local_rscale, 2 * base_prod.dscale);
        local_rscale = max(local_rscale, NUMERIC_MIN_DISPLAY_SCALE);
        base_prod = mul_var(&base_prod, &base_prod, local_rscale);

        if mask & 1 != 0 {
            local_rscale = sig_digits - (base_prod.weight + result.weight) * DEC_DIGITS;
            local_rscale = min(local_rscale, base_prod.dscale + result.dscale);
            local_rscale = max(local_rscale, NUMERIC_MIN_DISPLAY_SCALE);
            result = mul_var(&base_prod, &result, local_rscale);
        }

        // When a weight is more than an `int16` holds, the result is sure
        // to overflow, or to underflow for a negative exponent.
        if base_prod.weight > NUMERIC_WEIGHT_MAX || result.weight > NUMERIC_WEIGHT_MAX {
            if !neg {
                return Err(value_overflows_numeric_format());
            }
            result = NumericVar::zero(result.dscale);
            neg = false;
            break;
        }
    }

    if neg {
        div_var(&CONST_ONE, &result, rscale, true, false)
    } else {
        round_var(&mut result, rscale);
        Ok(result)
    }
}
