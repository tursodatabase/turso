use crate::{
    alloc::{TursoTryWithCapacityExt, Vec},
    vector::{
        operations::convert::vector_convert,
        vector_types::{Vector, VectorType},
    },
    LimboError, Result,
};

#[derive(Clone, Copy)]
enum NormScale {
    Direct(f64),
    Scaled { max_abs: f64, scaled_norm: f64 },
}

impl NormScale {
    fn scale(self, x: f64) -> f64 {
        match self {
            Self::Direct(norm) => x / norm,
            Self::Scaled {
                max_abs,
                scaled_norm,
            } => (x / max_abs) / scaled_norm,
        }
    }
}

/// Scales `v` to unit Euclidean length while keeping its storage format.
/// Returns `Ok(None)` when `v` is empty, has zero norm, or has a non-finite norm.
#[turso_macros::allocation_site(crate::alloc::VectorAllocationSite::Normalize)]
pub(in crate::vector) fn vector_normalize(v: &Vector) -> Result<Option<Vector<'static>>> {
    if v.vector_type == VectorType::Float1Bit {
        return Err(LimboError::ConversionError(
            "vector_normalize is not supported for float1bit vectors".to_string(),
        ));
    }

    match v.vector_type {
        VectorType::Float32Dense => {
            let src = v.as_f32_slice();
            let Some(scale) = norm_scale_f64_iter(src.iter().map(|&x| x as f64)) else {
                return Ok(None);
            };
            let mut out = <Vec<f32> as TursoTryWithCapacityExt>::try_with_capacity_ext(src.len())?;
            for &x in src {
                out.push(scale.scale(x as f64) as f32);
            }
            Ok(Some(Vector::from_f32(out)))
        }
        VectorType::Float64Dense => {
            let src = v.as_f64_slice();
            let Some(scale) = norm_scale_f64_iter(src.iter().copied()) else {
                return Ok(None);
            };
            let mut out = <Vec<f64> as TursoTryWithCapacityExt>::try_with_capacity_ext(src.len())?;
            for &x in src {
                out.push(scale.scale(x));
            }
            Ok(Some(Vector::from_f64(out)))
        }
        VectorType::Float32Sparse => {
            let sparse = v.as_f32_sparse();
            let Some(scale) = norm_scale_f64_iter(sparse.values.iter().map(|&x| x as f64)) else {
                return Ok(None);
            };
            let mut values =
                <Vec<f32> as TursoTryWithCapacityExt>::try_with_capacity_ext(sparse.values.len())?;
            let mut idx =
                <Vec<u32> as TursoTryWithCapacityExt>::try_with_capacity_ext(sparse.idx.len())?;
            for (&i, &x) in sparse.idx.iter().zip(sparse.values.iter()) {
                let scaled = scale.scale(x as f64) as f32;
                if scaled != 0.0 {
                    values.push(scaled);
                    idx.push(i);
                }
            }
            Ok(Some(Vector::from_f32_sparse(v.dims, values, idx)?))
        }
        VectorType::Float8 => {
            let (data, alpha, shift) = v.as_f8_data();
            let alpha = alpha as f64;
            let shift = shift as f64;
            let decoded = data[..v.dims].iter().map(|&q| alpha * q as f64 + shift);
            let Some(scale) = norm_scale_f64_iter(decoded.clone()) else {
                return Ok(None);
            };
            // Re-quantize from normalized decoded values so rounding alpha and shift
            // independently cannot amplify cancellation error near zero.
            let mut normalized =
                <Vec<f32> as TursoTryWithCapacityExt>::try_with_capacity_ext(v.dims)?;
            for x in decoded {
                normalized.push(scale.scale(x) as f32);
            }
            Ok(Some(vector_convert(
                Vector::from_f32(normalized),
                VectorType::Float8,
            )?))
        }
        VectorType::Float1Bit => unreachable!("handled above"),
    }
}

/// Computes the Euclidean (L2) norm of `v`.
pub(in crate::vector) fn vector_norm(v: &Vector) -> f64 {
    match v.vector_type {
        VectorType::Float32Dense => l2_norm_f64_iter(v.as_f32_slice().iter().map(|&x| x as f64)),
        VectorType::Float64Dense => l2_norm_f64_iter(v.as_f64_slice().iter().copied()),
        VectorType::Float32Sparse => {
            l2_norm_f64_iter(v.as_f32_sparse().values.iter().map(|&x| x as f64))
        }
        VectorType::Float8 => {
            let (data, alpha, shift) = v.as_f8_data();
            let alpha = alpha as f64;
            let shift = shift as f64;
            l2_norm_f64_iter(data[..v.dims].iter().map(|&q| alpha * q as f64 + shift))
        }
        // 1-bit values represent +1/-1, so every component contributes 1.0 to the squared norm.
        VectorType::Float1Bit => (v.dims as f64).sqrt(),
    }
}

/// Computes the normalization scaling strategy for `iter`, using scaled coordinates
/// when direct division would lose precision on subnormal norms.
fn norm_scale_f64_iter(iter: impl Iterator<Item = f64> + Clone) -> Option<NormScale> {
    let sum_sq: f64 = iter.clone().map(|x| x * x).sum();
    if sum_sq.is_finite() && sum_sq >= f64::MIN_POSITIVE {
        return Some(NormScale::Direct(sum_sq.sqrt()));
    }
    if iter.clone().any(f64::is_nan) {
        return None;
    }
    let max_abs = iter.clone().map(f64::abs).fold(0.0_f64, f64::max);
    if max_abs == 0.0 || !max_abs.is_finite() {
        return None;
    }
    let scaled_norm = iter.map(|x| (x / max_abs).powi(2)).sum::<f64>().sqrt();
    if scaled_norm == 0.0 || !scaled_norm.is_finite() {
        return None;
    }
    Some(NormScale::Scaled {
        max_abs,
        scaled_norm,
    })
}

/// Computes the Euclidean norm in `f64`, falling back to max-scaled summation
/// when direct squaring overflows or underflows into subnormal range.
fn l2_norm_f64_iter(iter: impl Iterator<Item = f64> + Clone) -> f64 {
    let sum_sq: f64 = iter.clone().map(|x| x * x).sum();
    if sum_sq.is_finite() && sum_sq >= f64::MIN_POSITIVE {
        return sum_sq.sqrt();
    }
    if iter.clone().any(f64::is_nan) {
        return f64::NAN;
    }
    let max_abs = iter.clone().map(f64::abs).fold(0.0_f64, f64::max);
    if max_abs == 0.0 || !max_abs.is_finite() {
        return max_abs;
    }
    let scaled_sq: f64 = iter.map(|x| (x / max_abs).powi(2)).sum();
    max_abs * scaled_sq.sqrt()
}

#[cfg(test)]
mod tests {
    use quickcheck_macros::quickcheck;

    use super::*;
    use crate::vector::{
        operations::convert::vector_convert,
        vector_types::{tests::ArbitraryVector, VectorType},
    };

    #[test]
    fn test_vector_norm_basic() {
        let v32 = Vector::from_f32(crate::alloc::vec![3.0, 4.0]);
        assert!((vector_norm(&v32) - 5.0).abs() < 1e-12);

        let v64 = Vector::from_f64(crate::alloc::vec![3.0, 4.0]);
        assert!((vector_norm(&v64) - 5.0).abs() < 1e-12);

        let v_empty = Vector::from_f32(crate::alloc::vec![]);
        assert_eq!(vector_norm(&v_empty), 0.0);

        let v_zero = Vector::from_f32(crate::alloc::vec![0.0, 0.0]);
        assert_eq!(vector_norm(&v_zero), 0.0);

        let v_1bit = vector_convert(
            Vector::from_f32(crate::alloc::vec![1.0, -1.0, 1.0, -1.0]),
            VectorType::Float1Bit,
        )
        .unwrap();
        assert!((vector_norm(&v_1bit) - 2.0).abs() < 1e-12);
    }

    #[test]
    fn test_vector_norm_extreme_scale_and_subnormals() {
        let large = Vector::from_f64(crate::alloc::vec![3e200, 4e200]);
        assert!((vector_norm(&large) - 5e200).abs() < 1e188);

        let small = Vector::from_f64(crate::alloc::vec![3e-200, 4e-200]);
        assert!((vector_norm(&small) - 5e-200).abs() < 1e-212);

        // Squaring 1.6e-162 produces a subnormal f64; scaled norm must preserve full precision.
        let subnormal_sq = Vector::from_f64(crate::alloc::vec![1.6e-162]);
        assert!((vector_norm(&subnormal_sq) - 1.6e-162).abs() <= 1e-176);
        let unit_subnormal_sq = vector_normalize(&subnormal_sq).unwrap().unwrap();
        assert!((vector_norm(&unit_subnormal_sq) - 1.0).abs() < 1e-12);

        // Smallest positive subnormal f64 values must still normalize accurately in scaled coordinates.
        let tiny = Vector::from_f64(crate::alloc::vec![5e-324, 5e-324]);
        let unit_tiny = vector_normalize(&tiny).unwrap().unwrap();
        let vals = unit_tiny.as_f64_slice();
        let expected = std::f64::consts::FRAC_1_SQRT_2;
        assert!((vals[0] - expected).abs() < 1e-12);
        assert!((vals[1] - expected).abs() < 1e-12);
    }

    #[test]
    fn test_vector_normalize_f8_cancellation() {
        let blob = [
            0xff, 0x00, 0x00, 0x00, 0x81, 0x80, 0x80, 0x3b, 0x00, 0x00, 0x80, 0xbf, 0x00, 0x03,
            0x04,
        ];
        let v = Vector::from_slice(&blob).unwrap();
        let unit = vector_normalize(&v).unwrap().unwrap();
        assert_eq!(unit.vector_type, VectorType::Float8);
        assert!((vector_norm(&unit) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_vector_norm_nan_and_infinity() {
        let nan_only = Vector::from_f32(crate::alloc::vec![f32::NAN]);
        assert!(vector_norm(&nan_only).is_nan());
        assert!(vector_normalize(&nan_only).unwrap().is_none());

        let nan_mixed = Vector::from_f32(crate::alloc::vec![f32::NAN, 1.0]);
        assert!(vector_norm(&nan_mixed).is_nan());
        assert!(vector_normalize(&nan_mixed).unwrap().is_none());

        let inf_vec = Vector::from_f32(crate::alloc::vec![f32::INFINITY, 1.0]);
        assert_eq!(vector_norm(&inf_vec), f64::INFINITY);
        assert!(vector_normalize(&inf_vec).unwrap().is_none());

        let inf_nan = Vector::from_f32(crate::alloc::vec![f32::INFINITY, f32::NAN]);
        assert!(vector_norm(&inf_nan).is_nan());
        assert!(vector_normalize(&inf_nan).unwrap().is_none());
    }

    #[test]
    fn test_vector_normalize_basic_and_zero_consistency() {
        let v32 = Vector::from_f32(crate::alloc::vec![3.0, 4.0]);
        let unit = vector_normalize(&v32).unwrap().unwrap();
        assert_eq!(unit.vector_type, VectorType::Float32Dense);
        assert!((vector_norm(&unit) - 1.0).abs() < 1e-6);

        let v_zero_32 = Vector::from_f32(crate::alloc::vec![0.0, 0.0]);
        assert!(vector_normalize(&v_zero_32).unwrap().is_none());

        let v_zero_64 = Vector::from_f64(crate::alloc::vec![0.0, 0.0]);
        assert!(vector_normalize(&v_zero_64).unwrap().is_none());

        let v_zero_sparse = vector_convert(v_zero_32, VectorType::Float32Sparse).unwrap();
        assert!(vector_normalize(&v_zero_sparse).unwrap().is_none());

        let v_zero_f8 = vector_convert(
            Vector::from_f32(crate::alloc::vec![0.0, 0.0]),
            VectorType::Float8,
        )
        .unwrap();
        assert!(vector_normalize(&v_zero_f8).unwrap().is_none());

        let v_1bit = vector_convert(
            Vector::from_f32(crate::alloc::vec![1.0, -1.0]),
            VectorType::Float1Bit,
        )
        .unwrap();
        assert!(vector_normalize(&v_1bit).is_err());
    }

    #[quickcheck]
    fn prop_vector_norm_dense_vs_sparse(v: ArbitraryVector<100>) -> bool {
        let dense = vector_convert(
            v.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        let n_dense = vector_norm(&dense);
        let sparse = vector_convert(dense, VectorType::Float32Sparse).unwrap();
        let n_sparse = vector_norm(&sparse);
        (n_dense - n_sparse).abs() < 1e-12 * n_dense.max(1.0)
    }

    #[quickcheck]
    fn prop_vector_normalize_unit_norm(v: ArbitraryVector<100>) -> bool {
        let dense = vector_convert(
            v.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        match vector_normalize(&dense).unwrap() {
            None => vector_norm(&dense) == 0.0,
            Some(unit) => (vector_norm(&unit) - 1.0).abs() < 1e-5,
        }
    }
}
