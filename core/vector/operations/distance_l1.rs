use super::{check_distance_operands, hamming_distance};
use crate::{
    vector::vector_types::{Vector, VectorSparse, VectorType},
    Result,
};

/// Computes the Manhattan (L1) distance between two vectors.
pub(in crate::vector) fn vector_distance_l1(v1: &Vector, v2: &Vector) -> Result<f64> {
    check_distance_operands(v1, v2)?;
    match v1.vector_type {
        VectorType::Float32Dense => {
            Ok(vector_f32_distance_l1(v1.as_f32_slice(), v2.as_f32_slice()))
        }
        VectorType::Float64Dense => {
            Ok(vector_f64_distance_l1(v1.as_f64_slice(), v2.as_f64_slice()))
        }
        VectorType::Float32Sparse => Ok(vector_f32_sparse_distance_l1(
            v1.as_f32_sparse(),
            v2.as_f32_sparse(),
        )),
        // 1-bit values represent +1/-1, so each differing bit adds |+1 - (-1)| = 2.0.
        VectorType::Float1Bit => Ok(2.0 * hamming_distance(v1, v2) as f64),
        VectorType::Float8 => Ok(vector_f8_distance_l1(v1, v2)),
    }
}

fn vector_f32_distance_l1(v1: &[f32], v2: &[f32]) -> f64 {
    v1.iter()
        .zip(v2.iter())
        .map(|(&a, &b)| (a as f64 - b as f64).abs())
        .sum()
}

fn vector_f64_distance_l1(v1: &[f64], v2: &[f64]) -> f64 {
    v1.iter().zip(v2.iter()).map(|(&a, &b)| (a - b).abs()).sum()
}

fn vector_f32_sparse_distance_l1(v1: VectorSparse<f32>, v2: VectorSparse<f32>) -> f64 {
    let mut v1_pos = 0;
    let mut v2_pos = 0;
    let mut sum = 0.0f64;
    while v1_pos < v1.idx.len() && v2_pos < v2.idx.len() {
        if v1.idx[v1_pos] == v2.idx[v2_pos] {
            sum += (v1.values[v1_pos] as f64 - v2.values[v2_pos] as f64).abs();
            v1_pos += 1;
            v2_pos += 1;
        } else if v1.idx[v1_pos] < v2.idx[v2_pos] {
            sum += (v1.values[v1_pos] as f64).abs();
            v1_pos += 1;
        } else {
            sum += (v2.values[v2_pos] as f64).abs();
            v2_pos += 1;
        }
    }
    while v1_pos < v1.idx.len() {
        sum += (v1.values[v1_pos] as f64).abs();
        v1_pos += 1;
    }
    while v2_pos < v2.idx.len() {
        sum += (v2.values[v2_pos] as f64).abs();
        v2_pos += 1;
    }
    sum
}

fn vector_f8_distance_l1(v1: &Vector, v2: &Vector) -> f64 {
    let (data1, alpha1, shift1) = v1.as_f8_data();
    let (data2, alpha2, shift2) = v2.as_f8_data();
    let mut sum = 0.0f64;
    for i in 0..v1.dims {
        let f1 = alpha1 as f64 * data1[i] as f64 + shift1 as f64;
        let f2 = alpha2 as f64 * data2[i] as f64 + shift2 as f64;
        sum += (f1 - f2).abs();
    }
    sum
}

#[cfg(test)]
mod tests {
    use quickcheck_macros::quickcheck;

    use super::*;
    use crate::vector::{
        operations::convert::vector_convert, vector_types::tests::ArbitraryVector,
    };

    #[test]
    fn test_vector_distance_l1_basic() {
        assert_eq!(vector_f32_distance_l1(&[], &[]), 0.0);
        assert_eq!(
            vector_f32_distance_l1(&[1.0, 2.0, 3.0], &[4.0, 0.0, 3.0]),
            5.0
        );
        assert_eq!(vector_f64_distance_l1(&[1.5, -2.5], &[-0.5, 2.5]), 7.0);
        assert_eq!(
            vector_f32_sparse_distance_l1(
                VectorSparse {
                    idx: &[0, 2],
                    values: &[1.0, 3.0],
                },
                VectorSparse {
                    idx: &[1, 2],
                    values: &[2.0, 1.0],
                },
            ),
            5.0
        );
    }

    #[test]
    fn test_vector_distance_l1_1bit() {
        let v1 = vector_convert(
            Vector::from_f32(crate::alloc::vec![1.0, -1.0, 1.0, -1.0]),
            VectorType::Float1Bit,
        )
        .unwrap();
        let v2 = vector_convert(
            Vector::from_f32(crate::alloc::vec![1.0, 1.0, -1.0, -1.0]),
            VectorType::Float1Bit,
        )
        .unwrap();
        assert_eq!(vector_distance_l1(&v1, &v2).unwrap(), 4.0);

        // Unused padding bits past `dims` in the final byte must be ignored.
        let p1 = Vector::from_slice(&[0x00, 0x0f, 0x03]).unwrap();
        let p2 = Vector::from_slice(&[0x80, 0x0f, 0x03]).unwrap();
        assert_eq!(vector_distance_l1(&p1, &p2).unwrap(), 0.0);
    }

    #[quickcheck]
    fn prop_vector_distance_l1_dense_vs_sparse(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let v1 = vector_convert(
            v1.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        let v2 = vector_convert(
            v2.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        let d_dense = vector_distance_l1(&v1, &v2).unwrap();
        let s1 = vector_convert(v1, VectorType::Float32Sparse).unwrap();
        let s2 = vector_convert(v2, VectorType::Float32Sparse).unwrap();
        let d_sparse = vector_distance_l1(&s1, &s2).unwrap();
        (d_dense - d_sparse).abs() < 1e-12 * d_dense.max(1.0)
    }

    #[quickcheck]
    fn prop_vector_distance_l1_f8_vs_dequantized(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let v1_f8 = vector_convert(
            v1.try_into().expect("generated vector must be valid"),
            VectorType::Float8,
        )
        .unwrap();
        let v2_f8 = vector_convert(
            v2.try_into().expect("generated vector must be valid"),
            VectorType::Float8,
        )
        .unwrap();
        let d_f8 = vector_distance_l1(&v1_f8, &v2_f8).unwrap();
        let v1_deq = vector_convert(v1_f8, VectorType::Float32Dense).unwrap();
        let v2_deq = vector_convert(v2_f8, VectorType::Float32Dense).unwrap();
        let d_deq = vector_distance_l1(&v1_deq, &v2_deq).unwrap();
        (d_f8 - d_deq).abs() < 1e-5 * d_deq.max(1.0)
    }

    /// The f32 dense and sparse paths accumulate the same f64 terms as the f64 path.
    #[quickcheck]
    fn prop_vector_distance_l1_f32_vs_f64(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let v1 = vector_convert(
            v1.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        let v2 = vector_convert(
            v2.try_into().expect("generated vector must be valid"),
            VectorType::Float32Dense,
        )
        .unwrap();
        let d_f32 = vector_f32_distance_l1(v1.as_f32_slice(), v2.as_f32_slice());
        let f64_1: Vec<f64> = v1.as_f32_slice().iter().map(|&x| x as f64).collect();
        let f64_2: Vec<f64> = v2.as_f32_slice().iter().map(|&x| x as f64).collect();
        let d_f64 = vector_f64_distance_l1(&f64_1, &f64_2);
        (d_f32 - d_f64).abs() == 0.0
    }
}
