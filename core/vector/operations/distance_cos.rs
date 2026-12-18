use super::{check_distance_operands, hamming_distance, simsimd_or_rust};
use crate::{
    vector::vector_types::{Vector, VectorSparse, VectorType},
    Result,
};

pub fn vector_distance_cos(v1: &Vector, v2: &Vector) -> Result<f64> {
    check_distance_operands(v1, v2)?;
    match v1.vector_type {
        VectorType::Float32Dense => Ok(vector_f32_distance_cos_simsimd(
            v1.as_f32_slice(),
            v2.as_f32_slice(),
        )),
        VectorType::Float64Dense => Ok(vector_f64_distance_cos_simsimd(
            v1.as_f64_slice(),
            v2.as_f64_slice(),
        )),
        VectorType::Float32Sparse => Ok(vector_f32_sparse_distance_cos(
            v1.as_f32_sparse(),
            v2.as_f32_sparse(),
        )),
        // For 1-bit vectors, cosine distance returns hamming distance (matching libsql)
        VectorType::Float1Bit => Ok(hamming_distance(v1, v2) as f64),
        VectorType::Float8 => Ok(vector_f8_distance_cos(v1, v2)),
    }
}

fn vector_f8_distance_cos(v1: &Vector, v2: &Vector) -> f64 {
    let (data1, alpha1, shift1) = v1.as_f8_data();
    let (data2, alpha2, shift2) = v2.as_f8_data();
    let dims = v1.dims;

    let (mut sum1, mut sum2, mut sumsq1, mut sumsq2, mut doti) = (0u64, 0u64, 0u64, 0u64, 0u64);
    for i in 0..dims {
        let q1 = data1[i] as u64;
        let q2 = data2[i] as u64;
        sum1 += q1;
        sum2 += q2;
        sumsq1 += q1 * q1;
        sumsq2 += q2 * q2;
        doti += q1 * q2;
    }

    let a1 = alpha1 as f64;
    let a2 = alpha2 as f64;
    let s1 = shift1 as f64;
    let s2 = shift2 as f64;
    let d = dims as f64;

    let dot = a1 * a2 * doti as f64 + a1 * s2 * sum1 as f64 + a2 * s1 * sum2 as f64 + s1 * s2 * d;
    let norm1 = a1 * a1 * sumsq1 as f64 + 2.0 * a1 * s1 * sum1 as f64 + s1 * s1 * d;
    let norm2 = a2 * a2 * sumsq2 as f64 + 2.0 * a2 * s2 * sum2 as f64 + s2 * s2 * d;

    1.0 - dot / (norm1 * norm2).sqrt()
}

fn vector_f32_distance_cos_simsimd(v1: &[f32], v2: &[f32]) -> f64 {
    simsimd_or_rust!(
        <f32 as simsimd::SpatialSimilarity>::cosine(v1, v2).unwrap_or(f64::NAN),
        vector_f32_distance_cos_rust(v1, v2)
    )
}

#[allow(dead_code)]
fn vector_f32_distance_cos_rust(v1: &[f32], v2: &[f32]) -> f64 {
    // Accumulate in f64 like the sparse path, so that dense and sparse results
    // agree on builds without simsimd. A single f32 sum over 100 elements
    // loses about 1e-6; simsimd splits the sum over f32 lanes, which loses less.
    let (mut dot, mut norm1, mut norm2) = (0.0f64, 0.0f64, 0.0f64);
    for (&a, &b) in v1.iter().zip(v2.iter()) {
        let (a, b) = (a as f64, b as f64);
        dot += a * b;
        norm1 += a * a;
        norm2 += b * b;
    }
    // simsimd calls two zero vectors identical, and a zero vector maximally
    // distant from any other vector. Match it so the fallback and the SIMD
    // path agree.
    if norm1 == 0.0 && norm2 == 0.0 {
        return 0.0;
    }
    if dot == 0.0 {
        return 1.0;
    }
    1.0 - dot / (norm1 * norm2).sqrt()
}

fn vector_f64_distance_cos_simsimd(v1: &[f64], v2: &[f64]) -> f64 {
    simsimd_or_rust!(
        <f64 as simsimd::SpatialSimilarity>::cosine(v1, v2).unwrap_or(f64::NAN),
        vector_f64_distance_cos_rust(v1, v2)
    )
}

#[allow(dead_code)]
fn vector_f64_distance_cos_rust(v1: &[f64], v2: &[f64]) -> f64 {
    let (mut dot, mut norm1, mut norm2) = (0.0, 0.0, 0.0);
    for (a, b) in v1.iter().zip(v2.iter()) {
        dot += a * b;
        norm1 += a * a;
        norm2 += b * b;
    }
    // simsimd calls two zero vectors identical, and a zero vector maximally
    // distant from any other vector. Match it so the fallback and the SIMD
    // path agree.
    if norm1 == 0.0 && norm2 == 0.0 {
        return 0.0;
    }
    if dot == 0.0 {
        return 1.0;
    }
    1.0 - dot / (norm1 * norm2).sqrt()
}

fn vector_f32_sparse_distance_cos(v1: VectorSparse<f32>, v2: VectorSparse<f32>) -> f64 {
    let mut v1_pos = 0;
    let mut v2_pos = 0;
    // Accumulate in f64 like the sparse dot product: f32 sums over many
    // elements lose about 1e-6 of precision.
    let (mut dot, mut norm1, mut norm2) = (0.0f64, 0.0f64, 0.0f64);
    while v1_pos < v1.idx.len() && v2_pos < v2.idx.len() {
        let e1 = v1.values[v1_pos] as f64;
        let e2 = v2.values[v2_pos] as f64;
        if v1.idx[v1_pos] == v2.idx[v2_pos] {
            dot += e1 * e2;
            norm1 += e1 * e1;
            norm2 += e2 * e2;
            v1_pos += 1;
            v2_pos += 1;
        } else if v1.idx[v1_pos] < v2.idx[v2_pos] {
            norm1 += e1 * e1;
            v1_pos += 1;
        } else {
            norm2 += e2 * e2;
            v2_pos += 1;
        }
    }

    while v1_pos < v1.idx.len() {
        let e1 = v1.values[v1_pos] as f64;
        norm1 += e1 * e1;
        v1_pos += 1;
    }
    while v2_pos < v2.idx.len() {
        let e2 = v2.values[v2_pos] as f64;
        norm2 += e2 * e2;
        v2_pos += 1;
    }

    // Same zero-vector rule as the dense paths (and simsimd): two zero
    // vectors are identical, and a zero vector is maximally distant from any
    // other vector.
    if norm1 == 0.0 && norm2 == 0.0 {
        return 0.0;
    }
    if dot == 0.0 {
        return 1.0;
    }

    1.0 - dot / (norm1 * norm2).sqrt()
}

#[cfg(test)]
mod tests {
    use crate::vector::{
        operations::convert::vector_convert, vector_types::tests::ArbitraryVector,
    };

    use super::*;
    use quickcheck_macros::quickcheck;

    #[test]
    fn test_vector_distance_cos_f32() {
        assert_eq!(vector_f32_distance_cos_simsimd(&[], &[]), 0.0);
        assert_eq!(
            vector_f32_distance_cos_simsimd(&[1.0, 2.0], &[0.0, 0.0]),
            1.0
        );
        assert!(vector_f32_distance_cos_simsimd(&[1.0, 2.0], &[1.0, 2.0]).abs() < 1e-6);
        assert!((vector_f32_distance_cos_simsimd(&[1.0, 2.0], &[-1.0, -2.0]) - 2.0).abs() < 1e-6);
        assert!((vector_f32_distance_cos_simsimd(&[1.0, 2.0], &[-2.0, 1.0]) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_vector_distance_cos_f64() {
        assert_eq!(vector_f64_distance_cos_simsimd(&[], &[]), 0.0);
        assert_eq!(
            vector_f64_distance_cos_simsimd(&[1.0, 2.0], &[0.0, 0.0]),
            1.0
        );
        assert!(vector_f64_distance_cos_simsimd(&[1.0, 2.0], &[1.0, 2.0]).abs() < 1e-6);
        assert!((vector_f64_distance_cos_simsimd(&[1.0, 2.0], &[-1.0, -2.0]) - 2.0).abs() < 1e-6);
        assert!((vector_f64_distance_cos_simsimd(&[1.0, 2.0], &[-2.0, 1.0]) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_vector_distance_cos_f32_rust_zero_vectors() {
        assert_eq!(vector_f32_distance_cos_rust(&[], &[]), 0.0);
        assert_eq!(vector_f32_distance_cos_rust(&[1.0, 2.0], &[0.0, 0.0]), 1.0);
    }

    #[test]
    fn test_vector_distance_cos_f64_rust_zero_vectors() {
        assert_eq!(vector_f64_distance_cos_rust(&[], &[]), 0.0);
        assert_eq!(vector_f64_distance_cos_rust(&[1.0, 2.0], &[0.0, 0.0]), 1.0);
    }

    #[test]
    fn test_vector_distance_cos_f32_sparse() {
        assert!(
            (vector_f32_sparse_distance_cos(
                VectorSparse {
                    idx: &[0, 1],
                    values: &[1.0, 2.0]
                },
                VectorSparse {
                    idx: &[1, 2],
                    values: &[1.0, 3.0]
                },
            ) - vector_f32_distance_cos_simsimd(&[1.0, 2.0, 0.0], &[0.0, 1.0, 3.0]))
            .abs()
                < 1e-7
        );
    }

    #[test]
    fn test_vector_distance_cos_f32_sparse_zero_vectors() {
        fn sparse<'a>(idx: &'a [u32], values: &'a [f32]) -> VectorSparse<'a, f32> {
            VectorSparse { idx, values }
        }
        assert_eq!(
            vector_f32_sparse_distance_cos(sparse(&[], &[]), sparse(&[], &[])),
            0.0
        );
        assert_eq!(
            vector_f32_sparse_distance_cos(sparse(&[], &[]), sparse(&[0], &[1.0])),
            1.0
        );
        assert_eq!(
            vector_f32_sparse_distance_cos(sparse(&[0], &[1.0]), sparse(&[], &[])),
            1.0
        );
    }

    /// Inputs for which prop_vector_distance_cos_dense_vs_sparse failed on
    /// x86_64 CI: the sparse path summed in f32 and was 1.2e-6 from simsimd.
    #[test]
    fn test_vector_distance_cos_f8_inputs_from_ci() {
        let v1 = f8_vector(&[
            124, 191, 191, 124, 124, 191, 124, 124, 221, 124, 191, 191, 191, 191, 191, 191, 17,
            124, 87, 124, 191, 191, 124, 191, 191, 0, 124, 191, 124, 124, 124, 124, 124, 191, 191,
            191, 191, 191, 124, 191, 124, 124, 157, 191, 124, 124, 191, 124, 191, 191, 191, 191,
            191, 191, 191, 124, 124, 191, 191, 191, 124, 191, 124, 191, 191, 124, 191, 124, 191,
            124, 124, 191, 191, 191, 124, 124, 191, 124, 124, 191, 124, 191, 191, 124, 191, 191,
            124, 124, 167, 191, 191, 255, 124, 124, 191, 74, 191, 191, 191, 191, 107, 177, 116, 60,
            186, 124, 54, 192,
        ]);
        let v2 = f8_vector(&[
            211, 211, 211, 211, 211, 93, 93, 211, 211, 93, 211, 93, 93, 211, 211, 211, 93, 211,
            211, 211, 211, 211, 93, 211, 93, 61, 211, 29, 93, 93, 93, 211, 93, 255, 93, 93, 211,
            211, 93, 211, 242, 211, 93, 211, 93, 211, 211, 93, 93, 211, 211, 93, 93, 93, 211, 93,
            0, 93, 93, 93, 211, 93, 211, 251, 93, 211, 211, 211, 211, 93, 211, 211, 93, 211, 211,
            211, 211, 211, 211, 211, 93, 93, 211, 93, 93, 211, 211, 93, 93, 211, 211, 211, 211, 93,
            211, 229, 211, 211, 211, 211, 83, 83, 11, 60, 0, 144, 229, 191,
        ]);
        let d = f32_cos_paths(v1, v2);
        assert_eq!(d.sparse, d.reference);
        assert_eq!(d.fallback, d.reference);
        assert!(
            (d.dense - d.sparse).abs() < 1e-6,
            "dense {:e} sparse {:e} delta {:e}",
            d.dense,
            d.sparse,
            (d.dense - d.sparse).abs()
        );
    }

    #[quickcheck]
    fn prop_vector_distance_cos_dense_vs_sparse(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let d = f32_cos_paths(
            v1.try_into().expect("generated vector must be valid"),
            v2.try_into().expect("generated vector must be valid"),
        );
        (d.dense.is_nan() && d.sparse.is_nan()) || (d.dense - d.sparse).abs() < 1e-6
    }

    /// The f32 Rust paths add the same f64 terms in the same order as the f64
    /// Rust path, so they give the same result. This does not depend on which
    /// simsimd kernel the CPU uses.
    #[quickcheck]
    fn prop_vector_distance_cos_f32_rust_paths_vs_f64(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let d = f32_cos_paths(
            v1.try_into().expect("generated vector must be valid"),
            v2.try_into().expect("generated vector must be valid"),
        );
        d.sparse == d.reference && d.fallback == d.reference
    }

    /// Cosine distances of the same values through each f32 path, and through
    /// the f64 Rust path as the reference.
    struct F32CosPaths {
        /// `vector_distance_cos` on Float32Dense: simsimd, or the fallback.
        dense: f64,
        fallback: f64,
        sparse: f64,
        reference: f64,
    }

    fn f32_cos_paths(v1: Vector<'static>, v2: Vector<'static>) -> F32CosPaths {
        let v1 = vector_convert(v1, VectorType::Float32Dense).unwrap();
        let v2 = vector_convert(v2, VectorType::Float32Dense).unwrap();
        let dense = vector_distance_cos(&v1, &v2).unwrap();
        let fallback = vector_f32_distance_cos_rust(v1.as_f32_slice(), v2.as_f32_slice());
        let f64_1: Vec<f64> = v1.as_f32_slice().iter().map(|&x| x as f64).collect();
        let f64_2: Vec<f64> = v2.as_f32_slice().iter().map(|&x| x as f64).collect();
        let reference = vector_f64_distance_cos_rust(&f64_1, &f64_2);
        let sparse1 = vector_convert(v1, VectorType::Float32Sparse).unwrap();
        let sparse2 = vector_convert(v2, VectorType::Float32Sparse).unwrap();
        let sparse =
            vector_f32_sparse_distance_cos(sparse1.as_f32_sparse(), sparse2.as_f32_sparse());
        F32CosPaths {
            dense,
            fallback,
            sparse,
            reference,
        }
    }

    /// Builds a Float8 vector from the 100 quantized bytes, alpha and shift
    /// that `ArbitraryVector<100>` prints.
    fn f8_vector(data: &[u8; 108]) -> Vector<'static> {
        let mut quantized = crate::alloc::vec![];
        quantized.extend_from_slice(&data[..100]);
        let alpha = f32::from_le_bytes(data[100..104].try_into().unwrap());
        let shift = f32::from_le_bytes(data[104..108].try_into().unwrap());
        Vector::from_f8(100, quantized, alpha, shift).unwrap()
    }

    /// simsimd sums f32 in f32 lanes and, without AVX-512, normalizes from an
    /// approximate reciprocal square root, so it differs from the f64 fallback.
    #[quickcheck]
    fn prop_vector_distance_cos_rust_vs_simsimd_f32(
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
        let d1 = vector_f32_distance_cos_rust(v1.as_f32_slice(), v2.as_f32_slice());
        let d2 = vector_f32_distance_cos_simsimd(v1.as_f32_slice(), v2.as_f32_slice());
        println!("d1 vs d2: {d1} vs {d2}");
        (d1.is_nan() && d2.is_nan()) || (d1 - d2).abs() < 1e-4
    }

    #[quickcheck]
    fn prop_vector_distance_cos_rust_vs_simsimd_f64(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        let v1 = vector_convert(
            v1.try_into().expect("generated vector must be valid"),
            VectorType::Float64Dense,
        )
        .unwrap();
        let v2 = vector_convert(
            v2.try_into().expect("generated vector must be valid"),
            VectorType::Float64Dense,
        )
        .unwrap();
        let d1 = vector_f64_distance_cos_rust(v1.as_f64_slice(), v2.as_f64_slice());
        let d2 = vector_f64_distance_cos_simsimd(v1.as_f64_slice(), v2.as_f64_slice());
        println!("d1 vs d2: {d1} vs {d2}");
        (d1.is_nan() && d2.is_nan()) || (d1 - d2).abs() < 1e-6
    }

    /// Float8 optimized cosine distance matches dequantized Float32 cosine distance.
    #[quickcheck]
    fn prop_vector_distance_cos_f8_vs_dequantized(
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
        let v1_f8 = vector_convert(v1, VectorType::Float8).unwrap();
        let v2_f8 = vector_convert(v2, VectorType::Float8).unwrap();
        let d_f8 = vector_distance_cos(&v1_f8, &v2_f8).unwrap();
        let v1_deq = vector_convert(v1_f8, VectorType::Float32Dense).unwrap();
        let v2_deq = vector_convert(v2_f8, VectorType::Float32Dense).unwrap();
        let d_deq = vector_distance_cos(&v1_deq, &v2_deq).unwrap();
        (d_f8.is_nan() && d_deq.is_nan()) || (d_f8 - d_deq).abs() < 1e-4
    }

    /// Float1Bit cosine distance (hamming) matches dot-product relationship:
    /// hamming = (dims + dot_distance) / 2
    #[quickcheck]
    fn prop_vector_distance_cos_1bit_dot_relationship(
        v1: ArbitraryVector<100>,
        v2: ArbitraryVector<100>,
    ) -> bool {
        use crate::vector::operations::distance_dot::vector_distance_dot;
        let v1 = vector_convert(
            v1.try_into().expect("generated vector must be valid"),
            VectorType::Float1Bit,
        )
        .unwrap();
        let v2 = vector_convert(
            v2.try_into().expect("generated vector must be valid"),
            VectorType::Float1Bit,
        )
        .unwrap();
        let cos = vector_distance_cos(&v1, &v2).unwrap();
        let dot = vector_distance_dot(&v1, &v2).unwrap();
        // hamming = cos, dot = -(dims - 2*hamming), so cos = (dims + dot) / 2
        (cos - (100.0 + dot) / 2.0).abs() < 1e-10
    }
}
