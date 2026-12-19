use crate::{vector::vector_types::Vector, LimboError, Result};

pub mod concat;
pub(super) mod convert;
pub(super) mod distance_cos;
pub(super) mod distance_dot;
pub(super) mod distance_l2;
pub(crate) mod jaccard;
pub mod serialize;
pub mod slice;
pub mod text;

/// Evaluates `$simsimd` when the build has SimSIMD, and `$rust` when it does
/// not. SimSIMD does not support WASM, and Windows AArch64 has linker issues
/// with simsimd.lib.
macro_rules! simsimd_or_rust {
    ($simsimd:expr, $rust:expr) => {{
        #[cfg(all(
            feature = "simd",
            not(any(
                target_family = "wasm",
                all(target_os = "windows", target_arch = "aarch64")
            ))
        ))]
        let distance = $simsimd;
        #[cfg(not(all(
            feature = "simd",
            not(any(
                target_family = "wasm",
                all(target_os = "windows", target_arch = "aarch64")
            ))
        )))]
        let distance = $rust;
        distance
    }};
}
use simsimd_or_rust;

/// Returns an error unless the two operands of a distance function have the
/// same number of dimensions and the same vector type.
fn check_distance_operands(v1: &Vector, v2: &Vector) -> Result<()> {
    if v1.dims != v2.dims {
        return Err(LimboError::ConversionError(
            "Vectors must have the same dimensions".to_string(),
        ));
    }
    if v1.vector_type != v2.vector_type {
        return Err(LimboError::ConversionError(
            "Vectors must be of the same type".to_string(),
        ));
    }
    Ok(())
}

/// Number of bits that differ between two 1-bit vectors.
fn hamming_distance(v1: &Vector, v2: &Vector) -> u32 {
    let mut hamming = 0u32;
    for (&a, &b) in v1.as_1bit_data().iter().zip(v2.as_1bit_data().iter()) {
        hamming += (a ^ b).count_ones();
    }
    hamming
}
