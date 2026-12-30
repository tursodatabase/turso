use super::convert::{bits_of_1bit, dense_to_1bit};
use crate::{
    alloc::{TursoAllocExt, TursoTryWithCapacityExt, TursoVecExt},
    vector::vector_types::{Vector, VectorType},
    LimboError, Result, ValueBlob,
};

pub(in crate::vector) fn vector_to_text(vector: &Vector) -> String {
    match vector.vector_type {
        VectorType::Float32Dense => format_text(vector.as_f32_slice().iter()),
        VectorType::Float64Dense => format_text(vector.as_f64_slice().iter()),
        VectorType::Float32Sparse => {
            let mut dense = vec![0.0f32; vector.dims];
            let sparse = vector.as_f32_sparse();
            tracing::info!("{:?}", sparse);
            for (&idx, &value) in sparse.idx.iter().zip(sparse.values.iter()) {
                dense[idx as usize] = value;
            }
            format_text(dense.iter())
        }
        VectorType::Float1Bit => {
            // Each bit → +1 or -1
            format_text(bits_of_1bit(vector).map(|bit| if bit { 1i8 } else { -1 }))
        }
        VectorType::Float8 => {
            // Dequantize: f_i = alpha * q_i + shift
            let (quantized, alpha, shift) = vector.as_f8_data();
            let values: Vec<f32> = quantized
                .iter()
                .map(|&q| alpha * (q as f32) + shift)
                .collect();
            format_text(values.iter())
        }
    }
}

fn format_text<T: std::string::ToString>(values: impl Iterator<Item = T>) -> String {
    let mut text = String::new();
    text.push('[');
    let mut first = true;
    for value in values {
        if !first {
            text.push(',');
        }
        first = false;
        text.push_str(&value.to_string());
    }
    text.push(']');
    text
}

/// Parse a vector in text representation into a Vector.
///
/// The format of a vector in text representation looks as follows:
///
/// ```console
/// [1.0, 2.0, 3.0]
/// ```
#[turso_macros::allocation_site(crate::alloc::VectorAllocationSite::Parse)]
pub fn vector_from_text(vector_type: VectorType, text: &str) -> Result<Vector> {
    let text = text.trim();
    let mut chars = text.chars();
    if chars.next() != Some('[') || chars.last() != Some(']') {
        return Err(LimboError::ConversionError(
            "Invalid vector value".to_string(),
        ));
    }
    let text = &text[1..text.len() - 1];
    if text.trim().is_empty() {
        return match vector_type {
            VectorType::Float1Bit => {
                return Err(LimboError::ConversionError(
                    "empty vector not supported for this type".to_string(),
                ));
            }
            VectorType::Float8 => Ok(Vector::from_f8(0, crate::alloc::vec![], 0.0, 0.0)?),
            _ => Ok(Vector {
                vector_type,
                dims: 0,
                owned: Some(crate::alloc::vec![]),
                refer: None,
            }),
        };
    }
    let tokens = text.split(',').map(|x| x.trim());
    match vector_type {
        VectorType::Float32Dense => vector32_from_text(tokens),
        VectorType::Float64Dense => vector64_from_text(tokens),
        VectorType::Float32Sparse => vector32_sparse_from_text(tokens),
        VectorType::Float1Bit => vector_1bit_from_text(tokens),
        VectorType::Float8 => vector_f8_from_text(tokens),
    }
}

fn vector32_from_text<'a>(tokens: impl Iterator<Item = &'a str>) -> Result<Vector<'static>> {
    let mut data: ValueBlob = TursoAllocExt::new();
    for token in tokens {
        let value = parse_f32(token)?;
        data.try_reserve(4)?;
        data.extend_from_slice(&value.to_le_bytes());
    }
    Ok(Vector {
        vector_type: VectorType::Float32Dense,
        dims: data.len() / 4,
        owned: Some(data),
        refer: None,
    })
}

fn vector64_from_text<'a>(tokens: impl Iterator<Item = &'a str>) -> Result<Vector<'static>> {
    let mut data: ValueBlob = TursoAllocExt::new();
    for token in tokens {
        let value = token
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .ok_or_else(|| LimboError::ConversionError("Invalid vector value".to_string()))?;
        data.try_reserve(8)?;
        data.extend_from_slice(&value.to_le_bytes());
    }
    Ok(Vector {
        vector_type: VectorType::Float64Dense,
        dims: data.len() / 8,
        owned: Some(data),
        refer: None,
    })
}

fn vector32_sparse_from_text<'a>(tokens: impl Iterator<Item = &'a str>) -> Result<Vector<'static>> {
    let mut idx: ValueBlob = TursoAllocExt::new();
    let mut values: ValueBlob = TursoAllocExt::new();
    let mut dims = 0u32;
    for token in tokens {
        let value = parse_f32(token)?;

        dims += 1;
        if value == 0.0 {
            continue;
        }
        idx.try_reserve(4)?;
        idx.extend_from_slice(&(dims - 1).to_le_bytes());
        values.try_reserve(4)?;
        values.extend_from_slice(&value.to_le_bytes());
    }

    values.try_reserve(idx.len())?;
    values.extend_from_slice(&idx);
    Ok(Vector {
        vector_type: VectorType::Float32Sparse,
        dims: dims as usize,
        owned: Some(values),
        refer: None,
    })
}

fn vector_1bit_from_text<'a>(tokens: impl Iterator<Item = &'a str>) -> Result<Vector<'static>> {
    let mut floats: crate::alloc::Vec<f32> = TursoAllocExt::new();
    for token in tokens {
        let value = parse_f32(token)?;
        floats.try_push(value)?;
    }
    dense_to_1bit(floats.len(), floats.iter().map(|&f| f > 0.0))
}

fn vector_f8_from_text<'a>(tokens: impl Iterator<Item = &'a str>) -> Result<Vector<'static>> {
    let mut floats: crate::alloc::Vec<f32> = TursoAllocExt::new();
    for token in tokens {
        let value = parse_f32(token)?;
        floats.try_push(value)?;
    }
    let dims = floats.len();
    let min_val = floats.iter().cloned().fold(f32::INFINITY, f32::min);
    let max_val = floats.iter().cloned().fold(f32::NEG_INFINITY, f32::max);
    let alpha = (max_val - min_val) / 255.0;
    let shift = min_val;
    let mut quantized = <ValueBlob as TursoTryWithCapacityExt>::try_with_capacity_ext(dims)?;
    for &f in &floats {
        let q = if alpha == 0.0 {
            0u8
        } else {
            let v = (f - shift) / alpha + 0.5;
            (v as i32).clamp(0, 255) as u8
        };
        quantized.push(q);
    }
    Ok(Vector::from_f8(dims, quantized, alpha, shift)?)
}

/// Parses one component of a vector in text representation. Only finite
/// numbers are valid.
fn parse_f32(token: &str) -> Result<f32> {
    token
        .parse::<f32>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| LimboError::ConversionError("Invalid vector value".to_string()))
}
