//! Literal value generation.

use crate::ast::Literal;
use crate::context::Context;
use crate::edge_values;
use crate::policy::{LiteralConfig, Policy, StringCharset};
use crate::schema::DataType;

/// Generate a literal value for the given data type.
pub fn generate_literal(ctx: &mut Context, data_type: DataType, policy: &Policy) -> Literal {
    generate_literal_with_config(ctx, data_type, &policy.literal_config)
}

/// Generate a literal value for the given data type using the provided config.
pub fn generate_literal_with_config(
    ctx: &mut Context,
    data_type: DataType,
    config: &LiteralConfig,
) -> Literal {
    // Check for NULL generation
    if ctx.gen_bool_with_prob(config.null_probability) {
        return Literal::Null;
    }

    let data_type = match data_type {
        DataType::Numeric if ctx.gen_bool_with_prob(0.5) => {
            return generate_numeric_text(ctx, config);
        }
        DataType::Numeric | DataType::Any => choose_stored_type(ctx, data_type),
        _ => data_type,
    };

    if let Some(edge) = generate_edge_literal(ctx, &data_type, config) {
        return edge;
    }

    match data_type {
        DataType::Integer => generate_integer(ctx, config),
        DataType::Real => generate_real(ctx, config),
        DataType::Text => generate_text(ctx, config),
        DataType::Blob => generate_blob(ctx, config),
        DataType::Null => Literal::Null,
        DataType::Boolean => Literal::Boolean(ctx.gen_bool()),
        DataType::Numeric | DataType::Any => unreachable!("replaced by a stored type above"),
        DataType::IntegerArray | DataType::RealArray | DataType::TextArray => {
            generate_array_literal(ctx, data_type, config)
        }
    }
}

/// Pick the type of a value to store in a column of type `data_type`, which
/// is `Numeric` or `Any`. A NUMERIC column gets integers, and reals that it
/// may store as integers; an untyped column gets values of every type.
fn choose_stored_type(ctx: &mut Context, data_type: DataType) -> DataType {
    let types: &[DataType] = match data_type {
        DataType::Numeric => &[DataType::Integer, DataType::Real],
        _ => &[
            DataType::Integer,
            DataType::Real,
            DataType::Text,
            DataType::Blob,
        ],
    };
    types[ctx.gen_range(types.len())]
}

/// Generate a text value for a NUMERIC column. A NUMERIC column converts
/// text that looks like a number to an INTEGER or a REAL, and keeps other
/// text as it is, so the values mix both kinds: integers and reals with
/// spaces around them, exponents, a real with no fraction, an integer too
/// large for 64 bits, hexadecimal (which stays text), and plain words.
fn generate_numeric_text(ctx: &mut Context, config: &LiteralConfig) -> Literal {
    let text = match ctx.gen_range(8) {
        0 => ctx
            .gen_i64_range(config.int_min, config.int_max)
            .to_string(),
        1 => format!(" {} ", ctx.gen_i64_range(-1000, 1000)),
        2 => format!("{}.0", ctx.gen_i64_range(-1000, 1000)),
        3 => format!("{}", ctx.gen_f64_range(config.real_min, config.real_max)),
        4 => format!("{}e{}", ctx.gen_i64_range(-9, 9), ctx.gen_i64_range(-3, 20)),
        5 => {
            const SPECIAL: [&str; 6] = [
                "9223372036854775807",
                "9223372036854775808",
                "-9223372036854775809",
                "0x10",
                "-0",
                "1.",
            ];
            SPECIAL[ctx.gen_range(SPECIAL.len())].to_string()
        }
        _ => {
            let len = ctx.gen_range_inclusive(1, 8);
            generate_string_alphanumeric(ctx, len)
        }
    };
    Literal::Text(text)
}

/// Pick a boundary value from `crate::edge_values` for `data_type` with
/// probability `config.edge_probability`. Random blobs stay valid UTF-8 for the
/// reason given on `generate_blob`, so the edge blobs are the only invalid
/// UTF-8 that the generator writes.
fn generate_edge_literal(
    ctx: &mut Context,
    data_type: &DataType,
    config: &LiteralConfig,
) -> Option<Literal> {
    if !ctx.gen_bool_with_prob(config.edge_probability) {
        return None;
    }
    let candidates: Vec<Literal> = match data_type {
        DataType::Integer => edge_values::INTEGERS
            .iter()
            .map(|&value| Literal::Integer(value))
            .collect(),
        DataType::Real => edge_values::REALS
            .iter()
            .map(|&value| Literal::Real(value))
            .collect(),
        DataType::Text => edge_values::TEXTS
            .iter()
            .map(|value| Literal::Text(value.to_string()))
            .collect(),
        DataType::Blob => edge_values::BLOBS
            .iter()
            .map(|value| Literal::Blob(value.to_vec()))
            .collect(),
        _ => return None,
    };
    let idx = ctx.gen_range(candidates.len());
    Some(candidates[idx].clone())
}

/// Generate an integer literal.
pub fn generate_integer(ctx: &mut Context, config: &LiteralConfig) -> Literal {
    let value = ctx.gen_i64_range(config.int_min, config.int_max);
    Literal::Integer(value)
}

/// Generate a real literal.
pub fn generate_real(ctx: &mut Context, config: &LiteralConfig) -> Literal {
    let value = ctx.gen_f64_range(config.real_min, config.real_max);
    Literal::Real(value)
}

/// Generate a text literal.
pub fn generate_text(ctx: &mut Context, config: &LiteralConfig) -> Literal {
    let len = ctx.gen_range_inclusive(config.string_min_len, config.string_max_len);
    let text = generate_string_with_charset(ctx, len, config.string_charset);
    Literal::Text(text)
}

/// Generate a string using the specified charset.
fn generate_string_with_charset(ctx: &mut Context, len: usize, charset: StringCharset) -> String {
    let chars: &[u8] = match charset {
        StringCharset::Alphanumeric => {
            b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
        }
        StringCharset::Alpha => b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ",
        StringCharset::Numeric => b"0123456789",
        StringCharset::AsciiPrintable => {
            b" !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~"
        }
        StringCharset::Unicode => {
            // For simplicity, use alphanumeric for now
            // TODO: Add actual unicode support
            b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
        }
    };

    (0..len)
        .map(|_| {
            let idx = ctx.gen_range(chars.len());
            chars[idx] as char
        })
        .collect()
}

/// Generate a blob literal.
///
/// Blob bytes are printable ASCII, so every blob is valid UTF-8. SQLite text
/// is a plain byte string, but Turso's text type is a Rust string and cannot
/// hold invalid UTF-8: casting a blob with a byte like 0x96 to TEXT keeps the
/// byte in SQLite and becomes U+FFFD in Turso. This is a documented Turso
/// limitation (see "Limitations" in COMPAT.md), and it reaches TEXT through
/// many doors — CAST, UPPER, TRIM, REPLACE, || — so keeping generated blobs
/// valid UTF-8 is the one place to make both engines see the same characters.
pub fn generate_blob(ctx: &mut Context, config: &LiteralConfig) -> Literal {
    let len = ctx.gen_range_inclusive(config.blob_min_size, config.blob_max_size);
    let bytes = (0..len)
        .map(|_| ctx.gen_range_inclusive(0x20, 0x7E) as u8)
        .collect();
    Literal::Blob(bytes)
}

/// Generate an array literal as a PG-style text string (e.g. '{1, 2, 3}').
pub fn generate_array_literal(
    ctx: &mut Context,
    data_type: DataType,
    config: &LiteralConfig,
) -> Literal {
    let size = ctx.gen_range_inclusive(config.array_min_size, config.array_max_size);
    let element_type = data_type.array_element_type().unwrap_or(DataType::Integer);

    let mut parts = Vec::with_capacity(size);
    for _ in 0..size {
        match element_type {
            DataType::Integer => {
                let v = ctx.gen_i64_range(config.int_min, config.int_max);
                parts.push(v.to_string());
            }
            DataType::Real => {
                let v = ctx.gen_f64_range(config.real_min, config.real_max);
                parts.push(format!("{v}"));
            }
            DataType::Text => {
                let len = ctx.gen_range_inclusive(config.string_min_len, config.string_max_len);
                let s = generate_string_alphanumeric(ctx, len);
                // Quote text elements in PG array format
                parts.push(format!("\"{s}\""));
            }
            _ => {
                let v = ctx.gen_i64_range(config.int_min, config.int_max);
                parts.push(v.to_string());
            }
        }
    }

    Literal::Text(format!("{{{}}}", parts.join(",")))
}

/// Generate a simple alphanumeric string.
fn generate_string_alphanumeric(ctx: &mut Context, len: usize) -> String {
    let chars: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    (0..len)
        .map(|_| {
            let idx = ctx.gen_range(chars.len());
            chars[idx] as char
        })
        .collect()
}

/// Generate a literal suitable for comparison with a column.
pub fn generate_comparable_literal(
    ctx: &mut Context,
    data_type: DataType,
    config: &LiteralConfig,
) -> Literal {
    match data_type {
        DataType::Integer => generate_integer(ctx, config),
        DataType::Real => generate_real(ctx, config),
        DataType::Text => generate_text(ctx, config),
        DataType::Blob => generate_blob(ctx, config),
        DataType::Null => Literal::Null,
        DataType::Boolean => Literal::Boolean(ctx.gen_bool()),
        DataType::Numeric | DataType::Any => {
            let data_type = choose_stored_type(ctx, data_type);
            generate_comparable_literal(ctx, data_type, config)
        }
        DataType::IntegerArray | DataType::RealArray | DataType::TextArray => {
            generate_array_literal(ctx, data_type, config)
        }
    }
}

/// The limit that a PostgreSQL type name puts on the values of a column.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PgValueLimit {
    /// No limit beyond the type family: bigint, text, numeric, double
    /// precision, boolean, or an unknown type name.
    Unlimited,
    /// smallint or integer.
    IntegerRange { min: i64, max: i64 },
    /// varchar(n): at most `n` characters.
    MaxChars(usize),
    /// numeric(p,s): an absolute value below `10^(p-s)`.
    MaxAbs(f64),
}

impl PgValueLimit {
    /// The limit of the type named `type_name`, as CREATE TABLE writes it.
    pub fn of(type_name: Option<&str>) -> Self {
        let Some(type_name) = type_name else {
            return Self::Unlimited;
        };
        let arguments = |prefix: &str| -> Option<Vec<u32>> {
            type_name
                .strip_prefix(prefix)?
                .strip_suffix(')')?
                .split(',')
                .map(|part| part.trim().parse().ok())
                .collect()
        };
        if type_name == "smallint" {
            Self::IntegerRange {
                min: i16::MIN.into(),
                max: i16::MAX.into(),
            }
        } else if type_name == "integer" {
            Self::IntegerRange {
                min: i32::MIN.into(),
                max: i32::MAX.into(),
            }
        } else if let Some([length]) = arguments("varchar(").as_deref() {
            Self::MaxChars(*length as usize)
        } else if let Some([precision, scale]) = arguments("numeric(").as_deref() {
            Self::MaxAbs(10f64.powi(*precision as i32 - *scale as i32))
        } else {
            Self::Unlimited
        }
    }
}

/// Generate a PostgreSQL literal of type family `data_type` that fits
/// `limit`, edge values included. A value that does not fit fails the
/// statement, so the limit keeps such failures out. Types that PostgreSQL
/// statements never use (blobs, arrays, untyped columns) get NULL.
pub fn generate_pg_literal(
    ctx: &mut Context,
    data_type: DataType,
    limit: PgValueLimit,
    config: &LiteralConfig,
) -> Literal {
    if ctx.gen_bool_with_prob(config.null_probability) {
        return Literal::Null;
    }
    let edge = ctx.gen_bool_with_prob(config.edge_probability);
    match data_type {
        DataType::Integer => {
            let (min, max) = match limit {
                PgValueLimit::IntegerRange { min, max } => (
                    config.int_min.clamp(min, max),
                    config.int_max.clamp(min, max),
                ),
                _ => (config.int_min, config.int_max),
            };
            let fits = |value: &&i64| match limit {
                PgValueLimit::IntegerRange { min, max } => (min..=max).contains(*value),
                _ => true,
            };
            let edges: Vec<i64> = edge_values::INTEGERS.iter().filter(fits).copied().collect();
            match ctx.choose(&edges) {
                Some(&value) if edge => Literal::Integer(value),
                _ => Literal::Integer(ctx.gen_i64_range(min, max)),
            }
        }
        DataType::Real => match ctx.choose(edge_values::REALS) {
            Some(&value) if edge => Literal::Real(value),
            _ => generate_real(ctx, config),
        },
        DataType::Numeric => {
            let max_abs = match limit {
                PgValueLimit::MaxAbs(max_abs) => max_abs,
                _ => f64::INFINITY,
            };
            let edges: Vec<f64> = edge_values::REALS
                .iter()
                .filter(|value| value.abs() < max_abs)
                .copied()
                .collect();
            match ctx.choose(&edges) {
                Some(&value) if edge => Literal::Real(value),
                _ => {
                    // Stay a little below the limit: numeric(p,s) rounds to s
                    // digits, and rounding up must not reach the limit.
                    let bound = max_abs * 0.9;
                    let value =
                        ctx.gen_f64_range(config.real_min.max(-bound), config.real_max.min(bound));
                    Literal::Real(value)
                }
            }
        }
        DataType::Text => {
            let max_chars = match limit {
                PgValueLimit::MaxChars(max_chars) => max_chars,
                _ => usize::MAX,
            };
            let edges: Vec<&str> = edge_values::TEXTS
                .iter()
                .filter(|text| text.chars().count() <= max_chars)
                .copied()
                .collect();
            match ctx.choose(&edges) {
                Some(text) if edge => Literal::Text(text.to_string()),
                _ => {
                    let max_len = config.string_max_len.min(max_chars);
                    let len = ctx.gen_range_inclusive(config.string_min_len.min(max_len), max_len);
                    Literal::Text(generate_string_with_charset(
                        ctx,
                        len,
                        config.string_charset,
                    ))
                }
            }
        }
        DataType::Boolean => Literal::Boolean(ctx.gen_bool()),
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => Literal::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> LiteralConfig {
        LiteralConfig::default()
    }

    #[test]
    fn test_generate_integer() {
        let mut ctx = Context::new_with_seed(42);
        let config = default_config();
        let lit = generate_integer(&mut ctx, &config);
        assert!(matches!(lit, Literal::Integer(_)));
    }

    #[test]
    fn test_generate_integer_range() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            int_min: 0,
            int_max: 10,
            ..Default::default()
        };

        for _ in 0..100 {
            if let Literal::Integer(v) = generate_integer(&mut ctx, &config) {
                assert!((0..=10).contains(&v), "value {v} out of range");
            }
        }
    }

    #[test]
    fn test_generate_real() {
        let mut ctx = Context::new_with_seed(42);
        let config = default_config();
        let lit = generate_real(&mut ctx, &config);
        assert!(matches!(lit, Literal::Real(_)));
    }

    #[test]
    fn test_generate_real_range() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            real_min: 0.0,
            real_max: 1.0,
            ..Default::default()
        };

        for _ in 0..100 {
            if let Literal::Real(v) = generate_real(&mut ctx, &config) {
                assert!((0.0..=1.0).contains(&v), "value {v} out of range");
            }
        }
    }

    #[test]
    fn test_generate_text() {
        let mut ctx = Context::new_with_seed(42);
        let config = default_config();
        let lit = generate_text(&mut ctx, &config);
        if let Literal::Text(s) = lit {
            assert!(!s.is_empty());
        } else {
            panic!("Expected Text literal");
        }
    }

    #[test]
    fn test_generate_text_length() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            string_min_len: 5,
            string_max_len: 10,
            ..Default::default()
        };

        for _ in 0..100 {
            if let Literal::Text(s) = generate_text(&mut ctx, &config) {
                assert!(
                    s.len() >= 5 && s.len() <= 10,
                    "length {} out of range",
                    s.len()
                );
            }
        }
    }

    #[test]
    fn test_generate_blob() {
        let mut ctx = Context::new_with_seed(42);
        let config = default_config();
        let lit = generate_blob(&mut ctx, &config);
        if let Literal::Blob(b) = lit {
            assert!(!b.is_empty());
        } else {
            panic!("Expected Blob literal");
        }
    }

    #[test]
    fn blobs_are_valid_utf8() {
        // Casting a blob with invalid UTF-8 to TEXT keeps the bytes in SQLite
        // but becomes replacement characters in Turso, so generated blobs must
        // stay valid UTF-8 for the two engines to agree.
        let mut ctx = Context::new_with_seed(7);
        let config = default_config();
        for _ in 0..200 {
            if let Literal::Blob(b) = generate_blob(&mut ctx, &config) {
                assert!(
                    std::str::from_utf8(&b).is_ok(),
                    "generated blob is not valid UTF-8: {b:x?}"
                );
            }
        }
    }

    #[test]
    fn test_generate_blob_size() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            blob_min_size: 8,
            blob_max_size: 16,
            ..Default::default()
        };

        for _ in 0..100 {
            if let Literal::Blob(b) = generate_blob(&mut ctx, &config) {
                assert!(
                    b.len() >= 8 && b.len() <= 16,
                    "length {} out of range",
                    b.len()
                );
            }
        }
    }

    #[test]
    fn test_null_probability() {
        let mut ctx = Context::new_with_seed(42);
        let policy = Policy::default().with_null_probability(1.0);

        for _ in 0..10 {
            let lit = generate_literal(&mut ctx, DataType::Integer, &policy);
            assert!(matches!(lit, Literal::Null));
        }
    }

    #[test]
    fn test_string_charset_alpha() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            string_charset: StringCharset::Alpha,
            string_min_len: 10,
            string_max_len: 10,
            ..Default::default()
        };

        if let Literal::Text(s) = generate_text(&mut ctx, &config) {
            assert!(s.chars().all(|c| c.is_ascii_alphabetic()));
        }
    }

    #[test]
    fn test_string_charset_numeric() {
        let mut ctx = Context::new_with_seed(42);
        let config = LiteralConfig {
            string_charset: StringCharset::Numeric,
            string_min_len: 10,
            string_max_len: 10,
            ..Default::default()
        };

        if let Literal::Text(s) = generate_text(&mut ctx, &config) {
            assert!(s.chars().all(|c| c.is_ascii_digit()));
        }
    }
}
