//! Ports of `src/backend/utils/adt/dbsize.c`.
//!
//! `pg_database_size_oid` and `pg_database_size_name` read the storage of
//! the connection, so they are in `crate::backend_functions`.
//!
//! Not done: the functions that read the size of a tablespace or a
//! relation, or the file of a relation (`pg_tablespace_size_*`,
//! `pg_relation_size`, `pg_total_relation_size`, `pg_table_size`,
//! `pg_indexes_size`, `pg_relation_filenode`, `pg_filenode_relation`,
//! `pg_relation_filepath`): they need the storage engine.

use turso_core::{Result, Value};

use crate::functions::arrayfuncs::strtol;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, Report, ERRCODE_INVALID_PARAMETER_VALUE};
use crate::functions::numeric::{
    cmp_numerics, get_numeric, int64_to_numeric, numeric_abs_internal, numeric_add_opt_error,
    numeric_div_trunc_opt_error, numeric_in_internal, numeric_int8_opt_error,
    numeric_mul_opt_error, numeric_out_internal, numeric_sub_opt_error,
};
use crate::functions::numutils::isspace;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![pg_size_pretty, pg_size_pretty_numeric, pg_size_bytes];

/// `struct size_pretty_unit`: a unit of `pg_size_pretty`.
struct SizePrettyUnit {
    name: &'static str,
    /// The upper limit of a size in this unit, before the half rounding.
    limit: u32,
    /// Whether the size in this unit is rounded half away from zero.
    round: bool,
    /// `1 << unitbits` bytes make one of this unit.
    unitbits: u8,
}

/// `size_pretty_units`.
const SIZE_PRETTY_UNITS: [SizePrettyUnit; 6] = [
    SizePrettyUnit {
        name: "bytes",
        limit: 10 * 1024,
        round: false,
        unitbits: 0,
    },
    SizePrettyUnit {
        name: "kB",
        limit: 20 * 1024 - 1,
        round: true,
        unitbits: 10,
    },
    SizePrettyUnit {
        name: "MB",
        limit: 20 * 1024 - 1,
        round: true,
        unitbits: 20,
    },
    SizePrettyUnit {
        name: "GB",
        limit: 20 * 1024 - 1,
        round: true,
        unitbits: 30,
    },
    SizePrettyUnit {
        name: "TB",
        limit: 20 * 1024 - 1,
        round: true,
        unitbits: 40,
    },
    SizePrettyUnit {
        name: "PB",
        limit: 20 * 1024 - 1,
        round: true,
        unitbits: 50,
    },
];

/// `size_bytes_aliases`: other names of a unit for `pg_size_bytes`, with
/// the index of the unit.
const SIZE_BYTES_ALIASES: [(&str, usize); 1] = [("B", 0)];

/// The number of bits of the divisor from the unit `i` to the next unit.
/// It is one less when the next unit rounds, and one more when this one
/// rounds, so that the rounding happens once.
fn shift_to_next_unit(i: usize) -> u32 {
    let unit = &SIZE_PRETTY_UNITS[i];
    let next = &SIZE_PRETTY_UNITS[i + 1];
    u32::from(next.unitbits) - u32::from(unit.unitbits) - u32::from(next.round)
        + u32::from(unit.round)
}

/// `pg_size_pretty(bigint)`: a size in bytes in the largest unit that
/// keeps it under the unit's limit.
fn pg_size_pretty(call: &Call<'_>) -> Result<Value> {
    let mut size = call.int64(0);
    for (i, unit) in SIZE_PRETTY_UNITS.iter().enumerate() {
        let abs_size = size.unsigned_abs();
        if i + 1 == SIZE_PRETTY_UNITS.len() || abs_size < u64::from(unit.limit) {
            if unit.round {
                // half_rounded
                size = (size + if size < 0 { -1 } else { 1 }) / 2;
            }
            return Ok(datum::text(format!("{size} {}", unit.name)));
        }
        // A division, not a shift, rounds a negative size as a positive one.
        size /= 1i64 << shift_to_next_unit(i);
    }
    unreachable!("the last unit takes every size")
}

/// `pg_size_pretty(numeric)`.
fn pg_size_pretty_numeric(call: &Call<'_>) -> Result<Value> {
    let mut size = call.datum(0).clone();
    for (i, unit) in SIZE_PRETTY_UNITS.iter().enumerate() {
        let abs_size = numeric_abs_internal(get_numeric(&size));
        let limit = int64_to_numeric(i64::from(unit.limit));
        if i + 1 == SIZE_PRETTY_UNITS.len()
            || cmp_numerics(get_numeric(&abs_size), get_numeric(&limit)) < 0
        {
            if unit.round {
                size = numeric_half_rounded(&size)?;
            }
            return Ok(datum::text(format!(
                "{} {}",
                numeric_out_internal(get_numeric(&size)),
                unit.name
            )));
        }
        let divisor = int64_to_numeric(1i64 << shift_to_next_unit(i));
        size = numeric_div_trunc_opt_error(get_numeric(&size), get_numeric(&divisor))?;
    }
    unreachable!("the last unit takes every size")
}

/// `numeric_half_rounded`: `n` divided by two, rounded half away from zero.
fn numeric_half_rounded(n: &Value) -> Result<Value> {
    let zero = int64_to_numeric(0);
    let one = int64_to_numeric(1);
    let two = int64_to_numeric(2);
    let d = if cmp_numerics(get_numeric(n), get_numeric(&zero)) >= 0 {
        numeric_add_opt_error(get_numeric(n), get_numeric(&one))?
    } else {
        numeric_sub_opt_error(get_numeric(n), get_numeric(&one))?
    };
    numeric_div_trunc_opt_error(get_numeric(&d), get_numeric(&two))
}

/// `pg_size_bytes(text)`: the number of bytes of a size such as `1.5 GB`.
fn pg_size_bytes(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let bytes = str.as_bytes();
    let byte = |at: usize| bytes.get(at).copied().unwrap_or(b'\0');

    let mut strptr = 0;
    while isspace(byte(strptr)) {
        strptr += 1;
    }

    // The number: a sign, digits, a decimal point and digits.
    let mut endptr = strptr;
    if matches!(byte(endptr), b'-' | b'+') {
        endptr += 1;
    }
    let mut have_digits = false;
    if byte(endptr).is_ascii_digit() {
        have_digits = true;
        while byte(endptr).is_ascii_digit() {
            endptr += 1;
        }
    }
    if byte(endptr) == b'.' {
        endptr += 1;
        if byte(endptr).is_ascii_digit() {
            have_digits = true;
            while byte(endptr).is_ascii_digit() {
                endptr += 1;
            }
        }
    }
    if !have_digits {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid size: \"{str}\""),
        ));
    }

    // An exponent, as C's strtol reads it. When no number follows the `e`,
    // the `e` is the start of the unit.
    if matches!(byte(endptr), b'e' | b'E') {
        let mut cp = endptr + 1;
        while isspace(byte(cp)) {
            cp += 1;
        }
        let (_, len) = strtol(&bytes[cp..]);
        if len > 0 {
            endptr = cp + len;
        }
    }

    let mut num = numeric_in_internal(&str[strptr..endptr], -1)?;

    strptr = endptr;
    while isspace(byte(strptr)) {
        strptr += 1;
    }

    if strptr < bytes.len() {
        let unit_name =
            str[strptr..].trim_end_matches(|ch: char| ch.is_ascii() && isspace(ch as u8));
        let unit = SIZE_PRETTY_UNITS
            .iter()
            .find(|unit| unit.name.eq_ignore_ascii_case(unit_name))
            .or_else(|| {
                SIZE_BYTES_ALIASES
                    .iter()
                    .find(|(alias, _)| alias.eq_ignore_ascii_case(unit_name))
                    .map(|(_, index)| &SIZE_PRETTY_UNITS[*index])
            });
        let Some(unit) = unit else {
            return Err(Report::new(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("invalid size: \"{str}\""),
            )
            .detail(format!("Invalid size unit: \"{unit_name}\"."))
            .hint("Valid units are \"bytes\", \"B\", \"kB\", \"MB\", \"GB\", \"TB\", and \"PB\".")
            .into());
        };
        let multiplier = 1i64 << unit.unitbits;
        if multiplier > 1 {
            let mul_num = int64_to_numeric(multiplier);
            num = numeric_mul_opt_error(get_numeric(&mul_num), get_numeric(&num))?;
        }
    }

    Ok(datum::int64(numeric_int8_opt_error(get_numeric(&num))?))
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::numeric::numeric_in_internal;
    use crate::functions::tests::{error_of, run};

    #[test]
    fn pg_size_pretty_of_bigint() {
        // select pg_size_pretty(0::int8), ... on PostgreSQL 18.
        let cases = [
            (0, "0 bytes"),
            (10239, "10239 bytes"),
            (10240, "10 kB"),
            (-10240, "-10 kB"),
            (10485247, "10239 kB"),
            (10485248, "10 MB"),
            (1536 * 1024 * 1024, "1536 MB"),
            (i64::MAX, "8192 PB"),
            (i64::MIN, "-8192 PB"),
            (-1, "-1 bytes"),
            (20971519, "20 MB"),
            (-20971519, "-20 MB"),
            (21474836479, "20 GB"),
        ];
        for (size, text) in cases {
            assert_eq!(
                run("pg_size_pretty", &[datum::int64(size)]),
                datum::text(text),
                "{size}"
            );
        }
    }

    #[test]
    fn pg_size_pretty_of_numeric() {
        // select pg_size_pretty(0::numeric), pg_size_pretty(10239.5::numeric), ...
        let cases = [
            ("0", "0 bytes"),
            ("10239.5", "10239.5 bytes"),
            ("10240", "10 kB"),
            ("-10240.9", "-10 kB"),
            ("1e30", "888178419700125 PB"),
            ("-1e30", "-888178419700125 PB"),
            ("12345678901234567890", "10965 PB"),
            ("NaN", "NaN PB"),
            ("10485247.5", "10239 kB"),
            ("1.5", "1.5 bytes"),
            ("Infinity", "Infinity PB"),
        ];
        for (size, text) in cases {
            let size_value = numeric_in_internal(size, -1).unwrap();
            assert_eq!(
                run("pg_size_pretty_numeric", &[size_value]),
                datum::text(text),
                "{size}"
            );
        }
    }

    #[test]
    fn pg_size_bytes_of_postgresql() {
        // select pg_size_bytes('1'), pg_size_bytes(' 1 kB '), ...
        let cases = [
            ("1", 1),
            (" 1 kB ", 1024),
            ("1.5MB", 1572864),
            ("-1.5 gb", -1610612736),
            ("1e3", 1000),
            ("1e3 B", 1000),
            (".5 kB", 512),
            ("1. TB", 1099511627776),
            ("8191 PB", 9222246136947933184),
            ("1E1kB", 10240),
            ("+3 BYTES", 3),
            ("1.0001 kB", 1024),
        ];
        for (text, size) in cases {
            assert_eq!(
                run("pg_size_bytes", &[datum::text(text)]),
                datum::int64(size),
                "{text}"
            );
        }
    }

    #[test]
    fn pg_size_bytes_errors() {
        let cases = [
            ("", "22023", "invalid size: \"\""),
            ("kB", "22023", "invalid size: \"kB\""),
            ("1 KiB", "22023", "invalid size: \"1 KiB\""),
            ("1e", "22023", "invalid size: \"1e\""),
            (
                "1e +5",
                "22P02",
                "invalid input syntax for type numeric: \"1e +5\"",
            ),
            ("8192 PB", "22003", "bigint out of range"),
            ("1 E kB", "22023", "invalid size: \"1 E kB\""),
            ("1e100000000", "22003", "value overflows numeric format"),
            (".e3", "22023", "invalid size: \".e3\""),
        ];
        for (text, code, message) in cases {
            assert_eq!(
                error_of("pg_size_bytes", &[datum::text(text)]),
                (code, message.to_string()),
                "{text}"
            );
        }
    }
}
