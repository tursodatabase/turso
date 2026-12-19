//! Ports of `src/backend/utils/adt/oid.c`: the functions of `oid`.
//!
//! Not here:
//! - `oidvectorin`, `oidvectorout`, `oidvectorrecv`, `oidvectorsend`,
//!   `oidvectoreq`, `oidvectorne`, `oidvectorlt`, `oidvectorle`,
//!   `oidvectorge`, `oidvectorgt`: `oidvector` is an array, so their ports
//!   are in [crate::functions::arrayfuncs].

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::numutils::uint32in;
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    oidin, oidout, oidrecv, oidsend, oideq, oidne, oidlt, oidle, oidge, oidgt, oidlarger,
    oidsmaller,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

fn oidin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(uint32in(call.cstring(0), "oid")?))
}

fn oidout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.oid(0).to_string()))
}

pub(super) fn oidrecv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<4>(call.bytea(0))?;
    Ok(datum::oid(u32::from_be_bytes(bytes)))
}

pub(super) fn oidsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.oid(0).to_be_bytes().to_vec()))
}

fn oideq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) == call.oid(1)))
}

fn oidne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) != call.oid(1)))
}

fn oidlt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) < call.oid(1)))
}

fn oidle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) <= call.oid(1)))
}

fn oidge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) >= call.oid(1)))
}

fn oidgt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) > call.oid(1)))
}

fn oidlarger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(call.oid(0).max(call.oid(1))))
}

fn oidsmaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(call.oid(0).min(call.oid(1))))
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, run};
    use turso_core::Value;

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    const TRUE: Value = Value::from_i64(1);
    const FALSE: Value = Value::from_i64(0);

    #[test]
    fn input_reads_what_strtoul_reads() {
        for (input, oid) in [
            (" 12 ", 12_i64),
            ("0", 0),
            ("00", 0),
            ("017", 15),
            ("0x1F", 31),
            ("0XfF", 255),
            ("0b101", 5),
            ("0B1", 1),
            ("0b11", 3),
            ("+5", 5),
            ("-0", 0),
            ("-1", 4294967295),
            ("-2147483648", 2147483648),
            ("4294967295", 4294967295),
            ("0xFFFFFFFF", 4294967295),
            ("-0x1", 4294967295),
            ("037777777777", 4294967295),
            // The digits fill an `unsigned long`, whose low half has the
            // same bits as -1.
            ("18446744073709551615", 4294967295),
            ("-18446744073709551615", 1),
            ("\u{b}12\u{b}", 12),
        ] {
            assert_eq!(run("oidin", &[text(input)]), i(oid), "{input:?}");
        }
    }

    #[test]
    fn input_refuses_a_number_out_of_range() {
        for input in [
            "4294967296",
            "-4294967295",
            "-4294967296",
            "-2147483649",
            "0x100000000",
            "18446744073709551616",
            "99999999999999999999999",
        ] {
            assert_eq!(
                error_of("oidin", &[text(input)]),
                (
                    "22003",
                    format!("value \"{input}\" is out of range for type oid")
                ),
            );
        }
    }

    #[test]
    fn input_refuses_other_text() {
        for input in [
            "", " ", "1 2", "- 1", "0x", "-0x", "0b", "0b2", "08", "12abc", "1.5", "+-1",
        ] {
            assert_eq!(
                error_of("oidin", &[text(input)]),
                (
                    "22P02",
                    format!("invalid input syntax for type oid: \"{input}\"")
                ),
            );
        }
    }

    #[test]
    fn output_and_binary_form() {
        let max = i(4294967295_i64);
        assert_eq!(run("oidout", &[max.clone()]), text("4294967295"));
        assert_eq!(run("oidsend", &[max.clone()]), datum::blob(vec![0xff; 4]));
        assert_eq!(run("oidsend", &[i(1)]), datum::blob(vec![0, 0, 0, 1]));
        assert_eq!(run("oidrecv", &[datum::blob(vec![0xff; 4])]), max);
        assert_eq!(
            error_of("oidrecv", &[datum::blob(vec![0; 3])]),
            ("08P01", "insufficient data left in message".to_string())
        );
    }

    #[test]
    fn comparisons_are_unsigned() {
        let large = i(3000000000_i64);
        assert_eq!(run("oidgt", &[large.clone(), i(1)]), TRUE);
        assert_eq!(run("oidlt", &[large.clone(), i(1)]), FALSE);
        assert_eq!(run("oidle", &[i(1), i(1)]), TRUE);
        assert_eq!(run("oidge", &[i(2), i(3)]), FALSE);
        assert_eq!(run("oidne", &[i(1), i(2)]), TRUE);
        assert_eq!(run("oideq", &[i(1), i(1)]), TRUE);
        assert_eq!(run("oidlarger", &[i(1), large.clone()]), large);
        assert_eq!(run("oidsmaller", &[i(1), large]), i(1));
    }
}
