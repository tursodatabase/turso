//! Ports of `src/backend/utils/adt/tid.c`: the functions of `tid`, the
//! place of a row version in its table.
//!
//! # The stored form
//!
//! A `tid` is a blob of six bytes: the bytes of PostgreSQL's
//! `ItemPointerData` on a little-endian processor. They are three 16-bit
//! numbers, each with its low byte first: the high half of the block
//! number, the low half of the block number, and the offset number.
//! [get_tid] reads the form and [tid] writes it. `hashtid` hashes these
//! bytes, as PostgreSQL does.
//!
//! Not done:
//! - `currtid_byrelname`: it reads the row from the table and follows the
//!   chain of its versions, so it needs the storage engine.

use std::cmp::Ordering;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::hashfn::{hash_any, hash_any_extended};
use crate::functions::pqformat::Message;
use crate::functions::xid::strtoul;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    tidin,
    tidout,
    tidrecv,
    tidsend,
    tideq,
    tidne,
    tidlt,
    tidle,
    tidgt,
    tidge,
    bttidcmp,
    tidlarger,
    tidsmaller,
    hashtid,
    hashtidextended,
];

/// PostgreSQL's `ItemPointerData`, with the two halves of the block number
/// as one number. The order of the fields is the order of the type:
/// `ItemPointerCompare` compares the block numbers, then the offsets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ItemPointerData {
    /// `ItemPointerGetBlockNumberNoCheck`.
    block: u32,
    /// `ItemPointerGetOffsetNumberNoCheck`.
    offset: u16,
}

/// `DatumGetItemPointer`.
fn get_tid(value: &Value) -> ItemPointerData {
    let Ok(bytes) = <&[u8; 6]>::try_from(datum::get_bytea(value)) else {
        panic!("{value:?} is not a tid datum");
    };
    let bi_hi = u16::from_le_bytes([bytes[0], bytes[1]]);
    let bi_lo = u16::from_le_bytes([bytes[2], bytes[3]]);
    ItemPointerData {
        block: (u32::from(bi_hi) << 16) | u32::from(bi_lo),
        offset: u16::from_le_bytes([bytes[4], bytes[5]]),
    }
}

/// `ItemPointerSet` and `PG_RETURN_ITEMPOINTER`.
fn tid(block: u32, offset: u16) -> Value {
    let bi_hi = ((block >> 16) as u16).to_le_bytes();
    let bi_lo = (block as u16).to_le_bytes();
    let ip_posid = offset.to_le_bytes();
    datum::bytea(vec![
        bi_hi[0],
        bi_hi[1],
        bi_lo[0],
        bi_lo[1],
        ip_posid[0],
        ip_posid[1],
    ])
}

/// Converts between a row id of the engine and its `ctid`. The low 16 bits of the row id are the
/// offset, and the next 32 bits are the block, so row id 1 is `(0,1)`. A row id that needs more
/// than these 48 bits has no `ctid` and fails. Each `ctid` has a row id.
///
/// FIXME(pg-heap): PostgreSQL gives each version of a row its own place, so an UPDATE changes the
/// `ctid`. The engine keeps the row id, which is the value of an int2, int4 or int8 primary key.
/// A stored place for each row version replaces this.
pub(crate) fn convert_row_id(value: &Value) -> Result<Value> {
    let Some(row_id) = value.as_int() else {
        let tid = get_tid(value);
        // The top bit of the block is the sign of the row id.
        let row_id = (i64::from(tid.block as i32) << 16) | i64::from(tid.offset);
        return Ok(Value::from_i64(row_id));
    };
    if i32::try_from(row_id >> 16).is_err() {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("ctid of the row with the primary key {row_id} is not supported"),
        ));
    }
    Ok(tid((row_id >> 16) as u32, row_id as u16))
}

const LDELIM: u8 = b'(';
const RDELIM: u8 = b')';
const DELIM: u8 = b',';
const NTIDARGS: usize = 2;

/// The text is `(block,offset)`. The C code finds the two numbers by their
/// delimiters and does not test the rest of the text, so this port accepts
/// the same texts: bytes before the `(`, bytes after the `)`, and a number
/// with no digits, which is 0.
fn tidin(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let invalid_syntax = || {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type tid: \"{str}\""),
        )
    };
    let bytes = str.as_bytes();
    // The byte at `p`, or the NUL that ends a C string.
    let at = |p: usize| bytes.get(p).copied().unwrap_or(0);

    let mut coord = [0; NTIDARGS];
    let mut i = 0;
    let mut p = 0;
    while at(p) != 0 && i < NTIDARGS && at(p) != RDELIM {
        if at(p) == DELIM || (at(p) == LDELIM && i == 0) {
            coord[i] = p + 1;
            i += 1;
        }
        p += 1;
    }
    if i < NTIDARGS {
        return Err(invalid_syntax());
    }

    // `strtoul(coord, &badp, 10)`: the value, `errno == ERANGE`, and the
    // offset of `badp`. With no number, the value is 0 and `badp` is
    // `coord`.
    let number = |coord: usize| match strtoul(&bytes[coord..], 10) {
        Some((cvt, overflow, end)) => (cvt, overflow, coord + end),
        None => (0, false, coord),
    };

    let (cvt, overflow, badp) = number(coord[0]);
    if overflow || at(badp) != DELIM {
        return Err(invalid_syntax());
    }
    let block_number = cvt as u32;
    // An `unsigned long` has 64 bits. A value is in the range of a block
    // number when it is the unsigned or the signed extension of its low 32
    // bits.
    if cvt != u64::from(block_number) && cvt != (block_number as i32) as u64 {
        return Err(invalid_syntax());
    }

    let (cvt, overflow, badp) = number(coord[1]);
    if overflow || at(badp) != RDELIM || cvt > u64::from(u16::MAX) {
        return Err(invalid_syntax());
    }
    let offset_number = cvt as u16;

    Ok(tid(block_number, offset_number))
}

fn tidout(call: &Call<'_>) -> Result<Value> {
    let item_ptr = get_tid(call.datum(0));
    Ok(datum::cstring(format!(
        "({},{})",
        item_ptr.block, item_ptr.offset
    )))
}

fn tidrecv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let block_number = buf.pq_getmsgint32()?;
    let offset_number = buf.pq_getmsgbytes(2)?;
    Ok(tid(
        block_number,
        u16::from_be_bytes([offset_number[0], offset_number[1]]),
    ))
}

fn tidsend(call: &Call<'_>) -> Result<Value> {
    let item_ptr = get_tid(call.datum(0));
    let mut buf = Vec::with_capacity(6);
    buf.extend_from_slice(&item_ptr.block.to_be_bytes());
    buf.extend_from_slice(&item_ptr.offset.to_be_bytes());
    Ok(datum::bytea(buf))
}

fn tideq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_eq()))
}

fn tidne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_ne()))
}

fn tidlt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_lt()))
}

fn tidle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_le()))
}

fn tidgt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_gt()))
}

fn tidge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(item_pointer_compare(call).is_ge()))
}

fn bttidcmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(item_pointer_compare(call) as i32))
}

fn tidlarger(call: &Call<'_>) -> Result<Value> {
    let larger = if item_pointer_compare(call).is_ge() {
        0
    } else {
        1
    };
    Ok(call.datum(larger).clone())
}

fn tidsmaller(call: &Call<'_>) -> Result<Value> {
    let smaller = if item_pointer_compare(call).is_le() {
        0
    } else {
        1
    };
    Ok(call.datum(smaller).clone())
}

/// Hashes the six bytes of the `ItemPointerData`, which are the stored
/// form.
fn hashtid(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any(datum::get_bytea(call.datum(0))))
}

fn hashtidextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any_extended(
        datum::get_bytea(call.datum(0)),
        call.int64(1),
    ))
}

/// `ItemPointerCompare` of the two arguments of a call.
fn item_pointer_compare(call: &Call<'_>) -> Ordering {
    get_tid(call.datum(0)).cmp(&get_tid(call.datum(1)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{error_of, i, run};

    fn tid_of(text: &str) -> Value {
        run("tidin", &[datum::cstring(text)])
    }

    fn text_of(value: Value) -> String {
        datum::get_text(&run("tidout", &[value])).to_string()
    }

    /// `select s::tid::text, tidsend(s::tid)`. No statement can call
    /// `tidrecv`, so its test reads the bytes that `tidsend` gives.
    #[test]
    fn input_output_and_binary_form() {
        for (input, output, wire) in [
            ("(0,0)", "(0,0)", [0_u8, 0, 0, 0, 0, 0]),
            ("(1,2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
            (
                "(4294967295,65535)",
                "(4294967295,65535)",
                [0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            ),
            ("(-1,0)", "(4294967295,0)", [0xff, 0xff, 0xff, 0xff, 0, 0]),
            ("(-2147483648,1)", "(2147483648,1)", [0x80, 0, 0, 0, 0, 1]),
            ("(1,-0)", "(1,0)", [0, 0, 0, 1, 0, 0]),
            ("(+1,+2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
            ("( 1, 2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
            ("(,)", "(0,0)", [0, 0, 0, 0, 0, 0]),
            ("(,2)", "(0,2)", [0, 0, 0, 0, 0, 2]),
            ("(1,)", "(1,0)", [0, 0, 0, 1, 0, 0]),
            ("x(1,2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
            ("(1,2)abc", "(1,2)", [0, 0, 0, 1, 0, 2]),
            (",1,2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
            ("(010,010)", "(10,10)", [0, 0, 0, 0x0a, 0, 0x0a]),
            (
                "(18446744073709551615,1)",
                "(4294967295,1)",
                [0xff, 0xff, 0xff, 0xff, 0, 1],
            ),
            ("(-18446744073709551615,1)", "(1,1)", [0, 0, 0, 1, 0, 1]),
            ("(\t1,\n2)", "(1,2)", [0, 0, 0, 1, 0, 2]),
        ] {
            let value = tid_of(input);
            assert_eq!(text_of(value.clone()), output, "{input}");
            assert_eq!(
                run("tidsend", &[value.clone()]),
                datum::bytea(wire.to_vec()),
                "{input}"
            );
            assert_eq!(
                run("tidrecv", &[datum::bytea(wire.to_vec())]),
                value,
                "{input}"
            );
        }
        assert_eq!(
            error_of("tidrecv", &[datum::bytea(vec![0; 5])]),
            ("08P01", "insufficient data left in message".to_string())
        );
    }

    #[test]
    fn input_refuses() {
        for input in [
            "(-2147483649,1)",
            "(-4294967295,1)",
            "(4294967296,1)",
            "(1,65536)",
            "(1,-1)",
            "(1 ,2)",
            "(1,2 )",
            "( ,2)",
            "(1,2",
            "1,2)",
            "(1,2,3)",
            "((1,2)",
            "(1)(2,3)",
            "",
            "()",
            "(1)",
            "(a,b)",
            "(0x10,1)",
            "(99999999999999999999,1)",
            "(1,99999999999999999999)",
            "(18446744073709551616,1)",
            "(1.5,2)",
            "(1,2.5)",
            "(- 1,2)",
            "(--1,2)",
            "(+,2)",
            "(-,2)",
        ] {
            assert_eq!(
                error_of("tidin", &[datum::cstring(input)]),
                (
                    "22P02",
                    format!("invalid input syntax for type tid: \"{input}\"")
                ),
                "{input}"
            );
        }
    }

    #[test]
    fn the_stored_form() {
        let value = tid(0x12345678, 0x9abc);
        assert_eq!(
            value,
            datum::bytea(vec![0x34, 0x12, 0x78, 0x56, 0xbc, 0x9a])
        );
        assert_eq!(
            get_tid(&value),
            ItemPointerData {
                block: 0x12345678,
                offset: 0x9abc
            }
        );
    }

    /// The columns: a, b, `=`, `<>`, `<`, `<=`, `>`, `>=`, `bttidcmp`,
    /// `tidlarger`, `tidsmaller`.
    const COMPARISONS: &str = "\
(0,0)|(0,0)|t|f|f|t|f|t|0|(0,0)|(0,0)
(0,0)|(0,1)|f|t|t|t|f|f|-1|(0,1)|(0,0)
(0,0)|(1,0)|f|t|t|t|f|f|-1|(1,0)|(0,0)
(0,0)|(65536,0)|f|t|t|t|f|f|-1|(65536,0)|(0,0)
(0,0)|(2147483648,5)|f|t|t|t|f|f|-1|(2147483648,5)|(0,0)
(0,0)|(4294967295,65535)|f|t|t|t|f|f|-1|(4294967295,65535)|(0,0)
(0,1)|(0,0)|f|t|f|f|t|t|1|(0,1)|(0,0)
(0,1)|(0,1)|t|f|f|t|f|t|0|(0,1)|(0,1)
(0,1)|(1,0)|f|t|t|t|f|f|-1|(1,0)|(0,1)
(0,1)|(65536,0)|f|t|t|t|f|f|-1|(65536,0)|(0,1)
(0,1)|(2147483648,5)|f|t|t|t|f|f|-1|(2147483648,5)|(0,1)
(0,1)|(4294967295,65535)|f|t|t|t|f|f|-1|(4294967295,65535)|(0,1)
(1,0)|(0,0)|f|t|f|f|t|t|1|(1,0)|(0,0)
(1,0)|(0,1)|f|t|f|f|t|t|1|(1,0)|(0,1)
(1,0)|(1,0)|t|f|f|t|f|t|0|(1,0)|(1,0)
(1,0)|(65536,0)|f|t|t|t|f|f|-1|(65536,0)|(1,0)
(1,0)|(2147483648,5)|f|t|t|t|f|f|-1|(2147483648,5)|(1,0)
(1,0)|(4294967295,65535)|f|t|t|t|f|f|-1|(4294967295,65535)|(1,0)
(65536,0)|(0,0)|f|t|f|f|t|t|1|(65536,0)|(0,0)
(65536,0)|(0,1)|f|t|f|f|t|t|1|(65536,0)|(0,1)
(65536,0)|(1,0)|f|t|f|f|t|t|1|(65536,0)|(1,0)
(65536,0)|(65536,0)|t|f|f|t|f|t|0|(65536,0)|(65536,0)
(65536,0)|(2147483648,5)|f|t|t|t|f|f|-1|(2147483648,5)|(65536,0)
(65536,0)|(4294967295,65535)|f|t|t|t|f|f|-1|(4294967295,65535)|(65536,0)
(2147483648,5)|(0,0)|f|t|f|f|t|t|1|(2147483648,5)|(0,0)
(2147483648,5)|(0,1)|f|t|f|f|t|t|1|(2147483648,5)|(0,1)
(2147483648,5)|(1,0)|f|t|f|f|t|t|1|(2147483648,5)|(1,0)
(2147483648,5)|(65536,0)|f|t|f|f|t|t|1|(2147483648,5)|(65536,0)
(2147483648,5)|(2147483648,5)|t|f|f|t|f|t|0|(2147483648,5)|(2147483648,5)
(2147483648,5)|(4294967295,65535)|f|t|t|t|f|f|-1|(4294967295,65535)|(2147483648,5)
(4294967295,65535)|(0,0)|f|t|f|f|t|t|1|(4294967295,65535)|(0,0)
(4294967295,65535)|(0,1)|f|t|f|f|t|t|1|(4294967295,65535)|(0,1)
(4294967295,65535)|(1,0)|f|t|f|f|t|t|1|(4294967295,65535)|(1,0)
(4294967295,65535)|(65536,0)|f|t|f|f|t|t|1|(4294967295,65535)|(65536,0)
(4294967295,65535)|(2147483648,5)|f|t|f|f|t|t|1|(4294967295,65535)|(2147483648,5)
(4294967295,65535)|(4294967295,65535)|t|f|f|t|f|t|0|(4294967295,65535)|(4294967295,65535)";

    #[test]
    fn comparisons() {
        for line in COMPARISONS.lines() {
            let columns: Vec<&str> = line.split('|').collect();
            let args = [tid_of(columns[0]), tid_of(columns[1])];
            for (symbol, column) in [
                ("tideq", 2),
                ("tidne", 3),
                ("tidlt", 4),
                ("tidle", 5),
                ("tidgt", 6),
                ("tidge", 7),
            ] {
                assert_eq!(
                    run(symbol, &args),
                    datum::bool(columns[column] == "t"),
                    "{symbol} {line}"
                );
            }
            assert_eq!(
                run("bttidcmp", &args),
                i(columns[8].parse::<i32>().unwrap()),
                "{line}"
            );
            assert_eq!(text_of(run("tidlarger", &args)), columns[9], "{line}");
            assert_eq!(text_of(run("tidsmaller", &args)), columns[10], "{line}");
        }
    }

    /// `select hashtid(s), hashtidextended(s, 0)`, then the seeds 1 and
    /// -7046029254386353131.
    #[test]
    fn hash() {
        for (input, hash, seed0, seed1, seed2) in [
            (
                "(0,0)",
                874415716_i32,
                2261928584394212964_i64,
                7137439976500717380_i64,
                1635342755057484096_i64,
            ),
            (
                "(0,1)",
                799729475,
                8203975285254317891,
                -216659980317913677,
                -2477987697864191492,
            ),
            (
                "(1,0)",
                656622513,
                7195065412623745969,
                -2523131414238776322,
                -1955156461666660503,
            ),
            (
                "(65536,0)",
                -233068780,
                6007271272354653972,
                446160791124899981,
                7808651699558225912,
            ),
            (
                "(305419896,4660)",
                -1436784497,
                -5435507394876774257,
                -2929052915056066520,
                -4503079185874196782,
            ),
            (
                "(2147483648,5)",
                -316727087,
                7967857850722492625,
                7584361064908558918,
                5535812010290611216,
            ),
            (
                "(4294967295,65535)",
                -1450118175,
                -8096140713075346463,
                -9163014925810280442,
                4487428050033276888,
            ),
        ] {
            let value = tid_of(input);
            assert_eq!(run("hashtid", &[value.clone()]), i(hash), "{input}");
            for (seed, expected) in [(0, seed0), (1, seed1), (-7046029254386353131_i64, seed2)] {
                assert_eq!(
                    run("hashtidextended", &[value.clone(), i(seed)]),
                    i(expected),
                    "{input} {seed}"
                );
            }
        }
    }
}
