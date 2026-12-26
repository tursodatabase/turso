//! Values that sit on a boundary of a type. sql_gen and sql_gen_prop both
//! generate literals from these lists, so both generators test the same
//! boundaries.

/// 0, ±1 and the values just outside the i32 range.
///
/// The i64 limits are left out. i64::MAX, stored as a rowid, makes the next
/// automatic rowid random in both engines, so the databases would differ
/// without a bug. i64::MIN and i64::MIN + 1 make ABS, negation and SUM
/// overflow, and Turso evaluates some uncorrelated subqueries that SQLite never
/// evaluates: in a select-list column of a query that returns no rows, in a
/// CASE branch that is not taken, and in the FILTER clause of an aggregate over
/// no rows. Turso then fails with "integer overflow" where SQLite succeeds
/// ([`crate::KnownGap::SubqueryRunsWhereSqliteSkipsIt`]).
pub const INTEGERS: &[i64] = &[0, 1, -1, i32::MAX as i64 + 1, i32::MIN as i64 - 1];

/// Zero of both signs, the extremes of the f64 range, the smallest normal and
/// subnormal values, two fractions, and 2^53, the largest f64 above which not
/// every integer has an exact f64 value.
pub const REALS: &[f64] = &[
    0.0,
    -0.0,
    1e308,
    -1e308,
    1e-308,
    5e-324,
    0.5,
    -1.5,
    9007199254740992.0,
];

/// Empty and blank text, text that looks like a number or like NULL, a quote,
/// and multibyte characters of two, three and four bytes.
pub const TEXTS: &[&str] = &[
    "",
    " ",
    "0",
    "-1",
    "1e3",
    "0x10",
    "NULL",
    "it's",
    "\u{e9}",
    "\u{65e5}\u{672c}\u{8a9e}",
    "\u{1f600}",
];

/// The empty blob, a zero byte, two blobs that are not valid UTF-8 (a lone
/// continuation byte after an invalid lead byte, and a lead byte without its
/// continuation byte), and one ASCII byte. The invalid ones reach functions
/// that read blob operands as text, such as LIKE and GLOB. A SQL text literal
/// cannot hold invalid UTF-8, so these values exist only as blobs.
pub const BLOBS: &[&[u8]] = &[&[], &[0x00], &[0xff, 0x80], &[0xc3], b"a"];
