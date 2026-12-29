use crate::alloc::{
    TryClone, TryReserveError, TursoAllocExt, TursoFromIterator, TursoTryWithCapacityExt,
    TursoVecExt,
};
use crate::json::error::{Error as PError, Result as PResult};
use crate::json::Conv;
use crate::types::{validate_utf8, value_blob_from_slice, ValueBlob, ValueRef};
use crate::{bail_parse_error, LimboError, Result};
use std::{borrow::Cow, fmt::Write};

use super::path::{bad_path_error, JsonPath, MalformedStep, MalformedStepKind, PathElement};

const SIZE_MARKER_8BIT: u8 = 12;
const SIZE_MARKER_16BIT: u8 = 13;
const SIZE_MARKER_32BIT: u8 = 14;
const MAX_JSON_DEPTH: usize = 1000;
const INFINITY_CHAR_COUNT: u8 = 5;
/// The bytes that the parser reserves after the input length. Each container
/// reserves the rest of the input and 3 bytes (see [Jsonb::start_container]).
/// With this space, that reservation does not allocate for most documents. For
/// example, it allocates for a document that starts with more than 7 opening
/// brackets.
const PARSE_CAPACITY_SLACK: usize = 8;

const fn make_whitespace_table() -> [u8; 256] {
    let mut table = [0u8; 256];

    // Mark whitespace characters
    table[0x09] = 1; // Tab
    table[0x0A] = 1; // Line feed
    table[0x0D] = 1; // Carriage return
    table[0x20] = 1; // Space

    // Bit 2 marks bytes that can start a JSON5-only whitespace
    // sequence, so the hot path only calls json5_whitespace_len for
    // them.
    table[0x0B] |= 2; // Vertical tab
    table[0x0C] |= 2; // Form feed
    table[0xC2] |= 2; // First byte of NBSP
    table[0xE1] |= 2; // First byte of U+1680
    table[0xE2] |= 2; // First byte of U+2000..U+200A, U+2028/29/2F, U+205F
    table[0xE3] |= 2; // First byte of U+3000
    table[0xEF] |= 2; // First byte of U+FEFF

    // Bit 3 marks the slash that starts a JSON5 comment, so that a byte
    // with no bit set needs no more checks.
    table[b'/' as usize] |= 4;

    table
}

static WS_TABLE: [u8; 256] = make_whitespace_table();

/// For each byte, whether it ends the part of a string that the parser copies
/// as it is: the quote of the string, a backslash or a control character. For
/// a double-quoted string, these are the bytes of [ESCAPED_IN_TEXT], so the
/// parser uses that table.
const fn make_plain_string_end_table(quote: u8) -> [bool; 256] {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = byte == quote as usize || byte == b'\\' as usize || byte < 0x20;
        byte += 1;
    }
    table
}

static ENDS_SINGLE_QUOTED_PLAIN_PART: [bool; 256] = make_plain_string_end_table(b'\'');

/// The length of the part of `rest` that a string quoted with `quote` copies as
/// it is: the offset of the first `quote`, backslash or control character in
/// `rest`, or the length of `rest`. `quote` is `"` or `'`.
#[inline(always)]
fn plain_part_len(rest: &[u8], quote: u8) -> usize {
    let ends_plain_part = if quote == b'"' {
        &ESCAPED_IN_TEXT
    } else {
        &ENDS_SINGLE_QUOTED_PLAIN_PART
    };
    first_marked_byte::<true, false>(rest, rest.len(), quote, ends_plain_part)
}

/// The length of the start of the first `len` bytes of `rest` that the JSON
/// text of a string copies as it is: the offset of the first byte to escape,
/// or `len`. The bytes to escape are the control characters, and with
/// `escape_quote_and_backslash` also `"` and the backslash. `len` is at most
/// the length of `rest`.
#[inline(always)]
fn escape_free_len(rest: &[u8], len: usize, escape_quote_and_backslash: bool) -> usize {
    if escape_quote_and_backslash {
        first_marked_byte::<true, true>(rest, len, b'"', &ESCAPED_IN_TEXT)
    } else {
        first_marked_byte::<false, true>(rest, len, 0, &ESCAPED_IN_TEXTJ)
    }
}

/// Appends the JSON text of the string `text`, without the quotes, to
/// `string`. The control characters are escaped, and with
/// `escape_quote_and_backslash` also `"` and the backslash. `scanned` starts
/// with the bytes of `text` and can have more bytes after them, which the scan
/// for the bytes to escape can read and ignore.
#[inline(always)]
fn push_escaped_text(
    string: &mut String,
    text: &str,
    scanned: &[u8],
    escape_quote_and_backslash: bool,
) {
    let len = escape_free_len(scanned, text.len(), escape_quote_and_backslash);
    // Usually there is no byte to escape, and the JSON text of the string is
    // the string itself.
    if len == text.len() {
        string.push_str(text);
        return;
    }
    push_text_with_escapes(string, text, scanned, len, escape_quote_and_backslash);
}

/// [push_escaped_text] for a string with a byte to escape at `first_escape`.
/// The bytes to escape are ASCII, so each part between them is UTF-8.
#[inline(never)]
fn push_text_with_escapes(
    string: &mut String,
    text: &str,
    scanned: &[u8],
    first_escape: usize,
    escape_quote_and_backslash: bool,
) {
    // SAFETY: the helper writes only slices of `text` and ASCII escapes, so
    // the string stays valid UTF-8.
    append_escaped_bytes(
        unsafe { string.as_mut_vec() },
        text,
        scanned,
        first_escape,
        escape_quote_and_backslash,
    );
}

/// Appends the escaped form of `text` to `out`, starting from the byte to
/// escape at `first_escape`: segments of `text` as they are, with the bytes
/// to escape replaced by their JSON escapes. This is the one escape table
/// for JSON string output, used for JSON text and for JSONB payloads alike.
#[inline(never)]
fn append_escaped_bytes<E: for<'a> Extend<&'a u8>>(
    out: &mut E,
    text: &str,
    scanned: &[u8],
    first_escape: usize,
    escape_quote_and_backslash: bool,
) {
    const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut pos = 0;
    let mut len = first_escape;
    loop {
        out.extend(&text.as_bytes()[pos..pos + len]);
        pos += len;
        let Some(&b) = text.as_bytes().get(pos) else {
            break;
        };
        pos += 1;
        match b {
            b'"' => out.extend(b"\\\""),
            b'\\' => out.extend(b"\\\\"),
            0x08 => out.extend(b"\\b"),
            0x0C => out.extend(b"\\f"),
            b'\n' => out.extend(b"\\n"),
            b'\r' => out.extend(b"\\r"),
            b'\t' => out.extend(b"\\t"),
            c => {
                // A control character without a short escape: \u00XX.
                out.extend(b"\\u00");
                let digits = [
                    HEX_DIGITS[(c >> 4) as usize],
                    HEX_DIGITS[(c & 0xF) as usize],
                ];
                out.extend(digits.iter());
            }
        }
        len = escape_free_len(
            &scanned[pos..],
            text.len() - pos,
            escape_quote_and_backslash,
        );
    }
}

/// The offset of the first of the first `limit` bytes of `rest` that `table`
/// marks, or `limit`. `table` marks the control characters, and with
/// `QUOTE_AND_BACKSLASH` also `quote` and the backslash. `limit` is at most
/// the length of `rest`, and without `BOUNDED` it is the length of `rest`.
///
/// On x86_64, each step tests 16 bytes with SSE2, which is part of the x86_64
/// baseline. On aarch64, each step tests 16 bytes with NEON, which is part of
/// the AArch64 baseline. With `BOUNDED`, a step can read bytes of `rest` after
/// `limit`, and ignores them, so a short string followed by more of the
/// document is tested in one step. The last bytes, and the bytes on other
/// targets, are tested one at a time with `table`.
///
/// The parser scans to the end of `rest`, and stops at the closing quote. The
/// checks of `limit` cost the parser about 4% with Rust 1.88, so its copy of
/// this function has no limit.
#[inline(always)]
#[turso_macros::spec(
    requires: limit <= rest.len()
        && (BOUNDED || limit == rest.len())
        && table_marks_escaped_bytes::<QUOTE_AND_BACKSLASH>(table, quote),
    ensures: |out| *out == rest[..limit].iter().position(|&c| table[c as usize]).unwrap_or(limit),
)]
fn first_marked_byte<const QUOTE_AND_BACKSLASH: bool, const BOUNDED: bool>(
    rest: &[u8],
    limit: usize,
    quote: u8,
    table: &[bool; 256],
) -> usize {
    debug_assert!(limit <= rest.len());
    #[cfg(target_arch = "x86_64")]
    let start = {
        use std::arch::x86_64::{
            _mm_cmpeq_epi8, _mm_loadu_si128, _mm_min_epu8, _mm_movemask_epi8, _mm_or_si128,
            _mm_set1_epi8,
        };
        let mut offset = 0;
        // SAFETY: SSE2 is part of the x86_64 baseline, so the intrinsics are
        // available, and the loop condition keeps each unaligned 16-byte load
        // inside `rest`.
        unsafe {
            let quotes = _mm_set1_epi8(quote as i8);
            let backslashes = _mm_set1_epi8(b'\\' as i8);
            let last_control = _mm_set1_epi8(0x1F);
            while (!BOUNDED || offset < limit) && offset + 16 <= rest.len() {
                let chunk = _mm_loadu_si128(rest.as_ptr().add(offset).cast());
                // A byte is a control character when it is at most 0x1F, that
                // is, when the unsigned minimum with 0x1F is the byte.
                let mut marked = _mm_cmpeq_epi8(_mm_min_epu8(chunk, last_control), chunk);
                if QUOTE_AND_BACKSLASH {
                    marked = _mm_or_si128(
                        marked,
                        _mm_or_si128(
                            _mm_cmpeq_epi8(chunk, quotes),
                            _mm_cmpeq_epi8(chunk, backslashes),
                        ),
                    );
                }
                let mut mask = _mm_movemask_epi8(marked) as u32;
                if BOUNDED && limit - offset < 16 {
                    // The bytes after `limit` are not part of the scan.
                    mask &= (1 << (limit - offset)) - 1;
                }
                if mask != 0 {
                    return offset + mask.trailing_zeros() as usize;
                }
                offset += 16;
            }
        }
        offset
    };
    #[cfg(target_arch = "aarch64")]
    let start = if rest.len() >= 16 {
        first_marked_byte_neon::<QUOTE_AND_BACKSLASH, BOUNDED>(rest, limit, quote)
    } else {
        0
    };
    // Only the x86_64 and aarch64 loops read `quote`. Other targets scan
    // with `table` alone.
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let start = {
        let _ = quote;
        0
    };
    if BOUNDED && start >= limit {
        return limit;
    }
    let tail = if BOUNDED {
        &rest[start..limit]
    } else {
        &rest[start..]
    };
    start
        + tail
            .iter()
            .position(|&c| table[c as usize])
            .unwrap_or(tail.len())
}

/// Whether `table` marks exactly the bytes that the vector loops of
/// `first_marked_byte` test for.
#[cfg(anodized_panic)]
fn table_marks_escaped_bytes<const QUOTE_AND_BACKSLASH: bool>(
    table: &[bool; 256],
    quote: u8,
) -> bool {
    (0..=u8::MAX).all(|b| {
        table[b as usize] == (b <= 0x1F || (QUOTE_AND_BACKSLASH && (b == quote || b == b'\\')))
    })
}

/// The NEON loop of `first_marked_byte`: the offset of the first marked
/// byte in whole 16-byte steps, or `limit` when `BOUNDED` and the first
/// marked byte is at or after `limit`. Out of line, so that the loop does
/// not grow the stack frames of the recursive parser that calls it.
#[cfg(target_arch = "aarch64")]
#[inline(never)]
fn first_marked_byte_neon<const QUOTE_AND_BACKSLASH: bool, const BOUNDED: bool>(
    rest: &[u8],
    limit: usize,
    quote: u8,
) -> usize {
    use std::arch::aarch64::{
        vandq_u8, vceqq_u8, vdupq_n_u8, vgetq_lane_u64, vld1q_u8, vorrq_u8, vpaddlq_u16,
        vpaddlq_u32, vpaddlq_u8, vst1q_u8,
    };
    let mut offset = 0;
    // SAFETY: NEON is part of the AArch64 baseline, so the intrinsics are
    // available, and the loop condition keeps each unaligned 16-byte load
    // inside `rest`.
    unsafe {
        let quotes = vdupq_n_u8(quote);
        let backslashes = vdupq_n_u8(b'\\');
        let top_bits = vdupq_n_u8(0xE0);
        let zero = vdupq_n_u8(0);
        while (!BOUNDED || offset < limit) && offset + 16 <= rest.len() {
            let chunk = vld1q_u8(rest.as_ptr().add(offset));
            // A byte is a control character when it is at most 0x1F: its
            // top three bits are then all zero.
            let mut marked = vceqq_u8(vandq_u8(chunk, top_bits), zero);
            if QUOTE_AND_BACKSLASH {
                marked = vorrq_u8(
                    marked,
                    vorrq_u8(vceqq_u8(chunk, quotes), vceqq_u8(chunk, backslashes)),
                );
            }
            // The widening adds fold the sixteen marked bytes into two
            // 64-bit sums; either sum is nonzero only when a byte is
            // marked. This tests the whole chunk without a store.
            let sums = vpaddlq_u32(vpaddlq_u16(vpaddlq_u8(marked)));
            if vgetq_lane_u64(sums, 0) | vgetq_lane_u64(sums, 1) != 0 {
                let mut buf = [0u8; 16];
                vst1q_u8(buf.as_mut_ptr(), marked);
                // The chunk has a marked byte, so this finds one.
                let found = buf.iter().position(|&b| b != 0).unwrap();
                if BOUNDED && offset + found >= limit {
                    return limit;
                }
                return offset + found;
            }
            offset += 16;
        }
    }
    offset
}

/// The 1-byte headers of TEXT elements with a payload of 0 to 11 bytes. The
/// string parser reads the header from this table after its scan. When it
/// computed the header from the length, the compiler computed it in each
/// step of the scan.
static TEXT_HEADERS: [u8; 12] = {
    let mut headers = [0u8; 12];
    let mut len = 0;
    while len < headers.len() {
        headers[len] = ElementType::TEXT as u8 | (len as u8) << 4;
        len += 1;
    }
    headers
};

/// For each byte, whether the JSON text of a string escapes it: a control
/// character, and for TEXT and TEXTRAW also `"` and `\`. A TEXTJ payload
/// holds its quotes and backslashes as escapes already.
const fn make_escaped_table(escape_quote_and_backslash: bool) -> [bool; 256] {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = byte <= 0x1F
            || (escape_quote_and_backslash && (byte == b'"' as usize || byte == b'\\' as usize));
        byte += 1;
    }
    table
}

static ESCAPED_IN_TEXT: [bool; 256] = make_escaped_table(true);
static ESCAPED_IN_TEXTJ: [bool; 256] = make_escaped_table(false);

const fn make_character_type_table() -> [u8; 256] {
    let mut table = [0u8; 256];

    // Mark whitespace characters
    table[0x09] = 1; // Tab
    table[0x0A] = 1; // Line feed
    table[0x0D] = 1; // Carriage return
    table[0x20] = 1; // Space

    // Mark numeric digits
    table[0x30] = 2; // 0
    table[0x31] = 2; // 1
    table[0x32] = 2; // 2
    table[0x33] = 2; // 3
    table[0x34] = 2; // 4
    table[0x35] = 2; // 5
    table[0x36] = 2; // 6
    table[0x37] = 2; // 7
    table[0x38] = 2; // 8
    table[0x39] = 2; // 9

    // Mark hex digits (a-f, A-F)
    table[0x41] = 3; // A
    table[0x42] = 3; // B
    table[0x43] = 3; // C
    table[0x44] = 3; // D
    table[0x45] = 3; // E
    table[0x46] = 3; // F
    table[0x61] = 3; // a
    table[0x62] = 3; // b
    table[0x63] = 3; // c
    table[0x64] = 3; // d
    table[0x65] = 3; // e
    table[0x66] = 3; // f

    table
}

static CHARACTER_TYPE: [u8; 256] = make_character_type_table();

const fn make_character_type_ok_table() -> [u8; 256] {
    let mut table = [0u8; 256];

    table[0x20] |= 4; // Space
    table[0x21] |= 4; // !
                      // Skipping 0x22 (") as it needs escaping
    table[0x23] |= 4; // #
    table[0x24] |= 4; // $
    table[0x25] |= 4; // %
    table[0x26] |= 4; // &
    table[0x27] |= 4; // '
    table[0x28] |= 4; // (
    table[0x29] |= 4; // )
    table[0x2A] |= 4; // *
    table[0x2B] |= 4; // +
    table[0x2C] |= 4; // ,
    table[0x2D] |= 4; // -
    table[0x2E] |= 4; // .
    table[0x2F] |= 4; // /
    table[0x30] |= 4; // 0
    table[0x31] |= 4; // 1
    table[0x32] |= 4; // 2
    table[0x33] |= 4; // 3
    table[0x34] |= 4; // 4
    table[0x35] |= 4; // 5
    table[0x36] |= 4; // 6
    table[0x37] |= 4; // 7
    table[0x38] |= 4; // 8
    table[0x39] |= 4; // 9
    table[0x3A] |= 4; // :
    table[0x3B] |= 4; // ;
    table[0x3C] |= 4; //
    table[0x3D] |= 4; // =
    table[0x3E] |= 4; // >
    table[0x3F] |= 4; // ?
    table[0x40] |= 4; // @
    table[0x41] |= 4; // A
    table[0x42] |= 4; // B
    table[0x43] |= 4; // C
    table[0x44] |= 4; // D
    table[0x45] |= 4; // E
    table[0x46] |= 4; // F
    table[0x47] |= 4; // G
    table[0x48] |= 4; // H
    table[0x49] |= 4; // I
    table[0x4A] |= 4; // J
    table[0x4B] |= 4; // K
    table[0x4C] |= 4; // L
    table[0x4D] |= 4; // M
    table[0x4E] |= 4; // N
    table[0x4F] |= 4; // O
    table[0x50] |= 4; // P
    table[0x51] |= 4; // Q
    table[0x52] |= 4; // R
    table[0x53] |= 4; // S
    table[0x54] |= 4; // T
    table[0x55] |= 4; // U
    table[0x56] |= 4; // V
    table[0x57] |= 4; // W
    table[0x58] |= 4; // X
    table[0x59] |= 4; // Y
    table[0x5A] |= 4; // Z
    table[0x5B] |= 4; // [
                      // Skipping 0x5C (\) as it needs escaping
    table[0x5D] |= 4; // ]
    table[0x5E] |= 4; // ^
    table[0x5F] |= 4; // _
    table[0x60] |= 4; // `
    table[0x61] |= 4; // a
    table[0x62] |= 4; // b
    table[0x63] |= 4; // c
    table[0x64] |= 4; // d
    table[0x65] |= 4; // e
    table[0x66] |= 4; // f
    table[0x67] |= 4; // g
    table[0x68] |= 4; // h
    table[0x69] |= 4; // i
    table[0x6A] |= 4; // j
    table[0x6B] |= 4; // k
    table[0x6C] |= 4; // l
    table[0x6D] |= 4; // m
    table[0x6E] |= 4; // n
    table[0x6F] |= 4; // o
    table[0x70] |= 4; // p
    table[0x71] |= 4; // q
    table[0x72] |= 4; // r
    table[0x73] |= 4; // s
    table[0x74] |= 4; // t
    table[0x75] |= 4; // u
    table[0x76] |= 4; // v
    table[0x77] |= 4; // w
    table[0x78] |= 4; // x
    table[0x79] |= 4; // y
    table[0x7A] |= 4; // z
    table[0x7B] |= 4; // {
    table[0x7C] |= 4; // |
    table[0x7D] |= 4; // }
    table[0x7E] |= 4; // ~

    table
}

static CHARACTER_TYPE_OK: [u8; 256] = make_character_type_ok_table();

#[derive(Debug, Clone, PartialEq)]
pub struct Jsonb {
    data: ValueBlob,
}

impl TryClone for Jsonb {
    type Error = TryReserveError;

    fn try_clone(&self) -> std::result::Result<Self, Self::Error> {
        Self::from_raw_data(&self.data)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[allow(clippy::enum_variant_names, clippy::upper_case_acronyms)]
pub enum ElementType {
    NULL = 0,
    TRUE = 1,
    FALSE = 2,
    INT = 3,
    INT5 = 4,
    FLOAT = 5,
    FLOAT5 = 6,
    TEXT = 7,
    TEXTJ = 8,
    TEXT5 = 9,
    TEXTRAW = 10,
    ARRAY = 11,
    OBJECT = 12,
    RESERVED1 = 13,
    RESERVED2 = 14,
    RESERVED3 = 15,
}

pub(super) enum IteratorState {
    Array(ArrayIteratorState),
    Object(ObjectIteratorState),
    Primitive(Jsonb),
}

enum JsonIndentation<'a> {
    Indentation(Cow<'a, str>),
    None,
}

impl JsonIndentation<'_> {
    fn is_pretty(&self) -> bool {
        match self {
            Self::Indentation(_) => true,
            Self::None => false,
        }
    }
}

impl ElementType {
    fn is_valid_key(&self) -> bool {
        matches!(self, Self::TEXT | Self::TEXT5 | Self::TEXTJ | Self::TEXTRAW)
    }
}

impl From<ElementType> for String {
    fn from(element_type: ElementType) -> String {
        match element_type {
            ElementType::ARRAY => "array".to_string(),
            ElementType::OBJECT => "object".to_string(),
            ElementType::NULL => "null".to_string(),
            ElementType::TRUE => "true".to_string(),
            ElementType::FALSE => "false".to_string(),
            ElementType::FLOAT | ElementType::FLOAT5 => "real".to_string(),
            ElementType::INT | ElementType::INT5 => "integer".to_string(),
            ElementType::TEXT | ElementType::TEXT5 | ElementType::TEXTJ | ElementType::TEXTRAW => {
                "text".to_string()
            }
            _ => unreachable!(),
        }
    }
}

/// The element type of each value of the low 4 bits of a header byte. Codes 13
/// to 15 are reserved and have no element type.
const ELEMENT_TYPE_BY_CODE: [Option<ElementType>; 16] = [
    Some(ElementType::NULL),
    Some(ElementType::TRUE),
    Some(ElementType::FALSE),
    Some(ElementType::INT),
    Some(ElementType::INT5),
    Some(ElementType::FLOAT),
    Some(ElementType::FLOAT5),
    Some(ElementType::TEXT),
    Some(ElementType::TEXTJ),
    Some(ElementType::TEXT5),
    Some(ElementType::TEXTRAW),
    Some(ElementType::ARRAY),
    Some(ElementType::OBJECT),
    None,
    None,
    None,
];

impl TryFrom<u8> for ElementType {
    type Error = LimboError;

    fn try_from(value: u8) -> std::result::Result<Self, Self::Error> {
        match ELEMENT_TYPE_BY_CODE.get(value as usize) {
            Some(Some(element_type)) => Ok(*element_type),
            Some(None) => bail_parse_error!("Invalid element type: {}", value),
            None => bail_parse_error!("Failed to recognize jsonvalue type"),
        }
    }
}

type PayloadSize = usize;

#[derive(Debug, Clone)]
enum ArrayPositionKind {
    SpecificIndex(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JsonLocationKind {
    ObjectProperty(usize),
    DocumentRoot,
    ArrayEntry,
}

/// The traversal results of the segments of a path, from the root. Most
/// paths have few segments, so the stack is inline for up to 4 of them and
/// a path operation does not allocate it.
type TraversalStack = smallvec::SmallVec<[JsonTraversalResult; 4]>;

#[derive(Debug, Clone)]
pub struct JsonTraversalResult {
    field_key_index: JsonLocationKind,
    field_value_index: usize,
    delta: isize,
    array_position_info: Option<ArrayPositionKind>,
}

#[derive(Debug, Clone)]
enum SegmentVariant<'a> {
    Single(&'a PathElement<'a>),
    KeyWithArrayIndex(&'a PathElement<'a>, &'a PathElement<'a>),
}

pub trait PathOperation {
    // Get the operation mode for this operation
    fn operation_mode(&self) -> PathOperationMode;

    // Execute the actual operation
    fn execute(&mut self, json: &mut Jsonb, stack: TraversalStack) -> Result<()>;
}

/// Writes a value at a path: json_set, json_replace and json_insert. They
/// differ only in `mode`, which decides whether the path must exist, must
/// not exist, or either.
pub struct SetOperation {
    value: Jsonb,
    mode: PathOperationMode,
}

impl SetOperation {
    pub fn new(value: Jsonb, mode: PathOperationMode) -> Self {
        Self { value, mode }
    }
}

impl PathOperation for SetOperation {
    fn operation_mode(&self) -> PathOperationMode {
        self.mode
    }

    fn execute(&mut self, json: &mut Jsonb, mut stack: TraversalStack) -> Result<()> {
        if stack.is_empty() {
            bail_parse_error!("Nothing to operate on!")
        }
        let value = &self.value.data;
        let target = stack.pop().ok_or_else(|| {
            LimboError::InternalError("stack should not be empty after check".to_string())
        })?;

        // handle array
        if target.has_specific_index() {
            let array_value_idx = target.get_array_index().ok_or_else(|| {
                LimboError::InternalError("target should have array index".to_string())
            })?;
            let obj_value_idx = target.field_value_index;
            let (JsonbHeader(_, obj_value_size), obj_value_header_size) =
                json.read_header(obj_value_idx)?;
            let (JsonbHeader(_, array_value_size), array_value_header_size) =
                json.read_header(array_value_idx)?;

            let delta =
                value.len() as isize - (array_value_size + array_value_header_size) as isize;

            let end_pos = array_value_idx + array_value_size + array_value_header_size;
            json.data
                .splice(array_value_idx..end_pos, value.iter().copied());

            // update parent
            let h_delta = if matches!(
                target.field_key_index,
                JsonLocationKind::ObjectProperty(_) | JsonLocationKind::DocumentRoot
            ) {
                let new_h_delta = json.write_element_header(
                    obj_value_idx,
                    ElementType::ARRAY,
                    (obj_value_size as isize + delta) as usize,
                    true,
                )?;
                new_h_delta as isize - obj_value_header_size as isize
            } else {
                0
            };

            json.update_parent_references(stack, target.delta + delta + h_delta)?;
        } else {
            let old_value_idx = target.field_value_index;
            let (JsonbHeader(_, old_value_size), old_value_header_size) =
                json.read_header(old_value_idx)?;
            let delta = value.len() as isize - (old_value_header_size + old_value_size) as isize;

            let end_pos = old_value_idx + old_value_header_size + old_value_size;

            json.data
                .splice(old_value_idx..end_pos, value.iter().copied());

            json.update_parent_references(stack, delta + target.delta)?;
        }

        Ok(())
    }
}

pub(super) struct DeleteOperation;

impl PathOperation for DeleteOperation {
    fn operation_mode(&self) -> PathOperationMode {
        PathOperationMode::ReplaceExisting
    }

    fn execute(&mut self, json: &mut Jsonb, mut stack: TraversalStack) -> Result<()> {
        if stack.is_empty() {
            bail_parse_error!("Nothing to operate on!")
        }

        let target = stack.pop().ok_or_else(|| {
            LimboError::InternalError("stack should not be empty after check".to_string())
        })?;

        // handle array
        if target.has_specific_index() {
            let array_value_idx = target.get_array_index().ok_or_else(|| {
                LimboError::InternalError("target should have array index".to_string())
            })?;

            let obj_value_idx = target.field_value_index;
            let (JsonbHeader(_, obj_value_size), obj_value_header_size) =
                json.read_header(obj_value_idx)?;
            let (JsonbHeader(_, array_value_size), array_value_header_size) =
                json.read_header(array_value_idx)?;
            let delta = 0 - (array_value_size + array_value_header_size) as isize;

            let end_pos = json.element_end(
                array_value_idx,
                &[array_value_size, array_value_header_size],
            )?;
            json.data.drain(array_value_idx..end_pos);

            let h_delta = if matches!(
                target.field_key_index,
                JsonLocationKind::ObjectProperty(_) | JsonLocationKind::DocumentRoot
            ) {
                let new_h_delta = json.write_element_header(
                    obj_value_idx,
                    ElementType::ARRAY,
                    (obj_value_size as isize + delta) as usize,
                    true,
                )?;
                new_h_delta as isize - obj_value_header_size as isize
            } else {
                0
            };
            json.update_parent_references(stack, target.delta + delta + h_delta)?;
        } else if let JsonLocationKind::ObjectProperty(key_idx) = target.field_key_index {
            let value_idx = target.field_value_index;
            let (JsonbHeader(_, value_size), value_header_size) = json.read_header(value_idx)?;
            let (JsonbHeader(_, key_size), key_header_size) = json.read_header(key_idx)?;
            let delta = 0 - (value_header_size + value_size + key_size + key_header_size) as isize;

            let end_pos = json.element_end(
                key_idx,
                &[value_header_size, value_size, key_size, key_header_size],
            )?;
            json.data.drain(key_idx..end_pos);

            json.update_parent_references(stack, delta + target.delta)?;
        } else {
            let nul = JsonbHeader::make_null().into_bytes();
            let nul_bytes = nul.as_bytes();
            json.data.clear();
            json.data.extend_from_slice(nul_bytes);
        }

        Ok(())
    }
}

impl JsonTraversalResult {
    pub fn new(field_value_index: usize, field_key_index: JsonLocationKind, delta: isize) -> Self {
        Self {
            field_value_index,
            delta,
            field_key_index,
            array_position_info: None,
        }
    }

    fn with_array_index(
        field_value_index: usize,
        field_key_index: JsonLocationKind,
        delta: isize,
        index: usize,
    ) -> Self {
        Self {
            field_value_index,
            field_key_index,
            delta,
            array_position_info: Some(ArrayPositionKind::SpecificIndex(index)),
        }
    }

    fn has_specific_index(&self) -> bool {
        matches!(
            self.array_position_info,
            Some(ArrayPositionKind::SpecificIndex(_))
        )
    }

    fn get_array_index(&self) -> Option<usize> {
        match self.array_position_info {
            Some(ArrayPositionKind::SpecificIndex(idx)) => Some(idx),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathOperationMode {
    /// Only replace values if the complete path already exists
    ReplaceExisting,

    /// Only insert values if the path doesn't exist yet
    InsertNew,

    /// Either replace existing values or create new ones as needed
    Upsert,
}

impl PathOperationMode {
    /// Returns true if this mode allows replacing existing values
    fn allows_replace(&self) -> bool {
        matches!(self, Self::ReplaceExisting | Self::Upsert)
    }

    /// Returns true if this mode allows creating new paths
    fn allows_insert(&self) -> bool {
        matches!(self, Self::InsertNew | Self::Upsert)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct JsonbHeader(ElementType, PayloadSize);

pub(crate) enum HeaderFormat {
    Inline([u8; 1]),    // Small payloads embedded directly in the header
    OneByte([u8; 2]),   // Medium payloads with 1-byte size field
    TwoBytes([u8; 3]),  // Large payloads with 2-byte size field
    FourBytes([u8; 5]), // Extra large payloads with 4-byte size field
}

impl HeaderFormat {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Inline(bytes) => bytes,
            Self::OneByte(bytes) => bytes,
            Self::TwoBytes(bytes) => bytes,
            Self::FourBytes(bytes) => bytes,
        }
    }
}

impl JsonbHeader {
    fn new(element_type: ElementType, payload_size: PayloadSize) -> Self {
        Self(element_type, payload_size)
    }

    pub(super) fn make_null() -> Self {
        Self(ElementType::NULL, 0)
    }

    fn make_obj() -> Self {
        Self(ElementType::OBJECT, 0)
    }

    pub(super) fn element_type(&self) -> ElementType {
        self.0
    }

    pub(super) fn payload_size(&self) -> PayloadSize {
        self.1
    }

    /// Reads the header at `cursor` and returns it with the header length.
    ///
    /// Every read of a JSONB document goes through here, once per element, so
    /// a valid header with the payload size in the header byte or in one more
    /// byte is decoded in each caller, with no error path. The other headers
    /// and the errors are handled by [Self::from_slice_slow].
    #[inline]
    pub(super) fn from_slice(cursor: usize, slice: &[u8]) -> Result<(Self, usize)> {
        if let Some(&header_byte) = slice.get(cursor) {
            if let Some(element_type) = ELEMENT_TYPE_BY_CODE[(header_byte & 15) as usize] {
                match header_byte >> 4 {
                    size @ 0..=11 => return Ok((Self(element_type, size as usize), 1)),
                    12 => {
                        if let Some(&size) = slice.get(cursor + 1) {
                            return Ok((Self(element_type, size as usize), 2));
                        }
                    }
                    _ => {}
                }
            }
        }
        Self::from_slice_slow(cursor, slice)
    }

    /// Decodes the header at `cursor` like [Self::from_slice], for the headers
    /// that it does not decode itself: a 2-, 4- or 8-byte payload size, or a
    /// malformed header.
    #[inline(never)]
    fn from_slice_slow(cursor: usize, slice: &[u8]) -> Result<(Self, usize)> {
        match slice.get(cursor) {
            Some(header_byte) => {
                // Extract first 4 bits (values 0-15)
                let element_type = header_byte & 15;
                if element_type > 12 {
                    bail_parse_error!("Invalid element type: {}", element_type);
                }
                // Get the last 4 bits for header_size
                let header_size = header_byte >> 4;
                let offset: usize;
                let total_size = match header_size {
                    size if size <= 11 => {
                        offset = 1;
                        size as usize
                    }

                    12 => match slice.get(cursor + 1) {
                        Some(value) => {
                            offset = 2;
                            *value as usize
                        }
                        None => bail_parse_error!("Failed to read 1-byte size"),
                    },

                    13 => match Self::get_size_bytes(slice, cursor + 1, 2) {
                        Ok(bytes) => {
                            offset = 3;
                            u16::from_be_bytes([bytes[0], bytes[1]]) as usize
                        }
                        Err(e) => return Err(e),
                    },

                    14 => match Self::get_size_bytes(slice, cursor + 1, 4) {
                        Ok(bytes) => {
                            offset = 5;
                            u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize
                        }
                        Err(e) => return Err(e),
                    },

                    // 15 = 8-byte payload size (for future expansion per SQLite spec)
                    15 => match Self::get_size_bytes(slice, cursor + 1, 8) {
                        Ok(bytes) => {
                            offset = 9;
                            u64::from_be_bytes([
                                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5],
                                bytes[6], bytes[7],
                            ]) as usize
                        }
                        Err(e) => return Err(e),
                    },

                    _ => unreachable!(),
                };

                Ok((Self(element_type.try_into()?, total_size), offset))
            }
            None => bail_parse_error!("Failed to read header byte"),
        }
    }

    pub(super) fn into_bytes(self) -> HeaderFormat {
        let (element_type, payload_size) = (self.0, self.1);

        match payload_size {
            // Small payload (fits in 4 bits)
            size if size <= 11 => {
                HeaderFormat::Inline([(element_type as u8) | ((size as u8) << 4)])
            }

            // Medium payload (fits in 1 byte)
            size if size <= 0xFF => {
                HeaderFormat::OneByte([(element_type as u8) | (SIZE_MARKER_8BIT << 4), size as u8])
            }

            // Large payload (fits in 2 bytes)
            size if size <= 0xFFFF => {
                let size_bytes = (size as u16).to_be_bytes();
                HeaderFormat::TwoBytes([
                    (element_type as u8) | (SIZE_MARKER_16BIT << 4),
                    size_bytes[0],
                    size_bytes[1],
                ])
            }

            // Extra large payload (fits in 4 bytes)
            size if size <= 0xFFFFFFFF => {
                let size_bytes = (size as u32).to_be_bytes();
                HeaderFormat::FourBytes([
                    (element_type as u8) | (SIZE_MARKER_32BIT << 4),
                    size_bytes[0],
                    size_bytes[1],
                    size_bytes[2],
                    size_bytes[3],
                ])
            }

            // Payload too large
            _ => panic!("Payload size too large for encoding"),
        }
    }

    fn get_size_bytes(slice: &[u8], start: usize, count: usize) -> Result<&[u8]> {
        match slice.get(start..start + count) {
            Some(bytes) => Ok(bytes),
            None => bail_parse_error!("Failed to read header size"),
        }
    }
}

pub struct ArrayIteratorState {
    cursor: usize,
    end: usize,
    index: usize,
}

pub struct ObjectIteratorState {
    cursor: usize,
    end: usize,
    index: usize,
}

impl ArrayIteratorState {
    pub fn position(&self) -> usize {
        self.cursor
    }
}

impl ObjectIteratorState {
    pub fn position(&self) -> usize {
        self.cursor
    }
}

type ArrayIteratorItem = (usize, ArrayIteratorState);
/// The key element of a member, in the document, its index and the state after it.
type ObjectIteratorItem<'a> = (&'a [u8], usize, ObjectIteratorState);

/// Builds the JSON text bytes for [Jsonb::normalize_for_constructor], with
/// fallible growth and the engine value size limit.
struct JsonTextBuilder {
    bytes: ValueBlob,
}

impl JsonTextBuilder {
    fn new() -> Self {
        Self {
            bytes: crate::alloc::vec![],
        }
    }

    fn push(&mut self, byte: u8) -> PResult<()> {
        self.reserve(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn extend(&mut self, bytes: &[u8]) -> PResult<()> {
        self.reserve(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn reserve(&mut self, extra: usize) -> PResult<()> {
        let new_len = self
            .bytes
            .len()
            .checked_add(extra)
            .filter(|&len| len <= crate::Value::MAX_BLOB_LENGTH as usize)
            .ok_or(PError::TooBig)?;
        if new_len > self.bytes.capacity() {
            self.bytes
                .try_reserve(extra)
                .map_err(|_| PError::OutOfMemory)?;
        }
        Ok(())
    }
}

impl Jsonb {
    pub fn empty() -> Self {
        Self {
            data: <ValueBlob as TursoAllocExt>::new(),
        }
    }

    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
    pub fn new(capacity: usize) -> std::result::Result<Self, TryReserveError> {
        Ok(Self {
            data: <ValueBlob as TursoTryWithCapacityExt>::try_with_capacity_ext(capacity)?,
        })
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn make_empty_array(size: usize) -> Result<Self> {
        let mut jsonb = Self::new(size.max(1))?;
        jsonb.write_element_header(0, ElementType::ARRAY, 0, false)?;
        Ok(jsonb)
    }

    pub(crate) fn make_empty_obj(size: usize) -> Result<Self> {
        let mut jsonb = Self::new(size.max(1))?;
        jsonb.write_element_header(0, ElementType::OBJECT, 0, false)?;
        Ok(jsonb)
    }

    pub(super) fn append_to_array_unsafe(&mut self, data: &[u8]) {
        self.data.extend_from_slice(data);
    }

    pub(crate) fn append_jsonb_to_end(&mut self, mut data: ValueBlob) {
        self.data.append(&mut data);
    }

    pub(crate) fn finalize_unsafe(
        &mut self,
        element_type: ElementType,
        binary: bool,
    ) -> Result<()> {
        let payload_size = self
            .len()
            .checked_sub(1)
            .filter(|&size| size <= u32::MAX as usize)
            .ok_or(LimboError::TooBig)?;
        let header = JsonbHeader::new(element_type, payload_size).into_bytes();
        let header_len = header.as_bytes().len();
        if binary {
            payload_size
                .checked_add(header_len)
                .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
                .ok_or(LimboError::TooBig)?;
        }
        self.write_element_header(0, element_type, payload_size, false)?;
        Ok(())
    }

    #[inline]
    fn read_header(&self, cursor: usize) -> Result<(JsonbHeader, usize)> {
        let (header, offset) = JsonbHeader::from_slice(cursor, &self.data)?;

        Ok((header, offset))
    }

    /// Offset one past the element at `cursor`, rejecting a declared size that
    /// runs past the buffer.
    ///
    /// Checked here rather than relying on validation having run: the size
    /// fields are caller-controlled, and the `header_size == 15` marker reads an
    /// 8-byte size, so the addition can overflow too.
    fn element_end(&self, cursor: usize, sizes: &[usize]) -> Result<usize> {
        let mut end = cursor;
        for size in sizes {
            end = end.checked_add(*size).ok_or(LimboError::MalformedJson)?;
        }
        if end > self.data.len() {
            return Err(LimboError::MalformedJson);
        }
        Ok(end)
    }

    pub(super) fn element_type(&self) -> Result<ElementType> {
        match self.read_header(0) {
            Ok((header, offset)) => {
                let end = offset
                    .checked_add(header.1)
                    .filter(|end| *end <= self.data.len());
                if end.is_some() {
                    Ok(header.0)
                } else {
                    Err(LimboError::MalformedJson)
                }
            }
            Err(_) => Err(LimboError::MalformedJson),
        }
    }

    pub fn to_string(&self) -> Result<String> {
        let mut result = String::with_capacity(self.data.len() * 2);
        self.serialize_value(&mut result, 0, 0, &JsonIndentation::None)?;
        Ok(result)
    }

    /// Rewrites this JSONB value as the parser makes it from its JSON text,
    /// as SQLite does for a JSONB argument to a constructor. Bytes that are
    /// not UTF-8 stay as they are, unlike [Jsonb::to_string] followed by a
    /// parse.
    pub(super) fn normalize_for_constructor(&self) -> PResult<Self> {
        let mut out = JsonTextBuilder::new();
        let mut scratch = String::new();
        self.write_json_text_bytes(&mut out, 0, 0, &mut scratch)?;
        let text = out.bytes;
        let mut result = Self::new(text.len() + PARSE_CAPACITY_SLACK)?;
        result.parse_reserved(&text)?;
        Ok(result)
    }

    fn write_json_text_bytes(
        &self,
        out: &mut JsonTextBuilder,
        cursor: usize,
        depth: usize,
        scratch: &mut String,
    ) -> PResult<usize> {
        if depth > MAX_JSON_DEPTH {
            return Err(parse_error("Too deep", cursor));
        }
        let (header, skip_header) = self
            .read_header(cursor)
            .map_err(|_| parse_error("malformed JSON", cursor))?;
        let cursor = cursor + skip_header;
        let JsonbHeader(element_type, len) = header;
        let end = cursor
            .checked_add(len)
            .ok_or_else(|| parse_error("Invalid JSONB: payload size overflow", cursor))?;
        if end > self.data.len() {
            return Err(parse_error(
                "Invalid JSONB: element extends beyond data",
                cursor,
            ));
        }
        match element_type {
            ElementType::OBJECT => {
                out.push(b'{')?;
                let mut pos = cursor;
                let mut first = true;
                while pos < end {
                    if !first {
                        out.push(b',')?;
                    }
                    first = false;
                    let (key_header, key_skip) = self
                        .read_header(pos)
                        .map_err(|_| parse_error("malformed JSON", pos))?;
                    let JsonbHeader(key_type, key_len) = key_header;
                    if !key_type.is_valid_key() {
                        return Err(parse_error("Key should be string", pos));
                    }
                    pos += key_skip;
                    pos = self.write_json_text_string_bytes(out, pos, key_len, key_type)?;
                    out.push(b':')?;
                    pos = self.write_json_text_bytes(out, pos, depth + 1, scratch)?;
                }
                out.push(b'}')?;
            }
            ElementType::ARRAY => {
                out.push(b'[')?;
                let mut pos = cursor;
                let mut first = true;
                while pos < end {
                    if !first {
                        out.push(b',')?;
                    }
                    first = false;
                    pos = self.write_json_text_bytes(out, pos, depth + 1, scratch)?;
                }
                out.push(b']')?;
            }
            ElementType::TEXT | ElementType::TEXTRAW | ElementType::TEXTJ | ElementType::TEXT5 => {
                self.write_json_text_string_bytes(out, cursor, len, element_type)?;
            }
            ElementType::INT | ElementType::INT5 | ElementType::FLOAT | ElementType::FLOAT5 => {
                if matches!(element_type, ElementType::INT | ElementType::FLOAT) {
                    let payload = &self.data[cursor..end];
                    validate_utf8(payload).ok_or_else(|| parse_error("Invalid number", cursor))?;
                    out.extend(payload)?;
                } else {
                    scratch.clear();
                    let payload = &self.data[cursor..end];
                    let hex = matches!(element_type, ElementType::INT5)
                        && payload.len() > 2
                        && (payload[..2].eq_ignore_ascii_case(b"0x")
                            || ((payload[0] == b'+' || payload[0] == b'-')
                                && payload.len() > 3
                                && payload[1..3].eq_ignore_ascii_case(b"0x")));
                    let reserve = if hex {
                        24
                    } else {
                        len.saturating_add(4).max(24)
                    };
                    if scratch.capacity() < reserve {
                        scratch
                            .try_reserve(reserve)
                            .map_err(|_| PError::OutOfMemory)?;
                    }
                    self.serialize_number(scratch, cursor, len, &element_type)
                        .map_err(|error| parse_error(&error.to_string(), cursor))?;
                    out.extend(scratch.as_bytes())?;
                }
            }
            ElementType::TRUE => out.extend(b"true")?,
            ElementType::FALSE => out.extend(b"false")?,
            ElementType::NULL => out.extend(b"null")?,
            ElementType::RESERVED1 | ElementType::RESERVED2 | ElementType::RESERVED3 => {
                return Err(parse_error("Invalid element type", cursor));
            }
        }
        Ok(end)
    }

    fn write_json_text_string_bytes(
        &self,
        out: &mut JsonTextBuilder,
        cursor: usize,
        len: usize,
        kind: ElementType,
    ) -> PResult<usize> {
        let end = cursor
            .checked_add(len)
            .ok_or_else(|| parse_error("Invalid JSONB: payload size overflow", cursor))?;
        let payload = self
            .data
            .get(cursor..end)
            .ok_or_else(|| parse_error("Invalid JSONB: string extends beyond data", cursor))?;
        out.push(b'"')?;
        const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
        match kind {
            ElementType::TEXT | ElementType::TEXTRAW | ElementType::TEXTJ => {
                let escape_quote_and_backslash = kind != ElementType::TEXTJ;
                let mut start = 0;
                for (index, &byte) in payload.iter().enumerate() {
                    let escape = match byte {
                        b'"' if escape_quote_and_backslash => Some(&b"\\\""[..]),
                        b'\\' if escape_quote_and_backslash => Some(&b"\\\\"[..]),
                        0x08 => Some(&b"\\b"[..]),
                        0x0C => Some(&b"\\f"[..]),
                        b'\n' => Some(&b"\\n"[..]),
                        b'\r' => Some(&b"\\r"[..]),
                        b'\t' => Some(&b"\\t"[..]),
                        _ => None,
                    };
                    if let Some(escape) = escape {
                        out.extend(&payload[start..index])?;
                        out.extend(escape)?;
                        start = index + 1;
                    } else if byte <= 0x1F {
                        out.extend(&payload[start..index])?;
                        out.extend(b"\\u00")?;
                        let digits = [
                            HEX_DIGITS[(byte >> 4) as usize],
                            HEX_DIGITS[(byte & 0xf) as usize],
                        ];
                        out.extend(&digits)?;
                        start = index + 1;
                    }
                }
                out.extend(&payload[start..])?;
            }
            ElementType::TEXT5 => {
                let mut i = 0;
                while i < payload.len() {
                    let byte = payload[i];
                    if is_json_ok(byte) || byte == b'\'' {
                        let start = i;
                        while i < payload.len() && (is_json_ok(payload[i]) || payload[i] == b'\'') {
                            i += 1;
                        }
                        out.extend(&payload[start..i])?;
                        continue;
                    }
                    match byte {
                        b'"' => {
                            out.extend(b"\\\"")?;
                            i += 1;
                        }
                        c if c <= 0x1F => {
                            match c {
                                0x08 => out.extend(b"\\b")?,
                                b'\t' => out.extend(b"\\t")?,
                                b'\n' => out.extend(b"\\n")?,
                                0x0C => out.extend(b"\\f")?,
                                b'\r' => out.extend(b"\\r")?,
                                _ => {
                                    out.extend(b"\\u00")?;
                                    let digits = [
                                        HEX_DIGITS[(c >> 4) as usize],
                                        HEX_DIGITS[(c & 0x0f) as usize],
                                    ];
                                    out.extend(&digits)?;
                                }
                            }
                            i += 1;
                        }
                        b'\\' => {
                            let Some(&next) = payload.get(i + 1) else {
                                return Err(parse_error("malformed JSON", cursor + i));
                            };
                            match next {
                                b'\'' => {
                                    out.push(b'\'')?;
                                    i += 2;
                                }
                                b'v' => {
                                    out.extend(b"\\u0009")?;
                                    i += 2;
                                }
                                b'x' => {
                                    if i + 3 >= payload.len() {
                                        return Err(parse_error("malformed JSON", cursor + i));
                                    }
                                    out.extend(b"\\u00")?;
                                    out.extend(&payload[i + 2..i + 4])?;
                                    i += 4;
                                }
                                b'0' => {
                                    out.extend(b"\\u0000")?;
                                    i += 2;
                                }
                                b'\r' => {
                                    if i + 2 < payload.len() && payload[i + 2] == b'\n' {
                                        i += 3;
                                    } else {
                                        i += 2;
                                    }
                                }
                                b'\n' => i += 2,
                                0xe2 => {
                                    if !matches!(
                                        payload.get(i + 2..i + 4),
                                        Some([0x80, 0xa8 | 0xa9])
                                    ) {
                                        return Err(parse_error("malformed JSON", cursor + i));
                                    }
                                    i += 4;
                                }
                                _ if next.is_ascii() => {
                                    out.extend(b"\\")?;
                                    out.push(next)?;
                                    i += 2;
                                }
                                _ => {
                                    out.extend(b"\\")?;
                                    i += 1;
                                }
                            }
                        }
                        _ => {
                            out.push(byte)?;
                            i += 1;
                        }
                    }
                }
            }
            _ => unreachable!(),
        }
        out.push(b'"')?;
        Ok(end)
    }

    /// Returns the JSON text of `element`, an element of this document.
    pub(super) fn element_to_string(&self, element: PathTarget) -> Result<String> {
        let mut result = String::with_capacity((element.end - element.start) * 2);
        self.serialize_value(&mut result, element.start, 0, &JsonIndentation::None)?;
        Ok(result)
    }

    /// The bytes of the document.
    pub fn as_bytes(&self) -> &[u8] {
        &self.data
    }

    /// Makes `element`, an element of this document, the whole document: the
    /// element moves to the start of the buffer, and the bytes after it are
    /// cut off. The buffer keeps its capacity, so this is for a caller that
    /// reads the element and then drops it.
    pub(super) fn keep_only_element(&mut self, element: PathTarget) {
        self.data.copy_within(element.start..element.end, 0);
        self.data.truncate(element.end - element.start);
    }

    pub(super) fn scalar_payload_text(&self) -> Result<Cow<'_, str>> {
        let (JsonbHeader(_, len), header_size) = self.read_header(0)?;
        // The 8-byte size format lets a crafted header declare a length
        // near usize::MAX, so the end must be computed without overflow.
        let payload_end = header_size
            .checked_add(len)
            .ok_or(LimboError::MalformedJson)?;
        let payload = self
            .data
            .get(header_size..payload_end)
            .ok_or(LimboError::MalformedJson)?;
        Ok(utf8_lossy(payload))
    }

    /// Returns the payload of the element at the start of the document, or
    /// None when its header is malformed or the payload runs past the end.
    pub(super) fn scalar_payload(&self) -> Option<&[u8]> {
        scalar_payload(&self.data)
    }

    pub fn to_string_pretty(&self, indentation: Option<&str>) -> Result<String> {
        let mut result = String::with_capacity(self.data.len() * 2);
        let ind = if let Some(ind) = indentation {
            JsonIndentation::Indentation(Cow::Borrowed(ind))
        } else {
            JsonIndentation::Indentation(Cow::Borrowed("    "))
        };
        self.serialize_value(&mut result, 0, 0, &ind)?;
        Ok(result)
    }

    /// Writes the JSON text of the element at `cursor` to `string`, and
    /// returns the position after the element. The function is inlined into
    /// its callers: serialize_object and serialize_array call it for each
    /// element, and a call saved and restored six registers each time, also
    /// for an element as small as a number.
    #[inline(always)]
    fn serialize_value(
        &self,
        string: &mut String,
        cursor: usize,
        depth: usize,
        delimiter: &JsonIndentation,
    ) -> Result<usize> {
        // Serialization recurses once per nesting level, so without this the
        // stack depth is bounded only by the size of the document, and a
        // deeply nested blob aborts the process instead of raising an error.
        if depth > MAX_JSON_DEPTH {
            bail_parse_error!("Too deep");
        }

        let (header, skip_header) = self.read_header(cursor)?;

        let cursor = cursor + skip_header;
        let current_cursor = match header {
            JsonbHeader(ElementType::OBJECT, len) => {
                self.serialize_object(string, cursor, len, depth, delimiter)?
            }
            JsonbHeader(ElementType::ARRAY, len) => {
                self.serialize_array(string, cursor, len, depth, delimiter)?
            }
            JsonbHeader(ElementType::TEXT, len)
            | JsonbHeader(ElementType::TEXTRAW, len)
            | JsonbHeader(ElementType::TEXTJ, len)
            | JsonbHeader(ElementType::TEXT5, len) => {
                self.serialize_string(string, cursor, len, &header.0, true)?
            }
            JsonbHeader(ElementType::INT, len)
            | JsonbHeader(ElementType::INT5, len)
            | JsonbHeader(ElementType::FLOAT, len)
            | JsonbHeader(ElementType::FLOAT5, len) => {
                self.serialize_number(string, cursor, len, &header.0)?
            }

            JsonbHeader(ElementType::TRUE, _) => self.serialize_boolean(string, cursor, true),
            JsonbHeader(ElementType::FALSE, _) => self.serialize_boolean(string, cursor, false),
            JsonbHeader(ElementType::NULL, _) => self.serialize_null(string, cursor),
            JsonbHeader(_, _) => {
                unreachable!();
            }
        };
        Ok(current_cursor)
    }

    fn serialize_object(
        &self,
        string: &mut String,
        cursor: usize,
        len: usize,
        mut depth: usize,
        indent: &JsonIndentation,
    ) -> Result<usize> {
        let end_cursor = cursor
            .checked_add(len)
            .ok_or_else(|| LimboError::ParseError("Invalid JSONB: payload size overflow".into()))?;
        let mut current_cursor = cursor;
        depth += 1;
        string.push('{');
        if current_cursor == end_cursor {
            string.push('}');
            return Ok(current_cursor);
        }
        if indent.is_pretty() {
            string.push('\n');
        };
        while current_cursor < end_cursor {
            let (key_header, key_header_offset) = self.read_header(current_cursor)?;
            current_cursor += key_header_offset;
            let JsonbHeader(element_type, len) = key_header;
            if let JsonIndentation::Indentation(value) = indent {
                for _ in 0..depth {
                    string.push_str(value);
                }
            };
            current_cursor = self.serialize_key(string, current_cursor, len, element_type)?;

            string.push(':');
            if indent.is_pretty() {
                string.push(' ');
            }
            current_cursor = self.serialize_value(string, current_cursor, depth, indent)?;
            if current_cursor < end_cursor {
                string.push(',');
            }

            if indent.is_pretty() {
                string.push('\n');
            };
        }
        if let JsonIndentation::Indentation(value) = indent {
            for _ in 0..depth - 1 {
                string.push_str(value);
            }
        };
        string.push('}');

        Ok(current_cursor)
    }

    fn serialize_array(
        &self,
        string: &mut String,
        cursor: usize,
        len: usize,
        mut depth: usize,
        indent: &JsonIndentation,
    ) -> Result<usize> {
        let end_cursor = cursor
            .checked_add(len)
            .ok_or_else(|| LimboError::ParseError("Invalid JSONB: payload size overflow".into()))?;
        let mut current_cursor = cursor;
        depth += 1;
        string.push('[');
        if current_cursor == end_cursor {
            string.push(']');
            return Ok(current_cursor);
        }
        if indent.is_pretty() {
            string.push('\n');
        };
        while current_cursor < end_cursor {
            if let JsonIndentation::Indentation(value) = indent {
                for _ in 0..depth {
                    string.push_str(value);
                }
            };
            current_cursor = self.serialize_value(string, current_cursor, depth, indent)?;
            if current_cursor < end_cursor {
                string.push(',');
            }
            if indent.is_pretty() {
                string.push('\n');
            };
        }
        if let JsonIndentation::Indentation(value) = indent {
            for _ in 0..depth - 1 {
                string.push_str(value);
            }
        };
        string.push(']');

        Ok(current_cursor)
    }

    /// Writes the object key of type `element_type` with the `len`-byte
    /// payload at `cursor`, with [Self::serialize_string]. Most keys are TEXT
    /// and ASCII with no byte to escape, and this copy of the fast path of
    /// [Self::serialize_string] for them can be inlined into the object loop,
    /// without the call.
    #[inline]
    fn serialize_key(
        &self,
        string: &mut String,
        cursor: usize,
        len: usize,
        element_type: ElementType,
    ) -> Result<usize> {
        match element_type {
            ElementType::TEXT => {
                let payload = cursor
                    .checked_add(len)
                    .and_then(|end| self.data.get(cursor..end));
                if let Some(text) = payload
                    .and_then(validate_utf8)
                    .filter(|text| !text.bytes().any(|b| ESCAPED_IN_TEXT[b as usize]))
                {
                    string.push('"');
                    string.push_str(text);
                    string.push('"');
                    return Ok(cursor + len);
                }
                self.serialize_string(string, cursor, len, &element_type, true)
            }
            ElementType::TEXTRAW | ElementType::TEXTJ | ElementType::TEXT5 => {
                self.serialize_string(string, cursor, len, &element_type, true)
            }
            _ => Err(LimboError::MalformedJson),
        }
    }

    /// Writes the JSON text of the string element with the payload at
    /// `cursor` to `string`. The function is inlined into its callers, which
    /// call it for each key and each string value: a call saved and restored
    /// six registers each time.
    #[inline(always)]
    fn serialize_string(
        &self,
        string: &mut String,
        cursor: usize,
        len: usize,
        kind: &ElementType,
        quote: bool,
    ) -> Result<usize> {
        let end_cursor = cursor
            .checked_add(len)
            .ok_or_else(|| LimboError::ParseError("Invalid JSONB: payload size overflow".into()))?;
        if end_cursor > self.data.len() {
            bail_parse_error!("Invalid JSONB: string extends beyond data");
        }
        let word_slice = &self.data[cursor..end_cursor];
        if quote {
            string.push('"');
        }

        match kind {
            ElementType::TEXT | ElementType::TEXTRAW | ElementType::TEXTJ => {
                // A TEXTJ payload holds its quotes and backslashes as escapes
                // already, so only its control characters are escaped.
                let escape_quote_and_backslash = *kind != ElementType::TEXTJ;
                match validate_utf8(word_slice) {
                    // The bytes after the payload in the document let the scan
                    // test 16 bytes at a time also for a short string.
                    Some(text) => push_escaped_text(
                        string,
                        text,
                        &self.data[cursor..],
                        escape_quote_and_backslash,
                    ),
                    None => {
                        let text = String::from_utf8_lossy(word_slice);
                        push_escaped_text(
                            string,
                            &text,
                            text.as_bytes(),
                            escape_quote_and_backslash,
                        );
                    }
                }
            }

            // We have to escape some JSON5 escape sequences
            ElementType::TEXT5 => {
                let mut i = 0;
                while i < word_slice.len() {
                    let ch = word_slice[i];

                    // Handle normal characters that don't need escaping
                    if is_json_ok(ch) || ch == b'\'' {
                        string.push(ch as char);
                        i += 1;
                        continue;
                    }

                    // Handle special cases
                    match ch {
                        // Double quotes need escaping
                        b'"' => {
                            string.push_str("\\\"");
                            i += 1;
                        }

                        // Control characters (0x00-0x1F)
                        ch if ch <= 0x1F => {
                            match ch {
                                // \b
                                0x08 => string.push_str("\\b"),
                                b'\t' => string.push_str("\\t"),
                                b'\n' => string.push_str("\\n"),
                                // \f
                                0x0C => string.push_str("\\f"),
                                b'\r' => string.push_str("\\r"),
                                _ => {
                                    // Format as \u00XX
                                    let hex = format!("\\u{ch:04x}");
                                    string.push_str(&hex);
                                }
                            }
                            i += 1;
                        }

                        // Handle escape sequences
                        b'\\' => {
                            let Some(&next_ch) = word_slice.get(i + 1) else {
                                return Err(LimboError::MalformedJson);
                            };
                            match next_ch {
                                // Single quote
                                b'\'' => {
                                    string.push('\'');
                                    i += 2;
                                }

                                // Vertical tab. SQLite (through 3.51.1)
                                // renders it with the escape for
                                // horizontal tab, and we are
                                // bug-compatible with that; extraction
                                // decodes the stored \v directly and
                                // still yields the real 0x0B byte.
                                b'v' => {
                                    string.push_str("\\u0009");
                                    i += 2;
                                }

                                // Hex escapes like \x27
                                b'x' => {
                                    if i + 3 >= word_slice.len() {
                                        return Err(LimboError::MalformedJson);
                                    }
                                    string.push_str("\\u00");
                                    string.push(word_slice[i + 2] as char);
                                    string.push(word_slice[i + 3] as char);
                                    i += 4;
                                }

                                // Null character
                                b'0' => {
                                    string.push_str("\\u0000");
                                    i += 2;
                                }

                                // CR line continuation
                                b'\r' => {
                                    if i + 2 < word_slice.len() && word_slice[i + 2] == b'\n' {
                                        i += 3; // Skip CRLF
                                    } else {
                                        i += 2; // Skip CR
                                    }
                                }

                                // LF line continuation
                                b'\n' => {
                                    i += 2;
                                }

                                // Unicode line separators (U+2028 and U+2029)
                                0xe2 => {
                                    if !matches!(
                                        word_slice.get(i + 2..i + 4),
                                        Some([0x80, 0xa8 | 0xa9])
                                    ) {
                                        return Err(LimboError::MalformedJson);
                                    }
                                    i += 4;
                                }

                                // All other escapes pass through. A
                                // non-ASCII character after the backslash
                                // is decoded by the default case below.
                                _ if next_ch.is_ascii() => {
                                    string.push('\\');
                                    string.push(next_ch as char);
                                    i += 2;
                                }
                                _ => {
                                    string.push('\\');
                                    i += 1;
                                }
                            }
                        }

                        // Default case - just push the character. `ch` may be the
                        // lead byte of a multi-byte UTF-8 sequence (e.g. non-ASCII
                        // letters), so decode the whole sequence rather than
                        // casting a single byte to `char`, which mangles it.
                        _ => {
                            let seq_len = utf8_sequence_len(ch);
                            let end = (i + seq_len).min(word_slice.len());
                            match std::str::from_utf8(&word_slice[i..end]) {
                                Ok(s) => {
                                    string.push_str(s);
                                    i = end;
                                }
                                Err(e) => {
                                    string.push(char::REPLACEMENT_CHARACTER);
                                    i += e.error_len().unwrap_or(end - i);
                                }
                            }
                        }
                    }
                }
            }

            _ => {
                unreachable!()
            }
        }
        if quote {
            string.push('"');
        }

        Ok(end_cursor)
    }

    fn serialize_number(
        &self,
        string: &mut String,
        cursor: usize,
        len: usize,
        kind: &ElementType,
    ) -> Result<usize> {
        let current_cursor = cursor
            .checked_add(len)
            .ok_or_else(|| LimboError::ParseError("Invalid JSONB: payload size overflow".into()))?;
        if current_cursor > self.data.len() {
            bail_parse_error!("Invalid JSONB: number extends beyond data");
        }
        let num_slice = validate_utf8(&self.data[cursor..current_cursor])
            .ok_or_else(|| LimboError::ParseError("Failed to parse integer".to_string()))?;

        match kind {
            ElementType::INT | ElementType::FLOAT => {
                string.push_str(num_slice);
            }
            ElementType::INT5 => {
                self.serialize_int5(string, num_slice)?;
            }
            ElementType::FLOAT5 => {
                self.serialize_float5(string, num_slice)?;
            }
            _ => unreachable!(),
        }
        Ok(current_cursor)
    }

    fn serialize_int5(&self, string: &mut String, hex_str: &str) -> Result<()> {
        // Check if number is hex using byte-level operations to handle non-ASCII safely
        let bytes = hex_str.as_bytes();
        let starts_with_0x = bytes
            .get(..2)
            .is_some_and(|b| b.eq_ignore_ascii_case(b"0x"));
        let has_sign_prefix = matches!(bytes.first(), Some(b'-' | b'+'));
        let starts_with_sign_0x = has_sign_prefix
            && bytes
                .get(1..3)
                .is_some_and(|b| b.eq_ignore_ascii_case(b"0x"));
        let is_hex = bytes.len() > 2 && (starts_with_0x || starts_with_sign_0x);

        if is_hex {
            // The prefix is ASCII, so these byte indices are valid char boundaries
            let (sign, hex_part) = if bytes.starts_with(b"-0x") || bytes.starts_with(b"-0X") {
                ("-", &hex_str[3..])
            } else if bytes.starts_with(b"+0x") || bytes.starts_with(b"+0X") {
                ("", &hex_str[3..])
            } else {
                ("", &hex_str[2..])
            };

            // Add sign
            string.push_str(sign);

            let mut value = 0u64;

            for ch in hex_part.chars() {
                if !ch.is_ascii_hexdigit() {
                    bail_parse_error!("Failed to parse hex digit: {}", hex_part);
                }

                if (value >> 60) != 0 {
                    string.push_str("9.0e999");
                    return Ok(());
                }

                value = value * 16 + ch.to_digit(16).unwrap_or(0) as u64;
            }
            write!(string, "{value}")
                .map_err(|_| LimboError::ParseError("Error writing string to json!".to_string()))?;
        } else if !hex_str.is_empty() && hex_str.bytes().all(|b| b.is_ascii_digit()) {
            // Plain unsigned integer - output as-is
            string.push_str(hex_str);
        } else if hex_str.len() > 1
            && hex_str.starts_with(['+', '-'])
            && hex_str.bytes().skip(1).all(|b| b.is_ascii_digit())
        {
            // Signed integer with at least one digit after sign - output as-is
            string.push_str(hex_str);
        } else {
            return Err(LimboError::MalformedJson);
        }

        Ok(())
    }

    fn serialize_float5(&self, string: &mut String, float_str: &str) -> Result<()> {
        if float_str.len() < 2 {
            bail_parse_error!("Integer is less then 2 chars: {}", float_str);
        }
        match float_str {
            val if val.starts_with("-.") => {
                string.push_str("-0.");
                string.push_str(&val[2..]);
            }
            val if val.starts_with("+.") => {
                string.push_str("0.");
                string.push_str(&val[2..]);
            }
            val if val.starts_with(".") => {
                string.push_str("0.");
                string.push_str(&val[1..]);
            }
            val if val
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-') =>
            {
                match val.find('.') {
                    Some(dot)
                        if matches!(val[dot + 1..].chars().next(), None | Some('e' | 'E')) =>
                    {
                        string.push_str(&val[..=dot]);
                        string.push('0');
                        string.push_str(&val[dot + 1..]);
                    }
                    _ => string.push_str(val),
                }
            }
            _ => bail_parse_error!("Unable to serialize float5: {}", float_str),
        }

        Ok(())
    }

    fn serialize_boolean(&self, string: &mut String, cursor: usize, val: bool) -> usize {
        if val {
            string.push_str("true");
        } else {
            string.push_str("false");
        }

        cursor
    }

    fn serialize_null(&self, string: &mut String, cursor: usize) -> usize {
        string.push_str("null");
        cursor
    }

    /// Parses the JSON value at `pos` and returns the position after it. The
    /// function is inlined into its callers: deserialize_obj and
    /// deserialize_array call it for each element, and a call saved and
    /// restored six registers each time.
    #[inline(always)]
    fn deserialize_value(
        &mut self,
        input: &[u8],
        value_start: usize,
        mut pos: usize,
        depth: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        if depth > MAX_JSON_DEPTH {
            return Err(parse_error("Too deep", pos));
        }

        if pos >= input.len() {
            return Err(parse_error("Unexpected end of input", value_start));
        }

        match input[pos] {
            b'{' => {
                pos += 1; // consume '{'
                pos = self.deserialize_obj(input, pos, depth + 1, info)?;
            }
            b'[' => {
                pos += 1; // consume '['
                pos = self.deserialize_array(input, pos, depth + 1, info)?;
            }
            b't' => {
                pos = self.deserialize_true(input, pos)?;
            }
            b'f' => {
                pos = self.deserialize_false(input, pos)?;
            }
            b'n' | b'N' => {
                pos = self.deserialize_null_or_nan(input, pos, info)?;
            }
            b'"' => {
                pos = self.deserialize_double_quoted(input, pos, info)?;
            }
            b'\'' => {
                pos = self.deserialize_string(input, pos, info)?;
            }
            c if c.is_ascii_digit()
                || c == b'-'
                || c == b'+'
                || c == b'.'
                || c.eq_ignore_ascii_case(&b'i') =>
            {
                pos = self.deserialize_number(input, pos, info)?;
            }
            b'}' | b']' | b',' | b':' if depth > 0 => {
                return Err(parse_error("Missing value", value_start));
            }
            _ => {
                return Err(parse_error("Unexpected character", pos));
            }
        }

        Ok(pos)
    }

    fn deserialize_obj(
        &mut self,
        input: &[u8],
        mut pos: usize,
        depth: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        if depth > MAX_JSON_DEPTH {
            return Err(parse_error("Too deep", pos));
        }
        if self.data.capacity() - self.data.len() < 50 {
            self.data.reserve(self.data.capacity());
        }
        if pos >= input.len() {
            return Err(parse_error("Unexpected end of input", pos));
        }

        let header_pos = self
            .start_container(ElementType::OBJECT, input.len() - pos)
            .map_err(|_| parse_error("Failed to write header", pos))?;
        let mut first = true;

        loop {
            let key_start = pos;
            pos = skip_whitespace_tracking(input, pos, info);
            if pos >= input.len() {
                return Err(parse_error("Unexpected end of input", pos));
            }
            let c = input[pos];
            if c == b'}' {
                if !first {
                    info.has_json5 = true;
                }
                break;
            }
            if c == b'"' {
                pos = self.deserialize_double_quoted(input, pos, info)?;
            } else if c == b'\'' || c == b'\\' || is_json5_id_char(c, true) {
                pos = self.deserialize_string(input, pos, info)?;
            } else if matches!(c, b']' | b',' | b':') {
                return Err(parse_error("Missing object key", pos));
            } else {
                self.deserialize_value(input, key_start, pos, depth + 1, info)?;
                return Err(parse_error("Object key must be a string", key_start));
            }

            pos = skip_whitespace_tracking(input, pos, info);
            if pos >= input.len() || input[pos] != b':' {
                self.deserialize_value(input, pos, pos, depth + 1, info)?;
                return Err(parse_error("Expected : after object key", pos));
            }
            pos += 1; // consume ':'

            let value_start = pos;
            pos = skip_whitespace_tracking(input, pos, info);
            pos = self.deserialize_value(input, value_start, pos, depth + 1, info)?;
            first = false;

            pos = skip_whitespace_tracking(input, pos, info);
            if pos >= input.len() {
                return Err(parse_error("Unexpected end of input", pos));
            }
            match input[pos] {
                b',' => pos += 1,
                b'}' => break,
                _ => {
                    return Err(parse_error("Should be , or }", pos));
                }
            }
        }

        pos += 1; // consume '}'
        self.finish_container(header_pos, ElementType::OBJECT)
            .map_err(|_| parse_error("Failed to write header", pos))?;
        Ok(pos)
    }

    fn deserialize_array(
        &mut self,
        input: &[u8],
        mut pos: usize,
        depth: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        if depth > MAX_JSON_DEPTH {
            return Err(parse_error("Too deep", pos));
        }

        let header_pos = self
            .start_container(ElementType::ARRAY, input.len() - pos)
            .map_err(|_| parse_error("Failed to write header", pos))?;
        let mut first = true;

        loop {
            let element_start = pos;
            pos = skip_whitespace_tracking(input, pos, info);
            if pos < input.len() && input[pos] == b']' {
                if !first {
                    info.has_json5 = true;
                }
                break;
            }
            pos = self.deserialize_value(input, element_start, pos, depth + 1, info)?;
            first = false;

            pos = skip_whitespace_tracking(input, pos, info);
            if pos >= input.len() {
                return Err(parse_error("Unexpected end of input", pos));
            }
            match input[pos] {
                b',' => pos += 1,
                b']' => break,
                _ => {
                    return Err(parse_error("Should be , or ]", pos));
                }
            }
        }

        pos += 1; // consume ']'
        self.finish_container(header_pos, ElementType::ARRAY)
            .map_err(|_| parse_error("Failed to write header", pos))?;
        Ok(pos)
    }

    /// Starts a container element at the end of the document: writes a 2-byte
    /// header with no size and returns its offset. [Self::finish_container]
    /// writes the real header when the payload is complete.
    ///
    /// A payload of 12 to 255 bytes has a 2-byte header, and most containers
    /// have a payload of that size. For them, the payload does not move when
    /// the real header is written, as it does after a 1-byte placeholder.
    ///
    /// `remaining` is the number of input bytes after the opening bracket. The
    /// parser reserves the input length and pushes the payload bytes with no
    /// check of the capacity, because each payload byte comes from one input
    /// byte. The placeholder uses one byte more than the bracket, so it takes
    /// the space of a payload byte, and a push of the payload can then grow the
    /// buffer. That allocation cannot report a failure, and the process aborts
    /// when it fails. For this reason, the function reserves space for all the
    /// remaining input bytes after the placeholder, and for the header that a
    /// number writes before its digits.
    ///
    /// The function is inlined always: when the compiler chose not to inline
    /// it into the recursive parser, the parser got slower by about 2%.
    #[inline(always)]
    fn start_container(&mut self, element_type: ElementType, remaining: usize) -> Result<usize> {
        let header_pos = self.len();
        self.data.try_reserve(remaining + 3)?;
        self.data.push(element_type as u8 | (SIZE_MARKER_8BIT << 4));
        self.data.push(0);
        Ok(header_pos)
    }

    /// Writes the header of the container that [Self::start_container] started
    /// at `header_pos`, for the payload after the 2-byte placeholder. When the
    /// header is not 2 bytes, the payload moves to follow it. The result is
    /// the same as a header written for the payload size in the first place.
    ///
    /// A payload of 12 to 255 bytes, the common case, keeps the 2-byte header
    /// of the placeholder, so only its size byte changes. This case is inlined
    /// into the parser, without a call that saves and restores six registers.
    #[inline(always)]
    fn finish_container(&mut self, header_pos: usize, element_type: ElementType) -> Result<()> {
        let payload_size = self.len() - (header_pos + 2);
        if (12..=0xFF).contains(&payload_size) {
            self.data[header_pos + 1] = payload_size as u8;
            return Ok(());
        }
        self.finish_container_with_other_header(header_pos, element_type)
    }

    /// [Self::finish_container] for a payload that does not have a header of
    /// 2 bytes: the payload moves to follow the header.
    #[inline(never)]
    fn finish_container_with_other_header(
        &mut self,
        header_pos: usize,
        element_type: ElementType,
    ) -> Result<()> {
        let payload_start = header_pos + 2;
        let payload_end = self.len();
        let header = JsonbHeader::new(element_type, payload_end - payload_start).into_bytes();
        let header = header.as_bytes();
        match header.len() {
            1 => {
                self.data
                    .copy_within(payload_start..payload_end, header_pos + 1);
                self.data.truncate(payload_end - 1);
            }
            2 => {}
            header_len => {
                let extra = header_len - 2;
                self.data.try_reserve(extra)?;
                self.data.resize(payload_end + extra, 0);
                self.data
                    .copy_within(payload_start..payload_end, payload_start + extra);
            }
        }
        self.data[header_pos..header_pos + header.len()].copy_from_slice(header);
        Ok(())
    }

    fn deserialize_string(
        &mut self,
        input: &[u8],
        mut pos: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        if pos >= input.len() {
            return Err(PError::Message {
                msg: "Unexpected end of input".to_string(),
                location: Some(pos),
            });
        }

        let string_start = self.len();
        let quote = input[pos];
        if quote != b'"' {
            // Only double-quoted strings are plain JSON. Anything else
            // here is a single-quoted string or an unquoted object key,
            // both of which are JSON5 syntax.
            info.has_json5 = true;
        }
        pos += 1; // consume quote

        if quote != b'"' && quote != b'\'' {
            return self.deserialize_unquoted_key(input, pos, string_start, quote);
        }

        // A string with no escape and no control character ends at the first
        // quote, and its payload is the bytes before the quote.
        let rest = &input[pos..];
        let len = plain_part_len(rest, quote);
        if rest.get(len) == Some(&quote) {
            let end_pos = pos + len;
            let header_pos = self.data.len();

            // A single-quoted string with a raw double quote in its payload
            // is TEXT5, as SQLite writes it: only TEXT5 payloads hold a raw
            // double quote, because the other element types escape it.
            let element_type = if quote == b'\'' && rest[..len].contains(&b'"') {
                ElementType::TEXT5
            } else {
                ElementType::TEXT
            };

            // Write header and content. Short TEXT payloads have their
            // header in TEXT_HEADERS; everything else goes through
            // write_element_header.
            let text_header = if element_type == ElementType::TEXT {
                TEXT_HEADERS.get(len).copied()
            } else {
                None
            };
            if let Some(header) = text_header {
                self.data.push(header);
            } else {
                self.write_element_header(header_pos, element_type, len, false)
                    .map_err(|_| PError::Message {
                        msg: "Failed to write header".to_string(),
                        location: Some(pos),
                    })?;
            }

            self.data.extend_from_slice(&rest[..len]);
            return Ok(end_pos + 1); // Skip past closing quote
        }

        self.deserialize_string_with_escapes(input, pos, pos + len, string_start, quote, info)
    }

    /// Parses the double-quoted string at `pos`, an object key or a value,
    /// as [Self::deserialize_string] does. Most strings are plain and shorter
    /// than 256 bytes, and this copy of its fast path for them is inlined into
    /// the parser, without the call. A string of 12 to 255 bytes gets the
    /// 2-byte header that [Self::write_element_header] writes for it.
    #[inline(always)]
    fn deserialize_double_quoted(
        &mut self,
        input: &[u8],
        pos: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        if let Some(rest) = input.get(pos + 1..) {
            let len = plain_part_len(rest, b'"');
            if rest.get(len) == Some(&b'"') {
                if let Some(&header) = TEXT_HEADERS.get(len) {
                    self.data.push(header);
                } else if len <= 0xFF {
                    self.data
                        .push(ElementType::TEXT as u8 | (SIZE_MARKER_8BIT << 4));
                    self.data.push(len as u8);
                } else {
                    return self.deserialize_string(input, pos, info);
                }
                self.data.extend_from_slice(&rest[..len]);
                return Ok(pos + len + 2);
            }
        }
        self.deserialize_string(input, pos, info)
    }

    /// Parses the rest of a quoted string that [Self::deserialize_string]
    /// cannot copy as it is: a string with an escape or a control character,
    /// or an unclosed string. `start` is the offset after `quote`, `special` is
    /// the offset of the first byte that ends the plain part of the string, and
    /// `string_start` is the offset of the element in the document.
    ///
    /// The payload of the element is the input between the quotes, because
    /// JSONB keeps the escapes as they are. Thus the function checks the
    /// escapes and finds the end of the string first, and then writes the
    /// header and copies the payload once.
    ///
    /// This is a separate function so that the loop of the plain case in
    /// [Self::deserialize_string] has few live values.
    #[inline(never)]
    fn deserialize_string_with_escapes(
        &mut self,
        input: &[u8],
        start: usize,
        special: usize,
        string_start: usize,
        quote: u8,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        let mut element_type = ElementType::TEXT;
        let mut plain_start = start;
        let mut pos = special;
        loop {
            // Each plain part excludes the escape before it, so a double
            // quote here is always raw and requires TEXT5.
            if quote == b'\''
                && element_type != ElementType::TEXT5
                && input[plain_start..pos].contains(&b'"')
            {
                element_type = ElementType::TEXT5;
            }
            let Some(&c) = input.get(pos) else {
                return Err(parse_error("Unexpected end of input", input.len()));
            };
            if c == quote {
                break;
            }
            if c == b'\\' {
                let esc_pos = pos + 1;
                let Some(&esc) = input.get(esc_pos) else {
                    return Err(parse_error("Unexpected end of input", esc_pos));
                };
                pos = esc_pos + 1;
                // A standard escape upgrades plain TEXT to TEXTJ but never
                // demotes TEXT5: earlier JSON5 syntax keeps the string JSON5.
                match esc {
                    b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'"' | b'/' => {
                        if element_type == ElementType::TEXT {
                            element_type = ElementType::TEXTJ;
                        }
                    }
                    b'u' => {
                        let Some(digits) = input.get(pos..pos + 4) else {
                            return Err(parse_error("Incomplete unicode escape sequence", esc_pos));
                        };
                        if !digits.iter().all(|&h| is_hex_digit(h)) {
                            return Err(parse_error("Invalid unicode escape sequence", esc_pos));
                        }
                        pos += 4;
                        if element_type == ElementType::TEXT {
                            element_type = ElementType::TEXTJ;
                        }
                    }
                    // JSON5 extensions
                    b'\n' | b'\'' | b'v' => element_type = ElementType::TEXT5,
                    b'\r' => {
                        // Line continuation; a following LF is part of it, so
                        // \<CR><LF> counts as one line terminator.
                        if input.get(pos) == Some(&b'\n') {
                            pos += 1;
                        }
                        element_type = ElementType::TEXT5;
                    }
                    // Line continuation with U+2028 or U+2029
                    0xe2 if input.get(pos) == Some(&0x80)
                        && matches!(input.get(pos + 1), Some(0xa8 | 0xa9)) =>
                    {
                        pos += 2;
                        element_type = ElementType::TEXT5;
                    }
                    b'0' if !input.get(pos).is_some_and(u8::is_ascii_digit) => {
                        element_type = ElementType::TEXT5;
                    }
                    b'x' => {
                        let Some(digits) = input.get(pos..pos + 2) else {
                            return Err(parse_error("Incomplete hex escape sequence", esc_pos));
                        };
                        if !digits.iter().all(|&h| is_hex_digit(h)) {
                            return Err(parse_error("Invalid hex escape sequence", esc_pos));
                        }
                        pos += 2;
                        element_type = ElementType::TEXT5;
                    }
                    _ => return Err(parse_error("Invalid escape sequence", esc_pos)),
                }
            } else {
                // A control character, which JSON5 allows in a string.
                element_type = ElementType::TEXT5;
                pos += 1;
            }
            plain_start = pos;
            pos += plain_part_len(&input[pos..], quote);
        }

        if matches!(element_type, ElementType::TEXT5) {
            info.has_json5 = true;
        }
        self.write_element_header(string_start, element_type, pos - start, false)
            .map_err(|_| parse_error("Failed to write header", pos))?;
        self.data.extend_from_slice(&input[start..pos]);
        Ok(pos + 1) // Skip past closing quote
    }

    /// Parses an unquoted JSON5 object key, whose first byte is `first`. `pos`
    /// is the offset after `first`, and `string_start` is the offset of the
    /// element in the document.
    #[inline(never)]
    fn deserialize_unquoted_key(
        &mut self,
        input: &[u8],
        mut pos: usize,
        string_start: usize,
        first: u8,
    ) -> PResult<usize> {
        let mut len = 0;

        // Write placeholder header to be updated later
        self.write_element_header(string_start, ElementType::TEXT, 0, false)
            .map_err(|_| parse_error("Failed to write header", pos))?;

        let mut element_type = ElementType::TEXT;

        if first == b'\\' && input.get(pos) == Some(&b'u') {
            // The key starts with a \uXXXX escape, which SQLite accepts no
            // matter what it decodes to. Rewind one byte so the loop below
            // reads it.
            pos -= 1;
        } else if !is_json5_id_char(first, true) {
            return Err(parse_error(
                "Invalid character in unquoted object key",
                pos - 1,
            ));
        } else {
            self.data.push(first);
            len += 1;
        }

        if len > 0 && pos < input.len() && input[pos] == b':' {
            self.write_element_header(string_start, element_type, len, false)
                .map_err(|_| parse_error("Failed to write header", pos))?;
            return Ok(pos);
        }

        if pos >= input.len() {
            return Err(parse_error("Unexpected end of input", pos));
        }

        while pos < input.len() && is_unquoted_key_char(input, pos) {
            if input[pos] == b'\\' {
                // is_unquoted_key_char accepts a backslash only before u and
                // four hex digits.
                self.data.extend_from_slice(&input[pos..pos + 6]);
                len += 6;
                pos += 6;
                element_type = ElementType::TEXTJ;
            } else {
                self.data.push(input[pos]);
                len += 1;
                pos += 1;
            }
        }

        // Write final header with correct type and size
        self.write_element_header(string_start, element_type, len, false)
            .map_err(|_| parse_error("Failed to write header", pos))?;

        Ok(pos)
    }

    fn deserialize_number(
        &mut self,
        input: &[u8],
        mut pos: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        let num_start = self.len();
        let text_start = pos;
        let mut len = 0;
        let mut is_float = false;
        let mut is_json5 = false;
        let mut has_digit = false;
        let mut seen_dot = false;
        let mut in_exponent = false;

        // Write placeholder header
        self.write_element_header(num_start, ElementType::INT, 0, false)
            .map_err(|_| PError::Message {
                msg: "Failed to write header".to_string(),
                location: Some(pos),
            })?;

        // Handle sign
        if pos < input.len() && (input[pos] == b'-' || input[pos] == b'+') {
            if input[pos] == b'+' {
                is_json5 = true;
                pos += 1;
            } else {
                self.data.push(input[pos]);
                pos += 1;
                len += 1;
            }
        }

        // Handle JSON5 float starting with dot
        if pos < input.len() && input[pos] == b'.' {
            is_json5 = true;
            is_float = true;
            // Even JSON5 needs a digit right after a leading dot.
            // SQLite reports a bare dot at the dot itself and a
            // signed one just after the dot.
            if pos + 1 >= input.len() || !input[pos + 1].is_ascii_digit() {
                return Err(PError::Message {
                    msg: "Not a digit".to_string(),
                    location: Some(if text_start == pos { pos } else { pos + 1 }),
                });
            }
        }

        // Check for hex (JSON5)
        if pos < input.len() && input[pos] == b'0' && pos + 1 < input.len() {
            self.data.push(input[pos]);
            pos += 1;
            len += 1;
            has_digit = true;

            if pos + 1 < input.len()
                && (input[pos] == b'x' || input[pos] == b'X')
                && is_hex_digit(input[pos + 1])
            {
                // Hexadecimal number
                self.data.push(input[pos]);
                pos += 1;
                len += 1;

                while pos < input.len() && is_hex_digit(input[pos]) {
                    self.data.push(input[pos]);
                    pos += 1;
                    len += 1;
                }

                info.has_json5 = true;
                self.write_element_header(num_start, ElementType::INT5, len, false)
                    .map_err(|_| PError::Message {
                        msg: "Unexpected input after json".to_string(),
                        location: Some(pos),
                    })?;
                return Ok(pos);
            } else if pos < input.len() && input[pos].is_ascii_digit() {
                // Leading zero followed by digit is not allowed in standard JSON
                return Err(PError::Message {
                    msg: "Leading zero is not allowed".to_string(),
                    location: Some(pos),
                });
            }
        }

        // Check for Infinity
        if pos < input.len() && (input[pos] == b'I' || input[pos] == b'i') {
            // Try to match "Infinity"
            let infinity = b"infinity";
            let mut i = 0;

            while i < infinity.len() && pos + i < input.len() {
                if input[pos + i].to_ascii_lowercase() != infinity[i] {
                    return Err(PError::Message {
                        msg: "Invalid number".to_string(),
                        location: Some(pos),
                    });
                }
                i += 1;
            }

            if i < infinity.len() {
                return Err(PError::Message {
                    msg: "incomplete infinity".to_string(),
                    location: Some(pos),
                });
            }

            pos += infinity.len();

            info.has_json5 = true;

            // Store Infinity as the payload text 9e999, like SQLite. A
            // leading-plus number such as +9e999 stores the same
            // payload; both meanings render as 9e999 and extract as an
            // infinite REAL, so they never need to be told apart.
            self.data.extend_from_slice(b"9e999");
            self.write_element_header(
                num_start,
                ElementType::FLOAT5,
                len + INFINITY_CHAR_COUNT as usize,
                false,
            )
            .map_err(|_| PError::Message {
                msg: "Failed to write header".to_string(),
                location: Some(pos),
            })?;

            return Ok(pos);
        }

        // Regular number parsing
        while pos < input.len() {
            match input[pos] {
                b'0'..=b'9' => {
                    self.data.push(input[pos]);
                    pos += 1;
                    len += 1;
                    // Exponent digits do not count as mantissa digits:
                    // '-e1' is not a number even in JSON5.
                    if !in_exponent {
                        has_digit = true;
                    }
                }
                b'.' => {
                    // A number holds at most one dot, and none inside
                    // the exponent. SQLite reports the offending dot.
                    if seen_dot || in_exponent {
                        return Err(PError::Malformed {
                            location: Some(pos),
                        });
                    }
                    seen_dot = true;
                    is_float = true;
                    self.data.push(input[pos]);
                    pos += 1;
                    len += 1;

                    // Check for trailing dot
                    if pos >= input.len() || !input[pos].is_ascii_digit() {
                        is_json5 = true;
                    }
                }
                b'e' | b'E' if !has_digit => break,
                b'e' | b'E' => {
                    // A second exponent marker is reported like a
                    // repeated dot.
                    if in_exponent {
                        return Err(PError::Malformed {
                            location: Some(pos),
                        });
                    }
                    is_float = true;
                    in_exponent = true;
                    self.data.push(input[pos]);
                    pos += 1;
                    len += 1;

                    // Optional sign after exponent
                    if pos < input.len() && (input[pos] == b'+' || input[pos] == b'-') {
                        self.data.push(input[pos]);
                        pos += 1;
                        len += 1;
                    }

                    // Exponent must have at least one digit
                    if pos >= input.len() || !input[pos].is_ascii_digit() {
                        return Err(PError::Malformed {
                            location: Some(pos - 1),
                        });
                    }
                }
                _ => break,
            }
        }

        // A number needs at least one digit in its mantissa, even in
        // JSON5: '.5' and '5.' are numbers, '+', '-' and '-e1' are
        // not. SQLite reports these at the start of the number.
        if !has_digit {
            return Err(PError::Message {
                msg: "Not a digit".to_string(),
                location: Some(text_start),
            });
        }

        if is_json5 {
            info.has_json5 = true;
        }

        // Determine the appropriate element type
        let element_type = if is_float {
            if is_json5 {
                ElementType::FLOAT5
            } else {
                ElementType::FLOAT
            }
        } else if is_json5 {
            ElementType::INT5
        } else {
            ElementType::INT
        };

        // Most numbers have a 1-byte header, which replaces the placeholder
        // in place, as write_element_header does.
        if len <= 11 {
            self.data[num_start] = (element_type as u8) | ((len as u8) << 4);
        } else {
            self.write_element_header(num_start, element_type, len, false)
                .map_err(|_| PError::Message {
                    msg: "Unexpected input after json".to_string(),
                    location: Some(pos),
                })?;
        }

        Ok(pos)
    }

    fn deserialize_true(&mut self, input: &[u8], mut pos: usize) -> PResult<usize> {
        let true_lit = b"true";
        for i in 0..true_lit.len() {
            if pos + i >= input.len() || input[pos + i] != true_lit[i] {
                return Err(PError::Message {
                    msg: "Expected true".to_string(),
                    location: Some(pos),
                });
            }
        }

        pos += true_lit.len();
        self.data.push(ElementType::TRUE as u8);

        Ok(pos)
    }

    fn deserialize_false(&mut self, input: &[u8], mut pos: usize) -> PResult<usize> {
        let false_lit = b"false";
        for i in 0..false_lit.len() {
            if pos + i >= input.len() || input[pos + i] != false_lit[i] {
                return Err(PError::Message {
                    msg: "Expected false".to_string(),
                    location: Some(pos),
                });
            }
        }

        pos += false_lit.len();
        self.data.push(ElementType::FALSE as u8);

        Ok(pos)
    }

    fn deserialize_null_or_nan(
        &mut self,
        input: &[u8],
        mut pos: usize,
        info: &mut ParseInfo,
    ) -> PResult<usize> {
        // First check if we have enough bytes remaining for "nan" (minimum 3 bytes)
        if pos + 3 > input.len() {
            return Err(PError::Message {
                msg: "Unexpected end of input".to_string(),
                location: Some(pos),
            });
        }

        // Fast path for "null"
        if pos + 4 <= input.len()
            && input[pos] == b'n'
            && input[pos + 1] == b'u'
            && input[pos + 2] == b'l'
            && input[pos + 3] == b'l'
        {
            pos += 4;
            self.data.push(ElementType::NULL as u8);
            return Ok(pos);
        }

        // Fast path for "nan"
        if pos + 3 <= input.len()
            && (input[pos] == b'n' || input[pos] == b'N')
            && (input[pos + 1] == b'a' || input[pos + 1] == b'A')
            && (input[pos + 2] == b'n' || input[pos + 2] == b'N')
        {
            pos += 3;
            info.has_json5 = true;
            self.data.push(ElementType::NULL as u8);
            return Ok(pos);
        }

        Err(PError::Message {
            msg: "Expected null or nan".to_string(),
            location: Some(pos),
        })
    }

    fn write_element_header(
        &mut self,
        cursor: usize,
        element_type: ElementType,
        payload_size: usize,
        size_might_change: bool,
    ) -> Result<usize> {
        if payload_size <= 11 && !size_might_change {
            let header_byte = (element_type as u8) | ((payload_size as u8) << 4);
            if cursor == self.len() {
                self.data.try_push(header_byte)?;
            } else {
                self.data[cursor] = header_byte;
            }
            return Ok(1);
        }

        let header = JsonbHeader::new(element_type, payload_size).into_bytes();
        let header_bytes = header.as_bytes();
        let header_len = header_bytes.len();

        if cursor == self.len() {
            self.data.try_extend(header_bytes.iter().copied())?;
            return Ok(header_len);
        }

        let old_len = if size_might_change {
            let (_, offset) = self.read_header(cursor)?;
            offset
        } else {
            1
        };

        let new_len = header_bytes.len();

        match new_len.cmp(&old_len) {
            std::cmp::Ordering::Greater => {
                self.data.try_reserve(new_len - old_len)?;
                self.data.splice(
                    cursor + old_len..cursor + old_len,
                    std::iter::repeat_n(0, new_len - old_len),
                );
            }
            std::cmp::Ordering::Less => {
                self.data.drain(cursor + new_len..cursor + old_len);
            }
            std::cmp::Ordering::Equal => {}
        }

        for (i, &byte) in header_bytes.iter().enumerate() {
            self.data[cursor + i] = byte;
        }

        Ok(new_len)
    }

    fn from_str(input: &str) -> PResult<Self> {
        Ok(Self::from_str_tracking(input)?.0)
    }

    pub(super) fn from_str_tracking(input: &str) -> PResult<(Self, ParseInfo)> {
        let mut result = Self::new(input.len() + PARSE_CAPACITY_SLACK)?;
        let info = result.parse_reserved(input.as_bytes())?;
        Ok((result, info))
    }

    /// Replaces the document with the JSONB of the JSON text `input`, in the
    /// buffer that the document has already. Thus a parse into the buffer of
    /// an old document does not allocate when the buffer is large enough.
    /// After an error, the document is incomplete.
    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
    pub(super) fn parse_text(&mut self, input: &str) -> PResult<ParseInfo> {
        self.data.clear();
        self.data
            .try_reserve(input.len() + PARSE_CAPACITY_SLACK)
            .map_err(TryReserveError::from)?;
        self.parse_reserved(input.as_bytes())
    }

    /// Parses the JSON text `input` into the empty document, whose buffer has
    /// the capacity for the length of `input` and [PARSE_CAPACITY_SLACK].
    #[inline(always)]
    fn parse_reserved(&mut self, input: &[u8]) -> PResult<ParseInfo> {
        let mut info = ParseInfo::default();

        // Parse the first complete JSON value
        let pos = skip_whitespace_tracking(input, 0, &mut info);
        let mut pos = self.deserialize_value(input, 0, pos, 0, &mut info)?;

        // Skip any trailing whitespace
        pos = skip_whitespace_tracking(input, pos, &mut info);

        // Check for any non-whitespace characters after the JSON value
        if pos < input.len() {
            return Err(PError::Message {
                msg: "Unexpected input after json".to_string(),
                location: Some(pos),
            });
        }

        Ok(info)
    }

    pub(super) fn from_str_with_mode(input: &str, mode: Conv) -> PResult<Self> {
        // Parse directly as JSON if it's already JSON subtype or strict mode is on
        if matches!(mode, Conv::ToString) {
            Jsonb::from_string_literal(input)
        } else {
            Jsonb::from_str(input)
        }
    }

    /// Makes the JSONB string element for `text` used as a JSON string.
    ///
    /// The result is the element that the parser makes for `text` with each
    /// `\`, `"` and control character escaped and with quotes around it,
    /// without that text: the payload is the escaped text, and the element
    /// is TEXTJ when `text` has an escape, and TEXT otherwise.
    pub(super) fn from_string_literal(text: &str) -> PResult<Self> {
        let mut jsonb = Self::empty();
        append_string_literal(&mut jsonb.data, text)?;
        Ok(jsonb)
    }

    /// Makes the TEXTRAW JSONB string element for `text`: the payload is
    /// the text as it is. SQLite stores a `jsonb_set` value this way.
    pub(super) fn from_string_raw(text: &str) -> PResult<Self> {
        let mut jsonb = Self::empty();
        append_string_raw(&mut jsonb.data, text)?;
        Ok(jsonb)
    }

    /// Makes the JSONB INT element for `int`: the element that the parser makes
    /// for the decimal text of `int`, without that text.
    pub fn from_i64(int: i64) -> PResult<Self> {
        let mut jsonb = Self::empty();
        append_i64(&mut jsonb.data, int)?;
        Ok(jsonb)
    }

    /// Makes the element for `text`, the JSON text of a number, as the parser
    /// makes it. A JSON number with a fraction or an exponent, the text of
    /// most REAL values, is a FLOAT element with `text` as its payload, so it
    /// does not need the parser.
    pub(super) fn from_number_text(text: &str) -> PResult<Self> {
        let mut jsonb = Self::empty();
        append_number_text(&mut jsonb.data, text)?;
        Ok(jsonb)
    }

    /// Appends the element for the SQL value `val` to the end of the
    /// document, as [super::append_dbtype_as_jsonb] writes it.
    pub(super) fn append_sql_value(&mut self, val: ValueRef<'_>, strict: Conv) -> Result<()> {
        super::append_dbtype_as_jsonb(&mut self.data, val, strict)
    }

    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbCopy)]
    pub(crate) fn from_raw_data(data: &[u8]) -> std::result::Result<Self, TryReserveError> {
        Ok(Self {
            data: value_blob_from_slice(data)?,
        })
    }

    /// Makes this document a copy of `source`. The copy uses the buffer that
    /// this document has already.
    pub(super) fn copy_from(&mut self, source: &Jsonb) -> std::result::Result<(), TryReserveError> {
        self.set_data(&source.data)
    }

    /// Replaces the bytes of the document with `bytes`, in the buffer that it
    /// has already. If the buffer cannot grow, the document does not change.
    pub(super) fn set_data(&mut self, bytes: &[u8]) -> std::result::Result<(), TryReserveError> {
        self.data
            .try_reserve(bytes.len().saturating_sub(self.data.len()))?;
        self.data.clear();
        self.data.extend_from_slice(bytes);
        Ok(())
    }

    pub fn data(self) -> ValueBlob {
        self.data
    }

    pub(super) fn element_type_at(&self, idx: usize) -> Result<ElementType> {
        let (JsonbHeader(element_type, _), _) = self.read_header(idx)?;
        Ok(element_type)
    }

    pub(crate) fn array_len(&self) -> Result<usize> {
        array_len(&self.data)
    }

    /// Walks `path` from the root, creating the containers that `mode`
    /// allows it to create. Returns the elements that each step found, None
    /// when a step finds nothing, or the error of a malformed step that the
    /// walk reaches.
    fn navigate_path(
        &mut self,
        path: &JsonPath,
        mode: PathOperationMode,
    ) -> Result<Option<TraversalStack>> {
        let mut path_iter = path.elements.iter().peekable();
        let mut pos = 0;
        let mut stack = TraversalStack::with_capacity(path.elements.len());

        while let Some(current) = path_iter.next() {
            if let PathElement::Malformed(step) = current {
                if malformed_step_finds_nothing(&self.data[pos..], step)? {
                    return Ok(None);
                }
                return Err(bad_path_error(&step.path));
            }

            let next_is_array = matches!(path_iter.peek(), Some(PathElement::ArrayLocator(_)))
                && !matches!(current, PathElement::ArrayLocator(_));

            let is_intermediate_segment = if next_is_array {
                let mut temp_iter = path_iter.clone();
                temp_iter.next(); // skip the array locator
                temp_iter.peek().is_some()
            } else {
                path_iter.peek().is_some()
            };

            // An intermediate segment creates a missing container only when
            // the operation can insert. In ReplaceExisting mode the final
            // segment cannot match inside a new, empty container, so the path
            // fails either way, and a search does not change the document.
            let segment_mode = if is_intermediate_segment && mode.allows_insert() {
                PathOperationMode::Upsert
            } else {
                mode
            };

            let segment = if next_is_array {
                let array_locator = path_iter.next().ok_or_else(|| {
                    LimboError::InternalError(
                        "array locator should exist after peek check".to_string(),
                    )
                })?;
                SegmentVariant::KeyWithArrayIndex(current, array_locator)
            } else {
                SegmentVariant::Single(current)
            };
            // A value this segment creates is either overwritten by the final
            // operation or entered by the next segment, so it is created as the
            // container the next segment expects.
            let placeholder_type = if matches!(
                path_iter.peek(),
                Some(
                    PathElement::ArrayLocator(_)
                        | PathElement::Malformed(MalformedStep {
                            kind: MalformedStepKind::Array { .. },
                            ..
                        })
                )
            ) {
                ElementType::ARRAY
            } else {
                ElementType::OBJECT
            };
            // navigate_to_segment fails when the segment finds nothing.
            let Ok(result) = self.navigate_to_segment(segment, pos, segment_mode, placeholder_type)
            else {
                return Ok(None);
            };

            pos = match &result.array_position_info {
                Some(ArrayPositionKind::SpecificIndex(idx)) => *idx,
                None => result.field_value_index,
            };

            stack.push(result);
        }

        Ok(Some(stack))
    }

    /// Applies `operation` to the element at `path`. Returns whether the path
    /// found the element and the operation succeeded on it, or the error of
    /// a malformed step that the walk reaches.
    pub(super) fn operate_on_path<T>(&mut self, path: &JsonPath, operation: &mut T) -> Result<bool>
    where
        T: PathOperation,
    {
        let mode = operation.operation_mode();

        // Traversal appends placeholder containers as it walks insert
        // and upsert segments, and an operation can fail part-way through
        // its edit, so a failure must not publish those edits: a failed
        // operation leaves the document unchanged.
        let snapshot = self.data.clone();
        let result = match self.navigate_path(path, mode) {
            Ok(Some(stack)) => Ok(operation.execute(self, stack).is_ok()),
            Ok(None) => Ok(false),
            Err(e) => Err(e),
        };
        if !matches!(result, Ok(true)) {
            self.data = snapshot;
        }
        result
    }

    fn update_parent_references(&mut self, stack: TraversalStack, delta: isize) -> Result<()> {
        let mut delta = delta;
        // With nested array locators ($[0][2]) the element of the outer
        // entry is the container of the inner entry, whose header the
        // previous round already resized; resizing it again would count
        // the change twice.
        let mut last_container: Option<usize> = None;
        for parent in stack.iter().rev() {
            let (JsonbHeader(el_type, el_size), el_header_len) =
                self.read_header(parent.field_value_index)?;

            if el_type == ElementType::ARRAY {
                let arr_element_idx = parent.get_array_index().ok_or_else(|| {
                    LimboError::InternalError("array element should have index".to_string())
                })?;
                if last_container != Some(arr_element_idx) {
                    let (JsonbHeader(arr_el_type, arr_el_size), arr_el_header_len) =
                        self.read_header(arr_element_idx)?;

                    let new_arr_el_header_len = self.write_element_header(
                        arr_element_idx,
                        arr_el_type,
                        (arr_el_size as isize + delta) as usize,
                        true,
                    )?;

                    delta += new_arr_el_header_len as isize - arr_el_header_len as isize;
                }
            }
            // An ArrayEntry segment appends its placeholder without rewriting
            // the header of its array, so that header must also count the
            // placeholder.
            let own_delta = if parent.field_key_index == JsonLocationKind::ArrayEntry {
                parent.delta
            } else {
                0
            };
            let new_size = el_size as isize + delta + own_delta;
            let new_header_size = self.write_element_header(
                parent.field_value_index,
                el_type,
                new_size as usize,
                true,
            )?;

            let header_diff = new_header_size as isize - el_header_len as isize;

            delta += parent.delta;
            delta += header_diff;
            last_container = Some(parent.field_value_index);
        }

        Ok(())
    }

    fn navigate_to_segment(
        &mut self,
        segment: SegmentVariant,
        mut pos: usize,
        mode: PathOperationMode,
        placeholder_type: ElementType,
    ) -> Result<JsonTraversalResult> {
        let (JsonbHeader(element_type, element_size), header_size) = self.read_header(pos)?;

        match segment {
            SegmentVariant::Single(PathElement::Root()) => {
                if !mode.allows_replace() {
                    bail_parse_error!("Not found!");
                }
                return Ok(JsonTraversalResult::new(
                    pos,
                    JsonLocationKind::DocumentRoot,
                    0,
                ));
            }
            SegmentVariant::Single(PathElement::ArrayLocator(idx)) => {
                let (JsonbHeader(root_type, root_size), root_header_size) =
                    self.read_header(pos)?;

                if root_type == ElementType::ARRAY {
                    let end_pos = pos + root_header_size + root_size;

                    match idx {
                        Some(idx) if *idx >= 0 => {
                            let mut count = 0;
                            let mut arr_pos = pos + root_header_size;

                            while arr_pos < end_pos && count != *idx as usize {
                                arr_pos = self.skip_element(arr_pos)?;
                                count += 1;
                            }

                            if mode.allows_insert() && arr_pos == end_pos && count == *idx as usize
                            {
                                let placeholder =
                                    JsonbHeader::new(placeholder_type, 0).into_bytes();
                                let placeholder_bytes = placeholder.as_bytes();

                                self.data
                                    .splice(arr_pos..arr_pos, placeholder_bytes.iter().copied());

                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::ArrayEntry,
                                    placeholder_bytes.len() as isize,
                                    arr_pos,
                                ));
                            }

                            if arr_pos != end_pos && mode.allows_replace() {
                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::ArrayEntry,
                                    0,
                                    arr_pos,
                                ));
                            }

                            bail_parse_error!("Not found!");
                        }
                        Some(idx) if *idx < 0 => {
                            let element =
                                self.array_element_from_end(pos + root_header_size, end_pos, *idx)?;

                            if !mode.allows_replace() {
                                bail_parse_error!("Not found!");
                            }
                            if let Some(index) = element {
                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::ArrayEntry,
                                    0,
                                    index,
                                ));
                            } else {
                                bail_parse_error!("Element with negative index not found")
                            }
                        }
                        None => {
                            if !mode.allows_insert() {
                                bail_parse_error!("Cant insert")
                            }
                            let placeholder = JsonbHeader::new(placeholder_type, 0).into_bytes();
                            let placeholder_bytes = placeholder.as_bytes();
                            self.data
                                .splice(end_pos..end_pos, placeholder_bytes.iter().copied());

                            return Ok(JsonTraversalResult::with_array_index(
                                pos,
                                JsonLocationKind::ArrayEntry,
                                placeholder_bytes.len() as isize,
                                end_pos,
                            ));
                        }
                        _ => unreachable!(),
                    }
                } else {
                    bail_parse_error!("Root is not an array");
                }
            }
            SegmentVariant::Single(PathElement::Key(path_key, is_raw)) => {
                if element_type == ElementType::OBJECT {
                    let end_pos = pos + element_size + header_size;

                    pos += header_size;

                    while pos < end_pos {
                        let (JsonbHeader(key_type, key_len), key_header_len) =
                            self.read_header(pos)?;

                        if !key_type.is_valid_key() {
                            bail_parse_error!("Key should be string");
                        }

                        let key_start = pos + key_header_len;
                        let json_key = read_text_payload(&self.data, key_start, key_len)?;

                        if compare((json_key, key_type), (path_key.as_bytes(), *is_raw)) {
                            if mode.allows_replace() {
                                let value_pos = pos + key_header_len + key_len;
                                let key_pos = pos;

                                return Ok(JsonTraversalResult::new(
                                    value_pos,
                                    JsonLocationKind::ObjectProperty(key_pos),
                                    0,
                                ));
                            } else {
                                bail_parse_error!("Cant replace")
                            }
                        } else {
                            pos += key_header_len + key_len;
                            pos = self.skip_element(pos)?;
                        }
                    }

                    if mode.allows_insert() {
                        let key_type = new_key_element_type(path_key, *is_raw);

                        let key_header = JsonbHeader::new(key_type, path_key.len()).into_bytes();
                        let key_header_bytes = key_header.as_bytes();
                        let key_bytes = path_key.as_bytes();
                        let value_header = JsonbHeader::new(placeholder_type, 0).into_bytes();
                        let value_header_bytes = value_header.as_bytes();

                        self.data.splice(
                            pos..pos,
                            key_header_bytes
                                .iter()
                                .copied()
                                .chain(key_bytes.iter().copied())
                                .chain(value_header_bytes.iter().copied()),
                        );

                        let key_idx = pos;
                        let value_idx = pos + key_header_bytes.len() + key_bytes.len();
                        let delta =
                            key_header_bytes.len() + key_bytes.len() + value_header_bytes.len();

                        return Ok(JsonTraversalResult::new(
                            value_idx,
                            JsonLocationKind::ObjectProperty(key_idx),
                            delta as isize,
                        ));
                    } else {
                        bail_parse_error!("Mode does not allow insert cannot create new key!")
                    }
                } else {
                    bail_parse_error!("Looks like this is noop");
                }
            }
            SegmentVariant::KeyWithArrayIndex(
                PathElement::Root(),
                PathElement::ArrayLocator(idx),
            ) => {
                let (JsonbHeader(root_type, root_size), root_header_size) =
                    self.read_header(pos)?;

                if root_type == ElementType::ARRAY {
                    let end_pos = pos + root_header_size + root_size;

                    match idx {
                        Some(idx) if *idx >= 0 => {
                            let mut count = 0;
                            let mut arr_pos = pos + root_header_size;

                            while arr_pos < end_pos && count != *idx as usize {
                                arr_pos = self.skip_element(arr_pos)?;
                                count += 1;
                            }

                            if mode.allows_insert() && arr_pos == end_pos && count == *idx as usize
                            {
                                let (placeholder_pos, delta) =
                                    self.append_array_placeholder(pos, placeholder_type)?;
                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::DocumentRoot,
                                    delta,
                                    placeholder_pos,
                                ));
                            }

                            if arr_pos != end_pos && mode.allows_replace() {
                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::DocumentRoot,
                                    0,
                                    arr_pos,
                                ));
                            }

                            bail_parse_error!("Not found!");
                        }
                        Some(idx) if *idx < 0 => {
                            let element =
                                self.array_element_from_end(pos + root_header_size, end_pos, *idx)?;

                            if !mode.allows_replace() {
                                bail_parse_error!("Not found!");
                            }
                            if let Some(index) = element {
                                return Ok(JsonTraversalResult::with_array_index(
                                    pos,
                                    JsonLocationKind::DocumentRoot,
                                    0,
                                    index,
                                ));
                            } else {
                                bail_parse_error!("Element with negative index not found")
                            }
                        }
                        None => {
                            if !mode.allows_insert() {
                                bail_parse_error!("Cant insert")
                            }
                            let (placeholder_pos, delta) =
                                self.append_array_placeholder(pos, placeholder_type)?;
                            return Ok(JsonTraversalResult::with_array_index(
                                pos,
                                JsonLocationKind::DocumentRoot,
                                delta,
                                placeholder_pos,
                            ));
                        }
                        _ => unreachable!(),
                    }
                } else {
                    bail_parse_error!("Root is not an array");
                }
            }
            SegmentVariant::KeyWithArrayIndex(
                PathElement::Key(path_key, is_raw),
                PathElement::ArrayLocator(idx),
            ) => {
                if element_type != ElementType::OBJECT {
                    bail_parse_error!("Not an object");
                }

                let end_pos = pos + header_size + element_size;

                let mut current_pos = pos + header_size;

                while current_pos < end_pos {
                    let (JsonbHeader(key_type, key_size), key_header_size) =
                        self.read_header(current_pos)?;

                    if !key_type.is_valid_key() {
                        bail_parse_error!("Key should be string")
                    }

                    let obj_key =
                        read_text_payload(&self.data, current_pos + key_header_size, key_size)?;

                    if compare((obj_key, key_type), (path_key.as_bytes(), *is_raw)) {
                        break;
                    } else {
                        current_pos =
                            self.skip_element(current_pos + key_size + key_header_size)?;
                    }
                }

                if current_pos == end_pos && mode.allows_insert() {
                    if let Some(idx_val) = idx {
                        if *idx_val != 0 {
                            bail_parse_error!("cant create new arr with idx");
                        }
                    }

                    let key_header_type = new_key_element_type(path_key, *is_raw);

                    let key_header = JsonbHeader::new(key_header_type, path_key.len()).into_bytes();
                    let key_header_bytes = key_header.as_bytes();
                    let key_bytes = path_key.as_bytes();
                    let array_header = JsonbHeader::new(ElementType::ARRAY, 1).into_bytes();
                    let array_header_bytes = array_header.as_bytes();
                    let array_value_header = JsonbHeader::new(placeholder_type, 0).into_bytes();
                    let array_value_header_bytes = array_value_header.as_bytes();

                    let delta = key_header_bytes.len()
                        + key_bytes.len()
                        + array_header_bytes.len()
                        + array_value_header_bytes.len();

                    self.data.splice(
                        current_pos..current_pos,
                        key_header_bytes
                            .iter()
                            .copied()
                            .chain(key_bytes.iter().copied())
                            .chain(array_header_bytes.iter().copied())
                            .chain(array_value_header_bytes.iter().copied()),
                    );

                    let key_idx = current_pos;
                    let value_idx = current_pos + key_header_bytes.len() + key_bytes.len();
                    let array_idx = value_idx + array_header_bytes.len();

                    return Ok(JsonTraversalResult::with_array_index(
                        value_idx,
                        JsonLocationKind::ObjectProperty(key_idx),
                        delta as isize,
                        array_idx,
                    ));
                }

                if current_pos != end_pos {
                    let key_idx = current_pos;

                    current_pos = self.skip_element(current_pos)?;
                    let value_idx = current_pos;

                    let (JsonbHeader(value_type, value_size), value_header_size) =
                        self.read_header(value_idx)?;

                    if value_type != ElementType::ARRAY {
                        bail_parse_error!("Should be array")
                    }

                    let end_pos = current_pos + value_header_size + value_size;

                    match idx {
                        Some(idx) if *idx >= 0 => {
                            let mut count = 0;
                            let mut arr_pos = value_idx + value_header_size;

                            while arr_pos < end_pos && count != *idx as usize {
                                arr_pos = self.skip_element(arr_pos)?;
                                count += 1;
                            }

                            if mode.allows_insert() && arr_pos == end_pos && count == *idx as usize
                            {
                                let (placeholder_pos, delta) =
                                    self.append_array_placeholder(value_idx, placeholder_type)?;
                                return Ok(JsonTraversalResult::with_array_index(
                                    value_idx,
                                    JsonLocationKind::ObjectProperty(key_idx),
                                    delta,
                                    placeholder_pos,
                                ));
                            }

                            if arr_pos != end_pos && mode.allows_replace() {
                                return Ok(JsonTraversalResult::with_array_index(
                                    value_idx,
                                    JsonLocationKind::ObjectProperty(key_idx),
                                    0,
                                    arr_pos,
                                ));
                            }

                            bail_parse_error!("Not found!");
                        }
                        Some(idx) if *idx < 0 => {
                            let element = self.array_element_from_end(
                                value_idx + value_header_size,
                                end_pos,
                                *idx,
                            )?;

                            if !mode.allows_replace() {
                                bail_parse_error!("Not found!");
                            }
                            if let Some(index) = element {
                                return Ok(JsonTraversalResult::with_array_index(
                                    value_idx,
                                    JsonLocationKind::ObjectProperty(key_idx),
                                    0,
                                    index,
                                ));
                            } else {
                                bail_parse_error!(
                                    "ERROR: Element at negative index {} not found",
                                    idx
                                );
                            }
                        }
                        Some(_) => unreachable!(),
                        None => {
                            if mode.allows_insert() {
                                let (placeholder_pos, delta) =
                                    self.append_array_placeholder(value_idx, placeholder_type)?;
                                return Ok(JsonTraversalResult::with_array_index(
                                    value_idx,
                                    JsonLocationKind::ObjectProperty(key_idx),
                                    delta,
                                    placeholder_pos,
                                ));
                            } else {
                                bail_parse_error!("Cant insert")
                            }
                        }
                    }
                }
            }
            other => unreachable!("navigate_path does not make the segment {other:?}"),
        };

        Err(LimboError::ParseError("Not found".to_string()))
    }

    /// Returns the offset of the element that a negative array index selects
    /// (`-1` is the last element) in the array whose elements are between
    /// `first` and `end`, or None when the array has fewer elements.
    fn array_element_from_end(
        &self,
        first: usize,
        end: usize,
        index: i32,
    ) -> Result<Option<usize>> {
        let mut count = 0;
        let mut pos = first;
        while pos < end {
            pos = self.skip_element(pos)?;
            count += 1;
        }
        let target = count + index;
        if target < 0 {
            return Ok(None);
        }
        let mut pos = first;
        for _ in 0..target {
            pos = self.skip_element(pos)?;
        }
        Ok(Some(pos))
    }

    /// Appends an empty `placeholder_type` container to the array at
    /// `array_idx` and rewrites the array header to include it. Returns the
    /// placeholder position and the number of bytes the array grew by.
    fn append_array_placeholder(
        &mut self,
        array_idx: usize,
        placeholder_type: ElementType,
    ) -> Result<(usize, isize)> {
        let (JsonbHeader(_, array_size), array_header_size) = self.read_header(array_idx)?;
        let placeholder = JsonbHeader::new(placeholder_type, 0).into_bytes();
        let placeholder_bytes = placeholder.as_bytes();
        let insertion_point = array_idx + array_header_size + array_size;

        self.data.splice(
            insertion_point..insertion_point,
            placeholder_bytes.iter().copied(),
        );
        // Rewriting the array header can change its size in either
        // direction: growing past a size-format boundary (such as 11 bytes)
        // shifts the contents right, and rewriting a non-minimal header
        // shrinks it and shifts them left. The placeholder position and the
        // returned delta must include that shift.
        let new_header_size = self.write_element_header(
            array_idx,
            ElementType::ARRAY,
            array_size + placeholder_bytes.len(),
            true,
        )?;
        let header_delta = new_header_size as isize - array_header_size as isize;

        Ok((
            insertion_point
                .checked_add_signed(header_delta)
                .expect("array contents cannot move before the header"),
            placeholder_bytes.len() as isize + header_delta,
        ))
    }

    fn skip_element(&self, pos: usize) -> Result<usize> {
        let (header, skip_header) = self.read_header(pos)?;
        pos.checked_add(skip_header)
            .and_then(|p| p.checked_add(header.1))
            .ok_or(LimboError::MalformedJson)
    }

    pub(super) fn patch(&mut self, patch: &Jsonb) -> Result<()> {
        self.merge_patch_at(0, patch, 0)?;
        Ok(())
    }

    fn merge_patch_at(&mut self, target: usize, patch: &Jsonb, patch_idx: usize) -> Result<isize> {
        let target_end = self.skip_element(target)?;
        let patch_end = patch.skip_element(patch_idx)?;
        let (patch_header, patch_header_size) = patch.read_header(patch_idx)?;

        if patch_header.0 != ElementType::OBJECT {
            self.data.splice(
                target..target_end,
                patch.data[patch_idx..patch_end].iter().copied(),
            );
            return Ok((patch_end - patch_idx) as isize - (target_end - target) as isize);
        }

        let (target_header, _) = self.read_header(target)?;
        let target_was_object = target_header.0 == ElementType::OBJECT;
        if !target_was_object {
            let empty_obj = JsonbHeader::make_obj().into_bytes();
            self.data
                .splice(target..target_end, empty_obj.as_bytes().iter().copied());
        }

        let (target_header, target_header_size) = self.read_header(target)?;
        let members_start = target + target_header_size;
        let mut members_end = members_start + target_header.1;
        let mut patch_cursor = patch_idx + patch_header_size;

        while patch_cursor < patch_end {
            let (key_header, key_header_size) = patch.read_header(patch_cursor)?;
            if !key_header.0.is_valid_key() {
                bail_parse_error!("Invalid key type");
            }
            let key_text =
                read_text_payload(&patch.data, patch_cursor + key_header_size, key_header.1)?;
            let key_is_escaped = matches!(key_header.0, ElementType::TEXTJ | ElementType::TEXT5);
            let value_idx = patch_cursor + key_header_size + key_header.1;
            let value_end = patch.skip_element(value_idx)?;
            let value_type = patch.read_header(value_idx)?.0 .0;

            match self.find_object_member(members_start, members_end, (key_text, key_is_escaped))? {
                Some((member_start, member_value, member_end)) => {
                    if value_type == ElementType::NULL {
                        self.data.drain(member_start..member_end);
                        members_end -= member_end - member_start;
                    } else {
                        let delta = self.merge_patch_at(member_value, patch, value_idx)?;
                        members_end = (members_end as isize + delta) as usize;
                    }
                }
                None if value_type == ElementType::NULL => {}
                None => {
                    let key_data = &patch.data[patch_cursor..value_idx];
                    let empty_obj = JsonbHeader::make_obj().into_bytes();
                    let value_data = if value_type == ElementType::OBJECT {
                        empty_obj.as_bytes()
                    } else {
                        &patch.data[value_idx..value_end]
                    };
                    self.data.splice(
                        members_end..members_end,
                        key_data.iter().chain(value_data).copied(),
                    );
                    let new_value = members_end + key_data.len();
                    members_end = new_value + value_data.len();
                    if value_type == ElementType::OBJECT {
                        let delta = self.merge_patch_at(new_value, patch, value_idx)?;
                        members_end = (members_end as isize + delta) as usize;
                    }
                }
            }
            patch_cursor = value_end;
        }

        let payload_size = members_end - members_start;
        if !target_was_object || payload_size != target_header.1 {
            let header = JsonbHeader::new(ElementType::OBJECT, payload_size).into_bytes();
            self.data
                .splice(target..members_start, header.as_bytes().iter().copied());
        }
        Ok(self.skip_element(target)? as isize - target_end as isize)
    }

    fn find_object_member(
        &self,
        members_start: usize,
        members_end: usize,
        patch_key: (&[u8], bool),
    ) -> Result<Option<(usize, usize, usize)>> {
        let mut cursor = members_start;
        while cursor < members_end {
            let (key_header, key_header_size) = self.read_header(cursor)?;
            if !key_header.0.is_valid_key() {
                bail_parse_error!("Invalid key type");
            }
            let value_idx = cursor + key_header_size + key_header.1;
            let member_end = self.skip_element(value_idx)?;
            let key_text = read_text_payload(&self.data, cursor + key_header_size, key_header.1)?;
            if compare((key_text, key_header.0), patch_key) {
                return Ok(Some((cursor, value_idx, member_end)));
            }
            cursor = member_end;
        }
        Ok(None)
    }

    pub(super) fn array_iterator(&self) -> Result<ArrayIteratorState> {
        let (hdr, off) = self.read_header(0)?;
        match hdr {
            JsonbHeader(ElementType::ARRAY, len) => Ok(ArrayIteratorState {
                cursor: off,
                end: off + len,
                index: 0,
            }),
            _ => bail_parse_error!("jsonb.array_iterator(): not an array"),
        }
    }

    /// Copies the next element of the array into `element`, and returns its
    /// index and the state after it. The copy uses the buffer of `element`,
    /// so that a loop over the array does not allocate for each element.
    pub(super) fn array_iterator_next(
        &self,
        st: &ArrayIteratorState,
        element: &mut Jsonb,
    ) -> std::result::Result<Option<ArrayIteratorItem>, TryReserveError> {
        if st.cursor >= st.end {
            return Ok(None);
        }

        let Ok((JsonbHeader(_, payload_len), header_len)) = self.read_header(st.cursor) else {
            return Ok(None);
        };
        let start = st.cursor;
        let Some(stop) = start.checked_add(header_len + payload_len) else {
            return Ok(None);
        };

        if stop > st.end || stop > self.data.len() {
            return Ok(None);
        }

        element.set_data(&self.data[start..stop])?;
        let next = ArrayIteratorState {
            cursor: stop,
            end: st.end,
            index: st.index + 1,
        };

        Ok(Some((st.index, next)))
    }

    pub(super) fn object_iterator(&self) -> Result<ObjectIteratorState> {
        let (hdr, off) = self.read_header(0)?;
        match hdr {
            JsonbHeader(ElementType::OBJECT, len) => Ok(ObjectIteratorState {
                cursor: off,
                end: off + len,
                index: 0,
            }),
            _ => bail_parse_error!("jsonb.object_iterator(): not an object"),
        }
    }

    /// Copies the value of the next member of the object into `value`, and
    /// returns its key element, which stays in this document, its index and
    /// the state after it. As in [Self::array_iterator_next], the copy uses
    /// the buffer of `value`.
    pub(super) fn object_iterator_next(
        &self,
        st: &ObjectIteratorState,
        value: &mut Jsonb,
    ) -> std::result::Result<Option<ObjectIteratorItem<'_>>, TryReserveError> {
        if st.cursor >= st.end {
            return Ok(None);
        }

        // key
        let Ok((JsonbHeader(key_ty, key_len), key_hdr_len)) = self.read_header(st.cursor) else {
            return Ok(None);
        };
        if !key_ty.is_valid_key() {
            return Ok(None);
        }
        let key_start = st.cursor;
        let Some(key_stop) = key_start.checked_add(key_hdr_len + key_len) else {
            return Ok(None);
        };
        if key_stop > st.end || key_stop > self.data.len() {
            return Ok(None);
        }

        // value
        let Ok((JsonbHeader(_, val_len), val_hdr_len)) = self.read_header(key_stop) else {
            return Ok(None);
        };
        let val_start = key_stop;
        let Some(val_stop) = val_start.checked_add(val_hdr_len + val_len) else {
            return Ok(None);
        };
        if val_stop > st.end || val_stop > self.data.len() {
            return Ok(None);
        }

        value.set_data(&self.data[val_start..val_stop])?;
        let next = ObjectIteratorState {
            cursor: val_stop,
            end: st.end,
            index: st.index + 1,
        };

        Ok(Some((&self.data[key_start..key_stop], st.index, next)))
    }

    /// The state of an iterator over the element at `start..end`, when it is
    /// an array or an object. `start..end` is an element or a member value
    /// that [Self::array_iterator_next] or [Self::object_iterator_next]
    /// returned, so its header and its size are already checked.
    pub(super) fn container_iterator_at(&self, start: usize, end: usize) -> Option<IteratorState> {
        let (JsonbHeader(element_type, _), header_len) = self.read_header(start).ok()?;
        let payload_start = start + header_len;
        match element_type {
            ElementType::ARRAY => Some(IteratorState::Array(ArrayIteratorState {
                cursor: payload_start,
                end,
                index: 0,
            })),
            ElementType::OBJECT => Some(IteratorState::Object(ObjectIteratorState {
                cursor: payload_start,
                end,
                index: 0,
            })),
            _ => None,
        }
    }
}

impl std::str::FromStr for Jsonb {
    type Err = PError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Self::from_str(s)
    }
}

/// Makes the parse error `msg` at `location`, for the recursive parser
/// functions. The error is built out of line, so that these functions keep
/// smaller stack frames: in a debug build, each error that a function builds
/// inline has stack slots of its own.
#[cold]
#[inline(never)]
fn parse_error(msg: &str, location: usize) -> PError {
    PError::Message {
        msg: msg.to_string(),
        location: Some(location),
    }
}

/// Appends to `data` the JSONB string element for `text`, as
/// [Jsonb::from_string_literal] makes it.
#[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
pub(crate) fn append_string_literal(
    data: &mut ValueBlob,
    text: &str,
) -> std::result::Result<(), PError> {
    let bytes = text.as_bytes();
    // The payload escapes `\`, `"` and the control characters, as SQLite
    // writes a constructed string: TEXTJ when anything is escaped, TEXT
    // otherwise. Never TEXT5: the payload holds no JSON5 syntax.
    let mut payload_size = bytes.len();
    if payload_size > crate::Value::MAX_BLOB_LENGTH as usize {
        return Err(PError::TooBig);
    }
    for &byte in bytes {
        payload_size = add_escaped_payload_size(payload_size, byte).ok_or(PError::TooBig)?;
    }
    let element_type = if payload_size == bytes.len() {
        ElementType::TEXT
    } else {
        ElementType::TEXTJ
    };
    let header = JsonbHeader::new(element_type, payload_size).into_bytes();
    let header = header.as_bytes();
    let total = data
        .len()
        .checked_add(header.len())
        .and_then(|size| size.checked_add(payload_size))
        .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
        .ok_or(PError::TooBig)?;
    data.try_reserve(total - data.len())
        .map_err(|_| PError::OutOfMemory)?;
    data.extend_from_slice(header);
    if payload_size == bytes.len() {
        data.extend_from_slice(bytes);
    } else {
        let first_escape = escape_free_len(bytes, bytes.len(), true);
        append_escaped_bytes(data, text, bytes, first_escape, true);
    }
    Ok(())
}

/// The payload size after escaping `byte`, or None when it passes the
/// engine value size limit.
fn add_escaped_payload_size(payload_size: usize, byte: u8) -> Option<usize> {
    let added = match byte {
        b'\\' | b'"' | 0x08 | 0x09 | 0x0A | 0x0C | 0x0D => 1,
        0..=0x1F => 5,
        _ => 0,
    };
    payload_size
        .checked_add(added)
        .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
}

/// Appends to `data` the TEXTRAW JSONB string element for `text`: the
/// header for [ElementType::TEXTRAW] and the bytes of `text` as they are.
#[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
fn append_string_raw(data: &mut ValueBlob, text: &str) -> std::result::Result<(), TryReserveError> {
    let bytes = text.as_bytes();
    let header = JsonbHeader::new(ElementType::TEXTRAW, bytes.len()).into_bytes();
    let header = header.as_bytes();
    data.try_reserve(header.len() + bytes.len())?;
    data.extend_from_slice(header);
    data.extend_from_slice(bytes);
    Ok(())
}

/// Appends to `data` the JSONB INT element for `int`, as [Jsonb::from_i64]
/// makes it.
#[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
pub(super) fn append_i64(data: &mut ValueBlob, int: i64) -> PResult<()> {
    let mut digits = [0u8; 20];
    let digits = crate::numeric::write_decimal_digits(&mut digits, int.unsigned_abs());
    let payload_size = digits.len() + usize::from(int < 0);
    let header = JsonbHeader::new(ElementType::INT, payload_size).into_bytes();
    let header = header.as_bytes();
    let total = data
        .len()
        .checked_add(header.len())
        .and_then(|size| size.checked_add(payload_size))
        .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
        .ok_or(PError::TooBig)?;
    data.try_reserve(total - data.len())
        .map_err(|_| PError::OutOfMemory)?;
    data.extend_from_slice(header);
    if int < 0 {
        data.push(b'-');
    }
    data.extend_from_slice(digits);
    Ok(())
}

/// Appends to `data` the element for `text`, as [Jsonb::from_number_text]
/// makes it.
#[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::JsonbConstruction)]
pub(super) fn append_number_text(data: &mut ValueBlob, text: &str) -> PResult<()> {
    if !is_json_float(text.as_bytes()) {
        let json = Jsonb::from_str(text)?;
        let total = data
            .len()
            .checked_add(json.data.len())
            .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
            .ok_or(PError::TooBig)?;
        data.try_reserve(total - data.len())
            .map_err(|_| PError::OutOfMemory)?;
        data.extend_from_slice(&json.data);
        return Ok(());
    }
    let header = JsonbHeader::new(ElementType::FLOAT, text.len()).into_bytes();
    let header = header.as_bytes();
    let total = data
        .len()
        .checked_add(header.len())
        .and_then(|size| size.checked_add(text.len()))
        .filter(|&size| size <= crate::Value::MAX_BLOB_LENGTH as usize)
        .ok_or(PError::TooBig)?;
    data.try_reserve(total - data.len())
        .map_err(|_| PError::OutOfMemory)?;
    data.extend_from_slice(header);
    data.extend_from_slice(text.as_bytes());
    Ok(())
}

/// Whether `text` is a JSON number with a fraction or an exponent:
/// `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?` with at least one of the
/// optional parts. The parser makes a FLOAT element for such text, with the
/// text as its payload.
fn is_json_float(text: &[u8]) -> bool {
    fn digits(bytes: &[u8]) -> usize {
        bytes
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count()
    }
    let rest = text.strip_prefix(b"-").unwrap_or(text);
    let int_len = digits(rest);
    if int_len == 0 || (int_len > 1 && rest[0] == b'0') {
        return false;
    }
    let mut rest = &rest[int_len..];
    let mut has_fraction_or_exponent = false;
    if let Some(fraction) = rest.strip_prefix(b".") {
        let fraction_len = digits(fraction);
        if fraction_len == 0 {
            return false;
        }
        rest = &fraction[fraction_len..];
        has_fraction_or_exponent = true;
    }
    if let Some(exponent) = rest.strip_prefix(b"e").or_else(|| rest.strip_prefix(b"E")) {
        let exponent = exponent
            .strip_prefix(b"+")
            .or_else(|| exponent.strip_prefix(b"-"))
            .unwrap_or(exponent);
        let exponent_len = digits(exponent);
        if exponent_len == 0 {
            return false;
        }
        rest = &exponent[exponent_len..];
        has_fraction_or_exponent = true;
    }
    has_fraction_or_exponent && rest.is_empty()
}

/// The element that a JSON path selects in a JSONB document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PathTarget {
    /// The offset of the header of the element.
    pub start: usize,
    /// The offset after the element.
    pub end: usize,
    /// The offset of the object key of the element, when the last step of the
    /// path is a key.
    pub key: Option<usize>,
}

/// Finds the element that `path` selects in the JSONB document `data`, as the
/// search of [Jsonb::operate_on_path] does, but with no change to the document
/// and no copy of it. Returns None when the path selects no element: a key
/// that the object does not have, an index that the array does not have, a
/// step into an element of a different type, an append locator (`[#]`) or a
/// malformed step that SQLite does not read on the element that it reaches.
/// Returns the error of a malformed step that SQLite reads.
///
/// Each header is read with checked bounds, and an element that does not fit
/// in its container is an error. Thus a document that was not validated gives
/// an error and not a panic. The elements that the search does not go into are
/// not examined.
pub(crate) fn find_path_element(data: &[u8], path: &JsonPath) -> Result<Option<PathTarget>> {
    let mut target = PathTarget {
        start: 0,
        end: element_end_within(data, 0, data.len())?,
        key: None,
    };
    for element in &path.elements {
        let found = match element {
            PathElement::Root() => Some(target),
            PathElement::Key(key, quoted) => {
                find_object_member(data, target, key.as_bytes(), *quoted)?
            }
            PathElement::ArrayLocator(Some(index)) => find_array_element(data, target, *index)?,
            PathElement::ArrayLocator(None) => None,
            PathElement::Malformed(step) => {
                if malformed_step_finds_nothing(&data[target.start..target.end], step)? {
                    None
                } else {
                    return Err(bad_path_error(&step.path));
                }
            }
        };
        let Some(found) = found else {
            return Ok(None);
        };
        target = found;
    }
    Ok(Some(target))
}

/// Returns whether the malformed `step` finds nothing in the element at the
/// start of `element`. SQLite returns "not found" for such a step before it
/// reads the step, so the step is not an error.
fn malformed_step_finds_nothing(element: &[u8], step: &MalformedStep) -> Result<bool> {
    match step.kind {
        MalformedStepKind::Array { from_end } => {
            let (JsonbHeader(element_type, _), _) = JsonbHeader::from_slice(0, element)?;
            if element_type != ElementType::ARRAY {
                return Ok(true);
            }
            match from_end {
                Some(n) => Ok(n as usize > array_len(element)?),
                None => Ok(false),
            }
        }
        MalformedStepKind::Other => Ok(false),
    }
}

/// Finds the value of the first member of the object `object` whose key is
/// `path_key`. Returns None when `object` is not an object or has no such key.
fn find_object_member(
    data: &[u8],
    object: PathTarget,
    path_key: &[u8],
    quoted: bool,
) -> Result<Option<PathTarget>> {
    let (JsonbHeader(element_type, _), header_size) = JsonbHeader::from_slice(object.start, data)?;
    if element_type != ElementType::OBJECT {
        return Ok(None);
    }
    let mut pos = object.start + header_size;
    while pos < object.end {
        let (JsonbHeader(key_type, key_len), key_header_size) = JsonbHeader::from_slice(pos, data)?;
        if !key_type.is_valid_key() {
            return Err(LimboError::MalformedJson);
        }
        let key_start = pos + key_header_size;
        let value = match key_start.checked_add(key_len) {
            Some(value) if value < object.end => value,
            _ => return Err(LimboError::MalformedJson),
        };
        let value_end = element_end_within(data, value, object.end)?;
        if compare((&data[key_start..value], key_type), (path_key, quoted)) {
            return Ok(Some(PathTarget {
                start: value,
                end: value_end,
                key: Some(pos),
            }));
        }
        pos = value_end;
    }
    Ok(None)
}

/// Finds the element of the array `array` at `index`, which counts from the end
/// when it is negative (`-1` is the last element). Returns None when `array` is
/// not an array or has no element at `index`.
fn find_array_element(data: &[u8], array: PathTarget, index: i32) -> Result<Option<PathTarget>> {
    let (JsonbHeader(element_type, _), header_size) = JsonbHeader::from_slice(array.start, data)?;
    if element_type != ElementType::ARRAY {
        return Ok(None);
    }
    let first = array.start + header_size;
    let index = match usize::try_from(index) {
        Ok(index) => index,
        Err(_) => {
            let mut count = 0usize;
            let mut pos = first;
            while pos < array.end {
                pos = element_end_within(data, pos, array.end)?;
                count += 1;
            }
            match count.checked_sub(index.unsigned_abs() as usize) {
                Some(index) => index,
                None => return Ok(None),
            }
        }
    };
    let mut pos = first;
    let mut position = 0;
    while pos < array.end {
        let end = element_end_within(data, pos, array.end)?;
        if position == index {
            return Ok(Some(PathTarget {
                start: pos,
                end,
                key: None,
            }));
        }
        pos = end;
        position += 1;
    }
    Ok(None)
}

/// The offset after the element at `pos`, which must end at or before `limit`.
#[inline]
fn element_end_within(data: &[u8], pos: usize, limit: usize) -> Result<usize> {
    if pos < limit {
        let (JsonbHeader(_, payload_size), header_size) = JsonbHeader::from_slice(pos, data)?;
        if let Some(end) = (pos + header_size).checked_add(payload_size) {
            if end <= limit {
                return Ok(end);
            }
        }
    }
    Err(LimboError::MalformedJson)
}

/// The number of elements of the array at the start of `element`, or 0 when
/// the element is not an array.
pub(super) fn array_len(element: &[u8]) -> Result<usize> {
    let (header, header_skip) = JsonbHeader::from_slice(0, element)?;
    if header.0 != ElementType::ARRAY {
        return Ok(0);
    }

    let end = header_skip
        .checked_add(header.1)
        .ok_or(LimboError::MalformedJson)?;
    let mut count = 0;
    let mut pos = header_skip;
    while pos < end {
        let (header, header_size) = JsonbHeader::from_slice(pos, element)?;
        pos = pos
            .checked_add(header_size)
            .and_then(|pos| pos.checked_add(header.1))
            .ok_or(LimboError::MalformedJson)?;
        count += 1;
    }

    Ok(count)
}

/// [Jsonb::scalar_payload] for the element at the start of `element`.
pub(super) fn scalar_payload(element: &[u8]) -> Option<&[u8]> {
    let (JsonbHeader(_, len), header_size) = JsonbHeader::from_slice(0, element).ok()?;
    let payload_end = header_size.checked_add(len)?;
    element.get(header_size..payload_end)
}

/// Returns the stored string bytes at the start of `element` when they are
/// the SQL text value: TEXT and TEXTRAW store their bytes as they are, and a
/// TEXTJ payload qualifies when it holds no escape or control character. The
/// returned bytes can hold raw quotes, backslashes or control characters.
pub(super) fn plain_string_payload(element: &[u8]) -> Option<&[u8]> {
    let (JsonbHeader(element_type, len), header_size) = JsonbHeader::from_slice(0, element).ok()?;
    if !matches!(
        element_type,
        ElementType::TEXT | ElementType::TEXTJ | ElementType::TEXTRAW
    ) {
        return None;
    }
    let payload = element.get(header_size..header_size.checked_add(len)?)?;
    match element_type {
        // TEXT and TEXTRAW store their bytes as they are, including raw
        // control characters, quotes and backslashes.
        ElementType::TEXT | ElementType::TEXTRAW => Some(payload),
        // A TEXTJ payload holds escapes already; a byte needing escaping
        // means the JSON text or SQL text differs from the stored bytes.
        ElementType::TEXTJ => {
            (!payload.iter().any(|&byte| ESCAPED_IN_TEXT[byte as usize])).then_some(payload)
        }
        _ => unreachable!(),
    }
}

/// Whether the JSON text of the string `text` has an escape: `text` has a
/// control character, a `"` or a `\`.
pub(super) fn needs_escape(text: &[u8]) -> bool {
    text.iter().any(|&byte| ESCAPED_IN_TEXT[byte as usize])
}

/// Returns `bytes` as text, like [String::from_utf8_lossy]. Valid UTF-8, the
/// usual case, is checked with [validate_utf8], which is faster than the
/// byte-at-a-time decoder of the lossy conversion.
pub(super) fn utf8_lossy(bytes: &[u8]) -> Cow<'_, str> {
    match validate_utf8(bytes) {
        Some(text) => Cow::Borrowed(text),
        None => String::from_utf8_lossy(bytes),
    }
}

/// Reads the `len`-byte text payload that starts at `start`. The bytes may
/// not be UTF-8.
///
/// JSONB documents are validated on entry, but text payloads are read from
/// buffers that user-supplied blobs flow into, so the range may not be
/// assumed here.
fn read_text_payload(data: &[u8], start: usize, len: usize) -> Result<&[u8]> {
    let Some(end) = start.checked_add(len) else {
        bail_parse_error!("malformed JSON: text payload size overflow");
    };
    let Some(bytes) = data.get(start..end) else {
        bail_parse_error!("malformed JSON: text payload extends beyond data");
    };
    Ok(bytes)
}

/// Picks the element type for an object key created from a path label.
/// A quoted label that contains a backslash carries escape sequences
/// that must stay escape sequences, so it is stored as TEXT5 exactly
/// like SQLite stores it. Every other label is raw text (TEXTRAW):
/// its bytes are stored as they are and escaped only on JSON output.
fn new_key_element_type(path_key: &str, is_quoted: bool) -> ElementType {
    if is_quoted && path_key.contains('\\') {
        ElementType::TEXT5
    } else {
        ElementType::TEXTRAW
    }
}

/// Compares a stored object key against a path label the way SQLite's
/// jsonLabelCompare does: a side that holds no escape sequences is
/// compared as-is, and a side that does is decoded first.
///
/// The stored key is escape-free when its element type is TEXT (never
/// needs escapes) or TEXTRAW (kept as raw bytes). The path label is
/// escape-free when it was written without quotes (backslashes in an
/// unquoted label are literal characters), or quoted but containing no
/// backslash.
///
/// Keys are compared as bytes, because a key that is not UTF-8 must not
/// match a different key or a label holding U+FFFD.
///
/// When both sides are escape-free, the usual case, they are compared here,
/// so that the compare inlines into its callers.
#[inline]
fn compare(key: (&[u8], ElementType), path_key: (&[u8], bool)) -> bool {
    let (key_bytes, element_type) = key;
    let (path_bytes, is_quoted) = path_key;
    if matches!(element_type, ElementType::TEXT | ElementType::TEXTRAW)
        && (!is_quoted || !path_bytes.contains(&b'\\'))
    {
        return key_bytes == path_bytes;
    }
    compare_with_escapes(key, path_key)
}

/// [compare] for a stored key or a path label that can hold escapes.
#[inline(never)]
fn compare_with_escapes(key: (&[u8], ElementType), path_key: (&[u8], bool)) -> bool {
    let (key, element_type) = key;
    let (path_key, is_quoted) = path_key;
    if !matches!(
        element_type,
        ElementType::TEXT | ElementType::TEXTJ | ElementType::TEXT5 | ElementType::TEXTRAW
    ) {
        return false;
    }
    let key_is_raw = matches!(element_type, ElementType::TEXT | ElementType::TEXTRAW);
    let path_is_raw = !is_quoted || !path_key.contains(&b'\\');
    match (key_is_raw, path_is_raw) {
        (true, true) => key == path_key,
        (true, false) => key == unescape_bytes(path_key),
        (false, true) => unescape_bytes(key) == path_key,
        (false, false) => unescape_bytes(key) == unescape_bytes(path_key),
    }
}

/// [`unescape_string`] for text that may not be UTF-8: escape sequences
/// are decoded and bytes that are not UTF-8 are kept as they are.
fn unescape_bytes(input: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(input.len());
    for chunk in input.utf8_chunks() {
        result.extend_from_slice(unescape_string(chunk.valid()).as_bytes());
        result.extend_from_slice(chunk.invalid());
    }
    result
}

#[inline]
/// Whether `data` is structurally valid JSONB, which is what document
/// arguments need before their interior offsets are trusted. Numeric
/// and text payload bytes are not examined: SQLite accepts a payload
/// as-is when reading a JSONB document argument, so a lenient pass here
/// keeps blobs like x'45312e652b' (FLOAT "1.e+") flowing through the
/// JSON functions the way SQLite passes them through.
pub(super) fn validate_jsonb(data: &[u8]) -> bool {
    let validator = JsonbValidator {
        data,
        strict: false,
    };
    validator.validate_element(0, data.len(), 0).is_ok()
}

/// Whether `element`, an element of `data` that [find_path_element] found,
/// passes the check that [validate_jsonb] makes of a whole document.
pub(super) fn is_valid_element(data: &[u8], element: PathTarget) -> bool {
    let validator = JsonbValidator {
        data,
        strict: false,
    };
    validator
        .validate_element(element.start, element.end, 0)
        .is_ok()
}

/// SQLite's jsonbValidityCheck: 0 when `data` is fully valid JSONB
/// including numeric payload contents, otherwise the 1-based byte
/// offset of the first malformed byte or element. json_valid(X, 8) and
/// json_error_position report this strict check.
pub(super) fn jsonb_error_position(data: &[u8]) -> usize {
    // SQLite starts jsonbValidityCheck at depth 1, so exactly
    // MAX_JSON_DEPTH nested containers pass and one more fails.
    let validator = JsonbValidator { data, strict: true };
    match validator.validate_element(0, data.len(), 1) {
        Ok(()) => 0,
        Err(pos) => pos,
    }
}

/// A check of the JSONB elements in `data`. The lenient check reads the
/// headers and the sizes. The strict check, SQLite's jsonbValidityCheck,
/// also reads the bytes of the numeric and text payloads.
struct JsonbValidator<'a> {
    data: &'a [u8],
    /// Whether the check is the strict check.
    strict: bool,
}

impl JsonbValidator<'_> {
    /// Validates one JSONB element. `Err` carries the 1-based byte offset
    /// of the first problem, following jsonbValidityCheck: a malformed
    /// header or payload shape reports the element's own start, and a bad
    /// byte inside a numeric payload reports that byte.
    fn validate_element(
        &self,
        start: usize,
        end: usize,
        depth: usize,
    ) -> std::result::Result<(), usize> {
        let (header, header_offset, element_end) = self.check_header(start, end, depth, false)?;
        // The element fills the bytes from `start` to `end`, and `data` holds
        // these bytes.
        if element_end != end || element_end > self.data.len() {
            return Err(start + 1);
        }
        self.validate_payload(start, header, header_offset, depth)
    }

    /// Validates the payload of the element at `start`, whose header the caller
    /// has read and checked against the bounds of the element. The children of a
    /// container are validated here too, so that each header is read once.
    ///
    /// This function recurses once for each level of nesting, so it holds only the
    /// container loops and the lenient checks of a scalar. The strict checks are in
    /// [Self::validate_scalar_payload], so that their locals are not in each stack
    /// frame.
    fn validate_payload(
        &self,
        start: usize,
        header: JsonbHeader,
        header_offset: usize,
        depth: usize,
    ) -> std::result::Result<(), usize> {
        let payload_start = start + header_offset;
        let payload_end = payload_start + header.payload_size();

        match header.element_type() {
            // Arrays and objects share one loop, so that the stack frame holds one
            // inlined copy of check_header.
            element_type @ (ElementType::ARRAY | ElementType::OBJECT) => {
                let is_object = element_type == ElementType::OBJECT;
                // In an object, the children are keys and values in turn.
                let mut is_key = is_object;
                let mut pos = payload_start;
                while pos < payload_end {
                    let (child, child_header_offset, child_end) =
                        self.check_header(pos, payload_end, depth + 1, is_key)?;
                    // A lenient check of a scalar needs no recursive call.
                    if self.strict
                        || matches!(
                            child.element_type(),
                            ElementType::ARRAY | ElementType::OBJECT
                        )
                    {
                        self.validate_payload(pos, child, child_header_offset, depth + 1)?;
                    } else {
                        check_lenient_scalar(pos, child)?;
                    }
                    pos = child_end;
                    is_key = is_object && !is_key;
                }

                // An object that ends after a key has a key with no value.
                if is_object && !is_key {
                    return Err(payload_end + 1);
                }
                Ok(())
            }
            // The lenient checks of a scalar use no locals. The strict checks do,
            // so they are out of line.
            _ if self.strict => self.validate_scalar_payload(start, header, header_offset),
            _ => check_lenient_scalar(start, header),
        }
    }

    /// Validates the payload of the scalar element at `start` with the strict
    /// check. The caller has read the header of the element and checked it
    /// against the bounds of the element. [check_lenient_scalar] is the
    /// lenient check of a scalar.
    #[inline(never)]
    #[turso_macros::spec(requires: self.strict)]
    fn validate_scalar_payload(
        &self,
        start: usize,
        header: JsonbHeader,
        header_offset: usize,
    ) -> std::result::Result<(), usize> {
        let payload_start = start + header_offset;
        let payload_size = header.payload_size();
        let payload_end = payload_start + payload_size;

        match header.element_type() {
            ElementType::NULL | ElementType::TRUE | ElementType::FALSE => {
                if payload_size != 0 {
                    return Err(start + 1);
                }
                // SQLite accepts these only as their bare one-byte headers
                // (jsonbValidityCheck requires n+sz==1), so an extended-size
                // encoding of the empty payload like x'C000' is malformed.
                if header_offset != 1 {
                    return Err(start + 1);
                }
                Ok(())
            }
            ElementType::INT => {
                if payload_size == 0 {
                    return Err(start + 1);
                }
                let mut pos = payload_start;
                if self.data.get(pos) == Some(&b'-') {
                    pos += 1;
                    if payload_size < 2 {
                        return Err(start + 1);
                    }
                }
                for (offset, byte) in self.data[pos..payload_end].iter().enumerate() {
                    if !byte.is_ascii_digit() {
                        return Err(pos + offset + 1);
                    }
                }
                Ok(())
            }
            ElementType::INT5 => {
                if payload_size == 0 {
                    return Err(start + 1);
                }
                // An INT5 payload is a hexadecimal literal: [-]0x<hex digits>.
                if payload_size < 3 {
                    return Err(start + 1);
                }
                let mut pos = payload_start;
                if self.data[pos] == b'-' {
                    if payload_size < 4 {
                        return Err(start + 1);
                    }
                    pos += 1;
                }
                if self.data[pos] != b'0' {
                    return Err(start + 1);
                }
                if !matches!(self.data[pos + 1], b'x' | b'X') {
                    return Err(pos + 2);
                }
                pos += 2;
                for (offset, byte) in self.data[pos..payload_end].iter().enumerate() {
                    if !byte.is_ascii_hexdigit() {
                        return Err(pos + offset + 1);
                    }
                }
                Ok(())
            }
            element_type @ (ElementType::FLOAT | ElementType::FLOAT5) => {
                if payload_size == 0 {
                    return Err(start + 1);
                }
                validate_float_payload(self.data, start, payload_start, payload_end, element_type)
            }
            element_type @ (ElementType::TEXT
            | ElementType::TEXTJ
            | ElementType::TEXT5
            | ElementType::TEXTRAW) => {
                // Like SQLite, both checks accept text payloads that are not
                // UTF-8 (a raw 0xFF passes in every text type). Readers
                // decode such bytes as U+FFFD.
                validate_text_payload(self.data, payload_start, payload_end, element_type)
            }
            _ => Err(start + 1),
        }
    }

    /// Reads the header of the element at `pos`, and does the checks that each
    /// element gets: the header parses, the element ends at or before `end`, a
    /// key is text, `depth` is not too deep, and a strict check gets no wide
    /// 8-byte size. Returns the header, its length and where the element ends.
    ///
    /// Each of these checks reports the 1-based offset of `pos`, so their order
    /// does not change the result.
    #[inline(always)]
    fn check_header(
        &self,
        pos: usize,
        end: usize,
        depth: usize,
        is_key: bool,
    ) -> std::result::Result<(JsonbHeader, usize, usize), usize> {
        let Ok((header, header_offset)) = JsonbHeader::from_slice(pos, self.data) else {
            return Err(pos + 1);
        };
        // The 8-byte size marker lets a header declare a payload close to
        // usize::MAX, so the end must be checked for an overflow.
        let Some(element_end) = pos
            .checked_add(header_offset)
            .and_then(|payload_start| payload_start.checked_add(header.payload_size()))
        else {
            return Err(pos + 1);
        };
        if element_end > end {
            return Err(pos + 1);
        }
        if is_key && !header.element_type().is_valid_key() {
            return Err(pos + 1);
        }
        if depth > MAX_JSON_DEPTH {
            return Err(pos + 1);
        }
        // SQLite reads the 8-byte size encoding (header nibble 15) with a
        // 32-bit size, so jsonbPayloadSize accepts the header only when
        // the first four size bytes are zero. Our own writer can emit
        // larger sizes, which the lenient check keeps accepting.
        if self.strict
            && self.data[pos] >> 4 == 15
            && (pos + 9 > self.data.len() || self.data[pos + 1..pos + 5] != [0, 0, 0, 0])
        {
            return Err(pos + 1);
        }
        Ok((header, header_offset, element_end))
    }
}

/// The lenient checks of the scalar element at `start`: the payload size of
/// NULL, TRUE and FALSE is 0, and the payload size of a number is not 0.
#[inline(always)]
fn check_lenient_scalar(start: usize, header: JsonbHeader) -> std::result::Result<(), usize> {
    match header.element_type() {
        ElementType::NULL | ElementType::TRUE | ElementType::FALSE
            if header.payload_size() != 0 =>
        {
            Err(start + 1)
        }
        ElementType::INT | ElementType::INT5 | ElementType::FLOAT | ElementType::FLOAT5
            if header.payload_size() == 0 =>
        {
            Err(start + 1)
        }
        ElementType::RESERVED1 | ElementType::RESERVED2 | ElementType::RESERVED3 => Err(start + 1),
        _ => Ok(()),
    }
}

/// Validates a text payload the way jsonbValidityCheck does. TEXTRAW
/// accepts anything, TEXT allows no escapes and no raw control bytes
/// or double quotes, TEXTJ adds the RFC 8259 escapes, and TEXT5
/// additionally allows raw control bytes, raw double quotes and the
/// JSON5 escapes. An apostrophe is a plain byte everywhere. A bad
/// JSON5 escape is reported at its initial backslash, even when line
/// continuations sit between that backslash and the offending bytes,
/// because SQLite decodes the whole run as one escape.
fn validate_text_payload(
    data: &[u8],
    payload_start: usize,
    payload_end: usize,
    element_type: ElementType,
) -> std::result::Result<(), usize> {
    if element_type == ElementType::TEXTRAW {
        return Ok(());
    }
    let mut pos = payload_start;
    while pos < payload_end {
        let byte = data[pos];
        if byte > 0x1f && byte != b'"' && byte != b'\\' {
            pos += 1;
            continue;
        }
        if element_type == ElementType::TEXT {
            return Err(pos + 1);
        }
        if byte != b'\\' {
            // A raw control byte or double quote is a JSON5 literal.
            if element_type == ElementType::TEXTJ {
                return Err(pos + 1);
            }
            pos += 1;
            continue;
        }
        if pos + 1 >= payload_end {
            return Err(pos + 1);
        }
        match data[pos + 1] {
            // The 0 arm is SQLite bug-compatibility: its standard-escape
            // test is strchr("\"\\/bfnrt", z[j+1]), and strchr with a
            // NUL needle matches the string's own terminator, so a
            // backslash-NUL sequence passes as a standard escape in
            // TEXTJ and TEXT5 payloads.
            0 | b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => pos += 2,
            b'u' => {
                if pos + 5 >= payload_end
                    || !data[pos + 2..pos + 6].iter().all(u8::is_ascii_hexdigit)
                {
                    return Err(pos + 1);
                }
                pos += 6;
            }
            _ if element_type != ElementType::TEXT5 => return Err(pos + 1),
            _ => {
                let (consumed, valid) = unescape_one_char(&data[pos..payload_end]);
                if !valid {
                    return Err(pos + 1);
                }
                pos += consumed;
            }
        }
    }
    Ok(())
}

/// Walks over the run of JSON5 line continuations at the start of `z`
/// and returns how many bytes they span, like SQLite's
/// jsonBytesToBypass: \<LF>, \<CR>, \<CRLF>, and \ before U+2028 or
/// U+2029 each continue the string without contributing a character.
fn bytes_to_bypass(z: &[u8]) -> usize {
    let n = z.len();
    let mut i = 0;
    while i + 1 < n {
        if z[i] != b'\\' {
            return i;
        }
        if z[i + 1] == b'\n' {
            i += 2;
            continue;
        }
        if z[i + 1] == b'\r' {
            if i + 2 < n && z[i + 2] == b'\n' {
                i += 3;
            } else {
                i += 2;
            }
            continue;
        }
        if z[i + 1] == 0xe2 && i + 3 < n && z[i + 2] == 0x80 && matches!(z[i + 3], 0xa8 | 0xa9) {
            i += 4;
            continue;
        }
        break;
    }
    i
}

/// SQLite's jsonHexToInt: converts a byte to its hex digit value
/// without validating it first, so garbage bytes map to arbitrary but
/// deterministic values. The surrogate-pair detection below needs the
/// exact same garbage mapping to consume the same number of bytes as
/// SQLite does.
fn json_hex_to_int(h: u8) -> u32 {
    let h = h as u32 + 9 * (1 & (h as u32 >> 6));
    h & 0xf
}

fn json_hex_to_int4(z: &[u8]) -> u32 {
    (json_hex_to_int(z[0]) << 12)
        + (json_hex_to_int(z[1]) << 8)
        + (json_hex_to_int(z[2]) << 4)
        + json_hex_to_int(z[3])
}

/// SQLite's sqlite3Utf8ReadLimited consumption rule: one lead byte,
/// and for leads at or above 0xC0 also up to three following
/// continuation bytes. The payload may not be UTF-8, and a malformed
/// sequence must consume exactly the bytes SQLite consumes or later
/// escapes would be scanned from a different offset.
fn utf8_read_limited_len(z: &[u8]) -> usize {
    let mut i = 1;
    if z[0] >= 0xC0 {
        let n = z.len().min(4);
        while i < n && z[i] & 0xC0 == 0x80 {
            i += 1;
        }
    }
    i
}

/// Consumes one JSON5 escape at the start of `z` (which begins with a
/// backslash) and reports whether it was valid, porting the parts of
/// SQLite's jsonUnescapeOneChar that jsonbValidityCheck relies on. A
/// line continuation swallows the whole run of continuations and then
/// the character or escape that follows, which is why a \u reached
/// through a continuation is consumed without checking its hex digits:
/// jsonUnescapeOneChar converts them blindly, so SQLite accepts it.
fn unescape_one_char(z: &[u8]) -> (usize, bool) {
    let n = z.len();
    if n < 2 {
        return (n, false);
    }
    match z[1] {
        b'u' => {
            if n < 6 {
                return (n, false);
            }
            let v = json_hex_to_int4(&z[2..6]);
            if (v & 0xfc00) == 0xd800
                && n >= 12
                && z[6] == b'\\'
                && z[7] == b'u'
                && (json_hex_to_int4(&z[8..12]) & 0xfc00) == 0xdc00
            {
                (12, true)
            } else {
                (6, true)
            }
        }
        b'b' | b'f' | b'n' | b'r' | b't' | b'v' | b'\'' | b'"' | b'/' | b'\\' => (2, true),
        b'0' => {
            // JSON5 forbids a digit right after \0.
            (2, !(n > 2 && z[2].is_ascii_digit()))
        }
        b'x' => {
            // Like SQLite, the two bytes after \x are consumed without
            // being checked as hex digits.
            if n < 4 {
                (n, false)
            } else {
                (4, true)
            }
        }
        0xe2 | b'\r' | b'\n' => {
            let skip = bytes_to_bypass(z);
            if skip == 0 {
                (n, false)
            } else if skip == n {
                (n, true)
            } else if z[skip] == b'\\' {
                let (consumed, valid) = unescape_one_char(&z[skip..]);
                (skip + consumed, valid)
            } else {
                (skip + utf8_read_limited_len(&z[skip..]), true)
            }
        }
        _ => (2, false),
    }
}

/// Validates a FLOAT or FLOAT5 payload the way jsonbValidityCheck
/// does: FLOAT must be a canonical RFC 8259 number with a '.' or
/// exponent, FLOAT5 additionally allows the JSON5 forms '.5' and '5.'.
fn validate_float_payload(
    data: &[u8],
    start: usize,
    payload_start: usize,
    payload_end: usize,
    element_type: ElementType,
) -> std::result::Result<(), usize> {
    const SEEN_DOT: u8 = 1;
    const SEEN_EXP: u8 = 2;
    let strict = element_type == ElementType::FLOAT;
    if payload_end - payload_start < 2 {
        return Err(start + 1);
    }
    let mut pos = payload_start;
    let mut seen = 0u8;
    if data[pos] == b'-' {
        pos += 1;
        if payload_end - payload_start < 3 {
            return Err(start + 1);
        }
    }
    if data[pos] == b'.' {
        if strict || !data.get(pos + 1).is_some_and(u8::is_ascii_digit) {
            return Err(pos + 1);
        }
        pos += 2;
        seen = SEEN_DOT;
    } else if data[pos] == b'0' && strict {
        // A strict leading zero must be the whole integer part.
        if pos + 3 > payload_end {
            return Err(pos + 1);
        }
        if !matches!(data[pos + 1], b'.' | b'e' | b'E') {
            return Err(pos + 1);
        }
        pos += 1;
    }
    while pos < payload_end {
        let byte = data[pos];
        if byte.is_ascii_digit() {
            pos += 1;
            continue;
        }
        if byte == b'.' {
            if seen > 0 {
                return Err(pos + 1);
            }
            if strict
                && (pos == payload_end - 1 || !data.get(pos + 1).is_some_and(u8::is_ascii_digit))
            {
                return Err(pos + 1);
            }
            seen = SEEN_DOT;
            pos += 1;
            continue;
        }
        if matches!(byte, b'e' | b'E') {
            if seen == SEEN_EXP || pos == payload_end - 1 {
                return Err(pos + 1);
            }
            if matches!(data[pos + 1], b'+' | b'-') {
                pos += 1;
                if pos == payload_end - 1 {
                    return Err(pos + 1);
                }
            }
            seen = SEEN_EXP;
            pos += 1;
            continue;
        }
        return Err(pos + 1);
    }
    if seen == 0 {
        return Err(start + 1);
    }
    Ok(())
}

pub(super) fn unescape_string(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    let mut code_point = String::with_capacity(5);

    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => result.push('\n'),
                Some('r') => result.push('\r'),
                Some('t') => result.push('\t'),
                Some('\\') => result.push('\\'),
                Some('/') => result.push('/'),
                Some('"') => result.push('"'),
                Some('b') => result.push('\u{0008}'),
                Some('f') => result.push('\u{000C}'),
                // JSON5 escapes, stored raw in TEXT5 payloads.
                Some('v') => result.push('\u{000B}'),
                Some('\'') => result.push('\''),
                Some('0') => result.push('\u{0000}'),
                // A backslash before a line terminator is a JSON5 line
                // continuation: both characters disappear.
                Some('\n') | Some('\u{2028}') | Some('\u{2029}') => {}
                Some('\r') => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                }
                Some('x') => {
                    code_point.clear();
                    for _ in 0..2 {
                        if let Some(hex_char) = chars.next() {
                            code_point.push(hex_char);
                        } else {
                            break;
                        }
                    }
                    if let Ok(code) = u16::from_str_radix(&code_point, 16) {
                        if let Some(ch) = char::from_u32(code as u32) {
                            result.push(ch)
                        }
                    }
                }
                // Handle \uXXXX format (JSON style)
                Some('u') => {
                    code_point.clear();
                    for _ in 0..4 {
                        if let Some(hex_char) = chars.next() {
                            code_point.push(hex_char);
                        } else {
                            break;
                        }
                    }

                    if let Ok(code) = u16::from_str_radix(&code_point, 16) {
                        // Check if this is a high surrogate
                        if matches!(code, 0xD800..=0xDBFF) {
                            if chars.next() == Some('\\') && chars.next() == Some('u') {
                                code_point.clear();
                                for _ in 0..4 {
                                    if let Some(hex_char) = chars.next() {
                                        code_point.push(hex_char);
                                    } else {
                                        break;
                                    }
                                }

                                if let Ok(low_code) = u16::from_str_radix(&code_point, 16) {
                                    if (0xDC00..=0xDFFF).contains(&low_code) {
                                        let high_ten_bits = (code - 0xD800) as u32;
                                        let low_ten_bits = (low_code - 0xDC00) as u32;
                                        let code_point = (high_ten_bits << 10) | low_ten_bits;
                                        let unicode_value = code_point + 0x10000;

                                        if let Some(unicode_char) = char::from_u32(unicode_value) {
                                            result.push(unicode_char);
                                        }
                                    } else {
                                        // If low surrogate is invalid, just push both as separate chars
                                        if let Some(c1) = char::from_u32(code as u32) {
                                            result.push(c1);
                                        }
                                        if let Some(c2) = char::from_u32(low_code as u32) {
                                            result.push(c2);
                                        }
                                    }
                                }
                            } else {
                                // No low surrogate, just push the high surrogate as is
                                if let Some(unicode_char) = char::from_u32(code as u32) {
                                    result.push(unicode_char);
                                }
                            }
                        } else {
                            // Not a surrogate pair, just a regular Unicode character
                            if let Some(unicode_char) = char::from_u32(code as u32) {
                                result.push(unicode_char);
                            }
                        }
                    }
                }

                Some(c) => {
                    // For any other escape sequence we don't recognize,
                    // just output the backslash and the character
                    result.push('\\');
                    result.push(c);
                }
                None => {
                    // Handle trailing backslash
                    result.push('\\');
                }
            }
        } else {
            result.push(c);
        }
    }

    result
}

/// Parse-time record of whether the input used any JSON5-only syntax,
/// like SQLite's JsonParse.hasNonstd. The parsed JSONB blob cannot
/// answer this after the fact because trailing commas and comments
/// leave no trace in it.
#[derive(Debug, Default)]
pub(super) struct ParseInfo {
    pub(super) has_json5: bool,
}

fn is_unquoted_key_char(input: &[u8], pos: usize) -> bool {
    if input[pos] == b'\\' {
        return input.get(pos + 1) == Some(&b'u')
            && input.len() >= pos + 6
            && input[pos + 2..pos + 6].iter().all(|&h| is_hex_digit(h));
    }
    is_json5_id_char(input[pos], false) && json5_whitespace_len(&input[pos..]) == 0
}

/// Whether `b` may appear in an unquoted JSON5 object key. Like
/// SQLite, ASCII letters, '_' and '$' may start one, digits may only
/// continue one, and every non-ASCII byte is accepted without decoding
/// the character.
fn is_json5_id_char(b: u8, first: bool) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b == b'$' || b >= 0x7f || (!first && b.is_ascii_digit())
}

/// Length of the JSON5-only whitespace sequence at the start of
/// `input`, or 0 if it does not start with one. Covers VT, FF and the
/// UTF-8 encodings of the Unicode space characters SQLite's JSON5
/// parser skips: U+00A0, U+1680, U+2000..U+200A, U+2028, U+2029,
/// U+202F, U+205F, U+3000 and the U+FEFF byte order mark.
#[inline]
fn json5_whitespace_len(input: &[u8]) -> usize {
    match input {
        [0x0b | 0x0c, ..] => 1,
        [0xc2, 0xa0, ..] => 2,
        [0xe1, 0x9a, 0x80, ..] => 3,
        [0xe2, 0x80, 0x80..=0x8a, ..] => 3,
        [0xe2, 0x80, 0xa8 | 0xa9 | 0xaf, ..] => 3,
        [0xe2, 0x81, 0x9f, ..] => 3,
        [0xe3, 0x80, 0x80, ..] => 3,
        [0xef, 0xbb, 0xbf, ..] => 3,
        _ => 0,
    }
}

/// The common case is no whitespace at all, so the check for it must
/// inline into the deserializers the way the pre-tracking
/// implementation did: an outlined call here costs more than the
/// check itself and showed up as a double-digit parser regression.
#[inline(always)]
fn skip_whitespace_tracking(input: &[u8], pos: usize, info: &mut ParseInfo) -> usize {
    // Fast path for non-whitespace, non-comment
    if pos >= input.len() || WS_TABLE[input[pos] as usize] == 0 {
        return pos;
    }
    skip_whitespace_and_comments(input, pos, info)
}

fn skip_whitespace_and_comments(input: &[u8], mut pos: usize, info: &mut ParseInfo) -> usize {
    let len = input.len();

    // Process whitespace and comments
    while pos < len {
        let ch = input[pos];
        if (WS_TABLE[ch as usize] & 1) != 0 {
            // Skip whitespace
            pos += 1;
        } else if (WS_TABLE[ch as usize] & 2) != 0 {
            let n = json5_whitespace_len(&input[pos..]);
            if n == 0 {
                // A JSON5 lead byte without the rest of the sequence
                // is not whitespace.
                break;
            }
            info.has_json5 = true;
            pos += n;
        } else if ch == b'/' && pos + 1 < len {
            // Handle JSON5 comments
            match input[pos + 1] {
                b'/' => {
                    // Line comment - skip until LF, CR, U+2028 or U+2029.
                    // The terminator is whitespace, so the outer loop skips it.
                    info.has_json5 = true;
                    pos += 2;
                    while pos < len
                        && !matches!(
                            &input[pos..],
                            [b'\n' | b'\r', ..] | [0xe2, 0x80, 0xa8 | 0xa9, ..]
                        )
                    {
                        pos += 1;
                    }
                }
                b'*' => {
                    // Block comment - skip until "*/"
                    info.has_json5 = true;
                    pos += 2;
                    while pos + 1 < len {
                        if input[pos] == b'*' && input[pos + 1] == b'/' {
                            pos += 2;
                            break;
                        }
                        pos += 1;
                    }
                }
                _ => {
                    // Not a comment
                    break;
                }
            }
        } else {
            // Not whitespace or comment
            break;
        }
    }

    pos
}

#[inline]
fn is_hex_digit(ch: u8) -> bool {
    (CHARACTER_TYPE[ch as usize] & 3) == 2 || (CHARACTER_TYPE[ch as usize] & 3) == 3
}

#[inline]
fn is_json_ok(ch: u8) -> bool {
    (CHARACTER_TYPE_OK[ch as usize] & 4) != 0
}

/// Length in bytes of the UTF-8 sequence starting with lead byte `ch`.
#[inline]
fn utf8_sequence_len(ch: u8) -> usize {
    if ch & 0x80 == 0 {
        1
    } else if ch & 0xE0 == 0xC0 {
        2
    } else if ch & 0xF0 == 0xE0 {
        3
    } else if ch & 0xF8 == 0xF0 {
        4
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_has_json5(input: &str) -> bool {
        let (_, info) = Jsonb::from_str_tracking(input).unwrap();
        info.has_json5
    }

    /// The inline path for double-quoted strings writes the same bytes as
    /// deserialize_string: for headers of 1, 2 and 3 bytes, and for a string
    /// with an escape, which the inline path leaves to deserialize_string.
    #[test]
    fn double_quoted_strings_match_deserialize_string() {
        for len in [0, 1, 11, 12, 13, 100, 255, 256, 1000] {
            for text in ["x".repeat(len), format!("{}\\n", "y".repeat(len))] {
                let input = format!("\"{text}\"");
                let input = input.as_bytes();
                let mut fast = Jsonb::new(input.len() + PARSE_CAPACITY_SLACK).unwrap();
                let mut slow = Jsonb::new(input.len() + PARSE_CAPACITY_SLACK).unwrap();
                let mut fast_info = ParseInfo::default();
                let mut slow_info = ParseInfo::default();
                let fast_end = fast
                    .deserialize_double_quoted(input, 0, &mut fast_info)
                    .unwrap();
                let slow_end = slow.deserialize_string(input, 0, &mut slow_info).unwrap();
                assert_eq!(fast_end, slow_end, "{text:?}");
                assert_eq!(fast.as_bytes(), slow.as_bytes(), "{text:?}");
                assert_eq!(fast_info.has_json5, slow_info.has_json5, "{text:?}");
            }
        }
    }

    #[test]
    fn plain_json_does_not_set_the_json5_flag() {
        for input in [
            "{\"a\":1}",
            "[1,2]",
            "\"aA\\n\\u0041\\\"b\"",
            " \t\r\n 1 ",
            "-1.5e+2",
            "null",
            "true",
        ] {
            assert!(!parse_has_json5(input), "{input:?}");
        }
    }

    #[test]
    fn lenient_validation_skips_numeric_payload_bytes_strict_checks_them() {
        // FLOAT element with payload "1.e+": structurally fine, so the
        // lenient pass used by is_valid accepts it, but the payload is
        // not a well-formed number, so the strict check reports the
        // offset of the bad byte. sqlite3 agrees:
        // json_error_position(x'45312e652b') = 3.
        let blob = &[0x45, b'1', b'.', b'e', b'+'];
        assert!(validate_jsonb(blob));
        assert_eq!(jsonb_error_position(blob), 3);
    }

    #[test]
    fn jsonb_error_position_is_zero_for_valid_blobs() {
        // null, the integer 1, {"a":3} and an empty array. All checked
        // against sqlite3's json_error_position.
        for blob in [
            &[0x00_u8] as &[u8],
            &[0x13, b'1'],
            &[0x4C, 0x17, b'a', 0x13, b'3'],
            &[0x0B],
        ] {
            assert_eq!(jsonb_error_position(blob), 0, "{blob:x?}");
        }
    }

    #[test]
    fn jsonb_error_position_reports_first_malformed_byte() {
        // Each expectation matches sqlite3's json_error_position for
        // the same blob.
        // A header announcing a 1-byte size that is not there.
        assert_eq!(jsonb_error_position(&[0xC3]), 1);
        // INT payload "A" is not a digit.
        assert_eq!(jsonb_error_position(&[0x13, b'A']), 2);
        // TEXTJ payload "\q" is not an RFC 8259 escape.
        assert_eq!(jsonb_error_position(&[0x28, b'\\', b'q']), 2);
        // An object holding only a key reports the end of its payload.
        assert_eq!(jsonb_error_position(&[0x2C, 0x17, b'a']), 4);
    }

    #[test]
    fn jsonb_error_position_bounds_escape_lookahead_to_the_payload() {
        // SQLite's jsonb('["\0",123]'): the TEXT5 payload ends in \0
        // and the next element's header byte is the digit '3'. The \0
        // digit lookahead must stop at the payload end, so the blob is
        // valid. sqlite3 agrees: json_error_position(x'7B295C3033313233')
        // is 0.
        let blob = b"\x7B\x29\\0\x33123";
        assert_eq!(jsonb_error_position(blob), 0);
    }

    #[test]
    fn jsonb_error_position_reports_bad_escape_at_the_line_continuation() {
        // A bad escape reached through a line continuation reports the
        // first backslash of the run, because SQLite decodes the whole
        // run as one escape. Each expectation matches sqlite3's
        // json_error_position for the same blob.
        // "\<LF>\" inside an array: the dangling backslash reports the
        // continuation's backslash at offset 3.
        assert_eq!(jsonb_error_position(&[0x4B, 0x39, b'\\', b'\n', b'\\']), 3);
        // "\<LF>\q": the bad escape after the continuation likewise.
        assert_eq!(
            jsonb_error_position(&[0xC9, 4, b'\\', b'\n', b'\\', b'q']),
            3
        );
        // "\<LF>\<LF>\a": a chain of continuations still reports the
        // first backslash.
        assert_eq!(
            jsonb_error_position(&[0xC9, 6, b'\\', b'\n', b'\\', b'\n', b'\\', b'a']),
            3
        );
        // A continuation that ends the payload is complete and valid.
        assert_eq!(jsonb_error_position(&[0xC9, 2, b'\\', b'\n']), 0);
    }

    #[test]
    fn jsonb_error_position_skips_hex_checks_for_u_after_continuation() {
        // \uZZZZ alone is a bad escape, but reached through a line
        // continuation SQLite converts the hex digits blindly and
        // accepts it. sqlite3: json_error_position(x'C9065C755A5A5A5A')
        // is 3 and json_error_position(x'C9085C0A5C755A5A5A5A') is 0.
        assert_eq!(jsonb_error_position(b"\xC9\x06\\uZZZZ"), 3);
        assert_eq!(jsonb_error_position(b"\xC9\x08\\\n\\uZZZZ"), 0);
    }

    #[test]
    fn jsonb_error_position_rejects_extended_headers_on_primitives() {
        // SQLite accepts NULL, TRUE and FALSE only as their bare
        // one-byte headers (jsonbValidityCheck requires n+sz==1), so
        // an extended-size encoding of the empty payload is malformed
        // at the element start. The lenient document check keeps
        // accepting it. sqlite3: json_error_position(x'C000') = 1,
        // likewise for x'C100' and x'C200'.
        for blob in [&[0xC0_u8, 0x00] as &[u8], &[0xC1, 0x00], &[0xC2, 0x00]] {
            assert_eq!(jsonb_error_position(blob), 1, "{blob:x?}");
            assert!(validate_jsonb(blob), "{blob:x?}");
        }
    }

    #[test]
    fn jsonb_error_position_accepts_backslash_nul_like_sqlite() {
        // sqlite3: json_error_position(x'C8025C00') = 0 and
        // json_error_position(x'C9025C00') = 0 -- strchr's terminator
        // match lets a backslash-NUL pass as a standard escape in
        // TEXTJ and TEXT5. It stays malformed in TEXT (no escapes at
        // all, x'C7025C00' errors at 3) and when reached through a
        // line continuation (jsonUnescapeOneChar has no NUL case, so
        // x'C9045C0A5C00' errors at the first backslash).
        assert_eq!(jsonb_error_position(&[0xC8, 2, b'\\', 0]), 0);
        assert_eq!(jsonb_error_position(&[0xC9, 2, b'\\', 0]), 0);
        assert_eq!(jsonb_error_position(&[0xC7, 2, b'\\', 0]), 3);
        assert_eq!(jsonb_error_position(&[0xC9, 4, b'\\', b'\n', b'\\', 0]), 3);
    }

    #[test]
    fn checks_accept_non_utf8_text_payload_bytes() {
        // SQLite's strict check works on raw bytes: a raw 0xFF passes
        // in every text type (sqlite3: json_valid(x'17FF',8) through
        // json_valid(x'1AFF',8) are all 1). So does the lenient
        // document check.
        for blob in [
            &[0x17_u8, 0xFF] as &[u8],
            &[0x18, 0xFF],
            &[0x19, 0xFF],
            &[0x1A, 0xFF],
        ] {
            assert_eq!(jsonb_error_position(blob), 0, "{blob:x?}");
            assert!(validate_jsonb(blob), "{blob:x?}");
        }
    }

    #[test]
    fn strict_check_consumes_malformed_utf8_after_continuations_like_sqlite() {
        // After a line continuation SQLite steps over the following
        // character with sqlite3Utf8ReadLimited, which consumes a lead
        // byte plus only actual continuation bytes. A truncated lead
        // like 0xC3 before a backslash consumes one byte, so the
        // backslash is still scanned. Each expectation matches
        // sqlite3's json_error_position for the same blob.
        // "\<LF>" 0xC3 "\q": the bad escape is found at 6.
        assert_eq!(
            jsonb_error_position(&[0xC9, 5, b'\\', b'\n', 0xC3, b'\\', b'q']),
            6
        );
        // "\<LF>" 0xC3 "\": the dangling backslash is found at 6.
        assert_eq!(
            jsonb_error_position(&[0xC9, 4, b'\\', b'\n', 0xC3, b'\\']),
            6
        );
        // A complete two-byte character, then a dangling backslash.
        assert_eq!(
            jsonb_error_position(&[0xC9, 5, b'\\', b'\n', 0xC3, 0xA8, b'\\']),
            7
        );
    }

    #[test]
    fn jsonb_error_position_requires_zero_high_bytes_in_9_byte_headers() {
        // Header nibble 15 declares an 8-byte payload size. SQLite
        // reads it with a 32-bit size, so the header is valid exactly
        // when the first four size bytes are zero, at any nesting
        // level. sqlite3: json_error_position(x'F3000000000000000133')
        // and json_error_position(x'9BFB0000000000000000') are 0,
        // json_error_position(x'FB0000000100000000') is 1.
        let int = &[0xF3, 0, 0, 0, 0, 0, 0, 0, 1, b'3'];
        assert_eq!(jsonb_error_position(int), 0);
        let empty_array = &[0xFB, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(jsonb_error_position(empty_array), 0);
        let nested = &[0x9B, 0xFB, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(jsonb_error_position(nested), 0);
        let high_bytes_set = &[0xFB, 0, 0, 0, 1, 0, 0, 0, 0];
        assert_eq!(jsonb_error_position(high_bytes_set), 1);
    }

    #[test]
    fn jsonb_error_position_starts_depth_at_one_like_sqlite() {
        // Exactly MAX_JSON_DEPTH nested arrays pass; one more fails at
        // the innermost element, whose offset is the last byte.
        fn nested_arrays(n: usize) -> Vec<u8> {
            let mut data = vec![0x0B];
            for _ in 0..n {
                let len = data.len();
                let mut wrapped = match len {
                    0..=11 => vec![(len as u8) << 4 | 0x0B],
                    12..=255 => vec![0xCB, len as u8],
                    _ => vec![0xDB, (len >> 8) as u8, len as u8],
                };
                wrapped.extend_from_slice(&data);
                data = wrapped;
            }
            data
        }
        let ok = nested_arrays(MAX_JSON_DEPTH - 1);
        assert_eq!(jsonb_error_position(&ok), 0);
        let too_deep = nested_arrays(MAX_JSON_DEPTH);
        assert_eq!(jsonb_error_position(&too_deep), too_deep.len());
    }

    #[test]
    fn each_json5_construct_sets_the_json5_flag() {
        for input in [
            "{a:1}",        // unquoted object key
            "'x'",          // single-quoted string
            "[1,]",         // trailing comma in array
            "{\"a\":1,}",   // trailing comma in object
            "/*c*/1",       // block comment
            "//c\n1",       // line comment
            "0x10",         // hex number
            "+1",           // leading plus sign
            ".5",           // leading decimal point
            "4.",           // trailing decimal point
            "Infinity",     // JSON5 infinity literal
            "NaN",          // JSON5 not-a-number literal
            "\"\\x41\"",    // JSON5 \x escape
            "\"\\v\"",      // JSON5 \v escape
            "\"a\u{1}b\"",  // raw control byte in a string
            "\"\\x41\\n\"", // JSON5 escape followed by a standard escape
        ] {
            assert!(parse_has_json5(input), "{input:?}");
        }
    }

    #[test]
    fn scalar_payload_rejects_overflowing_payload_length() {
        // TEXT5 header in the 8-byte size format declaring a payload
        // length near usize::MAX: the payload end computation must not
        // overflow (SQL paths validate blobs first, but this decoder is
        // public API).
        let blob = [0xF9, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xF7];
        assert!(scalar_payload(&blob).is_none());
    }

    #[test]
    fn parsed_containers_have_the_minimal_header() {
        // Payloads of 0, 10, 12, 254, 256, 65534 and 65536 bytes need each
        // header size: 1, 2, 3 and 5 bytes.
        for elements in [0usize, 5, 6, 127, 128, 32767, 32768] {
            // Each element "1" is INT with a 1-byte payload: 0x13 '1'.
            let array = format!("[{}]", vec!["1"; elements].join(","));
            let jsonb = Jsonb::from_str(&array).unwrap();
            let header = JsonbHeader::new(ElementType::ARRAY, elements * 2).into_bytes();
            let header = header.as_bytes();
            assert_eq!(&jsonb.data[..header.len()], header, "{elements} elements");
            assert_eq!(jsonb.data.len(), header.len() + elements * 2);
            assert!(jsonb.data[header.len()..]
                .chunks(2)
                .all(|element| element == [0x13, b'1']));

            // Each member "k":1 is TEXT 0x17 'k' and INT 0x13 '1'.
            let members = elements / 2;
            let object = format!("{{{}}}", vec!["\"k\":1"; members].join(","));
            let jsonb = Jsonb::from_str(&object).unwrap();
            let header = JsonbHeader::new(ElementType::OBJECT, members * 4).into_bytes();
            let header = header.as_bytes();
            assert_eq!(&jsonb.data[..header.len()], header, "{members} members");
            assert_eq!(jsonb.data.len(), header.len() + members * 4);
            assert!(jsonb.data[header.len()..]
                .chunks(4)
                .all(|member| member == [0x17, b'k', 0x13, b'1']));
        }
    }

    #[test]
    fn parsed_containers_fit_in_the_reserved_capacity() {
        // Each of these documents has at least as many JSONB bytes as input
        // bytes while it is parsed, before a container header shrinks. The
        // parser pushes them with no check of the capacity, so the buffer must
        // not grow: that allocation cannot report a failure.
        let inputs = [
            "1",
            "-12",
            "[5,6]",
            "[[1]]",
            "[[1,2],[3,4]]",
            "[[[[[[[1]]]]]]]",
            "[\"a\",[1,2]]",
            "[true,null,[0]]",
        ];
        for input in inputs {
            let (jsonb, _) = Jsonb::from_str_tracking(input).unwrap();
            assert_eq!(
                jsonb.data.capacity(),
                input.len() + PARSE_CAPACITY_SLACK,
                "the buffer grew for {input}"
            );
            assert_eq!(jsonb.to_string().unwrap(), input.replace(' ', ""));
        }
    }

    #[test]
    fn number_text_is_the_element_the_parser_makes() {
        let floats = [
            0.0,
            -0.0,
            1.0,
            -1.5,
            0.1,
            1e-4,
            1e-5,
            123.456,
            1e14,
            1e15,
            1e16,
            1.5e300,
            -2.5e-300,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            f64::NAN,
        ];
        let mut texts: Vec<String> = floats
            .iter()
            .map(|&float| crate::numeric::format_float(float))
            .collect();
        // The texts of infinite values, and texts that are not JSON floats,
        // which go through the parser.
        texts.extend(
            [
                "9e999",
                "-9e999",
                "9.0e+999",
                "-9.0e+999",
                "100",
                "-0",
                "1.",
                ".5",
                "01.5",
                "1e",
                "1e+",
                "-",
                "",
                "1.5x",
                "Infinity",
                "NaN",
            ]
            .map(String::from),
        );
        for text in &texts {
            match (Jsonb::from_number_text(text), Jsonb::from_str(text)) {
                (Ok(direct), Ok(parsed)) => assert_eq!(direct.data, parsed.data, "{text}"),
                (Err(_), Err(_)) => {}
                (direct, parsed) => panic!("{text}: {direct:?} and {parsed:?}"),
            }
        }
    }

    /// The element that the parser makes for `text` quoted as a JSON string.
    fn parse_string_literal(text: &str) -> Jsonb {
        let mut quoted = String::from("\"");
        for c in text.chars() {
            match c {
                '"' | '\\' => {
                    quoted.push('\\');
                    quoted.push(c);
                }
                '\u{8}' => quoted.push_str("\\b"),
                '\t' => quoted.push_str("\\t"),
                '\n' => quoted.push_str("\\n"),
                '\u{c}' => quoted.push_str("\\f"),
                '\r' => quoted.push_str("\\r"),
                c if c <= '\u{1f}' => quoted.push_str(&format!("\\u{:04x}", c as u32)),
                c => quoted.push(c),
            }
        }
        quoted.push('"');
        Jsonb::from_str(&quoted).unwrap()
    }

    #[test]
    fn string_literal_is_the_element_the_parser_makes() {
        let long = "x".repeat(300);
        let longer = "y\\".repeat(40_000);
        let texts = [
            "",
            "a",
            "hello world",
            "exactly 11b",
            "twelve bytes",
            "say \"hi\"",
            "C:\\dir\\file",
            "tab\there",
            "line\nbreak",
            "nul\0inside",
            "\u{1f}\"\\",
            "\"\\\u{1}",
            "é ü 你好 😀",
            "\u{7f}",
            long.as_str(),
            longer.as_str(),
        ];
        for text in texts {
            assert_eq!(
                Jsonb::from_string_literal(text).unwrap().data,
                parse_string_literal(text).data,
                "{text:?}"
            );
        }
    }

    #[test]
    fn integer_is_the_element_the_parser_makes() {
        let mut ints = vec![i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1];
        for digits in 0..19 {
            let power = 10i64.pow(digits);
            ints.extend([power - 1, power, power + 1, -power + 1, -power, -power - 1]);
        }
        for int in ints {
            assert_eq!(
                Jsonb::from_i64(int).unwrap().data,
                Jsonb::from_str(&int.to_string()).unwrap().data,
                "{int}"
            );
        }
    }

    #[test]
    fn test_null_serialization() {
        // Create JSONB with null value
        let mut jsonb = Jsonb::new(10).unwrap();
        jsonb.data.push(ElementType::NULL as u8);

        // Test serialization
        let json_str = jsonb.to_string().unwrap();
        assert_eq!(json_str, "null");

        // Test round-trip
        let reparsed = Jsonb::from_str("null").unwrap();
        assert_eq!(reparsed.data[0], ElementType::NULL as u8);
    }

    #[test]
    fn test_boolean_serialization() {
        // True
        let mut jsonb_true = Jsonb::new(10).unwrap();
        jsonb_true.data.push(ElementType::TRUE as u8);
        assert_eq!(jsonb_true.to_string().unwrap(), "true");

        // False
        let mut jsonb_false = Jsonb::new(10).unwrap();
        jsonb_false.data.push(ElementType::FALSE as u8);
        assert_eq!(jsonb_false.to_string().unwrap(), "false");

        // Round-trip
        let true_parsed = Jsonb::from_str("true").unwrap();
        assert_eq!(true_parsed.data[0], ElementType::TRUE as u8);

        let false_parsed = Jsonb::from_str("false").unwrap();
        assert_eq!(false_parsed.data[0], ElementType::FALSE as u8);
    }

    #[test]
    fn test_integer_serialization() {
        // Standard integer
        let parsed = Jsonb::from_str("42").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "42");

        // Negative integer
        let parsed = Jsonb::from_str("-123").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "-123");

        // Zero
        let parsed = Jsonb::from_str("0").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "0");

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::INT));
    }

    #[test]
    fn test_json5_integer_serialization() {
        // Hexadecimal notation
        let parsed = Jsonb::from_str("0x1A").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "26"); // Should convert to decimal

        // Positive sign (JSON5)
        let parsed = Jsonb::from_str("+42").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "42");

        // Negative hexadecimal
        let parsed = Jsonb::from_str("-0xFF").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "-255");

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::INT5));
    }

    #[test]
    fn test_int5_with_multibyte_utf8_does_not_panic() {
        // Regression test for fuzzer crash: serialize_int5 would panic on string
        // slicing when the payload contained multi-byte UTF-8 characters.
        // The fix uses byte-level checks for hex prefix detection.

        // Construct malformed JSONB: INT5 header followed by UTF-8 with multi-byte chars
        // Header: (6 << 4) | 4 = 0x64 (INT5 element, 6 bytes payload)
        // Payload: "T" + U+F5D3 (3-byte UTF-8) + "?]"
        let data: Vec<u8> = vec![
            0x64, // INT5 header, 6 bytes payload
            84,   // 'T'
            239, 151, 147, // U+F5D3 (3-byte UTF-8 char)
            63,  // '?'
            93,  // ']'
        ];

        let jsonb = Jsonb::from_raw_data(&data).expect(crate::alloc::ALLOC_ERR_MSG);
        // This should not panic - the fix uses byte-level checks that handle
        // non-ASCII safely. The malformed data is rejected as invalid INT5,
        // matching SQLite's "malformed JSON" behavior.
        let err = jsonb.to_string().unwrap_err();
        assert!(err.to_string().contains("malformed JSON"));
    }

    #[test]
    fn test_to_string_propagates_errors() {
        // Valid JSONB should succeed
        let valid = Jsonb::from_str(r#"{"key": "value"}"#).unwrap();
        assert!(valid.to_string().is_ok());

        // Malformed JSONB with invalid element type should error
        let malformed = Jsonb::from_raw_data(&[0xFF]).expect(crate::alloc::ALLOC_ERR_MSG);
        let err = malformed.to_string().unwrap_err();
        assert!(err.to_string().contains("Invalid element type"));

        // Malformed INT5 with non-numeric content should error
        let bad_int5 = Jsonb::from_raw_data(&[
            0x34, // INT5 header, 3 bytes payload
            b'a', b'b', b'c', // not a valid number
        ])
        .expect(crate::alloc::ALLOC_ERR_MSG);
        let err = bad_int5.to_string().unwrap_err();
        assert!(err.to_string().contains("malformed JSON"));

        // Empty INT5 payload should error
        let empty_int5 = Jsonb::from_raw_data(&[
            0x04, // INT5 header, 0 bytes payload
        ])
        .expect(crate::alloc::ALLOC_ERR_MSG);
        let err = empty_int5.to_string().unwrap_err();
        assert!(err.to_string().contains("malformed JSON"));

        // Sign-only INT5 payload should error
        let sign_only_int5 = Jsonb::from_raw_data(&[
            0x14, // INT5 header, 1 byte payload
            b'+',
        ])
        .expect(crate::alloc::ALLOC_ERR_MSG);
        let err = sign_only_int5.to_string().unwrap_err();
        assert!(err.to_string().contains("malformed JSON"));

        let minus_only_int5 = Jsonb::from_raw_data(&[
            0x14, // INT5 header, 1 byte payload
            b'-',
        ])
        .expect(crate::alloc::ALLOC_ERR_MSG);
        let err = minus_only_int5.to_string().unwrap_err();
        assert!(err.to_string().contains("malformed JSON"));
    }

    #[test]
    fn escaped_bytes_end_the_plain_part_of_a_double_quoted_string() {
        assert_eq!(make_plain_string_end_table(b'"'), ESCAPED_IN_TEXT);
    }

    #[test]
    fn byte_scans_give_the_offset_of_the_first_special_byte() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let special = [b'"', b'\'', b'\\', 0x00, 0x1F, 0x20, 0x7F, 0x80, 0xFF, b'a'];
        for len in 0..80 {
            for _ in 0..50 {
                let input: Vec<u8> = (0..len)
                    .map(|_| match next() % 8 {
                        0 => special[(next() % special.len() as u64) as usize],
                        _ => b'a' + (next() % 26) as u8,
                    })
                    .collect();
                for quote in [b'"', b'\''] {
                    for start in 0..=len {
                        let rest = &input[start..];
                        let expected = rest
                            .iter()
                            .position(|&c| c == quote || c == b'\\' || c < 0x20)
                            .unwrap_or(rest.len());
                        assert_eq!(plain_part_len(rest, quote), expected, "{rest:?} {quote}");
                    }
                }
                for start in 0..=len {
                    let rest = &input[start..];
                    for limit in [0, rest.len() / 2, rest.len().saturating_sub(1), rest.len()] {
                        let part = &rest[..limit];
                        let control = part.iter().position(|&c| c < 0x20);
                        let escaped = part
                            .iter()
                            .position(|&c| c < 0x20 || c == b'"' || c == b'\\');
                        assert_eq!(
                            escape_free_len(rest, limit, false),
                            control.unwrap_or(limit),
                            "{rest:?} {limit}"
                        );
                        assert_eq!(
                            escape_free_len(rest, limit, true),
                            escaped.unwrap_or(limit),
                            "{rest:?} {limit}"
                        );
                    }
                }
            }
        }
    }

    /// The payload of a string with escapes is the input between the quotes,
    /// and the element type tells which escapes the payload holds.
    #[test]
    fn escaped_strings_keep_their_input_bytes_as_the_payload() {
        let long = "x".repeat(300);
        let longer = "y".repeat(70_000);
        let cases = [
            (
                r#""a\nb""#.to_string(),
                ElementType::TEXTJ,
                r#"a\nb"#.to_string(),
            ),
            (
                r#""\u00e9x""#.to_string(),
                ElementType::TEXTJ,
                r#"\u00e9x"#.to_string(),
            ),
            (
                r#""a\"b\\c\/""#.to_string(),
                ElementType::TEXTJ,
                r#"a\"b\\c\/"#.to_string(),
            ),
            (
                "\"a\\\r\nb\"".to_string(),
                ElementType::TEXT5,
                "a\\\r\nb".to_string(),
            ),
            // A JSON5 escape before a standard escape keeps the string TEXT5.
            (
                r#""\x41\n""#.to_string(),
                ElementType::TEXT5,
                r#"\x41\n"#.to_string(),
            ),
            (
                r#""\n\v""#.to_string(),
                ElementType::TEXT5,
                r#"\n\v"#.to_string(),
            ),
            (
                r#"'it\'s'"#.to_string(),
                ElementType::TEXT5,
                r#"it\'s"#.to_string(),
            ),
            (
                "\"a\u{1}b\"".to_string(),
                ElementType::TEXT5,
                "a\u{1}b".to_string(),
            ),
            (
                "\"\\u2028\u{2028}\"".to_string(),
                ElementType::TEXTJ,
                "\\u2028\u{2028}".to_string(),
            ),
            (
                format!("\"\\t{long}\""),
                ElementType::TEXTJ,
                format!("\\t{long}"),
            ),
            (
                format!("[\"{long}\\\"\"]"),
                ElementType::ARRAY,
                String::new(),
            ),
            (
                format!("\"{longer}\\n\""),
                ElementType::TEXTJ,
                format!("{longer}\\n"),
            ),
        ];
        for (input, element_type, payload) in cases {
            let json = Jsonb::from_str(&input).unwrap();
            let (header, header_size) = JsonbHeader::from_slice(0, json.as_bytes()).unwrap();
            assert_eq!(header.element_type(), element_type, "{input:?}");
            assert_eq!(header_size + header.payload_size(), json.len(), "{input:?}");
            if element_type != ElementType::ARRAY {
                assert_eq!(
                    &json.as_bytes()[header_size..],
                    payload.as_bytes(),
                    "{input:?}"
                );
            }
            // The JSON text of a string with standard escapes is the input.
            // The JSON text of a TEXT5 string has other escapes.
            if element_type == ElementType::TEXTJ {
                assert_eq!(json.to_string().unwrap(), input, "{input:?}");
            }
        }
    }

    /// A single-quoted string with a raw double quote in its payload is
    /// TEXT5, with or without other escapes: TEXT and TEXTJ payloads hold
    /// their double quotes as escapes already, so a raw one would be
    /// copied into the JSON text unescaped. SQLite writes TEXT5 here.
    #[test]
    fn single_quoted_string_with_raw_double_quote_is_text5() {
        for (input, expected) in [
            (r#"'a"\nb'"#, ElementType::TEXT5),
            (r#"'a\n"\tb'"#, ElementType::TEXT5),
            (r#"'a\"\nb'"#, ElementType::TEXTJ),
        ] {
            let json = Jsonb::from_str(input).unwrap();
            let header = JsonbHeader::from_slice(0, &json.data).unwrap().0;
            assert_eq!(header.0, expected, "{input:?}");
        }
        let cases = [
            ("'a\"b'", "\"a\\\"b\""),
            ("'\"'", "\"\\\"\""),
            ("'a\\n\"b'", "\"a\\n\\\"b\""),
            ("['s\"q']", "[\"s\\\"q\"]"),
        ];
        for (input, expected_json) in cases {
            let json = Jsonb::from_str(input).unwrap();
            assert_eq!(json.to_string().unwrap(), expected_json, "{input:?}");
        }
        let json = Jsonb::from_str("'a\\n\"b'").unwrap();
        let header = JsonbHeader::from_slice(0, &json.data).unwrap().0;
        assert!(matches!(header.0, ElementType::TEXT5));
        let json = Jsonb::from_str("'a\"b'").unwrap();
        let header = JsonbHeader::from_slice(0, &json.data).unwrap().0;
        assert!(matches!(header.0, ElementType::TEXT5));
    }

    #[test]
    fn escaped_payload_size_limit_is_checked() {
        let max = crate::Value::MAX_BLOB_LENGTH as usize;
        assert_eq!(add_escaped_payload_size(max - 5, 0), Some(max));
        assert_eq!(add_escaped_payload_size(max - 4, 0), None);
        assert_eq!(add_escaped_payload_size(max - 1, b'a'), Some(max - 1));
        assert_eq!(add_escaped_payload_size(max, b'a'), Some(max));
        assert_eq!(add_escaped_payload_size(max - 1, b'\n'), Some(max));
        assert_eq!(add_escaped_payload_size(max, b'\n'), None);
        assert_eq!(add_escaped_payload_size(max, 0x01), None);
        assert_eq!(add_escaped_payload_size(usize::MAX, b'a'), None);
    }

    #[test]
    fn test_reserved_element_types_rejected() {
        for value in [13_u8, 14, 15] {
            let err = ElementType::try_from(value).unwrap_err();
            assert!(err.to_string().contains("Invalid element type"));
        }
    }

    #[test]
    fn test_float_serialization() {
        // Standard float
        let parsed = Jsonb::from_str("3.14159").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "3.14159");

        // Negative float
        let parsed = Jsonb::from_str("-2.718").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "-2.718");

        // Scientific notation
        let parsed = Jsonb::from_str("6.022e23").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "6.022e23");

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::FLOAT));
    }

    #[test]
    fn test_json5_float_serialization() {
        // Leading decimal point
        let parsed = Jsonb::from_str(".123").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "0.123");

        // Trailing decimal point
        let parsed = Jsonb::from_str("42.").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "42.0");

        // Plus sign in exponent
        let parsed = Jsonb::from_str("1.5e+10").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "1.5e+10");

        // Infinity renders as SQLite's short form
        let parsed = Jsonb::from_str("Infinity").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "9e999");

        // Negative Infinity
        let parsed = Jsonb::from_str("-Infinity").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "-9e999");

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::FLOAT5));
    }

    #[test]
    fn test_string_serialization() {
        // Simple string
        let parsed = Jsonb::from_str(r#""hello world""#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""hello world""#);

        // String with escaped characters
        let parsed = Jsonb::from_str(r#""hello\nworld""#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""hello\nworld""#);

        // Unicode escape
        let parsed = Jsonb::from_str(r#""hello\u0020world""#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""hello\u0020world""#);

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::TEXTJ));
    }

    #[test]
    fn test_json5_string_serialization() {
        // Single quotes
        let parsed = Jsonb::from_str("'hello world'").unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""hello world""#);

        // Hex escape
        let parsed = Jsonb::from_str(r#"'\x41\x42\x43'"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""\u0041\u0042\u0043""#);

        // Multiline string with line continuation
        let parsed = Jsonb::from_str(
            r#""hello \
world""#,
        )
        .unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""hello world""#);

        // Escaped single quote
        let parsed = Jsonb::from_str(r#"'Don\'t worry'"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#""Don't worry""#);

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::TEXT5));

        // Multi-byte UTF-8 alongside a raw control byte (regression for #7786:
        // TEXT5 serialization was casting each raw byte to `char`, corrupting
        // multi-byte UTF-8 sequences).
        let json_input = "\"ä\nworld\"";
        let parsed = Jsonb::from_str(json_input).unwrap();
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::TEXT5));
        assert_eq!(parsed.to_string().unwrap(), "\"ä\\nworld\"");
    }

    #[test]
    fn test_array_serialization() {
        // Empty array
        let parsed = Jsonb::from_str("[]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[]");

        // Simple array
        let parsed = Jsonb::from_str("[1,2,3]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[1,2,3]");

        // Nested array
        let parsed = Jsonb::from_str("[[1,2],[3,4]]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[[1,2],[3,4]]");

        // Mixed types array
        let parsed = Jsonb::from_str(r#"[1,"text",true,null,{"key":"value"}]"#).unwrap();
        assert_eq!(
            parsed.to_string().unwrap(),
            r#"[1,"text",true,null,{"key":"value"}]"#
        );

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::ARRAY));
    }

    #[test]
    fn test_json5_array_serialization() {
        // Trailing comma
        let parsed = Jsonb::from_str("[1,2,3,]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[1,2,3]");

        // Comments in array
        let parsed = Jsonb::from_str("[1,/* comment */2,3]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[1,2,3]");

        // Line comment in array
        let parsed = Jsonb::from_str("[1,// line comment\n2,3]").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[1,2,3]");
    }

    #[test]
    fn test_object_serialization() {
        // Empty object
        let parsed = Jsonb::from_str("{}").unwrap();
        assert_eq!(parsed.to_string().unwrap(), "{}");

        // Simple object
        let parsed = Jsonb::from_str(r#"{"key":"value"}"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"key":"value"}"#);

        // Multiple properties
        let parsed = Jsonb::from_str(r#"{"a":1,"b":2,"c":3}"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"a":1,"b":2,"c":3}"#);

        // Nested object
        let parsed = Jsonb::from_str(r#"{"outer":{"inner":"value"}}"#).unwrap();
        assert_eq!(
            parsed.to_string().unwrap(),
            r#"{"outer":{"inner":"value"}}"#
        );

        // Mixed values
        let parsed =
            Jsonb::from_str(r#"{"str":"text","num":42,"bool":true,"null":null,"arr":[1,2]}"#)
                .unwrap();
        assert_eq!(
            parsed.to_string().unwrap(),
            r#"{"str":"text","num":42,"bool":true,"null":null,"arr":[1,2]}"#
        );

        // Verify correct type
        let header = JsonbHeader::from_slice(0, &parsed.data).unwrap().0;
        assert!(matches!(header.0, ElementType::OBJECT));
    }

    #[test]
    fn test_json5_object_serialization() {
        // Unquoted keys
        let parsed = Jsonb::from_str("{key:\"value\"}").unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"key":"value"}"#);

        // Trailing comma
        let parsed = Jsonb::from_str(r#"{"a":1,"b":2,}"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"a":1,"b":2}"#);

        // Comments in object
        let parsed = Jsonb::from_str(r#"{"a":1,/*comment*/"b":2}"#).unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"a":1,"b":2}"#);

        // Single quotes for keys and values
        let parsed = Jsonb::from_str("{'a':'value'}").unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"a":"value"}"#);
    }

    #[test]
    fn test_complex_json() {
        let complex_json = r#"{
            "string": "Hello, world!",
            "number": 42,
            "float": 3.14159,
            "boolean": true,
            "null": null,
            "array": [1, 2, 3, "text", {"nested": "object"}],
            "object": {
                "key1": "value1",
                "key2": [4, 5, 6],
                "key3": {
                    "nested": true
                }
            }
        }"#;

        let parsed = Jsonb::from_str(complex_json).unwrap();
        // Round-trip test
        let reparsed = Jsonb::from_str(&parsed.to_string().unwrap()).unwrap();
        assert_eq!(parsed.to_string().unwrap(), reparsed.to_string().unwrap());
    }

    #[test]
    fn test_error_handling() {
        // Invalid JSON syntax
        assert!(Jsonb::from_str("{").is_err());
        assert!(Jsonb::from_str("[").is_err());
        assert!(Jsonb::from_str("}").is_err());
        assert!(Jsonb::from_str("]").is_err());

        assert!(Jsonb::from_str(r#"{"a":"55,"b":72}"#).is_err());

        assert!(Jsonb::from_str(r#"{"a":"55",,"b":72}"#).is_err());

        // Unclosed string
        assert!(Jsonb::from_str(r#"{"key":"value"#).is_err());

        // Invalid number format
        assert!(Jsonb::from_str("01234").is_err()); // Leading zero not allowed in JSON

        // Invalid escape sequence
        assert!(Jsonb::from_str(r#""\z""#).is_err());

        // Missing colon in object
        assert!(Jsonb::from_str(r#"{"key" "value"}"#).is_err());

        // Trailing characters
        assert!(Jsonb::from_str(r#"{"key":"value"} extra"#).is_err());
    }

    #[test]
    fn test_depth_limit() {
        // Create a JSON string that exceeds MAX_JSON_DEPTH
        let mut deep_json = String::from("[");
        for _ in 0..MAX_JSON_DEPTH + 1 {
            deep_json.push('[');
        }
        for _ in 0..MAX_JSON_DEPTH + 1 {
            deep_json.push(']');
        }
        deep_json.push(']');

        // Should fail due to exceeding depth limit
        assert!(Jsonb::from_str(&deep_json).is_err());
    }

    #[test]
    fn test_header_encoding() {
        // Small payload (fits in 4 bits)
        let header = JsonbHeader::new(ElementType::TEXT, 5);
        let bytes = header.into_bytes().as_bytes().to_vec();
        assert_eq!(bytes[0], (5 << 4) | (ElementType::TEXT as u8));

        // Medium payload (8-bit)
        let header = JsonbHeader::new(ElementType::TEXT, 200);
        let bytes = header.into_bytes().as_bytes().to_vec();
        assert_eq!(
            bytes[0],
            (SIZE_MARKER_8BIT << 4) | (ElementType::TEXT as u8)
        );
        assert_eq!(bytes[1], 200);

        // Large payload (16-bit)
        let header = JsonbHeader::new(ElementType::TEXT, 40000);
        let bytes = header.into_bytes().as_bytes().to_vec();
        assert_eq!(
            bytes[0],
            (SIZE_MARKER_16BIT << 4) | (ElementType::TEXT as u8)
        );
        assert_eq!(bytes[1], (40000 >> 8) as u8);
        assert_eq!(bytes[2], (40000 & 0xFF) as u8);

        // Extra large payload (32-bit)
        let header = JsonbHeader::new(ElementType::TEXT, 70000);
        let bytes = header.into_bytes().as_bytes().to_vec();
        assert_eq!(
            bytes[0],
            (SIZE_MARKER_32BIT << 4) | (ElementType::TEXT as u8)
        );
        assert_eq!(bytes[1], (70000 >> 24) as u8);
        assert_eq!(bytes[2], ((70000 >> 16) & 0xFF) as u8);
        assert_eq!(bytes[3], ((70000 >> 8) & 0xFF) as u8);
        assert_eq!(bytes[4], (70000 & 0xFF) as u8);
    }

    #[test]
    fn test_header_decoding() {
        // Create sample data with various headers
        let data = vec![
            (5 << 4) | (ElementType::TEXT as u8),
            (SIZE_MARKER_8BIT << 4) | (ElementType::ARRAY as u8),
            150,
            (SIZE_MARKER_16BIT << 4) | (ElementType::OBJECT as u8),
            0x98,
            0x68,
        ];

        // Parse and verify each header
        let (header1, offset1) = JsonbHeader::from_slice(0, &data).unwrap();
        assert_eq!(offset1, 1);
        assert_eq!(header1.0, ElementType::TEXT);
        assert_eq!(header1.1, 5);

        let (header2, offset2) = JsonbHeader::from_slice(1, &data).unwrap();
        assert_eq!(offset2, 2);
        assert_eq!(header2.0, ElementType::ARRAY);
        assert_eq!(header2.1, 150);

        let (header3, offset3) = JsonbHeader::from_slice(3, &data).unwrap();
        assert_eq!(offset3, 3);
        assert_eq!(header3.0, ElementType::OBJECT);
        assert_eq!(header3.1, 0x9868); // 39000
    }

    #[test]
    fn test_unicode_escapes() {
        // Basic unicode escape
        let parsed = Jsonb::from_str(r#""\u00A9""#).unwrap(); // Copyright symbol
        assert_eq!(parsed.to_string().unwrap(), r#""\u00A9""#);

        // Non-BMP character (surrogate pair)
        let parsed = Jsonb::from_str(r#""\uD83D\uDE00""#).unwrap(); // Smiley emoji
        assert_eq!(parsed.to_string().unwrap(), r#""\uD83D\uDE00""#);
    }

    #[test]
    fn test_json5_comments() {
        // Line comments
        let parsed = Jsonb::from_str(
            r#"{
            // This is a line comment
            "key": "value"
        }"#,
        )
        .unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"key":"value"}"#);

        // Block comments
        let parsed = Jsonb::from_str(
            r#"{
            /* This is a
               block comment */
            "key": "value"
        }"#,
        )
        .unwrap();
        assert_eq!(parsed.to_string().unwrap(), r#"{"key":"value"}"#);

        // Comments inside array
        let parsed = Jsonb::from_str(
            r#"[1, // Comment
                                       2, /* Another comment */ 3]"#,
        )
        .unwrap();
        assert_eq!(parsed.to_string().unwrap(), "[1,2,3]");
    }

    #[test]
    fn test_whitespace_handling() {
        // Various whitespace patterns
        let json_with_whitespace = r#"
        {
            "key1"    :    "value1"   ,
             "key2": [   1,    2,    3   ]  ,
            "key3":   {
                "nested"   :   true
            }
        }
        "#;

        let parsed = Jsonb::from_str(json_with_whitespace).unwrap();
        assert_eq!(
            parsed.to_string().unwrap(),
            r#"{"key1":"value1","key2":[1,2,3],"key3":{"nested":true}}"#
        );
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn first_marked_byte_neon_agrees_with_the_table_scan() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for len in [0usize, 1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 255] {
            for _ in 0..50 {
                let mut buf = vec![0u8; len];
                for b in &mut buf {
                    *b = (next() & 0xFF) as u8;
                }
                if len > 0 {
                    buf[(next() as usize) % len] = b'"';
                    buf[(next() as usize) % len] = b'\\';
                    buf[(next() as usize) % len] = 0x07;
                }
                for limit in [0, len / 2, len] {
                    let expected = (0..limit)
                        .find(|&i| ESCAPED_IN_TEXT[buf[i] as usize])
                        .unwrap_or(limit);
                    assert_eq!(
                        first_marked_byte::<true, true>(&buf, limit, b'"', &ESCAPED_IN_TEXT),
                        expected,
                        "bounded len={len} limit={limit} buf={buf:?}"
                    );
                    let expected = (0..limit)
                        .find(|&i| ESCAPED_IN_TEXTJ[buf[i] as usize])
                        .unwrap_or(limit);
                    assert_eq!(
                        first_marked_byte::<false, true>(&buf, limit, 0, &ESCAPED_IN_TEXTJ),
                        expected,
                        "bounded plain len={len} limit={limit} buf={buf:?}"
                    );
                    let expected = (0..len)
                        .find(|&i| ESCAPED_IN_TEXT[buf[i] as usize])
                        .unwrap_or(len);
                    assert_eq!(
                        first_marked_byte::<true, false>(&buf, len, b'"', &ESCAPED_IN_TEXT),
                        expected,
                        "unbounded len={len} buf={buf:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_binary_roundtrip() {
        // Test that binary data can be round-tripped through the JSONB format
        let original = r#"{"test":"value","array":[1,2,3]}"#;
        let parsed = Jsonb::from_str(original).unwrap();
        let binary_data = parsed.data;

        // Create a new Jsonb from the binary data
        let from_binary = Jsonb::from_raw_data(&binary_data).expect(crate::alloc::ALLOC_ERR_MSG);
        assert_eq!(from_binary.to_string().unwrap(), original);
    }

    #[test]
    fn test_large_json() {
        // Generate a large JSON with many elements
        let mut large_array = String::from("[");
        for i in 0..1000 {
            large_array.push_str(&format!("{i}"));
            if i < 999 {
                large_array.push(',');
            }
        }
        large_array.push(']');

        let parsed = Jsonb::from_str(&large_array).unwrap();
        assert!(parsed.to_string().unwrap().starts_with("[0,1,2,"));
        assert!(parsed.to_string().unwrap().ends_with("998,999]"));
    }

    #[test]
    fn test_jsonb_is_valid() {
        // Valid JSONB
        let jsonb = Jsonb::from_str(r#"{"test":"value"}"#).unwrap();
        assert!(jsonb.element_type().is_ok());

        // Invalid JSONB (manually corrupted)
        let mut invalid = jsonb.data;
        if !invalid.is_empty() {
            invalid[0] = 0xFF; // Invalid element type
            let jsonb = Jsonb::from_raw_data(&invalid).expect(crate::alloc::ALLOC_ERR_MSG);
            assert!(jsonb.element_type().is_err());
        }
    }

    #[test]
    fn test_special_characters_in_strings() {
        // Test handling of various special characters
        let json = r#"{
            "escaped_quotes": "He said \"Hello\"",
            "backslashes": "C:\\Windows\\System32",
            "control_chars": "\b\f\n\r\t",
            "unicode": "\u00A9 2023"
        }"#;

        let parsed = Jsonb::from_str(json).unwrap();
        let result = parsed.to_string().unwrap();

        assert!(result.contains(r#""escaped_quotes":"He said \"Hello\"""#));
        assert!(result.contains(r#""backslashes":"C:\\Windows\\System32""#));
        assert!(result.contains(r#""control_chars":"\b\f\n\r\t""#));
        assert!(result.contains(r#""unicode":"\u00A9 2023""#));
    }

    #[test]
    fn test_malformed_jsonb_payload_size_overflow() {
        // Test that malformed JSONB data with extremely large payload sizes
        // does not cause a panic due to integer overflow.
        // This creates JSONB data with a header indicating a payload size
        // that would overflow when added to the cursor position.
        //
        // Header format: lower 4 bits = element type, upper 4 bits = size marker
        // When upper 4 bits = 0xF (15), the payload size follows as 8 bytes

        let expected_error = "Invalid JSONB: payload size overflow";

        // Test TEXT type (0x7) with overflow payload size
        // Header: 0xF7 = TEXT type (0x7) with 8-byte size marker (0xF)
        let malformed_text: Vec<u8> = vec![
            0xF7, // TEXT with 8-byte size (header_size=15)
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // u64::MAX as payload size
            b'a', b'b', b'c', // some actual data (doesn't matter, cursor+len will overflow)
        ];
        let jsonb = Jsonb::from_raw_data(&malformed_text).expect(crate::alloc::ALLOC_ERR_MSG);
        let result = jsonb.to_string();
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains(expected_error),
            "TEXT overflow should report payload size overflow"
        );

        // Test ARRAY type (0xB = 11) with overflow payload size
        // Header: 0xFB = ARRAY type (0xB) with 8-byte size marker (0xF)
        let malformed_array: Vec<u8> = vec![
            0xFB, // ARRAY with 8-byte size (header_size=15)
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // u64::MAX as payload size
            0x01, // NULL element inside (doesn't matter, cursor+len will overflow)
        ];
        let jsonb = Jsonb::from_raw_data(&malformed_array).expect(crate::alloc::ALLOC_ERR_MSG);
        let result = jsonb.to_string();
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains(expected_error),
            "ARRAY overflow should report payload size overflow"
        );

        // Test OBJECT type (0xC = 12) with overflow payload size
        // Header: 0xFC = OBJECT type (0xC) with 8-byte size marker (0xF)
        let malformed_object: Vec<u8> = vec![
            0xFC, // OBJECT with 8-byte size (header_size=15)
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // u64::MAX as payload size
            0x17, b'k', // TEXT key "k" (doesn't matter, cursor+len will overflow)
        ];
        let jsonb = Jsonb::from_raw_data(&malformed_object).expect(crate::alloc::ALLOC_ERR_MSG);
        let result = jsonb.to_string();
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains(expected_error),
            "OBJECT overflow should report payload size overflow"
        );
    }
}

#[cfg(test)]
mod path_operations_tests {
    use super::*;
    use crate::json::path::{JsonPath, PathElement};
    use std::borrow::Cow;

    // Helper function to create a simple JsonPath
    fn create_path(elements: Vec<PathElement>) -> JsonPath {
        JsonPath { elements }
    }

    #[test]
    fn test_navigate_root_path() {
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the root
        let path = create_path(vec![PathElement::Root()]);

        // Navigate to the path
        let result = jsonb.navigate_path(&path, PathOperationMode::ReplaceExisting);

        // Verify navigation succeeds
        let stack = result.unwrap().unwrap();
        assert_eq!(stack.len(), 1);
        assert_eq!(stack[0].field_value_index, 0);
        assert_eq!(stack[0].field_key_index, JsonLocationKind::DocumentRoot);
    }

    #[test]
    fn test_navigate_object_property() {
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the "name" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("name"), false),
        ]);

        // Navigate to the path
        let result = jsonb.navigate_path(&path, PathOperationMode::ReplaceExisting);

        // Verify navigation succeeds and points to the correct value
        let stack = result.unwrap().unwrap();
        assert_eq!(stack.len(), 2);

        // Verify we can get the value at this position
        let name_index = stack[1].field_value_index;
        let (header, header_size) = jsonb.read_header(name_index).unwrap();
        assert_eq!(header.0, ElementType::TEXT);

        // Extract the actual string value to verify
        let text_bytes = &jsonb.data[name_index + header_size..name_index + header_size + header.1];
        let text = std::str::from_utf8(text_bytes).unwrap();
        assert_eq!(text, "John");
    }

    #[test]
    fn test_navigate_nested_object_property() {
        let json_str = r#"{"person": {"name": "John", "age": 30}}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the nested "name" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("person"), false),
            PathElement::Key(Cow::Borrowed("name"), false),
        ]);

        // Navigate to the path
        let result = jsonb.navigate_path(&path, PathOperationMode::ReplaceExisting);

        // Verify navigation succeeds
        let stack = result.unwrap().unwrap();
        assert_eq!(stack.len(), 3);
    }

    #[test]
    fn test_navigate_array_element() {
        let json_str = r#"{"items": [10, 20, 30]}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the second array element (index 1)
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("items"), false),
            PathElement::ArrayLocator(Some(1)),
        ]);

        // Navigate to the path
        let result = jsonb.navigate_path(&path, PathOperationMode::ReplaceExisting);

        // Verify navigation succeeds
        let stack = result.unwrap().unwrap();
        assert_eq!(stack.len(), 2);

        // Verify we can get the value at the array position
        assert!(stack[1].has_specific_index());
        let array_element_index = stack[1].get_array_index().unwrap();
        let (header, header_size) = jsonb.read_header(array_element_index).unwrap();
        assert_eq!(header.0, ElementType::INT);

        // Extract the actual integer value to verify
        let int_bytes = &jsonb.data
            [array_element_index + header_size..array_element_index + header_size + header.1];
        let int_str = std::str::from_utf8(int_bytes).unwrap();
        assert_eq!(int_str, "20");
    }

    #[test]
    fn test_navigate_negative_array_index() {
        let json_str = r#"{"items": [10, 20, 30]}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the last array element (index -1)
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("items"), false),
            PathElement::ArrayLocator(Some(-1)),
        ]);

        // Navigate to the path
        let result = jsonb.navigate_path(&path, PathOperationMode::ReplaceExisting);

        // Verify navigation succeeds
        let stack = result.unwrap().unwrap();
        assert_eq!(stack.len(), 2);

        // Verify we can get the value at the array position
        assert!(stack[1].has_specific_index());
    }

    #[test]
    fn test_set_operation() {
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a new value to set
        let new_value = Jsonb::from_str("\"Jane\"").unwrap();
        let mut operation = SetOperation::new(new_value, PathOperationMode::Upsert);

        // Create a path to the "name" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("name"), false),
        ]);

        // Execute the operation
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Verify the value was updated
        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"name":"Jane","age":30}"#);
    }

    #[test]
    fn test_insert_operation() {
        let json_str = r#"{"name": "John"}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a new value to insert
        let new_value = Jsonb::from_str("30").unwrap();
        let mut operation = SetOperation::new(new_value, PathOperationMode::InsertNew);

        // Create a path to a new "age" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("age"), false),
        ]);

        // Execute the operation
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Verify the value was inserted
        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"name":"John","age":30}"#);
    }

    #[test]
    fn test_delete_operation() {
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a delete operation
        let mut operation = DeleteOperation;

        // Create a path to the "age" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("age"), false),
        ]);

        // Execute the operation
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Verify the property was deleted
        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"name":"John"}"#);
    }

    #[test]
    fn test_replace_operation() {
        let json_str = r#"{"items": [10, 20, 30]}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a new value to replace with
        let new_value = Jsonb::from_str("50").unwrap();
        let mut operation = SetOperation::new(new_value, PathOperationMode::ReplaceExisting);

        // Create a path to the second array element (index 1)
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("items"), false),
            PathElement::ArrayLocator(Some(1)),
        ]);

        // Execute the operation
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Verify the value was replaced
        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"items":[10,50,30]}"#);
    }

    #[test]
    fn test_find_path_element() {
        let json_str = r#"{"person": {"name": "John", "age": 30}}"#;
        let jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a path to the "person" property
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("person"), false),
        ]);

        let target = find_path_element(jsonb.as_bytes(), &path).unwrap().unwrap();
        let result_str = jsonb.element_to_string(target).unwrap();

        // Verify the search found the correct value
        assert_eq!(result_str, r#"{"name":"John","age":30}"#);
    }

    #[test]
    fn test_error_for_nonexistent_path() {
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a new value to set
        let new_value = Jsonb::from_str("\"Doe\"").unwrap();
        let mut operation = SetOperation::new(new_value, PathOperationMode::ReplaceExisting);

        // Create a path to a non-existent property with ReplaceExisting mode
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("surname"), false),
        ]);

        // Execute the operation - should fail because path doesn't exist
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(false)));
    }

    #[test]
    fn test_deep_nested_path() {
        let json_str = r#"{"level1": {"level2": {"level3": {"value": 42}}}}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Create a new value to set
        let new_value = Jsonb::from_str("100").unwrap();
        let mut operation = SetOperation::new(new_value, PathOperationMode::Upsert);

        // Create a deeply nested path
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("level1"), false),
            PathElement::Key(Cow::Borrowed("level2"), false),
            PathElement::Key(Cow::Borrowed("level3"), false),
            PathElement::Key(Cow::Borrowed("value"), false),
        ]);

        // Execute the operation
        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Verify the deep value was updated
        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(
            updated_json,
            r#"{"level1":{"level2":{"level3":{"value":100}}}}"#
        );
    }

    #[test]
    fn test_path_modes() {
        // Test the different path operation modes

        // 1. ReplaceExisting mode - should fail when path doesn't exist
        let json_str = r#"{"name": "John"}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        let mut operation = SetOperation::new(
            Jsonb::from_str("30").unwrap(),
            PathOperationMode::ReplaceExisting,
        );

        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("age"), false),
        ]);

        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(false)));

        // 2. InsertNew mode - should succeed for new paths
        let json_str = r#"{"name": "John"}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        let mut operation =
            SetOperation::new(Jsonb::from_str("30").unwrap(), PathOperationMode::InsertNew);

        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("age"), false),
        ]);

        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"name":"John","age":30}"#);

        // 3. InsertNew mode - should fail when path already exists
        let mut operation =
            SetOperation::new(Jsonb::from_str("31").unwrap(), PathOperationMode::InsertNew);

        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(false)));

        // 4. Upsert mode - should work for both existing and new paths
        let json_str = r#"{"name": "John", "age": 30}"#;
        let mut jsonb = Jsonb::from_str(json_str).unwrap();

        // Update existing value with Upsert
        let mut operation =
            SetOperation::new(Jsonb::from_str("31").unwrap(), PathOperationMode::Upsert);

        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("age"), false),
        ]);

        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        // Insert new value with Upsert
        let mut operation = SetOperation::new(
            Jsonb::from_str("\"Doe\"").unwrap(),
            PathOperationMode::Upsert,
        );

        let path = create_path(vec![
            PathElement::Root(),
            PathElement::Key(Cow::Borrowed("surname"), false),
        ]);

        let result = jsonb.operate_on_path(&path, &mut operation);
        assert!(matches!(result, Ok(true)));

        let updated_json = jsonb.to_string().unwrap();
        assert_eq!(updated_json, r#"{"name":"John","age":31,"surname":"Doe"}"#);
    }

    #[test]
    fn test_array_len_malformed_overflow() {
        // Test that malformed JSONB with huge payload size doesn't panic.
        // This blob has an 8-byte payload size header (header_size = 15) with
        // a value that would cause overflow when added to the position.
        // Header byte: 0xFB = element type ARRAY (11) + size marker 15 (8-byte size)
        // Followed by 8 bytes of near-max u64 value.
        let malformed: ValueBlob = crate::alloc::vec![
            0xFB, // ARRAY type (11) with 8-byte payload size marker (15 << 4)
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // huge payload size
        ];
        let jsonb = Jsonb { data: malformed };

        // Should return an error instead of panicking with overflow
        let result = jsonb.array_len();
        assert!(result.is_err());
    }

    #[test]
    fn search_gives_the_element_in_the_document() {
        let text = r#"{"a":1,"b":[2,"three"],"c":{"d":null}}"#;
        let doc = Jsonb::from_str(text).unwrap();
        let key = |key| PathElement::Key(Cow::Borrowed(key), false);
        let cases = [
            (vec![PathElement::Root()], Some(text)),
            (vec![PathElement::Root(), key("a")], Some("1")),
            (vec![PathElement::Root(), key("b")], Some(r#"[2,"three"]"#)),
            (
                vec![
                    PathElement::Root(),
                    key("b"),
                    PathElement::ArrayLocator(Some(1)),
                ],
                Some(r#""three""#),
            ),
            (vec![PathElement::Root(), key("c"), key("d")], Some("null")),
            // Paths that find nothing.
            (vec![PathElement::Root(), key("e")], None),
            (
                vec![
                    PathElement::Root(),
                    key("b"),
                    PathElement::ArrayLocator(Some(5)),
                ],
                None,
            ),
        ];
        for (elements, expected) in cases {
            let path = create_path(elements);
            let found = find_path_element(doc.as_bytes(), &path).unwrap();
            assert_eq!(found.is_some(), expected.is_some(), "{path:?}");
            let Some(target) = found else {
                continue;
            };
            let element = doc.as_bytes()[target.start..target.end].to_vec();
            let mut moved = doc.clone();
            moved.keep_only_element(target);
            assert_eq!(moved.data.as_slice(), element.as_slice(), "{path:?}");
            assert_eq!(moved.to_string().unwrap(), expected.unwrap(), "{path:?}");
        }
    }

    /// The search gives the offset of the key of an object member, which
    /// json_each() uses as the id of the member, and no key for an array
    /// element.
    #[test]
    fn search_gives_the_key_of_an_object_member() {
        let doc = Jsonb::from_str(r#"{"a":[1,{"b":2}]}"#).unwrap();
        let key = |key| PathElement::Key(Cow::Borrowed(key), false);
        let path = create_path(vec![PathElement::Root(), key("a")]);
        let target = find_path_element(doc.as_bytes(), &path).unwrap().unwrap();
        // The key "a" follows the 1-byte header of the object.
        assert_eq!(target.key, Some(1));
        let path = create_path(vec![
            PathElement::Root(),
            key("a"),
            PathElement::ArrayLocator(Some(-1)),
            key("b"),
        ]);
        let target = find_path_element(doc.as_bytes(), &path).unwrap().unwrap();
        assert_eq!(doc.element_to_string(target).unwrap(), "2");
        let path = create_path(vec![
            PathElement::Root(),
            key("a"),
            PathElement::ArrayLocator(Some(0)),
        ]);
        let target = find_path_element(doc.as_bytes(), &path).unwrap().unwrap();
        assert_eq!(target.key, None);
        let path = create_path(vec![
            PathElement::Root(),
            key("a"),
            PathElement::ArrayLocator(Some(-3)),
        ]);
        assert_eq!(find_path_element(doc.as_bytes(), &path).unwrap(), None);
    }

    /// A child element whose declared size runs past the buffer must not reach
    /// the slice of a path search or the `drain` in `DeleteOperation`.
    ///
    /// Blob-sourced documents are validated on the way in, so no SQL input
    /// reaches these ranges today. The checks exist because the sizes are
    /// caller-controlled and a range derived from them must not depend on a
    /// validation pass having run somewhere else: that coupling is what made
    /// the sibling `from_utf8_unchecked` defect undefined behaviour rather than
    /// a clean error.
    #[test]
    fn malformed_element_size_is_rejected_before_slicing() {
        // ARRAY (type 11, inline payload size 8) whose single child is a TEXT5
        // with a 1-byte size marker declaring 200 bytes, in a 9-byte buffer.
        let path = create_path(vec![
            PathElement::Root(),
            PathElement::ArrayLocator(Some(0)),
        ]);

        let data = [0x8B, 0xC7, 0xC8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
        assert!(
            find_path_element(&data, &path).is_err(),
            "oversized child size must not be sliced out of bounds"
        );

        let mut jsonb = Jsonb {
            data: crate::alloc::vec![0x8B, 0xC7, 0xC8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
        };
        let mut delete = DeleteOperation;
        assert!(
            matches!(jsonb.operate_on_path(&path, &mut delete), Ok(false)),
            "oversized child size must not be drained out of bounds"
        );
    }

    #[test]
    fn element_end_rejects_overflow_and_out_of_range() {
        let jsonb = Jsonb {
            data: crate::alloc::vec![0x0C, 0x00],
        };

        // Sum overflows usize (the 8-byte size marker can declare this).
        assert!(jsonb.element_end(1, &[usize::MAX, 2]).is_err());
        // Sum is representable but past the 2-byte buffer.
        assert!(jsonb.element_end(0, &[3]).is_err());
        // Exactly the end of the buffer is in range.
        assert!(jsonb.element_end(0, &[2]).is_ok());
    }

    #[test]
    fn json_pretty_serializes_empty_containers_compactly() {
        let empty_obj = Jsonb::from_str("{}").unwrap();
        assert_eq!(empty_obj.to_string_pretty(Some("  ")).unwrap(), "{}");

        let empty_arr = Jsonb::from_str("[]").unwrap();
        assert_eq!(empty_arr.to_string_pretty(Some("  ")).unwrap(), "[]");

        let nested = Jsonb::from_str(r#"{"a":{},"b":[]}"#).unwrap();
        assert_eq!(
            nested.to_string_pretty(Some("  ")).unwrap(),
            "{\n  \"a\": {},\n  \"b\": []\n}"
        );
    }
}
