//! Ports of `src/backend/utils/adt/encode.c`: `encode` and `decode`, with
//! the encodings `hex`, `base64` and `escape`.
//!
//! [hex_encode] and [hex_decode] are also the hex form of `bytea`.

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![binary_encode, binary_decode];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// PostgreSQL's `MaxAllocSize` minus the header of a varlena value: the
/// most bytes that a text or a bytea can have.
const MAX_VARLENA_DATA: u64 = 0x3fff_ffff - 4;

/// PostgreSQL's `struct pg_encoding`, by the name of the encoding.
#[derive(Clone, Copy)]
enum Encoding {
    Hex,
    Base64,
    Escape,
}

/// `encode(bytea, text)`.
fn binary_encode(call: &Call<'_>) -> Result<Value> {
    let data = call.bytea(0);
    let namebuf = call.text(1);
    let enc = pg_find_encoding(namebuf).ok_or_else(|| unrecognized_encoding(namebuf))?;
    let resultlen = match enc {
        Encoding::Hex => (data.len() as u64) << 1,
        Encoding::Base64 => pg_base64_enc_len(data.len() as u64),
        Encoding::Escape => esc_enc_len(data),
    };
    if resultlen > MAX_VARLENA_DATA {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            "result of encoding conversion is too large",
        ));
    }
    let mut result = String::with_capacity(resultlen as usize);
    match enc {
        Encoding::Hex => hex_encode(data, &mut result),
        Encoding::Base64 => pg_base64_encode(data, &mut result),
        Encoding::Escape => esc_encode(data, &mut result),
    }
    Ok(datum::text(result))
}

/// `decode(text, text)`.
fn binary_decode(call: &Call<'_>) -> Result<Value> {
    let data = call.text(0);
    let namebuf = call.text(1);
    let enc = pg_find_encoding(namebuf).ok_or_else(|| unrecognized_encoding(namebuf))?;
    let srclen = data.len() as u64;
    // The escape encoding finds its errors when it computes the length,
    // before the test of the length, as in PostgreSQL.
    let resultlen = match enc {
        Encoding::Hex => srclen >> 1,
        Encoding::Base64 => (srclen * 3) >> 2,
        Encoding::Escape => esc_dec_len(data.as_bytes())?,
    };
    if resultlen > MAX_VARLENA_DATA {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            "result of decoding conversion is too large",
        ));
    }
    let result = match enc {
        Encoding::Hex => hex_decode(data)?,
        Encoding::Base64 => pg_base64_decode(data)?,
        Encoding::Escape => esc_decode(data.as_bytes(), resultlen as usize),
    };
    Ok(datum::bytea(result))
}

/// `hex_encode`: appends two lowercase hex digits for each byte of `src`.
pub(super) fn hex_encode(src: &[u8], dst: &mut String) {
    const HEXTBL: &[u8; 16] = b"0123456789abcdef";
    dst.reserve(src.len() * 2);
    for &byte in src {
        dst.push(HEXTBL[usize::from(byte >> 4)] as char);
        dst.push(HEXTBL[usize::from(byte & 0xf)] as char);
    }
}

/// `hex_decode_safe`: the bytes that the hex digits of `src` are. Spaces,
/// tabs and line ends between two bytes do not count.
pub(super) fn hex_decode(src: &str) -> Result<Vec<u8>> {
    let bytes = src.as_bytes();
    let mut dst = Vec::with_capacity(bytes.len() / 2);
    let mut s = 0;
    while s < bytes.len() {
        if matches!(bytes[s], b' ' | b'\n' | b'\t' | b'\r') {
            s += 1;
            continue;
        }
        let v1 = get_hex(src, s)?;
        s += 1;
        if s >= bytes.len() {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "invalid hexadecimal data: odd number of digits",
            ));
        }
        let v2 = get_hex(src, s)?;
        s += 1;
        dst.push((v1 << 4) | v2);
    }
    Ok(dst)
}

/// The value of the hex digit at the byte offset `at` of `src`.
fn get_hex(src: &str, at: usize) -> Result<u8> {
    let value = match src.as_bytes()[at] {
        c @ b'0'..=b'9' => c - b'0',
        c @ b'a'..=b'f' => c - b'a' + 10,
        c @ b'A'..=b'F' => c - b'A' + 10,
        _ => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("invalid hexadecimal digit: \"{}\"", char_at(src, at)),
            ))
        }
    };
    Ok(value)
}

/// The character at the byte offset `at` of `src`: what `%.*s` with
/// `pg_mblen_range` prints. A caller reads `src` byte by byte and stops at
/// the first byte that is not an ASCII character that it accepts, so `at`
/// is the offset of the first byte of a character.
fn char_at(src: &str, at: usize) -> char {
    src[at..].chars().next().expect("the offset is in the text")
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// `pg_base64_encode`: base64 with a line end after each 76 characters.
fn pg_base64_encode(src: &[u8], dst: &mut String) {
    let start = dst.len();
    let mut lend = start + 76;
    let mut pos = 2i32;
    let mut buf = 0u32;
    for &byte in src {
        buf |= u32::from(byte) << (pos << 3);
        pos -= 1;
        if pos < 0 {
            dst.push(BASE64[((buf >> 18) & 0x3f) as usize] as char);
            dst.push(BASE64[((buf >> 12) & 0x3f) as usize] as char);
            dst.push(BASE64[((buf >> 6) & 0x3f) as usize] as char);
            dst.push(BASE64[(buf & 0x3f) as usize] as char);
            pos = 2;
            buf = 0;
        }
        if dst.len() >= lend {
            dst.push('\n');
            lend = dst.len() + 76;
        }
    }
    if pos != 2 {
        dst.push(BASE64[((buf >> 18) & 0x3f) as usize] as char);
        dst.push(BASE64[((buf >> 12) & 0x3f) as usize] as char);
        dst.push(if pos == 0 {
            BASE64[((buf >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        dst.push('=');
    }
}

/// `pg_base64_decode`.
fn pg_base64_decode(src: &str) -> Result<Vec<u8>> {
    let mut dst = Vec::with_capacity((src.len() * 3) >> 2);
    let mut buf = 0u32;
    let mut pos = 0;
    // The number of bytes that the last group has, plus one. 0 before a
    // padding character.
    let mut end = 0;
    for (at, &c) in src.as_bytes().iter().enumerate() {
        if matches!(c, b' ' | b'\t' | b'\n' | b'\r') {
            continue;
        }
        let b = if c == b'=' {
            if end == 0 {
                end = match pos {
                    2 => 1,
                    3 => 2,
                    _ => {
                        return Err(ereport(
                            ERRCODE_INVALID_PARAMETER_VALUE,
                            "unexpected \"=\" while decoding base64 sequence",
                        ))
                    }
                };
            }
            0
        } else {
            match b64lookup(c) {
                Some(b) => b,
                None => {
                    // A byte that is not the first byte of a character
                    // follows a first byte that was refused already, so
                    // `at` is the offset of a character.
                    return Err(ereport(
                        ERRCODE_INVALID_PARAMETER_VALUE,
                        format!(
                            "invalid symbol \"{}\" found while decoding base64 sequence",
                            char_at(src, at)
                        ),
                    ));
                }
            }
        };
        buf = (buf << 6) + b;
        pos += 1;
        if pos == 4 {
            dst.push((buf >> 16) as u8);
            if end == 0 || end > 1 {
                dst.push((buf >> 8) as u8);
            }
            if end == 0 || end > 2 {
                dst.push(buf as u8);
            }
            buf = 0;
            pos = 0;
        }
    }
    if pos != 0 {
        return Err(Report::new(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid base64 end sequence",
        )
        .hint("Input data is missing padding, is truncated, or is otherwise corrupted.")
        .into());
    }
    Ok(dst)
}

/// The value of the base64 character `c`.
fn b64lookup(c: u8) -> Option<u32> {
    let value = match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

fn pg_base64_enc_len(srclen: u64) -> u64 {
    srclen.div_ceil(3) * 4 + srclen / (76 * 3 / 4)
}

/// `esc_encode`: a zero byte and a byte with the high bit as `\nnn`
/// (octal), and a backslash as two backslashes.
fn esc_encode(src: &[u8], dst: &mut String) {
    for &c in src {
        if c == 0 || c >= 0x80 {
            dst.push('\\');
            dst.push((b'0' + (c >> 6)) as char);
            dst.push((b'0' + ((c >> 3) & 7)) as char);
            dst.push((b'0' + (c & 7)) as char);
        } else if c == b'\\' {
            dst.push_str("\\\\");
        } else {
            dst.push(c as char);
        }
    }
}

fn esc_enc_len(src: &[u8]) -> u64 {
    src.iter()
        .map(|&c| match c {
            0 | 0x80.. => 4,
            b'\\' => 2,
            _ => 1,
        })
        .sum()
}

/// One step of the escape form at the start of `src`: the byte that it
/// stands for and the number of bytes of `src` that it uses, or None for a
/// backslash that starts neither `\\` nor three octal digits.
fn esc_step(src: &[u8]) -> Option<(u8, usize)> {
    if src[0] != b'\\' {
        return Some((src[0], 1));
    }
    if src.len() > 3
        && (b'0'..=b'3').contains(&src[1])
        && (b'0'..=b'7').contains(&src[2])
        && (b'0'..=b'7').contains(&src[3])
    {
        let value = ((src[1] - b'0') << 6) + ((src[2] - b'0') << 3) + (src[3] - b'0');
        return Some((value, 4));
    }
    if src.len() > 1 && src[1] == b'\\' {
        return Some((b'\\', 2));
    }
    None
}

/// `esc_dec_len`: the number of bytes that the escape form `src` stands
/// for.
fn esc_dec_len(mut src: &[u8]) -> Result<u64> {
    let mut len = 0;
    while !src.is_empty() {
        let (_, used) = esc_step(src).ok_or_else(invalid_bytea)?;
        src = &src[used..];
        len += 1;
    }
    Ok(len)
}

/// `esc_decode`, for a `src` that [esc_dec_len] accepted.
fn esc_decode(mut src: &[u8], len: usize) -> Vec<u8> {
    let mut dst = Vec::with_capacity(len);
    while !src.is_empty() {
        let (byte, used) = esc_step(src).expect("esc_dec_len accepted the text");
        dst.push(byte);
        src = &src[used..];
    }
    dst
}

fn pg_find_encoding(name: &str) -> Option<Encoding> {
    // `pg_strcasecmp` compares without regard to the case of ASCII letters.
    if name.eq_ignore_ascii_case("hex") {
        Some(Encoding::Hex)
    } else if name.eq_ignore_ascii_case("base64") {
        Some(Encoding::Base64)
    } else if name.eq_ignore_ascii_case("escape") {
        Some(Encoding::Escape)
    } else {
        None
    }
}

fn unrecognized_encoding(name: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("unrecognized encoding: \"{name}\""),
    )
}

fn invalid_bytea() -> LimboError {
    ereport(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        "invalid input syntax for type bytea",
    )
}

#[cfg(test)]
mod tests {
    use crate::functions::varlena::testing::*;

    #[test]
    #[rustfmt::skip]
    fn encode_and_decode() {
        ok("binary_encode", DEFAULT, &[bx(""), t("hex")], t(""));
        ok("binary_encode", DEFAULT, &[bx("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"), t("hex")], t("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"));
        ok("binary_encode", DEFAULT, &[bx("0001feff"), t("HEX")], t("0001feff"));
        ok("binary_encode", DEFAULT, &[bx(""), t("base64")], t(""));
        ok("binary_encode", DEFAULT, &[bx("61"), t("base64")], t("YQ=="));
        ok("binary_encode", DEFAULT, &[bx("6162"), t("base64")], t("YWI="));
        ok("binary_encode", DEFAULT, &[bx("616263"), t("base64")], t("YWJj"));
        ok("binary_encode", DEFAULT, &[bx("61626364"), t("Base64")], t("YWJjZA=="));
        ok("binary_encode", DEFAULT, &[bx("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"), t("base64")], t("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4\nOTo7PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3Bx\ncnN0dXZ3eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmq\nq6ytrq+wsbKztLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj\n5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7/P3+/w=="));
        ok("binary_encode", DEFAULT, &[bx("7878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878"), t("base64")], t("eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHg="));
        ok("binary_encode", DEFAULT, &[bx("787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878"), t("base64")], t("eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\n"));
        ok("binary_encode", DEFAULT, &[bx("78787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878"), t("base64")], t("eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\neA=="));
        ok("binary_encode", DEFAULT, &[bx("787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878"), t("base64")], t("eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\neHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\n"));
        ok("binary_encode", DEFAULT, &[bx("78787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878"), t("base64")], t("eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\neHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4\neA=="));
        ok("binary_encode", DEFAULT, &[bx(""), t("escape")], t(""));
        ok("binary_encode", DEFAULT, &[bx("615c6200637f80ff200a"), t("escape")], t("a\\\\b\\000c\u{7f}\\200\\377 \n"));
        ok("binary_encode", DEFAULT, &[bx("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"), t("ESCAPE")], t("\\000\u{1}\u{2}\u{3}\u{4}\u{5}\u{6}\u{7}\u{8}\t\n\u{b}\u{c}\r\u{e}\u{f}\u{10}\u{11}\u{12}\u{13}\u{14}\u{15}\u{16}\u{17}\u{18}\u{19}\u{1a}\u{1b}\u{1c}\u{1d}\u{1e}\u{1f} !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\\\]^_`abcdefghijklmnopqrstuvwxyz{|}~\u{7f}\\200\\201\\202\\203\\204\\205\\206\\207\\210\\211\\212\\213\\214\\215\\216\\217\\220\\221\\222\\223\\224\\225\\226\\227\\230\\231\\232\\233\\234\\235\\236\\237\\240\\241\\242\\243\\244\\245\\246\\247\\250\\251\\252\\253\\254\\255\\256\\257\\260\\261\\262\\263\\264\\265\\266\\267\\270\\271\\272\\273\\274\\275\\276\\277\\300\\301\\302\\303\\304\\305\\306\\307\\310\\311\\312\\313\\314\\315\\316\\317\\320\\321\\322\\323\\324\\325\\326\\327\\330\\331\\332\\333\\334\\335\\336\\337\\340\\341\\342\\343\\344\\345\\346\\347\\350\\351\\352\\353\\354\\355\\356\\357\\360\\361\\362\\363\\364\\365\\366\\367\\370\\371\\372\\373\\374\\375\\376\\377"));
        err("binary_encode", DEFAULT, &[bx("616263"), t("base32")], "22023", "unrecognized encoding: \"base32\"");
        err("binary_encode", DEFAULT, &[bx("616263"), t("")], "22023", "unrecognized encoding: \"\"");
        err("binary_encode", DEFAULT, &[bx("616263"), t("héx")], "22023", "unrecognized encoding: \"héx\"");
        ok("binary_decode", DEFAULT, &[t(""), t("hex")], bx(""));
        ok("binary_decode", DEFAULT, &[t("00ff"), t("hex")], bx("00ff"));
        ok("binary_decode", DEFAULT, &[t("DeadBEEF"), t("hex")], bx("deadbeef"));
        ok("binary_decode", DEFAULT, &[t(" de ad\n\tbe\ref "), t("hex")], bx("deadbeef"));
        err("binary_decode", DEFAULT, &[t("d e"), t("hex")], "22023", "invalid hexadecimal digit: \" \"");
        err("binary_decode", DEFAULT, &[t("abc"), t("hex")], "22023", "invalid hexadecimal data: odd number of digits");
        err("binary_decode", DEFAULT, &[t("a"), t("hex")], "22023", "invalid hexadecimal data: odd number of digits");
        err("binary_decode", DEFAULT, &[t("ag"), t("hex")], "22023", "invalid hexadecimal digit: \"g\"");
        err("binary_decode", DEFAULT, &[t("ga"), t("hex")], "22023", "invalid hexadecimal digit: \"g\"");
        err("binary_decode", DEFAULT, &[t("aé"), t("hex")], "22023", "invalid hexadecimal digit: \"é\"");
        err("binary_decode", DEFAULT, &[t("\u{1f600}a"), t("hex")], "22023", "invalid hexadecimal digit: \"\u{1f600}\"");
        err("binary_decode", DEFAULT, &[t("0x12"), t("hex")], "22023", "invalid hexadecimal digit: \"x\"");
        ok("binary_decode", DEFAULT, &[t(""), t("base64")], bx(""));
        ok("binary_decode", DEFAULT, &[t("YQ=="), t("base64")], bx("61"));
        ok("binary_decode", DEFAULT, &[t("YWI="), t("base64")], bx("6162"));
        ok("binary_decode", DEFAULT, &[t("YWJj"), t("base64")], bx("616263"));
        ok("binary_decode", DEFAULT, &[t("YW Jj\nZA==\n"), t("base64")], bx("61626364"));
        ok("binary_decode", DEFAULT, &[t("AAECAwQFBgcICQoLDA0ODw=="), t("base64")], bx("000102030405060708090a0b0c0d0e0f"));
        ok("binary_decode", DEFAULT, &[t("+/+/"), t("base64")], bx("fbffbf"));
        err_full("binary_decode", DEFAULT, &[t("YQ"), t("base64")], "22023", "invalid base64 end sequence", None, Some("Input data is missing padding, is truncated, or is otherwise corrupted."));
        err_full("binary_decode", DEFAULT, &[t("YQ="), t("base64")], "22023", "invalid base64 end sequence", None, Some("Input data is missing padding, is truncated, or is otherwise corrupted."));
        err_full("binary_decode", DEFAULT, &[t("Y"), t("base64")], "22023", "invalid base64 end sequence", None, Some("Input data is missing padding, is truncated, or is otherwise corrupted."));
        err("binary_decode", DEFAULT, &[t("="), t("base64")], "22023", "unexpected \"=\" while decoding base64 sequence");
        err("binary_decode", DEFAULT, &[t("Y==="), t("base64")], "22023", "unexpected \"=\" while decoding base64 sequence");
        ok("binary_decode", DEFAULT, &[t("YQ==YQ=="), t("base64")], bx("6161"));
        ok("binary_decode", DEFAULT, &[t("YQ=a"), t("base64")], bx("61"));
        err("binary_decode", DEFAULT, &[t("YWJj="), t("base64")], "22023", "unexpected \"=\" while decoding base64 sequence");
        err("binary_decode", DEFAULT, &[t("YW-j"), t("base64")], "22023", "invalid symbol \"-\" found while decoding base64 sequence");
        err("binary_decode", DEFAULT, &[t("YW_j"), t("base64")], "22023", "invalid symbol \"_\" found while decoding base64 sequence");
        err("binary_decode", DEFAULT, &[t("YWéj"), t("base64")], "22023", "invalid symbol \"é\" found while decoding base64 sequence");
        ok("binary_decode", DEFAULT, &[t(""), t("escape")], bx(""));
        ok("binary_decode", DEFAULT, &[t("abc"), t("escape")], bx("616263"));
        ok("binary_decode", DEFAULT, &[t("a\\\\b\\000c\\377"), t("escape")], bx("615c620063ff"));
        ok("binary_decode", DEFAULT, &[t("\\101\\102"), t("escape")], bx("4142"));
        ok("binary_decode", DEFAULT, &[t("hé"), t("escape")], bx("68c3a9"));
        err("binary_decode", DEFAULT, &[t("\\"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("\\1"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("\\12"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("\\400"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("\\128"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("\\x41"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("a\\"), t("escape")], "22P02", "invalid input syntax for type bytea");
        err("binary_decode", DEFAULT, &[t("abc"), t("rot13")], "22023", "unrecognized encoding: \"rot13\"");
    }
}
