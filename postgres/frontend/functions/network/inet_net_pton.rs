//! Port of `src/backend/utils/adt/inet_net_pton.c`: the conversion of the
//! text of a network address to its bytes.
//!
//! A text is the bytes of a C string here: the functions read a byte
//! after the last one as the NUL that ends the string.
//!
//! The C functions return -1 and set `errno` when the text is not an
//! address. The caller does not read `errno`, so these functions return -1
//! only.

use super::{PGSQL_AF_INET, PGSQL_AF_INET6};

const NS_IN6ADDRSZ: usize = 16;
const NS_INT16SZ: usize = 2;
const NS_INADDRSZ: usize = 4;

/// `pg_inet_net_pton(af, src, dst, size)`: converts a network number from
/// its text to its bytes. Accepts hex octets, hex strings, decimal octets
/// and `/CIDR`.
///
/// `size` is the count of bytes of `dst` for the form of `cidr`, and None
/// (-1 in C) for the form of `inet`.
///
/// The result is the count of bits of the network, which the text has
/// after `/` or which is imputed, or a negative number when the text is not
/// an address.
pub(super) fn pg_inet_net_pton(af: u8, src: &[u8], dst: &mut [u8; 16], size: Option<usize>) -> i32 {
    match af {
        PGSQL_AF_INET => match size {
            None => inet_net_pton_ipv4(src, dst),
            Some(size) => inet_cidr_pton_ipv4(src, dst, size),
        },
        PGSQL_AF_INET6 => match size {
            None => inet_net_pton_ipv6(src, dst),
            Some(size) => inet_cidr_pton_ipv6(src, dst, size),
        },
        _ => panic!("{af} is not an address family of inet"),
    }
}

/// Converts an IPv4 network number from its text to its bytes: the form of
/// `cidr`. Accepts hex octets, hex strings, decimal octets and `/CIDR`.
/// `size` is the count of bytes of `dst`.
///
/// The bytes are in network byte order: 192.5.5.240/28 has 0b11110000 in
/// its fourth octet.
fn inet_cidr_pton_ipv4(src: &[u8], dst: &mut [u8], mut size: usize) -> i32 {
    let at = |pos: usize| src.get(pos).copied().unwrap_or(0);
    let mut pos = 0;
    // The count of bytes written to `dst`: `dst - odst` in C.
    let mut written = 0;
    let mut tmp: i32 = 0;

    let mut ch = at(pos);
    pos += 1;
    if ch == b'0' && matches!(at(pos), b'x' | b'X') && at(pos + 1).is_ascii_hexdigit() {
        // Hexadecimal: eat the string of nybbles.
        if size == 0 {
            return -1;
        }
        let mut dirty = 0;
        // Skip x or X.
        pos += 1;
        loop {
            ch = at(pos);
            pos += 1;
            let Some(n) = char::from(ch).to_digit(16) else {
                break;
            };
            let n = n as i32;
            tmp = if dirty == 0 { n } else { (tmp << 4) | n };
            dirty += 1;
            if dirty == 2 {
                if size == 0 {
                    return -1;
                }
                size -= 1;
                dst[written] = tmp as u8;
                written += 1;
                dirty = 0;
            }
        }
        // An odd trailing nybble?
        if dirty != 0 {
            if size == 0 {
                return -1;
            }
            size -= 1;
            dst[written] = (tmp << 4) as u8;
            written += 1;
        }
    } else if ch.is_ascii_digit() {
        // Decimal: eat the string of digits and dots.
        loop {
            tmp = 0;
            loop {
                tmp *= 10;
                tmp += i32::from(ch - b'0');
                if tmp > 255 {
                    return -1;
                }
                ch = at(pos);
                pos += 1;
                if !ch.is_ascii_digit() {
                    break;
                }
            }
            if size == 0 {
                return -1;
            }
            size -= 1;
            dst[written] = tmp as u8;
            written += 1;
            if ch == 0 || ch == b'/' {
                break;
            }
            if ch != b'.' {
                return -1;
            }
            ch = at(pos);
            pos += 1;
            if !ch.is_ascii_digit() {
                return -1;
            }
        }
    } else {
        return -1;
    }

    let mut bits = -1;
    if ch == b'/' && at(pos).is_ascii_digit() && written > 0 {
        // The CIDR width. Nothing can follow it.
        bits = match cidr_width(src, &mut pos) {
            Some(bits) => bits,
            None => return -1,
        };
        ch = 0;
    }

    // Fiery death and destruction unless we prefetched the end.
    if ch != 0 {
        return -1;
    }

    // If nothing was written to the destination, we found no address.
    if written == 0 {
        return -1;
    }
    let octets = written as i32 * 8;
    // If no CIDR width was given, infer the width from the class of the
    // net.
    if bits == -1 {
        let first = dst[0];
        bits = if first >= 240 {
            // Class E
            32
        } else if first >= 224 {
            // Class D
            8
        } else if first >= 192 {
            // Class C
            24
        } else if first >= 128 {
            // Class B
            16
        } else {
            // Class A
            8
        };
        // If the imputed mask is narrower than the given octets, widen.
        if bits < octets {
            bits = octets;
        }
        // If a class D address has no more bits, adjust the bits to 4.
        if bits == 8 && first == 224 {
            bits = 4;
        }
    }
    // Extend the network to cover the actual mask.
    while bits > written as i32 * 8 {
        if size == 0 {
            return -1;
        }
        size -= 1;
        dst[written] = 0;
        written += 1;
    }
    bits
}

/// Converts an IPv4 address from its text to its bytes: the form of `inet`,
/// which is the input of `inet_pton` and a trailing `/CIDR`. The count of
/// bits is 32 when the text has none.
///
/// 192.5.5.1/28 has a host part that is not zero. It is not a network as
/// [inet_cidr_pton_ipv4] wants one, but it can be a host address with a
/// netmask.
fn inet_net_pton_ipv4(src: &[u8], dst: &mut [u8]) -> i32 {
    let at = |pos: usize| src.get(pos).copied().unwrap_or(0);
    let mut pos = 0;
    let mut written = 0;
    let mut size = 4;

    // Get the mantissa.
    let mut ch;
    loop {
        ch = at(pos);
        pos += 1;
        if !ch.is_ascii_digit() {
            break;
        }
        let mut tmp: i32 = 0;
        loop {
            tmp *= 10;
            tmp += i32::from(ch - b'0');
            if tmp > 255 {
                return -1;
            }
            ch = at(pos);
            pos += 1;
            if !ch.is_ascii_digit() {
                break;
            }
        }
        if size == 0 {
            return -1;
        }
        size -= 1;
        dst[written] = tmp as u8;
        written += 1;
        if ch == 0 || ch == b'/' {
            break;
        }
        if ch != b'.' {
            return -1;
        }
    }

    // Get the prefix length if any.
    let mut bits = -1;
    if ch == b'/' && at(pos).is_ascii_digit() && written > 0 {
        // The CIDR width. Nothing can follow it.
        bits = match cidr_width(src, &mut pos) {
            Some(bits) => bits,
            None => return -1,
        };
        ch = 0;
    }

    // Fiery death and destruction unless we prefetched the end.
    if ch != 0 {
        return -1;
    }

    // The prefix length can default to /32 only if all four octets are
    // given.
    if bits == -1 {
        if written == 4 {
            bits = 32;
        } else {
            return -1;
        }
    }

    // If nothing was written to the destination, we found no address.
    if written == 0 {
        return -1;
    }
    // If the prefix length overspecifies the mantissa, life is bad.
    if bits / 8 > written as i32 {
        return -1;
    }

    // Extend the address to four octets.
    dst[written..4].fill(0);
    bits
}

/// The part of the two IPv4 functions that reads the width after `/`: the
/// digits at `pos`, to the end of the text. None when a character that is
/// not a digit follows (`ENOENT`) or when the width is more than 32
/// (`EMSGSIZE`).
///
/// The C code adds the digits in an `int` with no test for overflow, and
/// PostgreSQL is compiled so that the `int` wraps. So `/4294967328` is
/// `/32`, and `/4294967295` is -1, which the callers read as "no width".
fn cidr_width(src: &[u8], pos: &mut usize) -> Option<i32> {
    let at = |pos: usize| src.get(pos).copied().unwrap_or(0);
    // Skip over the /.
    let mut ch = at(*pos);
    *pos += 1;
    let mut bits: i32 = 0;
    loop {
        bits = bits.wrapping_mul(10).wrapping_add(i32::from(ch - b'0'));
        ch = at(*pos);
        *pos += 1;
        if !ch.is_ascii_digit() {
            break;
        }
    }
    (ch == 0 && bits <= 32).then_some(bits)
}

/// The count of bits after `/` in the text of an IPv6 address: the digits
/// of `src`, with no leading zero, at most 128. None when `src` is
/// something else.
fn getbits(src: &[u8]) -> Option<i32> {
    let mut val = 0;
    let mut n = 0;
    for &ch in src {
        if !ch.is_ascii_digit() {
            return None;
        }
        // No leading zeros.
        if n != 0 && val == 0 {
            return None;
        }
        n += 1;
        val *= 10;
        val += i32::from(ch - b'0');
        // The range.
        if val > 128 {
            return None;
        }
    }
    (n != 0).then_some(val)
}

/// The IPv4 address that ends the text of an IPv6 address: writes the
/// octets of `src` to `dst`, and the count of bits to `bitsp` when `/` and
/// a count follow them. False when `src` is something else.
fn getv4(src: &[u8], dst: &mut [u8], bitsp: &mut i32) -> bool {
    let mut written = 0;
    let mut val: u32 = 0;
    let mut n = 0;
    for (pos, &ch) in src.iter().enumerate() {
        if ch.is_ascii_digit() {
            // No leading zeros.
            if n != 0 && val == 0 {
                return false;
            }
            n += 1;
            val *= 10;
            val += u32::from(ch - b'0');
            // The range.
            if val > 255 {
                return false;
            }
            continue;
        }
        if ch == b'.' || ch == b'/' {
            // Too many octets?
            if written > 3 {
                return false;
            }
            dst[written] = val as u8;
            written += 1;
            if ch == b'/' {
                return match getbits(&src[pos + 1..]) {
                    Some(bits) => {
                        *bitsp = bits;
                        true
                    }
                    None => false,
                };
            }
            val = 0;
            n = 0;
            continue;
        }
        return false;
    }
    if n == 0 {
        return false;
    }
    // Too many octets?
    if written > 3 {
        return false;
    }
    dst[written] = val as u8;
    true
}

fn inet_net_pton_ipv6(src: &[u8], dst: &mut [u8; 16]) -> i32 {
    inet_cidr_pton_ipv6(src, dst, 16)
}

fn inet_cidr_pton_ipv6(src: &[u8], dst: &mut [u8; 16], size: usize) -> i32 {
    assert!(
        size >= NS_IN6ADDRSZ,
        "the destination holds an IPv6 address"
    );
    let at = |pos: usize| src.get(pos).copied().unwrap_or(0);
    let mut tmp = [0u8; NS_IN6ADDRSZ];
    // The place of the next byte to write in `tmp`.
    let mut tp = 0;
    let endp = NS_IN6ADDRSZ;
    // The place in `tmp` of the `::`.
    let mut colonp = None;
    let mut pos = 0;

    // A leading :: requires some special handling.
    if at(pos) == b':' {
        pos += 1;
        if at(pos) != b':' {
            return -1;
        }
    }
    let mut curtok = pos;
    let mut saw_xdigit = false;
    let mut val: u32 = 0;
    let mut digits = 0;
    let mut bits = -1;
    loop {
        let ch = at(pos);
        pos += 1;
        if ch == 0 {
            break;
        }
        if let Some(digit) = char::from(ch).to_digit(16) {
            val <<= 4;
            val |= digit;
            digits += 1;
            if digits > 4 {
                return -1;
            }
            saw_xdigit = true;
            continue;
        }
        if ch == b':' {
            curtok = pos;
            if !saw_xdigit {
                if colonp.is_some() {
                    return -1;
                }
                colonp = Some(tp);
                continue;
            } else if at(pos) == 0 {
                return -1;
            }
            if tp + NS_INT16SZ > endp {
                return -1;
            }
            tmp[tp] = (val >> 8) as u8;
            tmp[tp + 1] = val as u8;
            tp += NS_INT16SZ;
            saw_xdigit = false;
            digits = 0;
            val = 0;
            continue;
        }
        if ch == b'.'
            && tp + NS_INADDRSZ <= endp
            && getv4(
                src.get(curtok..).unwrap_or_default(),
                &mut tmp[tp..tp + NS_INADDRSZ],
                &mut bits,
            )
        {
            tp += NS_INADDRSZ;
            saw_xdigit = false;
            // `getv4` saw the end of the text.
            break;
        }
        if ch == b'/' {
            if let Some(width) = getbits(src.get(pos..).unwrap_or_default()) {
                bits = width;
                break;
            }
        }
        return -1;
    }
    if saw_xdigit {
        if tp + NS_INT16SZ > endp {
            return -1;
        }
        tmp[tp] = (val >> 8) as u8;
        tmp[tp + 1] = val as u8;
        tp += NS_INT16SZ;
    }
    if bits == -1 {
        bits = 128;
    }

    if let Some(colonp) = colonp {
        // Move the bytes after the `::` to the end, and put zeros in their
        // place.
        let n = tp - colonp;
        if tp == endp {
            return -1;
        }
        for i in 1..=n {
            tmp[endp - i] = tmp[colonp + n - i];
            tmp[colonp + n - i] = 0;
        }
        tp = endp;
    }
    if tp != endp {
        return -1;
    }

    *dst = tmp;
    bits
}
