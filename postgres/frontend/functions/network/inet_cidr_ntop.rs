//! Port of `src/backend/utils/adt/inet_cidr_ntop.c`: the conversion of the
//! bytes of a network number to its abbreviated text, which is always in
//! CIDR style.
//!
//! The C functions write to a buffer of the caller and fail when it is too
//! small. The buffer of the caller in `network.c` holds the longest text,
//! so these functions return the text and do not fail.

use std::fmt::Write;

use super::{PGSQL_AF_INET, PGSQL_AF_INET6};

/// `pg_inet_cidr_ntop(af, src, bits, dst, size)`: the text of the network
/// number `src` of the family `af` with `bits` bits.
pub(super) fn pg_inet_cidr_ntop(af: u8, src: &[u8], bits: i32) -> String {
    match af {
        PGSQL_AF_INET => inet_cidr_ntop_ipv4(src, bits),
        PGSQL_AF_INET6 => inet_cidr_ntop_ipv6(src, bits),
        _ => panic!("{af} is not an address family of inet"),
    }
}

/// The bytes are in network byte order: 192.5.5.240/28 has 0b11110000 in
/// its fourth octet.
fn inet_cidr_ntop_ipv4(src: &[u8], bits: i32) -> String {
    assert!((0..=32).contains(&bits), "an IPv4 address has 32 bits");
    let mut dst = String::new();
    let mut src = src.iter();

    if bits == 0 {
        dst.push('0');
    }

    // Format the whole octets.
    for b in (1..=bits / 8).rev() {
        let octet = src.next().expect("an IPv4 address has four octets");
        write!(dst, "{octet}").expect("a write to a string");
        if b > 1 {
            dst.push('.');
        }
    }

    // Format the partial octet.
    let b = bits % 8;
    if b > 0 {
        if !dst.is_empty() {
            dst.push('.');
        }
        let m = ((1u32 << b) - 1) << (8 - b);
        let octet = src.next().expect("an IPv4 address has four octets");
        write!(dst, "{}", u32::from(*octet) & m).expect("a write to a string");
    }

    // Format the CIDR width.
    write!(dst, "/{bits}").expect("a write to a string");
    dst
}

/// Picks the shortest text unless the address is really an IPv4 address.
/// Always prints `bits` bits.
fn inet_cidr_ntop_ipv6(src: &[u8], bits: i32) -> String {
    assert!((0..=128).contains(&bits), "an IPv6 address has 128 bits");
    let bits = bits as usize;
    let mut cp = String::new();

    if bits == 0 {
        cp.push_str("::");
    } else {
        // Copy `src` to a private buffer. Zero the host part.
        let mut inbuf = [0u8; 16];
        let p = bits.div_ceil(8);
        inbuf[..p].copy_from_slice(&src[..p]);
        let b = bits % 8;
        if b != 0 {
            inbuf[p - 1] &= (!0u32 << (8 - b)) as u8;
        }
        let s = &inbuf;

        // How many words the output needs to show.
        let mut words = bits.div_ceil(16);
        if words == 1 {
            words = 2;
        }

        // Find the longest run of zero words.
        //
        // The run that is counted is not set back to zero at a word that is
        // not zero, unless the run became the longest one. So a later run
        // of zeros can add to the count of an earlier run that was not
        // longer than the longest one, and keeps the start of that earlier
        // run. This is what the C code does.
        let mut zero_s = 0;
        let mut zero_l = 0;
        let mut tmp_zero_s = 0;
        let mut tmp_zero_l = 0;
        for i in (0..words * 2).step_by(2) {
            if (s[i] | s[i + 1]) == 0 {
                if tmp_zero_l == 0 {
                    tmp_zero_s = i / 2;
                }
                tmp_zero_l += 1;
            } else if tmp_zero_l != 0 && zero_l < tmp_zero_l {
                zero_s = tmp_zero_s;
                zero_l = tmp_zero_l;
                tmp_zero_l = 0;
            }
        }
        if tmp_zero_l != 0 && zero_l < tmp_zero_l {
            zero_s = tmp_zero_s;
            zero_l = tmp_zero_l;
        }

        let is_ipv4 = zero_l != words
            && zero_s == 0
            && (zero_l == 6
                || (zero_l == 5 && s[10] == 0xff && s[11] == 0xff)
                || (zero_l == 7 && s[14] != 0 && s[15] != 1));

        // Format the whole words. `at` is the place in `s` of the word `p`.
        let mut at = 0;
        for p in 0..words {
            if zero_l != 0 && p >= zero_s && p < zero_s + zero_l {
                // Time to skip some zeros.
                if p == zero_s {
                    cp.push(':');
                }
                if p == words - 1 {
                    cp.push(':');
                }
                at += 2;
                continue;
            }

            if is_ipv4 && p > 5 {
                cp.push(if p == 6 { ':' } else { '.' });
                write!(cp, "{}", s[at]).expect("a write to a string");
                at += 1;
                // We can potentially drop the last octet.
                if p != 7 || bits > 120 {
                    cp.push('.');
                    write!(cp, "{}", s[at]).expect("a write to a string");
                    at += 1;
                }
            } else {
                if !cp.is_empty() {
                    cp.push(':');
                }
                let word = u32::from(s[at]) * 256 + u32::from(s[at + 1]);
                write!(cp, "{word:x}").expect("a write to a string");
                at += 2;
            }
        }
    }
    // Format the CIDR width.
    write!(cp, "/{bits}").expect("a write to a string");
    cp
}
