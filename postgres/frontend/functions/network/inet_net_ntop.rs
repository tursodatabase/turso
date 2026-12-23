//! Port of `src/port/inet_net_ntop.c`: the conversion of the bytes of a
//! host or network address to its text.
//!
//! The C functions write to a buffer of the caller and fail when it is too
//! small. The buffers of the callers in `network.c` hold the longest text,
//! so these functions return the text and do not fail.

use std::fmt::Write;

use super::{PGSQL_AF_INET, PGSQL_AF_INET6};

const NS_IN6ADDRSZ: usize = 16;
const NS_INT16SZ: usize = 2;

/// `pg_inet_net_ntop(af, src, bits, dst, size)`: the text of the address
/// `src` of the family `af` with `bits` bits of network.
///
/// 192.5.5.1/28 has a host part that is not zero. It is not a network as
/// `pg_inet_net_pton` wants one, but it can be a host address with a
/// netmask.
pub(super) fn pg_inet_net_ntop(af: u8, src: &[u8], bits: i32) -> String {
    match af {
        PGSQL_AF_INET => inet_net_ntop_ipv4(src, bits),
        PGSQL_AF_INET6 => inet_net_ntop_ipv6(src, bits),
        _ => panic!("{af} is not an address family of inet"),
    }
}

fn inet_net_ntop_ipv4(src: &[u8], bits: i32) -> String {
    assert!((0..=32).contains(&bits), "an IPv4 address has 32 bits");
    let mut dst = String::new();
    // Always format all four octets, regardless of the mask length.
    for (b, octet) in src[..4].iter().enumerate() {
        if b != 0 {
            dst.push('.');
        }
        write!(dst, "{octet}").expect("a write to a string");
    }
    // Do not print the mask length if it is 32 bits.
    if bits != 32 {
        write!(dst, "/{bits}").expect("a write to a string");
    }
    dst
}

/// The decimal text of the octets of `src`, with a dot between two.
fn decoct(src: &[u8], dst: &mut String) {
    for (b, octet) in src.iter().enumerate() {
        if b != 0 {
            dst.push('.');
        }
        write!(dst, "{octet}").expect("a write to a string");
    }
}

fn inet_net_ntop_ipv6(src: &[u8], bits: i32) -> String {
    const WORDS: usize = NS_IN6ADDRSZ / NS_INT16SZ;
    /// A run of words that are zero.
    #[derive(Clone, Copy)]
    struct Run {
        base: usize,
        len: usize,
    }

    assert!((-1..=128).contains(&bits), "an IPv6 address has 128 bits");

    // Copy the bytes of the input into an array of words. Find the longest
    // run of zero words in it for the `::` shorthand.
    let mut words = [0u32; WORDS];
    for (i, &byte) in src[..NS_IN6ADDRSZ].iter().enumerate() {
        words[i / 2] |= u32::from(byte) << ((1 - (i % 2)) << 3);
    }
    let mut best: Option<Run> = None;
    let mut cur: Option<Run> = None;
    let longer = |cur: Run, best: Option<Run>| best.is_none_or(|best| cur.len > best.len);
    for (i, &word) in words.iter().enumerate() {
        if word == 0 {
            match &mut cur {
                None => cur = Some(Run { base: i, len: 1 }),
                Some(cur) => cur.len += 1,
            }
        } else if let Some(run) = cur.take() {
            if longer(run, best) {
                best = Some(run);
            }
        }
    }
    if let Some(run) = cur {
        if longer(run, best) {
            best = Some(run);
        }
    }
    // One zero word is not a run.
    let best = best.filter(|best| best.len >= 2);

    // Format the result.
    let mut tp = String::new();
    for (i, &word) in words.iter().enumerate() {
        // Are we inside the best run of zeros?
        if let Some(best) = best {
            if i >= best.base && i < best.base + best.len {
                if i == best.base {
                    tp.push(':');
                }
                continue;
            }
        }
        // Are we following an initial run of zeros or any real hex?
        if i != 0 {
            tp.push(':');
        }
        // Is this address an encapsulated IPv4?
        if i == 6
            && best.is_some_and(|best| {
                best.base == 0
                    && (best.len == 6
                        || (best.len == 7 && words[7] != 0x0001)
                        || (best.len == 5 && words[5] == 0xffff))
            })
        {
            decoct(&src[12..16], &mut tp);
            break;
        }
        write!(tp, "{word:x}").expect("a write to a string");
    }

    // Was it a trailing run of zeros?
    if best.is_some_and(|best| best.base + best.len == WORDS) {
        tp.push(':');
    }

    if bits != -1 && bits != 128 {
        write!(tp, "/{bits}").expect("a write to a string");
    }
    tp
}
