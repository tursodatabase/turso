//! Ports of `src/backend/utils/adt/network.c`: the functions of `inet` and
//! `cidr`. The submodules have the ports of `inet_net_pton.c`,
//! `inet_cidr_ntop.c` and `src/port/inet_net_ntop.c`, which convert an
//! address from and to text.
//!
//! # The stored form
//!
//! An `inet` and a `cidr` have the same form: a blob with the bytes of the
//! C struct `inet_struct`.
//!
//! | Byte | Content |
//! |------|---------|
//! | 0 | the family: 2 (`PGSQL_AF_INET`) or 3 (`PGSQL_AF_INET6`) |
//! | 1 | the count of bits of the netmask: 0 to 32, or 0 to 128 |
//! | 2.. | the address in network byte order: 4 bytes, or 16 bytes |
//!
//! [get_inet] reads it and [inet] writes it. A `cidr` has no bit set to
//! the right of its netmask.
//!
//! Not here:
//! - `network_sortsupport`: sort support. The engine orders values with
//!   `network_cmp`.
//! - `network_subset_support`: a support function of PostgreSQL's planner.
//!
//! Not done:
//! - `inet_client_addr`, `inet_client_port`, `inet_server_addr` and
//!   `inet_server_port`: they need the addresses of the connection of the
//!   session, which `Session` does not have.

mod inet_cidr_ntop;
mod inet_net_ntop;
mod inet_net_pton;

use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_BINARY_REPRESENTATION, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::{ports, set_ports, Port, SetPort};

use crate::functions::hashfn::{hash_any, hash_any_extended};
use crate::functions::pqformat::Message;
use inet_cidr_ntop::pg_inet_cidr_ntop;
use inet_net_ntop::pg_inet_net_ntop;
use inet_net_pton::pg_inet_net_pton;

pub(super) const PORTS: &[Port] = ports![
    inet_in,
    cidr_in,
    inet_out,
    cidr_out,
    inet_recv,
    cidr_recv,
    inet_send,
    cidr_send,
    inet_to_cidr,
    inet_set_masklen,
    cidr_set_masklen,
    network_cmp,
    network_lt,
    network_le,
    network_eq,
    network_ge,
    network_gt,
    network_ne,
    network_smaller,
    network_larger,
    hashinet,
    hashinetextended,
    network_sub,
    network_subeq,
    network_sup,
    network_supeq,
    network_overlap,
    network_host,
    network_show,
    inet_abbrev,
    cidr_abbrev,
    network_masklen,
    network_family,
    network_broadcast,
    network_network,
    network_netmask,
    network_hostmask,
    inet_same_family,
    inet_merge,
    inetnot,
    inetand,
    inetor,
    inetpl,
    inetmi_int8,
    inetmi,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The family of an IPv4 address in the stored form: `AF_INET + 0`.
const PGSQL_AF_INET: u8 = 2;

/// The family of an IPv6 address in the stored form: `AF_INET + 1`.
const PGSQL_AF_INET6: u8 = 3;

/// A value of `inet` or `cidr`: the C struct `inet_struct`.
#[derive(Clone, Copy)]
struct Inet<'a> {
    /// The family, the count of bits and the address.
    data: &'a [u8],
}

impl<'a> Inet<'a> {
    /// `ip_family`: [PGSQL_AF_INET] or [PGSQL_AF_INET6].
    fn family(self) -> u8 {
        self.data[0]
    }

    /// `ip_bits`: the count of bits of the netmask.
    fn bits(self) -> u8 {
        self.data[1]
    }

    /// `ip_addr`: the bytes of the address, in network byte order.
    fn addr(self) -> &'a [u8] {
        &self.data[2..]
    }

    /// `ip_addrsize`: the count of bytes of an address of the family.
    fn addrsize(self) -> usize {
        addrsize(self.family())
    }

    /// `ip_maxbits`: the count of bits of an address of the family.
    fn maxbits(self) -> u8 {
        maxbits(self.family())
    }
}

/// `DatumGetInetPP`.
fn get_inet(value: &Value) -> Inet<'_> {
    let Value::Blob(data) = value else {
        panic!("{value:?} is not an inet datum");
    };
    let valid = match data.as_slice() {
        [PGSQL_AF_INET, bits, addr @ ..] => addr.len() == 4 && *bits <= 32,
        [PGSQL_AF_INET6, bits, addr @ ..] => addr.len() == 16 && *bits <= 128,
        _ => false,
    };
    assert!(valid, "{data:?} is not an inet datum");
    Inet { data }
}

/// `InetPGetDatum`: the value of the family `family` with `bits` bits of
/// netmask and the address `addr`, of which the bytes of the family count.
fn inet(family: u8, bits: u8, addr: &[u8]) -> Value {
    assert!(bits <= maxbits(family), "{bits} bits in an inet datum");
    let addr = &addr[..addrsize(family)];
    let mut data = Vec::with_capacity(2 + addr.len());
    data.push(family);
    data.push(bits);
    data.extend_from_slice(addr);
    datum::blob(data)
}

fn inet_in(call: &Call<'_>) -> Result<Value> {
    network_in(call.cstring(0), false)
}

fn cidr_in(call: &Call<'_>) -> Result<Value> {
    network_in(call.cstring(0), true)
}

fn inet_out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(network_out(get_inet(call.datum(0)), false)))
}

fn cidr_out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(network_out(get_inet(call.datum(0)), true)))
}

fn inet_recv(call: &Call<'_>) -> Result<Value> {
    network_recv(call.bytea(0), false)
}

fn cidr_recv(call: &Call<'_>) -> Result<Value> {
    network_recv(call.bytea(0), true)
}

fn inet_send(call: &Call<'_>) -> Result<Value> {
    Ok(network_send(get_inet(call.datum(0)), false))
}

fn cidr_send(call: &Call<'_>) -> Result<Value> {
    Ok(network_send(get_inet(call.datum(0)), true))
}

/// The cast from `inet` to `cidr`.
fn inet_to_cidr(call: &Call<'_>) -> Result<Value> {
    let src = get_inet(call.datum(0));
    Ok(cidr_set_masklen_internal(src, i32::from(src.bits())))
}

fn inet_set_masklen(call: &Call<'_>) -> Result<Value> {
    let src = get_inet(call.datum(0));
    let bits = masklen_argument(src, call.int32(1))?;
    Ok(inet(src.family(), bits, src.addr()))
}

fn cidr_set_masklen(call: &Call<'_>) -> Result<Value> {
    let src = get_inet(call.datum(0));
    let bits = masklen_argument(src, call.int32(1))?;
    Ok(cidr_set_masklen_internal(src, i32::from(bits)))
}

/// The comparison function of the B-tree operator class.
fn network_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(network_cmp_internal(
        get_inet(call.datum(0)),
        get_inet(call.datum(1)),
    )))
}

fn network_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) < 0))
}

fn network_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) <= 0))
}

fn network_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) == 0))
}

fn network_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) >= 0))
}

fn network_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) > 0))
}

fn network_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(network_cmp_args(call) != 0))
}

/// The support function of the aggregate `min`.
fn network_smaller(call: &Call<'_>) -> Result<Value> {
    let smaller = if network_cmp_args(call) < 0 { 0 } else { 1 };
    Ok(call.datum(smaller).clone())
}

/// The support function of the aggregate `max`.
fn network_larger(call: &Call<'_>) -> Result<Value> {
    let larger = if network_cmp_args(call) > 0 { 0 } else { 1 };
    Ok(call.datum(larger).clone())
}

/// The support function for hash indexes on `inet` and `cidr`.
fn hashinet(call: &Call<'_>) -> Result<Value> {
    // The hash is of the family, the count of bits and the address: all
    // bytes of the stored form.
    Ok(hash_any(get_inet(call.datum(0)).data))
}

fn hashinetextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any_extended(
        get_inet(call.datum(0)).data,
        call.int64(1),
    ))
}

/// `<<`: is strictly contained by.
fn network_sub(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(
        a1.family() == a2.family()
            && a1.bits() > a2.bits()
            && bitncmp(a1.addr(), a2.addr(), usize::from(a2.bits())) == 0,
    ))
}

/// `<<=`: is contained by or equal to.
fn network_subeq(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(
        a1.family() == a2.family()
            && a1.bits() >= a2.bits()
            && bitncmp(a1.addr(), a2.addr(), usize::from(a2.bits())) == 0,
    ))
}

/// `>>`: strictly contains.
fn network_sup(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(
        a1.family() == a2.family()
            && a1.bits() < a2.bits()
            && bitncmp(a1.addr(), a2.addr(), usize::from(a1.bits())) == 0,
    ))
}

/// `>>=`: contains or is equal to.
fn network_supeq(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(
        a1.family() == a2.family()
            && a1.bits() <= a2.bits()
            && bitncmp(a1.addr(), a2.addr(), usize::from(a1.bits())) == 0,
    ))
}

/// `&&`: contains or is contained by.
fn network_overlap(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(
        a1.family() == a2.family()
            && bitncmp(a1.addr(), a2.addr(), usize::from(a1.bits().min(a2.bits()))) == 0,
    ))
}

/// `host`: the address as text, with no netmask.
fn network_host(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    // Force the display of all bits, regardless of the mask length.
    let mut tmp = pg_inet_net_ntop(ip.family(), ip.addr(), i32::from(ip.maxbits()));
    // Suppress /n if present (it is not).
    if let Some(slash) = tmp.find('/') {
        tmp.truncate(slash);
    }
    Ok(datum::text(tmp))
}

/// The casts from `inet` and `cidr` to `text`. This is not the behavior of
/// the output functions: the netmask is always in the text.
fn network_show(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let mut tmp = pg_inet_net_ntop(ip.family(), ip.addr(), i32::from(ip.maxbits()));
    // Add /n if not present (which it is not).
    if !tmp.contains('/') {
        tmp.push_str(&format!("/{}", ip.bits()));
    }
    Ok(datum::text(tmp))
}

fn inet_abbrev(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    Ok(datum::text(pg_inet_net_ntop(
        ip.family(),
        ip.addr(),
        i32::from(ip.bits()),
    )))
}

fn cidr_abbrev(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    Ok(datum::text(pg_inet_cidr_ntop(
        ip.family(),
        ip.addr(),
        i32::from(ip.bits()),
    )))
}

fn network_masklen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(i32::from(get_inet(call.datum(0)).bits())))
}

fn network_family(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(match get_inet(call.datum(0)).family() {
        PGSQL_AF_INET => 4,
        PGSQL_AF_INET6 => 6,
        _ => 0,
    }))
}

fn network_broadcast(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let mut dst = [0u8; 16];
    let mut bits = u32::from(ip.bits());
    for (b, &a) in dst.iter_mut().zip(ip.addr()) {
        let mask = if bits >= 8 {
            bits -= 8;
            0x00
        } else if bits == 0 {
            0xff
        } else {
            let mask = 0xffu8 >> bits;
            bits = 0;
            mask
        };
        *b = a | mask;
    }
    Ok(inet(ip.family(), ip.bits(), &dst))
}

fn network_network(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let mut dst = netmask(ip.bits());
    for (b, &a) in dst.iter_mut().zip(ip.addr()) {
        *b &= a;
    }
    Ok(inet(ip.family(), ip.bits(), &dst))
}

fn network_netmask(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    Ok(inet(ip.family(), ip.maxbits(), &netmask(ip.bits())))
}

fn network_hostmask(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let mut dst = [0u8; 16];
    let mut bits = u32::from(ip.maxbits() - ip.bits());
    let mut byte = ip.addrsize();
    while bits != 0 {
        byte -= 1;
        dst[byte] = if bits >= 8 {
            bits -= 8;
            0xff
        } else {
            let mask = 0xffu8 >> (8 - bits);
            bits = 0;
            mask
        };
    }
    Ok(inet(ip.family(), ip.maxbits(), &dst))
}

/// Whether the addresses are of the same family. `inet_merge` can make a
/// network that contains both only then.
fn inet_same_family(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    Ok(datum::bool(a1.family() == a2.family()))
}

/// The smallest `cidr` that contains both arguments.
fn inet_merge(call: &Call<'_>) -> Result<Value> {
    let a1 = get_inet(call.datum(0));
    let a2 = get_inet(call.datum(1));
    if a1.family() != a2.family() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot merge addresses from different families",
        ));
    }
    let commonbits = bitncommon(a1.addr(), a2.addr(), usize::from(a1.bits().min(a2.bits())));
    Ok(cidr_set_masklen_internal(a1, commonbits as i32))
}

fn inetnot(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let mut dst = [0u8; 16];
    for (pdst, &pip) in dst.iter_mut().zip(ip.addr()) {
        *pdst = !pip;
    }
    Ok(inet(ip.family(), ip.bits(), &dst))
}

fn inetand(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let ip2 = get_inet(call.datum(1));
    if ip.family() != ip2.family() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot AND inet values of different sizes",
        ));
    }
    let mut dst = [0u8; 16];
    for ((pdst, &pip), &pip2) in dst.iter_mut().zip(ip.addr()).zip(ip2.addr()) {
        *pdst = pip & pip2;
    }
    Ok(inet(ip.family(), ip.bits().max(ip2.bits()), &dst))
}

fn inetor(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let ip2 = get_inet(call.datum(1));
    if ip.family() != ip2.family() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot OR inet values of different sizes",
        ));
    }
    let mut dst = [0u8; 16];
    for ((pdst, &pip), &pip2) in dst.iter_mut().zip(ip.addr()).zip(ip2.addr()) {
        *pdst = pip | pip2;
    }
    Ok(inet(ip.family(), ip.bits().max(ip2.bits()), &dst))
}

fn inetpl(call: &Call<'_>) -> Result<Value> {
    internal_inetpl(get_inet(call.datum(0)), call.int64(1))
}

fn inetmi_int8(call: &Call<'_>) -> Result<Value> {
    // The negation of the least `int8` is that same value in C, which is
    // compiled so that a signed integer wraps.
    internal_inetpl(get_inet(call.datum(0)), call.int64(1).wrapping_neg())
}

fn inetmi(call: &Call<'_>) -> Result<Value> {
    let ip = get_inet(call.datum(0));
    let ip2 = get_inet(call.datum(1));
    if ip.family() != ip2.family() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "cannot subtract inet values of different sizes",
        ));
    }
    // Form the difference with the rule of complement, increment and add.
    // The carry starts at 1, which is the increment.
    let mut res: i64 = 0;
    let mut carry: i32 = 1;
    let mut byte = 0;
    for (&pip, &pip2) in ip.addr().iter().zip(ip2.addr()).rev() {
        carry += i32::from(pip) + i32::from(!pip2);
        let lobyte = carry & 0xFF;
        if byte < size_of::<i64>() {
            res |= i64::from(lobyte) << (byte * 8);
        } else {
            // The input is wider than an `int8`: check for overflow. All
            // bytes to the left of what fits are 0 or 0xFF, by the sign of
            // the result, which is complete now.
            let sign_fill = if res < 0 { 0xFF } else { 0 };
            if lobyte != sign_fill {
                return Err(result_is_out_of_range());
            }
        }
        carry >>= 8;
        byte += 1;
    }
    // If the input is narrower than an `int8`, overflow is not possible,
    // but the sign must be extended.
    if carry == 0 && byte < size_of::<i64>() {
        res |= -1i64 << (byte * 8);
    }
    Ok(datum::int64(res))
}

/// `network_in`: the common input routine of `inet` and `cidr`.
fn network_in(src: &str, is_cidr: bool) -> Result<Value> {
    // An IPv6 address has a `:` somewhere in it (several, in fact). So if
    // there is one, assume it is IPv6, otherwise assume it is IPv4.
    let family = if src.contains(':') {
        PGSQL_AF_INET6
    } else {
        PGSQL_AF_INET
    };
    let mut addr = [0u8; 16];
    let bits = pg_inet_net_pton(
        family,
        src.as_bytes(),
        &mut addr,
        is_cidr.then_some(addrsize(family)),
    );
    let Some(bits) = u8::try_from(bits)
        .ok()
        .filter(|&bits| bits <= maxbits(family))
    else {
        let type_name = if is_cidr { "cidr" } else { "inet" };
        return Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type {type_name}: \"{src}\""),
        ));
    };

    // A CIDR value must not have any bits set beyond the mask length.
    if is_cidr && !address_ok(&addr, bits, family) {
        return Err(Report::new(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid cidr value: \"{src}\""),
        )
        .detail("Value has bits set to right of mask.")
        .into());
    }
    Ok(inet(family, bits, &addr))
}

/// `network_out`: the common output routine of `inet` and `cidr`.
fn network_out(src: Inet<'_>, is_cidr: bool) -> String {
    let mut tmp = pg_inet_net_ntop(src.family(), src.addr(), i32::from(src.bits()));
    // For CIDR, add /n if not present.
    if is_cidr && !tmp.contains('/') {
        tmp.push_str(&format!("/{}", src.bits()));
    }
    tmp
}

/// `network_recv`: converts the external binary format to `inet` or
/// `cidr`.
///
/// The external form is one byte each for the family, the bits, `is_cidr`
/// and the length of the address, then the address in network byte order.
/// The value of `is_cidr` is not read: it is there for historical reasons.
fn network_recv(buf: &[u8], is_cidr: bool) -> Result<Value> {
    let type_name = if is_cidr { "cidr" } else { "inet" };
    let invalid = |what: &str| {
        ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            format!("invalid {what} in external \"{type_name}\" value"),
        )
    };
    let mut buf = Message::new(buf);

    let family = buf.pq_getmsgbyte()?;
    if family != PGSQL_AF_INET && family != PGSQL_AF_INET6 {
        return Err(invalid("address family"));
    }
    let bits = buf.pq_getmsgbyte()?;
    if bits > maxbits(family) {
        return Err(invalid("bits"));
    }
    // Ignore is_cidr.
    buf.pq_getmsgbyte()?;
    let nb = usize::from(buf.pq_getmsgbyte()?);
    if nb != addrsize(family) {
        return Err(invalid("length"));
    }

    let mut addr = [0u8; 16];
    for byte in &mut addr[..nb] {
        *byte = buf.pq_getmsgbyte()?;
    }

    // A CIDR value must not have any bits set beyond the mask length.
    if is_cidr && !address_ok(&addr, bits, family) {
        return Err(Report::new(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid external \"cidr\" value",
        )
        .detail("Value has bits set to right of mask.")
        .into());
    }
    Ok(inet(family, bits, &addr))
}

/// `network_send`: converts `inet` or `cidr` to the binary format.
fn network_send(addr: Inet<'_>, is_cidr: bool) -> Value {
    let nb = addr.addrsize();
    let mut buf = Vec::with_capacity(4 + nb);
    buf.push(addr.family());
    buf.push(addr.bits());
    buf.push(u8::from(is_cidr));
    buf.push(nb as u8);
    buf.extend_from_slice(addr.addr());
    datum::bytea(buf)
}

/// The mask length that `inet_set_masklen` and `cidr_set_masklen` set for
/// their argument `bits`: -1 is the count of bits of the address.
fn masklen_argument(src: Inet<'_>, bits: i32) -> Result<u8> {
    let bits = if bits == -1 {
        i32::from(src.maxbits())
    } else {
        bits
    };
    u8::try_from(bits)
        .ok()
        .filter(|&bits| bits <= src.maxbits())
        .ok_or_else(|| {
            ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("invalid mask length: {bits}"),
            )
        })
}

/// A copy of `src` whose mask length is `bits`, which must be valid for
/// the family, and whose bits to the right of the mask are zero.
fn cidr_set_masklen_internal(src: Inet<'_>, bits: i32) -> Value {
    let bits = u8::try_from(bits).expect("a mask length");
    let mut dst = netmask(bits);
    for (b, &a) in dst.iter_mut().zip(src.addr()) {
        *b &= a;
    }
    inet(src.family(), bits, &dst)
}

/// `network_cmp_internal` on the two arguments of `call`.
fn network_cmp_args(call: &Call<'_>) -> i32 {
    network_cmp_internal(get_inet(call.datum(0)), get_inet(call.datum(1)))
}

/// The basic comparison function for sorts and for comparisons of `inet`
/// and `cidr`.
///
/// The comparison is first on the common bits of the network part, then on
/// the length of the network part, and then on the whole address with no
/// mask. The effect is that the network part is the major sort key, and
/// for equal network parts the sort is on the host part. This is sane for
/// `cidr` only because the bits to the right of the mask are zero:
/// otherwise two values that are equal in logic could compare different.
fn network_cmp_internal(a1: Inet<'_>, a2: Inet<'_>) -> i32 {
    if a1.family() == a2.family() {
        let order = bitncmp(a1.addr(), a2.addr(), usize::from(a1.bits().min(a2.bits())));
        if order != 0 {
            return order;
        }
        let order = i32::from(a1.bits()) - i32::from(a2.bits());
        if order != 0 {
            return order;
        }
        return bitncmp(a1.addr(), a2.addr(), usize::from(a1.maxbits()));
    }
    i32::from(a1.family()) - i32::from(a2.family())
}

/// `internal_inetpl`: the address `ip` plus `addend`, with the mask length
/// of `ip`.
fn internal_inetpl(ip: Inet<'_>, mut addend: i64) -> Result<Value> {
    let mut dst = [0u8; 16];
    let mut carry: i32 = 0;
    for (pdst, &pip) in dst.iter_mut().zip(ip.addr()).rev() {
        carry += i32::from(pip) + (addend & 0xFF) as i32;
        *pdst = (carry & 0xFF) as u8;
        carry >>= 8;

        // Divide the addend by 256, toward negative infinity: clear the
        // low byte, so that the division has no remainder, then divide.
        addend &= !0xFF;
        addend /= 0x100;
    }

    // Now the addend and the carry are both zero if the first addend was
    // zero or more, or the addend is -1 and the carry is 1 if it was less
    // than zero. Anything else means overflow.
    if !((addend == 0 && carry == 0) || (addend == -1 && carry == 1)) {
        return Err(result_is_out_of_range());
    }
    Ok(inet(ip.family(), ip.bits(), &dst))
}

/// Compares the first `n` bits of `l` and `r`: -1, 0 or 1. The bytes are in
/// network byte order: 192.5.5.240/28 has 0b11110000 in its fourth octet.
///
/// The C function gives the result of `memcmp` when the whole bytes
/// differ, whose sign only is defined. The functions that use it read the
/// sign only, except `network_cmp`, which gives the number to its caller.
fn bitncmp(l: &[u8], r: &[u8], n: usize) -> i32 {
    let b = n / 8;
    let x = l[..b].cmp(&r[..b]);
    if x != Ordering::Equal || n % 8 == 0 {
        return x as i32;
    }
    // The first `n % 8` bits of the next byte.
    let shift = 8 - n % 8;
    (l[b] >> shift).cmp(&(r[b] >> shift)) as i32
}

/// The count of leading bits that are the same in `l` and `r`, of the
/// first `n` bits: 0 to `n`.
fn bitncommon(l: &[u8], r: &[u8], n: usize) -> usize {
    // The count of bits to examine in the last byte.
    let mut nbits = n % 8;

    // Check the whole bytes.
    let mut byte = 0;
    while byte < n / 8 {
        if l[byte] != r[byte] {
            // At least one bit in the last byte is not common.
            nbits = 7;
            break;
        }
        byte += 1;
    }

    // Check the bits in the last partial byte.
    if nbits != 0 {
        // The difference of the first bytes that do not match.
        let diff = u32::from(l[byte] ^ r[byte]);
        // Compare the bits from the most to the least.
        while (diff >> (8 - nbits)) != 0 {
            nbits -= 1;
        }
    }
    8 * byte + nbits
}

/// `addressOK`: whether a CIDR address has no bits set past the mask
/// length.
fn address_ok(a: &[u8], bits: u8, family: u8) -> bool {
    let maxbytes = addrsize(family);
    if bits == maxbits(family) {
        return true;
    }
    let mut byte = usize::from(bits / 8);
    let mut mask = 0xffu8 >> (bits % 8);
    while byte < maxbytes {
        if (a[byte] & mask) != 0 {
            return false;
        }
        mask = 0xff;
        byte += 1;
    }
    true
}

/// The netmask of `bits` bits: the first `bits` bits are 1.
fn netmask(bits: u8) -> [u8; 16] {
    let mut mask = [0u8; 16];
    let whole = usize::from(bits / 8);
    mask[..whole].fill(0xff);
    if bits % 8 != 0 {
        mask[whole] = 0xff << (8 - bits % 8);
    }
    mask
}

/// `ip_addrsize` of a value of the family `family`.
fn addrsize(family: u8) -> usize {
    if family == PGSQL_AF_INET {
        4
    } else {
        16
    }
}

/// `ip_maxbits` of a value of the family `family`.
fn maxbits(family: u8) -> u8 {
    if family == PGSQL_AF_INET {
        32
    } else {
        128
    }
}

fn result_is_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "result is out of range")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{call, error_of, i, int32, run};

    fn inet_of(text: &str) -> Value {
        run("inet_in", &[datum::cstring(text)])
    }

    fn cidr_of(text: &str) -> Value {
        run("cidr_in", &[datum::cstring(text)])
    }

    /// The text of an `inet`.
    fn inet_text(value: Value) -> String {
        datum::get_text(&run("inet_out", &[value])).to_string()
    }

    /// The text of a `cidr`.
    fn cidr_text(value: Value) -> String {
        datum::get_text(&run("cidr_out", &[value])).to_string()
    }

    fn text(value: Value) -> String {
        datum::get_text(&value).to_string()
    }

    fn bool_text(value: Value) -> &'static str {
        if datum::get_bool(&value) {
            "t"
        } else {
            "f"
        }
    }

    /// The bytes of the `bytea` whose text is `hex`, as psql shows it.
    fn bytea(hex: &str) -> Value {
        let hex = hex.strip_prefix("\\x").unwrap();
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect();
        datum::bytea(bytes)
    }

    /// The rows of a result of psql in the unaligned format.
    fn rows(table: &str) -> impl Iterator<Item = Vec<&str>> {
        table
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| line.split('|').collect())
    }

    /// The DETAIL of the error of a call.
    fn detail_of(symbol: &str, args: &[Value]) -> Option<String> {
        match call(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => error.detail,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn inet_input_and_output() {
        // select t, t::inet
        let table = "
            192.168.1.5|192.168.1.5
            192.168.1.5/24|192.168.1.5/24
            192.168.1.5/32|192.168.1.5
            0.0.0.0/0|0.0.0.0/0
            255.255.255.255|255.255.255.255
            10.1.2.3/8|10.1.2.3/8
            1.2.3.4.|1.2.3.4
            192.168.1/24|192.168.1.0/24
            10/8|10.0.0.0/8
            1.2/16|1.2.0.0/16
            001.002.003.004|1.2.3.4
            1.2.3.4/032|1.2.3.4
            1.2.3.4/0|1.2.3.4/0
            1/8|1.0.0.0/8
            1.2/8|1.2.0.0/8
            1.2/17|1.2.0.0/17
            1.2.3.4/4294967295|1.2.3.4
            1.2.3.4/4294967328|1.2.3.4
            ::1|::1
            ::|::
            ::/0|::/0
            2001:db8::1|2001:db8::1
            2001:DB8::1/64|2001:db8::1/64
            ::ffff:1.2.3.4|::ffff:1.2.3.4
            ::1.2.3.4|::1.2.3.4
            ::1.2.3.4/120|::1.2.3.4/120
            1:2:3:4:5:6:7:8|1:2:3:4:5:6:7:8
            1::8|1::8
            1:0:0:4:0:0:0:8|1:0:0:4::8
            1:0:0:0:5:0:0:8|1::5:0:0:8
            0:0:1::|0:0:1::
            1::|1::
            ::2:3:4:5:6:7:8|0:2:3:4:5:6:7:8
            1:2:3:4:5:6:7::|1:2:3:4:5:6:7:0
            fe80::1/10|fe80::1/10
            ::ffff:0:0|::ffff:0.0.0.0
            ::fffe:1.2.3.4|::fffe:102:304
            0:0:0:0:0:0:0:1|::1
            ::0.0.0.1|::1
            ::0.1.0.0|::0.1.0.0
            ::1:0:0|::1:0:0
            1:2:3:4:5:6:1.2.3.4|1:2:3:4:5:6:102:304
            ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/128|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff
            ::1.2|::1.2.0.0
            ::1..2|::1.0.2.0
            ::1.2.3.4/64|::1.2.3.4/64
            ::1./64|::1.0.0.0/64
            ::.1|::0.1.0.0
            64:ff9b::192.0.2.33|64:ff9b::c000:221
            0:0:0:0:0:ffff:1.2.3.4|::ffff:1.2.3.4
            ::2:1.2.3.4|::2:102:304
            1::1.2.3.4|1::102:304
            ::ffff:1.2.3.4/96|::ffff:1.2.3.4/96
            0::0:1.2.3.4/128|::1.2.3.4
        ";
        for row in rows(table) {
            assert_eq!(inet_text(inet_of(row[0])), row[1], "{:?}", row[0]);
        }
    }

    #[test]
    fn cidr_input_and_output() {
        // select t, t::cidr
        let table = "
            192.168.1.0/24|192.168.1.0/24
            192.168.1|192.168.1.0/24
            192.168|192.168.0.0/24
            192|192.0.0.0/24
            10|10.0.0.0/8
            10.1|10.1.0.0/16
            10.1.2|10.1.2.0/24
            10.1.2.3|10.1.2.3/32
            128|128.0.0.0/16
            128.1|128.1.0.0/16
            128.1.2|128.1.2.0/24
            191.255|191.255.0.0/16
            192.0.2|192.0.2.0/24
            224|224.0.0.0/4
            224.1|224.1.0.0/16
            225|225.0.0.0/8
            239.1.2|239.1.2.0/24
            240|240.0.0.0/32
            240.1|240.1.0.0/32
            255|255.0.0.0/32
            10.1/16|10.1.0.0/16
            10/8|10.0.0.0/8
            10.0.0.0/8|10.0.0.0/8
            0/0|0.0.0.0/0
            0.0.0.0/0|0.0.0.0/0
            1.2.3.4/32|1.2.3.4/32
            1.2.3.4/31|1.2.3.4/31
            0x0a|10.0.0.0/8
            0x0a01|10.1.0.0/16
            0x0A010203|10.1.2.3/32
            0xa|160.0.0.0/16
            0xa0b/16|160.176.0.0/16
            0x0a/8|10.0.0.0/8
            0xff|255.0.0.0/32
            0xe0|224.0.0.0/4
            0xe1|225.0.0.0/8
            172.16/12|172.16.0.0/12
            10.1.2.3/32|10.1.2.3/32
            0|0.0.0.0/8
            127|127.0.0.0/8
            0x7f000001|127.0.0.1/32
            0xa0/4|160.0.0.0/4
            0xabc|171.192.0.0/16
            0x0a0/12|10.0.0.0/12
            0xa0b/12|160.176.0.0/12
            10/4294967295|10.0.0.0/8
            192.168.1/4294967295|192.168.1.0/24
            ::/0|::/0
            ::1/128|::1/128
            2001:db8::/32|2001:db8::/32
            2001:db8::|2001:db8::/128
            ::ffff:1.2.3.0/120|::ffff:1.2.3.0/120
            ::ffff:1.2.3.4|::ffff:1.2.3.4/128
            2001:4f8:3:ba::/64|2001:4f8:3:ba::/64
            2001:4f8:3:ba:2e0:81ff:fe22:d1f1/128|2001:4f8:3:ba:2e0:81ff:fe22:d1f1/128
            ffff::/16|ffff::/16
            ::1.2.3.4|::1.2.3.4/128
            ::1.2/112|::1.2.0.0/112
        ";
        for row in rows(table) {
            assert_eq!(cidr_text(cidr_of(row[0])), row[1], "{:?}", row[0]);
        }
    }

    #[test]
    fn input_errors() {
        for text in [
            "x",
            "",
            "1.2.3",
            "1.2.3.",
            "1.2.3.4/33",
            "1.2.3.4/",
            "1.2.3.4/3 ",
            " 1.2.3.4",
            "1.2.3.4 ",
            "256.1.2.3",
            "1.2.3.4.5",
            "1..2.3",
            "1.2.3.4/-1",
            "/24",
            "1.2.3.4/2147483648",
            "0x0a000001",
            ":",
            ":1",
            "1:",
            "1::2::3",
            "1:2:3:4:5:6:7",
            "1:2:3:4:5:6:7:8:9",
            "12345::1",
            "::1/129",
            "::1/",
            "::1/01",
            "::g",
            "1:2:3:4:5:6:7:1.2.3.4",
            "::1.2.3.4.5",
            "::01.2.3.4",
            "::256.2.3.4",
            "1:2:3:4:5:6:7::8",
            ":::",
            "::1 ",
            "1.2.3.4:80",
        ] {
            assert_eq!(
                error_of("inet_in", &[datum::cstring(text)]),
                (
                    "22P02",
                    format!("invalid input syntax for type inet: \"{text}\"")
                ),
            );
        }
        for text in [
            "x",
            "",
            "1.2.3.4/33",
            "1.2.3.4.5",
            "1.2.3.",
            "1.2.3.4/",
            "256",
            "0x",
            "0xg",
            "0x0a0b0c0d0e",
            "0x0a.1",
            "10./8",
            "10.1.2.3/2147483648",
            "10/",
        ] {
            assert_eq!(
                error_of("cidr_in", &[datum::cstring(text)]),
                (
                    "22P02",
                    format!("invalid input syntax for type cidr: \"{text}\"")
                ),
            );
        }
        for text in [
            "192.168.1.5/24",
            "10.1.2.3/8",
            "2001:db8::1/64",
            "::1/127",
            "1.2.3.4/0",
            "0x0a000001/8",
            "0xa/0",
            "1/4",
            "::1.0.0.0/100",
        ] {
            let args = [datum::cstring(text)];
            assert_eq!(
                error_of("cidr_in", &args),
                ("22P02", format!("invalid cidr value: \"{text}\"")),
            );
            assert_eq!(
                detail_of("cidr_in", &args).as_deref(),
                Some("Value has bits set to right of mask.")
            );
        }
    }

    #[test]
    fn functions_of_an_inet() {
        // select v, host(v), text(v), abbrev(v), masklen(v), family(v),
        //        broadcast(v), network(v), netmask(v), hostmask(v), ~v, v::cidr,
        //        set_masklen(v, 16), set_masklen(v, -1), inet_send(v),
        //        hashinet(v), hashinetextended(v, 0), hashinetextended(v, 99)
        let table = r"
            192.168.1.5/24|192.168.1.5|192.168.1.5/24|192.168.1.5/24|24|4|192.168.1.255/24|192.168.1.0/24|255.255.255.0|0.0.0.255|63.87.254.250/24|192.168.1.0/24|192.168.1.5/16|192.168.1.5|\x02180004c0a80105|-121925536|-1924731418492301216|5417227240622559685
            10.1.2.3|10.1.2.3|10.1.2.3/32|10.1.2.3|32|4|10.1.2.3|10.1.2.3/32|255.255.255.255|0.0.0.0|245.254.253.252|10.1.2.3/32|10.1.2.3/16|10.1.2.3|\x022000040a010203|1464440404|468164686702548564|7049819961469315541
            0.0.0.0/0|0.0.0.0|0.0.0.0/0|0.0.0.0/0|0|4|255.255.255.255/0|0.0.0.0/0|0.0.0.0|255.255.255.255|255.255.255.255/0|0.0.0.0/0|0.0.0.0/16|0.0.0.0|\x0200000400000000|-1053905972|5070247172917603276|-2188030569626465265
            255.255.255.255/1|255.255.255.255|255.255.255.255/1|255.255.255.255/1|1|4|255.255.255.255/1|128.0.0.0/1|128.0.0.0|127.255.255.255|0.0.0.0/1|128.0.0.0/1|255.255.255.255/16|255.255.255.255|\x02010004ffffffff|704859022|-7343867521054585970|-8295158814238149383
            172.16.5.9/12|172.16.5.9|172.16.5.9/12|172.16.5.9/12|12|4|172.31.255.255/12|172.16.0.0/12|255.240.0.0|0.15.255.255|83.239.250.246/12|172.16.0.0/12|172.16.5.9/16|172.16.5.9|\x020c0004ac100509|712883440|6730847213976403184|-1811230006333022343
            1.2.3.4/31|1.2.3.4|1.2.3.4/31|1.2.3.4/31|31|4|1.2.3.5/31|1.2.3.4/31|255.255.255.254|0.0.0.1|254.253.252.251/31|1.2.3.4/31|1.2.3.4/16|1.2.3.4|\x021f000401020304|1660421693|-4784961855234243011|2208886255513162561
            2001:db8::1/64|2001:db8::1|2001:db8::1/64|2001:db8::1/64|64|6|2001:db8::ffff:ffff:ffff:ffff/64|2001:db8::/64|ffff:ffff:ffff:ffff::|::ffff:ffff:ffff:ffff|dffe:f247:ffff:ffff:ffff:ffff:ffff:fffe/64|2001:db8::/64|2001:db8::1/16|2001:db8::1|\x0340001020010db8000000000000000000000001|1717432752|-2817879782935629392|1253576903969935331
            ::1|::1|::1/128|::1|128|6|::1|::1/128|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|::|ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe|::1/128|::1/16|::1|\x0380001000000000000000000000000000000001|1984372031|-973879421452214977|-84611330681739173
            ::/0|::|::/0|::/0|0|6|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/0|::/0|::|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/0|::/0|::/16|::|\x0300001000000000000000000000000000000000|-1837327312|-7874200030788412368|-6589863877947077219
            ::ffff:1.2.3.4/100|::ffff:1.2.3.4|::ffff:1.2.3.4/100|::ffff:1.2.3.4/100|100|6|::ffff:15.255.255.255/100|::ffff:0.0.0.0/100|ffff:ffff:ffff:ffff:ffff:ffff:f000:0|::15.255.255.255|ffff:ffff:ffff:ffff:ffff:0:fefd:fcfb/100|::ffff:0.0.0.0/100|::ffff:1.2.3.4/16|::ffff:1.2.3.4|\x0364001000000000000000000000ffff01020304|-428819211|330197639338441973|8399903668088692440
            fe80::202:b3ff:fe1e:8329/10|fe80::202:b3ff:fe1e:8329|fe80::202:b3ff:fe1e:8329/10|fe80::202:b3ff:fe1e:8329/10|10|6|febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff/10|fe80::/10|ffc0::|3f:ffff:ffff:ffff:ffff:ffff:ffff:ffff|17f:ffff:ffff:ffff:fdfd:4c00:1e1:7cd6/10|fe80::/10|fe80::202:b3ff:fe1e:8329/16|fe80::202:b3ff:fe1e:8329|\x030a0010fe800000000000000202b3fffe1e8329|-723857657|6723003541400243975|-2360855486210308896
            ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/127|127|6|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe|::1|::/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe/127|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/16|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|\x037f0010ffffffffffffffffffffffffffffffff|-1148506909|-8655996584639910685|-2200318608304574145
        ";
        for row in rows(table) {
            let v = || inet_of(row[0]);
            let int = |text: &str| i(text.parse::<i64>().unwrap());
            assert_eq!(inet_text(v()), row[0]);
            assert_eq!(text(run("network_host", &[v()])), row[1]);
            assert_eq!(text(run("network_show", &[v()])), row[2]);
            assert_eq!(text(run("inet_abbrev", &[v()])), row[3]);
            assert_eq!(run("network_masklen", &[v()]), int(row[4]));
            assert_eq!(run("network_family", &[v()]), int(row[5]));
            assert_eq!(inet_text(run("network_broadcast", &[v()])), row[6]);
            assert_eq!(cidr_text(run("network_network", &[v()])), row[7]);
            assert_eq!(inet_text(run("network_netmask", &[v()])), row[8]);
            assert_eq!(inet_text(run("network_hostmask", &[v()])), row[9]);
            assert_eq!(inet_text(run("inetnot", &[v()])), row[10]);
            assert_eq!(cidr_text(run("inet_to_cidr", &[v()])), row[11]);
            assert_eq!(inet_text(run("inet_set_masklen", &[v(), i(16)])), row[12]);
            assert_eq!(inet_text(run("inet_set_masklen", &[v(), i(-1)])), row[13]);
            assert_eq!(run("inet_send", &[v()]), bytea(row[14]));
            assert_eq!(inet_text(run("inet_recv", &[bytea(row[14])])), row[0]);
            assert_eq!(run("hashinet", &[v()]), int(row[15]));
            assert_eq!(run("hashinetextended", &[v(), i(0)]), int(row[16]));
            assert_eq!(run("hashinetextended", &[v(), i(99)]), int(row[17]));
        }
    }

    #[test]
    fn functions_of_a_cidr() {
        // select v, host(v), text(v), abbrev(v), masklen(v), family(v),
        //        broadcast(v), network(v), netmask(v), hostmask(v),
        //        set_masklen(v, 16), set_masklen(v, -1), set_masklen(v, 0),
        //        cidr_send(v)
        let table = r"
            192.168.1.0/24|192.168.1.0|192.168.1.0/24|192.168.1/24|24|4|192.168.1.255/24|192.168.1.0/24|255.255.255.0|0.0.0.255|192.168.0.0/16|192.168.1.0/32|0.0.0.0/0|\x02180104c0a80100
            10.0.0.0/8|10.0.0.0|10.0.0.0/8|10/8|8|4|10.255.255.255/8|10.0.0.0/8|255.0.0.0|0.255.255.255|10.0.0.0/16|10.0.0.0/32|0.0.0.0/0|\x020801040a000000
            10.1.2.3/32|10.1.2.3|10.1.2.3/32|10.1.2.3/32|32|4|10.1.2.3|10.1.2.3/32|255.255.255.255|0.0.0.0|10.1.0.0/16|10.1.2.3/32|0.0.0.0/0|\x022001040a010203
            0.0.0.0/0|0.0.0.0|0.0.0.0/0|0/0|0|4|255.255.255.255/0|0.0.0.0/0|0.0.0.0|255.255.255.255|0.0.0.0/16|0.0.0.0/32|0.0.0.0/0|\x0200010400000000
            128.0.0.0/1|128.0.0.0|128.0.0.0/1|128/1|1|4|255.255.255.255/1|128.0.0.0/1|128.0.0.0|127.255.255.255|128.0.0.0/16|128.0.0.0/32|0.0.0.0/0|\x0201010480000000
            172.16.0.0/12|172.16.0.0|172.16.0.0/12|172.16/12|12|4|172.31.255.255/12|172.16.0.0/12|255.240.0.0|0.15.255.255|172.16.0.0/16|172.16.0.0/32|0.0.0.0/0|\x020c0104ac100000
            10.64.0.0/10|10.64.0.0|10.64.0.0/10|10.64/10|10|4|10.127.255.255/10|10.64.0.0/10|255.192.0.0|0.63.255.255|10.64.0.0/16|10.64.0.0/32|0.0.0.0/0|\x020a01040a400000
            1.2.3.4/31|1.2.3.4|1.2.3.4/31|1.2.3.4/31|31|4|1.2.3.5/31|1.2.3.4/31|255.255.255.254|0.0.0.1|1.2.0.0/16|1.2.3.4/32|0.0.0.0/0|\x021f010401020304
            2001:db8::/32|2001:db8::|2001:db8::/32|2001:db8/32|32|6|2001:db8:ffff:ffff:ffff:ffff:ffff:ffff/32|2001:db8::/32|ffff:ffff::|::ffff:ffff:ffff:ffff:ffff:ffff|2001::/16|2001:db8::/128|::/0|\x0320011020010db8000000000000000000000000
            2001:db8::/33|2001:db8::|2001:db8::/33|2001:db8::/33|33|6|2001:db8:7fff:ffff:ffff:ffff:ffff:ffff/33|2001:db8::/33|ffff:ffff:8000::|::7fff:ffff:ffff:ffff:ffff:ffff|2001::/16|2001:db8::/128|::/0|\x0321011020010db8000000000000000000000000
            ::1/128|::1|::1/128|::1/128|128|6|::1|::1/128|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|::|::/16|::1/128|::/0|\x0380011000000000000000000000000000000001
            ::/0|::|::/0|::/0|0|6|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/0|::/0|::|ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|::/16|::/128|::/0|\x0300011000000000000000000000000000000000
        ";
        for row in rows(table) {
            let v = || cidr_of(row[0]);
            let int = |text: &str| i(text.parse::<i64>().unwrap());
            assert_eq!(cidr_text(v()), row[0]);
            assert_eq!(text(run("network_host", &[v()])), row[1]);
            assert_eq!(text(run("network_show", &[v()])), row[2]);
            assert_eq!(text(run("cidr_abbrev", &[v()])), row[3]);
            assert_eq!(run("network_masklen", &[v()]), int(row[4]));
            assert_eq!(run("network_family", &[v()]), int(row[5]));
            assert_eq!(inet_text(run("network_broadcast", &[v()])), row[6]);
            assert_eq!(cidr_text(run("network_network", &[v()])), row[7]);
            assert_eq!(inet_text(run("network_netmask", &[v()])), row[8]);
            assert_eq!(inet_text(run("network_hostmask", &[v()])), row[9]);
            assert_eq!(cidr_text(run("cidr_set_masklen", &[v(), i(16)])), row[10]);
            assert_eq!(cidr_text(run("cidr_set_masklen", &[v(), i(-1)])), row[11]);
            assert_eq!(cidr_text(run("cidr_set_masklen", &[v(), i(0)])), row[12]);
            assert_eq!(run("cidr_send", &[v()]), bytea(row[13]));
            assert_eq!(cidr_text(run("cidr_recv", &[bytea(row[13])])), row[0]);
        }
    }

    #[test]
    fn abbrev_of_a_cidr() {
        // select v, abbrev(v)
        let table = "
            192.168.1.0/24|192.168.1/24
            10.0.0.0/8|10/8
            10.1.2.3/32|10.1.2.3/32
            0.0.0.0/0|0/0
            128.0.0.0/1|128/1
            172.16.0.0/12|172.16/12
            10.64.0.0/10|10.64/10
            1.2.3.4/31|1.2.3.4/31
            10.0.0.0/9|10.0/9
            10.1.0.0/17|10.1.0/17
            0.0.0.0/1|0/1
            0.0.0.0/8|0/8
            0.0.0.0/32|0.0.0.0/32
            255.255.255.255/32|255.255.255.255/32
            192.168.0.0/23|192.168.0/23
            2001:db8::/32|2001:db8/32
            2001:db8::/33|2001:db8::/33
            ::1/128|::1/128
            ::/0|::/0
            ::ffff:1.2.3.0/120|::ffff:1.2.3/120
            ::1.2.0.0/112|::1.2/112
            ::1.0.0.0/104|::1.0/104
            ::16.0.0.0/100|::16.0/100
            ::ffff:0.0.0.0/96|::ffff/96
            ::ffff:1.0.0.0/104|::ffff:1.0/104
            1:0:0:4::/64|1::4/64
            1::5:0:0:0/80|1::5/80
            0:0:1:1::1/128|0:0:1:1::1/128
            0:1:0:0:1::/128|0:1:0:0:1::/128
            ::1:0:0/112|::1:0/112
            ::2/128|::2/128
            ::100/128|:.1.0/128
            ::101/128|::101/128
            ::1.2.3.4/128|::1.2.3.4/128
            ff00::/8|ff00::/8
            8000::/1|8000::/1
            1:2:3:4:5:6:7:8/128|1:2:3:4:5:6:7:8/128
            ::1.2.3.4/127|::1.2.3.4/127
            ::1.2.3.128/121|::1.2.3.128/121
            1:0:2::3:0:0/128|1:0:2::3:0:0/128
            1::2:0:3:0:0/128|1:0:0:2::0/128
            0:1:0:0:2::/128|0:1:0:0:2::/128
            1:0:2:0:3::/128|1:0:2::0/128
            0:0:1::2:0/128|0:0:1::2:0/128
            1::2:0:0:0/128|1::2:0:0:0/128
            ::/1|::/1
            ::/16|::/16
            ::/17|::/17
            ::/128|::/128
            ::/127|::/127
            1::/16|1::/16
            1::/128|1::/128
            0:1::/32|::1/32
            0:0:1::/48|::1/48
            ::ffff:1.2.3.4/128|::ffff:1.2.3.4/128
            ::ffff:0.0.0.0/96|::ffff/96
            ::ffff:1.2.0.0/112|::ffff:1.2/112
            ::1.2.3.0/120|::1.2.3/120
            ::1/128|::1/128
            ::1.2.3.4/126|::1.2.3.4/126
            ::255.255.255.255/128|::255.255.255.255/128
            ::fffe:102:304/128|::fffe:102:304/128
            ::1:0:0/96|::1/96
            1:2:3:4:5:6:7:0/112|1:2:3:4:5:6:7/112
            1:2:3:4:5:6::/96|1:2:3:4:5:6/96
            1::1/128|1::1/128
            ::2:0:0:0:1/128|::2:0:0:0:1/128
        ";
        for row in rows(table) {
            let v = cidr_of(row[0]);
            assert_eq!(text(run("cidr_abbrev", &[v])), row[1], "{:?}", row[0]);
        }
    }

    #[test]
    fn comparisons() {
        // select a, b, network_cmp(a, b), a < b, a <= b, a = b, a >= b, a > b,
        //        a <> b, a << b, a <<= b, a >> b, a >>= b, a && b,
        //        network_smaller(a, b), network_larger(a, b),
        //        inet_same_family(a, b)
        let table = "
            192.168.1.5/24|192.168.1.0/24|1|f|f|f|t|t|t|f|t|f|t|t|192.168.1.0/24|192.168.1.5/24|t
            192.168.1.5/24|192.168.1.5/24|0|f|t|t|t|f|f|f|t|f|t|t|192.168.1.5/24|192.168.1.5/24|t
            192.168.1.5/24|192.168.1.5/25|-1|t|t|f|f|f|t|f|f|t|t|t|192.168.1.5/24|192.168.1.5/25|t
            192.168.1.5|192.168.1.0/24|8|f|f|f|t|t|t|t|t|f|f|t|192.168.1.0/24|192.168.1.5|t
            192.168.1.0/24|192.168.1.5|-8|t|t|f|f|f|t|f|f|t|t|t|192.168.1.0/24|192.168.1.5|t
            192.168.1.0/24|192.168.0.0/16|8|f|f|f|t|t|t|t|t|f|f|t|192.168.0.0/16|192.168.1.0/24|t
            10.0.0.0/8|11.0.0.0/8|-1|t|t|f|f|f|t|f|f|f|f|f|10.0.0.0/8|11.0.0.0/8|t
            10.0.0.0/7|11.0.0.0/7|-1|t|t|f|f|f|t|f|t|f|t|t|10.0.0.0/7|11.0.0.0/7|t
            10.0.0.0/7|11.0.0.0/8|-1|t|t|f|f|f|t|f|f|t|t|t|10.0.0.0/7|11.0.0.0/8|t
            10.128.0.0/9|10.0.0.0/9|1|f|f|f|t|t|t|f|f|f|f|f|10.0.0.0/9|10.128.0.0/9|t
            1.2.3.4|::1|-1|t|t|f|f|f|t|f|f|f|f|f|1.2.3.4|::1|f
            ::1|1.2.3.4|1|f|f|f|t|t|t|f|f|f|f|f|1.2.3.4|::1|f
            ::1|::2|-1|t|t|f|f|f|t|f|f|f|f|f|::1|::2|t
            2001:db8::/32|2001:db8:1::/48|-16|t|t|f|f|f|t|f|f|t|t|t|2001:db8::/32|2001:db8:1::/48|t
            2001:db8::1/64|2001:db8::2/64|-1|t|t|f|f|f|t|f|t|f|t|t|2001:db8::1/64|2001:db8::2/64|t
            0.0.0.0/0|255.255.255.255|-32|t|t|f|f|f|t|f|f|t|t|t|0.0.0.0/0|255.255.255.255|t
            ::/0|::|-128|t|t|f|f|f|t|f|f|t|t|t|::/0|::|t
            1.2.3.4/0|9.9.9.9/0|-1|t|t|f|f|f|t|f|t|f|t|t|1.2.3.4/0|9.9.9.9/0|t
            10.0.0.0/8|10.0.0.0/8|0|f|t|t|t|f|f|f|t|f|t|t|10.0.0.0/8|10.0.0.0/8|t
        ";
        for row in rows(table) {
            let args = || [inet_of(row[0]), inet_of(row[1])];
            let label = format!("{:?} and {:?}", row[0], row[1]);
            assert_eq!(
                int32(run("network_cmp", &args())),
                row[2].parse::<i32>().unwrap(),
                "{label}"
            );
            let functions = [
                "network_lt",
                "network_le",
                "network_eq",
                "network_ge",
                "network_gt",
                "network_ne",
                "network_sub",
                "network_subeq",
                "network_sup",
                "network_supeq",
                "network_overlap",
            ];
            for (function, expected) in functions.iter().zip(&row[3..]) {
                assert_eq!(
                    bool_text(run(function, &args())),
                    *expected,
                    "{function} of {label}"
                );
            }
            assert_eq!(inet_text(run("network_smaller", &args())), row[14]);
            assert_eq!(inet_text(run("network_larger", &args())), row[15]);
            assert_eq!(bool_text(run("inet_same_family", &args())), row[16]);
        }
    }

    #[test]
    fn set_masklen() {
        let invalid = |bits: i32| ("22023", format!("invalid mask length: {bits}"));
        let v4 = || inet_of("1.2.3.4");
        assert_eq!(error_of("inet_set_masklen", &[v4(), i(33)]), invalid(33));
        assert_eq!(error_of("inet_set_masklen", &[v4(), i(-2)]), invalid(-2));
        assert_eq!(
            error_of("inet_set_masklen", &[inet_of("::1"), i(129)]),
            invalid(129)
        );
        let net = || cidr_of("1.2.3.0/24");
        assert_eq!(error_of("cidr_set_masklen", &[net(), i(33)]), invalid(33));
        assert_eq!(error_of("cidr_set_masklen", &[net(), i(-2)]), invalid(-2));

        let set =
            |text: &str, bits: i32| inet_text(run("inet_set_masklen", &[inet_of(text), i(bits)]));
        assert_eq!(set("::1", 128), "::1");
        assert_eq!(set("::1", 0), "::1/0");
        let set =
            |text: &str, bits: i32| cidr_text(run("cidr_set_masklen", &[cidr_of(text), i(bits)]));
        assert_eq!(set("1.2.3.0/24", 32), "1.2.3.0/32");
        // The bits to the right of the new mask become zero.
        assert_eq!(set("1.2.3.255/32", 25), "1.2.3.128/25");
        assert_eq!(set("ffff::ffff/128", 121), "ffff::ff80/121");
        assert_eq!(set("ffff::ffff/128", 0), "::/0");
    }

    #[test]
    fn merge() {
        let merge = |a: &str, b: &str| cidr_text(run("inet_merge", &[inet_of(a), inet_of(b)]));
        assert_eq!(merge("192.168.1.5/24", "192.168.2.5/24"), "192.168.0.0/22");
        assert_eq!(merge("10.1.2.3", "10.1.2.3"), "10.1.2.3/32");
        assert_eq!(merge("0.0.0.0", "255.255.255.255"), "0.0.0.0/0");
        assert_eq!(
            merge("192.168.1.5/24", "192.168.1.200/30"),
            "192.168.1.0/24"
        );
        assert_eq!(
            merge("2001:db8::1/64", "2001:db8:0:1::1/64"),
            "2001:db8::/63"
        );
        assert_eq!(merge("::1", "::2"), "::/126");
        assert_eq!(merge("10.0.0.1/8", "10.255.0.0/16"), "10.0.0.0/8");
        assert_eq!(merge("10.128.0.0/9", "10.0.0.0/9"), "10.0.0.0/8");
        assert_eq!(merge("1.2.3.4/0", "1.2.3.4"), "0.0.0.0/0");
        assert_eq!(merge("1.2.3.4/31", "1.2.3.5/31"), "1.2.3.4/31");
        assert_eq!(merge("128.0.0.0/8", "0.0.0.0/8"), "0.0.0.0/0");
        assert_eq!(merge("1.255.0.0/16", "1.254.0.0/16"), "1.254.0.0/15");
        assert_eq!(merge("ffff::/16", "fffe::/16"), "fffe::/15");
        assert_eq!(merge("1.2.3.4", "1.2.3.5"), "1.2.3.4/31");
        assert_eq!(merge("1.2.3.4", "1.2.3.132"), "1.2.3.0/24");
        assert_eq!(
            error_of("inet_merge", &[inet_of("192.168.1.5/24"), inet_of("::1")]),
            (
                "22023",
                "cannot merge addresses from different families".to_string()
            )
        );
    }

    #[test]
    fn bitwise_and_and_or() {
        let and = |a: &str, b: &str| inet_text(run("inetand", &[inet_of(a), inet_of(b)]));
        let or = |a: &str, b: &str| inet_text(run("inetor", &[inet_of(a), inet_of(b)]));
        assert_eq!(and("192.168.1.5/24", "255.255.0.0"), "192.168.0.0");
        assert_eq!(or("192.168.1.5/24", "0.0.0.255/30"), "192.168.1.255/30");
        assert_eq!(and("::1", "::3/64"), "::1");
        assert_eq!(or("2001:db8::/32", "::1"), "2001:db8::1");
        let mixed = || [inet_of("192.168.1.5"), inet_of("::1")];
        assert_eq!(
            error_of("inetand", &mixed()),
            (
                "22023",
                "cannot AND inet values of different sizes".to_string()
            )
        );
        assert_eq!(
            error_of("inetor", &mixed()),
            (
                "22023",
                "cannot OR inet values of different sizes".to_string()
            )
        );
    }

    #[test]
    fn addition_and_subtraction_of_an_integer() {
        let pl = |a: &str, n: i64| inet_text(run("inetpl", &[inet_of(a), i(n)]));
        let mi = |a: &str, n: i64| inet_text(run("inetmi_int8", &[inet_of(a), i(n)]));
        let all_ones = "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff";
        assert_eq!(pl("192.168.1.5/24", 1), "192.168.1.6/24");
        assert_eq!(pl("192.168.1.5/24", 251), "192.168.2.0/24");
        assert_eq!(pl("192.168.1.255", 1), "192.168.2.0");
        assert_eq!(pl("0.0.0.0", 4294967295), "255.255.255.255");
        assert_eq!(mi("255.255.255.255", 4294967295), "0.0.0.0");
        assert_eq!(pl("255.255.255.255", -4294967295), "0.0.0.0");
        assert_eq!(mi("10.0.0.0", 1), "9.255.255.255");
        assert_eq!(pl("::1", i64::MAX), "::8000:0:0:0");
        assert_eq!(mi("::1", 1), "::");
        assert_eq!(mi(all_ones, i64::MAX), "ffff:ffff:ffff:ffff:8000::");
        assert_eq!(pl("1::", i64::MIN), "0:ffff:ffff:ffff:8000::");
        assert_eq!(mi("1::", 1), "0:ffff:ffff:ffff:ffff:ffff:ffff:ffff");
        assert_eq!(pl("192.168.1.5/24", 0), "192.168.1.5/24");
        assert_eq!(pl("::ffff:ffff:ffff:ffff", 1), "0:0:0:1::");
        // The negation of the least `int8` is that same value.
        assert_eq!(mi("1::", i64::MIN), "0:ffff:ffff:ffff:8000::");
        assert_eq!(
            mi(all_ones, i64::MIN),
            "ffff:ffff:ffff:ffff:7fff:ffff:ffff:ffff"
        );

        let out_of_range = ("22003", "result is out of range".to_string());
        let pl_error = |a: &str, n: i64| error_of("inetpl", &[inet_of(a), i(n)]);
        let mi_error = |a: &str, n: i64| error_of("inetmi_int8", &[inet_of(a), i(n)]);
        assert_eq!(pl_error("255.255.255.255", 1), out_of_range);
        assert_eq!(mi_error("0.0.0.0", 1), out_of_range);
        assert_eq!(pl_error("0.0.0.0", 4294967296), out_of_range);
        assert_eq!(pl_error("0.0.0.0", -1), out_of_range);
        assert_eq!(pl_error(all_ones, 1), out_of_range);
        assert_eq!(mi_error("::", 1), out_of_range);
        assert_eq!(mi_error("::", i64::MIN), out_of_range);
        assert_eq!(pl_error("::", i64::MIN), out_of_range);
    }

    #[test]
    fn subtraction_of_two_addresses() {
        let mi = |a: &str, b: &str| run("inetmi", &[inet_of(a), inet_of(b)]);
        assert_eq!(mi("192.168.1.5", "192.168.1.0"), i(5));
        assert_eq!(mi("192.168.1.0", "192.168.1.5"), i(-5));
        assert_eq!(mi("255.255.255.255", "0.0.0.0"), i(4294967295i64));
        assert_eq!(mi("0.0.0.0", "255.255.255.255"), i(-4294967295i64));
        assert_eq!(mi("::1", "::"), i(1));
        assert_eq!(mi("::", "::1"), i(-1));
        assert_eq!(mi("::8000:0:0:0", "::1"), i(i64::MAX));
        assert_eq!(mi("::7fff:ffff:ffff:ffff", "::"), i(i64::MAX));
        assert_eq!(mi("::", "::8000:0:0:0"), i(i64::MIN));
        // The mask lengths do not count.
        assert_eq!(mi("1.2.3.4/8", "1.2.3.4/24"), i(0));
        assert_eq!(mi("2001:db8::10", "2001:db8::1"), i(15));

        let out_of_range = ("22003", "result is out of range".to_string());
        let error = |a: &str, b: &str| error_of("inetmi", &[inet_of(a), inet_of(b)]);
        assert_eq!(error("::8000:0:0:0", "::"), out_of_range);
        assert_eq!(error("::", "::8000:0:0:1"), out_of_range);
        assert_eq!(error("ffff::", "::"), out_of_range);
        assert_eq!(error("::", "ffff::"), out_of_range);
        assert_eq!(error("::1:0:0:0:0", "::"), out_of_range);
        assert_eq!(
            error("1.2.3.4", "::1"),
            (
                "22023",
                "cannot subtract inet values of different sizes".to_string()
            )
        );
    }

    #[test]
    fn binary_input() {
        let hex = |hex: &str| bytea(&format!("\\x{hex}"));
        // The bytes of a COPY in the binary format, and the value that
        // COPY stored.
        let inets = "
            022000040a000001|10.0.0.1
            021800040a000001|10.0.0.1/24
            021801040a000001|10.0.0.1/24
            0380001020010db8000000000000000000000001|2001:db8::1
            0340001020010db8000000000000000000000001|2001:db8::1/64
        ";
        for row in rows(inets) {
            assert_eq!(inet_text(run("inet_recv", &[hex(row[0])])), row[1]);
        }
        let cidrs = "
            021801040a000000|10.0.0.0/24
            021800040a000000|10.0.0.0/24
            0320011020010db8000000000000000000000000|2001:db8::/32
        ";
        for row in rows(cidrs) {
            assert_eq!(cidr_text(run("cidr_recv", &[hex(row[0])])), row[1]);
        }

        let errors = "
            inet_recv|012000040a000001|22P03|invalid address family in external \"inet\" value
            inet_recv|002000040a000001|22P03|invalid address family in external \"inet\" value
            inet_recv|022100040a000001|22P03|invalid bits in external \"inet\" value
            inet_recv|0381001020010db8000000000000000000000001|22P03|invalid bits in external \"inet\" value
            inet_recv|022000050a00000101|22P03|invalid length in external \"inet\" value
            inet_recv|032000040a000001|22P03|invalid length in external \"inet\" value
            inet_recv|022000040a0000|08P01|no data left in message
            inet_recv|0220|08P01|no data left in message
            inet_recv|02|08P01|no data left in message
            inet_recv||08P01|no data left in message
            cidr_recv|021801040a000001|22P03|invalid external \"cidr\" value
            cidr_recv|0320011020010db8000000000000000000000001|22P03|invalid external \"cidr\" value
            cidr_recv|072001040a000001|22P03|invalid address family in external \"cidr\" value
            cidr_recv|02ff01040a000001|22P03|invalid bits in external \"cidr\" value
            cidr_recv|0220011000000000|22P03|invalid length in external \"cidr\" value
        ";
        for row in rows(errors) {
            assert_eq!(
                error_of(row[0], &[hex(row[1])]),
                (row[2], row[3].to_string()),
                "{row:?}"
            );
        }
        assert_eq!(
            detail_of("cidr_recv", &[hex("021801040a000001")]).as_deref(),
            Some("Value has bits set to right of mask.")
        );
    }
}
