//! PostgreSQL's inet and cidr types. The functions are translations of the C
//! functions of the same name in PostgreSQL 18: `network_in`, `network_out`,
//! `network_cmp_internal`, `bitncmp` and `addressOK` of
//! src/backend/utils/adt/network.c, `pg_inet_net_pton` of
//! src/backend/utils/adt/inet_net_pton.c and `pg_inet_net_ntop` of
//! src/port/inet_net_ntop.c.

use super::{FormatName, RegisteredType};
use crate::error::sqlstate_error;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use turso_core::ast;
use turso_core::type_ordering::{OrderingDef, TypeOrdering};
use turso_core::types::{Conversion, Order, StrictType, TextInput, TextOutput, TextOutputFn, Type};
use turso_core::{Result, Value, ValueRef};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_BINARY_REPRESENTATION,
    SQLSTATE_INVALID_TEXT_REPRESENTATION,
};

pub(super) const PGSQL_AF_INET: u8 = 2;
pub(super) const PGSQL_AF_INET6: u8 = 3;

/// An inet or a cidr value. A value is stored as the bytes of `inet_struct`
/// that PostgreSQL stores: the family, the number of bits of the netmask and
/// the address, which has 4 bytes for IPv4 and 16 for IPv6.
#[derive(Debug, Clone, Copy)]
pub(super) enum Network {
    Inet,
    Cidr,
}

impl Network {
    fn type_name(self) -> &'static str {
        match self {
            Network::Inet => "inet",
            Network::Cidr => "cidr",
        }
    }

    fn is_cidr(self) -> bool {
        matches!(self, Network::Cidr)
    }
}

impl Type for Network {
    fn name(&self) -> &str {
        self.type_name()
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn stored_as(&self) -> StrictType {
        StrictType::BLOB
    }

    fn input(&self) -> Option<TextInput> {
        let input: TextInput = match self {
            Network::Inet => |_, text| network_in(text, false),
            Network::Cidr => |_, text| network_in(text, true),
        };
        Some(input)
    }

    fn output(&self) -> Option<TextOutput> {
        let output: TextOutputFn = match self {
            Network::Inet => |value| network_output(value, false),
            Network::Cidr => |value| network_output(value, true),
        };
        Some(TextOutput::from_fn(output))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(match self {
            Network::Inet => |value, _| encode_network(Network::Inet, value),
            Network::Cidr => |value, _| encode_network(Network::Cidr, value),
        }))
    }

    fn order(&self) -> Order {
        Order::Own(TypeOrdering::new(&NETWORK_ORDERING))
    }
}

impl RegisteredType for Network {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(self.type_name())
    }
}

/// The `inet_struct` of PostgreSQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InetStruct {
    pub(crate) family: u8,
    pub(crate) bits: u8,
    pub(crate) ipaddr: [u8; 16],
}

impl InetStruct {
    pub(super) fn new(family: u8) -> Self {
        Self {
            family,
            bits: 0,
            ipaddr: [0; 16],
        }
    }

    /// `ip_addrsize`.
    pub(super) fn ip_addrsize(&self) -> usize {
        if self.family == PGSQL_AF_INET {
            4
        } else {
            16
        }
    }

    /// `ip_maxbits`.
    pub(super) fn ip_maxbits(&self) -> i32 {
        if self.family == PGSQL_AF_INET {
            32
        } else {
            128
        }
    }

    pub(super) fn to_stored(self) -> Vec<u8> {
        let mut stored = vec![self.family, self.bits];
        stored.extend_from_slice(&self.ipaddr[..self.ip_addrsize()]);
        stored
    }

    /// The value that the stored bytes hold, or None for bytes that are not
    /// an address.
    pub(crate) fn from_stored(stored: &[u8]) -> Option<Self> {
        let [family, bits, address @ ..] = stored else {
            return None;
        };
        let mut value = Self::new(*family);
        if !matches!(*family, PGSQL_AF_INET | PGSQL_AF_INET6)
            || address.len() != value.ip_addrsize()
            || i32::from(*bits) > value.ip_maxbits()
        {
            return None;
        }
        value.bits = *bits;
        value.ipaddr[..address.len()].copy_from_slice(address);
        Some(value)
    }
}

fn invalid_syntax(type_name: &str, text: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
        None,
    )
}

/// `network_in`: the common input of inet and cidr.
pub(super) fn network_in(src: &str, is_cidr: bool) -> Result<Value> {
    let type_name = if is_cidr { "cidr" } else { "inet" };
    if src.contains('\0') {
        return Err(invalid_syntax(type_name, src));
    }
    let mut dst = InetStruct::new(if src.contains(':') {
        PGSQL_AF_INET6
    } else {
        PGSQL_AF_INET
    });
    let size = is_cidr.then(|| dst.ip_addrsize());
    let bits = pg_inet_net_pton(dst.family, src.as_bytes(), &mut dst.ipaddr, size);
    let Some(bits) = bits.filter(|bits| (0..=dst.ip_maxbits()).contains(bits)) else {
        return Err(invalid_syntax(type_name, src));
    };

    if is_cidr && !address_ok(&dst.ipaddr, bits, dst.family) {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_TEXT_REPRESENTATION,
            format!("invalid cidr value: \"{src}\""),
            Some("Value has bits set to right of mask.".to_string()),
        ));
    }

    dst.bits = bits as u8;
    Ok(Value::from_slice(&dst.to_stored())?)
}

/// `network_out`: the common output of inet and cidr.
pub(super) fn network_out(src: &InetStruct, is_cidr: bool) -> Result<String> {
    let Some(mut tmp) = pg_inet_net_ntop(src.family, &src.ipaddr, i32::from(src.bits)) else {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_BINARY_REPRESENTATION,
            "could not format inet value",
            None,
        ));
    };

    if is_cidr && !tmp.contains('/') {
        tmp.push_str(&format!("/{}", src.bits));
    }

    Ok(tmp)
}

/// The text of the stored address `value` that the cast of an inet or a cidr
/// to text gives: `network_show`, which writes the netmask also when it is
/// the whole address. Fails for a value that is not an address.
pub(crate) fn network_text(value: &Value) -> Result<String> {
    match value {
        Value::Blob(stored) => match InetStruct::from_stored(stored) {
            Some(src) => network_out(&src, true),
            None => Err(not_a_network(value)),
        },
        other => Err(not_a_network(other)),
    }
}

/// `inet_to_cidr`: the cast of an inet to a cidr, which clears the bits to
/// the right of the mask.
pub(crate) fn inet_to_cidr(value: &Value) -> Result<Value> {
    let src = match value {
        Value::Null => return Ok(Value::Null),
        Value::Blob(stored) => InetStruct::from_stored(stored),
        _ => None,
    }
    .ok_or_else(|| not_a_network(value))?;
    Ok(Value::from_slice(
        &cidr_set_masklen_internal(&src, i32::from(src.bits)).to_stored(),
    )?)
}

/// `cidr_set_masklen_internal`: copies `src` and sets the mask length to
/// `bits`, which is valid for the family.
pub(super) fn cidr_set_masklen_internal(src: &InetStruct, bits: i32) -> InetStruct {
    let mut dst = InetStruct::new(src.family);
    dst.bits = bits as u8;

    if bits > 0 {
        assert!(bits <= dst.ip_maxbits());

        /* Clone appropriate bytes of the address, leaving the rest 0 */
        let bytes = ((bits + 7) / 8) as usize;
        dst.ipaddr[..bytes].copy_from_slice(&src.ipaddr[..bytes]);

        /* Clear any unwanted bits in the last partial byte */
        if bits % 8 != 0 {
            dst.ipaddr[(bits / 8) as usize] &= !(0xFFu8 >> (bits % 8));
        }
    }

    dst
}

fn network_output(value: &Value, is_cidr: bool) -> Result<String> {
    match value {
        Value::Blob(stored) => match InetStruct::from_stored(stored) {
            Some(src) => network_out(&src, is_cidr),
            None => Err(not_a_network(value)),
        },
        other => Err(not_a_network(other)),
    }
}

fn not_a_network(value: &Value) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("the value {value} is not an inet or a cidr"),
        None,
    )
}

/// Text is read with the INPUT, and the bytes of an address are stored as
/// they are.
fn encode_network(kind: Network, value: &Value) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => network_in(text.as_str(), kind.is_cidr()),
        Value::Blob(stored) if InetStruct::from_stored(stored).is_some() => Ok(value.clone()),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type {}", kind.type_name()),
            None,
        )),
    }
}

static NETWORK_ORDERING: OrderingDef = OrderingDef {
    name: "network",
    compare: network_compare,
    compare_operands: None,
    reads_text_operands: false,
    hash: network_hash,
};

/// The order of the addresses, and for a value that is not an address, which
/// sorts before every address, the order of SQLite.
fn network_compare(left: ValueRef, right: ValueRef) -> Ordering {
    match (address_of(left), address_of(right)) {
        (Some(a1), Some(a2)) => network_cmp_internal(&a1, &a2).cmp(&0),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => left.cmp(&right),
    }
}

fn network_hash(value: ValueRef, mut state: &mut dyn Hasher) {
    match address_of(value) {
        Some(address) => {
            1u8.hash(&mut state);
            address.to_stored().hash(&mut state);
        }
        None => 0u8.hash(&mut state),
    }
}

fn address_of(value: ValueRef) -> Option<InetStruct> {
    match value {
        ValueRef::Blob(stored) => InetStruct::from_stored(stored),
        _ => None,
    }
}

/// `network_cmp_internal`: the basic comparison for sorting and for the
/// comparison operators of inet and cidr.
///
/// Comparison is first on the common bits of the network part, then on the
/// length of the network part, and then on the whole unmasked address.
pub(crate) fn network_cmp_internal(a1: &InetStruct, a2: &InetStruct) -> i32 {
    if a1.family == a2.family {
        let order = bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a1.bits.min(a2.bits)));
        if order != 0 {
            return order;
        }
        let order = i32::from(a1.bits) - i32::from(a2.bits);
        if order != 0 {
            return order;
        }
        return bitncmp(&a1.ipaddr, &a2.ipaddr, a1.ip_maxbits());
    }

    i32::from(a1.family) - i32::from(a2.family)
}

/// `bitncmp`: compares the first `n` bits of `l` and `r`.
pub(super) fn bitncmp(l: &[u8], r: &[u8], n: i32) -> i32 {
    let b = (n / 8) as usize;
    let x = match l[..b].cmp(&r[..b]) {
        Ordering::Less => -1,
        Ordering::Equal => 0,
        Ordering::Greater => 1,
    };
    if x != 0 || n % 8 == 0 {
        return x;
    }

    let mut lb = u32::from(l[b]);
    let mut rb = u32::from(r[b]);
    for _ in 0..(n % 8) {
        if is_highbit_set(lb) != is_highbit_set(rb) {
            if is_highbit_set(lb) {
                return 1;
            }
            return -1;
        }
        lb <<= 1;
        rb <<= 1;
    }
    0
}

fn is_highbit_set(value: u32) -> bool {
    (value as u8) & 0x80 != 0
}

/// `addressOK`: verifies that a CIDR address does not have bits set past the
/// masklen.
fn address_ok(a: &[u8], bits: i32, family: u8) -> bool {
    let (maxbits, maxbytes) = if family == PGSQL_AF_INET {
        (32, 4)
    } else {
        (128, 16)
    };
    assert!(bits <= maxbits);

    if bits == maxbits {
        return true;
    }

    let mut byte = (bits / 8) as usize;

    let nbits = bits % 8;
    let mut mask = 0xffu8;
    if bits != 0 {
        mask >>= nbits;
    }

    while byte < maxbytes {
        if (a[byte] & mask) != 0 {
            return false;
        }
        mask = 0xff;
        byte += 1;
    }

    true
}

/// The byte of the C string `src` at `index`: 0 at its end.
fn at(src: &[u8], index: usize) -> u8 {
    src.get(index).copied().unwrap_or(0)
}

/// `pg_inet_net_pton`: converts a network number from presentation to network
/// format. `size` is the size of the address for cidr and None for inet.
/// Returns the number of bits, or None for text that is not an address.
fn pg_inet_net_pton(af: u8, src: &[u8], dst: &mut [u8; 16], size: Option<usize>) -> Option<i32> {
    match af {
        PGSQL_AF_INET => match size {
            None => inet_net_pton_ipv4(src, dst),
            Some(size) => inet_cidr_pton_ipv4(src, dst, size),
        },
        PGSQL_AF_INET6 => match size {
            None => inet_net_pton_ipv6(src, dst),
            Some(size) => inet_cidr_pton_ipv6(src, dst, size),
        },
        _ => None,
    }
}

/// `inet_cidr_pton_ipv4`: accepts hex octets, hex strings, decimal octets
/// and /CIDR, and gives the number of bits, either imputed classfully or
/// specified with /CIDR.
fn inet_cidr_pton_ipv4(src: &[u8], dst: &mut [u8; 16], mut size: usize) -> Option<i32> {
    let mut s = 0;
    let mut written = 0;
    let mut tmp: i32 = 0;

    let mut ch = at(src, s);
    s += 1;
    if ch == b'0'
        && (at(src, s) == b'x' || at(src, s) == b'X')
        && at(src, s + 1).is_ascii_hexdigit()
    {
        /* Hexadecimal: Eat nybble string. */
        if size == 0 {
            return None;
        }
        let mut dirty = 0;
        s += 1; /* skip x or X. */
        loop {
            ch = at(src, s);
            s += 1;
            if ch == 0 || !ch.is_ascii_hexdigit() {
                break;
            }
            let n = (ch as char).to_digit(16).unwrap() as i32;
            if dirty == 0 {
                tmp = n;
            } else {
                tmp = (tmp << 4) | n;
            }
            dirty += 1;
            if dirty == 2 {
                if size == 0 {
                    return None;
                }
                size -= 1;
                dst[written] = tmp as u8;
                written += 1;
                dirty = 0;
            }
        }
        if dirty != 0 {
            /* Odd trailing nybble? */
            if size == 0 {
                return None;
            }
            size -= 1;
            dst[written] = (tmp << 4) as u8;
            written += 1;
        }
    } else if ch.is_ascii_digit() {
        /* Decimal: eat dotted digit string. */
        loop {
            tmp = 0;
            loop {
                let n = i32::from(ch - b'0');
                tmp *= 10;
                tmp += n;
                if tmp > 255 {
                    return None;
                }
                ch = at(src, s);
                s += 1;
                if ch == 0 || !ch.is_ascii_digit() {
                    break;
                }
            }
            if size == 0 {
                return None;
            }
            size -= 1;
            dst[written] = tmp as u8;
            written += 1;
            if ch == 0 || ch == b'/' {
                break;
            }
            if ch != b'.' {
                return None;
            }
            ch = at(src, s);
            s += 1;
            if !ch.is_ascii_digit() {
                return None;
            }
        }
    } else {
        return None;
    }

    let mut bits: i32 = -1;
    if ch == b'/' && at(src, s).is_ascii_digit() && written > 0 {
        /* CIDR width specifier.  Nothing can follow it. */
        ch = at(src, s); /* Skip over the /. */
        s += 1;
        bits = 0;
        loop {
            let n = i32::from(ch - b'0');
            bits = bits.wrapping_mul(10);
            bits = bits.wrapping_add(n);
            ch = at(src, s);
            s += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if ch != 0 {
            return None;
        }
        if bits > 32 {
            return None;
        }
    }

    /* Fiery death and destruction unless we prefetched EOS. */
    if ch != 0 {
        return None;
    }

    /* If nothing was written to the destination, we found no address. */
    if written == 0 {
        return None;
    }
    /* If no CIDR spec was given, infer width from net class. */
    if bits == -1 {
        if dst[0] >= 240 {
            /* Class E */
            bits = 32;
        } else if dst[0] >= 224 {
            /* Class D */
            bits = 8;
        } else if dst[0] >= 192 {
            /* Class C */
            bits = 24;
        } else if dst[0] >= 128 {
            /* Class B */
            bits = 16;
        } else {
            /* Class A */
            bits = 8;
        }
        /* If imputed mask is narrower than specified octets, widen. */
        if bits < (written as i32 * 8) {
            bits = written as i32 * 8;
        }

        /*
         * If there are no additional bits specified for a class D address
         * adjust bits to 4.
         */
        if bits == 8 && dst[0] == 224 {
            bits = 4;
        }
    }
    /* Extend network to cover the actual mask. */
    while bits > (written as i32 * 8) {
        if size == 0 {
            return None;
        }
        size -= 1;
        dst[written] = 0;
        written += 1;
    }
    Some(bits)
}

/// `inet_net_pton_ipv4`: accepts the input of `inet_pton` plus a trailing
/// /CIDR, and gives the prefix length, which is /32 when the four octets are
/// written.
fn inet_net_pton_ipv4(src: &[u8], dst: &mut [u8; 16]) -> Option<i32> {
    let mut s = 0;
    let mut written = 0;
    let mut size: usize = 4;

    /* Get the mantissa. */
    let mut ch;
    loop {
        ch = at(src, s);
        s += 1;
        if !ch.is_ascii_digit() {
            break;
        }
        let mut tmp: i32 = 0;
        loop {
            let n = i32::from(ch - b'0');
            tmp *= 10;
            tmp += n;
            if tmp > 255 {
                return None;
            }
            ch = at(src, s);
            s += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if size == 0 {
            return None;
        }
        size -= 1;
        dst[written] = tmp as u8;
        written += 1;
        if ch == 0 || ch == b'/' {
            break;
        }
        if ch != b'.' {
            return None;
        }
    }

    /* Get the prefix length if any. */
    let mut bits: i32 = -1;
    if ch == b'/' && at(src, s).is_ascii_digit() && written > 0 {
        /* CIDR width specifier.  Nothing can follow it. */
        ch = at(src, s); /* Skip over the /. */
        s += 1;
        bits = 0;
        loop {
            let n = i32::from(ch - b'0');
            bits = bits.wrapping_mul(10);
            bits = bits.wrapping_add(n);
            ch = at(src, s);
            s += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if ch != 0 {
            return None;
        }
        if bits > 32 {
            return None;
        }
    }

    /* Fiery death and destruction unless we prefetched EOS. */
    if ch != 0 {
        return None;
    }

    /* Prefix length can default to /32 only if all four octets spec'd. */
    if bits == -1 {
        if written == 4 {
            bits = 32;
        } else {
            return None;
        }
    }

    /* If nothing was written to the destination, we found no address. */
    if written == 0 {
        return None;
    }

    /* If prefix length overspecifies mantissa, life is bad. */
    if (bits / 8) > written as i32 {
        return None;
    }

    /* Extend address to four octets. */
    while size > 0 {
        size -= 1;
        dst[written] = 0;
        written += 1;
    }

    Some(bits)
}

/// `getbits`: reads the decimal number of bits that follows a /, from
/// `src[start..]`, up to 128 and without leading zeros.
fn getbits(src: &[u8], start: usize, bitsp: &mut i32) -> bool {
    let mut s = start;
    let mut n = 0;
    let mut val: i32 = 0;

    loop {
        let ch = at(src, s);
        s += 1;
        if ch == 0 {
            break;
        }
        if ch.is_ascii_digit() {
            let first = n == 0;
            n += 1;
            if !first && val == 0 {
                /* no leading zeros */
                return false;
            }
            val *= 10;
            val += i32::from(ch - b'0');
            if val > 128 {
                /* range */
                return false;
            }
            continue;
        }
        return false;
    }
    if n == 0 {
        return false;
    }
    *bitsp = val;
    true
}

/// `getv4`: reads the dotted decimal octets of an IPv4 address that ends an
/// IPv6 address, from `src[start..]`, and an optional /bits.
fn getv4(src: &[u8], start: usize, dst: &mut [u8], bitsp: &mut i32) -> bool {
    let mut s = start;
    let mut written = 0;
    let mut n = 0;
    let mut val: u32 = 0;

    loop {
        let ch = at(src, s);
        s += 1;
        if ch == 0 {
            break;
        }
        if ch.is_ascii_digit() {
            let first = n == 0;
            n += 1;
            if !first && val == 0 {
                /* no leading zeros */
                return false;
            }
            val *= 10;
            val += u32::from(ch - b'0');
            if val > 255 {
                /* range */
                return false;
            }
            continue;
        }
        if ch == b'.' || ch == b'/' {
            if written > 3 {
                /* too many octets? */
                return false;
            }
            dst[written] = val as u8;
            written += 1;
            if ch == b'/' {
                return getbits(src, s, bitsp);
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
    if written > 3 {
        /* too many octets? */
        return false;
    }
    dst[written] = val as u8;
    true
}

/// `inet_net_pton_ipv6`.
fn inet_net_pton_ipv6(src: &[u8], dst: &mut [u8; 16]) -> Option<i32> {
    inet_cidr_pton_ipv6(src, dst, 16)
}

const NS_IN6ADDRSZ: usize = 16;
const NS_INT16SZ: usize = 2;
const NS_INADDRSZ: usize = 4;

/// `inet_cidr_pton_ipv6`.
fn inet_cidr_pton_ipv6(src: &[u8], dst: &mut [u8; 16], size: usize) -> Option<i32> {
    if size < NS_IN6ADDRSZ {
        return None;
    }

    let mut tmp = [0u8; NS_IN6ADDRSZ];
    let mut tp = 0;
    let mut endp = NS_IN6ADDRSZ;
    let mut colonp: Option<usize> = None;
    let mut s = 0;
    /* Leading :: requires some special handling. */
    if at(src, s) == b':' {
        s += 1;
        if at(src, s) != b':' {
            return None;
        }
    }
    let mut curtok = s;
    let mut saw_xdigit = false;
    let mut val: u32 = 0;
    let mut digits = 0;
    let mut bits: i32 = -1;
    loop {
        let ch = at(src, s);
        s += 1;
        if ch == 0 {
            break;
        }

        if let Some(digit) = (ch as char).to_digit(16) {
            val <<= 4;
            val |= digit;
            digits += 1;
            if digits > 4 {
                return None;
            }
            saw_xdigit = true;
            continue;
        }
        if ch == b':' {
            curtok = s;
            if !saw_xdigit {
                if colonp.is_some() {
                    return None;
                }
                colonp = Some(tp);
                continue;
            } else if at(src, s) == 0 {
                return None;
            }
            if tp + NS_INT16SZ > endp {
                return None;
            }
            tmp[tp] = (val >> 8) as u8;
            tp += 1;
            tmp[tp] = val as u8;
            tp += 1;
            saw_xdigit = false;
            digits = 0;
            val = 0;
            continue;
        }
        if ch == b'.' && (tp + NS_INADDRSZ) <= endp && getv4(src, curtok, &mut tmp[tp..], &mut bits)
        {
            tp += NS_INADDRSZ;
            saw_xdigit = false;
            break; /* '\0' was seen by inet_pton4(). */
        }
        if ch == b'/' && getbits(src, s, &mut bits) {
            break;
        }
        return None;
    }
    if saw_xdigit {
        if tp + NS_INT16SZ > endp {
            return None;
        }
        tmp[tp] = (val >> 8) as u8;
        tp += 1;
        tmp[tp] = val as u8;
        tp += 1;
    }
    if bits == -1 {
        bits = 128;
    }

    endp = NS_IN6ADDRSZ;

    if let Some(colonp) = colonp {
        /* Shift the part after the :: to the end of the address. */
        let n = tp - colonp;

        if tp == endp {
            return None;
        }
        for i in 1..=n {
            tmp[endp - i] = tmp[colonp + n - i];
            tmp[colonp + n - i] = 0;
        }
        tp = endp;
    }
    if tp != endp {
        return None;
    }

    /*
     * Copy out the result.
     */
    dst.copy_from_slice(&tmp);

    Some(bits)
}

/// `pg_inet_net_ntop`: converts a host or network address from network to
/// presentation format. Returns None for a number of bits that the family
/// does not have.
pub(super) fn pg_inet_net_ntop(af: u8, src: &[u8; 16], bits: i32) -> Option<String> {
    match af {
        PGSQL_AF_INET => inet_net_ntop_ipv4(src, bits),
        PGSQL_AF_INET6 => inet_net_ntop_ipv6(src, bits),
        _ => None,
    }
}

/// `inet_net_ntop_ipv4`.
fn inet_net_ntop_ipv4(src: &[u8], bits: i32) -> Option<String> {
    if !(0..=32).contains(&bits) {
        return None;
    }

    /* Always format all four octets, regardless of mask length. */
    let mut dst = String::new();
    for (index, octet) in src[..4].iter().enumerate() {
        if index != 0 {
            dst.push('.');
        }
        dst.push_str(&octet.to_string());
    }

    /* don't print masklen if 32 bits */
    if bits != 32 {
        dst.push_str(&format!("/{bits}"));
    }

    Some(dst)
}

/// `pg_inet_cidr_ntop`: converts a network number from network to
/// presentation format, always in the style of a CIDR. Returns None for a
/// number of bits that the family does not have.
pub(super) fn pg_inet_cidr_ntop(af: u8, src: &[u8; 16], bits: i32) -> Option<String> {
    match af {
        PGSQL_AF_INET => inet_cidr_ntop_ipv4(src, bits),
        PGSQL_AF_INET6 => inet_cidr_ntop_ipv6(src, bits),
        _ => None,
    }
}

/// `inet_cidr_ntop_ipv4`: whole octets, then a partial octet, then the width.
fn inet_cidr_ntop_ipv4(src: &[u8], bits: i32) -> Option<String> {
    if !(0..=32).contains(&bits) {
        return None;
    }

    let mut dst = String::new();
    if bits == 0 {
        dst.push('0');
    }

    /* Format whole octets. */
    let mut index = 0;
    let mut b = bits / 8;
    while b > 0 {
        dst.push_str(&src[index].to_string());
        index += 1;
        if b > 1 {
            dst.push('.');
        }
        b -= 1;
    }

    /* Format partial octet. */
    let b = bits % 8;
    if b > 0 {
        if !dst.is_empty() {
            dst.push('.');
        }
        let m = ((1u32 << b) - 1) << (8 - b);
        dst.push_str(&(u32::from(src[index]) & m).to_string());
    }

    /* Format CIDR /width. */
    dst.push_str(&format!("/{bits}"));
    Some(dst)
}

/// `inet_cidr_ntop_ipv6`: the shortest form, which is an IPv4 address when
/// the address is one.
fn inet_cidr_ntop_ipv6(src: &[u8], bits: i32) -> Option<String> {
    if !(0..=128).contains(&bits) {
        return None;
    }

    let mut outbuf = String::new();

    if bits == 0 {
        outbuf.push_str("::");
    } else {
        /* Copy src to private buffer.  Zero host part. */
        let mut inbuf = [0u8; 16];
        let p = ((bits + 7) / 8) as usize;
        inbuf[..p].copy_from_slice(&src[..p]);
        let b = bits % 8;
        if b != 0 {
            let m = (!0u32) << (8 - b);
            inbuf[p - 1] &= m as u8;
        }

        let s = &inbuf;

        /* how many words need to be displayed in output */
        let mut words = (bits + 15) / 16;
        if words == 1 {
            words = 2;
        }

        /* Find the longest substring of zero's */
        let (mut zero_s, mut zero_l, mut tmp_zero_s, mut tmp_zero_l) = (0, 0, 0, 0);
        let mut i = 0;
        while i < words * 2 {
            let at = i as usize;
            if (s[at] | s[at + 1]) == 0 {
                if tmp_zero_l == 0 {
                    tmp_zero_s = i / 2;
                }
                tmp_zero_l += 1;
            } else if tmp_zero_l != 0 && zero_l < tmp_zero_l {
                zero_s = tmp_zero_s;
                zero_l = tmp_zero_l;
                tmp_zero_l = 0;
            }
            i += 2;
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

        /* Format whole words. */
        let mut at = 0usize;
        let mut p = 0;
        while p < words {
            if zero_l != 0 && p >= zero_s && p < zero_s + zero_l {
                /* Time to skip some zeros */
                if p == zero_s {
                    outbuf.push(':');
                }
                if p == words - 1 {
                    outbuf.push(':');
                }
                at += 2;
                p += 1;
                continue;
            }

            if is_ipv4 && p > 5 {
                outbuf.push(if p == 6 { ':' } else { '.' });
                outbuf.push_str(&s[at].to_string());
                at += 1;
                /* we can potentially drop the last octet */
                if p != 7 || bits > 120 {
                    outbuf.push('.');
                    outbuf.push_str(&s[at].to_string());
                    at += 1;
                }
            } else {
                if !outbuf.is_empty() {
                    outbuf.push(':');
                }
                outbuf.push_str(&format!(
                    "{:x}",
                    u32::from(s[at]) * 256 + u32::from(s[at + 1])
                ));
                at += 2;
            }
            p += 1;
        }
    }
    /* Format CIDR /width. */
    outbuf.push_str(&format!("/{bits}"));
    Some(outbuf)
}

/// `decoct`: the decimal octets of `src[..bytes]`, separated by dots.
fn decoct(src: &[u8], bytes: usize) -> String {
    let octets: Vec<String> = src[..bytes].iter().map(u8::to_string).collect();
    octets.join(".")
}

/// `inet_net_ntop_ipv6`.
fn inet_net_ntop_ipv6(src: &[u8], bits: i32) -> Option<String> {
    if !(-1..=128).contains(&bits) {
        return None;
    }

    /*
     * Preprocess: Copy the input (bytewise) array into a wordwise array. Find
     * the longest run of 0x00's in src[] for :: shorthanding.
     */
    let mut words = [0u32; NS_IN6ADDRSZ / NS_INT16SZ];
    for (i, byte) in src[..NS_IN6ADDRSZ].iter().enumerate() {
        words[i / 2] |= u32::from(*byte) << ((1 - (i % 2)) << 3);
    }
    let mut best_base: i32 = -1;
    let mut best_len = 0;
    let mut cur_base: i32 = -1;
    let mut cur_len = 0;
    for (i, word) in words.iter().enumerate() {
        if *word == 0 {
            if cur_base == -1 {
                cur_base = i as i32;
                cur_len = 1;
            } else {
                cur_len += 1;
            }
        } else if cur_base != -1 {
            if best_base == -1 || cur_len > best_len {
                best_base = cur_base;
                best_len = cur_len;
            }
            cur_base = -1;
        }
    }
    if cur_base != -1 && (best_base == -1 || cur_len > best_len) {
        best_base = cur_base;
        best_len = cur_len;
    }
    if best_base != -1 && best_len < 2 {
        best_base = -1;
    }

    /*
     * Format the result.
     */
    let mut tmp = String::new();
    for (i, word) in words.iter().enumerate() {
        let i = i as i32;
        /* Are we inside the best run of 0x00's? */
        if best_base != -1 && i >= best_base && i < (best_base + best_len) {
            if i == best_base {
                tmp.push(':');
            }
            continue;
        }
        /* Are we following an initial run of 0x00s or any real hex? */
        if i != 0 {
            tmp.push(':');
        }
        /* Is this address an encapsulated IPv4? */
        if i == 6
            && best_base == 0
            && (best_len == 6
                || (best_len == 7 && words[7] != 0x0001)
                || (best_len == 5 && words[5] == 0xffff))
        {
            tmp.push_str(&decoct(&src[12..], 4));
            break;
        }
        tmp.push_str(&format!("{word:x}"));
    }

    /* Was it a trailing run of 0x00's? */
    if best_base != -1 && (best_base + best_len) == (NS_IN6ADDRSZ / NS_INT16SZ) as i32 {
        tmp.push(':');
    }

    if bits != -1 && bits != 128 {
        tmp.push_str(&format!("/{bits}"));
    }

    Some(tmp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(kind: Network, text: &str) -> Vec<u8> {
        match network_in(text, kind.is_cidr()).unwrap() {
            Value::Blob(stored) => stored.to_vec(),
            other => panic!("expected a blob, got {other:?}"),
        }
    }

    fn output(kind: Network, text: &str) -> String {
        network_output(
            &Value::from_slice(&stored(kind, text)).unwrap(),
            kind.is_cidr(),
        )
        .unwrap()
    }

    #[test]
    fn an_address_is_stored_as_the_inet_struct_of_postgresql() {
        assert_eq!(
            stored(Network::Inet, "192.168.1.5"),
            [2, 32, 192, 168, 1, 5]
        );
        assert_eq!(stored(Network::Inet, "10.0.0.1/8"), [2, 8, 10, 0, 0, 1]);
        let mut loopback = vec![3, 128];
        loopback.extend([0; 15]);
        loopback.push(1);
        assert_eq!(stored(Network::Inet, "::1"), loopback);
    }

    #[test]
    fn inet_prints_the_netmask_unless_it_is_the_whole_address() {
        assert_eq!(output(Network::Inet, "192.168.1.5"), "192.168.1.5");
        assert_eq!(output(Network::Inet, "192.168.1.5/24"), "192.168.1.5/24");
        assert_eq!(output(Network::Inet, "::1"), "::1");
        assert_eq!(output(Network::Inet, "2001:db8::1/64"), "2001:db8::1/64");
        assert_eq!(output(Network::Inet, "::ffff:1.2.3.4"), "::ffff:1.2.3.4");
    }

    #[test]
    fn cidr_always_prints_the_netmask() {
        assert_eq!(output(Network::Cidr, "192.168.1.5/32"), "192.168.1.5/32");
        assert_eq!(output(Network::Cidr, "10"), "10.0.0.0/8");
        assert_eq!(output(Network::Cidr, "192.168"), "192.168.0.0/24");
        assert_eq!(output(Network::Cidr, "10.1.2.0/24"), "10.1.2.0/24");
    }

    #[test]
    fn cidr_refuses_bits_to_the_right_of_the_mask() {
        assert!(network_in("10.1.2.3/24", true).is_err());
        assert!(network_in("10.1.2.3/24", false).is_ok());
    }

    #[test]
    fn text_that_is_not_an_address_is_refused() {
        for text in [
            "",
            "1.2.3",
            "1.2.3.4.5",
            "256.1.1.1",
            "1.2.3.4/33",
            ":",
            ":1",
            "1::2::3",
        ] {
            assert!(network_in(text, false).is_err(), "{text}");
        }
    }

    #[test]
    fn addresses_order_by_family_then_network_then_mask_then_address() {
        let address = |text: &str| InetStruct::from_stored(&stored(Network::Inet, text)).unwrap();
        let in_order = [
            "10.0.0.0/8",
            "10.0.0.1/8",
            "10.0.0.0/16",
            "10.0.0.0/32",
            "192.168.0.0/16",
            "::1",
        ];
        for pair in in_order.windows(2) {
            assert!(
                network_cmp_internal(&address(pair[0]), &address(pair[1])) < 0,
                "{} < {}",
                pair[0],
                pair[1]
            );
        }
    }
}
