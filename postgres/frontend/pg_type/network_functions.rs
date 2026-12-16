//! The functions of PostgreSQL's `pg_proc` that run on inet and cidr, and the
//! functions of its operators. They are translations of the C functions of
//! the same name in src/backend/utils/adt/network.c of PostgreSQL 18.

use super::network::{
    bitncmp, cidr_set_masklen_internal, network_out, pg_inet_cidr_ntop, pg_inet_net_ntop,
    InetStruct, PGSQL_AF_INET, PGSQL_AF_INET6,
};
use crate::error::sqlstate_error;
use crate::functions::{pg_stored_value_function, Boolean};
use std::cmp::Ordering;
use turso_core::alloc::TursoTryWithCapacityExt;
use turso_core::native_ext::{FunctionArity, ReturnType, ScalarReturn};
use turso_core::{LimboError, Numeric, OpenOptions, Register, Result, Value, ValueBlob};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_BINARY_REPRESENTATION,
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

/// An inet value. Returning one gives the function the type `inet`.
struct Inet(ValueBlob);

impl ScalarReturn for Inet {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("inet"));

    fn into_value(self) -> Value {
        Value::from_blob(self.0)
    }
}

/// A cidr value. Returning one gives the function the type `cidr`.
struct Cidr(ValueBlob);

impl ScalarReturn for Cidr {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("cidr"));

    fn into_value(self) -> Value {
        Value::from_blob(self.0)
    }
}

fn boolean(value: bool) -> Result<Boolean> {
    Ok(Boolean(value))
}

fn stored(value: InetStruct) -> Result<ValueBlob> {
    let bytes = value.to_stored();
    let mut blob = ValueBlob::try_with_capacity_ext(bytes.len())?;
    blob.extend_from_slice(&bytes);
    Ok(blob)
}

fn inet(value: InetStruct) -> Result<Inet> {
    Ok(Inet(stored(value)?))
}

fn cidr(value: InetStruct) -> Result<Cidr> {
    Ok(Cidr(stored(value)?))
}

pub(crate) fn register_network_functions(mut options: OpenOptions) -> OpenOptions {
    macro_rules! register {
        ($name:literal, $arity:literal, |$arguments:pat_param| $body:expr) => {
            options = options.extension_function(pg_stored_value_function(
                $name,
                FunctionArity::Exact($arity),
                true,
                |_, args| {
                    inets::<$arity>($name, args)?
                        .map(|$arguments| $body)
                        .transpose()
                },
            ));
        };
    }

    register!("network_sub", 2, |[a1, a2]| boolean(network_sub(&a1, &a2)));
    register!("network_subeq", 2, |[a1, a2]| boolean(network_subeq(
        &a1, &a2
    )));
    register!("network_sup", 2, |[a1, a2]| boolean(network_sup(&a1, &a2)));
    register!("network_supeq", 2, |[a1, a2]| boolean(network_supeq(
        &a1, &a2
    )));
    register!("network_overlap", 2, |[a1, a2]| boolean(network_overlap(
        &a1, &a2
    )));
    register!("inet_same_family", 2, |[a1, a2]| boolean(inet_same_family(
        &a1, &a2
    )));
    register!("inetnot", 1, |[ip]| inet(inetnot(&ip)));
    register!("inetand", 2, |[ip, ip2]| inetand(&ip, &ip2).and_then(inet));
    register!("inetor", 2, |[ip, ip2]| inetor(&ip, &ip2).and_then(inet));
    register!("inetmi", 2, |[ip, ip2]| inetmi(&ip, &ip2));
    register!("inet_merge", 2, |[a1, a2]| inet_merge(&a1, &a2)
        .and_then(cidr));
    register!("network_host", 1, |[ip]| network_host(&ip));
    register!("network_show", 1, |[ip]| network_out(&ip, true));
    register!("inet_abbrev", 1, |[ip]| inet_abbrev(&ip));
    register!("cidr_abbrev", 1, |[ip]| cidr_abbrev(&ip));
    register!("network_masklen", 1, |[ip]| Ok(network_masklen(&ip)));
    register!("network_family", 1, |[ip]| Ok(network_family(&ip)));
    register!("network_broadcast", 1, |[ip]| inet(network_broadcast(&ip)));
    register!("network_network", 1, |[ip]| cidr(network_network(&ip)));
    register!("network_netmask", 1, |[ip]| inet(network_netmask(&ip)));
    register!("network_hostmask", 1, |[ip]| inet(network_hostmask(&ip)));
    register!("inet_to_cidr", 1, |[src]| cidr(cidr_set_masklen_internal(
        &src,
        i32::from(src.bits)
    )));

    options
        .extension_function(pg_stored_value_function(
            "inetpl",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                inet_and_integer("inetpl", args)?
                    .map(|(ip, addend)| internal_inetpl(&ip, addend).and_then(inet))
                    .transpose()
            },
        ))
        .extension_function(pg_stored_value_function(
            "int8pl_inet",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                integer_and_inet("int8pl_inet", args)?
                    .map(|(addend, ip)| internal_inetpl(&ip, addend).and_then(inet))
                    .transpose()
            },
        ))
        .extension_function(pg_stored_value_function(
            "inetmi_int8",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                inet_and_integer("inetmi_int8", args)?
                    .map(|(ip, addend)| internal_inetpl(&ip, addend.wrapping_neg()).and_then(inet))
                    .transpose()
            },
        ))
        .extension_function(pg_stored_value_function(
            "inet_set_masklen",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                inet_and_integer("inet_set_masklen", args)?
                    .map(|(src, bits)| inet_set_masklen(&src, bits).and_then(inet))
                    .transpose()
            },
        ))
        .extension_function(pg_stored_value_function(
            "cidr_set_masklen",
            FunctionArity::Exact(2),
            true,
            |_, args| {
                inet_and_integer("cidr_set_masklen", args)?
                    .map(|(src, bits)| cidr_set_masklen(&src, bits).and_then(cidr))
                    .transpose()
            },
        ))
}

fn not_an_address(function: &str, value: &Value) -> LimboError {
    sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("{function} got {value}, which is not an inet or a cidr"),
        None,
    )
}

fn inet_of(function: &str, value: &Value) -> Result<Option<InetStruct>> {
    match value {
        Value::Null => Ok(None),
        Value::Blob(bytes) => InetStruct::from_stored(bytes)
            .map(Some)
            .ok_or_else(|| not_an_address(function, value)),
        other => Err(not_an_address(function, other)),
    }
}

fn integer_of(function: &str, value: &Value) -> Result<Option<i64>> {
    match value {
        Value::Null => Ok(None),
        Value::Numeric(Numeric::Integer(number)) => Ok(Some(*number)),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("{function} got {other}, which is not an integer"),
            None,
        )),
    }
}

/// The `N` inet arguments of a function, or None when one is NULL.
fn inets<const N: usize>(function: &str, args: &[Register]) -> Result<Option<[InetStruct; N]>> {
    let mut addresses = [InetStruct::new(PGSQL_AF_INET); N];
    for (address, arg) in addresses.iter_mut().zip(args) {
        match inet_of(function, arg.get_value())? {
            Some(value) => *address = value,
            None => return Ok(None),
        }
    }
    Ok(Some(addresses))
}

fn inet_and_integer(function: &str, args: &[Register]) -> Result<Option<(InetStruct, i64)>> {
    let ip = inet_of(function, args[0].get_value())?;
    let number = integer_of(function, args[1].get_value())?;
    Ok(ip.zip(number))
}

fn integer_and_inet(function: &str, args: &[Register]) -> Result<Option<(i64, InetStruct)>> {
    let number = integer_of(function, args[0].get_value())?;
    let ip = inet_of(function, args[1].get_value())?;
    Ok(number.zip(ip))
}

/// `network_sub`: whether `a1` is a subnet of `a2`.
pub(super) fn network_sub(a1: &InetStruct, a2: &InetStruct) -> bool {
    if a1.family == a2.family {
        return a1.bits > a2.bits && bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a2.bits)) == 0;
    }

    false
}

/// `network_subeq`: whether `a1` is a subnet of `a2` or equal to it.
pub(super) fn network_subeq(a1: &InetStruct, a2: &InetStruct) -> bool {
    if a1.family == a2.family {
        return a1.bits >= a2.bits && bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a2.bits)) == 0;
    }

    false
}

/// `network_sup`: whether `a1` is a supernet of `a2`.
pub(super) fn network_sup(a1: &InetStruct, a2: &InetStruct) -> bool {
    if a1.family == a2.family {
        return a1.bits < a2.bits && bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a1.bits)) == 0;
    }

    false
}

/// `network_supeq`: whether `a1` is a supernet of `a2` or equal to it.
pub(super) fn network_supeq(a1: &InetStruct, a2: &InetStruct) -> bool {
    if a1.family == a2.family {
        return a1.bits <= a2.bits && bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a1.bits)) == 0;
    }

    false
}

/// `network_overlap`: whether one of the networks contains the other.
pub(super) fn network_overlap(a1: &InetStruct, a2: &InetStruct) -> bool {
    if a1.family == a2.family {
        return bitncmp(&a1.ipaddr, &a2.ipaddr, i32::from(a1.bits.min(a2.bits))) == 0;
    }

    false
}

fn could_not_format(type_name: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_BINARY_REPRESENTATION,
        format!("could not format {type_name} value"),
        None,
    )
}

/// `network_host`: the address without its mask.
fn network_host(ip: &InetStruct) -> Result<String> {
    /* force display of max bits, regardless of masklen... */
    let Some(mut tmp) = pg_inet_net_ntop(ip.family, &ip.ipaddr, ip.ip_maxbits()) else {
        return Err(could_not_format("inet"));
    };

    /* Suppress /n if present (shouldn't happen now) */
    if let Some(slash) = tmp.find('/') {
        tmp.truncate(slash);
    }

    Ok(tmp)
}

/// `inet_abbrev`.
fn inet_abbrev(ip: &InetStruct) -> Result<String> {
    pg_inet_net_ntop(ip.family, &ip.ipaddr, i32::from(ip.bits))
        .ok_or_else(|| could_not_format("inet"))
}

/// `cidr_abbrev`.
fn cidr_abbrev(ip: &InetStruct) -> Result<String> {
    pg_inet_cidr_ntop(ip.family, &ip.ipaddr, i32::from(ip.bits))
        .ok_or_else(|| could_not_format("cidr"))
}

/// `network_masklen`.
fn network_masklen(ip: &InetStruct) -> i64 {
    i64::from(ip.bits)
}

/// `network_family`.
fn network_family(ip: &InetStruct) -> i64 {
    match ip.family {
        PGSQL_AF_INET => 4,
        PGSQL_AF_INET6 => 6,
        _ => 0,
    }
}

/// `network_broadcast`: the address with every bit to the right of the mask
/// set.
fn network_broadcast(ip: &InetStruct) -> InetStruct {
    /* make sure any unused bits are zeroed */
    let mut dst = InetStruct::new(ip.family);

    let maxbytes = ip.ip_addrsize();
    let mut bits = i32::from(ip.bits);

    for byte in 0..maxbytes {
        let mask;
        if bits >= 8 {
            mask = 0x00;
            bits -= 8;
        } else if bits == 0 {
            mask = 0xff;
        } else {
            mask = 0xffu8 >> bits;
            bits = 0;
        }

        dst.ipaddr[byte] = ip.ipaddr[byte] | mask;
    }

    dst.bits = ip.bits;
    dst
}

/// `network_network`: the address with every bit to the right of the mask
/// cleared.
fn network_network(ip: &InetStruct) -> InetStruct {
    /* make sure any unused bits are zeroed */
    let mut dst = InetStruct::new(ip.family);

    let mut bits = i32::from(ip.bits);
    let mut byte = 0;

    while bits != 0 {
        let mask;
        if bits >= 8 {
            mask = 0xff;
            bits -= 8;
        } else {
            mask = 0xffu8 << (8 - bits);
            bits = 0;
        }

        dst.ipaddr[byte] = ip.ipaddr[byte] & mask;
        byte += 1;
    }

    dst.bits = ip.bits;
    dst
}

/// `network_netmask`: the mask as an address.
fn network_netmask(ip: &InetStruct) -> InetStruct {
    /* make sure any unused bits are zeroed */
    let mut dst = InetStruct::new(ip.family);

    let mut bits = i32::from(ip.bits);
    let mut byte = 0;

    while bits != 0 {
        let mask;
        if bits >= 8 {
            mask = 0xff;
            bits -= 8;
        } else {
            mask = 0xffu8 << (8 - bits);
            bits = 0;
        }

        dst.ipaddr[byte] = mask;
        byte += 1;
    }

    dst.bits = ip.ip_maxbits() as u8;
    dst
}

/// `network_hostmask`: the bits to the right of the mask, as an address.
fn network_hostmask(ip: &InetStruct) -> InetStruct {
    /* make sure any unused bits are zeroed */
    let mut dst = InetStruct::new(ip.family);

    let maxbytes = ip.ip_addrsize();
    let mut bits = ip.ip_maxbits() - i32::from(ip.bits);
    let mut byte = maxbytes as i32 - 1;

    while bits != 0 {
        let mask;
        if bits >= 8 {
            mask = 0xff;
            bits -= 8;
        } else {
            mask = 0xffu8 >> (8 - bits);
            bits = 0;
        }

        dst.ipaddr[byte as usize] = mask;
        byte -= 1;
    }

    dst.bits = ip.ip_maxbits() as u8;
    dst
}

/// `inet_same_family`: whether the addresses are from the same family.
fn inet_same_family(a1: &InetStruct, a2: &InetStruct) -> bool {
    a1.family == a2.family
}

/// `bitncommon`: the number of leading bits, up to `n`, that `l` and `r`
/// have in common.
fn bitncommon(l: &[u8], r: &[u8], n: i32) -> i32 {
    /* number of bits to examine in last byte */
    let mut nbits = n % 8;

    /* check whole bytes */
    let mut byte = 0;
    while byte < n / 8 {
        if l[byte as usize] != r[byte as usize] {
            /* at least one bit in the last byte is not common */
            nbits = 7;
            break;
        }
        byte += 1;
    }

    /* check bits in last partial byte */
    if nbits != 0 {
        /* calculate diff of first non-matching bytes */
        let diff = u32::from(l[byte as usize] ^ r[byte as usize]);

        /* compare the bits from the most to the least */
        while (diff >> (8 - nbits)) != 0 {
            nbits -= 1;
        }
    }

    (8 * byte) + nbits
}

/// `inet_merge`: the smallest network that contains both addresses.
fn inet_merge(a1: &InetStruct, a2: &InetStruct) -> Result<InetStruct> {
    if a1.family != a2.family {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "cannot merge addresses from different families",
            None,
        ));
    }

    let commonbits = bitncommon(&a1.ipaddr, &a2.ipaddr, i32::from(a1.bits.min(a2.bits)));

    Ok(cidr_set_masklen_internal(a1, commonbits))
}

fn invalid_mask_length(bits: i64) -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid mask length: {bits}"),
        None,
    )
}

fn mask_length(src: &InetStruct, bits: i64) -> Result<i32> {
    let bits = i32::try_from(bits).map_err(|_| {
        sqlstate_error(
            SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
            None,
        )
    })?;
    let bits = if bits == -1 { src.ip_maxbits() } else { bits };

    if bits < 0 || bits > src.ip_maxbits() {
        return Err(invalid_mask_length(i64::from(bits)));
    }
    Ok(bits)
}

/// `inet_set_masklen`.
fn inet_set_masklen(src: &InetStruct, bits: i64) -> Result<InetStruct> {
    let bits = mask_length(src, bits)?;

    /* clone the original data */
    let mut dst = *src;
    dst.bits = bits as u8;
    Ok(dst)
}

/// `cidr_set_masklen`.
fn cidr_set_masklen(src: &InetStruct, bits: i64) -> Result<InetStruct> {
    let bits = mask_length(src, bits)?;
    Ok(cidr_set_masklen_internal(src, bits))
}

/// `inetnot`: every bit of the address inverted.
fn inetnot(ip: &InetStruct) -> InetStruct {
    let mut dst = InetStruct::new(ip.family);

    let mut nb = ip.ip_addrsize();
    while nb > 0 {
        nb -= 1;
        dst.ipaddr[nb] = !ip.ipaddr[nb];
    }
    dst.bits = ip.bits;
    dst
}

/// `inetand`: the bitwise AND of two addresses of the same family.
fn inetand(ip: &InetStruct, ip2: &InetStruct) -> Result<InetStruct> {
    let mut dst = InetStruct::new(ip.family);

    if ip.family != ip2.family {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "cannot AND inet values of different sizes",
            None,
        ));
    }
    let mut nb = ip.ip_addrsize();
    while nb > 0 {
        nb -= 1;
        dst.ipaddr[nb] = ip.ipaddr[nb] & ip2.ipaddr[nb];
    }
    dst.bits = ip.bits.max(ip2.bits);
    Ok(dst)
}

/// `inetor`: the bitwise OR of two addresses of the same family.
fn inetor(ip: &InetStruct, ip2: &InetStruct) -> Result<InetStruct> {
    let mut dst = InetStruct::new(ip.family);

    if ip.family != ip2.family {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "cannot OR inet values of different sizes",
            None,
        ));
    }
    let mut nb = ip.ip_addrsize();
    while nb > 0 {
        nb -= 1;
        dst.ipaddr[nb] = ip.ipaddr[nb] | ip2.ipaddr[nb];
    }
    dst.bits = ip.bits.max(ip2.bits);
    Ok(dst)
}

/// `internal_inetpl`: the address plus `addend`.
fn internal_inetpl(ip: &InetStruct, mut addend: i64) -> Result<InetStruct> {
    let mut dst = InetStruct::new(ip.family);

    let mut nb = ip.ip_addrsize();
    let mut carry: i32 = 0;

    while nb > 0 {
        nb -= 1;
        carry += i32::from(ip.ipaddr[nb]) + (addend & 0xFF) as i32;
        dst.ipaddr[nb] = (carry & 0xFF) as u8;
        carry >>= 8;

        /*
         * Clear the low-order byte of addend, then divide rather than shift,
         * so that the result does not depend on how a negative value shifts.
         */
        addend &= !0xFF;
        addend /= 0x100;
    }

    /*
     * At this point we should have addend and carry both zero if original
     * addend was >= 0, or addend -1 and carry 1 if original addend was < 0.
     * Anything else means overflow.
     */
    if !((addend == 0 && carry == 0) || (addend == -1 && carry == 1)) {
        return Err(sqlstate_error(
            SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
            "result is out of range",
            None,
        ));
    }

    dst.bits = ip.bits;
    Ok(dst)
}

/// `inetmi`: the difference of two addresses of the same family.
fn inetmi(ip: &InetStruct, ip2: &InetStruct) -> Result<i64> {
    let mut res: i64 = 0;

    if ip.family != ip2.family {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "cannot subtract inet values of different sizes",
            None,
        ));
    }

    /*
     * We form the difference using the traditional complement, increment,
     * and add rule, with the increment part being handled by starting the
     * carry off at 1.
     */
    let mut nb = ip.ip_addrsize();
    let mut byte = 0;
    let mut carry: i32 = 1;

    while nb > 0 {
        nb -= 1;
        carry += i32::from(ip.ipaddr[nb]) + i32::from(!ip2.ipaddr[nb]);
        let lobyte = carry & 0xFF;
        if byte < std::mem::size_of::<i64>() {
            res |= i64::from(lobyte) << (byte * 8);
        } else {
            /*
             * Input wider than int64: check for overflow.  All bytes to the
             * left of what will fit should be 0 or 0xFF, depending on the
             * sign of the now-complete result.
             */
            let overflows = match res.cmp(&0) {
                Ordering::Less => lobyte != 0xFF,
                _ => lobyte != 0,
            };
            if overflows {
                return Err(sqlstate_error(
                    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                    "result is out of range",
                    None,
                ));
            }
        }
        carry >>= 8;
        byte += 1;
    }

    /*
     * If input is narrower than int64, overflow is not possible, but we have
     * to do proper sign extension.
     */
    if carry == 0 && byte < std::mem::size_of::<i64>() {
        res |= (-1i64 as u64).wrapping_shl((byte * 8) as u32) as i64;
    }

    Ok(res)
}

#[cfg(test)]
mod tests {
    use super::super::network::{network_in, network_text};
    use super::*;

    fn address(text: &str) -> InetStruct {
        let Value::Blob(stored) = network_in(text, false).unwrap() else {
            panic!("an address is stored as a blob");
        };
        InetStruct::from_stored(&stored).unwrap()
    }

    fn show(ip: &InetStruct) -> String {
        network_text(&Value::from_slice(&ip.to_stored()).unwrap()).unwrap()
    }

    #[test]
    fn a_network_contains_its_subnets() {
        let (net, host, wide) = (
            address("10.1.0.0/16"),
            address("10.1.2.3"),
            address("10.0.0.0/8"),
        );
        assert!(network_sub(&host, &net));
        assert!(network_sub(&net, &wide));
        assert!(!network_sub(&net, &net));
        assert!(network_subeq(&net, &net));
        assert!(network_sup(&wide, &net));
        assert!(network_supeq(&net, &net));
        assert!(network_overlap(&host, &wide));
        assert!(!network_overlap(
            &address("10.0.0.0/8"),
            &address("11.0.0.0/8")
        ));
        assert!(!network_overlap(&address("::1"), &address("0.0.0.1")));
    }

    #[test]
    fn the_masks_of_a_network() {
        let ip = address("10.1.2.3/20");
        assert_eq!(show(&network_broadcast(&ip)), "10.1.15.255/20");
        assert_eq!(show(&network_network(&ip)), "10.1.0.0/20");
        assert_eq!(show(&network_netmask(&ip)), "255.255.240.0/32");
        assert_eq!(show(&network_hostmask(&ip)), "0.0.15.255/32");
    }

    #[test]
    fn an_address_plus_an_integer_carries_and_fails_past_its_range() {
        let ip = address("10.0.0.255");
        assert_eq!(show(&internal_inetpl(&ip, 1).unwrap()), "10.0.1.0/32");
        assert_eq!(show(&internal_inetpl(&ip, -255).unwrap()), "10.0.0.0/32");
        assert!(internal_inetpl(&address("255.255.255.255"), 1).is_err());
        assert!(internal_inetpl(&address("0.0.0.0"), -1).is_err());
    }

    #[test]
    fn the_difference_of_two_addresses() {
        assert_eq!(
            inetmi(&address("10.0.0.5"), &address("10.0.0.1")).unwrap(),
            4
        );
        assert_eq!(
            inetmi(&address("10.0.0.1"), &address("10.0.0.5")).unwrap(),
            -4
        );
        assert!(inetmi(&address("::1"), &address("10.0.0.1")).is_err());
    }
}
