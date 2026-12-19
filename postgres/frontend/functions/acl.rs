//! Ports of `src/backend/utils/adt/acl.c`: the type `aclitem` and the
//! functions of access control lists (`aclitem[]`).
//!
//! The stored form of an `aclitem` is a blob of 16 bytes: the grantee oid
//! (4 bytes), the grantor oid (4 bytes) and the privileges `ai_privs`
//! (8 bytes), each in big-endian order. The low 32 bits of `ai_privs` are
//! the privileges, and the high 32 bits are the grant options. An ACL is an
//! array of `aclitem` of one dimension with no NULL.
//!
//! Role names are looked up through the [crate::functions::Session].
//!
//! Not done:
//! - the `has_*_privilege` functions and `pg_has_role`: they need the ACL
//!   of each object, the owner of each object and the role memberships of
//!   the session, which the session cannot give yet.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{encode, getarg_arraytype, ArrayElement, ArrayType};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INTERNAL_ERROR,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NAME_TOO_LONG,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_UNDEFINED_OBJECT,
};
use crate::functions::hashfn::hash_bytes_uint32_extended;
use crate::functions::numutils::isspace;
use crate::functions::session::Session;
use crate::functions::varlena::NAMEDATALEN;
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

pub(super) const PORTS: &[Port] = ports![
    aclitemin,
    aclitemout,
    aclitem_eq,
    hash_aclitem,
    hash_aclitem_extended,
    acldefault_sql,
    aclinsert,
    aclremove,
    aclcontains,
    makeaclitem,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![aclexplode];

/// `ACLITEMOID`.
const ACLITEMOID: Oid = 1033;

/// `ACL_ID_PUBLIC`: the grantee of an item for every role.
const ACL_ID_PUBLIC: Oid = 0;

/// `BOOTSTRAP_SUPERUSERID`.
const BOOTSTRAP_SUPERUSERID: Oid = 10;

/// `AclMode`: a set of privileges and, in the high 32 bits, grant options.
type AclMode = u64;

const ACL_NO_RIGHTS: AclMode = 0;
const ACL_INSERT: AclMode = 1 << 0;
const ACL_SELECT: AclMode = 1 << 1;
const ACL_UPDATE: AclMode = 1 << 2;
const ACL_DELETE: AclMode = 1 << 3;
const ACL_TRUNCATE: AclMode = 1 << 4;
const ACL_REFERENCES: AclMode = 1 << 5;
const ACL_TRIGGER: AclMode = 1 << 6;
const ACL_EXECUTE: AclMode = 1 << 7;
const ACL_USAGE: AclMode = 1 << 8;
const ACL_CREATE: AclMode = 1 << 9;
const ACL_CREATE_TEMP: AclMode = 1 << 10;
const ACL_CONNECT: AclMode = 1 << 11;
const ACL_SET: AclMode = 1 << 12;
const ACL_ALTER_SYSTEM: AclMode = 1 << 13;
const ACL_MAINTAIN: AclMode = 1 << 14;

/// `N_ACL_RIGHTS`: the number of privilege bits.
const N_ACL_RIGHTS: usize = 15;

/// `ACL_ALL_RIGHTS_STR`: the letter of each privilege bit, in bit order.
const ACL_ALL_RIGHTS_STR: &str = "arwdDxtXUCTcsAm";

const ACL_ALL_RIGHTS_RELATION: AclMode = ACL_INSERT
    | ACL_SELECT
    | ACL_UPDATE
    | ACL_DELETE
    | ACL_TRUNCATE
    | ACL_REFERENCES
    | ACL_TRIGGER
    | ACL_MAINTAIN;
const ACL_ALL_RIGHTS_SEQUENCE: AclMode = ACL_USAGE | ACL_SELECT | ACL_UPDATE;
const ACL_ALL_RIGHTS_DATABASE: AclMode = ACL_CREATE | ACL_CREATE_TEMP | ACL_CONNECT;
const ACL_ALL_RIGHTS_FDW: AclMode = ACL_USAGE;
const ACL_ALL_RIGHTS_FOREIGN_SERVER: AclMode = ACL_USAGE;
const ACL_ALL_RIGHTS_FUNCTION: AclMode = ACL_EXECUTE;
const ACL_ALL_RIGHTS_LANGUAGE: AclMode = ACL_USAGE;
const ACL_ALL_RIGHTS_LARGEOBJECT: AclMode = ACL_SELECT | ACL_UPDATE;
const ACL_ALL_RIGHTS_PARAMETER_ACL: AclMode = ACL_SET | ACL_ALTER_SYSTEM;
const ACL_ALL_RIGHTS_SCHEMA: AclMode = ACL_USAGE | ACL_CREATE;
const ACL_ALL_RIGHTS_TABLESPACE: AclMode = ACL_CREATE;
const ACL_ALL_RIGHTS_TYPE: AclMode = ACL_USAGE;

/// PostgreSQL's `AclItem`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AclItem {
    ai_grantee: Oid,
    ai_grantor: Oid,
    ai_privs: AclMode,
}

impl AclItem {
    /// `ACLITEM_SET_PRIVS_GOPTIONS`.
    fn new(ai_grantee: Oid, ai_grantor: Oid, privs: AclMode, goptions: AclMode) -> Self {
        Self {
            ai_grantee,
            ai_grantor,
            ai_privs: (privs & 0xFFFF_FFFF) | ((goptions & 0xFFFF_FFFF) << 32),
        }
    }

    /// `ACLITEM_GET_PRIVS`.
    fn privs(&self) -> AclMode {
        self.ai_privs & 0xFFFF_FFFF
    }

    /// `ACLITEM_GET_GOPTIONS`.
    fn goptions(&self) -> AclMode {
        (self.ai_privs >> 32) & 0xFFFF_FFFF
    }

    fn to_bytes(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..4].copy_from_slice(&self.ai_grantee.to_be_bytes());
        bytes[4..8].copy_from_slice(&self.ai_grantor.to_be_bytes());
        bytes[8..].copy_from_slice(&self.ai_privs.to_be_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Self {
        let bytes: &[u8; 16] = bytes.try_into().expect("an aclitem has 16 bytes");
        let u32_at = |at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
        Self {
            ai_grantee: u32_at(0),
            ai_grantor: u32_at(4),
            ai_privs: u64::from_be_bytes(bytes[8..].try_into().expect("8 bytes")),
        }
    }
}

/// The `aclitem` of a stored value. Panics on a value of another form.
fn get_aclitem(value: &Value) -> AclItem {
    AclItem::from_bytes(datum::get_bytea(value))
}

/// The stored form of an `aclitem`.
fn aclitem(item: AclItem) -> Value {
    datum::bytea(item.to_bytes().to_vec())
}

/// `aclitemin`: the item of a text such as `joe=arw*/admin`.
fn aclitemin(call: &Call<'_>) -> Result<Value> {
    let s = call.cstring(0);
    let (item, rest) = aclparse(call.session(), s)?;
    if rest.bytes().any(|byte| !isspace(byte)) {
        return Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            "extra garbage at the end of the ACL specification",
        ));
    }
    Ok(aclitem(item))
}

/// `aclparse`: the item at the start of `s` (`[group|user] name=privs/grantor`)
/// and the rest of `s`. An empty name is PUBLIC.
// FIXME(pg-warnings): without `/grantor`, PostgreSQL also raises the
// WARNING 0L000 "defaulting grantor to user ID 10". A port can return only
// a value or an error. A way to raise a warning from a port replaces this.
fn aclparse<'s>(session: &dyn Session, s: &'s str) -> Result<(AclItem, &'s str)> {
    let invalid = |message: &str| ereport(ERRCODE_INVALID_TEXT_REPRESENTATION, message);
    let (mut name, mut s) = getid(s)?;
    if !s.starts_with('=') {
        // The name was a key word.
        if name != "group" && name != "user" {
            return Err(Report::new(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!("unrecognized key word: \"{name}\""),
            )
            .hint("ACL key word must be \"group\" or \"user\".")
            .into());
        }
        (name, s) = getid(s)?;
        if name.is_empty() {
            return Err(
                Report::new(ERRCODE_INVALID_TEXT_REPRESENTATION, "missing name")
                    .hint("A name must follow the \"group\" or \"user\" key word.")
                    .into(),
            );
        }
    }
    let Some(after_equal) = s.strip_prefix('=') else {
        return Err(invalid("missing \"=\" sign"));
    };
    s = after_equal;

    let mut privs = ACL_NO_RIGHTS;
    let mut goption = ACL_NO_RIGHTS;
    let mut read = ACL_NO_RIGHTS;
    let mode_len = s
        .bytes()
        .take_while(|byte| byte.is_ascii_alphabetic() || *byte == b'*')
        .count();
    for byte in s[..mode_len].bytes() {
        if byte == b'*' {
            goption |= read;
            continue;
        }
        let Some(bit) = ACL_ALL_RIGHTS_STR.bytes().position(|letter| letter == byte) else {
            return Err(invalid(&format!(
                "invalid mode character: must be one of \"{ACL_ALL_RIGHTS_STR}\""
            )));
        };
        read = 1 << bit;
        privs |= read;
    }
    s = &s[mode_len..];

    let ai_grantee = if name.is_empty() {
        ACL_ID_PUBLIC
    } else {
        role_oid(session, &name)?
    };

    let ai_grantor = match s.strip_prefix('/') {
        Some(after_slash) => {
            let name2;
            (name2, s) = getid(after_slash)?;
            if name2.is_empty() {
                return Err(invalid("a name must follow the \"/\" sign"));
            }
            role_oid(session, &name2)?
        }
        None => BOOTSTRAP_SUPERUSERID,
    };
    Ok((AclItem::new(ai_grantee, ai_grantor, privs, goption), s))
}

/// The oid of the role `name`, or the error of a role that does not exist.
fn role_oid(session: &dyn Session, name: &str) -> Result<Oid> {
    let oid = session.get_role_oid(name, true)?;
    if oid == crate::functions::INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("role \"{name}\" does not exist"),
        ));
    }
    Ok(oid)
}

/// `getid`: the identifier at the start of `s` after whitespace, which may
/// be in double quotes, and the rest of `s` after the whitespace that
/// follows it. The identifier is empty when there is none.
fn getid(s: &str) -> Result<(String, &str)> {
    let bytes = s.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() && isspace(bytes[pos]) {
        pos += 1;
    }
    let mut name = Vec::new();
    let mut in_quotes = false;
    while pos < bytes.len()
        && (in_quotes || bytes[pos] == b'"' || is_safe_acl_char(bytes[pos], true))
    {
        if bytes[pos] == b'"' {
            if !in_quotes {
                in_quotes = true;
                pos += 1;
                continue;
            }
            if bytes.get(pos + 1) != Some(&b'"') {
                in_quotes = false;
                pos += 1;
                continue;
            }
            // Two double quotes are one double quote of the name.
            pos += 1;
        }
        if name.len() >= NAMEDATALEN - 1 {
            return Err(Report::new(ERRCODE_NAME_TOO_LONG, "identifier too long")
                .detail(format!(
                    "Identifier must be less than {NAMEDATALEN} characters."
                ))
                .into());
        }
        name.push(bytes[pos]);
        pos += 1;
    }
    while pos < bytes.len() && isspace(bytes[pos]) {
        pos += 1;
    }
    // The name has whole characters: a byte that is not ASCII is always
    // taken, and the length check stops before a character that does not
    // fit.
    let name = String::from_utf8(name).expect("the name is UTF-8");
    Ok((name, &s[pos..]))
}

/// `is_safe_acl_char`: whether a byte can be in a name without quotes. A
/// byte of a character that is not ASCII can be when the name is read, and
/// cannot be when it is written.
fn is_safe_acl_char(c: u8, is_getid: bool) -> bool {
    if c >= 0x80 {
        return is_getid;
    }
    c.is_ascii_alphanumeric() || c == b'_'
}

/// `aclitemout`: the text of an item, such as `joe=arw*/admin`.
fn aclitemout(call: &Call<'_>) -> Result<Value> {
    let item = get_aclitem(call.datum(0));
    let session = call.session();
    let mut out = String::new();
    if item.ai_grantee != ACL_ID_PUBLIC {
        role_name(session, item.ai_grantee, &mut out)?;
    }
    out.push('=');
    for (i, letter) in ACL_ALL_RIGHTS_STR.chars().enumerate() {
        if item.privs() & (1 << i) != 0 {
            out.push(letter);
        }
        if item.goptions() & (1 << i) != 0 {
            out.push('*');
        }
    }
    out.push('/');
    role_name(session, item.ai_grantor, &mut out)?;
    Ok(datum::cstring(out))
}

/// Appends the name of the role `roleid` as `putid` writes it, or its oid
/// when no role has the oid.
fn role_name(session: &dyn Session, roleid: Oid, out: &mut String) -> Result<()> {
    match session.get_user_name_from_id(roleid)? {
        Some(name) => putid(out, &name),
        None => out.push_str(&roleid.to_string()),
    }
    Ok(())
}

/// `putid`: a role name, in double quotes when it has a byte that is not
/// safe.
fn putid(out: &mut String, s: &str) {
    let safe = s.bytes().all(|byte| is_safe_acl_char(byte, false));
    if !safe {
        out.push('"');
    }
    for ch in s.chars() {
        // A double quote in the name is written twice.
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    if !safe {
        out.push('"');
    }
}

/// `aclitem_eq`.
fn aclitem_eq(call: &Call<'_>) -> Result<Value> {
    let a1 = get_aclitem(call.datum(0));
    let a2 = get_aclitem(call.datum(1));
    Ok(datum::bool(a1 == a2))
}

/// `hash_aclitem`: the sum of the three fields, cut to 32 bits.
fn hash_aclitem(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(aclitem_sum(&get_aclitem(call.datum(0))) as i32))
}

/// `hash_aclitem_extended`.
fn hash_aclitem_extended(call: &Call<'_>) -> Result<Value> {
    let sum = aclitem_sum(&get_aclitem(call.datum(0)));
    let seed = call.int64(1) as u64;
    let hash = if seed == 0 {
        u64::from(sum)
    } else {
        hash_bytes_uint32_extended(sum, seed)
    };
    Ok(datum::int64(hash as i64))
}

/// `(uint32) (ai_privs + ai_grantee + ai_grantor)`.
fn aclitem_sum(item: &AclItem) -> u32 {
    item.ai_privs
        .wrapping_add(u64::from(item.ai_grantee))
        .wrapping_add(u64::from(item.ai_grantor)) as u32
}

/// `acldefault(objtype, owner)`: the ACL that an object of the kind
/// `objtype` has when its ACL is NULL.
fn acldefault_sql(call: &Call<'_>) -> Result<Value> {
    let objtypec = call.char(0);
    let owner_id = call.oid(1);
    let (world_default, owner_default) = match objtypec {
        b'c' => (ACL_NO_RIGHTS, ACL_NO_RIGHTS),
        b'r' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_RELATION),
        b's' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_SEQUENCE),
        // Some rights for compatibility with old releases.
        b'd' => (ACL_CREATE_TEMP | ACL_CONNECT, ACL_ALL_RIGHTS_DATABASE),
        b'f' => (ACL_EXECUTE, ACL_ALL_RIGHTS_FUNCTION),
        b'l' => (ACL_USAGE, ACL_ALL_RIGHTS_LANGUAGE),
        b'L' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_LARGEOBJECT),
        b'n' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_SCHEMA),
        b'p' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_PARAMETER_ACL),
        b't' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_TABLESPACE),
        b'F' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_FDW),
        b'S' => (ACL_NO_RIGHTS, ACL_ALL_RIGHTS_FOREIGN_SERVER),
        b'T' => (ACL_USAGE, ACL_ALL_RIGHTS_TYPE),
        _ => {
            // An elog of PostgreSQL that a user can reach.
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!(
                    "unrecognized object type abbreviation: {}",
                    char::from(objtypec)
                ),
            ));
        }
    };
    let mut items = Vec::new();
    if world_default != ACL_NO_RIGHTS {
        items.push(AclItem::new(
            ACL_ID_PUBLIC,
            owner_id,
            world_default,
            ACL_NO_RIGHTS,
        ));
    }
    // The owner has every ordinary privilege, which the owner grants
    // itself, and no grant option: its grant options come from the system.
    if owner_default != ACL_NO_RIGHTS {
        items.push(AclItem::new(
            owner_id,
            owner_id,
            owner_default,
            ACL_NO_RIGHTS,
        ));
    }
    allocacl(&items)
}

/// `allocacl` with the items: an array of one dimension, also when it has
/// no item.
fn allocacl(items: &[AclItem]) -> Result<Value> {
    let bytes: Vec<[u8; 16]> = items.iter().map(|item| item.to_bytes()).collect();
    let n = i32::try_from(items.len()).expect("an ACL has few items");
    encode(
        ACLITEMOID,
        &[n],
        &[1],
        false,
        bytes.iter().map(|bytes| ArrayElement::Blob(bytes)),
    )
}

fn aclinsert(_call: &Call<'_>) -> Result<Value> {
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "aclinsert is no longer supported",
    ))
}

fn aclremove(_call: &Call<'_>) -> Result<Value> {
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "aclremove is no longer supported",
    ))
}

/// `aclcontains(acl, item)`: whether an item of the ACL has the grantee
/// and the grantor of `item` and all of its privileges and grant options.
fn aclcontains(call: &Call<'_>) -> Result<Value> {
    let acl = getarg_arraytype(call, 0);
    check_acl(&acl)?;
    let aip = get_aclitem(call.datum(1));
    let found = acl.iter().any(|element| {
        let item = AclItem::from_bytes(element.blob());
        aip.ai_grantee == item.ai_grantee
            && aip.ai_grantor == item.ai_grantor
            && (aip.ai_privs & item.ai_privs) == aip.ai_privs
    });
    Ok(datum::bool(found))
}

/// `makeaclitem(grantee, grantor, privileges, is_grantable)`.
fn makeaclitem(call: &Call<'_>) -> Result<Value> {
    let grantee = call.oid(0);
    let grantor = call.oid(1);
    let goption = call.bool(3);
    let any_priv_map: &[(&str, AclMode)] = &[
        ("SELECT", ACL_SELECT),
        ("INSERT", ACL_INSERT),
        ("UPDATE", ACL_UPDATE),
        ("DELETE", ACL_DELETE),
        ("TRUNCATE", ACL_TRUNCATE),
        ("REFERENCES", ACL_REFERENCES),
        ("TRIGGER", ACL_TRIGGER),
        ("EXECUTE", ACL_EXECUTE),
        ("USAGE", ACL_USAGE),
        ("CREATE", ACL_CREATE),
        ("TEMP", ACL_CREATE_TEMP),
        ("TEMPORARY", ACL_CREATE_TEMP),
        ("CONNECT", ACL_CONNECT),
        ("SET", ACL_SET),
        ("ALTER SYSTEM", ACL_ALTER_SYSTEM),
        ("MAINTAIN", ACL_MAINTAIN),
    ];
    let priv_ = convert_any_priv_string(call.text(2), any_priv_map)?;
    let goptions = if goption { priv_ } else { ACL_NO_RIGHTS };
    Ok(aclitem(AclItem::new(grantee, grantor, priv_, goptions)))
}

/// `convert_any_priv_string`: the privileges of a list such as
/// `select, INSERT`, with the names of `privileges` in any case.
fn convert_any_priv_string(priv_type: &str, privileges: &[(&str, AclMode)]) -> Result<AclMode> {
    let mut result = 0;
    for chunk in priv_type.split(',') {
        let chunk = chunk.trim_matches(|ch: char| ch.is_ascii() && isspace(ch as u8));
        let Some((_, value)) = privileges
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(chunk))
        else {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("unrecognized privilege type: \"{chunk}\""),
            ));
        };
        result |= value;
    }
    Ok(result)
}

/// `check_acl`: an ACL has items of `aclitem`, one dimension and no NULL.
fn check_acl(acl: &ArrayType<'_>) -> Result<()> {
    if acl.elemtype() != ACLITEMOID {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "ACL array contains wrong data type",
        ));
    }
    if acl.ndim() != 1 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "ACL arrays must be one-dimensional",
        ));
    }
    if acl.hasnull() {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "ACL arrays must not contain null values",
        ));
    }
    Ok(())
}

/// `aclexplode(acl)`: one row (grantor, grantee, privilege_type,
/// is_grantable) for each privilege of each item.
fn aclexplode(call: &Call<'_>) -> Result<Rows> {
    let acl = getarg_arraytype(call, 0);
    check_acl(&acl)?;
    let mut rows = Vec::new();
    for element in acl.iter() {
        let item = AclItem::from_bytes(element.blob());
        for bit in 0..N_ACL_RIGHTS {
            let priv_bit: AclMode = 1 << bit;
            if item.privs() & priv_bit != 0 {
                rows.push(Ok(vec![
                    datum::oid(item.ai_grantor),
                    datum::oid(item.ai_grantee),
                    datum::text(convert_aclright_to_string(priv_bit)),
                    datum::bool(item.goptions() & priv_bit != 0),
                ]));
            }
        }
    }
    Ok(Box::new(rows.into_iter()))
}

/// `convert_aclright_to_string`: the name of one privilege bit.
fn convert_aclright_to_string(aclright: AclMode) -> &'static str {
    match aclright {
        ACL_INSERT => "INSERT",
        ACL_SELECT => "SELECT",
        ACL_UPDATE => "UPDATE",
        ACL_DELETE => "DELETE",
        ACL_TRUNCATE => "TRUNCATE",
        ACL_REFERENCES => "REFERENCES",
        ACL_TRIGGER => "TRIGGER",
        ACL_EXECUTE => "EXECUTE",
        ACL_USAGE => "USAGE",
        ACL_CREATE => "CREATE",
        ACL_CREATE_TEMP => "TEMPORARY",
        ACL_CONNECT => "CONNECT",
        ACL_SET => "SET",
        ACL_ALTER_SYSTEM => "ALTER SYSTEM",
        ACL_MAINTAIN => "MAINTAIN",
        _ => unreachable!("the privilege bit {aclright} has no name"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::session::{FixedCatalog, FixedCatalogSession};
    use crate::functions::tests::row_of;
    use crate::functions::{oid_function_call, set_implementation, FixedSession, Site};
    use turso_core::LimboError;

    /// The roles of the reference server: `create role "Mixed Case"` got
    /// the oid 21854.
    fn session() -> FixedCatalogSession {
        FixedSession::default().with_catalog(
            FixedCatalog::default()
                .role(10, "postgres")
                .role(21854, "Mixed Case"),
        )
    }

    fn call(symbol: &str, args: &[Value]) -> Result<Value> {
        oid_function_call(row_of(symbol).oid, &Site::DIRECT, &session(), args)
    }

    fn input(text: &str) -> Result<Value> {
        call("aclitemin", &[datum::cstring(text)])
    }

    fn output(item: &Value) -> String {
        datum::get_text(&call("aclitemout", &[item.clone()]).unwrap()).to_string()
    }

    fn acl(text: &str) -> Value {
        call(
            "array_in",
            &[
                datum::cstring(text),
                datum::oid(ACLITEMOID),
                datum::int32(-1),
            ],
        )
        .unwrap()
    }

    fn acl_text(value: &Value) -> String {
        datum::get_text(&call("array_out", &[value.clone()]).unwrap()).to_string()
    }

    fn error(result: Result<Value>) -> (&'static str, String) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn aclitem_input_and_output() {
        // select 'postgres=arwdDxtm/postgres'::aclitem, '=r/postgres'::aclitem,
        // ' "Mixed Case"=r*w/ postgres '::aclitem,
        // 'user postgres=X*/postgres'::aclitem,
        // 'group postgres=UC/"Mixed Case"'::aclitem, '=/postgres'::aclitem,
        // 'postgres=arwdDxtXUCTcsAm/postgres'::aclitem;
        let cases = [
            ("postgres=arwdDxtm/postgres", "postgres=arwdDxtm/postgres"),
            ("=r/postgres", "=r/postgres"),
            (
                " \"Mixed Case\"=r*w/ postgres ",
                "\"Mixed Case\"=r*w/postgres",
            ),
            ("user postgres=X*/postgres", "postgres=X*/postgres"),
            (
                "group postgres=UC/\"Mixed Case\"",
                "postgres=UC/\"Mixed Case\"",
            ),
            ("=/postgres", "=/postgres"),
            (
                "postgres=arwdDxtXUCTcsAm/postgres",
                "postgres=arwdDxtXUCTcsAm/postgres",
            ),
            // Without a grantor, the grantor is the role 10 (and PostgreSQL
            // warns).
            ("=r", "=r/postgres"),
        ];
        for (text, out) in cases {
            assert_eq!(output(&input(text).unwrap()), out, "{text}");
        }
        // A role that does not exist prints as its oid.
        let item = aclitem(AclItem::new(99999, 99999, ACL_USAGE, ACL_NO_RIGHTS));
        assert_eq!(output(&item), "99999=U/99999");
    }

    #[test]
    fn aclitem_input_errors() {
        let cases = [
            (
                "x postgres=r/postgres",
                "22P02",
                "unrecognized key word: \"x\"",
            ),
            ("user =r/postgres", "42704", "role \"user\" does not exist"),
            (
                "postgres r/postgres",
                "22P02",
                "unrecognized key word: \"postgres\"",
            ),
            (
                "postgres=rq/postgres",
                "22P02",
                "invalid mode character: must be one of \"arwdDxtXUCTcsAm\"",
            ),
            (
                "nosuch=r/postgres",
                "42704",
                "role \"nosuch\" does not exist",
            ),
            (
                "postgres=r/nosuch",
                "42704",
                "role \"nosuch\" does not exist",
            ),
            ("postgres=r/", "22P02", "a name must follow the \"/\" sign"),
            (
                "postgres=r/postgres x",
                "22P02",
                "extra garbage at the end of the ACL specification",
            ),
            (
                "\"Mixed Case\"=r/postgres x",
                "22P02",
                "extra garbage at the end of the ACL specification",
            ),
            (
                "\"post\"\"gres\"=r/postgres",
                "42704",
                "role \"post\"gres\" does not exist",
            ),
            (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa=r/postgres",
                "42622",
                "identifier too long",
            ),
        ];
        for (text, code, message) in cases {
            assert_eq!(error(input(text)), (code, message.to_string()), "{text}");
        }
    }

    #[test]
    fn acldefault_of_each_kind() {
        // select acldefault('r', 10), acldefault('c', 10), ... ,
        // acldefault('r', 99999);
        let cases = [
            ('r', 10, "{postgres=arwdDxtm/postgres}"),
            ('c', 10, "{}"),
            ('s', 10, "{postgres=rwU/postgres}"),
            ('d', 10, "{=Tc/postgres,postgres=CTc/postgres}"),
            ('f', 10, "{=X/postgres,postgres=X/postgres}"),
            ('l', 10, "{=U/postgres,postgres=U/postgres}"),
            ('L', 10, "{postgres=rw/postgres}"),
            ('n', 10, "{postgres=UC/postgres}"),
            ('p', 10, "{postgres=sA/postgres}"),
            ('t', 10, "{postgres=C/postgres}"),
            ('F', 10, "{postgres=U/postgres}"),
            ('S', 10, "{postgres=U/postgres}"),
            ('T', 10, "{=U/postgres,postgres=U/postgres}"),
            ('r', 99999, "{99999=arwdDxtm/99999}"),
        ];
        for (kind, owner, text) in cases {
            let value = call(
                "acldefault_sql",
                &[datum::char(kind as u8), datum::oid(owner)],
            )
            .unwrap();
            assert_eq!(acl_text(&value), text, "{kind}");
        }
        // select array_ndims(acldefault('c', 10)): 1, with no item.
        let empty = call("acldefault_sql", &[datum::char(b'c'), datum::oid(10)]).unwrap();
        assert_eq!(ArrayType::from_datum(&empty).ndim(), 1);
        assert_eq!(
            error(call("acldefault_sql", &[datum::char(b'z'), datum::oid(10)])),
            (
                "XX000",
                "unrecognized object type abbreviation: z".to_string()
            )
        );
    }

    #[test]
    fn makeaclitem_and_aclcontains() {
        // select makeaclitem(10, 10, 'SELECT, insert', true),
        // makeaclitem(0, 10, ' alter system ,TEMP', false),
        // makeaclitem(99999, 10, 'usage', false);
        let make = |grantee: u32, privs: &str, goption: bool| {
            call(
                "makeaclitem",
                &[
                    datum::oid(grantee),
                    datum::oid(10),
                    datum::text(privs),
                    datum::bool(goption),
                ],
            )
        };
        assert_eq!(
            output(&make(10, "SELECT, insert", true).unwrap()),
            "postgres=a*r*/postgres"
        );
        assert_eq!(
            output(&make(0, " alter system ,TEMP", false).unwrap()),
            "=TA/postgres"
        );
        assert_eq!(
            output(&make(99999, "usage", false).unwrap()),
            "99999=U/postgres"
        );
        assert_eq!(
            error(make(10, "select,", true)),
            ("22023", "unrecognized privilege type: \"\"".to_string())
        );
        assert_eq!(
            error(make(10, "sel", true)),
            ("22023", "unrecognized privilege type: \"sel\"".to_string())
        );

        // select aclcontains('{postgres=arw/postgres,=r/postgres}',
        // 'postgres=ar/postgres'), ... , aclcontains(acldefault('c',10),
        // '=r/postgres');
        let cases = [
            (
                "{postgres=arw/postgres,=r/postgres}",
                "postgres=ar/postgres",
                true,
            ),
            ("{postgres=arw/postgres}", "postgres=ard/postgres", false),
            ("{postgres=a*rw/postgres}", "postgres=a/postgres", true),
            ("{postgres=a/postgres}", "postgres=a*/postgres", false),
        ];
        for (list, item, contains) in cases {
            assert_eq!(
                call("aclcontains", &[acl(list), input(item).unwrap()]).unwrap(),
                datum::bool(contains),
                "{list} {item}"
            );
        }
        let empty = call("acldefault_sql", &[datum::char(b'c'), datum::oid(10)]).unwrap();
        assert_eq!(
            call("aclcontains", &[empty, input("=r/postgres").unwrap()]).unwrap(),
            datum::bool(false)
        );
        // '{}' has no dimension.
        assert_eq!(
            error(call(
                "aclcontains",
                &[acl("{}"), input("=r/postgres").unwrap()]
            )),
            ("22023", "ACL arrays must be one-dimensional".to_string())
        );
    }

    #[test]
    fn equality_and_hash() {
        let item = |text: &str| input(text).unwrap();
        assert_eq!(
            call(
                "aclitem_eq",
                &[item("postgres=r/postgres"), item("postgres=r/postgres")]
            )
            .unwrap(),
            datum::bool(true)
        );
        assert_eq!(
            call(
                "aclitem_eq",
                &[item("postgres=r/postgres"), item("postgres=r*/postgres")]
            )
            .unwrap(),
            datum::bool(false)
        );
        // select hash_aclitem('postgres=r/postgres'),
        // hash_aclitem('=arwdDxtm*/postgres'),
        // hash_aclitem_extended('postgres=r/postgres', 0),
        // hash_aclitem_extended('postgres=r/postgres', 1),
        // hash_aclitem_extended('=arwdDxtm*/postgres', 42);
        assert_eq!(
            call("hash_aclitem", &[item("postgres=r/postgres")]).unwrap(),
            datum::int32(22)
        );
        assert_eq!(
            call("hash_aclitem", &[item("=arwdDxtm*/postgres")]).unwrap(),
            datum::int32(16521)
        );
        let extended = |text: &str, seed: i64| {
            call("hash_aclitem_extended", &[item(text), datum::int64(seed)]).unwrap()
        };
        assert_eq!(extended("postgres=r/postgres", 0), datum::int64(22));
        assert_eq!(
            extended("postgres=r/postgres", 1),
            datum::int64(543350022633929058)
        );
        assert_eq!(
            extended("=arwdDxtm*/postgres", 42),
            datum::int64(4494933480151777710)
        );
    }

    #[test]
    fn aclexplode_gives_one_row_for_each_privilege() {
        // select * from aclexplode('{postgres=a*rw/postgres,=r/postgres,
        // "\"Mixed Case\"=Um*/postgres"}');
        let list = acl("{postgres=a*rw/postgres,=r/postgres,\"\\\"Mixed Case\\\"=Um*/postgres\"}");
        let session = session();
        let row = row_of("aclexplode");
        let port = set_implementation(row.oid).unwrap();
        let args = [list];
        let rows: Vec<Vec<Value>> = port(&Call::new(&Site::DIRECT, &session, &args))
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        let expected = [
            (10, 10, "INSERT", true),
            (10, 10, "SELECT", false),
            (10, 10, "UPDATE", false),
            (10, 0, "SELECT", false),
            (10, 21854, "USAGE", false),
            (10, 21854, "MAINTAIN", true),
        ];
        let expected: Vec<Vec<Value>> = expected
            .iter()
            .map(|(grantor, grantee, privilege, grantable)| {
                vec![
                    datum::oid(*grantor),
                    datum::oid(*grantee),
                    datum::text(*privilege),
                    datum::bool(*grantable),
                ]
            })
            .collect();
        assert_eq!(rows, expected);
    }

    #[test]
    fn aclinsert_and_aclremove_are_gone() {
        let item = input("postgres=r/postgres").unwrap();
        let empty = call("acldefault_sql", &[datum::char(b'c'), datum::oid(10)]).unwrap();
        assert_eq!(
            error(call("aclinsert", &[empty.clone(), item.clone()])),
            ("0A000", "aclinsert is no longer supported".to_string())
        );
        assert_eq!(
            error(call("aclremove", &[empty, item])),
            ("0A000", "aclremove is no longer supported".to_string())
        );
    }
}
