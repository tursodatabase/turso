use crate::functions::{
    invalid_json, jsonb_text, pg_scalar_function, unsupported_unicode_escape, Jsonb, Uuid,
};
use crate::pg_type::uuid_bytes;
use turso_core::native_ext::FunctionArity;
use turso_core::{Connection, OpenOptions, Result};

/// The schema of the functions of this module. The functions exist in a
/// database that has no such schema, so a call of a function of the schema
/// is not an error for the missing schema.
pub(crate) const SCHEMA: &str = "auth";

pub(crate) fn register_functions(options: OpenOptions) -> OpenOptions {
    options
        .extension_function(pg_scalar_function(
            "auth.uid",
            FunctionArity::Exact(0),
            false,
            |context, _| {
                claim(context.connection, "request.jwt.claim.sub", "sub")?
                    .map(|sub| uuid_bytes(&sub).map(Uuid))
                    .transpose()
            },
        ))
        .extension_function(pg_scalar_function(
            "auth.email",
            FunctionArity::Exact(0),
            false,
            |context, _| claim(context.connection, "request.jwt.claim.email", "email"),
        ))
        .extension_function(pg_scalar_function(
            "auth.jwt",
            FunctionArity::Exact(0),
            false,
            |context, _| jwt(context.connection),
        ))
}

fn claim(conn: &Connection, setting_name: &str, claim_name: &str) -> Result<Option<String>> {
    if let Some(value) = setting(conn, setting_name) {
        return Ok(Some(value));
    }
    let Some(claims) = setting(conn, "request.jwt.claims") else {
        return Ok(None);
    };
    Ok(match parse_claims(&claims)?.get(claim_name) {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(value)) => Some(value.clone()),
        Some(value) => Some(value.to_string()),
    })
}

/// The claims as `jsonb`, the result type of `auth.jwt()`, so a jsonb column
/// can take it as its DEFAULT.
fn jwt(conn: &Connection) -> Result<Option<Jsonb>> {
    let Some(claims) =
        setting(conn, "request.jwt.claim").or_else(|| setting(conn, "request.jwt.claims"))
    else {
        return Ok(None);
    };
    Ok(Some(Jsonb(jsonb_text(&claims)?)))
}

fn setting(conn: &Connection, name: &str) -> Option<String> {
    crate::session::custom_parameter(conn, name).filter(|value| !value.is_empty())
}

fn parse_claims(claims: &str) -> Result<serde_json::Value> {
    let parsed_claims = serde_json::from_str(claims).map_err(|_| invalid_json())?;
    if has_nul_escape(claims) {
        return Err(unsupported_unicode_escape());
    }
    Ok(parsed_claims)
}

fn has_nul_escape(json: &str) -> bool {
    let mut bytes = json.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'\\' && bytes.next() == Some(b'u') && bytes.by_ref().take(4).eq(*b"0000") {
            return true;
        }
    }
    false
}
