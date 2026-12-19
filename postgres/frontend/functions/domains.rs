//! Ports of `src/backend/utils/adt/domains.c`: the input of a value of a
//! domain.
//!
//! Not here: `domain_recv`, and the CHECK constraints of a domain. A CHECK
//! constraint is an expression, and a port has no evaluator of expressions.
//! The frontend checks the constraints of a domain in a statement with its
//! own nodes (CoerceToDomain).

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATATYPE_MISMATCH, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_NOT_NULL_VIOLATION,
};
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_base_type_and_typmod, get_type_input_info, FmgrInfo,
    TYPTYPE_DOMAIN,
};
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![domain_in];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `domain_in`: the input function of every domain. It reads the text with
/// the input function of the base type, then checks the constraints of the
/// domain. The function is not strict: a NULL text is checked too, so that
/// NOT NULL refuses it.
fn domain_in(call: &Call<'_>) -> Result<Value> {
    let string = if call.is_null(0) {
        Value::Null
    } else {
        datum::cstring(call.cstring(0))
    };
    if call.is_null(1) {
        return Ok(Value::Null);
    }
    let domain_type = call.oid(1);
    let session = call.session();

    // domain_state_setup
    let (base_type, typtypmod) = get_base_type_and_typmod(session, domain_type, -1)?;
    if base_type == domain_type {
        return Err(ereport(
            ERRCODE_DATATYPE_MISMATCH,
            format!(
                "type {} is not a domain",
                format_type_be(session, domain_type)?
            ),
        ));
    }
    let (proc, typioparam) = get_type_input_info(session, base_type)?;

    // InputFunctionCall: a strict input function gives NULL for a NULL
    // text without a call.
    let is_null = matches!(string, Value::Null);
    let value = FmgrInfo::new(call, proc, INVALID_OID).call(&[
        string,
        datum::oid(typioparam),
        datum::int32(typtypmod),
    ])?;
    domain_check_input(session, is_null, domain_type)?;
    Ok(value)
}

/// `domain_check_input`: fails when the value breaks a constraint of the
/// domain `domain_type` or of a domain under it. The constraints are those
/// that `load_domaintype_info` of `typcache.c` collects: NOT NULL first when
/// a domain of the stack has `typnotnull`, then the CHECK constraints.
fn domain_check_input(session: &dyn Session, is_null: bool, domain_type: Oid) -> Result<()> {
    let mut not_null = false;
    let mut checks = Vec::new();
    let mut typid = domain_type;
    loop {
        let row = existing_type_row(session, typid)?;
        if row.typtype != TYPTYPE_DOMAIN {
            break;
        }
        not_null |= row.typnotnull;
        checks.extend(session.domain_check_constraints(typid)?);
        typid = row.typbasetype;
    }
    if not_null && is_null {
        return Err(ereport(
            ERRCODE_NOT_NULL_VIOLATION,
            format!(
                "domain {} does not allow null values",
                format_type_be(session, domain_type)?
            ),
        ));
    }
    // FIXME(pg-domains): PostgreSQL evaluates each CHECK constraint of the
    // stack of domains on the value, in the order of load_domaintype_info,
    // and fails with 23514 "value for domain X violates check constraint
    // "c"". A port has no evaluator of expressions. A Session method that
    // evaluates the CHECK constraint of a domain on a value would replace
    // this refusal.
    if !checks.is_empty() {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "the input of a value of the domain {} with a CHECK constraint is not supported here",
                format_type_be(session, domain_type)?
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::typing::{Builtins, Catalog, TypeRow};
    use turso_core::LimboError;

    use super::*;
    use crate::functions::call::Site;
    use crate::functions::lsyscache::INT4OID;
    use crate::functions::oid_function_call;
    use crate::functions::session::{FixedCatalog, FixedSession};
    use crate::functions::tests::row_of;

    /// A domain over int4 as CREATE DOMAIN makes it.
    fn domain(oid: Oid, name: &str, typnotnull: bool) -> TypeRow {
        let int4 = Builtins.type_by_oid(INT4OID).unwrap();
        TypeRow {
            oid,
            typname: name.to_string().into(),
            typnamespace: 2200,
            typtype: TYPTYPE_DOMAIN,
            typarray: 0,
            typinput: row_of("domain_in").oid,
            typnotnull,
            typbasetype: INT4OID,
            ..int4
        }
    }

    /// The session of `CREATE DOMAIN nn AS int NOT NULL` (16385),
    /// `CREATE DOMAIN pz AS int CHECK (VALUE > 0)` (16386),
    /// `CREATE DOMAIN d AS int` (16387) and `CREATE DOMAIN dnn AS nn` (16388).
    fn session() -> crate::functions::session::FixedCatalogSession {
        let over_nn = TypeRow {
            typbasetype: 16385,
            ..domain(16388, "dnn", false)
        };
        let catalog = FixedCatalog::default()
            .namespace(2200, "public")
            .pg_type(domain(16385, "nn", true), true)
            .pg_type(domain(16386, "pz", false), true)
            .pg_type(domain(16387, "d", false), true)
            .pg_type(over_nn, true)
            .domain_check(16386, "pz_check");
        FixedSession::default().with_catalog(catalog)
    }

    fn domain_input(text: Option<&str>, domain: Oid) -> Result<Value> {
        let text = text.map_or(Value::Null, datum::cstring);
        let args = [text, datum::oid(domain), datum::int32(-1)];
        oid_function_call(row_of("domain_in").oid, &Site::DIRECT, &session(), &args)
    }

    fn error(result: Result<Value>) -> (&'static str, String) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    // select '5'::nn, null::d; select array_in('{1,NULL}', 'nn'::regtype, -1);
    // select array_in('{1,NULL}', 'dnn'::regtype, -1);
    // select domain_in('5', 'int4'::regtype, -1);
    #[test]
    fn input_reads_the_base_type_and_checks_not_null() {
        assert_eq!(domain_input(Some("5"), 16385).unwrap(), datum::int32(5));
        assert_eq!(domain_input(None, 16387).unwrap(), Value::Null);
        let not_null = ("23502", "domain nn does not allow null values".to_string());
        assert_eq!(error(domain_input(None, 16385)), not_null);
        // The NOT NULL of a domain under the domain counts too, and the
        // message names the domain of the input.
        assert_eq!(
            error(domain_input(None, 16388)),
            ("23502", "domain dnn does not allow null values".to_string())
        );
        assert_eq!(
            error(domain_input(Some("5"), INT4OID)),
            ("42804", "type integer is not a domain".to_string())
        );
        // The input function of the base type reads the text first.
        assert_eq!(error(domain_input(Some("x"), 16385)).0, "22P02");
    }

    #[test]
    fn input_refuses_a_domain_with_a_check_constraint() {
        assert_eq!(error(domain_input(Some("5"), 16386)).0, "0A000");
    }
}
