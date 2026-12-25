//! Ports of `src/backend/utils/adt/domains.c`: the input of a value of a
//! domain. The session runs the CHECK constraints of a domain
//! (`Session::check_domain_value`).

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATATYPE_MISMATCH, ERRCODE_NOT_NULL_VIOLATION, ERRCODE_UNDEFINED_FUNCTION,
};
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_base_type_and_typmod, get_type_io_data, FmgrInfo,
    IOFuncSelector, TYPTYPE_DOMAIN,
};
use crate::functions::session::Session;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![domain_in, domain_recv];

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
    read_domain_value(call, string, call.oid(1), IOFuncSelector::Input)
}

/// `domain_recv`: the receive function of every domain. It reads the binary
/// form of a value with the receive function of the base type, then checks
/// the constraints of the domain. It is not strict, like `domain_in`.
fn domain_recv(call: &Call<'_>) -> Result<Value> {
    let message = if call.is_null(0) {
        Value::Null
    } else {
        datum::bytea(call.bytea(0).to_vec())
    };
    if call.is_null(1) {
        return Ok(Value::Null);
    }
    read_domain_value(call, message, call.oid(1), IOFuncSelector::Receive)
}

/// The part that `domain_in` and `domain_recv` share: `domain_state_setup`,
/// the call of the base type's function `which_func` on `external`, and the
/// checks.
fn read_domain_value(
    call: &Call<'_>,
    external: Value,
    domain_type: Oid,
    which_func: IOFuncSelector,
) -> Result<Value> {
    let session = call.session();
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
    let io = get_type_io_data(session, base_type, which_func)?;
    if io.func == INVALID_OID {
        // Every type has an input function.
        assert_eq!(which_func, IOFuncSelector::Receive);
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "no binary input function available for type {}",
                format_type_be(session, base_type)?
            ),
        ));
    }

    // InputFunctionCall and ReceiveFunctionCall: a strict function gives
    // NULL for a NULL without a call.
    let value = FmgrInfo::new(call, io.func, INVALID_OID).call(&[
        external,
        datum::oid(io.typioparam),
        datum::int32(typtypmod),
    ])?;
    domain_check_input(session, &value, domain_type)?;
    Ok(value)
}

/// `domain_check_input`: fails when `value` breaks a constraint of the
/// domain `domain_type` or of a domain under it. The constraints are those
/// that `load_domaintype_info` of `typcache.c` collects: NOT NULL first when
/// a domain of the stack has `typnotnull`, then the CHECK constraints.
pub(super) fn domain_check_input(
    session: &dyn Session,
    value: &Value,
    domain_type: Oid,
) -> Result<()> {
    let mut not_null = false;
    let mut has_check = false;
    let mut typid = domain_type;
    loop {
        let row = existing_type_row(session, typid)?;
        if row.typtype != TYPTYPE_DOMAIN {
            break;
        }
        not_null |= row.typnotnull;
        has_check |= !session.domain_check_constraints(typid)?.is_empty();
        typid = row.typbasetype;
    }
    if not_null && matches!(value, Value::Null) {
        return Err(ereport(
            ERRCODE_NOT_NULL_VIOLATION,
            format!(
                "domain {} does not allow null values",
                format_type_be(session, domain_type)?
            ),
        ));
    }
    if has_check {
        session.check_domain_value(domain_type, value)?;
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

    // The binary form of 5, and a NULL, for each domain of `session`.
    #[test]
    fn recv_reads_the_base_type_and_checks_not_null() {
        let recv = |message: Value, domain: Oid| {
            let args = [message, datum::oid(domain), datum::int32(-1)];
            oid_function_call(row_of("domain_recv").oid, &Site::DIRECT, &session(), &args)
        };
        let five = || datum::bytea(5i32.to_be_bytes().to_vec());
        assert_eq!(recv(five(), 16385).unwrap(), datum::int32(5));
        assert_eq!(recv(Value::Null, 16387).unwrap(), Value::Null);
        assert_eq!(error(recv(Value::Null, 16388)).0, "23502");
        assert_eq!(error(recv(five(), INT4OID)).0, "42804");
    }

    /// The session of this test has no connection, which runs the constraint.
    #[test]
    fn input_asks_the_session_to_run_a_check_constraint() {
        assert_eq!(error(domain_input(Some("5"), 16386)).0, "0A000");
    }
}
