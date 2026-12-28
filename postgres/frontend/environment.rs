//! The typer's [crate::typing::Environment]: it calls input and typmod functions while it types
//! a statement, and says whether a function can run. Example: `'12'::int4` calls `int4in`.

use std::sync::Arc;

use crate::catalog_session::CatalogSession;
use crate::functions::error::Report;
use crate::functions::error::ERRCODE_FEATURE_NOT_SUPPORTED;
use crate::functions::lsyscache::TypeLookup;
use crate::functions::session::{CatalogLookup, SessionState};
use crate::functions::{datum, oid_function_call, Session, Site};
use crate::typing::{Environment, Oid, SearchPath, TyperState};
use turso_core::ast::Datum;
use turso_core::dialect::StatementClock;
use turso_core::{LimboError, Numeric, Result, Value};
use turso_pg_catalog::PgProc;

use crate::namespace::acl::UsageCheck;
use crate::runtime::DomainChecks;
use crate::type_catalog::PgCatalog;

/// [Environment] over the ports of `crate::functions`.
struct PgEnvironment {
    catalog: PgCatalog,
    /// The session of the functions that the typer calls, such as `enum_in` for `'ok'::mood`.
    // FIXME(pg-typer-hooks): constants are read with a new session's settings, not the
    // statement's (TimeZone, DateStyle). A per-connection typer replaces this.
    session: CatalogSession,
    /// The role that must have USAGE on the schema of a qualified name, such as `s` in `s.f()`.
    usage: UsageCheck,
    /// The start of the statement's transaction, which `'now'::timestamptz` reads. It has no
    /// times for a definition that the schema stores, or for a check of the frontend.
    clock: StatementClock,
}

impl TyperState {
    /// The typer of `catalog` with the search path `path`, where a qualified name needs USAGE for
    /// `usage`. It reads constants with a new session's settings, and a constant such as
    /// `'t'::regclass` looks up its name with `path`.
    // FIXME(pg-typer-hooks): the typer does not know its database, so a constant that names one
    // (`'db.s.t'::regclass`) is refused.
    pub(crate) fn for_catalog(catalog: &PgCatalog, path: SearchPath, usage: UsageCheck) -> Self {
        Self::for_statement(catalog, path, usage, StatementClock::none())
    }

    /// [TyperState::for_catalog] for a statement whose constants read `clock`.
    /// Example: `'now'::timestamptz` is the start of the transaction of `clock`.
    pub(crate) fn for_statement(
        catalog: &PgCatalog,
        path: SearchPath,
        usage: UsageCheck,
        clock: StatementClock,
    ) -> Self {
        let environment = PgEnvironment::new(catalog, path.clone(), usage, clock);
        TyperState::new(Arc::new(catalog.clone()), Arc::new(environment), path)
    }
}

impl PgEnvironment {
    fn new(
        catalog: &PgCatalog,
        path: SearchPath,
        usage: UsageCheck,
        clock: StatementClock,
    ) -> Self {
        Self {
            catalog: catalog.clone(),
            session: CatalogSession::new(catalog.clone(), path, None, usage.clone()),
            usage,
            clock,
        }
    }
}

impl Environment for PgEnvironment {
    fn searching(&self, path: &SearchPath) -> Arc<dyn Environment> {
        Arc::new(Self::new(
            &self.catalog,
            path.clone(),
            self.usage.clone(),
            self.clock.clone(),
        ))
    }

    fn input(&self, input_function: Oid, text: &str, ioparam: Oid, typmod: i32) -> Result<Datum> {
        let call = |clock_shift: i64| {
            let session = ShiftedClock {
                session: &self.session,
                clock_shift,
                read: std::cell::Cell::new(false),
                checks_domain: std::cell::Cell::new(false),
            };
            let value = input_function_call(&session, input_function, Some(text), ioparam, typmod);
            (value, session.read.get(), session.checks_domain.get())
        };
        let (value, read_clock, checks_domain) = call(0);
        let depends_on_clock = read_clock && {
            let (other, _, _) = call(CLOCK_SHIFT);
            match (&value, &other) {
                (Ok(value), Ok(other)) => value != other,
                (Err(_), Err(_)) => false,
                _ => true,
            }
        };
        if !depends_on_clock && !checks_domain {
            return value.map(datum_of_value);
        }
        if checks_domain {
            // The calls above skipped the CHECK constraints. PostgreSQL evaluates them during parse
            // analysis, so `SELECT '{-1}'::posint[] WHERE false` fails.
            let Some((connection, times)) = self.clock.connection() else {
                return input_function_call(
                    &self.session,
                    input_function,
                    Some(text),
                    ioparam,
                    typmod,
                )
                .map(datum_of_value);
            };
            if depends_on_clock {
                self.clock.times();
            }
            let session = TransactionClock {
                session: &self.session,
                transaction: crate::runtime::timestamptz_of(times.transaction),
                domain_checks: Some(DomainChecks::new(&connection, times)),
            };
            return input_function_call(&session, input_function, Some(text), ioparam, typmod)
                .map(datum_of_value);
        }
        // PostgreSQL reads `'now'::timestamptz` and `'today'::date` as the start of the
        // transaction (GetCurrentTransactionStartTimestamp in DecodeDateTime), when it analyzes
        // the statement.
        if let Some(times) = self.clock.times() {
            let session = TransactionClock {
                session: &self.session,
                transaction: crate::runtime::timestamptz_of(times.transaction),
                domain_checks: None,
            };
            return input_function_call(&session, input_function, Some(text), ioparam, typmod)
                .map(datum_of_value);
        }
        // FIXME(pg-stored-text): PostgreSQL computes `DEFAULT 'today'` once at CREATE and stores
        // the date. tursopg stores the text and types it again at each use, which would give a
        // new date each day. So core types a stored definition with no clock, and it fails here
        // with 0A000. Storing the expression tree with the computed constant replaces this.
        Err(Report::unsupported(format!(
            "the constant '{text}', whose value depends on the time of the transaction, is not supported"
        ))
        .into())
    }

    /// Port of typenameTypeMod: typmodin gets the modifiers as a `cstring[]`.
    /// Example: `varchar(3)` calls `varchartypmodin('{3}')`, which returns 7 (3 plus the header).
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32> {
        /// `cstring`.
        const CSTRINGOID: Oid = 2275;
        let elements: Vec<Value> = modifiers.iter().map(|text| datum::cstring(*text)).collect();
        let array = crate::functions::arrayfuncs::construct_array(&elements, CSTRINGOID)?;
        let typmod = oid_function_call(typmodin, &Site::DIRECT, &self.session, &[array])?;
        Ok(datum::get_int32(&typmod))
    }

    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String {
        // A type has a typmod only when typmodin gave one, and typmodin and typmodout are ported
        // together.
        let text = oid_function_call(
            typmodout,
            &Site::DIRECT,
            &self.session,
            &[datum::int32(typmod)],
        )
        .unwrap_or_else(|error| panic!("the typmodout function {typmodout} failed: {error}"));
        datum::get_text(&text).to_string()
    }

    fn has_implementation(&self, function: Oid) -> bool {
        has_implementation(&self.catalog, function)
    }

    fn has_namespace_usage(&self, namespace: Oid) -> bool {
        self.catalog.has_namespace_usage(&self.usage, namespace)
    }
}

/// The shift of the second clock read: 200 days, 7 hours, 13 minutes and 1 microsecond.
/// A value that depends on the date, the time of day or DST differs between the two reads.
const CLOCK_SHIFT: i64 = ((200 * 24 + 7) * 3600 + 13 * 60) * 1_000_000 + 1;

/// The typer's session with `clock_shift` added to each clock read. Sets `read` when an input
/// function reads the clock. Does not evaluate the CHECK constraints of domains, and sets
/// `checks_domain` when an input function asks for it.
struct ShiftedClock<'a> {
    session: &'a dyn Session,
    clock_shift: i64,
    read: std::cell::Cell<bool>,
    checks_domain: std::cell::Cell<bool>,
}

#[turso_macros::delegate(to = *self.session)]
impl TypeLookup for ShiftedClock<'_> {}

#[turso_macros::delegate(to = *self.session)]
impl SessionState for ShiftedClock<'_> {
    fn transaction_timestamp(&self) -> i64 {
        self.read.set(true);
        self.session.transaction_timestamp() + self.clock_shift
    }

    fn statement_timestamp(&self) -> i64 {
        self.read.set(true);
        self.session.statement_timestamp() + self.clock_shift
    }

    fn clock_timestamp(&self) -> i64 {
        self.read.set(true);
        self.session.clock_timestamp() + self.clock_shift
    }

    fn check_domain_value(&self, _domain: Oid, _value: &Value) -> Result<()> {
        self.checks_domain.set(true);
        Ok(())
    }
}

#[turso_macros::delegate(to = *self.session)]
impl CatalogLookup for ShiftedClock<'_> {}

/// The typer's session whose transaction starts at `transaction`.
struct TransactionClock<'a> {
    session: &'a dyn Session,
    /// The start of the transaction, as a `timestamptz`.
    transaction: i64,
    /// None when the input function evaluates no CHECK constraint of a domain.
    domain_checks: Option<DomainChecks<'a>>,
}

#[turso_macros::delegate(to = *self.session)]
impl TypeLookup for TransactionClock<'_> {}

#[turso_macros::delegate(to = *self.session)]
impl SessionState for TransactionClock<'_> {
    fn transaction_timestamp(&self) -> i64 {
        self.transaction
    }

    fn statement_timestamp(&self) -> i64 {
        panic!("an input function reads only the start of the transaction (GetCurrentDateTime)")
    }

    fn clock_timestamp(&self) -> i64 {
        panic!("an input function reads only the start of the transaction (GetCurrentDateTime)")
    }

    fn check_domain_value(&self, domain: Oid, value: &Value) -> Result<()> {
        self.domain_checks
            .as_ref()
            .expect("the first call of the input function found the constraint")
            .check(domain, value)
    }
}

#[turso_macros::delegate(to = *self.session)]
impl CatalogLookup for TransactionClock<'_> {}

/// Whether `function` can run: it has a port, it is an aggregate whose functions have ports,
/// or it is a user SQL function.
pub(crate) fn has_implementation(catalog: &PgCatalog, function: Oid) -> bool {
    crate::runtime::code_of(catalog, function).is_ok()
}

/// `InputFunctionCall`: calls `input_function` on `text`, or on NULL for None. A strict function is
/// not called for a NULL, and the result is NULL. `domain_in` is not strict.
pub(crate) fn input_function_call(
    session: &dyn Session,
    input_function: Oid,
    text: Option<&str>,
    ioparam: Oid,
    typmod: i32,
) -> turso_core::Result<Value> {
    let row = PgProc::by_oid(input_function)
        .unwrap_or_else(|| panic!("pg_type names the input function {input_function}"));
    let text = match text {
        Some(text) => datum::cstring(text),
        None if row.proisstrict => return Ok(Value::Null),
        None => Value::Null,
    };
    // Arguments: the text, the element type (an enum: itself), the typmod. A function reads
    // only the first ones.
    match row.pronargs {
        1 => oid_function_call(input_function, &Site::DIRECT, session, &[text]),
        2 => oid_function_call(
            input_function,
            &Site::DIRECT,
            session,
            &[text, datum::oid(ioparam)],
        ),
        3 => oid_function_call(
            input_function,
            &Site::DIRECT,
            session,
            &[text, datum::oid(ioparam), datum::int32(typmod)],
        ),
        other => panic!("the input function {} takes {other} arguments", row.proname),
    }
}

/// The typed node constant for `value`.
fn datum_of_value(value: Value) -> Datum {
    match value {
        Value::Null => Datum::Null,
        Value::Numeric(Numeric::Integer(integer)) => Datum::Integer(integer),
        Value::Numeric(Numeric::Float(float)) => Datum::Float(f64::from(float).to_bits()),
        Value::Text(text) => Datum::Text(text.as_str().to_string()),
        Value::Blob(blob) => Datum::Blob(blob.to_vec()),
    }
}

/// A 0A000 error, for a statement that this frontend cannot run as PostgreSQL does.
pub(crate) fn unsupported(message: impl Into<String>) -> LimboError {
    crate::functions::error::ereport(ERRCODE_FEATURE_NOT_SUPPORTED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn environment() -> PgEnvironment {
        PgEnvironment::new(
            &PgCatalog::default(),
            SearchPath::new(&[]),
            UsageCheck::Nobody,
            StatementClock::none(),
        )
    }

    #[test]
    fn input_gives_the_stored_form() {
        // int4in, boolin and textin.
        assert_eq!(
            environment().input(42, " 12 ", 23, -1).unwrap(),
            Datum::Integer(12)
        );
        assert_eq!(
            environment().input(1242, "t", 16, -1).unwrap(),
            Datum::Integer(1)
        );
        assert_eq!(
            environment().input(46, "abc", 25, -1).unwrap(),
            Datum::Text("abc".to_string())
        );
    }

    #[test]
    fn input_gives_the_error_of_the_input_function() {
        let LimboError::Dialect(error) = environment().input(42, "x", 23, -1).unwrap_err() else {
            panic!("an input function fails with a dialect error");
        };
        assert_eq!(error.code, "22P02");
        assert_eq!(
            error.message,
            "invalid input syntax for type integer: \"x\""
        );
    }

    #[test]
    fn a_function_with_a_port_has_an_implementation() {
        let catalog = PgCatalog::default();
        // int4pl has a port.
        assert!(has_implementation(&catalog, 177));
        // pg_backend_pid reads the server process, and has none.
        assert!(!has_implementation(&catalog, 2026));
        // No pg_proc row.
        assert!(!has_implementation(&catalog, 1));
    }

    #[test]
    fn an_aggregate_needs_the_ports_of_its_functions() {
        let catalog = PgCatalog::default();
        // count(*) runs int8inc from the initial value 0. Both have ports.
        assert!(has_implementation(&catalog, 2803));
        // The ordered-set aggregate percentile_disc(float8) has ports.
        assert!(has_implementation(&catalog, 3972));
        // The hypothetical-set aggregate rank("any").
        assert!(!has_implementation(&catalog, 3986));
    }

    #[test]
    fn the_typmodin_function_reads_a_type_modifier() {
        // varchartypmodin: the length plus the header size.
        assert_eq!(environment().typmod_in(2915, &["3"]).unwrap(), 7);
        let LimboError::Dialect(error) = environment().typmod_in(2915, &["0"]).unwrap_err() else {
            panic!("a typmodin function fails with a dialect error");
        };
        assert_eq!(error.code, "22023");
    }
}
