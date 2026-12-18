//! The typer's [crate::typing::Environment]: it calls input and typmod functions while it types
//! a statement, and says whether a function can run. Example: `'12'::int4` calls `int4in`.

use std::sync::Arc;

use crate::functions::error::ERRCODE_FEATURE_NOT_SUPPORTED;
use crate::functions::{datum, oid_function_call, FixedSession, Session, Site};
use crate::typing::{Catalog, Environment, Error, Oid, Result, SearchPath, Typer};
use turso_core::ast::Datum;
use turso_core::{LimboError, Numeric, Value};
use turso_pg_catalog::PG_PUBLIC_NAMESPACE;
use turso_pg_catalog::{PgAggregate, PgProc, PgType};

use crate::namespace::acl::UsageCheck;
use crate::type_catalog::PgCatalog;

/// The session that parse analysis reads.
// FIXME(pg-typer-contract): constants are read with a new session's settings, not the
// statement's (TimeZone, DateStyle). A per-connection typer replaces this type.
type SharedSession = Arc<dyn Session + Send + Sync>;

/// [Environment] over the ports of `crate::functions`.
pub(crate) struct PgEnvironment {
    catalog: PgCatalog,
    session: SharedSession,
    /// The role that must have USAGE on the schema of a qualified name, such as `s` in `s.f()`.
    usage: UsageCheck,
}

impl PgEnvironment {
    pub(crate) fn new(catalog: PgCatalog, session: SharedSession, usage: UsageCheck) -> Self {
        Self {
            catalog,
            session,
            usage,
        }
    }

    /// No connection: a new session's settings and `catalog`. No lookup needs USAGE.
    pub(crate) fn of_new_session(catalog: PgCatalog) -> Self {
        Self::of_new_session_checking(catalog, UsageCheck::Nobody)
    }

    /// [PgEnvironment::of_new_session], where qualified names need USAGE for `usage`.
    pub(crate) fn of_new_session_checking(catalog: PgCatalog, usage: UsageCheck) -> Self {
        let session = NewSession {
            settings: FixedSession::default(),
            catalog: catalog.clone(),
        };
        Self::new(catalog, Arc::new(session), usage)
    }
}

/// The typer's session: a new session's settings and the typer's catalog, which a port reads
/// when the typer calls it (such as `enum_in` for `'ok'::mood`).
struct NewSession {
    settings: FixedSession,
    catalog: PgCatalog,
}

impl NewSession {
    /// Names types in messages, with a new session's search path, `"$user", public`.
    // FIXME(pg-typer-contract): should use the statement's search path. A `Dialect::typer` that
    // gets the statement's session replaces this.
    fn naming_typer(&self) -> Typer {
        Typer::new(
            Arc::new(self.catalog.clone()),
            Arc::new(PgEnvironment::of_new_session(self.catalog.clone())),
            SearchPath::new(&[PG_PUBLIC_NAMESPACE]),
        )
    }
}

#[turso_macros::delegate(to = self.settings)]
impl Session for NewSession {
    fn enum_type(&self, type_oid: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type(&self.naming_typer(), self.catalog.user_types(), type_oid)
    }

    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type_of_label(
            &self.naming_typer(),
            self.catalog.user_types(),
            label,
        )
    }

    fn type_row(&self, typid: Oid) -> turso_core::Result<Option<crate::typing::TypeRow>> {
        Ok(crate::typing::Catalog::type_by_oid(&self.catalog, typid))
    }

    fn type_is_visible(&self, typid: Oid) -> turso_core::Result<bool> {
        self.naming_typer()
            .type_is_visible(typid)
            .map_err(engine_error)
    }

    fn domain_check_constraints(&self, domain: Oid) -> turso_core::Result<Vec<String>> {
        Ok(crate::user_types::domain_check_constraints(
            self.catalog.user_types(),
            domain,
        ))
    }

    fn get_namespace_name(&self, nspid: Oid) -> turso_core::Result<Option<String>> {
        Ok(crate::typing::Catalog::namespace_name(&self.catalog, nspid)
            .map(|name| name.into_owned()))
    }
}

impl Environment for PgEnvironment {
    fn input(&self, input_function: Oid, text: &str, ioparam: Oid, typmod: i32) -> Result<Datum> {
        let call = |clock_shift: i64| {
            let session = ShiftedClock {
                session: &*self.session,
                clock_shift,
                read: std::cell::Cell::new(false),
            };
            let value = input_function_call(&session, input_function, text, ioparam, typmod);
            (value, session.read.get())
        };
        let (value, read_clock) = call(0);
        // FIXME(pg-typer-contract): PostgreSQL accepts `SELECT 'now'::timestamptz` and reads the
        // transaction start. The typer has no clock, so it fails with 0A000 for a constant whose
        // value depends on the clock. A typer that gets the statement's clock replaces this.
        if read_clock {
            let (other, _) = call(CLOCK_SHIFT);
            let same = match (&value, &other) {
                (Ok(value), Ok(other)) => value == other,
                (Err(_), Err(_)) => true,
                _ => false,
            };
            if !same {
                return Err(Error::unsupported(format!(
                    "the constant '{text}', whose value depends on the time of the transaction, is not supported"
                )));
            }
        }
        value.map(datum_of_value).map_err(typing_error)
    }

    /// Port of typenameTypeMod: typmodin gets the modifiers as a `cstring[]`.
    /// Example: `varchar(3)` calls `varchartypmodin('{3}')`, which returns 7 (3 plus the header).
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32> {
        /// `cstring`.
        const CSTRINGOID: Oid = 2275;
        let elements: Vec<Value> = modifiers.iter().map(|text| datum::cstring(*text)).collect();
        let array = crate::functions::arrayfuncs::construct_array(&elements, CSTRINGOID)
            .map_err(typing_error)?;
        let typmod = oid_function_call(typmodin, &Site::DIRECT, &*self.session, &[array])
            .map_err(typing_error)?;
        Ok(datum::get_int32(&typmod))
    }

    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String {
        // A type has a typmod only when typmodin gave one, and typmodin and typmodout are ported
        // together.
        let text = oid_function_call(
            typmodout,
            &Site::DIRECT,
            &*self.session,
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
/// function reads the clock.
struct ShiftedClock<'a> {
    session: &'a dyn Session,
    clock_shift: i64,
    read: std::cell::Cell<bool>,
}

#[turso_macros::delegate(to = *self.session)]
impl Session for ShiftedClock<'_> {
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
}

/// Whether `function` can run: it has a port, it is an aggregate whose functions have ports,
/// or it is a user SQL function.
pub(crate) fn has_implementation(catalog: &PgCatalog, function: Oid) -> bool {
    if catalog.sql_function(function).is_some() {
        // Name binding inlines the body ([crate::function_body::sql_body]).
        return true;
    }
    if crate::function_body::has_sql_source(function) {
        return true;
    }
    let Some(row) = catalog.proc_by_oid(function) else {
        return false;
    };
    match row.prokind {
        'a' => aggregate_has_implementation(function),
        // FIXME(pg-window): a window function needs the executor's window object. Core has
        // none for dialect functions.
        'w' => false,
        // Core runs a set-returning function in FROM. Name binding refuses it elsewhere.
        _ if row.proretset => crate::functions::set_implementation(function).is_some(),
        // A one-row function runs in FROM, where its columns are the scan's columns. Elsewhere its
        // code refuses it.
        _ if row.prorettype == crate::functions::lsyscache::RECORDOID => {
            crate::backend_functions::backend_row_code(function).is_some()
                || crate::functions::row_implementation(function).is_some()
        }
        _ => {
            crate::backend_functions::backend_code(function).is_some()
                || crate::backend_functions::sequence_code(function).is_some()
                || crate::functions::implementation(function).is_some()
        }
    }
}

/// Whether the generic aggregate executor can run `function`: a normal aggregate whose
/// transition function, final function and initial value all have ports.
fn aggregate_has_implementation(function: Oid) -> bool {
    let Some(aggregate) = PgAggregate::by_aggfnoid(function) else {
        return false;
    };
    // FIXME(pg-ordered-set): an ordered-set aggregate such as `percentile_disc(0.5) WITHIN GROUP
    // (ORDER BY x)` sorts its input before the final function. Our executor does not sort.
    if aggregate.aggkind != 'n' {
        return false;
    }
    let has_port = |oid: Oid| crate::functions::implementation(oid).is_some();
    if !has_port(aggregate.aggtransfn) {
        return false;
    }
    if aggregate.aggfinalfn != 0 && !has_port(aggregate.aggfinalfn) {
        return false;
    }
    // The transition type's input function reads the initial value.
    aggregate.agginitval.is_none()
        || PgType::by_oid(aggregate.aggtranstype).is_some_and(|ty| has_port(ty.typinput))
}

/// Calls `input_function` on `text`.
pub(crate) fn input_function_call(
    session: &dyn Session,
    input_function: Oid,
    text: &str,
    ioparam: Oid,
    typmod: i32,
) -> turso_core::Result<Value> {
    let row = PgProc::by_oid(input_function)
        .unwrap_or_else(|| panic!("pg_type names the input function {input_function}"));
    let text = datum::cstring(text);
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
        Value::Numeric(Numeric::Float(float)) => Datum::float(f64::from(float)),
        Value::Text(text) => Datum::Text(text.as_str().to_string()),
        Value::Blob(blob) => Datum::Blob(blob.to_vec()),
    }
}

/// The typer error for a port error.
fn typing_error(error: LimboError) -> Error {
    match error {
        LimboError::Dialect(error) => {
            let mut converted = Error::new(error.code, error.message);
            if let Some(detail) = error.detail {
                converted = converted.with_detail(detail);
            }
            if let Some(hint) = error.hint {
                converted = converted.with_hint(hint);
            }
            converted
        }
        other => Error::new(crate::error::sqlstate(&other), other.to_string()),
    }
}

/// Core's error for a typer error.
pub(crate) fn engine_error(error: Error) -> LimboError {
    LimboError::Dialect(Box::new(turso_core::DialectError {
        code: error.code,
        message: error.message,
        detail: error.detail,
        hint: error.hint,
    }))
}

/// A 0A000 error, for a statement that this frontend cannot run as PostgreSQL does.
pub(crate) fn unsupported(message: impl Into<String>) -> LimboError {
    crate::functions::error::ereport(ERRCODE_FEATURE_NOT_SUPPORTED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn environment() -> PgEnvironment {
        PgEnvironment::of_new_session(PgCatalog::default())
    }

    #[test]
    fn input_gives_the_stored_form() {
        // int4in, boolin and textin.
        assert_eq!(
            environment().input(42, " 12 ", 23, -1),
            Ok(Datum::Integer(12))
        );
        assert_eq!(
            environment().input(1242, "t", 16, -1),
            Ok(Datum::Integer(1))
        );
        assert_eq!(
            environment().input(46, "abc", 25, -1),
            Ok(Datum::Text("abc".to_string()))
        );
    }

    #[test]
    fn input_gives_the_error_of_the_input_function() {
        let error = environment().input(42, "x", 23, -1).unwrap_err();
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
        // percentile_disc is an ordered-set aggregate.
        assert!(!has_implementation(&catalog, 3972));
    }

    #[test]
    fn the_typmodin_function_reads_a_type_modifier() {
        // varchartypmodin: the length plus the header size.
        assert_eq!(environment().typmod_in(2915, &["3"]).unwrap(), 7);
        let error = environment().typmod_in(2915, &["0"]).unwrap_err();
        assert_eq!(error.code, "22023");
    }
}
