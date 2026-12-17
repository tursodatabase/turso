//! What the typer asks of the running system
//! ([crate::typing::Environment]): the input function of a type, its
//! type modifier functions, and whether a function can run.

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

/// The session that the functions of parse analysis read.
// FIXME(pg-typer-contract): PostgreSQL reads a constant with the settings
// of the session that prepares the statement: `'2020-01-01'::timestamptz`
// depends on TimeZone and DateStyle. `Dialect::typer` of the engine gets no
// connection, so the typer of the dialect reads a constant with the
// settings of a new session. A typer that the engine makes for a connection
// replaces this type with the session of the connection.
type SharedSession = Arc<dyn Session + Send + Sync>;

/// [Environment] over the ports of `crate::functions`.
pub(crate) struct PgEnvironment {
    catalog: PgCatalog,
    session: SharedSession,
    /// Whose USAGE a name with a schema needs.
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

    /// The environment of no connection: the settings of a new session,
    /// and the rows of `catalog`. No lookup needs USAGE.
    pub(crate) fn of_new_session(catalog: PgCatalog) -> Self {
        Self::of_new_session_checking(catalog, UsageCheck::Nobody)
    }

    /// [PgEnvironment::of_new_session] whose lookups of a name with a
    /// schema need the USAGE of `usage`.
    pub(crate) fn of_new_session_checking(catalog: PgCatalog, usage: UsageCheck) -> Self {
        let session = NewSession {
            settings: FixedSession::default(),
            catalog: catalog.clone(),
        };
        Self::new(catalog, Arc::new(session), usage)
    }
}

/// The session of the typer: the settings of a new session, and the rows
/// of the catalog of the typer, which a port reads when the typer calls
/// it, such as `enum_in` for the constant `'ok'::mood`.
struct NewSession {
    settings: FixedSession,
    catalog: PgCatalog,
}

impl NewSession {
    /// The typer that names a type in a message: it searches the search
    /// path of a new session, `"$user", public`.
    // FIXME(pg-typer-contract): a port that the typer calls names a type
    // as it is seen from a new session, not from the search path of the
    // statement. A `Dialect::typer` that also gets the session of the
    // statement replaces it.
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
        // FIXME(pg-typer-contract): PostgreSQL reads a constant such as
        // `'now'::timestamptz` or `'today'::date` with the start of the
        // transaction that parses the statement (stringTypeDatum), and a
        // DEFAULT stores the value that CREATE TABLE got. The typer has no
        // connection and no clock, so it refuses a constant whose value
        // changes with the clock. A typer that the engine makes for the
        // session and the transaction of a statement, and a DEFAULT stored
        // as its typed value, replace this.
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

    /// typenameTypeMod: the typmodin function gets the modifiers as a
    /// `cstring[]` value.
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32> {
        /// The oid of the type `cstring` in pg_type.
        const CSTRINGOID: Oid = 2275;
        let elements: Vec<Value> = modifiers.iter().map(|text| datum::cstring(*text)).collect();
        let array = crate::functions::arrayfuncs::construct_array(&elements, CSTRINGOID)
            .map_err(typing_error)?;
        let typmod = oid_function_call(typmodin, &Site::DIRECT, &*self.session, &[array])
            .map_err(typing_error)?;
        Ok(datum::get_int32(&typmod))
    }

    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String {
        // A type has a modifier only when its typmodin function gave one,
        // and a family ports the typmodin and the typmodout function of a
        // type together.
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

/// A time added to the clock in a second call of an input function: some
/// days and hours, in another season, so that a value that depends on the
/// date, the time of day or the daylight-saving time of the clock changes.
const CLOCK_SHIFT: i64 = ((200 * 24 + 7) * 3600 + 13 * 60) * 1_000_000 + 1;

/// The session of the typer with `clock_shift` added to each time of the
/// clock. It notes whether an input function read the clock.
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

/// Whether the function with the pg_proc oid `function` can run: it has a
/// port, or it is an aggregate whose functions have ports, or it is an SQL
/// function of a user.
pub(crate) fn has_implementation(catalog: &PgCatalog, function: Oid) -> bool {
    if catalog.sql_function(function).is_some() {
        // Name binding puts the body in place of each call
        // ([crate::function_body::sql_body]).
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
        // FIXME(pg-window): a window function gets its rows from the
        // window object of the executor (WindowObject in nodeWindowAgg.c).
        // The engine has no such object for a function of the dialect.
        'w' => false,
        // The engine runs a function that returns a set in FROM
        // (nodeFunctionscan.c). Name binding refuses it in other places.
        _ if row.proretset => crate::functions::set_implementation(function).is_some(),
        // The engine runs a function that returns one row in FROM, where the
        // row is the columns of the scan. The code of a call in another
        // place refuses it.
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

/// Whether the generic aggregate executor can run the aggregate `function`:
/// an ordinary aggregate (aggkind `n`) whose transition function, final
/// function and initial value all have their ports.
fn aggregate_has_implementation(function: Oid) -> bool {
    let Some(aggregate) = PgAggregate::by_aggfnoid(function) else {
        return false;
    };
    // FIXME(pg-ordered-set): an ordered-set or hypothetical-set aggregate
    // (aggkind `o` or `h`) sorts its input before the final function reads
    // it (nodeAgg.c with orderedsetaggs.c). The executor of the frontend
    // does not do that.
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
    // The initial value is read with the input function of the transition
    // type.
    aggregate.agginitval.is_none()
        || PgType::by_oid(aggregate.aggtranstype).is_some_and(|ty| has_port(ty.typinput))
}

/// Calls the input function `input_function` on `text`
/// (`OidInputFunctionCall`).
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
    // An input function takes the text, then the type that its elements
    // have (an enum: the enum itself), then the type modifier. A function
    // reads only the first ones.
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

/// The constant of a typed node for the stored value `value`.
fn datum_of_value(value: Value) -> Datum {
    match value {
        Value::Null => Datum::Null,
        Value::Numeric(Numeric::Integer(integer)) => Datum::Integer(integer),
        Value::Numeric(Numeric::Float(float)) => Datum::float(f64::from(float)),
        Value::Text(text) => Datum::Text(text.as_str().to_string()),
        Value::Blob(blob) => Datum::Blob(blob.to_vec()),
    }
}

/// The error of the typer for the error `error` of a port.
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

/// The error of the engine for the error `error` of the typer.
pub(crate) fn engine_error(error: Error) -> LimboError {
    LimboError::Dialect(Box::new(turso_core::DialectError {
        code: error.code,
        message: error.message,
        detail: error.detail,
        hint: error.hint,
    }))
}

/// The error for something that tursopg cannot do as PostgreSQL does it.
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
        // count(*) runs int8inc, which has a port, from the initial value
        // 0, which int8in reads.
        assert!(has_implementation(&catalog, 2803));
        // percentile_disc is an ordered-set aggregate.
        assert!(!has_implementation(&catalog, 3972));
    }

    #[test]
    fn the_typmodin_function_reads_a_type_modifier() {
        // varchartypmodin: the length and the size of the header.
        assert_eq!(environment().typmod_in(2915, &["3"]).unwrap(), 7);
        let error = environment().typmod_in(2915, &["0"]).unwrap_err();
        assert_eq!(error.code, "22023");
    }
}
