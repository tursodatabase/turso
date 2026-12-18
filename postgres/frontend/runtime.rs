//! The functions that core runs for typed PostgreSQL nodes. The `*_func` and `array_ops` hooks
//! of [turso_core::dialect::DialectTyper] return the ports in `crate::functions`.
//!
//! Each function runs the port of the C function that its pg_proc row names. Example: `lower(x)`
//! runs the port of `lower`. One executor runs every aggregate, as nodeAgg.c does.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

use crate::functions::arrayfuncs::{
    accum_array_result_any, array_get_element, array_get_slice, construct_empty_array,
    construct_md_array, deconstruct_array, init_array_result_any, make_array_result_any,
    ArrayBuildStateAny, ArrayType,
};
use crate::functions::arrayutils::MAXDIM;
use crate::functions::error::SoftResult;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_DATATYPE_MISMATCH,
    ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE, ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::lsyscache::{format_type_be, NAMEOID};
use crate::functions::session::{FuncCandidate, RangeVar, Session};
use crate::functions::{
    datum, Call, Internal, PgFunction, PgRowFunction, PgSetFunction, ResultColumn, Site,
};
use crate::typing::{Oid, Typer};
use turso_core::dialect::{
    AggregateState, CallContext, CallSite, DialectAggFunc, DialectArrayOps, DialectCompareFunc,
    DialectScalarFunc, DialectTableFunc, IoCoercion, NodeOp, TableFuncRows,
};
use turso_core::{ast, Connection, IOResult, LimboError, Register, Result, Value, ValueRef};
use turso_pg_catalog::{PgAggregate, PgProc, PgType};
use turso_pg_tz::FoundZone;

use crate::catalog_session::CatalogSession;
use crate::environment::{engine_error, input_function_call, unsupported};
use crate::settings::PgSessionState;
use crate::type_catalog::PgCatalog;
use crate::typer::{session_search_path, PgTyper};

/// `internal`.
const INTERNALOID: Oid = 2281;
/// `cstring`.
const CSTRINGOID: Oid = 2275;
/// `oid`.
const OIDOID: Oid = 26;
/// `int4`.
const INT4OID: Oid = 23;

/// The connection's session, as the ports read it.
pub(crate) struct ConnectionSession<'a> {
    state: &'a PgSessionState,
    connection: &'a Connection,
    /// None outside a statement, such as when converting a client value.
    times: Option<turso_core::StatementTimes>,
    /// Built at the first lookup, because most ports do none.
    lookups: std::cell::OnceCell<CatalogSession>,
}

impl<'a> ConnectionSession<'a> {
    pub(crate) fn of(connection: &'a Connection) -> Result<Self> {
        Ok(Self {
            state: crate::session::session_state(connection)?,
            connection,
            times: None,
            lookups: std::cell::OnceCell::new(),
        })
    }

    fn of_call(context: &'a CallContext<'a>) -> Result<Self> {
        Ok(Self {
            times: Some(context.times),
            ..Self::of(context.connection)?
        })
    }

    /// The connection's clock, as a `timestamptz`.
    fn now(&self) -> i64 {
        timestamptz_of(self.connection.current_time_wall_clock())
    }

    /// Catalog lookups through the session's search path.
    fn lookups(&self) -> &CatalogSession {
        self.lookups.get_or_init(|| {
            let typer = self
                .connection
                .with_schema(turso_core::MAIN_DB_ID, |schema| {
                    crate::schema_state::schema_state(schema).map(|state| state.typer().clone())
                })
                .expect("a connection that runs a statement has the schema state of the frontend");
            CatalogSession::new(
                typer.catalog().clone(),
                crate::typer::session_search_path(self.connection),
                Some(crate::catalog::current_database_name(self.connection)),
                crate::namespace::acl::UsageCheck::Role(self.connection.current_role()),
            )
        })
    }
}

#[turso_macros::delegate(to = *self.lookups())]
impl Session for ConnectionSession<'_> {
    /// A setting as SHOW gives it, including the ones that a session cannot change.
    fn setting(&self, name: &str) -> Option<String> {
        crate::backend_functions::setting(self.connection, name)
    }

    fn time_zone(&self) -> Arc<FoundZone> {
        self.state.time_zone()
    }

    // FIXME(pg-typer-contract): outside a statement there are no `StatementTimes`, so a bound
    // parameter value 'now' reads the clock. PostgreSQL uses the start of the Bind's transaction.
    fn transaction_timestamp(&self) -> i64 {
        self.times
            .map_or_else(|| self.now(), |times| timestamptz_of(times.transaction))
    }

    fn statement_timestamp(&self) -> i64 {
        self.times
            .map_or_else(|| self.now(), |times| timestamptz_of(times.statement))
    }

    fn clock_timestamp(&self) -> i64 {
        self.now()
    }

    fn enum_type(&self, type_oid: Oid) -> Option<Arc<crate::functions::EnumType>> {
        let typer = self.typer()?;
        let searching = typer
            .typer()
            .searching(session_search_path(self.connection));
        crate::user_types::enum_type(&searching, typer.catalog().user_types(), type_oid)
    }

    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<crate::functions::EnumType>> {
        let typer = self.typer()?;
        let searching = typer
            .typer()
            .searching(session_search_path(self.connection));
        crate::user_types::enum_type_of_label(&searching, typer.catalog().user_types(), label)
    }
}

impl ConnectionSession<'_> {
    /// The schema's typer, searched with the session's search path so that type names match
    /// PostgreSQL's messages. None while the frontend's schema state is not loaded.
    fn typer(&self) -> Option<PgTyper> {
        self.connection
            .with_schema(turso_core::MAIN_DB_ID, |schema| {
                crate::schema_state::schema_state(schema).map(|state| state.typer().clone())
            })
    }
}

/// `time` as a `timestamptz`: microseconds since 2000-01-01 00:00:00 UTC.
fn timestamptz_of(time: turso_core::WallClockInstant) -> i64 {
    const POSTGRES_EPOCH_SECONDS: i64 = 946_684_800;
    (time.secs - POSTGRES_EPOCH_SECONDS) * 1_000_000 + i64::from(time.micros)
}

/// [turso_core::dialect::DialectTyper::scalar_func] for `function`.
pub(crate) fn scalar_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectScalarFunc>> {
    let oid = function.0;
    if typer.catalog().sql_function(oid).is_some() {
        // FIXME(pg-sql-functions): PostgreSQL inlines or runs an SQL function's body. Core has
        // no hook that takes the body of the chosen function.
        return Err(unsupported("a call of an SQL function is not supported"));
    }
    let row = PgProc::by_oid(oid)
        .unwrap_or_else(|| panic!("a typed node names the function {oid}, which has no row"));
    if let Some(code) = crate::backend_functions::backend_code(oid) {
        return Ok(code);
    }
    let port = crate::functions::implementation(oid).ok_or_else(|| not_supported_function(row))?;
    Ok(Arc::new(PortFunc { row, port }))
}

/// [turso_core::dialect::DialectTyper::table_func] for `function`.
/// A function that returns one value gives one row.
pub(crate) fn set_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectTableFunc>> {
    let oid = function.0;
    if typer.catalog().sql_function(oid).is_some() {
        // FIXME(pg-sql-functions): PostgreSQL inlines or runs an SQL function's body. Core has
        // no hook that takes the body of the chosen function.
        return Err(unsupported(
            "a call of an SQL function in FROM is not supported",
        ));
    }
    let row = PgProc::by_oid(oid)
        .unwrap_or_else(|| panic!("a function in FROM names the function {oid}, which has no row"));
    if !row.proretset {
        if row.prorettype == crate::functions::lsyscache::RECORDOID {
            // One row: its OUT parameters or the call's column definition list give the columns.
            if let Some(code) = crate::backend_functions::backend_row_code(oid) {
                return Ok(code);
            }
            let port = crate::functions::row_implementation(oid)
                .ok_or_else(|| not_supported_function(row))?;
            return Ok(Arc::new(RowPortCode { row, port }));
        }
        return Ok(Arc::new(OneValue(scalar_code(typer, function)?)));
    }
    let port =
        crate::functions::set_implementation(oid).ok_or_else(|| not_supported_function(row))?;
    Ok(Arc::new(SetPortCode { row, port }))
}

/// The columns that a call in FROM expects: `columns`, named by `definitions` if given.
fn expected_desc(columns: &[ast::ValueType], definitions: Option<&[String]>) -> Vec<ResultColumn> {
    if let Some(definitions) = definitions {
        assert_eq!(
            definitions.len(),
            columns.len(),
            "the column definition list gives the columns of the call"
        );
    }
    columns
        .iter()
        .enumerate()
        .map(|(i, column)| ResultColumn {
            name: definitions.map(|definitions| definitions[i].clone()),
            type_oid: column.ty.id.0,
            typmod: column.ty.modifier.0,
        })
        .collect()
}

/// A port that returns a set.
struct SetPortCode {
    row: &'static PgProc,
    port: PgSetFunction,
}

impl std::fmt::Debug for SetPortCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SetPortCode")
            .field("function", &self.row.proname)
            .finish()
    }
}

impl DialectTableFunc for SetPortCode {
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<TableFuncRows> {
        let session = ConnectionSession::of(context.connection)?;
        let site = site_of(context.site);
        let desc = expected_desc(columns, definitions);
        let rows = (self.port)(&Call::new(&site, &session, args).with_expected_desc(&desc))?;
        // A port has all its rows when it returns. It does not wait for IO.
        Ok(Box::new(rows.map(|row| row.map(IOResult::Done))))
    }
}

/// A port that returns one row.
struct RowPortCode {
    row: &'static PgProc,
    port: PgRowFunction,
}

impl std::fmt::Debug for RowPortCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowPortCode")
            .field("function", &self.row.proname)
            .finish()
    }
}

impl DialectTableFunc for RowPortCode {
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<TableFuncRows> {
        let session = ConnectionSession::of(context.connection)?;
        let site = site_of(context.site);
        let desc = expected_desc(columns, definitions);
        let call = Call::new(&site, &session, args).with_expected_desc(&desc);
        // A NULL row is one row of NULLs, as in PostgreSQL.
        let row = (self.port)(&call)?.unwrap_or_else(|| vec![Value::Null; columns.len()]);
        Ok(Box::new(std::iter::once(Ok(IOResult::Done(row)))))
    }
}

/// A function in FROM that returns one value: one row with that value.
#[derive(Debug)]
struct OneValue(Arc<dyn DialectScalarFunc>);

impl DialectTableFunc for OneValue {
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        _definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<TableFuncRows> {
        assert_eq!(
            columns.len(),
            1,
            "a function that returns one value has one column"
        );
        let args: Vec<Register> = args.iter().cloned().map(Register::Value).collect();
        let value = self.0.call(context, &args)?;
        Ok(Box::new(std::iter::once(Ok(IOResult::Done(vec![value])))))
    }
}

fn not_supported_function(row: &PgProc) -> turso_core::LimboError {
    unsupported(format!("function {} is not supported", row.proname))
}

/// A function with a port.
struct PortFunc {
    row: &'static PgProc,
    port: PgFunction,
}

impl std::fmt::Debug for PortFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortFunc")
            .field("function", &self.row.proname)
            .finish()
    }
}

impl DialectScalarFunc for PortFunc {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let session = ConnectionSession::of_call(context)?;
        let site = site_of(context.site);
        // Core already checked strictness.
        let result = (self.port)(&Call::of_registers(&site, &session, args))?;
        // FIXME(pg-stored-form): a function cast can return another type with the same Datum, such
        // as int4(smallint) for smallint to oid. int4 and oid store differently, so convert here.
        let returned = datum::int32_form(self.row.prorettype);
        let called = datum::int32_form(site.return_type);
        Ok(match (returned, called, &result) {
            (_, _, Value::Null) => result,
            (Some(returned), Some(called), _) if returned != called => {
                datum::relabel_int32(&result, called)
            }
            _ => result,
        })
    }
}

/// Converts a call site to the form that ports read.
// FIXME(pg-typer-contract): `CallSite` does not say whether the call is VARIADIC, so ports
// see every call as not VARIADIC.
fn site_of(site: &CallSite) -> Site {
    Site {
        arg_types: site.arguments.iter().map(|ty| ty.ty.id.0).collect(),
        return_type: site.result.ty.id.0,
        collation: site.input_collation.0,
        variadic: false,
    }
}

/// [turso_core::dialect::DialectTyper::compare_func]: the port of the btree comparison
/// function `function`, which returns an int4 below, at or above zero.
pub(crate) fn comparison_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectCompareFunc>> {
    let oid = function.0;
    let row = PgProc::by_oid(oid).unwrap_or_else(|| {
        panic!("a key order names the comparison function {oid}, which has no row")
    });
    assert_eq!(
        row.prorettype, INT4OID,
        "a btree comparison function returns int4"
    );
    // FIXME(pg-typer-contract): a key comparison gets no session, so it fails with 0A000 for a
    // stable function such as timestamp_cmp_timestamptz, which reads TimeZone. A
    // `DialectCompareFunc` that gets the session replaces this refusal.
    if row.provolatile != 'i' {
        return Err(unsupported(format!(
            "a comparison of keys with the function {}, which reads the session, is not supported",
            row.proname
        )));
    }
    let port = crate::functions::implementation(oid).ok_or_else(|| not_supported_function(row))?;
    Ok(Arc::new(PortComparison {
        row,
        port,
        typer: typer.clone(),
    }))
}

/// An immutable btree comparison function with a port.
struct PortComparison {
    row: &'static PgProc,
    port: PgFunction,
    /// The typer of the statement that made the function. The comparison reads its catalog,
    /// for example an enum's label order.
    typer: PgTyper,
}

impl std::fmt::Debug for PortComparison {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortComparison")
            .field("function", &self.row.proname)
            .finish()
    }
}

impl DialectCompareFunc for PortComparison {
    fn compare(
        &self,
        site: &CallSite,
        lhs: ValueRef<'_>,
        rhs: ValueRef<'_>,
    ) -> Result<std::cmp::Ordering> {
        let args = [Value::try_from(lhs)?, Value::try_from(rhs)?];
        let site = site_of(site);
        let session = ImmutableSession {
            row: self.row,
            typer: &self.typer,
        };
        let result = (self.port)(&Call::new(&site, &session, &args))?;
        Ok(datum::get_int32(&result).cmp(&0))
    }

    fn infallible(&self, site: &CallSite) -> bool {
        crate::typer::comparison_cannot_fail(ast::FunctionId(self.row.oid), site.input_collation)
    }
}

/// The session of an immutable function. Reading a setting or the clock is a bug in the port.
/// Catalog reads go to `typer`.
struct ImmutableSession<'a> {
    row: &'static PgProc,
    typer: &'a PgTyper,
}

impl Session for ImmutableSession<'_> {
    fn setting(&self, name: &str) -> Option<String> {
        panic!(
            "the immutable function {} reads the setting {name}",
            self.row.proname
        )
    }

    fn time_zone(&self) -> Arc<FoundZone> {
        panic!(
            "the immutable function {} reads the time zone",
            self.row.proname
        )
    }

    fn transaction_timestamp(&self) -> i64 {
        panic!(
            "the immutable function {} reads the start of the transaction",
            self.row.proname
        )
    }

    fn statement_timestamp(&self) -> i64 {
        panic!(
            "the immutable function {} reads the start of the statement",
            self.row.proname
        )
    }

    fn clock_timestamp(&self) -> i64 {
        panic!(
            "the immutable function {} reads the clock",
            self.row.proname
        )
    }

    // The typer's search path is only pg_catalog, so the name is qualified. The name is only for
    // the error about a missing label.
    fn enum_type(&self, type_oid: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type(
            self.typer.typer(),
            self.typer.catalog().user_types(),
            type_oid,
        )
    }

    fn enum_type_of_label(&self, label: Oid) -> Option<Arc<crate::functions::EnumType>> {
        crate::user_types::enum_type_of_label(
            self.typer.typer(),
            self.typer.catalog().user_types(),
            label,
        )
    }

    // Array comparison reads element types, and errors name types. Both read the typer's catalog.
    fn type_row(&self, typid: Oid) -> Result<Option<crate::typing::TypeRow>> {
        Ok(crate::typing::Catalog::type_by_oid(
            self.typer.catalog(),
            typid,
        ))
    }

    // FIXME(pg-search-path): PostgreSQL names the type with the session's search path, so
    // `public.mood` prints as `mood`. Key comparisons have no session here.
    fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        self.typer
            .typer()
            .type_is_visible(typid)
            .map_err(crate::environment::engine_error)
    }

    fn domain_check_constraints(&self, domain: Oid) -> Result<Vec<String>> {
        Ok(crate::user_types::domain_check_constraints(
            self.typer.catalog().user_types(),
            domain,
        ))
    }

    // No btree comparison function reads the catalog by name (reg types compare as oids), so
    // each lookup below is a bug in the port.

    fn parse_type_string(&self, _str: &str, _soft: bool) -> Result<SoftResult<(Oid, i32)>> {
        self.lookup("parseTypeString")
    }

    fn range_var_get_relid(&self, _relation: &RangeVar, _missing_ok: bool) -> Result<Oid> {
        self.lookup("RangeVarGetRelid")
    }

    fn get_rel_name(&self, _relid: Oid) -> Result<Option<String>> {
        self.lookup("get_rel_name")
    }

    fn get_rel_namespace(&self, _relid: Oid) -> Result<Oid> {
        self.lookup("get_rel_namespace")
    }

    fn get_rel_relkind(&self, _relid: Oid) -> Result<Option<char>> {
        self.lookup("get_rel_relkind")
    }

    fn get_rel_relispartition(&self, _relid: Oid) -> Result<bool> {
        self.lookup("get_rel_relispartition")
    }

    fn get_rel_persistence(&self, _relid: Oid) -> Result<char> {
        self.lookup("get_rel_persistence")
    }

    fn statistics_object_exists(&self, _statextid: Oid) -> Result<bool> {
        self.lookup("SearchSysCacheExists1(STATEXTOID)")
    }

    fn trigger_exists(&self, _trigid: Oid) -> Result<bool> {
        self.lookup("systable_beginscan(TriggerOidIndexId)")
    }

    fn relation_is_visible(&self, _relid: Oid) -> Result<bool> {
        self.lookup("RelationIsVisible")
    }

    fn get_namespace_name(&self, nspid: Oid) -> Result<Option<String>> {
        Ok(
            crate::typing::Catalog::namespace_name(self.typer.catalog(), nspid)
                .map(|name| name.into_owned()),
        )
    }

    fn funcname_get_candidates(
        &self,
        _names: &[String],
        _nargs: i32,
        _missing_ok: bool,
    ) -> Result<Vec<FuncCandidate>> {
        self.lookup("FuncnameGetCandidates")
    }

    fn function_is_visible(&self, _funcid: Oid) -> Result<bool> {
        self.lookup("FunctionIsVisible")
    }

    fn get_func_name(&self, _funcid: Oid) -> Result<Option<String>> {
        self.lookup("get_func_name")
    }

    fn get_func_namespace(&self, _funcid: Oid) -> Result<Oid> {
        self.lookup("get_func_namespace")
    }

    fn get_func_signature(&self, _funcid: Oid) -> Result<(Oid, Vec<Oid>)> {
        self.lookup("get_func_signature")
    }

    fn proc_description(&self, _funcid: Oid) -> Result<Option<crate::functions::ProcDescription>> {
        self.lookup("SearchSysCache1(PROCOID)")
    }

    fn get_namespace_oid(&self, _nspname: &str, _missing_ok: bool) -> Result<Oid> {
        self.lookup("get_namespace_oid")
    }

    fn get_role_oid(&self, _rolname: &str, _missing_ok: bool) -> Result<Oid> {
        self.lookup("get_role_oid")
    }

    fn get_user_name_from_id(&self, _roleid: Oid) -> Result<Option<String>> {
        self.lookup("GetUserNameFromId")
    }
}

impl ImmutableSession<'_> {
    /// A lookup that a key comparison never makes.
    fn lookup<T>(&self, function: &str) -> T {
        panic!(
            "the comparison function {} calls {function}",
            self.row.proname
        )
    }
}

/// [turso_core::dialect::DialectTyper::agg_func] for `function`.
pub(crate) fn aggregate_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectAggFunc>> {
    let oid = function.0;
    let row = PgProc::by_oid(oid)
        .unwrap_or_else(|| panic!("a typed node names the aggregate {oid}, which has no row"));
    let aggregate = PgAggregate::by_aggfnoid(oid)
        .unwrap_or_else(|| panic!("the aggregate {} has no row in pg_aggregate", row.proname));
    // FIXME(pg-ordered-set): an ordered-set aggregate such as `percentile_disc(0.5) WITHIN GROUP
    // (ORDER BY x)` needs its direct argument 0.5 and sorted input. Core passes only each row's
    // arguments.
    if aggregate.aggkind != 'n' {
        return Err(not_supported_function(row));
    }
    let port = |function: Oid| -> Result<(&'static PgProc, PgFunction)> {
        let function_row = PgProc::by_oid(function)
            .unwrap_or_else(|| panic!("pg_aggregate names the function {function}"));
        let port = crate::functions::implementation(function)
            .ok_or_else(|| not_supported_function(row))?;
        Ok((function_row, port))
    };
    Ok(Arc::new(PgAggregateCode {
        typer: typer.typer().clone(),
        aggregate,
        transition: port(aggregate.aggtransfn)?,
        finish: match aggregate.aggfinalfn {
            0 => None,
            function => Some(port(function)?),
        },
    }))
}

/// Runs one aggregate call, as nodeAgg.c does. Core applies DISTINCT, ORDER BY and FILTER
/// before a row gets here, as in `sum(DISTINCT x) FILTER (WHERE x > 0)`.
struct PgAggregateCode {
    /// Its catalog has the user types that a polymorphic transition type can resolve to.
    /// Example: the transition type of `max(mood_column)` is `anyenum`, which resolves to `mood`.
    typer: Typer,
    aggregate: &'static PgAggregate,
    transition: (&'static PgProc, PgFunction),
    finish: Option<(&'static PgProc, PgFunction)>,
}

impl std::fmt::Debug for PgAggregateCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgAggregateCode")
            .field("aggfnoid", &self.aggregate.aggfnoid)
            .finish()
    }
}

impl DialectAggFunc for PgAggregateCode {
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>> {
        let argument_types: Vec<Oid> = context.site.arguments.iter().map(|ty| ty.ty.id.0).collect();
        let transition_type = self
            .typer
            .resolve_aggregate_transtype(self.aggregate.aggfnoid, &argument_types)
            .map_err(engine_error)?;
        // The transition type's input function reads `agginitval`.
        let value = match self.aggregate.agginitval {
            None => Value::Null,
            Some(text) => {
                let ty = PgType::by_oid(transition_type)
                    .expect("the transition type of an aggregate is in pg_type");
                let ioparam = if ty.typelem != 0 { ty.typelem } else { ty.oid };
                let session = ConnectionSession::of_call(context)?;
                input_function_call(&session, ty.typinput, text, ioparam, -1)?
            }
        };
        let mut transition_arguments = vec![transition_type];
        transition_arguments.extend(&argument_types);
        let mut final_arguments = vec![transition_type];
        if self.aggregate.aggfinalextra {
            final_arguments.extend(&argument_types);
        }
        let collation = context.site.input_collation.0;
        Ok(Box::new(PgAggregateState {
            transition: self.transition,
            finish: self.finish,
            transition_site: Site {
                arg_types: transition_arguments,
                return_type: transition_type,
                collation,
                variadic: false,
            },
            final_site: Site {
                arg_types: final_arguments,
                return_type: context.site.result.ty.id.0,
                collation,
                variadic: false,
            },
            is_internal: transition_type == INTERNALOID,
            no_value: matches!(value, Value::Null),
            value,
            internal: Mutex::new(None),
            arguments: Vec::new(),
        }))
    }
}

/// The transition state of one aggregate call for one group.
struct PgAggregateState {
    transition: (&'static PgProc, PgFunction),
    finish: Option<(&'static PgProc, PgFunction)>,
    transition_site: Site,
    final_site: Site,
    /// The transition type is `internal`. The state is in `internal` and `value` stays NULL.
    is_internal: bool,
    value: Value,
    /// No row set the value yet: the initial value is NULL and the transition has not run.
    no_value: bool,
    /// Only the statement's thread reads it. The lock makes the state `Sync`, as core needs.
    internal: Mutex<Internal>,
    /// Kept between rows to avoid an allocation per row.
    arguments: Vec<Value>,
}

impl std::fmt::Debug for PgAggregateState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgAggregateState")
            .field("transition", &self.transition.0.proname)
            .field("value", &self.value)
            .finish()
    }
}

impl PgAggregateState {
    fn value_is_null(&self) -> bool {
        if self.is_internal {
            self.internal.lock().unwrap().is_none()
        } else {
            matches!(self.value, Value::Null)
        }
    }
}

impl PgAggregateState {
    /// Calls `port` on `self.arguments` with the `internal` state.
    fn call(&self, port: PgFunction, site: &Site, session: &dyn Session) -> Result<Value> {
        let mut internal = self.internal.lock().unwrap();
        let state = RefCell::new(internal.take());
        let result = port(&Call::new(site, session, &self.arguments).in_aggregate(&state));
        *internal = state.into_inner();
        result
    }
}

impl AggregateState for PgAggregateState {
    /// Port of `advance_transition_function` (nodeAgg.c).
    fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()> {
        let (row, port) = self.transition;
        if row.proisstrict {
            if args
                .iter()
                .any(|arg| matches!(arg.get_value(), Value::Null))
            {
                return Ok(());
            }
            if self.no_value {
                // The first non-NULL input becomes the value. CREATE AGGREGATE checks that the
                // types are binary compatible in this case.
                self.value = args[0].get_value().clone();
                self.no_value = false;
                return Ok(());
            }
            if self.value_is_null() {
                return Ok(());
            }
        }
        self.arguments.clear();
        self.arguments
            .push(std::mem::replace(&mut self.value, Value::Null));
        self.arguments
            .extend(args.iter().map(|arg| arg.get_value().clone()));
        let session = ConnectionSession::of_call(context)?;
        let value = self.call(port, &self.transition_site, &session)?;
        if !self.is_internal {
            self.value = value;
        }
        self.no_value = false;
        Ok(())
    }

    /// Port of `finalize_aggregate` (nodeAgg.c).
    fn finish(&mut self, context: &CallContext<'_>) -> Result<Value> {
        let Some((row, port)) = self.finish else {
            return Ok(std::mem::replace(&mut self.value, Value::Null));
        };
        if row.proisstrict && self.value_is_null() {
            return Ok(Value::Null);
        }
        // The extra arguments are NULL. They only carry the aggregate's argument types.
        let extra = self.final_site.arg_types.len() - 1;
        if row.proisstrict && extra > 0 {
            return Ok(Value::Null);
        }
        self.arguments.clear();
        self.arguments
            .push(std::mem::replace(&mut self.value, Value::Null));
        self.arguments.extend((0..extra).map(|_| Value::Null));
        let session = ConnectionSession::of_call(context)?;
        self.call(port, &self.final_site, &session)
    }
}

/// [turso_core::dialect::DialectTyper::scalar_func] for an operation that has no pg_proc row.
/// Example: `ARRAY[1, 2]`, `a[1]` or `current_user`.
pub(crate) fn node_code(typer: &PgTyper, node: NodeOp) -> Result<Arc<dyn DialectScalarFunc>> {
    match node {
        NodeOp::Array {
            element, multidims, ..
        } => Ok(Arc::new(ArrayConstructor {
            element: element.0,
            multidims,
        })),
        NodeOp::Subscript {
            container,
            element,
            upper,
            lower,
        } => subscript_code(typer, container, element, upper, lower),
        // FIXME(pg-rowtypes): PostgreSQL accepts `SELECT ROW(1, 'a')`. This frontend fails with
        // 0A000, because `crate::functions` has no row type, so a row has no stored form.
        NodeOp::Row { .. } => Err(unsupported("a ROW constructor is not supported")),
        NodeOp::RowNullTest { .. } => Err(unsupported("IS NULL of a row value is not supported")),
        NodeOp::SqlValue { function, ty } => {
            use ast::SqlValueFunction::*;
            match function {
                CurrentDate | CurrentTime | CurrentTimestamp | LocalTime | LocalTimestamp => {
                    Ok(Arc::new(SqlDateTime {
                        function,
                        typmod: ty.modifier.0,
                    }))
                }
                CurrentRole | CurrentUser | User | SessionUser | CurrentCatalog | CurrentSchema => {
                    Ok(Arc::new(SessionName(function)))
                }
            }
        }
        NodeOp::LimitOffsetCheck { clause: "LIMIT" } => Ok(Arc::new(RowCount {
            negative: ereport(
                ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
                "LIMIT must not be negative",
            ),
        })),
        NodeOp::LimitOffsetCheck { clause: "OFFSET" } => Ok(Arc::new(RowCount {
            negative: ereport(
                ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE,
                "OFFSET must not be negative",
            ),
        })),
        NodeOp::LimitOffsetCheck { clause } => unreachable!("{clause} has no count of rows"),
        NodeOp::Relabel { ty } => {
            let form = datum::int32_form(ty.0)
                .unwrap_or_else(|| unreachable!("type {} keeps its stored form", ty.0));
            Ok(Arc::new(Int32Relabel(form)))
        }
        NodeOp::DomainNotNull { domain } => Ok(Arc::new(DomainTest {
            typer: typer.clone(),
            domain: domain.0,
            check: None,
        })),
        NodeOp::DomainCheck { domain, constraint } => Ok(Arc::new(DomainTest {
            typer: typer.clone(),
            domain: domain.0,
            check: Some(constraint),
        })),
    }
}

/// Checks one domain constraint. Example: `SELECT 0::posint` fails with 23514 for
/// `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
#[derive(Debug)]
struct DomainTest {
    typer: PgTyper,
    domain: Oid,
    /// The CHECK constraint's name. None for NOT NULL.
    check: Option<String>,
}

impl DialectScalarFunc for DomainTest {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let value = args[0].get_value();
        let fails = match &self.check {
            None => matches!(value, Value::Null),
            // A NULL result passes, as in a table's CHECK: `SELECT NULL::posint` returns NULL.
            Some(_) => !matches!(value, Value::Null) && !datum::get_bool(value),
        };
        if !fails {
            return Ok(Value::Null);
        }
        // The message names the domain as the session's search path finds it at run time.
        let domain = self
            .typer
            .typer()
            .searching(session_search_path(context.connection))
            .format_type_be(self.domain)
            .map_err(engine_error)?;
        Err(match &self.check {
            None => ereport(
                turso_pg_catalog::errcodes::ERRCODE_NOT_NULL_VIOLATION,
                format!("domain {domain} does not allow null values"),
            ),
            Some(constraint) => ereport(
                turso_pg_catalog::errcodes::ERRCODE_CHECK_VIOLATION,
                format!("value for domain {domain} violates check constraint \"{constraint}\""),
            ),
        })
    }
}

/// [turso_core::dialect::DialectTyper::relabel_changes_stored_form]: int4 and the oid types
/// share a Datum in PostgreSQL but store differently here.
pub(crate) fn relabel_converts(ty: ast::TypeId) -> bool {
    datum::int32_form(ty.0).is_some()
}

/// A binary-coercible cast to an [datum::Int32Form] type. The argument can already have the
/// target's form, as in a cast between two oid types.
#[derive(Debug)]
struct Int32Relabel(datum::Int32Form);

impl DialectScalarFunc for Int32Relabel {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        Ok(match args[0].get_value() {
            Value::Null => Value::Null,
            value => datum::relabel_int32(value, self.0),
        })
    }
}

/// The implementation of a SubscriptingRef that reads an element or a slice.
fn subscript_code(
    typer: &PgTyper,
    container: ast::TypeId,
    element: ast::TypeId,
    upper: Vec<bool>,
    lower: Vec<bool>,
) -> Result<Arc<dyn DialectScalarFunc>> {
    let row = type_of_node(typer, container.0);
    let raw = match row.typsubscript {
        F_ARRAY_SUBSCRIPT_HANDLER => None,
        F_RAW_ARRAY_SUBSCRIPT_HANDLER if container.0 == NAMEOID => {
            // PostgreSQL refuses a slice of a fixed-length array.
            if !lower.is_empty() {
                return Err(unsupported("slices of fixed-length arrays not implemented"));
            }
            let element_row =
                PgType::by_oid(element.0).expect("the element type of name is in pg_type");
            assert!(
                row.typlen > 0 && element_row.typlen == 1,
                "a name is a fixed number of bytes"
            );
            Some(row.typlen as usize)
        }
        // FIXME(pg-subscript): PostgreSQL accepts `SELECT (point(1, 2))[0]`. This frontend fails
        // with 0A000, because the stored form of point, lseg, box and line is not an array of
        // fixed-length elements.
        F_RAW_ARRAY_SUBSCRIPT_HANDLER => {
            return Err(unsupported(format!(
                "subscripts of type {} are not supported",
                typer
                    .typer()
                    .format_type_be(container.0)
                    .map_err(engine_error)?
            )))
        }
        handler => unreachable!("the typer refuses the subscript handler {handler}"),
    };
    Ok(Arc::new(SubscriptFetch { raw, upper, lower }))
}

/// array_subscript_handler.
const F_ARRAY_SUBSCRIPT_HANDLER: Oid = 6179;
/// raw_array_subscript_handler: fixed-length types with a fixed element count, such as name.
const F_RAW_ARRAY_SUBSCRIPT_HANDLER: Oid = 6180;

/// Reads an element or a slice of an array. Port of the fetch path of arraysubs.c.
#[derive(Debug)]
struct SubscriptFetch {
    /// The byte length of a fixed-length container of single bytes (a name). None for an array.
    raw: Option<usize>,
    upper: Vec<bool>,
    /// Empty for an element.
    lower: Vec<bool>,
}

impl DialectScalarFunc for SubscriptFetch {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let container = args[0].get_value();
        if matches!(container, Value::Null) {
            return Ok(Value::Null);
        }
        // A NULL subscript makes the fetch NULL. Bounds that are not given stay 0.
        let mut given = args[1..].iter().map(|arg| arg.get_value());
        let mut read = |provided: &[bool], bounds: &mut [i32]| -> bool {
            for (bound, provided) in bounds.iter_mut().zip(provided) {
                if *provided {
                    let value = given.next().expect("an argument for each given bound");
                    if matches!(value, Value::Null) {
                        return false;
                    }
                    *bound = datum::get_int32(value);
                }
            }
            true
        };
        let mut upper_index = vec![0; self.upper.len()];
        let mut lower_index = vec![0; self.lower.len()];
        if !read(&self.upper, &mut upper_index) || !read(&self.lower, &mut lower_index) {
            return Ok(Value::Null);
        }
        if let Some(length) = self.raw {
            return Ok(raw_get_element(
                datum::get_text(container),
                length,
                &upper_index,
            ));
        }
        let array = ArrayType::from_datum(container);
        if self.lower.is_empty() {
            Ok(array_get_element(array, &upper_index).to_value())
        } else {
            array_get_slice(array, &upper_index, &lower_index, &self.upper, &self.lower)
        }
    }
}

/// array_get_element for a name: one subscript that counts from 0. Bytes after the text are 0.
fn raw_get_element(name: &str, length: usize, indx: &[i32]) -> Value {
    let [index] = indx else {
        return Value::Null;
    };
    match usize::try_from(*index) {
        Ok(index) if index < length => {
            datum::char(name.as_bytes().get(index).copied().unwrap_or(0))
        }
        _ => Value::Null,
    }
}

/// [turso_core::dialect::DialectTyper::agg_func] for `ARRAY(subquery)`.
pub(crate) fn array_sublink_code(column: ast::ValueType) -> Result<Arc<dyn DialectAggFunc>> {
    Ok(Arc::new(ArraySublink {
        input_type: column.ty.id.0,
    }))
}

/// Builds the array of an ARRAY sublink. With no rows, the array is empty.
#[derive(Debug)]
struct ArraySublink {
    input_type: Oid,
}

impl DialectAggFunc for ArraySublink {
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>> {
        let session = ConnectionSession::of_call(context)?;
        Ok(Box::new(ArraySublinkState {
            input_type: self.input_type,
            state: Some(init_array_result_any(&session, self.input_type)?),
        }))
    }
}

struct ArraySublinkState {
    input_type: Oid,
    state: Option<ArrayBuildStateAny>,
}

impl std::fmt::Debug for ArraySublinkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArraySublinkState")
            .field("input_type", &self.input_type)
            .finish_non_exhaustive()
    }
}

impl AggregateState for ArraySublinkState {
    fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()> {
        let state = self.state.take();
        assert!(state.is_some(), "the state is back after each row");
        let session = ConnectionSession::of_call(context)?;
        self.state = Some(accum_array_result_any(
            &session,
            state,
            args[0].get_value(),
            self.input_type,
        )?);
        Ok(())
    }

    fn finish(&mut self, _context: &CallContext<'_>) -> Result<Value> {
        make_array_result_any(
            self.state
                .as_ref()
                .expect("the state is back after each row"),
        )
    }
}

/// Checks one LIMIT or OFFSET count, as nodeLimit.c does.
#[derive(Debug)]
struct RowCount {
    negative: LimboError,
}

impl DialectScalarFunc for RowCount {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let count = args[0].get_value();
        if !matches!(count, Value::Null) && datum::get_int64(count) < 0 {
            return Err(self.negative.clone());
        }
        Ok(count.clone())
    }
}

/// An SQL value function that returns a session name, such as `current_user`.
#[derive(Debug)]
struct SessionName(ast::SqlValueFunction);

impl DialectScalarFunc for SessionName {
    fn call(&self, context: &CallContext<'_>, _args: &[Register]) -> Result<Value> {
        use ast::SqlValueFunction::*;
        use turso_pg_parser::role_keyword::RoleKeyword;
        let connection = context.connection;
        let name = match self.0 {
            CurrentRole | CurrentUser | User => Some(crate::catalog_functions::role_keyword_name(
                connection,
                RoleKeyword::CurrentUser,
            )?),
            SessionUser => Some(crate::catalog_functions::role_keyword_name(
                connection,
                RoleKeyword::SessionUser,
            )?),
            CurrentCatalog => Some(crate::catalog::current_database_name(connection)),
            CurrentSchema => crate::session::current_schema(connection),
            CurrentDate | CurrentTime | CurrentTimestamp | LocalTime | LocalTimestamp => {
                unreachable!("node_code gives the date and time functions SqlDateTime")
            }
        };
        Ok(name.map_or(Value::Null, datum::text))
    }
}

/// An SQL value function that reads the transaction start, such as `current_timestamp`.
#[derive(Debug)]
struct SqlDateTime {
    function: ast::SqlValueFunction,
    /// The precision of the call, or -1.
    typmod: i32,
}

impl DialectScalarFunc for SqlDateTime {
    fn call(&self, context: &CallContext<'_>, _args: &[Register]) -> Result<Value> {
        use crate::functions::{date, timestamp};
        use ast::SqlValueFunction::*;
        let session = ConnectionSession::of_call(context)?;
        Ok(match self.function {
            CurrentDate => datum::int32(date::get_sql_current_date(&session)?),
            CurrentTime => date::timetz_datum(&date::get_sql_current_time(&session, self.typmod)?),
            LocalTime => datum::int64(date::get_sql_local_time(&session, self.typmod)?),
            CurrentTimestamp => {
                let mut ts = session.transaction_timestamp();
                if self.typmod >= 0 {
                    timestamp::adjust_timestamp_for_typmod(&mut ts, self.typmod)?;
                }
                datum::int64(ts)
            }
            LocalTimestamp => {
                let zone = session.time_zone();
                let mut ts =
                    timestamp::timestamptz2timestamp(session.transaction_timestamp(), zone.zone())?;
                if self.typmod >= 0 {
                    timestamp::adjust_timestamp_for_typmod(&mut ts, self.typmod)?;
                }
                datum::int64(ts)
            }
            CurrentRole | CurrentUser | User | SessionUser | CurrentCatalog | CurrentSchema => {
                unreachable!("node_code gives the names of the session SessionName")
            }
        })
    }
}

/// The implementation of an ARRAY constructor.
#[derive(Debug)]
struct ArrayConstructor {
    element: Oid,
    /// The arguments are arrays and the result has one more dimension.
    multidims: bool,
}

impl DialectScalarFunc for ArrayConstructor {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        if !self.multidims {
            let elements: Vec<Value> = args.iter().map(|arg| arg.get_value().clone()).collect();
            let length = i32::try_from(elements.len()).expect("a statement has few arguments");
            return construct_md_array(&elements, &[length], &[1], self.element);
        }
        // The elements are arrays. The result has their dimensions after its own.
        let mut dims: Vec<i32> = Vec::new();
        let mut lower_bounds: Vec<i32> = Vec::new();
        let mut elements: Vec<Value> = Vec::new();
        let mut outer_length = 0;
        let mut first = true;
        let mut have_empty = false;
        for arg in args {
            let value = arg.get_value();
            if matches!(value, Value::Null) {
                have_empty = true;
                continue;
            }
            let array = ArrayType::from_datum(value);
            if array.elemtype() != self.element {
                let session = ConnectionSession::of_call(context)?;
                return Err(Report::new(
                    ERRCODE_DATATYPE_MISMATCH,
                    "cannot merge incompatible arrays",
                )
                .detail(format!(
                    "Array with element type {} cannot be included in ARRAY construct with \
                     element type {}.",
                    format_type_be(&session, array.elemtype())?,
                    format_type_be(&session, self.element)?
                ))
                .into());
            }
            if array.ndim() == 0 {
                have_empty = true;
                continue;
            }
            if first {
                if array.ndim() + 1 > MAXDIM {
                    return Err(ereport(
                        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                        format!(
                            "number of array dimensions ({}) exceeds the maximum allowed ({MAXDIM})",
                            array.ndim() + 1
                        ),
                    ));
                }
                dims = array.dims().to_vec();
                lower_bounds = array.lbound().to_vec();
                first = false;
            } else if dims != array.dims() || lower_bounds != array.lbound() {
                return Err(mismatched_dimensions());
            }
            elements.extend(deconstruct_array(array));
            outer_length += 1;
        }
        // All NULL or empty gives an empty array. Only some means the dimensions do not match.
        if first {
            return Ok(construct_empty_array(self.element));
        }
        if have_empty {
            return Err(mismatched_dimensions());
        }
        dims.insert(0, outer_length);
        lower_bounds.insert(0, 1);
        construct_md_array(&elements, &dims, &lower_bounds, self.element)
    }
}

fn mismatched_dimensions() -> turso_core::LimboError {
    ereport(
        ERRCODE_ARRAY_SUBSCRIPT_ERROR,
        "multidimensional arrays must have array expressions with matching dimensions",
    )
}

/// [turso_core::dialect::DialectTyper::array_ops], for ScalarArrayOp and ArrayCoerce.
pub(crate) fn array_code(
    typer: &PgTyper,
    array: ast::ValueType,
) -> Result<Arc<dyn DialectArrayOps>> {
    let row = type_of_node(typer, array.ty.id.0);
    // An array type has an element type and a variable length. `name` is not an array.
    if row.typelem == 0 || row.typlen != -1 {
        return Err(ereport(
            ERRCODE_DATATYPE_MISMATCH,
            format!(
                "type {} is not an array",
                typer
                    .typer()
                    .format_type_be(row.oid)
                    .map_err(engine_error)?
            ),
        ));
    }
    Ok(Arc::new(ArrayElements {
        catalog: typer.catalog().clone(),
        element: ast::ValueType {
            ty: ast::DialectType {
                id: ast::TypeId(row.typelem),
                modifier: array.ty.modifier,
            },
            collation: array.collation,
        },
    }))
}

/// Reads and builds the arrays of one type.
#[derive(Debug)]
struct ArrayElements {
    /// The statement's catalog, which has the result type even when a user made it.
    catalog: PgCatalog,
    element: ast::ValueType,
}

impl DialectArrayOps for ArrayElements {
    fn element(&self) -> ast::ValueType {
        self.element
    }

    fn elements(&self, _context: &CallContext<'_>, array: &Value) -> Result<Vec<Value>> {
        Ok(deconstruct_array(ArrayType::from_datum(array)))
    }

    /// Port of `array_map` (arrayfuncs.c), with elements that core converted.
    fn with_elements(
        &self,
        context: &CallContext<'_>,
        source: &Value,
        elements: Vec<Value>,
    ) -> Result<Value> {
        let result =
            crate::typing::Catalog::type_by_oid(&self.catalog, context.site.result.ty.id.0)
                .expect("the type of a typed node is in pg_type");
        let source = ArrayType::from_datum(source);
        if source.nitems() == 0 {
            return Ok(construct_empty_array(result.typelem));
        }
        construct_md_array(&elements, source.dims(), source.lbound(), result.typelem)
    }
}

/// [turso_core::dialect::DialectTyper::io_coercion]: the source's output function and the
/// target's input function.
pub(crate) fn io_coercion(typer: &PgTyper, source: ast::TypeId, target: ast::TypeId) -> IoCoercion {
    let target_row = type_of_node(typer, target.0);
    let plain = |id: Oid| ast::ValueType {
        ty: ast::DialectType {
            id: ast::TypeId(id),
            modifier: ast::TypeMod::NONE,
        },
        collation: ast::CollationId(0),
    };
    let ioparam = if target_row.typelem != 0 {
        target_row.typelem
    } else {
        target_row.oid
    };
    let input = PgProc::by_oid(target_row.typinput).expect("pg_type names an input function");
    // An input function takes the text, the element type (an enum: itself) and the typmod (-1
    // for a cast through text). A function reads only the first ones.
    let input_arguments = match input.pronargs {
        1 => Vec::new(),
        2 => vec![(ast::Datum::Integer(i64::from(ioparam)), plain(OIDOID))],
        3 => vec![
            (ast::Datum::Integer(i64::from(ioparam)), plain(OIDOID)),
            (ast::Datum::Integer(-1), plain(INT4OID)),
        ],
        count => panic!("the input function {} has {count} arguments", input.proname),
    };
    let (output, text) = output_function(typer, source);
    IoCoercion {
        output,
        text,
        input: ast::FunctionId(target_row.typinput),
        input_arguments,
    }
}

/// The output function of `ty` and its return type, cstring.
pub(crate) fn output_function(
    typer: &PgTyper,
    ty: ast::TypeId,
) -> (ast::FunctionId, ast::ValueType) {
    let row = type_of_node(typer, ty.0);
    let cstring = ast::ValueType {
        ty: ast::DialectType {
            id: ast::TypeId(CSTRINGOID),
            modifier: ast::TypeMod::NONE,
        },
        collation: ast::CollationId(0),
    };
    (ast::FunctionId(row.typoutput), cstring)
}

/// The pg_type row of a type that `typer` typed. Its catalog has user types, which the
/// generated [PgType] table lacks.
fn type_of_node(typer: &PgTyper, oid: Oid) -> crate::typing::TypeRow {
    crate::typing::Catalog::type_by_oid(typer.catalog(), oid)
        .expect("the type of a typed node is in pg_type")
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;

    const FLOAT8OID: Oid = 701;

    /// The call site of a comparison of two `ty` keys.
    fn key_site(ty: Oid) -> CallSite {
        let value_type = ast::ValueType {
            ty: ast::DialectType::plain(ast::TypeId(ty)),
            collation: ast::CollationId::NONE,
        };
        CallSite {
            function: None,
            arguments: vec![value_type, value_type],
            result: ast::ValueType {
                ty: ast::DialectType::plain(ast::TypeId(INT4OID)),
                collation: ast::CollationId::NONE,
            },
            input_collation: ast::CollationId::NONE,
        }
    }

    #[test]
    fn an_immutable_comparison_function_runs_with_no_session() {
        const BTFLOAT8CMP: Oid = 355;
        let code =
            comparison_code(PgTyper::of_no_database(), ast::FunctionId(BTFLOAT8CMP)).unwrap();
        let site = key_site(FLOAT8OID);
        let compare = |lhs: f64, rhs: f64| {
            code.compare(&site, ValueRef::from_f64(lhs), ValueRef::from_f64(rhs))
                .unwrap()
        };
        assert_eq!(compare(1.0, 2.0), Ordering::Less);
        assert_eq!(compare(f64::NAN, f64::INFINITY), Ordering::Greater);
        assert_eq!(compare(-0.0, 0.0), Ordering::Equal);
    }

    #[test]
    fn a_comparison_function_that_reads_the_session_is_refused() {
        /// Stable, because it reads TimeZone.
        const TIMESTAMP_CMP_TIMESTAMPTZ: Oid = 2526;
        let error = comparison_code(
            PgTyper::of_no_database(),
            ast::FunctionId(TIMESTAMP_CMP_TIMESTAMPTZ),
        )
        .unwrap_err();
        let LimboError::Dialect(error) = error else {
            panic!("{error:?} is not a dialect error");
        };
        assert_eq!(error.code, "0A000");
    }
}
