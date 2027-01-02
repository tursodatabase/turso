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
    ArrayBuildStateAny, ArrayElement, ArrayType,
};
use crate::functions::arrayutils::MAXDIM;
use crate::functions::error::{
    ereport, Report, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_DATATYPE_MISMATCH,
    ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_ARGUMENT_FOR_NTH_VALUE,
    ERRCODE_INVALID_ARGUMENT_FOR_NTILE, ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
    ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE, ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_base_type_and_typmod, get_type_input_info,
    get_type_io_param, lookup_rowtype_tupdesc, TypeLookup, NAMEOID, OIDOID, RECORDOID,
};
use crate::functions::pseudorandomfuncs::BackendPrng;
use crate::functions::rowtypes::{heap_form_tuple, HeapTupleHeader};
use crate::functions::session::{Attribute, CatalogLookup, Session, SessionState};
use crate::functions::{
    datum, Call, Internal, PgFunction, PgRowFunction, PgSetFunction, PortFn, ResultColumn, Site,
};
use crate::namespace::acl::UsageCheck;
use crate::typing::{Oid, TyperState};
use turso_core::dialect::{
    AggregateState, CallContext, CallSite, DialectAggFunc, DialectArrayOps, DialectCompareFunc,
    DialectScalarFunc, DialectTableFunc, DialectWindowFunc, FrameBoundPosition, IoCoercion, NodeOp,
    TableFuncRows,
};
use turso_core::function::WindowFunc;
use turso_core::{ast, Connection, IOResult, LimboError, Register, Result, Value, ValueRef};
use turso_pg_catalog::{PgAggregate, PgProc, PgType};
use turso_pg_tz::FoundZone;

use crate::catalog_session::CatalogSession;
use crate::environment::{input_function_call, unsupported};
use crate::function_catalog::{Function, NativeFunction};
use crate::settings::PgSessionState;
use crate::type_catalog::PgCatalog;
use crate::typer::{session_search_path, PgTyper};

/// `internal`.
const INTERNALOID: Oid = 2281;
/// `cstring`.
const CSTRINGOID: Oid = 2275;
/// `int4`.
const INT4OID: Oid = 23;

/// The connection's session, as the ports read it.
pub(crate) struct ConnectionSession<'a> {
    state: &'a PgSessionState,
    connection: &'a Connection,
    /// The connection that runs the CHECK constraints of domains, and the timestamps for functions
    /// such as `now()`. None in a session from [Self::of], where `check_domain_value` panics.
    statement: Option<(&'a Arc<Connection>, turso_core::StatementTimes)>,
    /// Built at the first lookup, because most ports do none.
    lookups: std::cell::OnceCell<CatalogSession>,
}

impl<'a> ConnectionSession<'a> {
    /// The session for catalog lookups. To call the input function of a user-defined type, use
    /// [Self::for_input].
    pub(crate) fn of(connection: &'a Connection) -> Result<Self> {
        Ok(Self {
            state: crate::session::session_state(connection)?,
            connection,
            statement: None,
            lookups: std::cell::OnceCell::new(),
        })
    }

    /// The session for the input or receive function of a parameter that a client binds, such as
    /// `{1,2}`.
    pub(crate) fn for_input(connection: &'a Arc<Connection>) -> Result<Self> {
        // The value and the CHECK see the same timestamp, so `VALUE <= now()` accepts 'now'.
        let times =
            turso_core::StatementTimes::new(connection.current_time_wall_clock(), connection);
        Ok(Self {
            statement: Some((connection, times)),
            ..Self::of(connection)?
        })
    }

    fn of_call(context: &'a CallContext<'a>) -> Result<Self> {
        Ok(Self {
            statement: Some((context.connection, context.times)),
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
                UsageCheck::Role(self.connection.current_role()),
            )
        })
    }
}

#[turso_macros::delegate(to = *self.lookups())]
impl TypeLookup for ConnectionSession<'_> {}

#[turso_macros::delegate(to = *self.lookups())]
impl SessionState for ConnectionSession<'_> {
    /// A setting as SHOW gives it, including the ones that a session cannot change.
    fn setting(&self, name: &str) -> Option<String> {
        crate::backend_functions::setting(self.connection, name)
    }

    fn time_zone(&self) -> Arc<FoundZone> {
        self.state.time_zone()
    }

    fn transaction_timestamp(&self) -> i64 {
        self.statement.map_or_else(
            || self.now(),
            |(_, times)| timestamptz_of(times.transaction),
        )
    }

    fn statement_timestamp(&self) -> i64 {
        self.statement
            .map_or_else(|| self.now(), |(_, times)| timestamptz_of(times.statement))
    }

    fn clock_timestamp(&self) -> i64 {
        self.now()
    }

    fn backend_prng(&self) -> &Mutex<BackendPrng> {
        self.state.prng()
    }

    fn check_domain_value(&self, domain: Oid, value: &Value) -> Result<()> {
        let Some((connection, times)) = self.statement else {
            unreachable!("catalog lookups call no input function of a domain");
        };
        check_domain_value(connection, times, domain, value)
    }
}

#[turso_macros::delegate(to = *self.lookups())]
impl CatalogLookup for ConnectionSession<'_> {
    // The columns of a table are in the schema of the engine, which the catalog of the lookups
    // does not have.
    fn relation_attributes(&self, relid: Oid) -> Result<Vec<Attribute>> {
        self.connection
            .with_schema(turso_core::MAIN_DB_ID, |schema| {
                let class = crate::classes::class_catalog(schema)
                    .and_then(|classes| classes.get_by_oid(i64::from(relid)));
                if let Some(fields) = class.and_then(|class| class.composite_fields()) {
                    return Ok(fields
                        .iter()
                        .map(crate::attributes::Attribute::lookup_attribute)
                        .collect());
                }
                let table = class.and_then(|class| {
                    let name = class.engine_name.as_deref()?;
                    schema.get_btree_table(class.relnamespace, name)
                });
                let Some(table) = table else {
                    // FIXME(pg-composite): relation_open opens a view too. The schema of the
                    // engine has the typed columns of a table only. A catalog that holds the
                    // pg_attribute rows of each relation replaces this refusal.
                    return Err(ereport(
                        ERRCODE_INTERNAL_ERROR,
                        format!("could not open relation with OID {relid}"),
                    ));
                };
                Ok(crate::attributes::table_attributes(&table)?
                    .iter()
                    .map(crate::attributes::Attribute::lookup_attribute)
                    .collect())
            })
    }

    // The names of the columns of a table are in the schema of the engine.
    fn get_attname(&self, relid: Oid, attnum: i16) -> Result<Option<String>> {
        let schema = self.connection.current_schema();
        let class = crate::classes::class_catalog(&schema)
            .and_then(|classes| classes.get_by_oid(i64::from(relid)));
        let number = crate::attributes::AttrNumber::from_stored(i64::from(attnum));
        Ok(class.zip(number).and_then(|(class, number)| {
            crate::depends::column_name(self.connection, class, number)
        }))
    }

    // The printer reads the names of the columns in the schema of the engine.
    fn deparse_trigger_qual(
        &self,
        relid: Oid,
        tgqual: &crate::node_tree::NodeTree,
        pretty: bool,
    ) -> Result<String> {
        crate::trigger_when::when_text(self.connection, i64::from(relid), tgqual, pretty)
    }

    fn record_type_attributes(&self, typmod: i32) -> Option<Arc<[Attribute]>> {
        self.state.record_type_attributes(typmod)
    }
}

/// Runs the CHECK constraints of `domain` on `value`, and fails if one is false.
/// Example: for `'{1,2}'::posint[]`, this function is called with 1, then with 2.
/// `times` gives the value of `now()` in a constraint such as `VALUE <= now()`.
pub(crate) fn check_domain_value(
    connection: &Arc<Connection>,
    times: turso_core::StatementTimes,
    domain: Oid,
    value: &Value,
) -> Result<()> {
    // The cast below fails for each built-in domain that has a CHECK. The constraints of these
    // domains are `VALUE >= 0` and `VALUE = ANY (..)`. For a NULL they give NULL, and a CHECK that
    // gives NULL passes.
    if PgType::by_oid(domain).is_some() && matches!(value, Value::Null) {
        return Ok(());
    }
    let state = crate::session::session_state(connection)?;
    // FIXME(pg-fmgr-sql): a CHECK can recurse infinitely. Example: the CHECK calls `f`, and CREATE
    // OR REPLACE later changes `f` to cast to the same domain. PostgreSQL fails with 54001 at
    // max_stack_depth. tursopg fails with 0A000 at the first recursive call.
    let checked = state.check_domain(domain, || {
        let cast = state.domain_cast(connection, domain, || {
            connection.prepare_expression(&cast_to_domain(connection, domain)?)
        })?;
        cast.run(connection, value.clone(), times)
    });
    checked.ok_or_else(|| {
        unsupported("a check of a domain that reads a value of the same domain is not supported")
    })??;
    Ok(())
}

/// Builds the expression `$1::domain`. `$1` has the base type of the domain, such as `int` for
/// `posint`.
fn cast_to_domain(connection: &Connection, domain: Oid) -> Result<ast::Expr> {
    let session = ConnectionSession::of(connection)?;
    let (base_type, typmod) = get_base_type_and_typmod(&session, domain, -1)?;
    let collation = existing_type_row(&session, base_type)?.typcollation;
    let value = ast::Expr::Typed(Box::new(ast::Typed::Param {
        parameter: ast::Parameter {
            index: std::num::NonZeroU32::MIN,
            kind: ast::ParameterKind::Numbered,
        },
        ty: ast::DialectType {
            id: ast::TypeId(base_type),
            modifier: ast::TypeMod(typmod),
        },
        collation: ast::CollationId(collation),
        untyped_use: None,
    }));
    Ok(ast::Expr::Typed(Box::new(ast::Typed::CoerceToDomain {
        arg: value,
        ty: ast::TypeId(domain),
        collation: ast::CollationId(collation),
        format: ast::CoercionForm::ImplicitCast,
    })))
}

/// `time` as a `timestamptz`: microseconds since 2000-01-01 00:00:00 UTC.
pub(crate) fn timestamptz_of(time: turso_core::WallClockInstant) -> i64 {
    const POSTGRES_EPOCH_SECONDS: i64 = 946_684_800;
    (time.secs - POSTGRES_EPOCH_SECONDS) * 1_000_000 + i64::from(time.micros)
}

/// What runs a pg_proc row.
pub(crate) enum Code {
    /// A user SQL function, or a built-in function whose body is SQL. Name binding inlines the
    /// body ([crate::function_body::sql_body]).
    Sql,
    /// A normal or ordered-set aggregate whose transition function, final function and initial
    /// value have ports. The generic aggregate executor runs it.
    Aggregate {
        row: &'static PgProc,
        aggregate: &'static PgAggregate,
        transition: (&'static PgProc, PgFunction),
        finish: Option<(&'static PgProc, PgFunction)>,
    },
    /// A function with a port of the kind that its row returns.
    Port(&'static PgProc, PortFn),
    /// A window function that the engine runs.
    Window(&'static PgProc, WindowFunc),
}

/// The code of the pg_proc row `function`, or the 0A000 error of a function that cannot run.
pub(crate) fn code_of(catalog: &PgCatalog, function: Oid) -> Result<Code> {
    match catalog.function(function) {
        Some(Function::Sql(_)) => return Ok(Code::Sql),
        Some(Function::Native(native)) => return native_code_of(native),
        None => {}
    }
    if crate::function_body::has_sql_source(function) {
        return Ok(Code::Sql);
    }
    let Some(row) = PgProc::by_oid(function) else {
        return Err(unsupported(format!("function {function} is not supported")));
    };
    match row.prokind {
        'a' => aggregate_code_of(row),
        'w' => match crate::functions::window_function(row) {
            Some(window) => Ok(Code::Window(row, window)),
            None => Err(not_supported_function(row)),
        },
        _ => match crate::functions::port(function) {
            Some(port) if port_fits(row, &port) => Ok(Code::Port(row, port)),
            _ => Err(not_supported_function(row)),
        },
    }
}

/// [code_of] for a function that an extension made. The code is the port that this build has
/// for the member of the registry that the stored row matches.
fn native_code_of(function: &NativeFunction) -> Result<Code> {
    let Some(row) = function.code else {
        return Err(unsupported(format!(
            "function {} is not available in this build",
            function.name
        )));
    };
    match crate::functions::port_of_symbol(row.prosrc) {
        Some(port) if port_fits(row, &port) => Ok(Code::Port(row, port)),
        _ => Err(not_supported_function(row)),
    }
}

/// Whether the port is of the kind that `row` returns.
fn port_fits(row: &PgProc, port: &PortFn) -> bool {
    let returns_record = row.prorettype == crate::functions::lsyscache::RECORDOID;
    // Core runs a set-returning function in FROM, and name binding refuses it elsewhere.
    // A one-row function runs in FROM, where its columns are the scan's columns.
    match port {
        PortFn::Set(_) => row.proretset,
        PortFn::Row(_) | PortFn::BackendRow(_) => !row.proretset && returns_record,
        // `record_in` is a scalar that returns a record. A record that comes from OUT arguments
        // is a row.
        PortFn::Scalar(_) => !row.proretset && (!returns_record || row.proargmodes.is_none()),
        PortFn::Backend(_) | PortFn::Sequence(_) => !row.proretset && !returns_record,
    }
}

/// [code_of] for the aggregate `row`.
fn aggregate_code_of(row: &'static PgProc) -> Result<Code> {
    let Some(aggregate) = PgAggregate::by_aggfnoid(row.oid) else {
        return Err(not_supported_function(row));
    };
    // FIXME(pg-ordered-set): a hypothetical-set aggregate such as `rank(3) WITHIN GROUP (ORDER BY
    // x)` returns the place that its direct arguments would have among the sorted rows. To find
    // that place, the final function must compare the arguments with each row in the order of the
    // sort keys, and core does not pass it DESC and NULLS FIRST. A call site that holds the sort
    // clause, and ports of the final functions, would replace this.
    if aggregate.aggkind == 'h' {
        return Err(not_supported_function(row));
    }
    let port = |function: Oid| -> Result<(&'static PgProc, PgFunction)> {
        let function_row = PgProc::by_oid(function)
            .unwrap_or_else(|| panic!("pg_aggregate names the function {function}"));
        let port = crate::functions::implementation(function)
            .ok_or_else(|| not_supported_function(row))?;
        Ok((function_row, port))
    };
    let transition = port(aggregate.aggtransfn)?;
    let finish = match aggregate.aggfinalfn {
        0 => None,
        function => Some(port(function)?),
    };
    // The transition type's input function reads the initial value.
    let initial_value_is_read = aggregate.agginitval.is_none()
        || PgType::by_oid(aggregate.aggtranstype)
            .is_some_and(|ty| crate::functions::implementation(ty.typinput).is_some());
    if !initial_value_is_read {
        return Err(not_supported_function(row));
    }
    Ok(Code::Aggregate {
        row,
        aggregate,
        transition,
        finish,
    })
}

/// [turso_core::dialect::DialectTyper::scalar_func] for `function`.
pub(crate) fn scalar_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectScalarFunc>> {
    match code_of(typer.catalog(), function.0)? {
        Code::Port(row, PortFn::Scalar(port)) => Ok(Arc::new(PortFunc { row, port })),
        Code::Port(_, PortFn::Backend(function)) => Ok(Arc::new(BackendFunc(function))),
        // FIXME(pg-sql-functions): PostgreSQL inlines or runs an SQL function's body. Core has
        // no hook that takes the body of the chosen function.
        Code::Sql => Err(unsupported("a call of an SQL function is not supported")),
        Code::Port(row, _) | Code::Window(row, _) | Code::Aggregate { row, .. } => {
            Err(not_supported_function(row))
        }
    }
}

/// [turso_core::dialect::DialectTyper::table_func] for `function`.
/// A function that returns one value gives one row.
pub(crate) fn set_code(
    typer: &PgTyper,
    function: ast::FunctionId,
) -> Result<Arc<dyn DialectTableFunc>> {
    match code_of(typer.catalog(), function.0)? {
        Code::Port(row, PortFn::Set(port)) => Ok(Arc::new(SetPortCode { row, port })),
        // One row: its OUT parameters or the call's column definition list give the columns.
        Code::Port(row, PortFn::Row(port)) => Ok(Arc::new(RowPortCode { row, port })),
        Code::Port(_, PortFn::BackendRow(function)) => Ok(Arc::new(BackendRowFunc(function))),
        Code::Port(row, PortFn::Scalar(port)) => {
            Ok(Arc::new(OneValue(Arc::new(PortFunc { row, port }))))
        }
        Code::Port(_, PortFn::Backend(function)) => {
            Ok(Arc::new(OneValue(Arc::new(BackendFunc(function)))))
        }
        // FIXME(pg-sql-functions): PostgreSQL inlines or runs an SQL function's body. Core has
        // no hook that takes the body of the chosen function.
        Code::Sql => Err(unsupported(
            "a call of an SQL function in FROM is not supported",
        )),
        Code::Port(row, PortFn::Sequence(_))
        | Code::Window(row, _)
        | Code::Aggregate { row, .. } => Err(not_supported_function(row)),
    }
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
        let session = ConnectionSession::of_call(context)?;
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
        let session = ConnectionSession::of_call(context)?;
        let site = site_of(context.site);
        let desc = expected_desc(columns, definitions);
        let call = Call::new(&site, &session, args).with_expected_desc(&desc);
        // A NULL row is one row of NULLs, as in PostgreSQL.
        let row = (self.port)(&call)?.unwrap_or_else(|| vec![Value::Null; columns.len()]);
        Ok(Box::new(std::iter::once(Ok(IOResult::Done(row)))))
    }
}

/// A function of [crate::backend_functions] that returns one row.
struct BackendRowFunc(crate::functions::BackendRowFunction);

impl std::fmt::Debug for BackendRowFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BackendRowFunc")
    }
}

impl DialectTableFunc for BackendRowFunc {
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        _definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<TableFuncRows> {
        (self.0)(context, columns, args)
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
        // A function cast can return another type with the same Datum, such as int4(smallint)
        // for smallint to oid.
        Ok(datum::relabel(&result, site.return_type))
    }
}

/// A function of [crate::backend_functions] that returns one value.
struct BackendFunc(crate::functions::BackendFunction);

impl std::fmt::Debug for BackendFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BackendFunc")
    }
}

impl DialectScalarFunc for BackendFunc {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        (self.0)(context.connection, args)
    }
}

/// Converts a call site to the form that ports read.
// FIXME(pg-typer-hooks): `CallSite` does not say whether the call is VARIADIC, so ports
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
    // FIXME(pg-typer-hooks): a key comparison gets no session, so it fails with 0A000 for a
    // stable function such as timestamp_cmp_timestamptz, which reads TimeZone. A
    // `DialectCompareFunc` that gets the session replaces this refusal.
    if row.provolatile != 'i' {
        return Err(unsupported(format!(
            "a comparison of keys with the function {}, which reads the session, is not supported",
            row.proname
        )));
    }
    let port = crate::functions::implementation(oid).ok_or_else(|| not_supported_function(row))?;
    // FIXME(pg-search-path): PostgreSQL names a type in a message with the session's search
    // path, so `public.mood` prints as `mood`. A key comparison has no session, so it uses the
    // typer's path, which is only pg_catalog.
    let lookups = CatalogSession::new(
        typer.catalog().clone(),
        typer.typer().search_path().clone(),
        None,
        UsageCheck::Nobody,
    );
    Ok(Arc::new(PortComparison {
        port,
        session: ImmutableSession { row, lookups },
    }))
}

/// An immutable btree comparison function with a port.
struct PortComparison {
    port: PgFunction,
    session: ImmutableSession,
}

impl std::fmt::Debug for PortComparison {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortComparison")
            .field("function", &self.session.row.proname)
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
        let result = (self.port)(&Call::new(&site, &self.session, &args))?;
        Ok(datum::get_int32(&result).cmp(&0))
    }

    fn infallible(&self, site: &CallSite) -> bool {
        crate::typer::comparison_cannot_fail(
            &self.session,
            ast::FunctionId(self.session.row.oid),
            site.arguments[0].ty.id.0,
            site.input_collation,
        )
    }
}

/// The session of an immutable function. Reading a setting or the clock is a bug in the port.
/// Catalog reads go to the catalog of the statement that made the function, for example for an
/// enum's label order.
struct ImmutableSession {
    row: &'static PgProc,
    lookups: CatalogSession,
}

#[turso_macros::delegate(to = self.lookups)]
impl TypeLookup for ImmutableSession {}

impl SessionState for ImmutableSession {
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

    fn backend_prng(&self) -> &Mutex<BackendPrng> {
        panic!(
            "the immutable function {} reads the random generator",
            self.row.proname
        )
    }

    fn check_domain_value(&self, domain: Oid, _value: &Value) -> Result<()> {
        panic!(
            "the comparison function {} reads a value of the domain {domain}",
            self.row.proname
        )
    }
}

#[turso_macros::delegate(to = self.lookups)]
impl CatalogLookup for ImmutableSession {}

/// [turso_core::dialect::DialectTyper::agg_func] for `function`. `moving` is true for a window
/// frame whose start moves.
pub(crate) fn aggregate_code(
    typer: &PgTyper,
    function: ast::FunctionId,
    moving: bool,
) -> Result<Arc<dyn DialectAggFunc>> {
    match code_of(typer.catalog(), function.0)? {
        Code::Aggregate {
            aggregate,
            transition,
            finish,
            ..
        } => {
            let moving_parts = moving.then(|| AggregateParts::moving(aggregate)).flatten();
            Ok(Arc::new(PgAggregateCode {
                typer: typer.typer().clone(),
                aggregate,
                parts: moving_parts.unwrap_or(AggregateParts {
                    transition,
                    inverse: None,
                    finish,
                    transition_type: aggregate.aggtranstype,
                    initial_value: aggregate.agginitval,
                    final_extra: aggregate.aggfinalextra,
                    final_modify: aggregate.aggfinalmodify,
                }),
            }))
        }
        Code::Sql | Code::Port(..) | Code::Window(..) => {
            panic!(
                "a typed node names the aggregate {}, which is not one",
                function.0
            )
        }
    }
}

/// [turso_core::dialect::DialectTyper::window_func] for `function`.
pub(crate) fn window_func(typer: &PgTyper, function: ast::FunctionId) -> Result<DialectWindowFunc> {
    match code_of(typer.catalog(), function.0)? {
        Code::Window(row, func) => Ok(DialectWindowFunc {
            func,
            // With a support function, as rank() has, the planner throws the frame away before
            // anything checks it (`optimize_window_clauses`). lag and lead have none.
            checks_ignored_frame: row.prosupport == 0,
        }),
        Code::Sql | Code::Port(..) | Code::Aggregate { .. } => panic!(
            "a typed node names the window function {}, which is not one",
            function.0
        ),
    }
}

/// Runs one aggregate call, as nodeAgg.c does. Core applies DISTINCT, ORDER BY and FILTER
/// before a row gets here, as in `sum(DISTINCT x) FILTER (WHERE x > 0)`.
struct PgAggregateCode {
    /// Its catalog has the user types that a polymorphic transition type can resolve to.
    /// Example: the transition type of `max(mood_column)` is `anyenum`, which resolves to `mood`.
    typer: TyperState,
    aggregate: &'static PgAggregate,
    parts: AggregateParts,
}

/// The functions and the state type that run an aggregate. Some aggregates have a second set for a
/// window frame whose start moves (moving-aggregate mode). Example: `sum(int4)` normally keeps a
/// bigint, and in such a frame it keeps the count and the sum, as in `{2,10}`.
struct AggregateParts {
    transition: (&'static PgProc, PgFunction),
    /// The inverse transition function, which takes a row out. Only in the second set.
    inverse: Option<(&'static PgProc, PgFunction)>,
    finish: Option<(&'static PgProc, PgFunction)>,
    transition_type: Oid,
    initial_value: Option<&'static str>,
    /// See aggfinalextra and aggfinalmodify in pg_aggregate.
    final_extra: bool,
    final_modify: char,
}

impl AggregateParts {
    /// The second set of `aggregate`. None when it has no such set.
    fn moving(aggregate: &'static PgAggregate) -> Option<Self> {
        if aggregate.aggminvtransfn == 0 {
            return None;
        }
        let port = |function: Oid| {
            let row = PgProc::by_oid(function)
                .unwrap_or_else(|| panic!("pg_aggregate names the function {function}"));
            let port = crate::functions::implementation(function)
                .unwrap_or_else(|| panic!("{} has no port", row.proname));
            (row, port)
        };
        let transition = port(aggregate.aggmtransfn);
        let inverse = port(aggregate.aggminvtransfn);
        assert_eq!(
            transition.0.proisstrict, inverse.0.proisstrict,
            "strictness of aggregate's forward and inverse transition functions must match"
        );
        Some(Self {
            transition,
            inverse: Some(inverse),
            finish: (aggregate.aggmfinalfn != 0).then(|| port(aggregate.aggmfinalfn)),
            transition_type: aggregate.aggmtranstype,
            initial_value: aggregate.aggminitval,
            final_extra: aggregate.aggmfinalextra,
            final_modify: aggregate.aggmfinalmodify,
        })
    }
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
        let transition_type = self.typer.resolve_aggregate_transtype(
            self.aggregate.aggfnoid,
            self.parts.transition_type,
            &argument_types,
        )?;
        // The transition type's input function reads `agginitval`.
        let value = match self.parts.initial_value {
            None => Value::Null,
            Some(text) => {
                let session = ConnectionSession::of_call(context)?;
                let (typinput, ioparam) = get_type_input_info(&session, transition_type)?;
                input_function_call(&session, typinput, Some(text), ioparam, -1)?
            }
        };
        // An ordered-set aggregate's direct arguments come first. The transition function gets
        // the sorted arguments. The final function gets the direct arguments, or all arguments
        // when aggfinalextra is true. Example: `percentile_disc(0.5) WITHIN GROUP (ORDER BY x)`.
        let direct = usize::try_from(self.aggregate.aggnumdirectargs)
            .expect("aggnumdirectargs is not negative");
        let mut transition_arguments = vec![transition_type];
        transition_arguments.extend(&argument_types[direct..]);
        let mut final_arguments = vec![transition_type];
        if self.parts.final_extra {
            final_arguments.extend(&argument_types);
        } else {
            final_arguments.extend(&argument_types[..direct]);
        }
        let collation = context.site.input_collation.0;
        Ok(Box::new(PgAggregateState {
            transition: self.parts.transition,
            inverse: self.parts.inverse,
            finish: self.parts.finish,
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
            final_reads_only: self.parts.final_modify == 'r',
            initial_value: value.clone(),
            value,
            rows: 0,
            internal: Mutex::new(None),
            arguments: Vec::new(),
        }))
    }

    fn removes_rows(&self) -> bool {
        self.parts.inverse.is_some()
    }
}

/// The transition state of one aggregate call for one group.
struct PgAggregateState {
    transition: (&'static PgProc, PgFunction),
    inverse: Option<(&'static PgProc, PgFunction)>,
    finish: Option<(&'static PgProc, PgFunction)>,
    transition_site: Site,
    final_site: Site,
    /// The transition type is `internal`. The state is in `internal` and `value` stays NULL.
    is_internal: bool,
    /// True when the final function does not change the state (aggfinalmodify `r`).
    final_reads_only: bool,
    initial_value: Value,
    value: Value,
    /// How many rows are in the value (transValueCount). A strict transition function skips a row
    /// with a NULL argument, and that row does not count.
    rows: u64,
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
    /// Calls `port`, the transition function or its inverse, on the state and the row `args`.
    fn transition(
        &mut self,
        context: &CallContext<'_>,
        port: PgFunction,
        args: &[Register],
    ) -> Result<Value> {
        self.arguments.clear();
        self.arguments
            .push(std::mem::replace(&mut self.value, Value::Null));
        self.arguments
            .extend(args.iter().map(|arg| arg.get_value().clone()));
        let session = ConnectionSession::of_call(context)?;
        self.call(port, &self.transition_site, &session)
    }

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
            if self.rows == 0 && self.value_is_null() {
                // The first non-NULL input becomes the value. CREATE AGGREGATE checks that the
                // types are binary compatible in this case.
                self.value = args[0].get_value().clone();
                self.rows = 1;
                return Ok(());
            }
            if self.value_is_null() {
                return Ok(());
            }
        }
        let value = self.transition(context, port, args)?;
        if !self.is_internal {
            self.value = value;
        }
        assert!(
            self.inverse.is_none() || !self.value_is_null(),
            "moving-aggregate transition function must not return null"
        );
        self.rows += 1;
        Ok(())
    }

    /// Port of `advance_windowaggregate_base` (nodeWindowAgg.c).
    fn remove(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<bool> {
        let (row, port) = self
            .inverse
            .expect("core takes a row out only when there is an inverse function");
        let any_null = args
            .iter()
            .any(|arg| matches!(arg.get_value(), Value::Null));
        if row.proisstrict && any_null {
            return Ok(true);
        }
        assert!(self.rows > 0, "there is a row to take out");
        assert!(
            !self.value_is_null(),
            "aggregate transition value is NULL before inverse transition"
        );
        if self.rows == 1 {
            // This is the last row. The state must be as new, which can be NULL, and the inverse
            // function never gives that. `sum(x)` of no rows is NULL, not 0.
            self.value = self.initial_value.clone();
            *self.internal.get_mut().unwrap() = None;
            self.rows = 0;
            return Ok(true);
        }
        let value = self.transition(context, port, args)?;
        // NULL means that the function cannot take the row out. An internal state stays in
        // `internal`, and the function gives any other value for it.
        if matches!(value, Value::Null) {
            return Ok(false);
        }
        if !self.is_internal {
            self.value = value;
        }
        self.rows -= 1;
        Ok(true)
    }

    /// Port of `finalize_aggregate` (nodeAgg.c).
    fn finish(&mut self, context: &CallContext<'_>, direct_args: &[Register]) -> Result<Value> {
        self.final_value(context, direct_args, false)
    }

    /// Port of `finalize_windowaggregate` (nodeWindowAgg.c). Keeps the state, because the next
    /// row needs it.
    fn value(&mut self, context: &CallContext<'_>) -> Result<Value> {
        // FIXME(pg-moving-aggregate): some final functions change the state. Then PostgreSQL uses
        // the moving-aggregate functions or gives an error. We cannot get here: no normal built-in
        // aggregate does that, and we do not have CREATE AGGREGATE.
        assert!(
            self.final_reads_only,
            "the final function of an aggregate with an OVER clause only reads the state"
        );
        self.final_value(context, &[], true)
    }
}

impl PgAggregateState {
    /// Runs the final function. `keep` says if we still need the state after it.
    fn final_value(
        &mut self,
        context: &CallContext<'_>,
        direct_args: &[Register],
        keep: bool,
    ) -> Result<Value> {
        let transition_value = |state: &mut Self| {
            if keep {
                state.value.clone()
            } else {
                std::mem::replace(&mut state.value, Value::Null)
            }
        };
        let Some((row, port)) = self.finish else {
            return Ok(transition_value(self));
        };
        // The final function gets the direct arguments after the transition value, then NULL for
        // each other argument, which only passes its type.
        let extra = self.final_site.arg_types.len() - 1 - direct_args.len();
        let any_null = self.value_is_null()
            || extra > 0
            || direct_args
                .iter()
                .any(|arg| matches!(arg.get_value(), Value::Null));
        if row.proisstrict && any_null {
            return Ok(Value::Null);
        }
        self.arguments.clear();
        let value = transition_value(self);
        self.arguments.push(value);
        self.arguments
            .extend(direct_args.iter().map(|arg| arg.get_value().clone()));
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
        // FIXME(pg-composite): transformRowExpr names the fields of `ROW(1, 'a')` f1 and f2 and
        // keeps the names in the node. A typed node of a ROW constructor with the names of its
        // fields replaces this refusal.
        NodeOp::Row { ty, colnames: None } if ty.0 == RECORDOID => {
            Err(unsupported("a ROW constructor is not supported"))
        }
        NodeOp::Row { ty, colnames } => Ok(Arc::new(RowConstructor { ty: ty.0, colnames })),
        NodeOp::RowNullTest { is_null } => Ok(Arc::new(RowNullTest { is_null })),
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
            least: 0,
            too_small: ereport(
                ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
                "LIMIT must not be negative",
            ),
        })),
        NodeOp::LimitOffsetCheck { clause: "OFFSET" } => Ok(Arc::new(RowCount {
            least: 0,
            too_small: ereport(
                ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE,
                "OFFSET must not be negative",
            ),
        })),
        NodeOp::LimitOffsetCheck { clause } => unreachable!("{clause} has no count of rows"),
        NodeOp::NthValueCount => Ok(Arc::new(RowCount {
            least: 1,
            too_small: ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_NTH_VALUE,
                "argument of nth_value must be greater than zero",
            ),
        })),
        NodeOp::Ntile => Ok(Arc::new(Ntile)),
        NodeOp::FrameOffset { mode, bound } => Ok(Arc::new(FrameOffset { mode, bound })),
        NodeOp::RangeBound {
            bound,
            preceding,
            order,
            nulls,
            key,
            offset,
        } => {
            let descending = order == ast::SortOrder::Desc;
            let function = typer.typer().in_range_function(key.0, offset.0)?;
            Ok(Arc::new(RangeBound {
                bound,
                // The two flags that in_range takes. PRECEDING means subtract the offset. The
                // start wants rows that are not smaller, and the end wants rows that are not
                // larger. DESC turns both around. From update_frameheadpos and
                // update_frametailpos.
                sub: preceding != descending,
                less: (bound == FrameBoundPosition::End) != descending,
                // The default is NULLS LAST for ASC and NULLS FIRST for DESC.
                nulls_first: nulls.map_or(descending, |nulls| nulls == ast::NullsOrder::First),
                in_range: scalar_code(typer, ast::FunctionId(function))?,
            }))
        }
        NodeOp::Relabel { ty } => Ok(Arc::new(Int32Relabel(ty.0))),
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
        let typer = self
            .typer
            .typer()
            .searching(session_search_path(context.connection));
        let domain = format_type_be(&typer, self.domain)?;
        Err(match &self.check {
            None => ereport(
                turso_pg_parser::errcodes::ERRCODE_NOT_NULL_VIOLATION,
                format!("domain {domain} does not allow null values"),
            ),
            Some(constraint) => ereport(
                turso_pg_parser::errcodes::ERRCODE_CHECK_VIOLATION,
                format!("value for domain {domain} violates check constraint \"{constraint}\""),
            ),
        })
    }
}

/// A binary-coercible cast to int4 or an oid type, whose stored forms differ ([datum::relabel]).
#[derive(Debug)]
struct Int32Relabel(Oid);

impl DialectScalarFunc for Int32Relabel {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        Ok(datum::relabel(args[0].get_value(), self.0))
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
                format_type_be(typer.typer(), container.0)?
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

    fn removes_rows(&self) -> bool {
        false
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

    fn remove(&mut self, _context: &CallContext<'_>, _args: &[Register]) -> Result<bool> {
        unreachable!("an ARRAY sublink has no window")
    }

    fn finish(&mut self, context: &CallContext<'_>, _direct_args: &[Register]) -> Result<Value> {
        self.value(context)
    }

    fn value(&mut self, _context: &CallContext<'_>) -> Result<Value> {
        make_array_result_any(
            self.state
                .as_ref()
                .expect("the state is back after each row"),
        )
    }
}

/// Checks one LIMIT or OFFSET count, as nodeLimit.c does, or the n of `nth_value(x, n)`.
#[derive(Debug)]
struct RowCount {
    least: i64,
    /// The error of a count below `least`.
    too_small: LimboError,
}

impl DialectScalarFunc for RowCount {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let count = args[0].get_value();
        if !matches!(count, Value::Null) && datum::get_int64(count) < self.least {
            return Err(self.too_small.clone());
        }
        Ok(count.clone())
    }
}

/// `window_ntile` (windowfuncs.c). The C function counts the rows of each bucket. This one gets the
/// position of the row and computes the bucket from it.
#[derive(Debug)]
struct Ntile;

impl DialectScalarFunc for Ntile {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let [buckets, rows, position] = args else {
            unreachable!("the engine gives n, the number of rows and the position");
        };
        // The SQL standard says that ntile(NULL) is NULL.
        if matches!(buckets.get_value(), Value::Null) {
            return Ok(Value::Null);
        }
        let buckets = i64::from(datum::get_int32(buckets.get_value()));
        // The SQL standard says that 0 or less is an error.
        if buckets <= 0 {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_NTILE,
                "argument of ntile must be greater than zero",
            ));
        }
        let rows = datum::get_int64(rows.get_value());
        let position = datum::get_int64(position.get_value());
        let size = rows / buckets;
        // When the rows do not split evenly, the first buckets get one more row.
        let larger_buckets = rows % buckets;
        let rows_in_larger = larger_buckets * (size + 1);
        let bucket = if position < rows_in_larger {
            position / (size + 1)
        } else {
            larger_buckets + (position - rows_in_larger) / size
        };
        Ok(datum::int64(bucket + 1))
    }
}

/// Checks a frame offset, as `calculate_frame_offsets` does (nodeWindowAgg.c). Example: `ROWS
/// NULL PRECEDING` fails with 22004.
#[derive(Debug)]
struct FrameOffset {
    mode: ast::FrameMode,
    bound: FrameBoundPosition,
}

impl DialectScalarFunc for FrameOffset {
    fn call(&self, _context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let offset = args[0].get_value();
        let bound = match self.bound {
            FrameBoundPosition::Start => "starting",
            FrameBoundPosition::End => "ending",
        };
        if matches!(offset, Value::Null) {
            return Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                format!("frame {bound} offset must not be null"),
            ));
        }
        // in_range checks RANGE offsets, so check only ROWS and GROUPS here.
        if self.mode != ast::FrameMode::Range && datum::get_int64(offset) < 0 {
            return Err(ereport(
                ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
                format!("frame {bound} offset must not be negative"),
            ));
        }
        Ok(offset.clone())
    }
}

/// Is a row inside a RANGE bound? This is what `update_frameheadpos` and `update_frametailpos` do
/// for each row (nodeWindowAgg.c).
#[derive(Debug)]
struct RangeBound {
    bound: FrameBoundPosition,
    sub: bool,
    less: bool,
    nulls_first: bool,
    /// The in_range function for these two types.
    in_range: Arc<dyn DialectScalarFunc>,
}

impl DialectScalarFunc for RangeBound {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let [row, current, offset] = args else {
            unreachable!("the engine gives the row, the current row and the offset");
        };
        let row_is_null = matches!(row.get_value(), Value::Null);
        let current_is_null = matches!(current.get_value(), Value::Null);
        if row_is_null || current_is_null {
            // One of the values is NULL. NULLS FIRST or NULLS LAST decides which comes first.
            return Ok(datum::bool(match (self.bound, self.nulls_first) {
                (FrameBoundPosition::Start, true) => !row_is_null || current_is_null,
                (FrameBoundPosition::Start, false) => row_is_null || !current_is_null,
                (FrameBoundPosition::End, true) => row_is_null,
                (FrameBoundPosition::End, false) => current_is_null,
            }));
        }
        let arguments = [
            row.get_value().clone(),
            current.get_value().clone(),
            offset.get_value().clone(),
            datum::bool(self.sub),
            datum::bool(self.less),
        ]
        .map(Register::Value);
        self.in_range.call(context, &arguments)
    }
}

/// An SQL value function that returns a session name, such as `current_user`. As
/// `ExecEvalSQLValueFunction` does, it calls the function of pg_proc that gives the name.
#[derive(Debug)]
struct SessionName(ast::SqlValueFunction);

impl DialectScalarFunc for SessionName {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        use crate::backend_functions::{
            current_database, current_schema, current_user, session_user,
        };
        use ast::SqlValueFunction::*;
        let connection = context.connection;
        match self.0 {
            CurrentRole | CurrentUser | User => current_user(connection, args),
            SessionUser => session_user(connection, args),
            CurrentCatalog => current_database(connection, args),
            CurrentSchema => current_schema(connection, args),
            CurrentDate | CurrentTime | CurrentTimestamp | LocalTime | LocalTimestamp => {
                unreachable!("node_code gives the date and time functions SqlDateTime")
            }
        }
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

/// The implementation of a row of the composite type `ty`: ExecEvalRow and ExecEvalWholeRowVar
/// of execExprInterp.c.
#[derive(Debug)]
struct RowConstructor {
    /// The type of the row.
    ty: Oid,
    /// The names of the fields of a `record`. None for a type that a catalog has.
    colnames: Option<Vec<String>>,
}

impl DialectScalarFunc for RowConstructor {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let typmod = match &self.colnames {
            None => -1,
            // BlessTupleDesc. The session gives equal columns the same type modifier.
            Some(colnames) => {
                let columns = colnames.iter().zip(&context.site.arguments);
                let tupdesc: Vec<Attribute> = columns
                    .map(|(name, column)| Attribute {
                        attname: name.clone(),
                        atttypid: column.ty.id.0,
                        attcollation: column.collation.0,
                        atttypmod: column.ty.modifier.0,
                        attisdropped: false,
                    })
                    .collect();
                crate::session::session_state(context.connection)?
                    .assign_record_type_typmod(tupdesc)
            }
        };
        Ok(heap_form_tuple(
            self.ty,
            typmod,
            args.iter().map(Register::get_value),
        ))
    }
}

/// The implementation of `IS NULL` and `IS NOT NULL` of a row value: ExecEvalRowNullInt of
/// execExprInterp.c.
#[derive(Debug)]
struct RowNullTest {
    /// The test is `IS NULL`.
    is_null: bool,
}

impl DialectScalarFunc for RowNullTest {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
        let value = args[0].get_value();
        // NULL row variables are treated just as NULL scalar columns.
        if matches!(value, Value::Null) {
            return Ok(datum::bool(self.is_null));
        }
        let tuple = HeapTupleHeader::from_bytes(datum::get_bytea(value));
        let session = ConnectionSession::of_call(context)?;
        let tupdesc = lookup_rowtype_tupdesc(&session, tuple.type_id(), tuple.typmod())?;
        let fields = tuple.fields();
        for (att, attribute) in tupdesc.iter().enumerate() {
            // Ignore dropped columns.
            if attribute.attisdropped {
                continue;
            }
            // heap_attisnull: an attribute after the last field is NULL.
            let field_is_null = matches!(fields.get(att), None | Some(ArrayElement::Null));
            // A null field disproves IS NOT NULL, and a non-null field disproves IS NULL.
            if field_is_null != self.is_null {
                return Ok(datum::bool(false));
            }
        }
        Ok(datum::bool(true))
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
                format_type_be(typer.typer(), row.oid)?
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
    let ioparam = get_type_io_param(&target_row);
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
    use crate::error::PgError;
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
        let error = PgError::expect(&error);
        assert_eq!(error.code, "0A000");
    }
}
