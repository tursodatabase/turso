//! One call of a port: PostgreSQL's `FunctionCallInfo`.

use std::any::Any;
use std::cell::{RefCell, RefMut};

use turso_core::{Register, Result, Value};
use turso_pg_catalog::{Oid, PgProc};

use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED};
use crate::functions::session::Session;

/// `InvalidOid`.
pub(crate) const INVALID_OID: Oid = 0;

/// What the expression that calls a function tells the function:
/// PostgreSQL's `FmgrInfo.fn_expr` and `fncollation`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Site {
    /// The type of each argument of the call, which is not the type of the
    /// pg_proc row when that type is polymorphic or `"any"`. Empty when the
    /// call has no expression.
    pub(crate) arg_types: Vec<Oid>,
    /// The result type of the call, or `InvalidOid` when the call has no
    /// expression.
    pub(crate) return_type: Oid,
    /// The input collation of the call, or `InvalidOid`.
    pub(crate) collation: Oid,
    /// Whether the last argument is the array of a `VARIADIC` call.
    pub(crate) variadic: bool,
}

impl Site {
    /// A call that no expression makes and that has no collation:
    /// PostgreSQL's `DirectFunctionCall`.
    pub(crate) const DIRECT: Site = Site {
        arg_types: Vec::new(),
        return_type: INVALID_OID,
        collation: INVALID_OID,
        variadic: false,
    };

    /// A direct call with the input collation `collation`: PostgreSQL's
    /// `DirectFunctionCallColl`.
    pub(super) fn with_collation(collation: Oid) -> Site {
        Site {
            collation,
            ..Site::DIRECT
        }
    }
}

/// One column of the row that a call in FROM expects of the function:
/// an attribute of PostgreSQL's `ReturnSetInfo.expectedDesc`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResultColumn {
    /// The name of the column, which a function that returns `record` gets
    /// from the column definition list. None for another function, whose
    /// ports read the columns by their places.
    pub(crate) name: Option<String>,
    pub(crate) type_oid: Oid,
    pub(crate) typmod: i32,
}

/// The state of an aggregate whose transition type is `internal`: a value
/// of a Rust type that the transition function chooses. None before the
/// transition function has made it.
pub(crate) type Internal = Option<Box<dyn Any + Send>>;

/// The arguments of one call and what the call can see around it.
///
/// The accessors have the names of PostgreSQL's `PG_GETARG_` macros, and the
/// functions of [datum] the names of its `PG_RETURN_` macros:
///
/// ```text
/// int32 arg1 = PG_GETARG_INT32(0);    let arg1 = call.int32(0);
/// PG_RETURN_BOOL(arg1 == arg2);       Ok(datum::bool(arg1 == arg2))
/// ```
///
/// A family of ports that adds a type has the functions that read and write
/// the form of the type in its own module, and reads an argument of the type
/// from [Call::datum].
pub(crate) struct Call<'a> {
    site: &'a Site,
    session: &'a dyn Session,
    args: Args<'a>,
    internal: Option<&'a RefCell<Internal>>,
    expected_desc: Option<&'a [ResultColumn]>,
}

#[derive(Clone, Copy)]
enum Args<'a> {
    Registers(&'a [Register]),
    Values(&'a [Value]),
}

impl<'a> Call<'a> {
    /// A call of a function on `args`.
    pub(crate) fn new(site: &'a Site, session: &'a dyn Session, args: &'a [Value]) -> Self {
        Self {
            site,
            session,
            args: Args::Values(args),
            internal: None,
            expected_desc: None,
        }
    }

    /// A call of a function on the registers `args` of the engine.
    pub(crate) fn of_registers(
        site: &'a Site,
        session: &'a dyn Session,
        args: &'a [Register],
    ) -> Self {
        Self {
            site,
            session,
            args: Args::Registers(args),
            internal: None,
            expected_desc: None,
        }
    }

    /// Makes the call a call of an aggregate's transition or final function
    /// whose state is `state`. The argument of the type `internal` is then
    /// not in the arguments: [Call::datum] gives NULL for it, and the port
    /// reads the state with [Call::internal].
    pub(crate) fn in_aggregate(mut self, state: &'a RefCell<Internal>) -> Self {
        self.internal = Some(state);
        self
    }

    /// Makes the call a call in FROM that expects rows with the columns
    /// `desc` (`ReturnSetInfo.expectedDesc`).
    pub(crate) fn with_expected_desc(mut self, desc: &'a [ResultColumn]) -> Self {
        self.expected_desc = Some(desc);
        self
    }

    /// The columns of the rows that the call expects, or None when the call
    /// is not in FROM. `get_call_result_type` of a function that returns
    /// `record` reads them.
    pub(super) fn expected_desc(&self) -> Option<&'a [ResultColumn]> {
        self.expected_desc
    }

    /// The session that runs the call.
    pub(super) fn session(&self) -> &'a dyn Session {
        self.session
    }

    /// `PG_GET_COLLATION`.
    pub(super) fn collation(&self) -> Oid {
        self.site.collation
    }

    /// `get_fn_expr_argtype`: the type of argument `n` in the expression
    /// that calls the function, or `InvalidOid` when the call has no
    /// expression.
    pub(super) fn arg_type(&self, n: usize) -> Oid {
        self.site.arg_types.get(n).copied().unwrap_or(INVALID_OID)
    }

    /// `get_fn_expr_variadic`.
    pub(super) fn variadic(&self) -> bool {
        self.site.variadic
    }

    /// `AggCheckCallContext`: whether an aggregate calls the function as
    /// its transition or final function.
    pub(super) fn is_aggregate_call(&self) -> bool {
        self.internal.is_some()
    }

    /// The state of the aggregate that makes this call, or None before a
    /// transition function has made the state: the argument of the type
    /// `internal`, which is NULL in C at that time. Panics when no aggregate
    /// makes the call, or when the state has another type.
    pub(super) fn internal<T: Any>(&self) -> Option<RefMut<'a, T>> {
        let state = self
            .internal
            .expect("an aggregate calls a function with an internal state");
        RefMut::filter_map(state.borrow_mut(), |state| {
            let state = state.as_mut()?;
            Some(
                state
                    .downcast_mut::<T>()
                    .expect("the state has the type of its aggregate"),
            )
        })
        .ok()
    }

    /// The state of the aggregate that makes this call. `new` makes it when
    /// no call has made it yet.
    pub(super) fn internal_or_insert_with<T: Any + Send>(
        &self,
        new: impl FnOnce() -> T,
    ) -> RefMut<'a, T> {
        let state = self
            .internal
            .expect("an aggregate calls a function with an internal state");
        RefMut::map(state.borrow_mut(), |state| {
            state
                .get_or_insert_with(|| Box::new(new()))
                .downcast_mut::<T>()
                .expect("the state has the type of its aggregate")
        })
    }

    /// `PG_NARGS`.
    pub(super) fn nargs(&self) -> usize {
        match self.args {
            Args::Registers(args) => args.len(),
            Args::Values(args) => args.len(),
        }
    }

    /// `PG_GETARG_DATUM`.
    pub(super) fn datum(&self, n: usize) -> &'a Value {
        match self.args {
            Args::Registers(args) => args[n].get_value(),
            Args::Values(args) => &args[n],
        }
    }

    /// `PG_ARGISNULL`.
    pub(super) fn is_null(&self, n: usize) -> bool {
        matches!(self.datum(n), Value::Null)
    }

    /// `PG_GETARG_BOOL`.
    pub(super) fn bool(&self, n: usize) -> bool {
        datum::get_bool(self.datum(n))
    }

    /// `PG_GETARG_INT16`.
    pub(super) fn int16(&self, n: usize) -> i16 {
        datum::get_int16(self.datum(n))
    }

    /// `PG_GETARG_INT32`.
    pub(super) fn int32(&self, n: usize) -> i32 {
        datum::get_int32(self.datum(n))
    }

    /// `PG_GETARG_INT64`.
    pub(super) fn int64(&self, n: usize) -> i64 {
        datum::get_int64(self.datum(n))
    }

    /// `PG_GETARG_OID`.
    pub(super) fn oid(&self, n: usize) -> Oid {
        datum::get_oid(self.datum(n))
    }

    /// `PG_GETARG_CHAR`.
    pub(super) fn char(&self, n: usize) -> u8 {
        datum::get_char(self.datum(n))
    }

    /// `PG_GETARG_FLOAT4`.
    pub(super) fn float4(&self, n: usize) -> f32 {
        datum::get_float4(self.datum(n))
    }

    /// `PG_GETARG_FLOAT8`.
    pub(super) fn float8(&self, n: usize) -> f64 {
        datum::get_float8(self.datum(n))
    }

    /// `PG_GETARG_TEXT_PP`.
    pub(super) fn text(&self, n: usize) -> &'a str {
        datum::get_text(self.datum(n))
    }

    /// `PG_GETARG_CSTRING`.
    pub(super) fn cstring(&self, n: usize) -> &'a str {
        datum::get_text(self.datum(n))
    }

    /// `PG_GETARG_BYTEA_PP`.
    pub(super) fn bytea(&self, n: usize) -> &'a [u8] {
        datum::get_bytea(self.datum(n))
    }

    /// Calls the function with the pg_proc oid `function` on `args` with
    /// the input collation `collation`, in the session of this call:
    /// PostgreSQL's `OidFunctionCall1Coll` and the functions like it. A port
    /// uses it when a value's type says which function to call, such as the
    /// output function of the element type of an array. A port that always
    /// calls the same function calls the Rust function.
    pub(super) fn oid_function_call(
        &self,
        function: Oid,
        collation: Oid,
        args: &[Value],
    ) -> Result<Value> {
        oid_function_call(
            function,
            &Site::with_collation(collation),
            self.session,
            args,
        )
    }
}

/// Calls the function with the pg_proc oid `function` on `args`:
/// PostgreSQL's `OidFunctionCall`. A strict function is not called on a NULL
/// argument. Fails with SQLSTATE 0A000 when the function has no port.
pub(crate) fn oid_function_call(
    function: Oid,
    site: &Site,
    session: &dyn Session,
    args: &[Value],
) -> Result<Value> {
    let row = PgProc::by_oid(function)
        .unwrap_or_else(|| panic!("pg_proc has no built-in row {function}"));
    let Some(port) = crate::functions::implementation(function) else {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("function {} is not supported", row.proname),
        ));
    };
    run(row, port, &Call::new(site, session, args))
}

/// Runs `port` as the function of `row`. A strict function is not called on
/// a NULL argument: its result is NULL. PostgreSQL's executor decides that,
/// not the C function, so the ports do not test for it.
fn run(row: &'static PgProc, port: crate::functions::PgFunction, call: &Call<'_>) -> Result<Value> {
    if row.proisstrict && (0..call.nargs()).any(|n| call.is_null(n)) {
        return Ok(Value::Null);
    }
    port(call)
}
