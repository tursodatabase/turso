// Translated from PostgreSQL 18.4, src/backend/parser/parse_param.c. See licenses/postgres-license.md.

//! The typer and the typing state of one statement.
//!
//! [TyperState] holds what all statements share: the catalog, the environment and the search
//! path. [StatementTyperState] adds one statement's parameter types. [ParseState] is
//! PostgreSQL's `ParseState` with the hooks of parse_param.c.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::ops::Deref;
use std::sync::Arc;

use turso_ast::{CollationId, ColumnTypes, Expr, Parameter, ParameterKind, Typed};
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{format_type_be, TypeLookup, UNKNOWNOID};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{Catalog, Oid, TypeRow};
use crate::typing::env::Environment;
use crate::typing::namespace::SearchPath;
use crate::typing::nodes::{self, dialect_type, typed};
use turso_core::{LimboError, Result};

/// Types expressions by PostgreSQL's parse analysis rules.
#[derive(Clone)]
pub(crate) struct TyperState {
    pub(super) catalog: Arc<dyn Catalog>,
    pub(super) env: Arc<dyn Environment>,
    pub(super) path: SearchPath,
}

impl TyperState {
    pub(crate) fn new(
        catalog: Arc<dyn Catalog>,
        env: Arc<dyn Environment>,
        path: SearchPath,
    ) -> Self {
        Self { catalog, env, path }
    }

    /// The typer with another search path, also for a constant such as `'t'::regclass`.
    pub(crate) fn searching(&self, path: SearchPath) -> Self {
        Self {
            catalog: self.catalog.clone(),
            env: self.env.searching(&path),
            path,
        }
    }

    /// Returns the typer for one statement.
    pub(crate) fn statement(&self) -> StatementTyperState {
        StatementTyperState {
            typer: self.clone(),
            params: Params::default(),
            callers: Vec::new(),
        }
    }
}

impl TypeLookup for TyperState {
    fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>> {
        Ok(self.catalog.type_by_oid(typid))
    }

    /// Port of `TypeIsVisible`.
    fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        crate::typing::namespace::type_is_visible(&*self.catalog, &self.path, typid)
    }

    fn get_namespace_name(&self, nspid: Oid) -> Result<Option<String>> {
        Ok(self.catalog.namespace_name(nspid).map(Cow::into_owned))
    }
}

/// The parameter types of a statement (`VarParamState`). 0 means unused, and
/// `unknown` means no use has typed it yet.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Params {
    pub(super) types: Vec<Oid>,
    /// The uses of parameters that have no type. Maps the `untyped_use` of a [Typed::Param] to the
    /// number of the parameter. Example: `$1` in `$1 IS NULL`.
    untyped_uses: BTreeMap<NonZeroU32, usize>,
    /// The number of untyped uses so far, including those that have a type now.
    untyped_use_count: u32,
}

impl Params {
    /// Adds a use of parameter `paramno`, which has no type yet. Returns the ID of the use.
    fn add_untyped_use(&mut self, paramno: usize) -> NonZeroU32 {
        self.untyped_use_count += 1;
        let number = NonZeroU32::new(self.untyped_use_count).expect("the count is not 0");
        self.untyped_uses.insert(number, paramno);
        number
    }

    /// Removes a use that now has a type. Does nothing if it was already removed, because copies of a
    /// node have the same number.
    pub(super) fn remove_untyped_use(&mut self, number: Option<NonZeroU32>) {
        if let Some(number) = number {
            self.untyped_uses.remove(&number);
        }
    }

    /// Returns a parameter that has no type in one use and has a type in another. Example: `$1` in
    /// `$1 IS NULL AND $1 = 1`. Port of `check_variable_parameters`.
    pub(super) fn ambiguous_parameter(&self) -> Option<usize> {
        self.untyped_uses
            .values()
            .copied()
            .find(|paramno| self.types[*paramno - 1] != UNKNOWNOID)
    }
}

/// The typing of one statement.
pub(crate) struct StatementTyperState {
    pub(super) typer: TyperState,
    pub(super) params: Params,
    /// The typers that the bodies of SQL functions being bound replaced, innermost last.
    callers: Vec<TyperState>,
}

impl StatementTyperState {
    /// [turso_core::dialect::StatementTyper::enter_sql_body]. PostgreSQL stores the body of a
    /// built-in function as a query tree that initdb made with pg_catalog on the search path,
    /// and its body text names each object outside pg_catalog with its schema. The body of a
    /// user's function is looked up with the caller's search path.
    pub(crate) fn enter_sql_body(&mut self, function: Oid) {
        let typer = if function < turso_pg_catalog::FIRST_NORMAL_OBJECT_ID {
            self.typer.searching(SearchPath::new(&[]))
        } else {
            self.typer.clone()
        };
        self.callers.push(std::mem::replace(&mut self.typer, typer));
    }

    /// [turso_core::dialect::StatementTyper::leave_sql_body].
    pub(crate) fn leave_sql_body(&mut self) {
        self.typer = self
            .callers
            .pop()
            .expect("each SQL body that is left was entered");
    }

    /// Returns the [ParseState] that types one expression, which reads its columns from `cx`.
    pub(super) fn parse_state<'p>(&'p mut self, cx: &'p dyn ColumnTypes) -> ParseState<'p> {
        ParseState {
            typer: &self.typer,
            params: &mut self.params,
            cx,
        }
    }
}

/// What PostgreSQL passes as `ParseState *pstate`: the typer, the parameter types, and the
/// columns that the expression can read.
pub(super) struct ParseState<'p> {
    typer: &'p TyperState,
    pub(super) params: &'p mut Params,
    pub(super) cx: &'p dyn ColumnTypes,
}

#[turso_macros::delegate(to = *self.typer)]
impl TypeLookup for ParseState<'_> {}

impl<'p> Deref for ParseState<'p> {
    type Target = TyperState;

    fn deref(&self) -> &TyperState {
        self.typer
    }
}

impl ParseState<'_> {
    /// `exprType`.
    pub(super) fn expr_type(&self, expr: &Expr) -> Result<Oid> {
        nodes::expr_type(self.cx, expr)
    }

    /// `exprTypmod`.
    pub(super) fn expr_typmod(&self, expr: &Expr) -> Result<i32> {
        nodes::expr_typmod(self.cx, expr)
    }

    /// `exprCollation`.
    pub(super) fn expr_collation(&self, expr: &Expr) -> Result<Oid> {
        nodes::expr_collation(self.cx, expr)
    }

    /// Port of `variable_paramref_hook`. An undeclared parameter starts as unknown.
    // FIXME(pg-fixed-params): PostgreSQL rejects `SELECT $1` in a simple query with 42P02.
    // The typer cannot tell a simple query, so every statement uses the variable hook.
    pub(super) fn make_param(&mut self, parameter: &Parameter) -> Result<Expr> {
        if let ParameterKind::CallerColumn {
            dialect_type: Some(ty),
            ..
        } = parameter.kind
        {
            // A key value that a foreign key passes to its action. PostgreSQL types it as a fixed
            // parameter: the key column's type, no typmod, the type's collation.
            return Ok(typed(Typed::Param {
                parameter: parameter.clone(),
                ty: dialect_type(ty.id.0, -1),
                collation: CollationId(self.get_typcollation(ty.id.0)),
                untyped_use: None,
            }));
        }
        if let ParameterKind::CallerColumn { .. } = parameter.kind {
            // FIXME(pg-triggers): NEW and OLD columns of a trigger have no type here. A typing
            // context that has the caller column's type replaces this.
            return Err(
                Report::unsupported("a column of the row of a trigger is not supported").into(),
            );
        }
        let paramno = parameter.index.get() as usize;
        // MaxAllocSize / sizeof(Oid).
        if paramno > 0x3fff_ffff / 4 {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_PARAMETER,
                format!("there is no parameter ${paramno}"),
            )
            .into());
        }
        // The Parse message and PREPARE give only a type oid, so there is no typmod.
        // A declared unknown is no declaration, as in PostgreSQL: the first use decides.
        // Example: `PREPARE p(unknown) AS SELECT $1 + 1, $1` gives $1 the type integer.
        let declared = match &parameter.kind {
            ParameterKind::Declared(ty) => Some(self.typename_type_id_and_mod(ty)?.0),
            _ => None,
        }
        .filter(|declared| *declared != UNKNOWNOID);
        let types = &mut self.params.types;
        if paramno > types.len() {
            types.resize(paramno, INVALID_OID);
        }
        let pptype = &mut types[paramno - 1];
        if let Some(declared) = declared {
            assert!(
                *pptype == INVALID_OID || *pptype == declared,
                "every node of a declared parameter has the declared type"
            );
            *pptype = declared;
        }
        if *pptype == INVALID_OID {
            *pptype = UNKNOWNOID;
        }
        let paramtype = *pptype;
        let untyped_use = (paramtype == UNKNOWNOID).then(|| self.params.add_untyped_use(paramno));
        Ok(typed(Typed::Param {
            parameter: parameter.clone(),
            ty: dialect_type(paramtype, -1),
            collation: CollationId(self.get_typcollation(paramtype)),
            untyped_use,
        }))
    }

    /// Port of `variable_coerce_param_hook`: an unknown parameter takes this use's type.
    /// Example: `PREPARE p AS SELECT $1 + 1` types `$1` as int4.
    pub(super) fn coerce_unknown_param(&mut self, node: Expr, target_type_id: Oid) -> Result<Expr> {
        let Expr::Typed(param) = node else {
            unreachable!("the caller checked that the node is a Param");
        };
        let Typed::Param {
            parameter,
            untyped_use,
            ..
        } = *param
        else {
            unreachable!("the caller checked that the node is a Param");
        };
        let paramno = parameter.index.get() as usize;
        if paramno > self.params.types.len() {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_PARAMETER,
                format!("there is no parameter ${paramno}"),
            )
            .into());
        }
        let known = self.params.types[paramno - 1];
        if known == UNKNOWNOID {
            self.params.types[paramno - 1] = target_type_id;
        } else if known != target_type_id {
            return Err(Report::new(
                errcodes::ERRCODE_AMBIGUOUS_PARAMETER,
                format!("inconsistent types deduced for parameter ${paramno}"),
            )
            .detail(format!(
                "{} versus {}",
                format_type_be(self, known)?,
                format_type_be(self, target_type_id)?
            ))
            .into());
        }
        self.params.remove_untyped_use(untyped_use);
        // The typmod stays -1, so a length conversion still runs.
        Ok(typed(Typed::Param {
            parameter,
            ty: dialect_type(target_type_id, -1),
            collation: CollationId(self.get_typcollation(target_type_id)),
            untyped_use: None,
        }))
    }

    /// Fails with 0A000 when core has no implementation of `funcid`.
    /// Call it before writing a node that calls the function.
    pub(super) fn require_implementation(&self, funcid: Oid) -> Result<()> {
        self.typer.require_implementation(funcid)
    }
}

impl TyperState {
    fn require_implementation(&self, funcid: Oid) -> Result<()> {
        if self.env.has_implementation(funcid) {
            return Ok(());
        }
        let procform = self.proc_row(funcid)?;
        Err(Report::unsupported(format!(
            "function {} is not supported",
            self.func_signature_string(&procform.proname, &procform.proargtypes)?
        ))
        .into())
    }

    /// The error of an element type that has no array type, for a polymorphic or ARRAY result.
    pub(super) fn no_array_type(&self, element: Oid) -> Result<LimboError> {
        Ok(Report::new(
            errcodes::ERRCODE_UNDEFINED_OBJECT,
            format!(
                "could not find array type for data type {}",
                format_type_be(self, element)?
            ),
        )
        .into())
    }

    /// Port of `func_signature_string` without argument names: `name(type, type)`.
    pub(super) fn func_signature_string(&self, funcname: &str, argtypes: &[Oid]) -> Result<String> {
        let mut signature = format!("{funcname}(");
        for (index, argtype) in argtypes.iter().enumerate() {
            if index > 0 {
                signature.push_str(", ");
            }
            signature.push_str(&format_type_be(self, *argtype)?);
        }
        signature.push(')');
        Ok(signature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Core shares the dialect, which holds a typer, between threads.
    /// A statement keeps its typer in a box that borrows nothing.
    #[test]
    fn the_engine_can_keep_the_typers() {
        fn shared<T: Send + Sync + 'static>() {}
        fn owned<T: 'static>() {}
        shared::<TyperState>();
        owned::<StatementTyperState>();
    }
}
