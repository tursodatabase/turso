// Translated from PostgreSQL 18.4, src/backend/parser/parse_param.c and src/backend/nodes/nodeFuncs.c. See licenses/postgres-license.md.

//! The typer and the state of one statement.
//!
//! [Typer] holds what every statement shares: the catalog, the environment
//! and the search path. [StatementTyper] adds the types of the parameters of
//! one statement (`ParseState` with the variable-parameter hooks of
//! `parse_param.c`).

use std::ops::Deref;
use std::sync::Arc;

use turso_ast::{BoundTypes, CollationId, Expr, Parameter, ParameterKind, Typed};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::{Catalog, Oid};
use crate::typing::env::Environment;
use crate::typing::error::{Error, Result};
use crate::typing::namespace::SearchPath;
use crate::typing::nodes::{self, dialect_type, typed};
use crate::typing::oids::*;

/// Types expressions by the rules of PostgreSQL's parse analysis. It owns
/// its catalog and its environment, so a statement can keep a copy of it.
#[derive(Clone)]
pub(crate) struct Typer {
    pub(super) catalog: Arc<dyn Catalog>,
    pub(super) env: Arc<dyn Environment>,
    pub(super) path: SearchPath,
}

impl Typer {
    pub(crate) fn new(
        catalog: Arc<dyn Catalog>,
        env: Arc<dyn Environment>,
        path: SearchPath,
    ) -> Self {
        Self { catalog, env, path }
    }

    /// This typer with the search path `path`.
    pub(crate) fn searching(&self, path: SearchPath) -> Self {
        Self {
            path,
            ..self.clone()
        }
    }

    /// `TypeIsVisible`: whether the name of the type `typid` without its
    /// schema finds this type through the search path of this typer.
    pub(crate) fn type_is_visible(&self, typid: Oid) -> Result<bool> {
        crate::typing::namespace::type_is_visible(&*self.catalog, &self.path, typid)
    }

    /// Starts the typing of one statement. The statement owns a copy of
    /// the typer, so it does not borrow this one. The node of a parameter
    /// has its declared type, when the statement declares one.
    pub(crate) fn statement(&self) -> StatementTyper {
        StatementTyper {
            typer: self.clone(),
            params: Params { types: Vec::new() },
        }
    }
}

/// The types of the parameters of a statement (`VarParamState`). A type of
/// 0 is a parameter that the statement has not used, and `unknown` is one
/// that no use has given a type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Params {
    pub(super) types: Vec<Oid>,
}

/// The typing of one statement.
pub(crate) struct StatementTyper {
    pub(super) typer: Typer,
    pub(super) params: Params,
}

impl StatementTyper {
    /// The state for one call of a hook.
    pub(super) fn parse<'p>(&'p mut self, cx: &'p dyn BoundTypes) -> Parse<'p> {
        Parse {
            typer: &self.typer,
            params: &mut self.params,
            cx,
        }
    }
}

/// What the functions of parse analysis take as `ParseState *pstate`: the
/// typer, the parameter types of the statement, and the columns that the
/// expression can read.
pub(super) struct Parse<'p> {
    typer: &'p Typer,
    pub(super) params: &'p mut Params,
    pub(super) cx: &'p dyn BoundTypes,
}

impl<'p> Deref for Parse<'p> {
    type Target = Typer;

    fn deref(&self) -> &Typer {
        self.typer
    }
}

impl Parse<'_> {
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

    /// `variable_paramref_hook`: the node of a parameter that the statement
    /// writes. A parameter that the statement did not declare starts with
    /// the type unknown.
    // FIXME(pg-fixed-params): PostgreSQL analyzes a simple query with
    // parse_analyze_fixedparams and no parameters, so fixed_paramref_hook
    // refuses `SELECT $1` with 42P02 "there is no parameter $1", at the
    // first Param that it transforms. Here every statement uses the
    // variable hook, because the typer does not know whether the statement
    // came from a simple query: `SELECT $1` gives NULL and `SELECT 1 + $2`
    // gives 42P18. A count of fixed parameters in Params, 0 for a simple
    // query, that the frontend passes through the statement typer of core,
    // replaces this hook for such a statement. A check after prepare in the
    // server is not a replacement: it would name another parameter and
    // report another error first.
    pub(super) fn make_param(&mut self, parameter: &Parameter) -> Result<Expr> {
        if let ParameterKind::CallerColumn {
            dialect_type: Some(ty),
            ..
        } = parameter.kind
        {
            // A key value that the statement of a foreign key gives its
            // action. PostgreSQL prepares the query of the action with
            // fixed parameters of the types of the parent key columns
            // (ri_PlanCheck), and fixed_paramref_hook gives each Param its
            // type with no modifier and the collation of the type.
            return Ok(typed(Typed::Param {
                parameter: parameter.clone(),
                ty: dialect_type(ty.id.0, -1),
                collation: CollationId(self.get_typcollation(ty.id.0)),
            }));
        }
        if let ParameterKind::CallerColumn { .. } = parameter.kind {
            // FIXME(pg-triggers): a NEW or OLD column of a trigger is a Var of
            // the row in PostgreSQL (PL/pgSQL passes it as a parameter with a
            // type). The typer has no type for this parameter kind. A typing
            // context that gives the type of a caller column replaces this.
            return Err(Error::unsupported(
                "a column of the row of a trigger is not supported",
            ));
        }
        let paramno = parameter.index.get() as usize;
        // MaxAllocSize / sizeof(Oid).
        if paramno > 0x3fff_ffff / 4 {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_PARAMETER,
                format!("there is no parameter ${paramno}"),
            ));
        }
        // The Parse message and PREPARE give only the oid of the type of a
        // parameter, so a declared parameter has no type modifier.
        let declared = match &parameter.kind {
            ParameterKind::Declared(ty) => Some(self.typename_type_id_and_mod(ty)?.0),
            _ => None,
        };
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
        // A parameter that was not seen before starts as unknown.
        if *pptype == INVALID_OID {
            *pptype = UNKNOWNOID;
        }
        let paramtype = *pptype;
        Ok(typed(Typed::Param {
            parameter: parameter.clone(),
            ty: dialect_type(paramtype, -1),
            collation: CollationId(self.get_typcollation(paramtype)),
        }))
    }

    /// `variable_coerce_param_hook`: gives the parameter `node`, which has
    /// the type unknown, the type that this use of it wants.
    pub(super) fn coerce_unknown_param(&mut self, node: Expr, target_type_id: Oid) -> Result<Expr> {
        let Expr::Typed(param) = node else {
            unreachable!("the caller checked that the node is a Param");
        };
        let Typed::Param { parameter, .. } = *param else {
            unreachable!("the caller checked that the node is a Param");
        };
        let paramno = parameter.index.get() as usize;
        if paramno > self.params.types.len() {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_PARAMETER,
                format!("there is no parameter ${paramno}"),
            ));
        }
        let known = self.params.types[paramno - 1];
        if known == UNKNOWNOID {
            // This use gives the parameter its type.
            self.params.types[paramno - 1] = target_type_id;
        } else if known != target_type_id {
            // An earlier use gave it a different type.
            return Err(Error::new(
                errcodes::ERRCODE_AMBIGUOUS_PARAMETER,
                format!("inconsistent types deduced for parameter ${paramno}"),
            )
            .with_detail(format!(
                "{} versus {}",
                self.format_type_be(known)?,
                self.format_type_be(target_type_id)?
            )));
        }
        // The modifier stays -1: nothing makes the value of a parameter
        // conform to a modifier, so a length conversion must run.
        Ok(typed(Typed::Param {
            parameter,
            ty: dialect_type(target_type_id, -1),
            collation: CollationId(self.get_typcollation(target_type_id)),
        }))
    }

    /// Fails with 0A000 when the function `funcid` has no implementation in
    /// the engine. The typer writes a node that calls a function only after
    /// this check.
    pub(super) fn require_implementation(&self, funcid: Oid) -> Result<()> {
        self.typer.require_implementation(funcid)
    }
}

impl Typer {
    /// See [Parse::require_implementation].
    fn require_implementation(&self, funcid: Oid) -> Result<()> {
        if self.env.has_implementation(funcid) {
            return Ok(());
        }
        let procform = self.proc_row(funcid)?;
        Err(Error::unsupported(format!(
            "function {} is not supported",
            self.func_signature_string(&procform.proname, &procform.proargtypes)?
        )))
    }

    /// `func_signature_string` without argument names: `name(type, type)`.
    pub(super) fn func_signature_string(&self, funcname: &str, argtypes: &[Oid]) -> Result<String> {
        let mut signature = format!("{funcname}(");
        for (index, argtype) in argtypes.iter().enumerate() {
            if index > 0 {
                signature.push_str(", ");
            }
            signature.push_str(&self.format_type_be(*argtype)?);
        }
        signature.push(')');
        Ok(signature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The dialect of the engine is shared between threads and holds a
    /// typer. A statement keeps its typer in a box that borrows nothing.
    #[test]
    fn the_engine_can_keep_the_typers() {
        fn shared<T: Send + Sync + 'static>() {}
        fn owned<T: 'static>() {}
        shared::<Typer>();
        owned::<StatementTyper>();
    }
}
