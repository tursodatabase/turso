// Translated from PostgreSQL 18.4, src/backend/utils/fmgr/funcapi.c and src/backend/parser/parse_relation.c. See licenses/postgres-license.md.

//! The columns of a function call in FROM (`addRangeTableEntryForFunction`).

use turso_ast::{
    BoundTypes, CollationId, ColumnConstraint, DialectType, Expr, TableCallColumns, Typed,
    ValueType,
};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::{Oid, ProcRow};
use crate::typing::error::{Error, Result};
use crate::typing::nodes::{as_typed, dialect_type};
use crate::typing::oids::*;
use crate::typing::typer::StatementTyper;

/// `PROARGMODE_OUT`, `PROARGMODE_INOUT` and `PROARGMODE_TABLE`: the modes of
/// the arguments that are columns of the result.
const OUTPUT_ARGUMENT_MODES: [char; 3] = ['o', 'b', 't'];

/// `TypeFuncClass`: what the result of a function is.
enum TypeFuncClass {
    /// One value of a type that is not a row.
    Scalar,
    /// A row whose columns the OUT parameters of the function give.
    Composite(Vec<(String, Oid)>),
    /// A row of the type `record`, whose columns the call must list.
    Record,
    /// A type that cannot be the result of a function in FROM.
    Other,
}

impl StatementTyper {
    /// The name of the table of the call `call` in FROM and its columns,
    /// each with its name and its type (`addRangeTableEntryForFunction`
    /// for one function). `call` is the typed node of the call, with its
    /// collations. `name` is the name of the function as the statement
    /// writes it, and `alias` the alias of the table.
    pub(crate) fn function_columns(
        &self,
        call: &Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&TableCallColumns>,
        context: &dyn BoundTypes,
    ) -> Result<(String, Vec<(String, ValueType)>)> {
        let Some(Typed::Func { function, .. }) = as_typed(call) else {
            unreachable!("a function in FROM is the node of a call");
        };
        // The function name without its schema (FigureColname of the call).
        let funcname = name.rsplit_once('.').map_or(name, |(_, name)| name);
        let (aliases, coldeflist, ordinality) = match columns {
            Some(columns) => (
                columns.aliases.as_slice(),
                columns.definitions.as_slice(),
                columns.ordinality,
            ),
            None => (&[][..], &[][..], false),
        };
        let procform = self.typer.proc_row(function.0)?;
        let result = self.value_type(call, context)?;
        let functypclass = self.get_expr_result_type(&procform, result.ty.id.0)?;

        if !coldeflist.is_empty() {
            match functypclass {
                TypeFuncClass::Record => {}
                TypeFuncClass::Composite(_) => {
                    // The raw result type is record when the OUT parameters
                    // give the row, else a named composite type.
                    let message = if procform.prorettype == RECORDOID {
                        "a column definition list is redundant for a function with OUT parameters"
                    } else {
                        "a column definition list is redundant for a function returning a named composite type"
                    };
                    return Err(Error::new(errcodes::ERRCODE_SYNTAX_ERROR, message));
                }
                TypeFuncClass::Scalar | TypeFuncClass::Other => {
                    return Err(Error::new(
                        errcodes::ERRCODE_SYNTAX_ERROR,
                        "a column definition list is only allowed for functions returning \"record\"",
                    ));
                }
            }
        } else if matches!(functypclass, TypeFuncClass::Record) {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "a column definition list is required for functions returning \"record\"",
            ));
        }

        let mut tupdesc: Vec<(String, ValueType)> = match functypclass {
            TypeFuncClass::Composite(out) => out
                .into_iter()
                .map(|(name, ty)| {
                    let collation = CollationId(self.typer.get_typcollation(ty));
                    (
                        name,
                        ValueType {
                            ty: DialectType::plain(turso_ast::TypeId(ty)),
                            collation,
                        },
                    )
                })
                .collect(),
            TypeFuncClass::Scalar => {
                vec![(
                    self.choose_scalar_function_alias(&procform, funcname, alias),
                    result,
                )]
            }
            TypeFuncClass::Record => self.column_definition_types(coldeflist)?,
            TypeFuncClass::Other => {
                return Err(Error::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    format!(
                        "function \"{funcname}\" in FROM has unsupported return type {}",
                        self.typer.format_type_be(result.ty.id.0)?
                    ),
                ));
            }
        };
        if ordinality {
            tupdesc.push((
                "ordinality".to_string(),
                ValueType {
                    ty: dialect_type(INT8OID, -1),
                    collation: CollationId::NONE,
                },
            ));
        }

        // buildRelationAliases: the aliases rename the first columns.
        let eref = alias.unwrap_or(funcname).to_string();
        if aliases.len() > tupdesc.len() {
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_COLUMN_REFERENCE,
                format!(
                    "table \"{eref}\" has {} columns available but {} columns specified",
                    tupdesc.len(),
                    aliases.len()
                ),
            ));
        }
        for ((name, _), alias) in tupdesc.iter_mut().zip(aliases) {
            *name = alias.as_str().to_string();
        }
        // FIXME(pg-range-function): PostgreSQL lets a function in FROM have
        // two columns with the same name, and fails only on a reference to
        // one of them. The engine finds a column of a table by its name.
        for (i, (name, _)) in tupdesc.iter().enumerate() {
            if tupdesc[..i].iter().any(|(earlier, _)| earlier == name) {
                return Err(Error::unsupported(
                    "two columns with the same name in a function in FROM is not supported",
                ));
            }
        }
        Ok((eref, tupdesc))
    }

    /// `get_expr_result_type` for a call of the function `procform` whose
    /// result has the type `rettype`, after the polymorphic types of the
    /// call are resolved.
    fn get_expr_result_type(&self, procform: &ProcRow, rettype: Oid) -> Result<TypeFuncClass> {
        if let Some(out) = self.build_function_result_tupdesc(procform)? {
            return Ok(TypeFuncClass::Composite(out));
        }
        // get_type_func_class.
        Ok(match self.typer.get_typtype(rettype) {
            TYPTYPE_COMPOSITE => {
                // FIXME(pg-composite): the columns of a named composite type
                // are the pg_attribute rows of its pg_class row. The
                // catalog has no composite type that a function returns.
                return Err(Error::unsupported(
                    "a function in FROM that returns a composite type is not supported",
                ));
            }
            TYPTYPE_DOMAIN if self.typer.type_is_rowtype(rettype)? => {
                return Err(Error::unsupported(
                    "a function in FROM that returns a domain over a composite type is not supported",
                ));
            }
            TYPTYPE_PSEUDO if rettype == RECORDOID => TypeFuncClass::Record,
            TYPTYPE_PSEUDO if rettype == VOIDOID || rettype == CSTRINGOID => TypeFuncClass::Scalar,
            TYPTYPE_PSEUDO => TypeFuncClass::Other,
            _ => TypeFuncClass::Scalar,
        })
    }

    /// `build_function_result_tupdesc_t`: the names and the types of the
    /// columns that the OUT parameters of `procform` give, or None when it
    /// has fewer than two.
    fn build_function_result_tupdesc(
        &self,
        procform: &ProcRow,
    ) -> Result<Option<Vec<(String, Oid)>>> {
        let (Some(all_types), Some(modes)) = (&procform.proallargtypes, &procform.proargmodes)
        else {
            return Ok(None);
        };
        let mut out = Vec::new();
        for (i, (ty, mode)) in all_types.iter().zip(modes.iter()).enumerate() {
            if !OUTPUT_ARGUMENT_MODES.contains(mode) {
                continue;
            }
            let name = procform
                .proargnames
                .as_ref()
                .and_then(|names| names.get(i))
                .filter(|name| !name.is_empty())
                .map_or_else(
                    || format!("column{}", out.len() + 1),
                    |name| name.to_string(),
                );
            out.push((name, *ty));
        }
        if out.len() < 2 {
            return Ok(None);
        }
        if out.iter().any(|(_, ty)| is_polymorphic_type(*ty)) {
            // FIXME(pg-catalog): resolve_polymorphic_tupdesc gives a
            // polymorphic OUT parameter the type that the arguments of the
            // call resolve. No function of pg_catalog that tursopg runs in
            // FROM has one.
            return Err(Error::unsupported(
                "a function in FROM with a polymorphic OUT parameter is not supported",
            ));
        }
        Ok(Some(out))
    }

    /// `chooseScalarFunctionAlias` for one function: the name of its one
    /// OUT parameter, the alias of the table, or the name of the function.
    fn choose_scalar_function_alias(
        &self,
        procform: &ProcRow,
        funcname: &str,
        alias: Option<&str>,
    ) -> String {
        if let Some(name) = get_func_result_name(procform) {
            return name.to_string();
        }
        alias.unwrap_or(funcname).to_string()
    }

    /// The columns of a column definition list, each with the type and the
    /// collation that it declares (`typenameTypeIdAndMod`,
    /// `GetColumnDefCollation` and `CheckAttributeNamesTypes`).
    fn column_definition_types(
        &self,
        coldeflist: &[turso_ast::ColumnDefinition],
    ) -> Result<Vec<(String, ValueType)>> {
        let mut columns: Vec<(String, ValueType)> = Vec::with_capacity(coldeflist.len());
        for definition in coldeflist {
            let name = definition.col_name.as_str().to_string();
            let ty = definition
                .col_type
                .as_ref()
                .expect("the grammar gives each column of a column definition list a type");
            let collation = definition
                .constraints
                .iter()
                .find_map(|constraint| match &constraint.constraint {
                    ColumnConstraint::Collate { collation_name } => Some(collation_name),
                    _ => None,
                });
            let value_type = self.typer.column_type(ty, collation)?;
            columns.push((name, value_type));
        }
        // CheckAttributeNamesTypes for a composite type: first the names,
        // then the types.
        for (i, (name, _)) in columns.iter().enumerate() {
            if columns[..i].iter().any(|(earlier, _)| earlier == name) {
                return Err(Error::new(
                    errcodes::ERRCODE_DUPLICATE_COLUMN,
                    format!("column name \"{name}\" specified more than once"),
                ));
            }
        }
        for (name, value_type) in &columns {
            let type_oid = value_type.ty.id.0;
            if self.typer.get_typtype(type_oid) == TYPTYPE_PSEUDO
                && type_oid != RECORDOID
                && type_oid != RECORDARRAYOID
            {
                return Err(Error::new(
                    errcodes::ERRCODE_INVALID_TABLE_DEFINITION,
                    format!(
                        "column \"{name}\" has pseudo-type {}",
                        self.typer.format_type_be(type_oid)?
                    ),
                ));
            }
        }
        Ok(columns)
    }
}

/// `get_func_result_name`: the name of the one OUT parameter of
/// `procform`, when it has exactly one and the parameter has a name.
fn get_func_result_name(procform: &ProcRow) -> Option<&str> {
    let modes = procform.proargmodes.as_ref()?;
    let names = procform.proargnames.as_ref()?;
    let mut result = None;
    for (i, mode) in modes.iter().enumerate() {
        if !OUTPUT_ARGUMENT_MODES.contains(mode) {
            continue;
        }
        if result.is_some() {
            return None;
        }
        result = Some(*names.get(i)?);
    }
    result.filter(|name| !name.is_empty())
}
