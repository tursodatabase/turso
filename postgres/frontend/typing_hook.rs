//! `DialectTyping::type_expr` for PostgreSQL.

use std::sync::Arc;
use turso_core::schema::Schema;
use turso_core::{ast, walk_expr_mut, Connection, Result, WalkControl};
use turso_pg_typing::resolve::Catalog as ResolverCatalog;
use turso_pg_typing::resolve::{ProcRow, TypeRow};
use turso_pg_typing::{Builtins, Catalog, Error};

use crate::catalog::TypingMode;
use crate::function_resolution::resolve_error;
use crate::resolve::PgCatalog;

/// Types `expr` with the PostgreSQL 18 typer. If the typer can't type all of
/// `expr`, strict `typing` refuses `expr`, and fallback `typing` types each
/// operator and cast in `expr` that the typer can type.
///
/// PostgreSQL types an operator or a cast from its operands only
/// (transformExpr works from the leaves up). A string literal or a parameter
/// is the exception: it gets its type from where it is used. The typer types
/// neither, so a subexpression that it types has the type that PostgreSQL
/// gives it in any place.
///
/// An expression that PostgreSQL rejects fails with the error of PostgreSQL in
/// both modes.
pub(crate) fn type_expr(
    expr: &mut ast::Expr,
    context: &dyn ast::TypingContext,
    typing: TypingMode,
) -> Result<()> {
    match turso_pg_typing::type_expr(expr, &RegisteredNames, context) {
        Ok((typed, _)) => {
            *expr = typed;
            return Ok(());
        }
        Err(Error::Rejected(error)) => return Err(resolve_error(&error)),
        Err(Error::Unsupported(reason)) if typing == TypingMode::Strict => {
            return Err(crate::error::not_supported(format_args!(
                "an expression that the PostgreSQL typer can't type ({reason:?})"
            )));
        }
        Err(Error::Unsupported(_)) => {}
    }
    // FIXME(pg-catalog): the parts that the typer can't type fall back to the
    // hand-written rules (read_literal_operands, check_custom_types,
    // typing::type_of). Remove TypingMode::Fallback once the typer covers every
    // node, so that strict typing is the only mode.
    walk_expr_mut(expr, &mut |node| {
        // A constant or a column alone keeps its node, because the
        // hand-written rules of the expression that holds it read that node.
        match turso_pg_typing::type_expr(node, &RegisteredNames, context) {
            Ok((typed @ ast::Expr::TypedCall { .. }, _)) => {
                *node = typed;
                Ok(WalkControl::SkipChildren)
            }
            Err(Error::Rejected(error)) => Err(resolve_error(&error)),
            _ => Ok(WalkControl::Continue),
        }
    })?;
    Ok(())
}

/// The type that a column declared as `name` has: the built-in type that
/// tursopg registers under that name.
pub(crate) fn declared_type(name: &str) -> Option<ast::DialectType> {
    let oid = RegisteredNames.type_oid(name)?;
    Some(ast::DialectType {
        id: ast::TypeId(oid),
        modifier: ast::TypeMod::NONE,
    })
}

/// The PostgreSQL catalog, where a type name is found as tursopg registers
/// it. The translator writes the names of the registered types, such as
/// bigint, not the pg_type names, such as int8.
struct RegisteredNames;

#[turso_macros::delegate(to = Builtins)]
impl Catalog for RegisteredNames {
    fn type_oid(&self, name: &str) -> Option<u32> {
        let oid = crate::catalog::registered_type_oid(&name.to_lowercase())?;
        Some(u32::try_from(oid).expect("a built-in type oid fits in 32 bits"))
    }
}

#[turso_macros::delegate(to = PgCatalog)]
impl ResolverCatalog for RegisteredNames {}

use turso_pg_typing::catalog::Column;

enum CatalogSource<'a> {
    Session(Arc<Connection>, Arc<Schema>),
    Stored(&'a Schema),
}

impl CatalogSource<'_> {
    fn schema(&self) -> &Schema {
        match self {
            Self::Session(_, schema) => schema,
            Self::Stored(schema) => schema,
        }
    }

    fn connection(&self) -> &Arc<Connection> {
        let Self::Session(conn, _) = self else {
            unreachable!("stored schema binding has no session")
        };
        conn
    }
}

struct SessionCatalog<'a> {
    source: CatalogSource<'a>,
    path: Vec<i64>,
    functions: Vec<(String, crate::sql_functions::FunctionRow)>,
}

impl<'a> SessionCatalog<'a> {
    fn new(conn: &Arc<Connection>) -> Result<Self> {
        let mut path = Builtins.search_path().to_vec();
        path.extend(
            conn.search_order()
                .iter()
                .map(|q| crate::namespace::namespace_oid(q.target.id)),
        );
        Self::from_schema(
            CatalogSource::Session(conn.clone(), conn.current_schema()),
            path,
        )
    }

    fn from_schema(source: CatalogSource<'a>, path: Vec<i64>) -> Result<Self> {
        let schema = source.schema();
        let mut functions = vec![];
        if let Some(state) = crate::schema_state::schema_state(schema) {
            for function in state.functions.iter() {
                if let Some(row) = function.resolver_row()? {
                    functions.push((function.name.clone(), row));
                }
            }
        }
        Ok(Self {
            source,
            path,
            functions,
        })
    }
}

impl turso_pg_typing::LiteralReader for SessionCatalog<'_> {
    fn read_literal(
        &self,
        oid: i64,
        text: &str,
    ) -> std::result::Result<(), turso_pg_typing::resolve::ResolveError> {
        let error = |e: turso_core::LimboError| {
            let report = crate::error::ErrorReport::from(&e);
            turso_pg_typing::resolve::ResolveError::Analysis {
                code: report.sqlstate,
                step: report.message,
            }
        };
        if let Some(read) = crate::pg_type::type_input(oid) {
            return read(Some(self.source.connection()), text)
                .map(|_| ())
                .map_err(error);
        }
        // A constructor can produce arrays even when columns of that
        // type are unavailable. Read their literals with the same input.
        let element = if let Some(ty) = Builtins.pg_type(oid).filter(|t| {
            t.array_element != 0 && crate::pg_type::built_in_type(t.array_element).is_some()
        }) {
            ty.array_element
        } else {
            let schema = self.source.schema();
            let Some(entry) = crate::catalog::custom_type(schema, oid) else {
                return Ok(());
            };
            if entry.oid == oid {
                let ty = entry.def;
                if let Some(labels) = ty.enum_values() {
                    turso_core::types::EnumValue::position_of(labels, text).ok_or_else(|| {
                        error(turso_core::LimboError::invalid_enum_label(
                            ty.display_name().to_owned(),
                            text.to_owned(),
                        ))
                    })?;
                }
                return Ok(());
            }
            entry.oid
        };
        let array =
            turso_core::read_text_array_of_texts(text).map_err(|e| error(e.into_error(text)))?;
        for item in array.leaves().map_err(error)? {
            if let turso_core::Value::Text(value) = item {
                self.read_literal(element, value.as_str())?;
            }
        }
        Ok(())
    }
}

impl SessionCatalog<'_> {
    fn column(&self, name: &str, col: &turso_core::schema::Column) -> Result<Column> {
        let missing =
            || crate::error::not_supported(format!("column type {} in {name}", col.ty_str));
        let element = crate::catalog::stored_type_oid(self.source.schema(), &col.ty_str)
            .ok_or_else(missing)?;
        let oid = if col.array_dimensions() > 0 {
            self.pg_type(element).ok_or_else(missing)?.array_type
        } else {
            element
        };
        let row = self.pg_type(oid).ok_or_else(missing)?;
        Ok(Column {
            name: col.name.clone(),
            ty: ast::DialectType {
                id: ast::TypeId(oid.try_into().expect("a type OID fits in u32")),
                modifier: ast::TypeMod(
                    crate::catalog::attribute_typmod(col)
                        .try_into()
                        .expect("type modifier fits in i32"),
                ),
            },
            collation: row.collation,
        })
    }
}

#[turso_macros::delegate(to = Builtins)]
impl Catalog for SessionCatalog<'_> {
    fn collation(&self, ns: Option<i64>, name: &str) -> Option<u32> {
        // The storage AST spells COLLATE "C" as COLLATE BINARY.
        Builtins.collation(ns, if name == "BINARY" { "C" } else { name })
    }
    fn search_path(&self) -> &[i64] {
        &self.path
    }

    fn namespace(&self, name: &str) -> Option<i64> {
        if matches!(name, "main" | "temp") {
            return None;
        }
        Builtins.namespace(name).or_else(|| {
            match &self.source {
                CatalogSource::Session(conn, _) => conn.qualifier(name).map(|q| q.target.id),
                CatalogSource::Stored(schema) => schema.namespace_named(name),
            }
            .map(crate::namespace::namespace_oid)
        })
    }

    fn type_oid(&self, name: &str) -> Option<u32> {
        crate::catalog::stored_type_oid(self.source.schema(), name)
            .and_then(|oid| oid.try_into().ok())
            .or_else(|| {
                self.path
                    .iter()
                    .find_map(|&ns| self.qualified_type(ns, name))
            })
    }

    fn qualified_type(&self, namespace: i64, name: &str) -> Option<u32> {
        Builtins.qualified_type(namespace, name).or_else(|| {
            crate::catalog::user_types(self.source.schema()).find_map(|ty| {
                if crate::catalog::type_namespace_oid(ty.def) != namespace {
                    return None;
                }
                if ty.def.display_name() == name {
                    ty.oid.try_into().ok()
                } else if ty.array_oid != 0 && name.strip_prefix('_') == Some(ty.def.display_name())
                {
                    ty.array_oid.try_into().ok()
                } else {
                    None
                }
            })
        })
    }

    fn function(&self, oid: u32) -> Option<turso_pg_typing::FunctionRow> {
        Builtins.function(oid).or_else(|| {
            let (_, row) = self
                .functions
                .iter()
                .find(|(_, r)| r.oid == i64::from(oid))?;
            Some(turso_pg_typing::FunctionRow {
                arg_count: row.arg_types.len(),
                result: row.result.try_into().ok()?,
            })
        })
    }
}

#[turso_macros::delegate(to = Builtins)]
impl ResolverCatalog for SessionCatalog<'_> {
    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        self.type_oid(name).map(i64::from)
    }

    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        TypeRow::from_pg_type(&crate::catalog::type_properties(self.source.schema(), oid)?)
    }

    fn format_type_name(&self, oid: i64) -> String {
        if let CatalogSource::Session(conn, _) = &self.source {
            if let Some(name) = crate::catalog::custom_type_name(conn, oid) {
                return name;
            }
        }
        if let Some(row) = Builtins.pg_type(oid).filter(|row| row.array_element != 0) {
            return format!("{}[]", PgCatalog.format_type_name(row.array_element));
        }
        PgCatalog.format_type_name(oid)
    }

    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        let mut rows = Builtins.pg_proc(name);
        rows.extend(
            self.functions
                .iter()
                .filter(|(n, _)| n == name)
                .map(|(_, row)| row.proc_row()),
        );
        rows
    }
}
