//! `DialectTyping::type_expr` for PostgreSQL.

use turso_core::schema::Schema;
use turso_core::{ast, walk_expr_mut, Result, WalkControl};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH;
use turso_pg_typing::{Builtins, CastRow, Catalog, FunctionRow, OperatorRow, TypeError, TypeRow};

use crate::catalog::TypingMode;

/// Types `expr` with the PostgreSQL 18 typer. If the typer can't type all of
/// `expr`, strict `typing` refuses `expr`, and fallback `typing` types each
/// operator and cast in `expr` that the typer can type.
///
/// PostgreSQL types an operator or a cast from its operands only
/// (transformExpr works from the leaves up). A string literal or a parameter
/// is the exception: it gets its type from where it is used. The typer types
/// neither, so a subexpression that it types has the type that PostgreSQL
/// gives it in any place.
pub(crate) fn type_expr(
    expr: &mut ast::Expr,
    context: &dyn ast::TypingContext,
    typing: TypingMode,
    schema: &Schema,
) -> Result<()> {
    let catalog = SchemaCatalog { schema };
    match turso_pg_typing::type_expr(expr, &catalog, context) {
        Ok((typed, _)) => {
            *expr = typed;
            return Ok(());
        }
        Err(TypeError::Unsupported(reason)) if typing == TypingMode::Strict => {
            return Err(crate::error::not_supported(format_args!(
                "an expression that the PostgreSQL typer can't type ({reason:?})"
            )));
        }
        Err(TypeError::Unsupported(_)) => {}
        Err(TypeError::NotBoolean { construct, found }) => {
            return Err(not_boolean(construct, found, &catalog));
        }
    }
    // FIXME(pg-catalog): the parts that the typer can't type fall back to the
    // hand-written rules (read_literal_operands, check_custom_types,
    // typing::type_of). Remove TypingMode::Fallback once the typer covers every
    // node, so that strict typing is the only mode.
    walk_expr_mut(expr, &mut |node| {
        // A constant or a column alone keeps its node, because the
        // hand-written rules of the expression that holds it read that node.
        match turso_pg_typing::type_expr(node, &catalog, context) {
            Ok((typed @ ast::Expr::TypedCall { .. }, _)) => {
                *node = typed;
                Ok(WalkControl::SkipChildren)
            }
            Ok(_) | Err(TypeError::Unsupported(_)) => Ok(WalkControl::Continue),
            Err(TypeError::NotBoolean { construct, found }) => {
                Err(not_boolean(construct, found, &catalog))
            }
        }
    })?;
    Ok(())
}

/// The 42804 error of coerce_to_boolean (parse_coerce.c): an argument of
/// `construct` has type `found`, which PostgreSQL can't convert to boolean.
fn not_boolean(
    construct: &str,
    found: ast::DialectType,
    catalog: &SchemaCatalog,
) -> turso_core::LimboError {
    crate::error::sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!(
            "argument of {construct} must be type boolean, not type {}",
            catalog.type_name(found.id.0)
        ),
        None,
    )
}

/// The type of the bound expression `expr` by the PostgreSQL 18 rules
/// (exprType).
pub(crate) fn expr_type(
    expr: &ast::Expr,
    context: &dyn ast::TypingContext,
    schema: &Schema,
) -> Option<ast::DialectType> {
    turso_pg_typing::expr_type(expr, &SchemaCatalog { schema }, context)
}

/// The type that a column declared as `name` has (pg_attribute.atttypid): the
/// built-in type that tursopg registers under that name, or the domain of
/// `schema` with that name. None for a domain that the catalog has no
/// pg_type row for (see `user_type_by_oid`).
pub(crate) fn declared_type(name: &str, schema: &Schema) -> Option<ast::DialectType> {
    let catalog = SchemaCatalog { schema };
    let oid = match catalog.type_oid(name) {
        Some(oid) => oid,
        None => {
            let domain = schema
                .get_type_def_unchecked(name)
                .filter(|ty| !ty.is_builtin && ty.is_domain)?;
            let oid = u32::try_from(crate::catalog::user_type_oid(domain.stored_name()))
                .expect("the oid of a type that a user made fits in 32 bits");
            catalog.type_row(oid)?;
            oid
        }
    };
    Some(ast::DialectType {
        id: ast::TypeId(oid),
        modifier: ast::TypeMod::NONE,
    })
}

/// The PostgreSQL catalog of `schema`: the built-in rows and the pg_type rows
/// of the domains of `schema`. A type name is found as tursopg registers it.
/// The translator writes the names of the registered types, such as bigint,
/// not the pg_type names, such as int8.
pub(crate) struct SchemaCatalog<'a> {
    pub(crate) schema: &'a Schema,
}

impl SchemaCatalog<'_> {
    /// The name of type `oid` in an error message (format_type_be).
    fn type_name(&self, oid: u32) -> String {
        match crate::catalog::user_type_by_oid(self.schema, i64::from(oid)) {
            // FIXME(pg-search-path): PostgreSQL writes the schema before the
            // name of a type that the search path does not find by its name
            // alone. The typer has no search path, so the name is always
            // written without the schema. A search path that the typer can
            // read replaces this.
            Some(domain) => quote_identifier(domain.display_name()),
            None => crate::functions::format_type(i64::from(oid), None),
        }
    }
}

impl Catalog for SchemaCatalog<'_> {
    fn type_oid(&self, name: &str) -> Option<u32> {
        let oid = crate::catalog::registered_type_oid(&name.to_lowercase())?;
        Some(u32::try_from(oid).expect("a built-in type oid fits in 32 bits"))
    }

    /// A built-in row, or the row of a domain or an enum, as the pg_type
    /// table of the frontend lists it (see `domain_base_type`). The row of a
    /// domain over a type that tursopg does not know is not found.
    fn type_row(&self, oid: u32) -> Option<TypeRow> {
        if let Some(row) = Builtins.type_row(oid) {
            return Some(row);
        }
        let ty = crate::catalog::user_type_by_oid(self.schema, i64::from(oid))?;
        // A domain or an enum is never the preferred type of its category
        // (DefineDomain and DefineEnum in typecmds.c).
        if ty.enum_values().is_some() {
            return Some(TypeRow {
                kind: 'e',
                base: 0,
                category: 'E',
                preferred: false,
            });
        }
        if !ty.is_domain {
            return None;
        }
        let (base, category) = crate::catalog::domain_base_type(self.schema, ty)?;
        Some(TypeRow {
            kind: 'd',
            base: u32::try_from(base).expect("a type oid fits in 32 bits"),
            category: category
                .chars()
                .next()
                .expect("a typcategory is one letter"),
            preferred: false,
        })
    }

    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow> {
        Builtins.operator(name, left, right)
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        Builtins.cast(source, target)
    }

    fn function(&self, oid: u32) -> Option<FunctionRow> {
        Builtins.function(oid)
    }

    fn comparison(&self, operator: u32) -> Option<ast::Operator> {
        Builtins.comparison(operator)
    }
}
