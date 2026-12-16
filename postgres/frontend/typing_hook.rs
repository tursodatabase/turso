//! Type the expressions of a statement as core binds their names.

use std::collections::BTreeMap;
use std::sync::Arc;
use turso_core::schema::Schema;
use turso_core::{ast, walk_expr_mut, Connection, Result, SymbolTable, WalkControl};
use turso_pg_parser::ParseError;
use turso_pg_typing::catalog::Column;
use turso_pg_typing::resolve::Catalog as ResolverCatalog;
use turso_pg_typing::resolve::{ProcRow, TypeRow};
use turso_pg_typing::{Builtins, Catalog, Error, Kind, TypedExpr};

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

/// Read argument types before replacing columns and subqueries with
/// their execution forms. An engine argument has no source binding.
fn lower_expression(
    schema: &Schema,
    syms: &SymbolTable,
    expr: &mut ast::Expr,
    params: &BTreeMap<u32, u32>,
) -> Result<()> {
    use ast::Expr;
    if let Expr::FunctionCall {
        name,
        args,
        schema_expr,
        within_group,
        filter_over,
        ..
    } = expr
    {
        if let Some(id) = schema_expr.function {
            // Core handles input conversion for its built-in functions and
            // for parameters substituted into the body of an SQL function.
            if schema_expr.operator_id.is_none()
                && within_group.is_empty()
                && !crate::procs::proc_with_oid(i64::from(id.0))
                    .is_some_and(|row| crate::procs::is_resolved(row.name))
                && filter_over.over_clause.is_none()
            {
                for arg in args {
                    lower_core_argument(arg);
                }
            }
        } else if let Some(result) = schema_expr.result.filter(|_| name.as_str() == "array") {
            if matches!(result.id.0, 22 | 30) {
                return Err(crate::error::not_supported(
                    "a cast of an ARRAY constructor to a vector",
                ));
            }
            if args
                .iter()
                .any(|arg| arg.dialect_type().is_some_and(|t| t.id.0 == 1700))
            {
                return Err(crate::error::not_supported("function array(numeric)"));
            }
            schema_expr.lowered = true;
        }
    }
    ast::for_each_child_mut(expr, &mut |child| {
        lower_expression(schema, syms, child, params)
    })?;
    match expr {
        Expr::Resolved { expr: child, ty } => {
            let mut inner = std::mem::take(child);
            lower(&mut inner, *ty).map_err(crate::error::sql_parse_error)?;
            *expr = *inner;
        }
        Expr::Cast {
            binding: Some(binding),
            expr: operand,
            type_name: Some(_),
        } if matches!(binding.result.id.0, 20 | 21 | 23) => {
            if let Some(function) = binding
                .function
                .filter(|&id| syms.resolve_function_id(id, 1).is_some())
            {
                *expr = Expr::typed_call(
                    function,
                    vec![std::mem::take(operand)],
                    binding.result.id,
                    None,
                );
            } else if binding.source == binding.result
                && matches!(
                    &**operand,
                    Expr::Column { .. }
                        | Expr::Parameter(_)
                        | Expr::TypedCall { .. }
                        | Expr::TypedConst { .. }
                )
            {
                *expr = *std::mem::take(operand);
            }
        }
        Expr::FunctionCall {
            schema_expr,
            within_group,
            ..
        } if !schema_expr.lowered => {
            if let (Some(id), Some(_)) = (schema_expr.function, schema_expr.result) {
                if schema_expr.operator_id.is_some() {
                    lower_operator(expr);
                } else {
                    if !within_group.is_empty()
                        && matches!(Builtins.aggregate(id.0), Some(('h', _)))
                    {
                        return Err(crate::error::not_supported("hypothetical-set aggregate"));
                    }
                    schema_expr.syntax = None;
                    lower_function(expr, id.0).map_err(crate::error::sql_parse_error)?;
                }
            } else if schema_expr.field_notation {
                return Err(crate::error::not_supported("composite field selection"));
            }
        }
        Expr::TypedCall {
            operator: Some((_, syntax)),
            function,
            args,
            argument_types,
            ..
        } => {
            if syms.resolve_function_id(*function, args.len()).is_some() {
                for (ty, arg) in argument_types.iter_mut().zip(args) {
                    *ty = match &**arg {
                        Expr::FunctionCall { schema_expr, .. } if !schema_expr.lowered => None,
                        _ => arg.dialect_type(),
                    };
                }
            } else {
                // The core operator reads its own string input. Keep the
                // resolved type of NULL for the enclosing operator.
                for arg in args.iter_mut() {
                    if let Expr::Cast {
                        binding: Some(cast),
                        type_name: None,
                        expr: input,
                    } = &mut **arg
                    {
                        match &**input {
                            Expr::Literal(ast::Literal::Null) => {
                                **arg = Expr::TypedConst {
                                    value: ast::Literal::Null,
                                    ty: cast.result,
                                };
                            }
                            Expr::Literal(ast::Literal::String(_))
                                if crate::pg_type::built_in_type(i64::from(cast.result.id.0))
                                    .is_some() =>
                            {
                                **arg = *std::mem::take(input);
                            }
                            _ => {}
                        }
                    }
                }
                *expr = match *syntax {
                    ast::OperatorSyntax::Binary(op) => {
                        if op == ast::Operator::Concat
                            && turso_pg_catalog::PgProc::by_oid(function.0)
                                .is_some_and(|row| row.proname == "jsonb_concat")
                        {
                            return Err(crate::error::not_supported("jsonb concatenation"));
                        }
                        let [l, r]: [_; 2] = std::mem::take(args).try_into().unwrap();
                        Expr::Binary(l, op, r)
                    }
                    ast::OperatorSyntax::Prefix(op) => Expr::Unary(op, args.pop().unwrap()),
                };
            }
        }
        Expr::Parameter(p) => {
            if let Some(&ty) = params.get(&p.index.get()).filter(|&&t| t != 705) {
                *p = ast::Parameter::declared(p.index, schema_type_name(schema, ty)?);
            }
        }

        _ => {}
    }
    Ok(())
}

fn lower_core_argument(arg: &mut ast::Expr) {
    if let ast::Expr::Cast {
        binding: Some(cast),
        type_name: None,
        expr,
    } = arg
    {
        // Core cannot decode a value of a type declared in this database.
        if Builtins.pg_type(i64::from(cast.result.id.0)).is_some() {
            *arg = *std::mem::take(expr);
        }
    }
}

const UNKNOWN: ast::DialectType = ast::DialectType {
    id: ast::TypeId(705),
    modifier: ast::TypeMod::NONE,
};

fn lower(expr: &mut ast::Expr, ty: ast::DialectType) -> std::result::Result<(), ParseError> {
    use ast::Expr;
    match expr {
        Expr::Column {
            column: usize::MAX, ..
        } => return Err(ParseError::not_supported("whole-row reference")),
        Expr::Collate(arg, name) => match name.as_str().rsplit('\0').next().unwrap() {
            "default" => *expr = *std::mem::take(arg),
            "C" | "POSIX" | "ucs_basic" | "BINARY" => *name = ast::Name::from_string("BINARY"),
            _ => return Err(ParseError::not_supported("collation")),
        },
        Expr::Unary(ast::UnaryOperator::TruthTest { value, negated }, operand) => {
            let operand = std::mem::take(operand);
            *expr = match value {
                Some(v) => Expr::Binary(
                    operand,
                    if *negated {
                        ast::Operator::IsNot
                    } else {
                        ast::Operator::Is
                    },
                    Box::new(Expr::Literal(if *v {
                        ast::Literal::True
                    } else {
                        ast::Literal::False
                    })),
                ),
                None if *negated => Expr::NotNull(operand),
                None => Expr::IsNull(operand),
            };
        }
        Expr::Literal(ast::Literal::String(_)) if ty.id.0 == 25 => {
            *expr = Expr::Cast {
                binding: Some(ast::CastBinding {
                    function: None,
                    source: UNKNOWN,
                    result: ty,
                }),
                expr: Box::new(std::mem::take(expr)),
                type_name: None,
            };
        }
        _ => {}
    }
    Ok(())
}

fn lower_function(expr: &mut ast::Expr, oid: u32) -> std::result::Result<(), ParseError> {
    use ast::Expr;
    let Expr::FunctionCall {
        name,
        args,
        schema_expr,
        ..
    } = expr
    else {
        unreachable!()
    };
    let implementation = crate::procs::proc_with_oid(i64::from(oid))
        .filter(|r| r.name == name.as_str())
        .filter(|row| crate::procs::is_resolved(row.name));
    if let Some(row) = implementation {
        if crate::procs::UNIMPLEMENTED_SOURCES.contains(&row.source) {
            return Err(ParseError::not_supported(format!(
                "{}() with arguments of these types",
                row.name
            )));
        }
        *name = ast::Name::exact(row.source.to_owned());
        schema_expr.lowered = true;
    }

    Ok(())
}

fn lower_operator(expr: &mut ast::Expr) {
    use ast::Expr;
    let Expr::FunctionCall {
        schema_expr,
        args,
        name,
        ..
    } = expr
    else {
        unreachable!()
    };
    // NOT ILIKE is a single operator. A boolean NOT would reject
    // a set-valued operand and change which ORDER BY keys match.
    if schema_expr.operator.as_deref() == Some("!~~*") {
        schema_expr.operator = Some("~~*".into());
        *expr = Expr::Unary(ast::UnaryOperator::Not, Box::new(std::mem::take(expr)));
        return;
    }
    if let Some(op @ ("~*" | "!~*")) = schema_expr.operator.as_deref() {
        let [lhs, pattern]: [_; 2] = std::mem::take(args).try_into().unwrap();
        *expr = Expr::Like {
            lhs,
            not: op == "!~*",
            op: ast::LikeOperator::Regexp,
            rhs: Box::new(Expr::Binary(
                Box::new(Expr::Literal(ast::Literal::String("'(?i)'".into()))),
                ast::Operator::Concat,
                pattern,
            )),
            escape: None,
        };
        return;
    }
    if schema_expr.operator.as_deref() == Some("<@") {
        // Core executes containment in the opposite direction.
        let [left, right]: [Box<Expr>; 2] = std::mem::take(args).try_into().unwrap();
        *expr = Expr::Binary(right, ast::Operator::ArrayContains, left);
    }
}

pub(crate) fn type_name(conn: &Connection, oid: u32) -> Result<ast::Type> {
    schema_type_name(&conn.current_schema(), oid)
}

fn schema_type_name(schema: &Schema, oid: u32) -> Result<ast::Type> {
    let oid = i64::from(oid);
    let element = crate::pg_type::built_in_array_element(oid);
    let (name, array) = if let Some(ty) = element.or_else(|| crate::pg_type::built_in_type(oid)) {
        (ty.name.to_owned(), element.is_some())
    } else {
        let ty = crate::catalog::custom_type(schema, oid)
            .ok_or_else(|| crate::error::not_supported(format!("type {oid}")))?;
        (ty.def.stored_name().to_owned(), ty.array_oid == oid)
    };
    Ok(ast::Type {
        name,
        size: None,
        array_dimensions: u32::from(array),
    })
}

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
