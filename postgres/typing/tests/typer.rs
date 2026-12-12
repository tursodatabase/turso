//! The nodes the typer writes, over the PostgreSQL 18 catalog and a mock
//! engine.

use turso_ast::{
    self as ast, DialectType, FunctionId, TableInternalId, TypeId, TypeMod, TypingContext,
};
use turso_pg_typing::{
    type_expr, Builtins, CastRow, Catalog, Error, FunctionRow, OperatorRow, Rejection, Unsupported,
};

const INT2: u32 = 21;
const INT4: u32 = 23;
const INT8: u32 = 20;
const FLOAT8: u32 = 701;

/// One table with columns of these types. The engine runs only int4pl(int4,
/// int4), int24pl(int2, int4), int8(int4), int84lt(int8, int4) and
/// int4ne(int4, int4).
struct Engine(&'static [u32]);

impl TypingContext for Engine {
    fn column_type(&self, _table: TableInternalId, column: usize) -> Option<DialectType> {
        self.0.get(column).map(|&id| ty(id))
    }

    fn has_function(&self, function: FunctionId, _arg_count: usize) -> bool {
        [
            proc("int4pl", &[INT4, INT4]),
            proc("int24pl", &[INT2, INT4]),
            proc("int8", &[INT4]),
            proc("int84lt", &[INT8, INT4]),
            proc("int4ne", &[INT4, INT4]),
            proc("float8up", &[FLOAT8]),
        ]
        .contains(&function)
    }
}

/// The pg_proc row with this name and these argument types.
fn proc(name: &str, arguments: &[u32]) -> FunctionId {
    turso_pg_catalog::PG_PROC
        .iter()
        .find(|row| row.proname == name && row.proargtypes == arguments)
        .map(|row| FunctionId(row.oid))
        .expect("pg_proc has the function")
}

fn ty(id: u32) -> DialectType {
    DialectType {
        id: TypeId(id),
        modifier: TypeMod::NONE,
    }
}

fn number(text: &str) -> ast::Expr {
    ast::Expr::Literal(ast::Literal::Numeric(text.to_string()))
}

fn column(index: usize) -> ast::Expr {
    ast::Expr::Column {
        database: None,
        table: TableInternalId::from(1),
        column: index,
        is_rowid_alias: false,
    }
}

fn cast(expr: ast::Expr, name: &str) -> ast::Expr {
    ast::Expr::Cast {
        expr: Box::new(expr),
        type_name: Some(ast::Type {
            name: name.to_string(),
            size: None,
            array_dimensions: 0,
        }),
    }
}

fn plus(left: ast::Expr, right: ast::Expr) -> ast::Expr {
    ast::Expr::Binary(Box::new(left), ast::Operator::Add, Box::new(right))
}

fn typed_const(text: &str, id: u32) -> ast::Expr {
    ast::Expr::TypedConst {
        value: ast::Literal::Numeric(text.to_string()),
        ty: ty(id),
    }
}

fn call(function: FunctionId, args: Vec<ast::Expr>, id: u32) -> ast::Expr {
    ast::Expr::TypedCall {
        function,
        args: args.into_iter().map(Box::new).collect(),
        result: TypeId(id),
        comparison: None,
    }
}

/// The catalog of PostgreSQL 18 with the input functions of int4 and float8,
/// which read a number and refuse any other text.
struct WithInputs;

impl Catalog for WithInputs {
    fn type_oid(&self, name: &str) -> Option<u32> {
        Builtins.type_oid(name)
    }

    fn operators(&self, name: &str) -> Vec<OperatorRow> {
        Builtins.operators(name)
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        Builtins.cast(source, target)
    }

    fn type_category(&self, oid: u32) -> Option<(char, bool)> {
        Builtins.type_category(oid)
    }

    fn function(&self, oid: u32) -> Option<FunctionRow> {
        Builtins.function(oid)
    }

    fn type_name(&self, oid: u32) -> Option<String> {
        turso_pg_catalog::PG_TYPE
            .iter()
            .find(|row| row.oid == oid)
            .map(|row| row.typname.to_string())
    }

    fn constant(&self, ty: u32, text: &str) -> Result<Option<ast::Literal>, Rejection> {
        if ty != INT4 && ty != FLOAT8 {
            return Ok(None);
        }
        match text.trim().parse::<f64>() {
            Ok(_) => Ok(Some(ast::Literal::Numeric(text.trim().to_string()))),
            Err(_) => Err(Rejection {
                sqlstate: "22P02",
                message: format!("invalid input syntax: \"{text}\""),
                hint: None,
            }),
        }
    }

    fn comparison(&self, operator: u32) -> Option<ast::Operator> {
        Builtins.comparison(operator)
    }
}

fn typed(
    expr: ast::Expr,
    columns: &'static [u32],
) -> Result<(ast::Expr, DialectType), Unsupported> {
    type_expr(&expr, &Builtins, &Engine(columns)).map_err(|error| match error {
        Error::Unsupported(reason) => reason,
        Error::Rejected(rejection) => panic!("rejected: {rejection:?}"),
    })
}

fn typed_with_inputs(
    expr: ast::Expr,
    columns: &'static [u32],
) -> Result<(ast::Expr, DialectType), Error> {
    type_expr(&expr, &WithInputs, &Engine(columns))
}

fn string(text: &str) -> ast::Expr {
    ast::Expr::Literal(ast::Literal::String(format!("'{text}'")))
}

fn prefix(op: ast::UnaryOperator, operand: ast::Expr) -> ast::Expr {
    ast::Expr::Unary(op, Box::new(operand))
}

#[test]
fn an_integer_constant_is_int4_when_it_fits_in_32_bits() {
    assert_eq!(
        typed(number("1"), &[]),
        Ok((typed_const("1", INT4), ty(INT4)))
    );
    assert_eq!(
        typed(number("-2147483648"), &[]),
        Ok((typed_const("-2147483648", INT4), ty(INT4)))
    );
    assert_eq!(
        typed(number("3000000000"), &[]),
        Ok((typed_const("3000000000", INT8), ty(INT8)))
    );
}

#[test]
fn an_operator_runs_the_function_of_its_pg_operator_row() {
    assert_eq!(
        typed(plus(column(0), number("1")), &[INT4]),
        Ok((
            call(
                proc("int4pl", &[INT4, INT4]),
                vec![column(0), typed_const("1", INT4)],
                INT4
            ),
            ty(INT4)
        ))
    );
    assert_eq!(
        typed(plus(column(0), column(1)), &[INT2, INT4]),
        Ok((
            call(
                proc("int24pl", &[INT2, INT4]),
                vec![column(0), column(1)],
                INT4
            ),
            ty(INT4)
        ))
    );
}

#[test]
fn a_cast_to_the_type_of_its_operand_is_the_operand() {
    assert_eq!(
        typed(cast(number("2"), "int4"), &[]),
        Ok((typed_const("2", INT4), ty(INT4)))
    );
}

#[test]
fn a_cast_runs_the_function_of_its_pg_cast_row() {
    assert_eq!(
        typed(cast(column(0), "int8"), &[INT4]),
        Ok((call(proc("int8", &[INT4]), vec![column(0)], INT8), ty(INT8)))
    );
}

#[test]
fn a_function_that_the_engine_does_not_run_is_unsupported() {
    // int8pl is PostgreSQL's int8 + int8.
    assert_eq!(
        typed(plus(column(0), column(0)), &[INT8]),
        Err(Unsupported::NotImplemented)
    );
}

#[test]
fn a_node_outside_the_rules_makes_the_whole_expression_unsupported() {
    assert_eq!(
        typed(
            plus(column(0), ast::Expr::Literal(ast::Literal::True)),
            &[INT4]
        ),
        Err(Unsupported::Node("True"))
    );
    assert_eq!(typed(column(0), &[]), Err(Unsupported::ColumnType));
    assert_eq!(
        typed(cast(number("1"), "bigint"), &[]),
        Err(Unsupported::TypeName)
    );
}

/// The binder types an aggregate call before the expression that holds it,
/// so the typer sees typed nodes again and keeps them.
#[test]
fn a_typed_expression_keeps_its_nodes() {
    let (typed_once, ty_once) = typed(plus(column(0), number("1")), &[INT4]).unwrap();
    assert_eq!(
        typed(typed_once.clone(), &[INT4]),
        Ok((typed_once, ty_once))
    );
}

fn compare(left: ast::Expr, op: ast::Operator, right: ast::Expr) -> ast::Expr {
    ast::Expr::Binary(Box::new(left), op, Box::new(right))
}

/// A comparison of the btree family integer_ops records its btree strategy
/// (pg_amop.amopstrategy). `<>` has none, and records the negation of its
/// negator `=`.
#[test]
fn a_btree_comparison_records_the_comparison_it_makes() {
    let (expr, ty_of) = typed(
        compare(column(0), ast::Operator::Less, number("2")),
        &[INT8],
    )
    .unwrap();
    assert_eq!(ty_of, ty(16));
    assert_eq!(
        expr,
        ast::Expr::TypedCall {
            function: proc("int84lt", &[INT8, INT4]),
            args: vec![Box::new(column(0)), Box::new(typed_const("2", INT4))],
            result: TypeId(16),
            comparison: Some(ast::Operator::Less),
        }
    );
    let (expr, _) = typed(
        compare(column(0), ast::Operator::NotEquals, number("2")),
        &[INT4],
    )
    .unwrap();
    assert!(
        matches!(
            expr,
            ast::Expr::TypedCall {
                comparison: Some(ast::Operator::NotEquals),
                ..
            }
        ),
        "{expr:?}"
    );
}

/// A string literal has the type unknown. An operand of another type gives it
/// that type (binary_oper_exact), and the input function of the type reads it.
#[test]
fn a_string_literal_is_read_as_the_type_of_the_other_operand() {
    assert_eq!(
        typed_with_inputs(plus(column(0), string("2")), &[INT4]),
        Ok((
            call(
                proc("int4pl", &[INT4, INT4]),
                vec![column(0), typed_const("2", INT4)],
                INT4
            ),
            ty(INT4)
        ))
    );
}

/// The operands that are all unknown have the candidates of a category: the
/// preferred type of it when a candidate has it, so `+'5.0'` is float8 + .
#[test]
fn the_operands_of_unknown_type_take_the_preferred_type_of_their_category() {
    assert_eq!(
        typed_with_inputs(prefix(ast::UnaryOperator::Positive, string("5.0")), &[]),
        Ok((
            call(
                proc("float8up", &[FLOAT8]),
                vec![typed_const("5.0", FLOAT8)],
                FLOAT8
            ),
            ty(FLOAT8)
        ))
    );
}

#[test]
fn a_string_literal_that_the_input_function_refuses_is_rejected() {
    let rejected = typed_with_inputs(prefix(ast::UnaryOperator::Positive, string("abc")), &[]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r)) if r.sqlstate == "22P02"),
        "{rejected:?}"
    );
}

#[test]
fn operands_of_unknown_type_that_candidates_of_several_categories_take_are_ambiguous() {
    let rejected = typed_with_inputs(prefix(ast::UnaryOperator::Negative, string("5")), &[]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r))
            if r.sqlstate == "42725" && r.message == "operator is not unique: - unknown"),
        "{rejected:?}"
    );
    let rejected = typed_with_inputs(plus(string("1"), string("2")), &[]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r))
            if r.sqlstate == "42725" && r.message == "operator is not unique: unknown + unknown"),
        "{rejected:?}"
    );
}

#[test]
fn a_string_literal_that_the_catalog_cannot_read_is_unsupported() {
    assert_eq!(
        typed(prefix(ast::UnaryOperator::Positive, string("5.0")), &[]),
        Err(Unsupported::Constant)
    );
}

#[test]
fn null_is_a_constant_of_unknown_type_that_an_operator_converts() {
    let null = ast::Expr::Literal(ast::Literal::Null);
    assert_eq!(
        typed_with_inputs(plus(column(0), null.clone()), &[INT4]),
        Ok((
            call(
                proc("int4pl", &[INT4, INT4]),
                vec![
                    column(0),
                    ast::Expr::TypedConst {
                        value: ast::Literal::Null,
                        ty: ty(INT4)
                    }
                ],
                INT4
            ),
            ty(INT4)
        ))
    );
    let rejected = typed_with_inputs(prefix(ast::UnaryOperator::Negative, null), &[]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r)) if r.sqlstate == "42725"),
        "{rejected:?}"
    );
}

/// A cast of a string literal is the constant case of coerce_type: the input
/// function reads the text, and a text that is not a value fails.
#[test]
fn a_cast_of_a_string_literal_is_read_by_the_input_function() {
    assert_eq!(
        typed_with_inputs(cast(string("2"), "int4"), &[]),
        Ok((typed_const("2", INT4), ty(INT4)))
    );
    let rejected = typed_with_inputs(cast(string("x"), "int4"), &[]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r)) if r.sqlstate == "22P02"),
        "{rejected:?}"
    );
}

/// No operator takes the types: PostgreSQL's op_error.
#[test]
fn no_operator_for_the_type_of_an_operand_is_rejected() {
    let rejected = typed_with_inputs(prefix(ast::UnaryOperator::Positive, column(0)), &[16]);
    assert!(
        matches!(&rejected, Err(Error::Rejected(r))
            if r.sqlstate == "42883" && r.message == "operator does not exist: + bool"),
        "{rejected:?}"
    );
}
