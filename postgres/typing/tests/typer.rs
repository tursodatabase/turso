//! The nodes the typer writes, over the PostgreSQL 18 catalog and a mock
//! engine.

use turso_ast::{
    self as ast, DialectType, FunctionId, TableInternalId, TypeId, TypeMod, TypingContext,
};
use turso_pg_typing::resolve::ResolveError;
use turso_pg_typing::{type_expr, Builtins, Error, Unsupported};

const INT2: u32 = 21;
const INT4: u32 = 23;
const INT8: u32 = 20;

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
        ]
        .contains(&function)
    }

    fn is_sql_function_call(&self, _name: &str, _arg_count: usize) -> bool {
        false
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
        binding: None,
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
    ast::Expr::typed_call(
        function,
        args.into_iter().map(Box::new).collect(),
        TypeId(id),
        None,
    )
}

fn typed(expr: ast::Expr, columns: &'static [u32]) -> Result<(ast::Expr, DialectType), Error> {
    type_expr(&expr, &Builtins, &Engine(columns))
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
        Err(Error::Unsupported(Unsupported::NotImplemented))
    );
}

#[test]
fn a_node_outside_the_rules_makes_the_whole_expression_unsupported() {
    let string = ast::Expr::Literal(ast::Literal::String("'1'".to_string()));
    assert_eq!(
        typed(plus(column(0), string), &[INT4]),
        Err(Error::Unsupported(Unsupported::Node("String")))
    );
    assert_eq!(
        typed(column(0), &[]),
        Err(Error::Unsupported(Unsupported::ColumnType))
    );
    assert_eq!(
        typed(cast(number("1"), "bigint"), &[]),
        Err(Error::Unsupported(Unsupported::TypeName))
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
        ast::Expr::typed_call(
            proc("int84lt", &[INT8, INT4]),
            vec![Box::new(column(0)), Box::new(typed_const("2", INT4))],
            TypeId(16),
            Some(ast::Operator::Less),
        )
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

const UUID: u32 = 2950;
const INTERVAL: u32 = 1186;
const TIMESTAMPTZ: u32 = 1184;

fn function_call(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    ast::Expr::FunctionCall {
        name: ast::Name::exact(name.to_string()),
        distinctness: None,
        args: args.into_iter().map(Box::new).collect(),
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

fn string(text: &str) -> ast::Expr {
    ast::Expr::Literal(ast::Literal::String(format!("'{text}'")))
}

fn rejected(result: Result<(ast::Expr, DialectType), Error>) -> ResolveError {
    match result {
        Err(Error::Rejected(rejection)) => rejection,
        other => panic!("not a rejection: {other:?}"),
    }
}

#[test]
fn a_call_that_no_row_of_pg_proc_takes_is_rejected() {
    let upper = function_call("upper", vec![column(0)]);
    assert_eq!(rejected(typed(upper, &[TIMESTAMPTZ])).sqlstate(), "42883");
}

#[test]
fn a_cast_of_a_string_literal_has_the_type_of_the_cast() {
    let abs = function_call("abs", vec![cast(string("1 day"), "interval")]);
    assert_eq!(rejected(typed(abs, &[])).sqlstate(), "42883");
}

#[test]
fn the_fixed_parameters_of_a_variadic_row_are_checked() {
    let concat_ws = function_call("concat_ws", vec![column(0), string("x")]);
    assert_eq!(rejected(typed(concat_ws, &[UUID])).sqlstate(), "42883");
}

#[test]
fn a_call_that_a_row_takes_is_left_to_the_engine() {
    let abs = function_call("abs", vec![column(0)]);
    assert_eq!(
        typed(abs, &[INT4]),
        Err(Error::Unsupported(Unsupported::Call))
    );
}

#[test]
fn a_string_literal_argument_does_not_reject_the_call() {
    let upper = function_call("upper", vec![string("x")]);
    assert_eq!(
        typed(upper, &[]),
        Err(Error::Unsupported(Unsupported::Call))
    );
}

#[test]
fn a_name_that_pg_proc_lacks_is_not_judged() {
    for name in ["coalesce", "greatest", "json_group_array"] {
        let call = function_call(name, vec![column(0), column(0)]);
        assert_eq!(
            typed(call, &[INTERVAL]),
            Err(Error::Unsupported(Unsupported::Call)),
            "{name}"
        );
    }
}

#[test]
fn an_argument_that_the_typer_cannot_type_leaves_the_call_unjudged() {
    let upper = function_call("upper", vec![number("1.5")]);
    assert_eq!(
        typed(upper, &[]),
        Err(Error::Unsupported(Unsupported::Node("Numeric")))
    );
}

#[test]
fn an_input_function_receives_the_resolved_type_and_only_constant_text() {
    use turso_pg_typing::{analyze_expr, Inputs};
    let seen = std::cell::RefCell::new(Vec::new());
    let read = |oid, raw: &str| {
        seen.borrow_mut().push((oid, raw.to_owned()));
        Ok(())
    };
    let analyze = |expr| {
        analyze_expr(
            &expr,
            &Builtins,
            Inputs {
                read_literal: Some(&read),
                ..Default::default()
            },
        )
        .unwrap()
    };
    assert_eq!(analyze(string("1")).ty.id.0, 705);
    assert_eq!(analyze(cast(string("can''t"), "text")).ty.id.0, 25);
    assert_eq!(analyze(cast(cast(string("9"), "text"), "int4")).ty.id.0, 23);
    assert_eq!(
        analyze(cast(ast::Expr::Literal(ast::Literal::Null), "uuid"))
            .ty
            .id
            .0,
        2950
    );
    assert_eq!(
        seen.into_inner(),
        [(25, "can't".to_owned()), (25, "9".to_owned())]
    );
}

#[test]
fn a_catalog_type_needs_no_runtime_input_function() {
    use turso_pg_typing::{analyze_expr, Inputs};
    for (name, oid) in [("point", 600), ("money", 790)] {
        let tree =
            analyze_expr(&cast(string("unread"), name), &Builtins, Inputs::default()).unwrap();
        assert_eq!(tree.ty.id.0, oid);
    }
}

#[test]
fn unknown_inputs_have_text_as_their_common_type() {
    let unknown = ty(705);
    assert_eq!(
        turso_pg_typing::common_type(&[unknown, unknown], &Builtins),
        Some(ty(25))
    );
}
