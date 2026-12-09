//! The nodes the typer writes, over the PostgreSQL 18 catalog and a mock
//! engine.

use turso_ast::{
    self as ast, DialectType, FunctionId, TableInternalId, TypeId, TypeMod, TypingContext,
};
use turso_pg_typing::{
    type_expr, Builtins, CastRow, Catalog, FunctionRow, OperatorRow, TypeError, TypeRow,
    Unsupported,
};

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

fn typed(expr: ast::Expr, columns: &'static [u32]) -> Result<(ast::Expr, DialectType), TypeError> {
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
        Err(TypeError::Unsupported(Unsupported::NotImplemented))
    );
}

#[test]
fn a_node_outside_the_rules_makes_the_whole_expression_unsupported() {
    let string = ast::Expr::Literal(ast::Literal::String("'1'".to_string()));
    assert_eq!(
        typed(plus(column(0), string), &[INT4]),
        Err(TypeError::Unsupported(Unsupported::Node("String")))
    );
    assert_eq!(
        typed(column(0), &[]),
        Err(TypeError::Unsupported(Unsupported::ColumnType))
    );
    assert_eq!(
        typed(cast(number("1"), "bigint"), &[]),
        Err(TypeError::Unsupported(Unsupported::TypeName))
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

fn not(operand: ast::Expr) -> ast::Expr {
    ast::Expr::Unary(ast::UnaryOperator::Not, Box::new(operand))
}

/// IS NULL takes an argument of any type; NOT, AND and OR take boolean
/// arguments. Each keeps its node and gives boolean.
#[test]
fn a_null_test_and_a_bool_expr_keep_their_nodes() {
    let less = compare(column(0), ast::Operator::Less, number("2"));
    let (typed_less, _) = typed(less.clone(), &[INT8]).unwrap();
    assert_eq!(
        typed(ast::Expr::IsNull(Box::new(column(0))), &[INT8]),
        Ok((ast::Expr::IsNull(Box::new(column(0))), ty(16)))
    );
    assert_eq!(
        typed(not(less.clone()), &[INT8]),
        Ok((not(typed_less.clone()), ty(16)))
    );
    let and = |left, right| ast::Expr::Binary(Box::new(left), ast::Operator::And, Box::new(right));
    assert_eq!(
        typed(and(less, ast::Expr::NotNull(Box::new(column(0)))), &[INT8]),
        Ok((
            and(typed_less, ast::Expr::NotNull(Box::new(column(0)))),
            ty(16)
        ))
    );
}

/// pg_cast has no implicit or assignment cast from int4 to boolean, so
/// PostgreSQL raises 42804 for a NOT of an int4 (coerce_to_boolean).
#[test]
fn a_bool_expr_of_an_integer_is_not_boolean() {
    assert_eq!(
        typed(not(column(0)), &[INT4]),
        Err(TypeError::NotBoolean {
            construct: "NOT",
            found: ty(INT4),
        })
    );
}

/// IS NOT DISTINCT FROM (the binary IS) of two integers runs the engine's
/// IS, because the `=` of integer_ops is the engine's `=`. It gives boolean.
#[test]
fn is_distinct_from_of_integers_keeps_its_node() {
    let (expr, ty_of) = typed(compare(column(0), ast::Operator::Is, number("2")), &[INT8]).unwrap();
    assert_eq!(ty_of, ty(16));
    assert_eq!(
        expr,
        compare(column(0), ast::Operator::Is, typed_const("2", INT4))
    );
}

/// A boolean test (IS TRUE, IS UNKNOWN) takes a boolean argument.
#[test]
fn a_boolean_test_takes_a_boolean() {
    let test = |value| ast::Expr::BooleanTest {
        expr: Box::new(column(0)),
        not: false,
        value,
    };
    assert_eq!(
        typed(test(ast::TruthValue::Unknown), &[16]),
        Ok((test(ast::TruthValue::Unknown), ty(16)))
    );
    assert_eq!(
        typed(test(ast::TruthValue::True), &[INT4]),
        Err(TypeError::NotBoolean {
            construct: "IS TRUE",
            found: ty(INT4),
        })
    );
}

/// exprTypmod gives a CoalesceExpr the modifier of its arguments only when
/// they all have one modifier.
#[test]
fn coalesce_of_two_varchar_lengths_is_varchar_without_a_length() {
    const VARCHAR: u32 = 1043;
    // varchar(n) stores n + 4 (VARHDRSZ) as its modifier.
    fn varchar(length: i32) -> DialectType {
        DialectType {
            id: TypeId(VARCHAR),
            modifier: TypeMod(length + 4),
        }
    }
    struct Varchars;
    impl TypingContext for Varchars {
        fn column_type(&self, _table: TableInternalId, column: usize) -> Option<DialectType> {
            [varchar(5), varchar(10)].get(column).copied()
        }

        fn has_function(&self, _function: FunctionId, _arg_count: usize) -> bool {
            false
        }
    }
    let coalesce = |args: Vec<ast::Expr>| ast::Expr::FunctionCall {
        name: ast::Name::exact("COALESCE".to_string()),
        distinctness: None,
        args: args.into_iter().map(Box::new).collect(),
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    };
    let expr_type = |expr| turso_pg_typing::expr_type(&expr, &Builtins, &Varchars);
    assert_eq!(
        expr_type(coalesce(vec![column(0), column(0)])),
        Some(varchar(5))
    );
    assert_eq!(
        expr_type(coalesce(vec![column(0), column(1)])),
        Some(DialectType {
            id: TypeId(VARCHAR),
            modifier: TypeMod::NONE,
        })
    );
}

/// A domain over int4 and a domain over that domain, with the pg_type rows
/// that CREATE DOMAIN makes. The oids are not in the built-in catalog.
const DOMAIN: u32 = 90_001;
const DOMAIN_OF_DOMAIN: u32 = 90_002;

/// The PostgreSQL 18 catalog with the rows of [DOMAIN] and
/// [DOMAIN_OF_DOMAIN].
struct WithDomains;

impl turso_pg_typing::Catalog for WithDomains {
    fn type_oid(&self, name: &str) -> Option<u32> {
        Builtins.type_oid(name)
    }

    fn type_row(&self, oid: u32) -> Option<TypeRow> {
        let base = match oid {
            DOMAIN => INT4,
            DOMAIN_OF_DOMAIN => DOMAIN,
            _ => return Builtins.type_row(oid),
        };
        Some(TypeRow {
            kind: 'd',
            base,
            category: 'N',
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

fn typed_with_domains(
    expr: ast::Expr,
    columns: &'static [u32],
) -> Result<(ast::Expr, DialectType), TypeError> {
    type_expr(&expr, &WithDomains, &Engine(columns))
}

/// No operator takes a domain, so PostgreSQL picks the operator of the base
/// types (func_select_candidate), and the domain value is its argument.
#[test]
fn an_operator_on_a_domain_runs_the_operator_of_its_base_type() {
    assert_eq!(
        typed_with_domains(plus(column(0), column(1)), &[DOMAIN, DOMAIN_OF_DOMAIN]),
        Ok((
            call(
                proc("int4pl", &[INT4, INT4]),
                vec![column(0), column(1)],
                INT4
            ),
            ty(INT4)
        ))
    );
}

/// coerce_to_boolean names the domain, not the type it is based on.
#[test]
fn a_bool_expr_of_a_domain_over_an_integer_is_not_boolean() {
    assert_eq!(
        typed_with_domains(not(column(0)), &[DOMAIN_OF_DOMAIN]),
        Err(TypeError::NotBoolean {
            construct: "NOT",
            found: ty(DOMAIN_OF_DOMAIN),
        })
    );
}

/// Values of one domain have the domain as common type. Otherwise a domain
/// counts as its base type (select_common_type).
#[test]
fn the_common_type_of_a_domain_is_its_base_type() {
    let common = |inputs: &[u32]| {
        let inputs: Vec<DialectType> = inputs.iter().map(|&id| ty(id)).collect();
        turso_pg_typing::common_type(&inputs, &WithDomains)
    };
    assert_eq!(common(&[DOMAIN, DOMAIN]), Some(ty(DOMAIN)));
    assert_eq!(common(&[DOMAIN, INT4]), Some(ty(INT4)));
    assert_eq!(common(&[DOMAIN, DOMAIN_OF_DOMAIN]), Some(ty(INT4)));
    assert_eq!(common(&[DOMAIN, INT8]), Some(ty(INT8)));
}

/// A conversion from a domain to its base type only relabels the value, and
/// a conversion to a domain checks its constraints. The typer writes
/// neither. A conversion from a domain to another type runs the pg_cast
/// function of its base type.
#[test]
fn a_conversion_of_a_domain_runs_the_cast_of_its_base_type() {
    let coerce = |from: u32, to: u32| {
        turso_pg_typing::coerce(
            column(0),
            ty(from),
            ty(to),
            turso_pg_typing::Coercion::Implicit,
            &WithDomains,
            &Engine(&[]),
        )
    };
    assert_eq!(coerce(DOMAIN, INT4), Err(Unsupported::Cast));
    assert_eq!(coerce(INT4, DOMAIN), Err(Unsupported::Cast));
    assert_eq!(
        coerce(DOMAIN_OF_DOMAIN, INT8),
        Ok(call(proc("int8", &[INT4]), vec![column(0)], INT8))
    );
}
