//! Structural checks use the tree recorded by an ordinary prepare.
//! A completed tree may still fail a later execution check.
use super::*;
use turso_pg_typing::Kind;

fn recorded(conn: &Connection, sql: &str) -> Analysis {
    let state = observation(conn.inner()).unwrap();
    let result = conn.prepare(sql);
    if let Err(error) = result {
        assert_eq!(error.sqlstate, "0A000", "{sql}: {error:?}");
    }
    let tree = state
        .tree
        .lock()
        .unwrap()
        .take()
        .unwrap_or_else(|| panic!("no tree for {sql}"));
    tree.validate(state.catalog.as_ref().unwrap())
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    tree
}

#[test]
#[ignore = "requires PG_DSN"]
fn result_modifiers_and_collations() {
    let pg = LivePg::connect_from_env().unwrap();
    let conn = fixture(
        &pg,
        r#"CREATE TABLE ty(v varchar(5) COLLATE "C", n numeric(9,2))"#,
        true,
    );
    // PREPARE exposes only the OIDs. A view also records the length,
    // precision and collation without executing the expression.
    for (i, sql) in [
        "SELECT v, v::varchar, v::varchar(5), n, n::numeric FROM ty",
        "SELECT coalesce(v,v), greatest(n,n), nullif(v,v) FROM ty",
        "SELECT ARRAY[v], (ARRAY[v]::varchar[])[1], ARRAY(SELECT n FROM ty) AS nums FROM ty",
        "SELECT (SELECT v) AS s, (ROW(v,n)).f2 FROM ty",
        "SELECT min(v), array_agg(v), percentile_disc(0.5) WITHIN GROUP (ORDER BY v) FROM ty",
        "SELECT lag(v) OVER (), first_value(n) OVER () FROM ty",
        "SELECT v FROM ty UNION ALL SELECT v FROM ty",
        r#"SELECT v COLLATE "POSIX" FROM ty"#,
    ]
    .iter()
    .enumerate()
    {
        let tree = recorded(&conn, sql);
        let targets = &tree.query.targets;
        let names = (1..=targets.len())
            .map(|n| format!("c{n}"))
            .collect::<Vec<_>>()
            .join(",");
        let rows = pg
            .query(&format!(
                "CREATE TEMP VIEW metadata{i} ({names}) AS {sql};
                 SELECT atttypid, atttypmod, attcollation FROM pg_attribute
                 WHERE attrelid='pg_temp.metadata{i}'::regclass AND attnum > 0 ORDER BY attnum"
            ))
            .unwrap();
        assert_eq!(targets.len(), rows.len(), "{sql}");
        for (target, row) in targets.iter().zip(rows) {
            assert_eq!(
                [
                    Some(target.ty.id.0.to_string()),
                    Some(target.ty.modifier.0.to_string()),
                    Some(target.collation.to_string()),
                ],
                row.as_slice(),
                "{sql}"
            );
        }
    }
}

#[test]
#[ignore = "requires PG_DSN"]
fn intermediate_types() {
    let pg = LivePg::connect_from_env().unwrap();
    let conn = fixture(
        &pg,
        include_str!("syntax.cases").lines().next().unwrap(),
        true,
    );
    let check = |sql: &str, inspect: fn(&Analysis)| inspect(&recorded(&conn, sql));
    check(
        "WITH RECURSIVE x(n,k) AS (SELECT 1, 'ab'::character(2) UNION ALL SELECT n+1, 'xy'::character(2) FROM x WHERE n<3) SELECT k FROM x",
        |tree| assert_eq!(tree.query.targets[0].ty.modifier.0, 6),
    );
    check(
        "SELECT y, y::varchar, coalesce(y,y), y::varchar(5), (ARRAY[y]::varchar[])[1] FROM ty",
        |tree| {
            let columns = &tree.query.targets;
            assert_eq!(columns[0].ty.modifier.0, 9);
            assert_eq!(columns[1].ty.modifier.0, -1);
            assert_eq!(columns[1].collation, columns[0].collation);
            assert_eq!(columns[2].ty, columns[0].ty);
            assert_eq!(columns[3].ty, columns[0].ty);
            assert_eq!(columns[4].ty, columns[1].ty);
        },
    );
    check(
        "SELECT rank(1,'a') WITHIN GROUP (ORDER BY 2::bigint,y) FROM ty",
        |tree| {
            let rank = &tree.query.targets[0];
            assert_eq!(rank.argument_types, [20, 1043, 20, 1043]);
        },
    );
    check(
        r#"SELECT rank('a' COLLATE "POSIX") WITHIN GROUP (ORDER BY y),
                  mode() WITHIN GROUP (ORDER BY y) FROM ty"#,
        |tree| {
            let rank = &tree.query.targets[0];
            let mode = &tree.query.targets[1];
            assert_eq!(rank.input_collation, 0);
            assert_ne!(rank.children[0].collation, 0);
            assert_eq!(rank.children[0].collation, rank.children[1].collation);
            assert_ne!(rank.children[1].collation, mode.input_collation);
            assert_eq!(mode.input_collation, mode.children[0].collation);
        },
    );
    check(
        "SELECT count('a'), count(DISTINCT 'a'), count('a' ORDER BY 'a')",
        |tree| {
            // parse_agg.c collects aggargtypes after it resolves the sort keys.
            let calls = &tree.query.targets;
            assert_eq!(calls[0].argument_types, [705]);
            assert_eq!(calls[1].argument_types, [25]);
            assert_eq!(calls[2].argument_types, [25]);
        },
    );
    check(
        r#"SELECT min(y ORDER BY y COLLATE "POSIX"), min(y) FROM ty"#,
        |tree| {
            let [ordered, plain] = tree.query.targets.as_slice() else {
                panic!("expected two aggregates")
            };
            assert_eq!(ordered.collation, plain.collation);
            assert_eq!(ordered.input_collation, plain.input_collation);
        },
    );
}
#[test]
fn unsupported_forms_stop_before_planning() {
    let conn = open();
    conn.execute("CREATE TABLE ty(x int,y varchar(5),j jsonb)")
        .unwrap();
    for sql in [
        "SELECT 1 BETWEEN SYMMETRIC 2::int8 AND 0::int4",
        "SELECT 1 NOT BETWEEN SYMMETRIC 2::int8 AND 0::int4",
        "SELECT (ROW(x,y)).* FROM ty",
        "SELECT grouping(x) FROM ty GROUP BY GROUPING SETS ((x,y),(x),())",
        "SELECT JSON_OBJECT('x' VALUE $1, 'j' VALUE j) FROM ty",
        "SELECT x FROM ty TABLESAMPLE SYSTEM($1) REPEATABLE ($2)",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}

#[test]
#[ignore = "requires PG_DSN"]
fn typed_children_without_execution() {
    let pg = LivePg::connect_from_env().unwrap();
    let conn = fixture(
        &pg,
        r#"CREATE TABLE ty (v varchar(5) COLLATE "C", i int)"#,
        true,
    );
    let s = snapshot(conn.inner()).unwrap();
    let sql = "SELECT 'a', NULL, pg_typeof('a'), pg_typeof(NULL), abs(i), abs(i::bigint),
        array_append(ARRAY[i],2::bigint), (i+1)::bigint IS NULL, $1+i, v, coalesce(v,v),
        CASE WHEN true THEN v ELSE v END, nullif(v,v), ARRAY[v,v] FROM ty";
    let mut tree = recorded(&conn, sql);
    let t = &tree.query.targets;
    assert_eq!((t[0].ty.id.0, t[1].ty.id.0), (25, 25));
    for call in &t[2..4] {
        assert_eq!(call.children[0].ty.id.0, 705);
        assert_eq!(call.argument_types, [705]);
    }
    assert_ne!(t[4].kind, t[5].kind);
    assert_eq!(t[4].argument_types, [23]);
    assert_eq!(t[5].argument_types, [20]);
    assert_eq!(t[6].argument_types, [1016, 20]);
    assert_eq!(t[6].children[0].children[0].ty.id.0, 1007);
    assert_eq!(tree.parameters, [23]);
    assert!(matches!(
        t[7].children[0].children[0].kind,
        Kind::Operator { oid: 551, .. }
    ));

    pg.query(
        "CREATE TEMP VIEW observed AS SELECT v, coalesce(v,v) AS c,
        CASE WHEN true THEN v ELSE v END AS k,nullif(v,v) AS n, ARRAY[v,v] AS a FROM ty",
    )
    .unwrap();
    let attrs = pg
        .query(
            "SELECT atttypid,atttypmod,attcollation FROM pg_attribute
          WHERE attrelid='observed'::regclass AND attnum>0 ORDER BY attnum",
        )
        .unwrap();
    assert_eq!(attrs.len(), t[9..].len());
    for (node, row) in t[9..].iter().zip(attrs) {
        assert_eq!(
            vec![
                Some(node.ty.id.0.to_string()),
                Some(node.ty.modifier.0.to_string()),
                Some(node.collation.to_string())
            ],
            row,
            "{node:?}"
        );
    }
    // A plausible result OID is still invalid for the selected function.
    let original = tree.query.targets[4].ty;
    tree.query.targets[4].ty.id.0 = 25;
    assert!(tree.validate(s).is_err());
    tree.query.targets[4].ty = original;
    // Keep the correct boolean parent and replace a child with a valid
    // but incorrect type. A result-only comparison would accept this.
    tree.query.targets[7].children[0].ty.id.0 = 25;

    assert!(tree.validate(s).is_err());
    let stmt = conn.prepare_with_types("SELECT $1, $2", &[20, 16]).unwrap();
    assert_eq!(
        describe(&stmt, "declared parameters"),
        (vec![20, 16], vec![20, 16])
    );
}

// PostgreSQL PREPARE refuses DDL. Test the production entry point
// directly. Preparing these commands must leave the schema unchanged.
#[test]
fn definition_expressions() {
    let conn = open();
    conn.execute("CREATE TABLE ty(i int,t text)").unwrap();
    for sql in [
        "CREATE TABLE t (i integer DEFAULT '1', t text CHECK(length(t)>0), CHECK(i>0))",
        "ALTER TABLE ty ADD COLUMN v varchar(12) DEFAULT 'v'",
        "ALTER TABLE ty ADD CHECK (i>0)",
        "CREATE TABLE t (i integer, g bigint GENERATED ALWAYS AS (i+1) STORED)",
        "CREATE DOMAIN id AS int DEFAULT '3' CHECK (VALUE>0)",
        "CREATE TABLE t (i int, j int GENERATED ALWAYS AS (i+1) STORED, CHECK (j>0))",
        "CREATE POLICY pol ON ty USING (i>0) WITH CHECK (t IS NOT NULL)",
    ] {
        conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    for sql in [
        "CREATE DOMAIN d AS int[] CHECK (VALUE[1] > 0)",
        "CREATE DOMAIN d AS varchar(4) DEFAULT 'test'",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}

#[test]
fn subqueries_in_definitions() {
    let conn = open();
    conn.execute("CREATE TABLE ty(i int)").unwrap();
    for sql in [
        "CREATE TABLE t (a int CHECK (a > (SELECT 1)))",
        "CREATE TABLE t (a int DEFAULT (SELECT 1))",
        "CREATE DOMAIN d AS int CHECK (VALUE > (SELECT 1))",
        "ALTER TABLE ty ADD COLUMN j int DEFAULT (SELECT 1)",
        "ALTER TABLE ty ADD CHECK (i > (SELECT 1))",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}

fn observe_bindings(conn: &Connection) -> &Observation {
    let state = crate::session::session_state(conn.inner()).unwrap();
    state
        .oracle
        .set(Observation {
            expressions: Some(Mutex::default()),
            ..Default::default()
        })
        .unwrap_or_else(|_| unreachable!());
    observation(conn.inner()).unwrap()
}

#[test]
fn prepare_observes_calls_before_execution_rewrites() {
    use turso_core::ast::Expr;
    let conn = open();
    let state = observe_bindings(&conn);
    let stmt = conn
        .prepare("SELECT pg_typeof(abs(1::bigint)), sqrt(1)")
        .unwrap();
    assert_eq!(stmt.result_type(0).unwrap().id.0, 2206);
    let expressions = state.expressions.as_ref().unwrap().lock().unwrap();
    let [Expr::FunctionCall {
        args, schema_expr, ..
    }, sqrt] = &expressions[..]
    else {
        panic!("expected pg_typeof, got {expressions:?}");
    };
    assert_eq!(
        schema_expr.function,
        Some(turso_core::ast::FunctionId(1619))
    );
    assert_eq!(schema_expr.result.unwrap().id.0, 2206);
    assert_eq!(args.len(), 1);
    assert_eq!(args[0].dialect_type().unwrap().id.0, 20);
    let Expr::FunctionCall { schema_expr, .. } = &*args[0] else {
        panic!("expected abs")
    };
    assert_eq!(
        schema_expr.function,
        Some(turso_core::ast::FunctionId(1396))
    );
    let tree = state.tree.lock().unwrap();
    let call = &tree.as_ref().unwrap().query.targets[1];
    assert_eq!(sqrt.dialect_type(), Some(call.ty));
    assert_eq!(call.argument_types, [701]);
    let cast = &call.children[0];
    assert!(matches!(
        cast.kind,
        Kind::Coerce(turso_pg_typing::resolve::ArgCoercion::Function(316))
    ));
    assert_eq!(cast.ty.id.0, 701);
    assert_eq!(cast.children[0].ty.id.0, 23);
}

#[test]
fn bound_ast_owns_the_call_and_argument_conversions() {
    use turso_core::ast::{Expr, FunctionId};
    let conn = open();
    let state = observe_bindings(&conn);
    conn.execute("CREATE TABLE ty(i int)").unwrap();
    conn.prepare("SELECT sqrt(1), '1' + 2, abs($1::bigint), float8(i), int4('42') FROM ty")
        .unwrap();
    let expressions = state.expressions.as_ref().unwrap().lock().unwrap();
    let [sqrt, add, abs, converted, literal] = expressions.as_slice() else {
        panic!("expected five targets")
    };
    let Expr::FunctionCall {
        schema_expr, args, ..
    } = sqrt
    else {
        panic!("sqrt must carry its own binding: {sqrt:?}")
    };
    assert_eq!(schema_expr.function, Some(FunctionId(1344)));
    assert_eq!(sqrt.dialect_type().unwrap().id.0, 701);
    let Expr::Cast {
        binding: Some(cast),
        expr,
        ..
    } = &*args[0]
    else {
        panic!("expected int4 to float8")
    };
    assert_eq!((cast.source.id.0, cast.result.id.0), (23, 701));
    assert_eq!(cast.function, Some(FunctionId(316)));
    assert_eq!(expr.dialect_type().unwrap().id.0, 23);
    let Expr::TypedCall {
        operator: Some((551, _)),
        function: FunctionId(177),
        args,
        ..
    } = add
    else {
        panic!("expected int4pl: {add:?}")
    };
    assert_eq!(add.dialect_type().unwrap().id.0, 23);
    assert_eq!(args[0].dialect_type().unwrap().id.0, 23);
    assert_eq!(args[1].dialect_type().unwrap().id.0, 23);
    let Expr::FunctionCall { schema_expr, .. } = abs else {
        panic!("expected abs")
    };
    assert_eq!(schema_expr.function, Some(FunctionId(1396)));
    assert_eq!(abs.dialect_type().unwrap().id.0, 20);
    for (expr, source, target, function) in [
        (converted, 23, 701, Some(FunctionId(316))),
        (literal, 705, 23, None),
    ] {
        let Expr::Cast {
            binding: Some(cast),
            ..
        } = expr
        else {
            panic!("expected a resolved cast: {expr:?}");
        };
        assert_eq!((cast.source.id.0, cast.result.id.0), (source, target));
        assert_eq!(cast.function, function);
    }
}

#[test]
fn invalid_queries_do_not_lower_their_targets() {
    let conn = open();
    conn.execute("CREATE TABLE ty(n int)").unwrap();
    let state = observe_bindings(&conn);
    for (sql, code) in [
        ("VALUES (abs(1)), (false)", "42804"),
        ("VALUES (abs(1)), ($2)", "42P18"),
        ("SELECT n, bit_xor(n) FROM ty", "42803"),
        ("SELECT pg_typeof(abs($2::bigint))", "42P18"),
        ("SELECT pg_typeof(n) FROM ty WHERE n", "42804"),
        ("SELECT pg_typeof(n) FROM ty LIMIT true", "42804"),
        (
            "SELECT pg_typeof(n), row_number() OVER (ORDER BY bad) FROM ty",
            "42703",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
        assert!(
            state
                .expressions
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .is_empty(),
            "lowered an invalid query: {sql}"
        );
    }
}

#[test]
fn subquery_comparison_preserves_bound_columns() {
    use turso_core::ast::Expr;
    let conn = open();
    conn.execute("CREATE TABLE ty(n int, m int)").unwrap();
    let state = observe_bindings(&conn);
    conn.prepare("SELECT (SELECT n FROM ty) AS z, (SELECT n FROM ty) AS z ORDER BY z")
        .unwrap();
    let tree = state.tree.lock().unwrap().take().unwrap();
    let expressions = state.expressions.as_ref().unwrap().lock().unwrap();
    let columns: Vec<_> = expressions
        .iter()
        .filter_map(|e| {
            let Expr::Resolved { expr, ty } = e else {
                return None;
            };
            let Expr::Column { table, .. } = &**expr else {
                return None;
            };
            Some((usize::from(*table), *ty))
        })
        .collect();
    assert_eq!(columns.len(), 2);
    assert_ne!(columns[0].0, columns[1].0);
    assert_eq!(tree.query.targets[0], tree.query.targets[1]);
    for ((id, bound), target) in columns.into_iter().zip(&tree.query.targets) {
        let column = &target.children[0];
        assert!(matches!(column.kind, Kind::Column { relation, .. } if relation == id));
        assert_eq!(bound, column.ty);
    }
    drop(expressions);
    conn.prepare("SELECT (SELECT (SELECT a.n) FROM ty a) AS z, (SELECT (SELECT a.n) FROM ty a) AS z ORDER BY z").unwrap();
    for bad in [
        "SELECT (SELECT n FROM ty) AS z, (SELECT m FROM ty) AS z ORDER BY z",
        "SELECT (SELECT a.n) AS z, (SELECT b.n) AS z FROM ty a, ty b ORDER BY z",
        "SELECT (SELECT a.n FROM ty a, ty b) AS z, (SELECT b.n FROM ty a, ty b) AS z ORDER BY z",
    ] {
        assert_eq!(conn.prepare(bad).err().expect(bad).sqlstate, "42702");
    }
}
