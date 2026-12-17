use turso_pg::{Connection, DatabaseOpts, ExecutionMode, OpenFlags};

fn connect() -> Connection {
    connect_with(ExecutionMode::Storage)
}

fn connect_with(execution: ExecutionMode) -> Connection {
    let (_io, db) = turso_pg::open_database_with_execution_mode(
        ":memory:",
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
        execution,
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    conn.execute("CREATE TABLE t (n int4)").unwrap();
    conn
}

/// The instructions of `sql`, one per line.
fn program(conn: &Connection, sql: &str) -> Vec<String> {
    let statement = conn.inner().prepare(sql).unwrap();
    statement
        .get_program()
        .insns
        .iter()
        .map(|insn| format!("{insn:?}"))
        .collect()
}

/// Asserts that `sql` runs int4mul once and no cast. Casting an int4 to int4
/// emits no cast, as in PostgreSQL. Untyped, `*` also runs int4mul, so the
/// missing cast is what shows the expression was typed.
fn assert_typed(conn: &Connection, sql: &str) {
    let program = program(conn, sql);
    let functions: Vec<&String> = program
        .iter()
        .filter(|insn| insn.starts_with("Function"))
        .collect();
    assert_eq!(functions.len(), 1, "{sql}: {program:#?}");
    assert!(functions[0].contains("int4mul"), "{sql}: {program:#?}");
    assert!(
        !program.iter().any(|insn| insn.starts_with("TypeConversion")
            || insn.starts_with("Cast")
            || insn.starts_with("ConvertToType")),
        "{sql}: {program:#?}"
    );
}

#[test]
fn typed_integer_expression_runs_only_the_function_of_its_operator() {
    assert_typed(&connect(), "SELECT n::int4 * 2 FROM t");
}

#[test]
fn column_of_a_subquery_has_the_type_of_its_expression() {
    let conn = connect();
    assert_typed(&conn, "SELECT x::int4 * 2 FROM (SELECT n AS x FROM t) s");
    assert_typed(&conn, "SELECT x::int4 FROM (SELECT n * 2 AS x FROM t) s");
    assert_typed(
        &conn,
        "SELECT y::int4 FROM (SELECT x * 2 AS y FROM (SELECT n AS x FROM t) s) u",
    );
}

#[test]
fn column_of_a_cte_has_the_type_of_its_expression() {
    assert_typed(
        &connect(),
        "WITH c AS (SELECT n AS x FROM t) SELECT x::int4 * 2 FROM c",
    );
}

/// The names of the functions that `sql` runs, in program order.
fn function_calls(conn: &Connection, sql: &str) -> Vec<String> {
    program(conn, sql)
        .into_iter()
        .filter(|insn| insn.starts_with("Function"))
        .collect()
}

#[test]
fn compound_of_one_type_converts_nothing() {
    let conn = connect();
    assert_typed(&conn, "SELECT n FROM t UNION ALL SELECT n::int4 * 2 FROM t");
}

#[test]
fn compound_converts_each_select_to_the_common_type() {
    let conn = connect();
    // The common type of int4 and int8 is int8, so n runs int48.
    let sql = "SELECT n FROM t UNION ALL SELECT 2147483648";
    let functions = function_calls(&conn, sql);
    assert_eq!(functions.len(), 1, "{functions:#?}");
    assert!(functions[0].contains("int48"), "{functions:#?}");
    // The common type of the first two SELECTs is int4. The third makes it
    // int8, which converts both n and 1.
    let sql = "SELECT n FROM t UNION ALL SELECT 1 UNION ALL SELECT 2147483648";
    let functions = function_calls(&conn, sql);
    assert_eq!(functions.len(), 2, "{functions:#?}");
    assert!(
        functions.iter().all(|insn| insn.contains("int48")),
        "{functions:#?}"
    );
}

#[test]
fn values_converts_each_row_to_the_common_type() {
    let conn = connect();
    let sql = "SELECT x FROM (VALUES (1), (2147483648)) v(x)";
    let program = program(&conn, sql);
    assert!(
        program.iter().any(|insn| insn.contains("int48")),
        "{program:#?}"
    );
}

#[test]
fn assignment_converts_to_the_column_type_with_its_cast() {
    let conn = connect();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    for sql in [
        "INSERT INTO t VALUES (2147483648)",
        "INSERT INTO t SELECT 2147483648",
        "UPDATE t SET n = 2147483648",
    ] {
        let calls = function_calls(&conn, sql);
        assert_eq!(calls.len(), 1, "{sql}: {calls:#?}");
        assert!(calls[0].contains("int84"), "{sql}: {calls:#?}");
        let error = conn.execute(sql).unwrap_err().to_string();
        assert!(error.contains("integer out of range"), "{sql}: {error}");
    }
}

#[test]
fn assignments_keep_the_source_type_of_case_expressions() {
    let conn = connect();
    conn.execute("CREATE UNIQUE INDEX key_t ON t(n)").unwrap();
    for sql in [
        "INSERT INTO t VALUES (CASE WHEN true THEN 2147483648 ELSE 1 END)",
        "INSERT INTO t VALUES (1), (CASE WHEN true THEN 2147483648 ELSE 1 END)",
        "UPDATE t SET n = CASE WHEN n < 2 THEN 2147483648 ELSE 1 END",
        "INSERT INTO t VALUES (1) ON CONFLICT (n) DO UPDATE SET n = CASE WHEN true THEN 2147483648 ELSE 1 END",
    ] {
        let calls = function_calls(&conn, sql);
        assert!(calls.iter().any(|call| call.contains("int84")), "{sql}: {calls:#?}");
    }
}

#[test]
fn column_of_a_compound_subquery_has_the_common_type() {
    let conn = connect();
    // n runs int48 in the subquery, and x is int8 outside it.
    let sql = "SELECT x * 2 FROM (SELECT n AS x FROM t UNION ALL SELECT 2147483648) s";
    let calls = function_calls(&conn, sql);
    assert_eq!(calls.len(), 2, "{calls:#?}");
    assert!(
        calls[0].contains("int48") || calls[1].contains("int48"),
        "{calls:#?}"
    );
    assert!(
        calls.iter().any(|insn| insn.contains("int84mul")),
        "{calls:#?}"
    );
}

#[test]
fn cast_functions_run_only_in_typed_calls() {
    // PostgreSQL has no functions named int48 or i2toi4: the casts run them by
    // oid, and SQL can't call them by these names.
    let conn = connect();
    assert!(conn.execute("SELECT int48(5)").is_err());
    assert!(conn.execute("SELECT i2toi4(3)").is_err());
}

#[test]
fn column_and_cast_of_a_type_name_alias_are_typed() {
    // bigint and smallint are the names that tursopg registers for int8 and
    // int2. The typer finds them by these names.
    let conn = connect();
    conn.execute("CREATE TABLE b (x bigint, s smallint)")
        .unwrap();
    for (sql, function) in [
        ("SELECT x * 2 FROM b", "int84mul"),
        ("SELECT s * s FROM b", "int2mul"),
        ("SELECT n::bigint * x FROM t, b", "int8mul"),
    ] {
        let calls = function_calls(&conn, sql);
        assert!(
            calls.iter().any(|insn| insn.contains(function)),
            "{sql}: {calls:#?}"
        );
    }
}

#[test]
fn column_of_a_type_that_tursopg_does_not_have_is_refused() {
    let conn = connect();
    for ty in ["money", "point", "xml", "bit", "regproc"] {
        let error = conn
            .execute(format!("CREATE TABLE u (v {ty})"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("unsupported PostgreSQL type: {ty}")),
            "{ty}: {error}"
        );
    }
}

/// PostgreSQL types each operator from its operands only, so an operator
/// that the typer types runs its function also under a node that it can't
/// type, such as IS NOT NULL.
#[test]
fn typed_operator_under_an_untyped_node_runs_its_function() {
    assert_typed(&connect(), "SELECT n::int4 * 2 IS NOT NULL FROM t");
}

/// An index on `n * 2` holds the typed call of int4mul, so a WHERE term must
/// type `n * 2` the same way to use the index.
#[test]
fn comparison_with_a_typed_expression_uses_its_index() {
    let conn = connect();
    conn.execute("CREATE INDEX t_n2 ON t ((n * 2))").unwrap();
    let program = program(&conn, "SELECT n FROM t WHERE n * 2 = 4");
    assert!(
        program.iter().any(|insn| insn.starts_with("Seek")),
        "{program:#?}"
    );
}

#[test]
fn seeks_an_index_on_a_stored_generated_column() {
    let conn = connect();
    conn.execute("CREATE TABLE u (n int, doubled int GENERATED ALWAYS AS (n * 2) STORED)")
        .unwrap();
    conn.execute("CREATE INDEX ON u (doubled)").unwrap();
    let program = program(&conn, "SELECT n FROM u WHERE doubled = 4");
    assert!(
        program.iter().any(|insn| insn.starts_with("Seek")),
        "{program:#?}"
    );
}

#[test]
fn expression_and_partial_indexes_accept_the_same_operands_in_both_modes() {
    for mode in [ExecutionMode::Storage, ExecutionMode::NativeOnly] {
        let conn = connect_with(mode);
        for sql in [
            "CREATE INDEX ON t ((n * 2))",
            "CREATE UNIQUE INDEX ON t (n, abs(n))",
            "CREATE INDEX ON t (n) WHERE n IS NOT NULL",
            "CREATE UNIQUE INDEX ON t (n) WHERE n > 0",
        ] {
            conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        }
    }
}

/// int4mul is strict (pg_proc.proisstrict), so `u.m * 2 > 4` is never true
/// for the NULL row of u, and the LEFT JOIN runs as an inner join.
#[test]
fn typed_strict_call_turns_an_outer_join_into_an_inner_join() {
    let conn = connect();
    conn.execute("CREATE TABLE u (k int4, m int4)").unwrap();
    let program = program(
        &conn,
        "SELECT t.n FROM t LEFT JOIN u ON u.k = t.n WHERE u.m * 2 > 4",
    );
    assert!(
        program
            .iter()
            .any(|insn| insn.starts_with("Function") && insn.contains("int4mul")),
        "{program:#?}"
    );
    assert!(
        !program.iter().any(|insn| insn.starts_with("NullRow")),
        "{program:#?}"
    );
}

/// Strict mode requires a native implementation after successful analysis.
#[test]
fn native_only_rejects_storage_operations() {
    let strict = connect_with(ExecutionMode::NativeOnly);
    let storage = connect();
    for conn in [&strict, &storage] {
        conn.execute("CREATE TABLE u (m numeric(10, 2))").unwrap();
    }
    assert_typed(&strict, "SELECT n::int4 * 2 FROM t");
    for (sql, part) in [
        // Concatenation runs as a storage operation.
        ("SELECT n || 'a' FROM t", "Concat"),
        ("SELECT length(n || 'a') FROM t", "Concat"),
        ("SELECT COALESCE(n || 'a', '') FROM t", "Concat"),
        ("SELECT pg_typeof(n || 'a') FROM t", "Concat"),
        ("SELECT n::text FROM t", "cast"),
        ("SELECT 'abc' LIKE 'a%'", "pattern"),
        // The assignment uses the column modifier at execution.
        ("INSERT INTO u VALUES (1)", "(Assignment)"),
    ] {
        let error = strict.execute(sql).expect_err(sql);
        assert_eq!(error.sqlstate, "0A000", "{sql}: {error:?}");
        assert!(error.to_string().contains(part), "{sql}: {error}");
        storage.execute(sql).unwrap();
    }
}

/// The plan of `sql` on tables t (n int4) and u (k bigint, m int2), with an
/// index on t.n and on u.k.
fn plan_with_indexes(sql: &str) -> Vec<String> {
    let conn = connect();
    conn.execute("CREATE TABLE u (k bigint, m int2)").unwrap();
    conn.execute("CREATE INDEX u_k ON u (k)").unwrap();
    conn.execute("CREATE INDEX t_n ON t (n)").unwrap();
    program(&conn, sql)
}

/// A typed integer comparison runs the function of its pg_operator row.
#[test]
fn typed_integer_comparison_runs_its_function() {
    let conn = connect();
    conn.execute("CREATE TABLE u (k bigint, m int2)").unwrap();
    let calls = function_calls(&conn, "SELECT m FROM u WHERE m = 70000");
    assert_eq!(calls.len(), 1, "{calls:#?}");
    assert!(calls[0].contains("int24eq"), "{calls:#?}");
}

/// The optimizer uses a typed comparison as the comparison of its btree
/// strategy (pg_amop): it seeks an index for it and runs no function.
#[test]
fn typed_comparison_seeks_an_index() {
    for (sql, seek) in [
        ("SELECT k FROM u WHERE k = 5", "SeekGE"),
        ("SELECT k FROM u WHERE 5 = k", "SeekGE"),
        ("SELECT k FROM u WHERE k < 3", "IdxGE"),
        ("SELECT t.n FROM t JOIN u ON u.k = t.n", "SeekGE"),
    ] {
        let program = plan_with_indexes(sql);
        assert!(
            program.iter().any(|insn| insn.starts_with(seek)),
            "{sql}: {program:#?}"
        );
        assert!(
            !program.iter().any(|insn| insn.starts_with("Function")),
            "{sql}: {program:#?}"
        );
    }
}

/// int24eq never fails (pg_proc.proleakproof), so EXISTS with a typed `=`
/// between an inner and an outer column becomes a semi-join, which builds
/// an automatic index on u.m.
#[test]
fn exists_with_a_typed_comparison_becomes_a_semi_join() {
    let program =
        plan_with_indexes("SELECT n FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.m = t.n)");
    assert!(
        program.iter().any(|insn| insn.starts_with("OpenAutoindex")),
        "{program:#?}"
    );
}

/// The OR-to-IN rewrite reads a typed `=`, so `k = 1 OR k = 2` becomes
/// `k IN (1, 2)`: one loop over an ephemeral table of the values, which
/// seeks the index for each, and no RowSet of two seeks' rowids.
#[test]
fn or_of_typed_equalities_becomes_an_in_list() {
    let sql = "SELECT k FROM u WHERE k = 1 OR k = 2";
    let program = plan_with_indexes(sql);
    assert!(
        program.iter().any(|insn| insn.starts_with("OpenEphemeral")),
        "{sql}: {program:#?}"
    );
    assert!(
        !program.iter().any(|insn| insn.starts_with("RowSet")),
        "{sql}: {program:#?}"
    );
}

/// A typed `<>` records `!=`, the negation of its negator `=`, so EXISTS with
/// it becomes a semi-join: a nested loop with no subroutine for the subquery.
#[test]
fn exists_with_a_typed_not_equals_becomes_a_semi_join() {
    let sql = "SELECT n FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.m <> t.n)";
    let program = plan_with_indexes(sql);
    assert!(
        !program.iter().any(|insn| insn.starts_with("BeginSubrtn")),
        "{sql}: {program:#?}"
    );
}

/// A typed `k = 5` is NULL for a NULL k, so it proves `k IS NOT NULL`, the
/// WHERE of a partial index, and the query seeks that index.
#[test]
fn typed_comparison_proves_a_partial_index_is_not_null() {
    let conn = connect();
    conn.execute("CREATE TABLE u (k bigint)").unwrap();
    conn.execute("CREATE INDEX u_k ON u (k) WHERE k IS NOT NULL")
        .unwrap();
    let sql = "SELECT k FROM u WHERE k = 5";
    let program = program(&conn, sql);
    assert!(
        program.iter().any(|insn| insn.starts_with("SeekGE")),
        "{sql}: {program:#?}"
    );
}

#[test]
fn prepare_rejects_unsupported_syntax() {
    for mode in [ExecutionMode::Storage, ExecutionMode::NativeOnly] {
        let conn = connect_with(mode);
        for sql in [
            "SELECT (ROW(1,2)).*",
            "SELECT a.z FROM t AS a(z)",
            "CREATE DOMAIN d AS int[] CHECK (VALUE[1] > 0)",
            "CREATE DOMAIN d AS varchar(4) DEFAULT 'test'",
            "SELECT 1 FROM t GROUP BY GROUPING SETS ((n),())",
            "SELECT XMLPARSE(DOCUMENT '<root/>')",
            "SELECT '<'::xml",
            "SELECT '<x/>'::pg_catalog.xml",
            "SELECT NULL::xml[]",
            "SELECT xml_is_well_formed('<x/>')",
            "SELECT 1 IS DOCUMENT",
            "CREATE TABLE xml_value(v xml)",
            "SELECT JSON_OBJECT('x' VALUE 1)",
            "SELECT 1 FROM t TABLESAMPLE SYSTEM(1)",
        ] {
            let error = conn.execute(sql).expect_err(sql);
            assert_eq!(error.sqlstate, "0A000", "{sql}: {error:?}");
        }
    }
}

#[test]
fn declared_parameters_retain_their_catalog_oids() {
    let conn = connect();
    // int4range has a catalog row but no storage type. A parameter can
    // still be described without decoding or executing a value.
    let stmt = conn
        .prepare_with_types("SELECT $1, $2::int, $3", &[3904, 0, 1007])
        .unwrap();
    assert_eq!(stmt.parameter_types(), [3904, 23, 1007]);
    assert_eq!(stmt.result_type(0).unwrap().id.0, 3904);
    assert_eq!(stmt.result_type(2).unwrap().id.0, 1007);
    let err = conn
        .prepare_with_types("SELECT $1", &[u32::MAX])
        .err()
        .unwrap();
    assert_eq!(err.sqlstate, "0A000");
}

#[test]
fn a_cast_needs_an_implementation_for_its_source_oid() {
    let conn = connect();
    // A parameter alone can be described. Casting int4range to text
    // needs range_out, even if the client sends a text value.
    let err = conn
        .prepare_with_types("SELECT $1::text", &[3904])
        .err()
        .expect("unsupported range output");
    assert_eq!(err.sqlstate, "0A000");
}

#[test]
fn unused_parameters_keep_declared_oids_and_reject_missing_types() {
    let conn = connect();
    let stmt = conn.prepare_with_types("SELECT $1", &[23, 3904]).unwrap();
    assert_eq!(stmt.parameter_types(), [23, 3904]);
    for (oid, code) in [(0, "42P18"), (u32::MAX, "0A000")] {
        let err = conn.prepare_with_types("SELECT 1", &[oid]).err().unwrap();
        assert_eq!(err.sqlstate, code);
    }
}

#[test]
fn prepared_expression_types() {
    let conn = connect();
    for (sql, oid) in [
        ("SELECT $1 + 1", 23),
        ("SELECT NULL + 1", 23),
        ("SELECT NULL", 25),
        ("SELECT 1.25", 1700),
        ("SELECT ARRAY[1, 2]", 1007),
        ("SELECT CASE WHEN true THEN n ELSE 1::bigint END FROM t", 20),
        ("SELECT (SELECT n FROM t LIMIT 1) + 1", 23),
    ] {
        let stmt = conn
            .prepare(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert_eq!(
            stmt.parameter_types(),
            if sql.contains("$1") { &[23][..] } else { &[] },
            "{sql}"
        );
        let ty = stmt
            .get_column_type_info(0)
            .unwrap()
            .and_then(|info| info.dialect_type);
        assert_eq!(ty.map(|t| t.id.0), Some(oid), "{sql}");
    }
}

#[test]
fn create_table_as_preserves_analyzed_types_for_the_next_statement() {
    let conn = connect();
    conn.execute("CREATE TABLE projection AS SELECT 1 AS i, ARRAY[1,2] AS a, 'x' AS t")
        .unwrap();
    let mut stmt = conn
        .prepare("SELECT pg_typeof(i), pg_typeof(a), pg_typeof(t), a[2] FROM projection")
        .unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(
        rows[0].iter().map(|v| v.as_int()).collect::<Vec<_>>(),
        [Some(23), Some(1007), Some(25), Some(2)]
    );
}

#[test]
fn create_table_as_stores_the_declaration_of_the_statement_dialect() {
    let conn = connect();
    conn.execute("CREATE TABLE pg_copy AS SELECT 1::smallint AS s, 1 AS i, 1::bigint AS b")
        .unwrap();
    // Engine SQL on the same connection still uses SQLite affinities.
    conn.inner()
        .prepare_sqlite("CREATE TABLE engine_copy AS SELECT 1 AS i")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let rows = conn
        .inner()
        .prepare_sqlite("SELECT sql FROM sqlite_schema WHERE name LIKE '%copy' ORDER BY name")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let engine = rows[0][0].to_text().unwrap();
    let pg = rows[1][0].to_text().unwrap();
    assert!(engine.ends_with("(i)"), "{engine}");
    assert!(pg.ends_with("(s smallint,i int4,b bigint) STRICT"), "{pg}");
}

#[test]
fn pg_typeof_reads_the_argument_type() {
    let conn = connect();
    conn.execute("INSERT INTO t VALUES (NULL)").unwrap();
    for (sql, oid) in [
        ("SELECT pg_typeof(NULL)", 705),
        ("SELECT pg_typeof('abc')", 705),
        ("SELECT pg_typeof(n) FROM t", 23),
        ("SELECT pg_typeof(NULL + 1)", 23),
        ("SELECT pg_typeof(1.25)", 1700),
        ("SELECT pg_catalog.pg_typeof(ARRAY[1,2])", 1007),
        ("SELECT pg_typeof(pg_typeof(true))", 2206),
        ("SELECT pg_typeof(count(*)) FROM t", 20),
        ("SELECT pg_typeof((SELECT 'a'))", 25),
    ] {
        let mut stmt = conn
            .prepare(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert_eq!(
            stmt.run_collect_rows().unwrap()[0][0].as_int(),
            Some(oid),
            "{sql}"
        );
    }
}

#[test]
fn pg_typeof_checks_and_evaluates_its_argument() {
    let conn = connect();
    for (sql, state) in [
        ("SELECT pg_typeof()", "42883"),
        ("SELECT pg_typeof(1, 2)", "42883"),
        ("SELECT pg_typeof($1)", "42P18"),
        ("SELECT pg_typeof(1 / 0)", "22012"),
    ] {
        assert_eq!(conn.execute(sql).expect_err(sql).sqlstate, state, "{sql}");
    }
}

#[test]
fn session_types_use_the_local_catalog() {
    let conn = connect();
    conn.execute("CREATE DOMAIN posint AS int").unwrap();
    conn.execute("CREATE TYPE mood AS ENUM ('happy')").unwrap();
    conn.execute("CREATE TABLE local_types(x posint, y mood, z mood[])")
        .unwrap();
    conn.execute("INSERT INTO local_types VALUES (NULL, NULL, '{happy}')")
        .unwrap();
    let mut stmt = conn
        .prepare("SELECT x, y, z, pg_typeof(x), pg_typeof(y), pg_typeof(z) FROM local_types")
        .unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    for (index, name) in ["posint", "mood", "_mood"].iter().enumerate() {
        let mut lookup = conn
            .prepare(format!("SELECT oid FROM pg_type WHERE typname = '{name}'"))
            .unwrap();
        let oid = lookup.run_collect_rows().unwrap()[0][0].as_int().unwrap();
        assert_eq!(i64::from(stmt.result_type(index).unwrap().id.0), oid);
        assert_eq!(rows[0][index + 3].as_int(), Some(oid));
    }
}

#[test]
fn catalog_star_matches_named_columns() {
    let conn = connect();
    for table in [
        "pg_class",
        "pg_type",
        "pg_proc",
        "pg_attribute",
        "pg_namespace",
        "pg_constraint",
    ] {
        let stmt = conn
            .prepare(format!("SELECT * FROM pg_catalog.{table}"))
            .unwrap();
        assert_eq!(stmt.result_type(stmt.num_columns()), None, "{table}");
        for index in 0..stmt.num_columns() {
            let name = stmt.get_column_name(index);
            let by_name = conn
                .prepare(format!("SELECT \"{name}\" FROM pg_catalog.{table}"))
                .unwrap();
            assert_eq!(
                stmt.result_type(index).unwrap(),
                by_name.result_type(0).unwrap(),
                "{table}.{name}"
            );
        }
    }
}

#[test]
fn inferred_array_parameters_keep_their_dimensions() {
    let conn = connect();
    conn.execute("CREATE TABLE arrays(a int[])").unwrap();
    for (expression, expected) in [("coalesce($1, a)", 1007), ("$1 = a", 16)] {
        let stmt = conn
            .prepare(format!("SELECT {expression}, $1 FROM arrays"))
            .unwrap();
        assert_eq!(stmt.parameter_types(), &[1007]);
        assert_eq!(stmt.result_type(0).unwrap().id.0, expected);
        assert_eq!(stmt.result_type(1).unwrap().id.0, 1007);
    }
}

#[test]
fn a_numeric_operator_cannot_use_a_uuid_operand() {
    let conn = connect();
    let sql = "SELECT 1.5 * NULL::uuid";
    assert_eq!(conn.execute(sql).expect_err(sql).sqlstate, "42883");
}

#[test]
fn string_constants_use_the_target_input_during_prepare() {
    let conn = connect();
    let mut failures = Vec::new();
    for (literal, expected) in [
        ("'0x1p2'::float8", Ok(701)),
        ("'0x1p0'::float4", Ok(700)),
        ("'0x0a'::cidr", Ok(650)),
        ("'0x0a/8'::cidr", Ok(650)),
        (
            "' 00000000-0000-0000-0000-000000000000'::uuid",
            Err("22P02"),
        ),
        (
            "'00000000-0000-0000-0000-000000000000 '::uuid",
            Err("22P02"),
        ),
        ("' 0.1'::float8", Ok(701)),
        ("'1:2:3:4:5:6'::macaddr8", Err("22P02")),
        ("'aa-bb:cc-dd:ee-ff'::macaddr", Err("22P02")),
        ("'1e+2'::numeric", Ok(1700)),
        ("'[2:4]={1,2,3}'::int[]", Ok(1007)),
        (r"'\xZZ'::bytea", Err("22023")),
        (r#"'"\ud800"'::json"#, Ok(114)),
        (r#"'"\ud800"'::jsonb"#, Err("22P02")),
        (r#"'"\u0000"'::jsonb"#, Err("22P05")),
        ("'1e400'::json", Ok(114)),
        ("'32768'::int2", Err("22003")),
        ("'bad'::date", Err("22007")),
        ("'bad'::int", Err("22P02")),
        ("'bad'::bool", Err("22P02")),
        ("'{1,bad}'::int[]", Err("22P02")),
        ("'{1,2'::int[]", Err("22P02")),
        ("'can''t'::text", Ok(25)),
        ("'bad'::text::int", Ok(23)),
        ("NULL::uuid", Ok(2950)),
        ("$1::uuid", Ok(2950)),
    ] {
        for (expr, want) in [
            (literal.to_owned(), expected),
            (format!("pg_typeof({literal})"), expected.map(|_| 2206)),
        ] {
            let sql = format!("SELECT {expr}");
            let got = conn
                .prepare(&sql)
                .map(|s| s.result_type(0).unwrap().id.0)
                .map_err(|e| e.sqlstate);
            if got != want {
                failures.push(format!("{sql} expected {want:?}, got {got:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_string_coerced_to_a_local_array_uses_array_input() {
    let conn = connect();
    conn.execute("CREATE TYPE mood AS ENUM ('sad')").unwrap();
    conn.execute("CREATE TABLE moods (ms mood[])").unwrap();
    for sql in ["SELECT 'sad'::mood[]", "SELECT ms || 'sad' FROM moods"] {
        let error = conn.prepare(sql).err().expect(sql);
        assert_eq!(error.sqlstate, "22P02", "{sql}");
    }
}

#[test]
fn local_enum_constants_use_the_declared_labels() {
    let conn = connect();
    conn.execute("CREATE TYPE mood AS ENUM ('sad')").unwrap();
    conn.prepare("SELECT 'sad'::mood").unwrap();
    for sql in [
        "SELECT 'SAD'::mood",
        "SELECT ARRAY['1','2']::mood[]",
        "SELECT '{sad,bad}'::mood[]",
    ] {
        let error = conn.prepare(sql).err().expect(sql);
        assert_eq!(error.sqlstate, "22P02", "{sql}");
    }
}

#[test]
fn using_star_has_one_column_order_for_types_and_values() {
    let conn = connect();
    let mut stmt = conn
        .prepare("SELECT * FROM (VALUES ('abc'::text,7)) l(a,k) JOIN (VALUES (7)) r(k) USING(k)")
        .unwrap();
    let row = stmt.run_collect_rows().unwrap().remove(0);
    assert_eq!(row[0].as_int(), Some(7));
    assert_eq!(row[1].to_text(), Some("abc"));
    let mut stmt = conn.prepare("SELECT x+1 FROM (SELECT * FROM (VALUES (99,7)) l(a,k) JOIN (VALUES (7)) r(k) USING(k)) j(x,y)").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(8));
}

#[test]
fn limit_can_reference_an_outer_column() {
    let mut stmt = connect()
        .prepare("SELECT (SELECT 42 LIMIT n) FROM (VALUES (1)) t(n)")
        .unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(42));
}

#[test]
fn is_unknown_requires_a_boolean_before_lowering() {
    let conn = connect();
    for test in ["IS UNKNOWN", "IS NOT UNKNOWN", "IS TRUE", "IS FALSE"] {
        let sql = format!("SELECT LOCALTIMESTAMP {test}");
        let result = conn.prepare(&sql).map(|_| ()).map_err(|e| e.sqlstate);
        assert_eq!(result, Err("42804"), "{sql}");
    }
    for sql in [
        "SELECT LOCALTIMESTAMP IS NULL",
        "SELECT TRUE IS UNKNOWN",
        "SELECT FALSE IS NOT UNKNOWN",
    ] {
        assert_eq!(conn.prepare(sql).unwrap().result_type(0).unwrap().id.0, 16);
    }
}

#[test]
fn rowid_has_the_same_type_in_a_target_and_an_assignment() {
    let conn = connect();
    for sql in [
        "INSERT INTO t (rowid, n) VALUES ($1, 1) RETURNING rowid",
        "UPDATE t SET rowid = $1 RETURNING rowid",
    ] {
        let stmt = conn
            .prepare(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert_eq!(stmt.parameter_types(), [20], "{sql}");
        let info = stmt.get_column_type_info(0).unwrap().unwrap();
        assert_eq!(info.dialect_type.unwrap().id.0, 20, "{sql}");
    }
    conn.execute("CREATE TABLE named (rowid text)").unwrap();
    let stmt = conn
        .prepare("UPDATE named SET rowid = $1 RETURNING rowid")
        .unwrap();
    assert_eq!(stmt.parameter_types(), [25]);
    let info = stmt.get_column_type_info(0).unwrap().unwrap();
    assert_eq!(info.dialect_type.unwrap().id.0, 25);
}

#[test]
fn returning_star_keeps_its_position_in_the_signature() {
    let conn = connect();
    conn.execute("CREATE TABLE target (i int, t text)").unwrap();
    for sql in [
        "INSERT INTO target VALUES (1, 'a') RETURNING true, *, i",
        "UPDATE target SET i = 2 RETURNING true, *, i",
        "DELETE FROM target RETURNING true, *, i",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        let types = (0..4)
            .map(|i| stmt.result_type(i).unwrap().id.0)
            .collect::<Vec<_>>();
        assert_eq!(types, [16, 23, 25, 23], "{sql}");
        let row = stmt.run_collect_rows().unwrap().remove(0);
        assert_eq!(row[2].to_text(), Some("a"));
    }
}

#[test]
fn window_keys_use_the_bound_operands() {
    let conn = connect();
    for sql in [
        "SELECT row_number() OVER (ORDER BY i+1) FROM (VALUES (1)) t(i)",
        "SELECT row_number() OVER w FROM (VALUES (1)) t(i) WINDOW w AS (ORDER BY i+1)",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        assert_eq!(stmt.result_type(0).unwrap().id.0, 20);
        assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(1));
    }
}

#[test]
fn rewritten_operators_keep_the_selected_result() {
    let conn = connect();
    for (sql, oid) in [
        ("SELECT '{}'::json -> 'x'", 114),
        ("SELECT '{}'::jsonb -> 'x'", 3802),
        ("SELECT '{}'::jsonb ->> 'x'", 25),
        ("SELECT 1 = ANY('{1}')", 16),
        ("SELECT 'abc' ILIKE 'A%'", 16),
        ("SELECT (ARRAY[[1,2]])[1][2]", 23),
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(stmt.result_type(0).unwrap().id.0, oid, "{sql}");
        assert_eq!(stmt.run_collect_rows().unwrap().len(), 1);
    }
}

#[test]
fn table_functions_publish_the_selected_columns() {
    let conn = connect();
    for (sql, types) in [
        (
            "SELECT * FROM unnest(ARRAY[1], ARRAY[true]) t(i,b)",
            &[23, 16][..],
        ),
        ("SELECT * FROM generate_series(1,2)", &[23][..]),
        ("SELECT key,value FROM json_each('{}')", &[25, 114][..]),
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        for (i, &oid) in types.iter().enumerate() {
            assert_eq!(stmt.result_type(i).unwrap().id.0, oid, "{sql}");
        }
        stmt.run_collect_rows().unwrap();
    }
}

#[test]
fn written_array_casts_preserve_the_element_type() {
    let conn = connect();
    for (target, oid) in [("oid", 1028), ("regclass", 2210), ("regtype", 2211)] {
        for value in ["'{1}'".to_owned(), format!("ARRAY[1::{target}]")] {
            let sql = format!("SELECT {value}::{target}[], pg_typeof({value}::{target}[])");
            let mut stmt = conn.prepare(&sql).unwrap();
            assert_eq!(stmt.result_type(0).unwrap().id.0, oid, "{sql}");
            let info = stmt.get_column_type_info(0).unwrap().unwrap();
            assert_eq!(info.dialect_type, stmt.result_type(0), "{sql}");
            assert_eq!(
                stmt.run_collect_rows().unwrap()[0][1].as_int(),
                Some(i64::from(oid)),
                "{sql}"
            );
        }
    }
}

#[test]
fn integer_separators_preserve_the_selected_overload() {
    let conn = connect();
    let mut stmt = conn.prepare("SELECT pg_catalog.inetpl(('10.0.0.1'::inet - 9000000000::bigint), 10_000_000_000) IS DISTINCT FROM '10.0.0.1'::inet").unwrap();
    assert_eq!(stmt.result_type(0).unwrap().id.0, 16);
    assert_eq!(stmt.run_collect_rows().unwrap_err().sqlstate, "22003");
}

#[test]
fn the_default_collation_still_requires_a_collatable_input() {
    let conn = connect();
    for sql in [
        r#"SELECT 1 COLLATE "default""#,
        r#"SELECT (-0.5)::real COLLATE pg_catalog."default""#,
    ] {
        assert_eq!(conn.execute(sql).expect_err(sql).sqlstate, "42804");
    }
}

#[test]
fn grouping_and_parameter_checks_precede_execution_checks() {
    let conn = connect();
    for (sql, state) in [
        ("SELECT n, bit_xor(n) FROM t", "42803"),
        ("SELECT nameeqtext($3::name, 'a'::text)", "42P18"),
        ("SELECT point_out($3::point)", "42P18"),
        ("SELECT 1 IN (SELECT pg_catalog.name(1), 2)", "42601"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
    assert!(conn.prepare("SELECT bit_xor(n) FROM t").is_err());
}

#[test]
fn the_parent_expression_sees_a_record_subquery() {
    let conn = connect();
    let sql = "SELECT length((SELECT ROW(1, 2)))";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42883");
    assert!(conn.prepare("SELECT (SELECT ROW(1, 2))").is_err());
}

#[test]
fn a_field_reference_binds_the_value_first() {
    let conn = connect();
    let sql = "SELECT (n).lower FROM t";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42809");
    conn.execute("INSERT INTO t VALUES (-7)").unwrap();
    let mut stmt = conn.prepare("SELECT (t).n, (n).abs FROM t").unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows[0][0].as_int(), Some(-7));
    assert_eq!(rows[0][1].as_int(), Some(7));
    let sql = "SELECT (t).n FROM (SELECT 1 AS t, 2 AS n) t";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42809");
}

#[test]
fn a_row_comparison_checks_a_subquery_before_the_left_row() {
    let conn = connect();
    for sql in [
        "SELECT (n, 1) = (SELECT nope.i, 2) FROM t, t u",
        "SELECT (nope.col, 1) = missing",
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P01");
    }
}

#[test]
fn ordered_fraction_uses_the_selected_aggregate_signature() {
    let conn = connect();
    let sql = "SELECT percentile_cont(ARRAY[0.5::float8]) WITHIN GROUP (ORDER BY n), n FROM t";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42803");
}

#[test]
fn scalar_array_comparisons_require_a_common_element_type() {
    let conn = connect();
    for operator in ["= ANY", "<> ALL"] {
        let sql = format!("SELECT 1 {operator} (ARRAY[1, 'a'::text])");
        assert_eq!(conn.prepare(&sql).err().expect(&sql).sqlstate, "42804");
    }
}

#[test]
fn parameter_gaps_precede_storage_type_checks() {
    let conn = connect();
    let sql = "SELECT ARRAY[$2::inet]::inet[]";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P18");
}

#[test]
fn a_type_name_in_call_syntax_requires_function_resolution() {
    let conn = connect();
    for (sql, state) in [
        ("SELECT int4($1)", "42725"),
        ("SELECT pg_catalog.int4($1)", "42725"),
        ("SELECT int4(DISTINCT n) FROM t", "42809"),
        ("SELECT text(n) OVER () FROM t", "42809"),
        ("SELECT float8(n ORDER BY n) FROM t", "42809"),
        ("SELECT float4(ARRAY[1::smallint])", "42883"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
    let stmt = conn.prepare("SELECT $1::int4").unwrap();
    assert_eq!(stmt.parameter_types(), &[23]);
    let mut stmt = conn
        .prepare("SELECT int4(abs(-1)), text(lower('A')) = 'a'")
        .unwrap();
    let row = stmt.run_collect_rows().unwrap().pop().unwrap();
    assert_eq!(row[0].as_int(), Some(1));
    assert_eq!(row[1].as_int(), Some(1));
}

#[test]
fn resolve_description_arguments_before_reading_the_catalog() {
    let conn = connect();
    for sql in [
        "SELECT col_description(pg_tablespace_databases(1), 1::float8)",
        "SELECT col_description(1::oid, 1::float8)",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "42883",
            "{sql}"
        );
    }
    let mut stmt = conn.prepare("SELECT obj_description(oid, 'pg_namespace') IS NOT NULL FROM pg_namespace WHERE nspname = 'public'").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(1));
    let sql = "SELECT obj_description((SELECT 2200::oid), 'pg_namespace') IS NOT NULL";
    let mut stmt = conn.prepare(sql).unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(1));
}

#[test]
fn a_compound_query_checks_parameters_in_its_limit() {
    let sql = "SELECT 1 UNION ALL SELECT 2 LIMIT CASE WHEN $1 IS NULL THEN 1 ELSE $1::int END";
    assert_eq!(connect().prepare(sql).err().expect(sql).sqlstate, "42P08");
}

#[test]
fn offset_determines_parameter_types_before_limit() {
    let conn = connect();
    for query in ["SELECT 1", "SELECT 1 UNION ALL SELECT 2"] {
        let sql = format!("{query} LIMIT $1::int OFFSET ($1 IS NULL)::int");
        assert_eq!(conn.prepare(&sql).err().expect(&sql).sqlstate, "42P08");
        let sql = format!("{query} LIMIT ($1 IS NULL)::int OFFSET $1::int");
        let stmt = conn.prepare(&sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), &[23]);
    }
}

#[test]
fn show_describes_its_setting_as_text() {
    let stmt = connect().prepare("SHOW application_name").unwrap();
    assert_eq!(stmt.num_columns(), 1);
    assert_eq!(stmt.result_type(0).unwrap().id.0, 25);
}

#[test]
fn explain_describes_the_plan_instead_of_the_query_targets() {
    let stmt = connect().prepare("EXPLAIN SELECT n FROM t").unwrap();
    assert_eq!(stmt.num_columns(), 4);
    let types = (0..4)
        .map(|i| stmt.result_type(i).unwrap().id.0)
        .collect::<Vec<_>>();
    assert_eq!(types, [23, 23, 23, 25]);
}

#[test]
fn table_function_subqueries_keep_their_plan() {
    let conn = connect();
    let mut stmt = conn
        .prepare("SELECT * FROM generate_series((SELECT 1), 2)")
        .unwrap();
    assert_eq!(stmt.result_type(0).unwrap().id.0, 23);
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_int(), Some(1));
    assert_eq!(rows[1][0].as_int(), Some(2));
}

#[test]
fn recursive_union_resolves_its_parameter_from_the_initial_term() {
    let conn = connect();
    let stmt = conn
        .prepare("WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT $1 FROM r WHERE false) SELECT k FROM r")
        .unwrap();
    assert_eq!(stmt.parameter_types(), [23]);
    assert_eq!(stmt.result_type(0).unwrap().id.0, 23);
}

#[test]
fn update_resolves_parameters_in_postgres_clause_order() {
    let conn = connect();
    for (sql, parameter, result) in [
        ("UPDATE t SET n=1 WHERE n=$1 RETURNING $1::bigint", 23, 20),
        ("UPDATE t SET n=$1::int RETURNING $1::bigint", 20, 20),
        ("UPDATE t SET n=$1 WHERE n=$1 RETURNING $1", 23, 23),
    ] {
        let stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [parameter], "{sql}");
        assert_eq!(stmt.result_type(0).unwrap().id.0, result, "{sql}");
    }
}

#[test]
fn assignments_read_unknown_literals_with_the_column_input_function() {
    let conn = connect();
    for sql in [
        "INSERT INTO t VALUES ('abc')",
        "INSERT INTO t VALUES ('1'),('abc')",
        "INSERT INTO t SELECT 'abc'",
        "UPDATE t SET n='abc'",
        "SELECT 1 UNION ALL SELECT 'abc'",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "22P02",
            "{sql}"
        );
    }
}

#[test]
fn conflicting_assignment_parameters_report_inconsistent_types() {
    let conn = connect();
    conn.execute("CREATE TABLE u(i integer, s text)").unwrap();
    for sql in ["UPDATE u SET i=$1, s=$1", "INSERT INTO u SELECT $1,$1"] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "42P08",
            "{sql}"
        );
    }
}

#[test]
fn each_insert_row_constrains_the_next_row() {
    let conn = connect();
    conn.execute("CREATE TABLE u(i integer, s text)").unwrap();
    let sql = "INSERT INTO u VALUES ($1,$1)";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P08");
    let stmt = conn
        .prepare("INSERT INTO u VALUES ($1,'ok'),(2,$1)")
        .unwrap();
    assert_eq!(stmt.parameter_types(), [23]);
}

#[test]
fn insert_source_resolves_parameters_before_returning() {
    let conn = connect();
    for sql in [
        "INSERT INTO t SELECT $1 RETURNING $1",
        "INSERT INTO t VALUES ($1), (2) RETURNING $1",
        "INSERT INTO t SELECT $1 UNION ALL SELECT 1 RETURNING $1",
        "INSERT INTO t SELECT $1::int RETURNING (SELECT $1)",
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [23], "{sql}");
        assert_eq!(stmt.result_type(0).unwrap().id.0, 23, "{sql}");
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(7))
            .unwrap();
        let rows = stmt
            .run_collect_rows()
            .unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(
            rows.len(),
            if sql.contains("VALUES") || sql.contains("UNION") {
                2
            } else {
                1
            },
            "{sql}"
        );
        for row in rows {
            assert_eq!(row[0].as_int(), Some(7), "{sql}");
        }
    }
}

#[test]
fn insert_checks_the_result_of_a_set_operation() {
    let conn = connect();
    let sql = "INSERT INTO t SELECT '1' UNION ALL SELECT '2'";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42804");
}

#[test]
fn having_checks_grouped_columns_before_execution_support() {
    let conn = connect();
    for (sql, code) in [
        ("SELECT n FROM t HAVING true", "42803"),
        ("SELECT 1 FROM t HAVING true", "0A000"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
}

#[test]
fn window_keys_see_the_parameters_of_the_select() {
    let conn = connect();
    for sql in [
        "SELECT row_number() OVER (ORDER BY missing) FROM t",
        "SELECT n FROM t ORDER BY row_number() OVER (ORDER BY missing)",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "42703",
            "{sql}"
        );
    }
    for (sql, parameter) in [
        ("SELECT row_number() OVER (ORDER BY $1), $1::int FROM t", 23),
        (
            "SELECT row_number() OVER (PARTITION BY $1), $1::int FROM t",
            23,
        ),
        ("SELECT row_number() OVER (ORDER BY $1) FROM t WHERE $1", 16),
        ("SELECT row_number() OVER (ORDER BY $1) FROM t LIMIT $1", 20),
    ] {
        let stmt = conn.prepare(sql).unwrap();
        assert_eq!(stmt.parameter_types(), [parameter], "{sql}");
    }
}

#[test]
fn window_keys_use_the_final_parameter_in_the_plan() {
    let conn = connect();
    conn.execute("INSERT INTO t VALUES (2), (1)").unwrap();
    for sql in [
        "SELECT row_number() OVER (ORDER BY $1+n) AS r, $1::int, n FROM t ORDER BY r",
        "SELECT row_number() OVER (ORDER BY $1+n), $1::int, n FROM t ORDER BY 1",
        "SELECT row_number() OVER w, $1::int, n FROM t WINDOW w AS (ORDER BY $1+n) ORDER BY 1",
        "SELECT row_number() OVER (ORDER BY n), $1::int, n FROM t ORDER BY row_number() OVER (ORDER BY $1*n)",
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [23], "{sql}");
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(7))
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(rows.len(), 2, "{sql}");
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row[0].as_int(), Some(i as i64 + 1), "{sql}");
            assert_eq!(row[1].as_int(), Some(7), "{sql}");
            assert_eq!(row[2].as_int(), Some(i as i64 + 1), "{sql}");
        }
    }
}

#[test]
fn input_of_an_anonymous_record_precedes_parameter_checks() {
    let conn = connect();
    for sql in [
        "SELECT 'x' = (SELECT ROW(1, $2::int))",
        "SELECT 'x' NOT BETWEEN 'a' AND (SELECT ROW(1, $2::int))",
        "SELECT 'x'::record, $2::int",
        "SELECT row_to_json('(1,2)')",
    ] {
        let error = conn.prepare(sql).err().expect(sql);
        assert_eq!(error.sqlstate, "0A000", "{sql} {error:?}");
    }
}

#[test]
fn in_list_uses_the_array_parameter_type_for_column_comparisons() {
    let conn = connect();
    conn.execute("INSERT INTO t VALUES (7)").unwrap();
    for (sql, parameter, answer) in [
        ("SELECT $1 IN (1::bigint, n, 2::bigint) FROM t", 20, 1),
        ("SELECT $1 NOT IN (n, 1::bigint, 2::bigint) FROM t", 20, 0),
        ("SELECT $1 IN (1, 2::smallint, n::bigint) FROM t", 23, 1),
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [parameter], "{sql}");
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(7))
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows[0][0].as_int(), Some(answer), "{sql}");
    }
}

#[test]
fn an_in_list_separates_correlated_columns_from_constants() {
    let conn = connect();
    for sql in [
        "SELECT $1 IN (1::bigint, (SELECT n)) FROM t",
        "SELECT $1 IN (1::bigint, (SELECT (SELECT n))) FROM t",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "42P08",
            "{sql}"
        );
    }
    let stmt = conn
        .prepare("SELECT $1 IN (1::bigint, (SELECT n FROM t))")
        .unwrap();
    assert_eq!(stmt.parameter_types(), [20]);
}

#[test]
fn in_list_without_an_array_compares_items_in_order() {
    let conn = connect();
    for (sql, state) in [
        ("SELECT 1 IN ('x', n::text) FROM t", "22P02"),
        ("SELECT 1 IN (n::text, 'x') FROM t", "42883"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
}

#[test]
fn case_insensitive_regex_checks_the_pattern_before_adding_the_flag() {
    let conn = connect();
    for sql in [
        "SELECT 'x'::name OPERATOR(pg_catalog.!~*) 1",
        "SELECT 'x'::name ~* 1::bigint",
        "SELECT 'x'::text ~* 1",
        "SELECT 'x' !~* n FROM t",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "42883",
            "{sql}"
        );
    }
    for (op, answer) in [("~*", 1), ("!~*", 0)] {
        let sql = format!("SELECT 'x'::name {op} $1");
        let mut stmt = conn.prepare(&sql).unwrap();
        assert_eq!(stmt.parameter_types(), [25]);
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_text("X"))
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows[0][0].as_int(), Some(answer), "{sql}");
    }
}

#[test]
fn exists_still_needs_the_input_function_of_a_literal() {
    let conn = connect();
    for sql in [
        "SELECT EXISTS (SELECT 'a' * '(1,2)'::point)",
        "SELECT EXISTS (SELECT 'bad'::point)",
        "SELECT EXISTS (SELECT 'bad'::point[])",
        "SELECT EXISTS (SELECT 'x'::int4range)",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
    let invalid = "SELECT EXISTS (SELECT 'bad'::int)";
    assert_eq!(
        conn.prepare(invalid).err().expect(invalid).sqlstate,
        "22P02"
    );
    conn.prepare("SELECT EXISTS (SELECT '42'::int)").unwrap();
}

#[test]
fn a_missing_input_function_does_not_hide_a_type_error() {
    let conn = connect();
    for (sql, state) in [
        ("SELECT '(1,2)'::point + true", "42883"),
        ("SELECT '(1,2)'::point, $2::int", "42P18"),
        ("SELECT EXISTS (SELECT 'bad'::point, 1+false)", "42883"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
}

#[test]
fn a_refused_call_cannot_hide_a_window_error() {
    let sql = "SELECT f2(ROW(1,sum(1) OVER (ORDER BY 1+true)))";
    assert_eq!(connect().prepare(sql).err().expect(sql).sqlstate, "42883");
}

#[test]
fn scalar_subqueries_see_parameters_from_earlier_operands() {
    let conn = connect();
    for (sql, param, result) in [
        ("SELECT $1::int + (SELECT $1::bigint)", 23, 20),
        ("SELECT $1::bigint + (SELECT $1::int)", 20, 20),
        ("SELECT (SELECT $1::bigint) + $1::int", 20, 20),
        ("SELECT coalesce($1::int, (SELECT $1::bigint))", 23, 20),
        ("SELECT $1::int BETWEEN 1 AND (SELECT $1::bigint)", 23, 16),
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [param], "{sql}");
        assert_eq!(stmt.result_type(0).unwrap().id.0, result, "{sql}");
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(1))
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows.len(), 1);
    }
    let sql = "SELECT $1 IN (1::bigint, (SELECT $1::int))";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P08");
}

#[test]
fn subqueries_in_window_keys_see_parameters_from_the_targets() {
    let conn = connect();
    for sql in [
        "SELECT row_number() OVER (ORDER BY $1, (SELECT $1::bigint)), $1::int",
        "SELECT row_number() OVER (ORDER BY $1::int, (SELECT $1::bigint))",
        "SELECT row_number() OVER (PARTITION BY (SELECT $1::bigint) ORDER BY $1::int)",
        "SELECT row_number() OVER (ORDER BY (SELECT $1::bigint)), $1::int",
        "SELECT sum($1::int) OVER (ORDER BY (SELECT $1::bigint))",
        "SELECT $1::int + row_number() OVER (ORDER BY (SELECT $1::bigint))",
    ] {
        let stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [23], "{sql}");
    }
}

#[test]
fn a_refused_call_keeps_its_subqueries_for_analysis() {
    let conn = connect();
    for (sql, code) in [
        ("SELECT f2(ROW($1::int,(SELECT $1::bigint)))", "0A000"),
        ("SELECT f2(ROW((SELECT 1), sum(1) OVER ()))", "0A000"),
        (
            "SELECT f2(ROW((SELECT 1), sum(1) OVER (ORDER BY 1+true)))",
            "42883",
        ),
        ("SELECT f2(ROW($2::int,(SELECT $2::bigint)))", "42P18"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
}

#[test]
fn a_catalog_rewrite_keeps_the_planned_scalar_subquery() {
    let conn = connect();
    let sql =
        "SELECT $1::int = 2200 AND obj_description((SELECT $1::oid), 'pg_namespace') IS NOT NULL";
    let mut stmt = conn.prepare(sql).unwrap();
    assert_eq!(stmt.parameter_types(), [23]);
    stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(2200))
        .unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(1));
}

#[test]
fn table_arguments_constrain_parameters_before_their_subqueries() {
    let conn = connect();
    for (sql, oid) in [
        (
            "SELECT 1 FROM generate_series($1::int,(SELECT $1::bigint))",
            23,
        ),
        (
            "SELECT 1 FROM generate_series(1,$1::int+(SELECT $1::bigint))",
            23,
        ),
        (
            "SELECT 1 FROM generate_series(1,(SELECT $1::bigint)+$1::int)",
            20,
        ),
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
        assert_eq!(stmt.parameter_types(), [oid], "{sql}");
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(1))
            .unwrap();
        assert!(!stmt.run_collect_rows().unwrap().is_empty());
    }
}

#[test]
fn hypothetical_aggregates_check_their_arguments_before_refusing_execution() {
    let conn = connect();
    for (sql, code) in [
        ("SELECT rank($1) WITHIN GROUP (ORDER BY 1)", "0A000"),
        ("SELECT dense_rank('1') WITHIN GROUP (ORDER BY 1)", "0A000"),
        ("SELECT rank(1,2) WITHIN GROUP (ORDER BY 1)", "42883"),
        (
            "SELECT percent_rank('x') WITHIN GROUP (ORDER BY 1)",
            "22P02",
        ),
        (
            "SELECT cume_dist($1,$1) WITHIN GROUP (ORDER BY 1,2::bigint)",
            "42P08",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
    conn.prepare("SELECT rank() OVER (ORDER BY 1)").unwrap();
}

#[test]
fn group_by_checks_an_alias_only_when_no_input_column_matches() {
    let conn = connect();
    conn.execute("CREATE TABLE grouping(i integer)").unwrap();
    let sql = "SELECT i AS z, i+1 AS z FROM grouping GROUP BY z";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42702");
    conn.prepare("SELECT i AS i, i+1 AS i FROM grouping GROUP BY i")
        .unwrap();
    conn.prepare("SELECT i AS z, i AS z FROM grouping GROUP BY z")
        .unwrap();
}

#[test]
fn group_by_reuses_the_calls_in_a_bound_target() {
    let conn = connect();
    conn.execute("CREATE TABLE grouping(i integer)").unwrap();
    for sql in [
        "SELECT sqrt(i) AS z FROM grouping GROUP BY z",
        "SELECT i + '1' AS z FROM grouping GROUP BY z",
        "SELECT abs(i + '1') AS z FROM grouping GROUP BY z",
    ] {
        conn.prepare(sql).unwrap_or_else(|e| panic!("{sql} {e:?}"));
    }
}

#[test]
fn matching_scalar_subqueries_can_share_an_alias() {
    let conn = connect();
    conn.prepare("SELECT (SELECT 1) AS z, (SELECT 1) AS z ORDER BY z")
        .unwrap();
    let sql = "SELECT (SELECT 1) AS z, (SELECT 2) AS z ORDER BY z";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42702");
}

#[test]
fn distinct_on_checks_the_sort_prefix_before_limit() {
    let conn = connect();
    conn.execute("CREATE TABLE sorting(i integer, j integer)")
        .unwrap();
    let sql = "SELECT DISTINCT ON (i) i FROM sorting ORDER BY j LIMIT 1+true";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P10");
    conn.prepare("SELECT DISTINCT ON (i) i FROM sorting ORDER BY i::int")
        .unwrap();
}

#[test]
fn row_null_tests_are_typed_before_expansion() {
    let conn = connect();
    for (call, predicate) in [
        ("pg_tablespace_databases(2200::oid)", "IS NOT NULL"),
        ("json_array_elements('[]'::json)", "IS NULL"),
    ] {
        let direct = format!("SELECT {call}");
        let sql = format!("SELECT ROW({call},1) {predicate}");
        // Missing execution support must give the same error as the call
        // itself. A synthetic AND used to report a boolean type error.
        assert_eq!(
            conn.prepare(&sql).err().expect(&sql).sqlstate,
            conn.prepare(&direct).err().expect(&direct).sqlstate,
            "{sql}"
        );
    }
    for (sql, code) in [
        (
            "SELECT DISTINCT ROW(1,2) IS NULL ORDER BY (1 IS NULL AND 2 IS NULL)",
            "42P10",
        ),
        (
            "SELECT ROW(1,2) IS NOT NULL AS z, (1 IS NOT NULL AND 2 IS NOT NULL) AS z ORDER BY z",
            "42702",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
}

#[test]
fn all_preserves_the_operator_and_quantifier() {
    let conn = connect();
    let sql = "SELECT DISTINCT 1 <> ALL(ARRAY[1]) ORDER BY NOT (1 = ANY(ARRAY[1]))";
    assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, "42P10");
    let sql = "SELECT 1 <> ALL(ARRAY[generate_series(1,2)])";
    let direct = "SELECT generate_series(1,2)";
    assert_eq!(
        conn.prepare(sql).err().expect(sql).sqlstate,
        conn.prepare(direct).err().expect(direct).sqlstate,
    );
}

#[test]
fn jsonb_concatenation_cannot_run_as_text() {
    let conn = connect();
    for sql in [
        "SELECT COALESCE('{}'::jsonb, '{}'::jsonb || '{}'::jsonb)",
        "SELECT LEAST('{}'::jsonb, '{}'::jsonb || '{}'::jsonb)",
        "SELECT CASE WHEN true THEN '{}'::jsonb ELSE '{}'::jsonb || '{}'::jsonb END",
        "SELECT NULLIF('{}'::jsonb, '{}'::jsonb || '{}'::jsonb)",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}

#[test]
fn not_ilike_keeps_the_negated_operator() {
    let conn = connect();
    for (sql, state) in [
        (
            "SELECT DISTINCT 'x' NOT ILIKE 'y' ORDER BY NOT ('x' ILIKE 'y')",
            "42P10",
        ),
        (
            "SELECT 'x' NOT ILIKE 'y' AS z, NOT ('x' ILIKE 'y') AS z ORDER BY z",
            "42702",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
    let sql = "SELECT 'a' NOT ILIKE string_to_table('a,b',',')";
    let direct = "SELECT 'a' ILIKE string_to_table('a,b',',')";
    assert_eq!(
        conn.prepare(sql).err().expect(sql).sqlstate,
        conn.prepare(direct).err().expect(direct).sqlstate,
    );
}

#[test]
fn a_resolved_call_can_lack_an_implementation() {
    let conn = connect();
    for (sql, code) in [
        ("SELECT float84ge(1::float8, 2::float4)", "0A000"),
        ("SELECT float84ge(true, false)", "42883"),
        ("SELECT no_such_function(1)", "42883"),
        ("SELECT hashchar($2)", "42P18"),
        ("SELECT n, bit_xor(n) FROM t", "42803"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
}

#[test]
fn update_binds_the_right_hand_side_before_rejecting_a_duplicate() {
    let conn = connect();
    conn.execute("CREATE TABLE p(v int)").unwrap();
    for (sql, state) in [
        ("UPDATE p SET v = 1, v = 2", "42601"),
        ("UPDATE p SET v = 1, v = missing", "42703"),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
}

#[test]
fn postgres_checks_explicit_collations_before_engine_collations() {
    let conn = connect();
    for (sql, code) in [
        (r#"SELECT 'a' COLLATE "C" = 'x' COLLATE "POSIX""#, "42P21"),
        (
            r#"SELECT count(DISTINCT 'a' COLLATE "C" ORDER BY 'a' COLLATE "POSIX")"#,
            "42P10",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, code, "{sql}");
    }
    conn.prepare(r#"SELECT 'a' COLLATE "C" = 'x' COLLATE "C""#)
        .unwrap();
}

#[test]
fn planning_limits_are_not_source_type_errors() {
    let conn = connect();
    for sql in [
        "SELECT array_position(ARRAY[1], 1, 2)",
        "SELECT (SELECT ROW(1,2))",
        "SELECT sum(n) OVER (ORDER BY CURRENT_DATE RANGE '1 day' PRECEDING) FROM t",
        "SELECT string_agg(DISTINCT n::text, ',') FROM t",
        "SELECT min(1) OVER () IN (SELECT 1)",
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY n DESC) FROM t",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}

#[test]
fn postgres_parser_diagnostics_keep_their_sqlstate() {
    let conn = connect();
    for (sql, state) in [
        (r"SELECT E'\u00'", "22025"),
        (r"SELECT U&'\ud800'", "42601"),
        (r"SELECT E'\x00'", "22021"),
        ("SELECT 1::float(54)", "22023"),
        ("SELECT sum(1) OVER (ROWS UNBOUNDED FOLLOWING)", "42P20"),
        (
            "SELECT sum(1) OVER (ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW)",
            "42P20",
        ),
    ] {
        assert_eq!(conn.prepare(sql).err().expect(sql).sqlstate, state, "{sql}");
    }
}

#[test]
fn nested_operators_use_the_resolved_null_type() {
    let conn = connect();
    for sql in [
        "SELECT interval '1 day' - (NULL - time '01:00')",
        "SELECT interval '1 day' - (time '01:00' - NULL)",
    ] {
        let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(stmt.result_type(0).unwrap().id.0, 1186);
        assert_eq!(
            stmt.run_collect_rows().unwrap()[0][0],
            turso_core::Value::Null
        );
    }
}

#[test]
fn a_postgres_json_call_cannot_use_a_sqlite_function_of_the_same_name() {
    let conn = connect();
    for sql in [
        "SELECT json_object(ARRAY['x','y'])",
        "SELECT jsonb_object(NULL::text[])",
        "SELECT jsonb_object(ARRAY['x'], ARRAY['y'])",
    ] {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}
