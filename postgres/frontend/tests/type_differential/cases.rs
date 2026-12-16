use super::*;
#[test]
#[ignore = "requires PG_DSN"]
fn regressions() {
    let sql = [
        "SELECT (NULL::name)[:1]",
        "SELECT (ARRAY[1])['a' COLLATE \"C\"]",
        "SELECT pg_typeof('x' COLLATE \"C\")",
        "SELECT pg_catalog.txid_current_if_assigned()",
        "SELECT no_such_func(1)",
        "SELECT * FROM nosuchschema.t",
        "DELETE FROM nosuchschema.t",
        "SELECT nextval('nosuchschema.q')",
        "SELECT 'nosuchschema.ty'::regtype",
        "SELECT zeroblob(1000000001)",
        "SELECT 1::no_such_type",
        "SELECT no_such_func(1::no_such_type)",
        "SELECT CASE WHEN true THEN 1 ELSE 1.5 END",
        "SELECT NULLIF(1, 1.5), COALESCE(NULL, NULL), 'x', NULL",
        "SELECT -2147483648, 2147483648, 9223372036854775808, -9223372036854775808",
        "SELECT array_append(ARRAY[1], 2::bigint), array_cat(ARRAY[1], ARRAY[1.2])",
        "SELECT array_length(NULL, 1)",
        "SELECT (SELECT t.x + 1) FROM ty t",
        "SELECT a.x FROM ty a, ty b WHERE a.x=b.x",
        "SELECT x FROM ty a, ty b",
        "SELECT $1 + 1, $1::float8",
        "SELECT $2::int",
        "SELECT $1 IS NULL",
        "SELECT 'a' UNION SELECT 'b'",
        "SELECT 1 UNION SELECT 1.5",
        "VALUES (NULL), (2)",
        "WITH t(v) AS (SELECT 1.2) SELECT (SELECT v) FROM t",
        "SELECT (1,2) = (SELECT 1,2)",
        "SELECT 1 = ANY(ARRAY[1.0,2.0]), 2 < ALL (SELECT 3)",
        "SELECT sum(x) FILTER (WHERE x > 0) OVER () FROM ty",
        "SELECT count(*) FROM ty WHERE x",
        "SELECT pg_typeof($1)",
        "SELECT 1::varchar(3), 'a'::text COLLATE \"C\"",
    ];
    run("regression", "CREATE TEMP TABLE ty(x int)", sql.into_iter());
}

#[test]
#[ignore = "requires PG_DSN"]
fn expanded_regressions() {
    let mut lines = include_str!("expanded.cases").lines();
    run("expanded", lines.next().unwrap(), lines);
}

#[test]
#[ignore = "requires PG_DSN"]
fn grouped_primary_key() {
    let cases = [
        "SELECT i, t FROM ty GROUP BY i, j",
        "SELECT a.t FROM ty a GROUP BY a.i, a.j",
        "SELECT (SELECT a.t) FROM ty a GROUP BY a.i, a.j",
        "SELECT i, t FROM ty GROUP BY i",
        "SELECT i, t FROM ty GROUP BY GROUPING SETS ((i,j),(i))",
        "SELECT i, t FROM ty GROUP BY GROUPING SETS ((i,j),(i,j,t))",
        "SELECT a.t FROM ty a, ty b GROUP BY a.i, b.j",
        "SELECT t FROM (SELECT * FROM ty) a GROUP BY i, j",
    ];
    run(
        "grouped keys",
        "CREATE TEMP TABLE ty (i int, j int, t text, PRIMARY KEY(i,j))",
        cases.into_iter(),
    );
}

#[test]
#[ignore = "requires PG_DSN"]
fn assignments() {
    let cases = [
        "INSERT INTO ty VALUES ($1, $2) RETURNING i, t",
        "INSERT INTO ty(i,i) VALUES (1,1) RETURNING i",
        "INSERT INTO ty VALUES (1,'a') RETURNING max(i)",
        "UPDATE ty SET i=1 RETURNING row_number() OVER ()",
        "UPDATE ty SET i=1 RETURNING generate_series(1,2)",
        "UPDATE ty SET i=sum(i)",
        "UPDATE ty SET i=row_number() OVER ()",
        "UPDATE ty SET i=generate_series(1,2)",
        "UPDATE ty SET i=1,i=2",
        "UPDATE ty SET i=1,i=nosuch",
        "DELETE FROM ty RETURNING count(*)",
        "UPDATE ty SET i=DEFAULT RETURNING i",
        "INSERT INTO ty (i) VALUES (DEFAULT) RETURNING *",
        "UPDATE ty SET t=42 WHERE i=1 RETURNING t",
        "UPDATE ty SET i=1 FROM ty b WHERE ty.i=b.i RETURNING *",
        "UPDATE ty SET i=1 FROM ty b WHERE ty.i=b.i RETURNING i",
        "UPDATE ty SET i=1 FROM ty b WHERE ty.i=b.i RETURNING b.i",
        "INSERT INTO ty (i) VALUES ('nonsense') RETURNING i",
        "INSERT INTO ty (i) SELECT '1' RETURNING i+1",
        "INSERT INTO ty (t) VALUES (1),(NULL) RETURNING t",
        "INSERT INTO ty DEFAULT VALUES RETURNING *",
        "UPDATE ty SET i=$1, t=$1::integer",
        "UPDATE ty SET i=$1::integer, t=$1",
        "UPDATE ty SET i=$1, t=$1 WHERE i=$1",
        "UPDATE ty SET t=$1 WHERE i=$1",
        "UPDATE ty SET i=$1::int RETURNING $1",
        "UPDATE ty SET i=$1::int RETURNING $1::bigint",
        "UPDATE ty SET i=$1 RETURNING $1::bigint",
        "UPDATE ty SET t=$1 RETURNING $1::int",
        "UPDATE ty SET i=$1::bigint RETURNING $1::int",
        "UPDATE ty SET i=1 WHERE i=$1 RETURNING $1::bigint",
        "UPDATE ty SET i=$1 WHERE i=$1 RETURNING $1",
        "UPDATE ty SET i=$1 WHERE i=$1 RETURNING $1::text",
        "UPDATE ty SET i=$1::int WHERE t=$1 RETURNING $1",
        "UPDATE ty SET i=$1 WHERE $2 RETURNING $2",
        "UPDATE ty SET t=$1 + 1 WHERE i=$1 RETURNING $1",
        "UPDATE ty SET i=$1 WHERE $1::bigint = 1 RETURNING $1::integer",
        "UPDATE ty SET i=$1 + 1 WHERE $1::bigint = 1 RETURNING $1",
        "UPDATE ty SET i=1 FROM ty a WHERE ty.i=$1 RETURNING a.i,$1",
        "UPDATE ty SET i=1 WHERE i=$1 RETURNING (SELECT $1)",
        "UPDATE ty SET i=1 WHERE i=$1 RETURNING pg_typeof($1)",
        "UPDATE ty SET i=$1 WHERE $1::text='1' RETURNING $1",
        "UPDATE ty SET i='bad' WHERE i=true RETURNING ty.i",
        "UPDATE ty SET i=1/false WHERE i=1 RETURNING nonexistent",
        "UPDATE ty SET i=1 WHERE i=true RETURNING nonexistent",
        "UPDATE ty SET t=$1 WHERE i=$2 RETURNING t,$2",
        "UPDATE ty SET i=1 WHERE i=$1 RETURNING $1",
        "UPDATE ty SET i=1 WHERE $1 RETURNING $1",
        "UPDATE ty SET i=1 WHERE i=$1 RETURNING $1::text",
        "UPDATE ty SET i=$1 RETURNING $1",
        "DELETE FROM ty WHERE i=$1 RETURNING $1",
        "INSERT INTO ty(i) VALUES ($1) RETURNING $1",
        "UPDATE ty SET i=$1, t=i WHERE i=$2 RETURNING i, $1",
        "UPDATE ty SET i=$1, t=$1",
        "UPDATE ty SET i=$1, t=$1::text",
        "UPDATE ty SET t=$1, i=$1",
        "UPDATE ty SET t=$1, i=$1::int",
        "UPDATE ty SET i=$1, t=$1::varchar",
        "UPDATE ty SET i=$1, t=$1::text RETURNING $1::int",
        "INSERT INTO ty(i,t) SELECT $1,$1",
        "INSERT INTO ty(i,t) SELECT $1,$1::text",
        "INSERT INTO ty(i,t) VALUES ($1,$1),($1,$1)",
        "UPDATE ty SET i=$1,t=$1 WHERE i=$1",
        "UPDATE ty SET i=$1,t=$1 WHERE t=$1",
        "INSERT INTO ty(i,t) VALUES ($1,$1)",
        "INSERT INTO ty(i,t) VALUES ($1,$1::text)",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,$1)",
        "INSERT INTO ty(i,t) VALUES ($1,$1) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1::int,$1) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,($1 + 1)) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,upper($1)) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,$1::int) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,upper($1))",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,$1::text)",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,$1::int)",
        "INSERT INTO ty(i,t) VALUES ($1,DEFAULT),(DEFAULT,$1)",
        "INSERT INTO ty(i,t) VALUES($1, (SELECT $1::text))",
        "INSERT INTO ty(i,t) VALUES(DEFAULT,$1) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,$1) RETURNING $1",
        "INSERT INTO ty(i,t) VALUES ($1,'ok'),(2,'go') RETURNING $1",
        "INSERT INTO ty(i,t) SELECT $1,'ok' RETURNING $1",
        "INSERT INTO ty(i,t) SELECT 1,'ok' RETURNING $1",
        "INSERT INTO ty(i,t) SELECT $1,$1::int RETURNING $1",
        "INSERT INTO ty(i,t) SELECT 'bad','ok' RETURNING bad",
        "INSERT INTO ty(i,t) SELECT $1,'a' UNION ALL SELECT 1,'b' RETURNING $1",
        "INSERT INTO ty(i) SELECT 'abc' UNION ALL SELECT 1",
        "INSERT INTO ty(i) SELECT 'bad' UNION ALL SELECT '1'",
        "INSERT INTO ty(i) SELECT 'ok'::text UNION ALL SELECT 'ok'",
        "INSERT INTO ty(i) SELECT '1' INTERSECT SELECT '2'",
        "INSERT INTO ty(i) SELECT $1 UNION SELECT 1 RETURNING i,$1",
        "INSERT INTO ty(i) SELECT 'a' EXCEPT SELECT 'b'",
        "INSERT INTO ty(i) SELECT 1 UNION SELECT true",
        "INSERT INTO ty(i) SELECT 1,2 UNION ALL SELECT 3,4",
        "INSERT INTO ty(t) SELECT 1 UNION ALL SELECT 2",
        "INSERT INTO ty(i) VALUES (1) UNION ALL SELECT '2'",
        "INSERT INTO ty(i) VALUES (1),(2) UNION ALL SELECT 3",
        "INSERT INTO ty(i) SELECT 1 UNION ALL VALUES (2),(3)",
        "INSERT INTO ty(i) VALUES (1),(2) UNION ALL VALUES (3),(4)",
        "INSERT INTO ty(i) VALUES ('bad') UNION ALL SELECT 1",
        "INSERT INTO ty(i) VALUES ('1') UNION ALL SELECT '1'",
        "INSERT INTO ty(i) SELECT '1' UNION ALL VALUES ('2')",
        "INSERT INTO ty(i) SELECT 1 UNION ALL VALUES ('bad')",
        "INSERT INTO ty(t) SELECT 1 UNION ALL VALUES ('2')",
        "UPDATE ty SET i=now() RETURNING i",
        "UPDATE ty SET z=1",
        "DELETE FROM ty WHERE i=$1 RETURNING *",
        "DELETE FROM ty WHERE i RETURNING 'ok'",
        "SELECT a.z FROM ty AS a(z)",
        "SELECT a.* FROM ty AS a(z,z)",
        "SELECT a.z FROM ty AS a(z,z)",
        "SELECT a.z FROM ty AS a(z,s,q)",
        "SELECT a.z FROM ty AS a(z) TABLESAMPLE SYSTEM (10)",
        "SELECT d::ty FROM (SELECT 1 AS x, 'a'::text AS x) AS d",
        "SELECT i FROM ty JOIN ty b USING(i)",
        "SELECT * FROM ty a JOIN ty b USING(i)",
        "SELECT lefty.i FROM ty lefty JOIN ty righty ON lefty.i=righty.i",
        "SELECT (SELECT x.i FROM ty x WHERE x.i=ty.i) FROM ty",
        "WITH x AS (SELECT 2 AS i) UPDATE ty SET i=x.i FROM x RETURNING ty.i",
    ];
    run(
        "assignment",
        "CREATE TEMP TABLE ty (i int, t text)",
        cases.into_iter(),
    );
}

#[test]
#[ignore = "requires PG_DSN"]
fn session_types() {
    let ddl = "CREATE TEMP TABLE ty(i int);
               CREATE DOMAIN posint AS int;
               CREATE TYPE mood AS ENUM ('happy');
               CREATE SCHEMA other;
               CREATE TYPE other.mood AS ENUM ('sad');
               CREATE TEMP TABLE local_types(x posint, y mood, z mood[])";
    let sql = [
        "SELECT x, y, z, x + 1 FROM local_types",
        "SELECT pg_typeof(x), pg_typeof(y), pg_typeof(z) FROM local_types",
        "SELECT NULL::posint, NULL::mood",
        "SELECT ARRAY[y], z[1], coalesce(y, y) FROM local_types",
        "SELECT y = 'nope' FROM local_types",
        "SELECT '{happy,nope}'::mood[]",
        "SELECT 'happy'::mood, '{happy}'::mood[]",
        "SELECT ARRAY[1,2]::mood",
        "SELECT $1::posint, $2::mood, $3::mood[], $4::posint[]",
        "SELECT y = $1, z = $2, x = $3 FROM local_types",
        "SELECT y::text, z::text, x::int FROM local_types",
        "SELECT $1::other.mood, $2::mood, '{sad}'::other.mood[]",
        "SELECT 'happy'::other.mood",
    ];
    // A server allocates fresh OIDs for each fixture. Only a snapshot
    // shares these identities. Check the production identities separately.
    if use_postgres() {
        // A missing storage registration must not turn these casts into skips.
        assert_eq!(run("session types", ddl, sql.into_iter()), 0);
    } else {
        let pg = LivePg::connect_from_env().unwrap();
        let conn = fixture(&pg, ddl, false);
        let schema = conn.inner().current_schema();
        let ids = |ns: &str, name: &str| {
            let ty = crate::catalog::user_types(&schema)
                .find(|t| {
                    t.def.display_name() == name
                        && schema.namespace_name(t.def.namespace().unwrap()) == Some(ns)
                })
                .unwrap();
            (ty.oid as u32, ty.array_oid as u32)
        };
        let (domain, domains) = ids("public", "posint");
        let (mood, moods) = ids("public", "mood");
        let (other, others) = ids("other", "mood");
        assert_ne!(mood, other);
        let params = vec![domain, mood, moods, domains];
        let expected = [
            Ok((vec![domain, mood, moods, 23], vec![])),
            Ok((vec![2206; 3], vec![])),
            Ok((vec![domain, mood], vec![])),
            Ok((vec![moods, mood, mood], vec![])),
            Err("22P02"),
            Err("22P02"),
            Ok((vec![mood, moods], vec![])),
            Err("42846"),
            Ok((params.clone(), params)),
            Ok((vec![16; 3], vec![mood, moods, 23])),
            Ok((vec![25, 25, 23], vec![])),
            Ok((vec![other, mood, others], vec![other, mood])),
            Err("22P02"),
        ];
        assert_eq!(sql.len(), expected.len());
        for (s, expected) in sql.into_iter().zip(expected) {
            let actual = conn
                .prepare(s)
                .map(|st| describe(&st, s))
                .map_err(|err| err.sqlstate);
            assert_eq!(actual, expected, "{s}");
        }
    }
}

#[test]
#[ignore = "requires PG_DSN"]
fn inferred_parameters() {
    let (seed, sql) = expressions::parameterized();
    run(
        &format!("parameters seed={seed}"),
        &format!("CREATE TEMP {}", expressions::TABLE),
        sql.iter().map(String::as_str),
    );
}

#[test]
#[ignore = "requires PG_DSN"]
fn literal_inputs() {
    let mut lines = include_str!("literals.cases").lines();
    let ddl = lines.next().unwrap();
    run("literals", ddl, lines);
}

#[test]
#[ignore = "requires PG_DSN"]
fn unsupported_syntax() {
    let mut lines = include_str!("syntax.cases").lines();
    run("syntax", lines.next().unwrap(), lines);
}

#[test]
#[ignore = "requires PG_DSN"]
fn expressions_and_arguments() {
    let (seed, count) = settings();
    let mut rng = generator::Lcg(seed);
    let mut cases = (0..count).flat_map(|i| {
        let case = expressions::generate(&mut rng, i);
        [case.sql(), case.probe()]
    });
    run_with(
        "expressions",
        &format!("CREATE TEMP {}", expressions::TABLE),
        |_| cases.next(),
    );
}

#[test]
fn xml_requires_feature_support() {
    let conn = open();
    conn.prepare("SELECT '<x/>'::text AS xml").unwrap();
    for sql in include_str!("xml_refusals.cases").lines() {
        assert_eq!(
            conn.prepare(sql).err().expect(sql).sqlstate,
            "0A000",
            "{sql}"
        );
    }
}
