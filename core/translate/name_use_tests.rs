//! Tests of [Resolver::rename_binding]: the names that the binder reports to a
//! rename. Each test parses SQL with name positions, binds it, and marks each
//! reported name in the SQL text with `<` and `>`.

use super::alter_rename::{name_token_span, schema_resolver};
use super::emitter::{NameUses, RenameBinding, UnusedCtes};
use super::expr::{bind_self_reference, SelfReference};
use super::plan::QueryDestination;
use super::select::prepare_select_plan;
use crate::alloc::TryClone;
use crate::dialect::cannot_parse::DialectThatCannotParse;
use crate::io::MemoryIO;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::ident::SqliteIdentRules;
use crate::schema::{BTreeTable, Table};
use crate::security::roles::SessionRole;
use crate::sync::Arc;
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts, QueryMode};
use crate::{ConnectOpts, Database, SymbolTable, MAIN_DB_ID};
use turso_ast::{Cmd, CreateTableBody, Stmt, TableConstraint, TableInternalId};
use turso_parser::parser::Parser;

const SCHEMA: &[&str] = &[
    "CREATE TABLE t(a, b)",
    "CREATE TABLE u(a, c)",
    "CREATE TABLE p(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE s(x)",
];

#[test]
fn unqualified_column() {
    assert_eq!(
        marked("SELECT a, b FROM t WHERE a > 1 ORDER BY a", "t", Some("a")),
        "SELECT <a>, b FROM t WHERE <a> > 1 ORDER BY <a>"
    );
}

#[test]
fn qualified_column() {
    assert_eq!(
        marked("SELECT t.a, u.a FROM t, u WHERE t.a = u.a", "t", Some("a")),
        "SELECT t.<a>, u.a FROM t, u WHERE t.<a> = u.a"
    );
    assert_eq!(
        marked("SELECT x.a FROM t AS x", "t", Some("a")),
        "SELECT x.<a> FROM t AS x"
    );
}

#[test]
fn doubly_qualified_column() {
    assert_eq!(
        marked("SELECT main.t.a FROM t", "t", Some("a")),
        "SELECT main.t.<a> FROM t"
    );
    assert_eq!(
        marked("SELECT main.t.a FROM t", "t", None),
        "SELECT main.<t>.a FROM <t>"
    );
}

#[test]
fn result_alias_in_order_by_is_not_reported() {
    assert_eq!(
        marked("SELECT a AS a FROM t ORDER BY a", "t", Some("a")),
        "SELECT <a> AS a FROM t ORDER BY a"
    );
    assert_eq!(
        marked("SELECT b AS a FROM t ORDER BY a", "t", Some("a")),
        "SELECT b AS a FROM t ORDER BY a"
    );
}

#[test]
fn compound_order_by_term() {
    // Results checked with sqlite3 3.50.4: a term that matches a result
    // column of an arm is bound in that arm. A term that matches an AS name
    // or is a column number is not bound.
    for (sql, table, column, expected) in [
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY a",
            "t",
            "a",
            "SELECT <a> FROM t UNION SELECT a FROM u ORDER BY <a>",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY a",
            "u",
            "a",
            "SELECT a FROM t UNION SELECT <a> FROM u ORDER BY a",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY a COLLATE nocase",
            "t",
            "a",
            "SELECT <a> FROM t UNION SELECT a FROM u ORDER BY <a> COLLATE nocase",
        ),
        (
            "SELECT a FROM t INTERSECT SELECT a FROM u ORDER BY a",
            "t",
            "a",
            "SELECT <a> FROM t INTERSECT SELECT a FROM u ORDER BY <a>",
        ),
        (
            "SELECT a FROM t EXCEPT SELECT a FROM u ORDER BY a DESC",
            "t",
            "a",
            "SELECT <a> FROM t EXCEPT SELECT a FROM u ORDER BY <a> DESC",
        ),
        (
            "SELECT a FROM t UNION SELECT c FROM u ORDER BY c",
            "u",
            "c",
            "SELECT a FROM t UNION SELECT <c> FROM u ORDER BY <c>",
        ),
        (
            "SELECT b FROM t UNION SELECT a FROM u ORDER BY a",
            "t",
            "a",
            "SELECT b FROM t UNION SELECT a FROM u ORDER BY a",
        ),
        (
            "SELECT a AS x FROM t UNION SELECT a FROM u ORDER BY x",
            "t",
            "a",
            "SELECT <a> AS x FROM t UNION SELECT a FROM u ORDER BY x",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1",
            "t",
            "a",
            "SELECT <a> FROM t UNION SELECT a FROM u ORDER BY 1",
        ),
        (
            "SELECT a+1 FROM t UNION SELECT a FROM u ORDER BY a+1",
            "t",
            "a",
            "SELECT <a>+1 FROM t UNION SELECT a FROM u ORDER BY <a>+1",
        ),
        // A name that matches the name of a result column is bound too.
        (
            "SELECT a FROM t UNION SELECT b FROM t ORDER BY a",
            "t",
            "a",
            "SELECT <a> FROM t UNION SELECT b FROM t ORDER BY <a>",
        ),
        // The name of the first result column matches, but the term is
        // ambiguous in that arm. The rename goes on to the next arm. There an
        // AS name matches, so the term is not bound, as in SQLite.
        (
            "SELECT t.a FROM t, u UNION SELECT b AS a FROM t ORDER BY a",
            "t",
            "a",
            "SELECT t.<a> FROM t, u UNION SELECT b AS a FROM t ORDER BY a",
        ),
        // No arm matches the term as SQLite matches it, so only the name of
        // the result column matches. The term is not bound.
        (
            "SELECT t.a FROM t, u UNION SELECT b FROM t ORDER BY a",
            "t",
            "a",
            "SELECT t.<a> FROM t, u UNION SELECT b FROM t ORDER BY a",
        ),
        (
            "SELECT b AS a FROM t UNION SELECT b FROM t ORDER BY a",
            "t",
            "a",
            "SELECT b AS a FROM t UNION SELECT b FROM t ORDER BY a",
        ),
        // The name is ambiguous in the first arm, so SQLite binds it in the
        // second arm.
        (
            "SELECT x.a FROM t x, t y UNION SELECT a FROM t ORDER BY a",
            "t",
            "a",
            "SELECT x.<a> FROM t x, t y UNION SELECT <a> FROM t ORDER BY <a>",
        ),
        (
            "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY t.a",
            "t",
            "a",
            "SELECT <a> FROM t UNION ALL SELECT a FROM u ORDER BY t.<a>",
        ),
    ] {
        assert_eq!(marked(sql, table, Some(column)), expected, "{sql}");
    }
}

#[test]
fn subquery_table_shadows_outer_table() {
    assert_eq!(
        marked("SELECT (SELECT a FROM u) FROM t", "t", Some("a")),
        "SELECT (SELECT a FROM u) FROM t"
    );
    assert_eq!(
        marked("SELECT (SELECT a FROM u) FROM t", "u", Some("a")),
        "SELECT (SELECT <a> FROM u) FROM t"
    );
}

#[test]
fn correlated_column() {
    assert_eq!(
        marked(
            "SELECT (SELECT c FROM u WHERE c = b AND u.a = t.a) FROM t",
            "t",
            Some("b")
        ),
        "SELECT (SELECT c FROM u WHERE c = <b> AND u.a = t.a) FROM t"
    );
    assert_eq!(
        marked(
            "SELECT (SELECT c FROM u WHERE c = b AND u.a = t.a) FROM t",
            "t",
            Some("a")
        ),
        "SELECT (SELECT c FROM u WHERE c = b AND u.a = t.<a>) FROM t"
    );
}

#[test]
fn unused_cte_is_bound() {
    assert_eq!(
        marked("WITH x AS (SELECT a FROM t) SELECT 1", "t", Some("a")),
        "WITH x AS (SELECT <a> FROM t) SELECT 1"
    );
}

#[test]
fn unused_cte_with_error() {
    // Checked with sqlite3 3.50.4: an error in an unused CTE does not fail
    // the rename. The names found before the error are kept, and no later
    // CTE body is bound.
    for (sql, expected) in [
        (
            "WITH c AS (SELECT a FROM t), d AS (SELECT nope) SELECT a FROM t",
            "WITH c AS (SELECT <a> FROM t), d AS (SELECT nope) SELECT <a> FROM t",
        ),
        (
            "WITH c AS (SELECT nope, a FROM t) SELECT a FROM t",
            "WITH c AS (SELECT nope, a FROM t) SELECT <a> FROM t",
        ),
        (
            "WITH c AS (SELECT a, nope FROM t) SELECT a FROM t",
            "WITH c AS (SELECT <a>, nope FROM t) SELECT <a> FROM t",
        ),
        (
            "WITH d AS (SELECT nope), c AS (SELECT a FROM t) SELECT 1",
            "WITH d AS (SELECT nope), c AS (SELECT a FROM t) SELECT 1",
        ),
    ] {
        assert_eq!(marked(sql, "t", Some("a")), expected, "{sql}");
    }
}

#[test]
fn unused_cte_after_error_reports_tables_of_from() {
    // Checked with sqlite3 3.50.4. After an unused CTE body fails, SQLite
    // still expands each later body but resolves no names in it. So only the
    // tables of the FROM clauses are renamed, and a CTE name is a table name.
    let p = "WITH c1 AS (SELECT nope FROM t), ";
    for (body, expected) in [
        ("c2 AS (SELECT a FROM t)", "c2 AS (SELECT a FROM <t>)"),
        ("c2 AS (SELECT t.a FROM t)", "c2 AS (SELECT t.a FROM <t>)"),
        (
            "c2 AS (SELECT a FROM t JOIN t AS y USING (a))",
            "c2 AS (SELECT a FROM <t> JOIN <t> AS y USING (a))",
        ),
        (
            "c2 AS (SELECT (SELECT 1 FROM t) FROM t AS x)",
            "c2 AS (SELECT (SELECT 1 FROM t) FROM <t> AS x)",
        ),
        (
            "c2 AS (SELECT a FROM t UNION SELECT a FROM t)",
            "c2 AS (SELECT a FROM t UNION SELECT a FROM <t>)",
        ),
        (
            "c2 AS (SELECT a FROM t, (SELECT x FROM s), t AS z)",
            "c2 AS (SELECT a FROM <t>, (SELECT x FROM s), t AS z)",
        ),
        (
            "c2 AS (SELECT * FROM (SELECT a FROM t))",
            "c2 AS (SELECT * FROM (SELECT a FROM <t>))",
        ),
        (
            "c2 AS (SELECT 1 FROM (t JOIN s), t AS z)",
            "c2 AS (SELECT 1 FROM (<t> JOIN s), <t> AS z)",
        ),
        (
            "c2 AS (SELECT 1 FROM nosuch, t)",
            "c2 AS (SELECT 1 FROM nosuch, t)",
        ),
        ("c2 AS (SELECT 1 FROM c1, t)", "c2 AS (SELECT 1 FROM c1, t)"),
        (
            "c2 AS (SELECT (WITH c9 AS (SELECT 1 FROM t) SELECT 2))",
            "c2 AS (SELECT (WITH c9 AS (SELECT 1 FROM <t>) SELECT 2))",
        ),
        (
            "c2 AS (WITH c8 AS (SELECT 1 FROM t) SELECT 1 FROM c8, t)",
            "c2 AS (WITH c8 AS (SELECT 1 FROM <t>) SELECT 1 FROM c8, t)",
        ),
        (
            "c2 AS (SELECT 1 FROM main.t)",
            "c2 AS (SELECT 1 FROM main.<t>)",
        ),
    ] {
        let sql = format!("{p}{body} SELECT b FROM t");
        let expected = format!("WITH c1 AS (SELECT nope FROM <t>), {expected} SELECT b FROM <t>");
        assert_eq!(marked(&sql, "t", None), expected, "{sql}");
    }
    // A column rename finds nothing in the later bodies.
    let sql = "WITH c1 AS (SELECT nope FROM t), c2 AS (SELECT a FROM t) SELECT a FROM t";
    assert_eq!(
        marked(sql, "t", Some("a")),
        "WITH c1 AS (SELECT nope FROM t), c2 AS (SELECT a FROM t) SELECT <a> FROM t"
    );
}

#[test]
fn cte_and_outer_query() {
    // Checked with sqlite3 3.50.4. SQLite binds an unused CTE body with no
    // outer query visible (renameWalkWith), so t.a does not resolve and is
    // not renamed.
    let sql = "SELECT (WITH c AS (SELECT t.a AS q) SELECT 1) FROM t";
    assert_eq!(marked(sql, "t", Some("a")), sql);
    // A used CTE body sees the outer query. SQLite fails this rename (a known
    // difference), because renameWalkWith binds the used body again without
    // the outer query.
    let sql = "SELECT (WITH c AS (SELECT t.a AS q) SELECT q FROM c) FROM t";
    assert_eq!(
        marked(sql, "t", Some("a")),
        "SELECT (WITH c AS (SELECT t.<a> AS q) SELECT q FROM c) FROM t"
    );
}

#[test]
fn unused_window_is_bound() {
    assert_eq!(
        marked(
            "SELECT 1 FROM t WINDOW w AS (PARTITION BY b ORDER BY a)",
            "t",
            Some("a")
        ),
        "SELECT 1 FROM t WINDOW w AS (PARTITION BY b ORDER BY <a>)"
    );
}

#[test]
fn window_frame_bound_is_not_reported() {
    // SQLite does not resolve the names in a frame bound, so a rename does not
    // change them.
    assert_eq!(
        marked(
            "SELECT sum(b) OVER (ORDER BY b ROWS BETWEEN a PRECEDING AND CURRENT ROW) FROM t",
            "t",
            Some("a")
        ),
        "SELECT sum(b) OVER (ORDER BY b ROWS BETWEEN a PRECEDING AND CURRENT ROW) FROM t"
    );
    assert_eq!(
        marked(
            "SELECT 1 FROM t WINDOW w AS (ORDER BY b ROWS a PRECEDING)",
            "t",
            Some("a")
        ),
        "SELECT 1 FROM t WINDOW w AS (ORDER BY b ROWS a PRECEDING)"
    );
}

#[test]
fn table_names_for_rename_to() {
    assert_eq!(
        marked("SELECT t.a, x.b FROM t, main.t AS x", "t", None),
        "SELECT <t>.a, x.b FROM <t>, main.<t> AS x"
    );
}

#[test]
fn table_star_qualifier() {
    assert_eq!(
        marked("SELECT t.*, x.* FROM t, t AS x", "t", None),
        "SELECT <t>.*, x.* FROM <t>, <t> AS x"
    );
    assert_eq!(
        marked("SELECT t.* FROM t", "t", Some("a")),
        "SELECT t.* FROM t"
    );
}

#[test]
fn using_list_is_not_reported() {
    assert_eq!(
        marked("SELECT b FROM t JOIN u USING (a)", "t", Some("a")),
        "SELECT b FROM t JOIN u USING (a)"
    );
}

#[test]
fn in_table_is_not_reported() {
    assert_eq!(
        marked("SELECT b FROM t WHERE b IN s", "s", None),
        "SELECT b FROM t WHERE b IN s"
    );
}

#[test]
fn rowid_names_the_integer_primary_key() {
    assert_eq!(
        marked("SELECT rowid, p.oid, id FROM p", "p", Some("id")),
        "SELECT <rowid>, p.<oid>, <id> FROM p"
    );
    assert_eq!(
        marked("SELECT rowid FROM t", "t", Some("a")),
        "SELECT rowid FROM t"
    );
}

#[test]
fn check_constraint_through_self_reference() {
    let sql = "CREATE TABLE k(a, b, CHECK (a > b AND k.a > 0))";
    let Some(Cmd::Stmt(Stmt::CreateTable { tbl_name, body, .. })) =
        Parser::new_for_rename(sql.as_bytes()).next_cmd().unwrap()
    else {
        panic!("not a CREATE TABLE");
    };
    let CreateTableBody::ColumnsAndConstraints { constraints, .. } = &body else {
        panic!("no columns");
    };
    let TableConstraint::Check { expr: check, .. } = &constraints[0].constraint else {
        panic!("not a CHECK");
    };
    let mut check = check.as_ref().clone();
    let table = Table::BTree(Arc::new(
        BTreeTable::from_create_table_ast(&tbl_name, &body, 10, false, SqliteIdentRules::get())
            .unwrap(),
    ));
    let (_db, conn) = open_database();
    let schema = conn.schema.read().as_ref().try_clone().unwrap();
    let syms = SymbolTable::new();
    let qualifiers = conn.qualifiers(&schema);
    let resolver = schema_resolver(&conn, &schema, &syms, &qualifiers);
    *resolver.rename_binding.borrow_mut() = Some(target("k", Some(0)));
    bind_self_reference(
        &mut check,
        &table,
        TableInternalId::SELF_TABLE,
        NamespaceRef::root_of(MAIN_DB_ID),
        SelfReference::Check,
        &resolver,
    )
    .unwrap();
    let positions = resolver
        .rename_binding
        .take()
        .unwrap()
        .uses
        .unwrap()
        .positions;
    assert_eq!(
        mark(sql, positions),
        "CREATE TABLE k(a, b, CHECK (<a> > b AND k.<a> > 0))"
    );
}

/// Binds the SELECT `sql` and returns it with each name that the binder
/// reports for the rename of `table` (or of its `column`) marked.
fn marked(sql: &str, table: &str, column: Option<&str>) -> String {
    let (_db, conn) = open_database();
    let mut schema = conn.schema.read().as_ref().try_clone().unwrap();
    for (root_page, create) in (10..).zip(SCHEMA) {
        let Some(Cmd::Stmt(Stmt::CreateTable { tbl_name, body, .. })) =
            Parser::new(create.as_bytes()).next_cmd().unwrap()
        else {
            panic!("not a CREATE TABLE");
        };
        let btree = BTreeTable::from_create_table_ast(
            &tbl_name,
            &body,
            root_page,
            false,
            SqliteIdentRules::get(),
        )
        .unwrap();
        schema
            .add_btree_table(NamespaceId::ROOT, Arc::new(btree))
            .unwrap();
    }
    let column = column.map(|column| {
        schema
            .get_btree_table(NamespaceId::ROOT, table)
            .unwrap()
            .get_column(column)
            .unwrap()
            .0
    });
    let Some(Cmd::Stmt(Stmt::Select(select))) =
        Parser::new_for_rename(sql.as_bytes()).next_cmd().unwrap()
    else {
        panic!("not a SELECT");
    };
    let syms = SymbolTable::new();
    let qualifiers = conn.qualifiers(&schema);
    let resolver = schema_resolver(&conn, &schema, &syms, &qualifiers);
    *resolver.rename_binding.borrow_mut() = Some(target(table, column));
    let mut program = ProgramBuilder::new(
        QueryMode::Normal,
        conn.ident_rules(),
        None,
        ProgramBuilderOpts::new(1, 32, 2),
    );
    prepare_select_plan(
        select,
        &resolver,
        &mut program,
        QueryDestination::ResultRows,
        &conn,
    )
    .unwrap();
    let positions = resolver
        .rename_binding
        .take()
        .unwrap()
        .uses
        .unwrap()
        .positions;
    mark(sql, positions)
}

/// A rename of `column` of the main table `table`.
fn target(table: &str, column: Option<usize>) -> RenameBinding {
    RenameBinding {
        uses: Some(NameUses {
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            table: table.to_string(),
            column,
            positions: Vec::new(),
        }),
        unused_ctes: UnusedCtes::Bind,
    }
}

fn open_database() -> (Arc<Database>, Arc<crate::Connection>) {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (db, conn)
}

/// `sql` with `<` before and `>` after the name at each position. A position
/// that the binder reports more than once is marked once.
fn mark(sql: &str, mut positions: Vec<u32>) -> String {
    positions.sort_unstable();
    positions.dedup();
    let mut out = String::new();
    let mut done = 0;
    for pos in positions {
        let span = name_token_span(sql.as_bytes(), pos as usize - 1);
        out.push_str(&sql[done..span.start]);
        out.push('<');
        out.push_str(&sql[span.clone()]);
        out.push('>');
        done = span.end;
    }
    out.push_str(&sql[done..]);
    out
}
