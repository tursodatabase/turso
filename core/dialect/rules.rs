//! The rules of a dialect that are fixed values.
//!
//! Each dialect returns one [DialectRules] from [Dialect::rules]. The structs
//! have no `Default`, and `scripts/lint/run.sh` refuses `..` in a literal of
//! one of them outside the integration tests. Thus a new field makes each
//! dialect decide its value, as a new method without a default body does.
//!
//! [Dialect::rules]: super::Dialect::rules

use super::{DropColumnInTableForeignKey, ForeignKeyColumnCountCheck, ForeignKeyOrder};
use crate::namespace::NamespaceId;

/// The rules of a dialect that are fixed values, by topic.
#[derive(Debug, Clone, Copy)]
pub struct DialectRules {
    /// How a statement binds its names and clauses: which tables and queries a
    /// name can read, and where an aggregate or a qualified name is allowed.
    pub binding: BindingRules,
    /// How expressions compute their values and types.
    pub values: ValueRules,
    /// How INSERT, UPDATE, DELETE and UPSERT write rows, and how the triggers and
    /// the foreign keys that they fire run.
    pub writes: WriteRules,
    /// How DDL statements and the objects of the schema work.
    pub schema: SchemaRules,
}

/// How a statement binds its names and clauses: which tables and queries a
/// name can read, and where an aggregate or a qualified name is allowed.
#[derive(Debug, Clone, Copy)]
pub struct BindingRules {
    /// Whether `t.c` reads only the nearest query that has a table named `t`.
    ///
    /// SQLite keeps searching outer queries when that table has no column
    /// `c`. PostgreSQL stops there and reports that the column does not
    /// exist.
    pub qualified_column_uses_nearest_table_only: bool,

    /// Whether the arguments of a table function can only name columns of the
    /// tables listed before it in FROM.
    ///
    /// SQLite looks in every table of the query, so `json_each(value)` reads
    /// `json_each.value` and `json_each(t.x), t` is accepted. PostgreSQL only
    /// lets a function in FROM read the tables to its left.
    pub table_function_arguments_read_only_earlier_tables: bool,

    /// Whether the ON, USING or NATURAL condition of a join can only name the
    /// tables listed since the last comma in FROM.
    ///
    /// In SQLite a comma is one more join operator, so the condition of
    /// `a, b JOIN c ON ...` sees `a`. In PostgreSQL JOIN binds tighter than a
    /// comma: the condition only sees `b` and `c`.
    pub join_condition_reads_only_tables_since_comma: bool,

    /// Whether a qualified name such as `x.y`, where no table in scope is
    /// named `x`, is reported as a missing table instead of a missing column.
    ///
    /// SQLite reports "no such column: x.y" (lookupName). PostgreSQL reports
    /// a missing FROM-clause entry for `x`, which is an undefined table.
    pub unknown_qualifier_is_missing_table: bool,

    /// Whether RETURNING names the row that the statement wrote by the table
    /// name of the target, instead of through the FROM entry of the target.
    ///
    /// SQLite resolves RETURNING through the table name, so with
    /// `DELETE FROM t AS x` the term `t.a` works and `x.a` fails. The row is
    /// a pseudo table (trigger.c, codeReturningTrigger, NC_UBaseReg), which
    /// a name with a schema does not find (resolve.c, lookupName), so
    /// `main.t.a` fails. PostgreSQL resolves it through the FROM entry of the
    /// target: `x.a` works, `t.a` is an invalid reference to a FROM-clause
    /// entry, and without an alias `public.t.a` works.
    pub returning_uses_table_name: bool,

    /// Whether an expression stored in the schema is bound when it is
    /// created. A sequence named without a schema is bound to the schema it
    /// is found in, and a call in a column DEFAULT is chosen and checked.
    ///
    /// SQLite stores such an expression as written and resolves it when a
    /// statement uses it, so a database can hold a DEFAULT that names no
    /// function and must still open.
    pub binds_names_at_create: bool,

    /// Whether the body of a CTE can name the columns of the queries around
    /// the FROM clause that uses the CTE.
    ///
    /// SQLite binds the body where a FROM clause names the CTE (select.c,
    /// resolveFromTermToCte), so in
    /// `WITH c AS (SELECT a) SELECT (SELECT a FROM c) FROM t` the body reads
    /// `t.a`. PostgreSQL binds the body where the WITH clause is: it sees
    /// only the queries around the query that has the WITH clause, and
    /// PostgreSQL 18 reports that `a` does not exist (42703).
    pub cte_body_sees_queries_around_its_use: bool,

    /// Whether binding names stops at the first error.
    /// - SQLite's resolver (resolve.c) goes on after an error, and each later
    ///   error replaces the one before it (sqlite3ErrorMsg). It reports an
    ///   aggregate that no query computes later, in the code that reads it
    ///   (expr.c, TK_AGG_FUNCTION).
    /// - PostgreSQL's parse analysis reports each error with ereport(ERROR),
    ///   which leaves the statement at once (elog.c, errfinish), so the first
    ///   error wins. A misused aggregate is one of these errors: 42803 from
    ///   parse_agg.c, check_agglevels_and_constraints, when transformExpr
    ///   reaches the call. Its planner never sees the statement.
    pub binding_stops_at_first_error: bool,

    /// Whether an ORDER BY or DISTINCT ON term can call an aggregate when the
    /// query has no GROUP BY and no aggregate in its result columns or HAVING.
    /// - In SQLite it cannot. A query is an aggregate query when it has a
    ///   GROUP BY or an aggregate in its result columns (resolve.c, resolveSelectStep, which
    ///   sets SF_Aggregate before it resolves the ORDER BY). An aggregate in
    ///   the ORDER BY of another query is a misuse, which the code that reads
    ///   it reports (expr.c, TK_AGG_FUNCTION).
    /// - In PostgreSQL, an aggregate is allowed in ORDER BY and DISTINCT ON
    ///   (parse_agg.c, check_agglevels_and_constraints, EXPR_KIND_ORDER_BY and
    ///   EXPR_KIND_DISTINCT_ON). It sets p_hasAggs, and transformSelectStmt
    ///   (analyze.c) then checks the query as an aggregate query
    ///   (parseCheckAggregates).
    ///
    /// When this is true, binding does not report such an aggregate as a
    /// misuse.
    pub sort_term_allows_aggregate: bool,

    /// Whether the SET values of `UPDATE ... FROM` are an aggregate context:
    /// an aggregate there aggregates over all the joined rows.
    /// - In SQLite they are. It codes UPDATE FROM as a SELECT whose result
    ///   columns are the SET values (update.c, updateFromSelect), so an
    ///   aggregate in SET makes that SELECT an aggregate query.
    /// - In PostgreSQL they are not. An aggregate in SET is an error, with
    ///   or without FROM (parse_agg.c, check_agglevels_and_constraints,
    ///   EXPR_KIND_UPDATE_SOURCE).
    pub update_from_set_computes_aggregates: bool,

    /// Whether a HAVING clause makes the query an aggregate query when the
    /// query has no GROUP BY and no aggregate in its result columns.
    /// - In SQLite it does not. A query is an aggregate query when it has a
    ///   GROUP BY or an aggregate in its result columns (resolve.c,
    ///   resolveSelectStep). Otherwise HAVING is an error: "HAVING clause on
    ///   a non-aggregate query".
    /// - In PostgreSQL it does. The query is grouped into one group, even
    ///   when HAVING calls no aggregate (analyze.c, transformSelectStmt, and
    ///   parse_agg.c, parseCheckAggregates, which checks a query that has
    ///   havingQual), so `SELECT 1 FROM t HAVING true` returns one row.
    pub having_makes_query_grouped: bool,

    /// Whether each ORDER BY term of a SELECT DISTINCT must be a result
    /// column.
    ///
    /// PostgreSQL raises SQLSTATE 42P10 (parse_clause.c,
    /// transformDistinctClause). SQLite sorts by any expression.
    pub distinct_order_by_must_be_result_column: bool,

    /// Whether `CREATE INDEX` accepts qualified column names such as `t.a`
    /// in its indexed terms.
    ///
    /// PostgreSQL accepts them. SQLite raises an error.
    pub allows_qualified_columns_in_index_terms: bool,
}

/// How expressions compute their values and types.
#[derive(Debug, Clone, Copy)]
pub struct ValueRules {
    /// Whether integer division by zero raises an error.
    ///
    /// PostgreSQL raises SQLSTATE 22012. SQLite returns NULL.
    pub errors_on_zero_divisor: bool,

    /// Whether a constant expression that can raise an error, such as
    /// `abs(-9223372036854775808)`, is evaluated only when the statement reaches it.
    ///
    /// SQLite evaluates it the first time it is reached, so
    /// `SELECT abs(-9223372036854775808) FROM t` returns no rows when t is empty.
    /// PostgreSQL evaluates constants when it plans the statement and raises the error.
    pub evaluates_failing_constants_when_reached: bool,

    /// FIXME(pg-catalog): This hand-codes prorettype of the pg_proc entries mod(smallint, smallint), mod(integer, integer) and mod(bigint, bigint), which return their argument type. A lookup in a pg_proc table replaces this.
    /// Whether `mod` of two integers returns an integer.
    ///
    /// PostgreSQL returns an integer. SQLite always returns a REAL.
    pub mod_of_integers_is_integer: bool,

    /// Whether `sum()` and `avg()` count their infinite inputs apart from
    /// the total of the finite ones.
    ///
    /// PostgreSQL does, so a moving window frame gives a finite result again
    /// once its infinite values leave it. SQLite adds them to the total.
    /// Removing a row from a window frame adds its negation, so once an
    /// infinite value leaves, the total is `Inf - Inf`, which is NaN, and
    /// the result stays NULL.
    pub sum_counts_infinite_inputs: bool,

    /// Whether a REAL can be NaN.
    ///
    /// SQLite cannot: a result that is not a number is NULL, and the bits of a
    /// NaN in a database file are read as NULL. So the SQLite dialect never
    /// writes a NaN to a record, and reads one from a record as NULL.
    /// PostgreSQL's float4 and float8 have NaN as a value.
    pub nan_is_a_value: bool,

    /// Whether a subquery used as an expression, such as `x = (SELECT ...)`,
    /// raises an error when it returns more than one row.
    ///
    /// PostgreSQL raises SQLSTATE 21000. SQLite uses the first row.
    pub rejects_scalar_subquery_with_several_rows: bool,

    /// Whether a comparison of a `timestamp` with a `timestamptz` is allowed.
    ///
    /// FIXME(pg-catalog): HACK. This stands in for pg_operator's comparison
    /// operators of the two types and for pg_cast's implicit cast of timestamp
    /// to timestamptz. It is correct ONLY while both types store the same
    /// number and the session time zone is always UTC. Delete it with the
    /// pg_operator and pg_cast lookup. The SQLite frontend has no such cast,
    /// so the comparison is an error there.
    pub compares_timestamp_with_timestamptz: bool,

    /// FIXME(pg-catalog): This hand-codes the absence of pg_cast entries from date and json to numbers, booleans and bytea. It decides a CAST only when `apply_cast` gives `CastDecision::EngineRules`, which the PostgreSQL frontend gives for the types of its `ENGINE_RULE_TYPES`. It also decides what such a column stores, which no cast table covers. Rows for these types in the frontend's cast table replace the CAST half.
    /// Whether a CAST from a custom type that reads text and has an ENCODE
    /// (such as date, timestamp or json) is refused when its target does
    /// not read text.
    ///
    /// PostgreSQL has no cast from these types to numbers, booleans or bytea:
    /// `date '2020-01-01'::int` fails. SQLite reads the text as a number, so
    /// it gives 2020, which is a wrong answer. A number stored into or cast
    /// to one of these types is read as its text, so `20200101::date` gives
    /// 2020-01-01 where PostgreSQL refuses it: tursopg binds a parameter sent
    /// without a type as a number when its text is one, and refusing numbers
    /// would refuse such parameters too.
    pub text_input_types_refuse_other_kinds: bool,

    /// Whether a column of a virtual table that declares a registered type
    /// holds values of that type, as the columns of PostgreSQL's catalogs do.
    pub virtual_columns_have_declared_types: bool,

    /// The name of the function that runs `a @> b` when neither operand is
    /// an array, or None when the array function runs it too.
    ///
    /// PostgreSQL's `@>` also compares jsonb values: the frontend gives a
    /// function that it registers. SQLite has no `@>`, and Turso's `@>`
    /// compares arrays.
    ///
    /// FIXME(pg-catalog): This hand-codes the pg_operator entry `jsonb @> jsonb`, whose function is jsonb_contains, beside the entry `anyarray @> anyarray`, whose function is arraycontains. A lookup in pg_operator by the types of the operands replaces this.
    pub json_contains_function: Option<&'static str>,
}

/// How INSERT, UPDATE, DELETE and UPSERT write rows, and how the triggers and
/// the foreign keys that they fire run.
#[derive(Debug, Clone, Copy)]
pub struct WriteRules {
    /// Whether `ON DELETE RESTRICT` and `ON UPDATE RESTRICT` fail a statement
    /// before the row is deleted or updated and before the action of any
    /// other key runs, when a child row references the old key.
    ///
    /// In SQLite, RESTRICT is one step in [WriteRules::foreign_key_order]. It
    /// runs after the row is deleted or updated, and fails only if a child
    /// row still references the old key at its turn.
    pub checks_restrict_before_actions: bool,

    /// Whether `INSERT ... ON CONFLICT DO UPDATE` fails when the conflicting
    /// row was already inserted or updated by the same statement.
    ///
    /// PostgreSQL raises an error so that the result does not depend on the
    /// order of the proposed rows. SQLite updates the row again.
    pub upsert_rejects_row_written_by_same_statement: bool,

    /// Whether constraint errors report the values that broke the constraint.
    ///
    /// PostgreSQL shows them in the error DETAIL, so custom type and array
    /// values are written with their OUTPUT before the error is raised.
    /// SQLite's messages name only the columns, so no OUTPUT runs.
    pub constraint_errors_show_values: bool,

    /// Whether INSERT generates a rowid for an `INTEGER PRIMARY KEY` that is
    /// NULL or not given.
    ///
    /// SQLite does. PostgreSQL gives a key that is not given the column
    /// DEFAULT, and rejects a NULL key.
    pub generates_integer_primary_keys: bool,

    /// Whether a statement converts the new values of a row to the types of
    /// their columns before it checks NOT NULL.
    ///
    /// PostgreSQL does, so a value that its conversion turns into NULL fails
    /// the check. SQLite checks NOT NULL first, unless the table is STRICT
    /// and has generated columns.
    pub converts_values_before_not_null: bool,

    /// Whether the triggers that a statement fires at the same time run in
    /// the order of their names.
    ///
    /// PostgreSQL runs them in the byte order of their names. SQLite runs the
    /// triggers of a table from the newest to the oldest. The schema keeps a
    /// quoted name of tursopg in lower case, so the order is the order of
    /// PostgreSQL only for names in lower case: PostgreSQL runs `"B"` before
    /// `a`.
    pub fires_triggers_in_name_order: bool,

    /// The function that stands for an assignment to NEW: the command
    /// `SELECT f('column', value)` of a BEFORE trigger sets the column of NEW
    /// to the value, where `f` is this function. None when the dialect has no
    /// such function, as SQLite has none.
    ///
    /// Only tests use this, until tursopg runs the PL/pgSQL trigger functions
    /// that assign to NEW.
    pub trigger_assign_function: Option<&'static str>,

    /// The order in which the foreign keys that reference a row apply to it
    /// when a statement deletes the row or changes its key. The order decides
    /// the result when one key has `RESTRICT` and the action of another key
    /// removes the reference.
    ///
    /// SQLite puts each key that it reads from the schema at the front of
    /// the list of the keys of the parent table, so the newest key comes
    /// first. PostgreSQL fires the triggers of the keys in the order in which
    /// the keys were created.
    pub foreign_key_order: ForeignKeyOrder,
}

/// How DDL statements and the objects of the schema work.
#[derive(Debug, Clone, Copy)]
pub struct SchemaRules {
    /// Whether this dialect needs the custom-type machinery (ENCODE,
    /// affinity metadata) regardless of the experimental database flag.
    /// A dialect whose type system leans on custom types (e.g. PostgreSQL)
    /// sets it, so its databases never open with the machinery off.
    pub requires_custom_types: bool,

    /// Whether a database of this dialect supports namespaces: the objects of
    /// a namespace are kept in the schema rows of the main database
    /// under names that encode the namespace's id, which the loader decodes
    /// and which no user object may be named.
    ///
    /// PostgreSQL stores its schemas this way. SQLite has no namespaces, so
    /// a name that looks like a mangled name is an ordinary name.
    pub supports_namespaces: bool,

    /// Whether a relation name is unique within its schema across kinds, so
    /// that a table and a sequence cannot share one. PostgreSQL's are.
    /// SQLite lets a sequence take a table's name, and keeps its own rules
    /// for tables, views and indexes.
    pub relation_names_unique_across_kinds: bool,

    /// Whether `ALTER TABLE ADD COLUMN` with a non-constant default works on
    /// a table that has rows.
    ///
    /// PostgreSQL rewrites the table and computes the default for each
    /// existing row. SQLite raises an error unless the table is empty.
    pub add_column_computes_default_for_existing_rows: bool,

    /// Whether CREATE TABLE AS declares a column of a registered type that
    /// keeps its stored value, such as a float, with the name of the type, as
    /// PostgreSQL keeps the type of each result column. By default it declares
    /// the affinity of the expression, as SQLite does.
    pub ctas_declares_registered_types: bool,

    /// Whether core compares the types of the two sides of each comparison in
    /// a CHECK constraint of a STRICT table when it creates the table, and
    /// refuses a mismatch such as a text column against an integer. A dialect
    /// that resolves each operator from the types of its operands
    /// ([Dialect::choose_operator]) answers false: its own rules refuse the
    /// operators that have no row, and cast the operands that have one.
    pub core_checks_check_constraint_types: bool,

    /// What ALTER TABLE DROP COLUMN does with a `FOREIGN KEY (...)` table
    /// constraint that names the dropped column.
    pub drop_column_in_table_foreign_key: DropColumnInTableForeignKey,

    /// When CREATE TABLE refuses a foreign key that has a different number
    /// of columns than the column list after `REFERENCES`.
    pub foreign_key_column_count_check: ForeignKeyColumnCountCheck,

    /// The namespaces of a database whose catalog stores no namespaces,
    /// with their ids.
    ///
    /// PostgreSQL has the schema public. SQLite has no namespaces.
    pub default_namespaces: &'static [(NamespaceId, &'static str)],
}

/// The rules of SQLite that are fixed values. The doc of each field says how
/// SQLite and PostgreSQL differ.
///
/// They are in core, as the identifier rules of SQLite are, so that the SQLite
/// frontend and the test dialects of core use the same values.
pub const SQLITE_RULES: DialectRules = DialectRules {
    binding: BindingRules {
        qualified_column_uses_nearest_table_only: false,
        table_function_arguments_read_only_earlier_tables: false,
        join_condition_reads_only_tables_since_comma: false,
        unknown_qualifier_is_missing_table: false,
        returning_uses_table_name: true,
        binds_names_at_create: false,
        cte_body_sees_queries_around_its_use: true,
        binding_stops_at_first_error: false,
        sort_term_allows_aggregate: false,
        update_from_set_computes_aggregates: true,
        having_makes_query_grouped: false,
        distinct_order_by_must_be_result_column: false,
        allows_qualified_columns_in_index_terms: false,
    },
    values: ValueRules {
        errors_on_zero_divisor: false,
        evaluates_failing_constants_when_reached: true,
        mod_of_integers_is_integer: false,
        sum_counts_infinite_inputs: false,
        nan_is_a_value: false,
        rejects_scalar_subquery_with_several_rows: false,
        compares_timestamp_with_timestamptz: false,
        text_input_types_refuse_other_kinds: false,
        virtual_columns_have_declared_types: false,
        json_contains_function: None,
    },
    writes: WriteRules {
        checks_restrict_before_actions: false,
        upsert_rejects_row_written_by_same_statement: false,
        constraint_errors_show_values: false,
        generates_integer_primary_keys: true,
        converts_values_before_not_null: false,
        fires_triggers_in_name_order: false,
        trigger_assign_function: None,
        foreign_key_order: ForeignKeyOrder::NewestFirst,
    },
    schema: SchemaRules {
        requires_custom_types: false,
        supports_namespaces: false,
        relation_names_unique_across_kinds: false,
        add_column_computes_default_for_existing_rows: false,
        ctas_declares_registered_types: false,
        core_checks_check_constraint_types: true,
        drop_column_in_table_foreign_key: DropColumnInTableForeignKey::Refuse,
        foreign_key_column_count_check: ForeignKeyColumnCountCheck::WhenParsed,
        default_namespaces: &[],
    },
};
