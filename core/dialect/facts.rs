//! The answers of a dialect that never change, such as "can a REAL be NaN?".

use super::{
    CompoundOrderByTerms, ConstraintIndexName, ForeignKeyColumnsCheck, ForeignKeyOrder,
    FrameOffsetEvaluation, LimitOffsetEvaluation, UnchangedChildKeyCheck, UpdateClause,
    WindowArgumentEvaluation,
};
use crate::namespace::NamespaceId;

/// The constant answers of a dialect: where SQLite and PostgreSQL differ, and which way
/// this dialect takes. Core reads them through [crate::dialect::Dialect::facts].
///
/// The structs have no default, and a dialect lists every field. Thus a new field does not
/// compile until each dialect gives its answer. Only a test dialect takes the other fields
/// from [SQLITE_FACTS] with `..`.
#[derive(Debug, Clone, Copy)]
pub struct DialectFacts {
    pub names: NameFacts,
    pub queries: QueryFacts,
    pub values: ValueFacts,
    pub foreign_keys: ForeignKeyFacts,
    pub writes: WriteFacts,
    pub schema: SchemaFacts,
}

/// How the names in a statement find what they name.
#[derive(Debug, Clone, Copy)]
pub struct NameFacts {
    /// Whether `t.c` reads only the nearest query that has a table named `t`. If not, the
    /// search goes on in the outer queries when that table has no column `c`. Example:
    /// `SELECT (SELECT t.b FROM (SELECT 1 AS x) AS t) FROM t` reads the outer `t.b` in SQLite.
    /// PostgreSQL fails with 42703. If true, the name also fails when that query has two tables
    /// `t`, such as `s1.t` and `s2.t`, and only one has the column.
    pub qualified_column_uses_nearest_table_only: bool,

    /// Whether the ON, USING or NATURAL condition of a join can name only the tables since the
    /// last comma in FROM. Example: `SELECT * FROM a, b JOIN c ON a.x = c.x` works in SQLite.
    /// PostgreSQL fails, because JOIN binds tighter than a comma there.
    pub join_condition_reads_only_tables_since_comma: bool,

    /// Whether the column that a JOIN USING or NATURAL JOIN merges is a new column of the join.
    /// A dialect with a typer must say true, and a dialect without one must say false: the typer
    /// makes the value of the new column, and a typed statement cannot read SQLite's
    /// [crate::ast::Expr::MergedColumn].
    ///
    /// Example: `a (x, i) FULL JOIN b (y, i) USING (i)`. In PostgreSQL `i` is a new column, so
    /// `*` gives `i, x, y`, and `a.*` gives the column `a.i`. In SQLite it is the column of `a`
    /// with another value, so `*` gives `x, i, y`, and `i` in `a.*` is `COALESCE(a.i, b.i)` (in
    /// SQLite 3.50; SQLite 3.54 gives `a.i`). It also decides the order of the columns of NATURAL
    /// JOIN, and whether `*` of a parenthesized join keeps another column with the merged name.
    pub using_makes_new_column: bool,

    /// Whether `*` and `t.*` stand for column names that are looked up again. SQLite then fails for
    /// a name that two tables of the same name have: `SELECT * FROM t, t`. PostgreSQL reads each
    /// column of each table, so `SELECT * FROM s1.t, s2.t` works.
    pub star_looks_up_names: bool,

    /// Whether RETURNING names the written row by the table name of the target, not by its
    /// alias. Example: `DELETE FROM t AS x RETURNING t.a` works in SQLite and `x.a` fails. In
    /// PostgreSQL `x.a` works and `t.a` fails. If true, a name with a schema, such as
    /// `main.t.a`, fails too.
    pub returning_uses_table_name: bool,

    /// Whether the body of a CTE can name the columns of the queries around the FROM clause
    /// that uses the CTE. Example: in `WITH c AS (SELECT a) SELECT (SELECT a FROM c) FROM t`,
    /// the body reads `t.a` in SQLite. PostgreSQL fails with 42703, because the body sees only
    /// the queries around the query that has the WITH clause.
    pub cte_body_sees_queries_around_its_use: bool,

    /// Whether a WITH query without RECURSIVE sees its own name and later names.
    /// Example: `WITH c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3)
    /// SELECT * FROM c` recurses in SQLite. PostgreSQL fails: relation "c" does not exist.
    pub plain_with_query_sees_itself_and_later_queries: bool,

    /// The names that read the rowid when no column has that name.
    /// Example: `SELECT rowid FROM t` works in SQLite. The PostgreSQL frontend has only
    /// `__turso_rowid`, so there it fails with 42703.
    ///
    /// In a parenthesized join, SQLite exposes the rowid of each table as a hidden column. The
    /// column gets the first of these names that the table does not declare as a column.
    pub row_id_names: &'static [&'static str],

    /// Whether NATURAL JOIN and USING match the hidden rowid columns of parenthesized joins.
    /// Example: in SQLite, `x JOIN (a JOIN b) NATURAL JOIN (c JOIN d)` has the join condition
    /// `a.rowid = c.rowid`. PostgreSQL matches only the columns that `*` expands to.
    pub parenthesized_join_names_row_ids: bool,

    /// Whether a column of a query gets a new name when an earlier column has its name, in a
    /// subquery in FROM and in CREATE TABLE AS. Example: `SELECT a FROM (SELECT 1 AS a, 2 AS a)`
    /// reads the first column in SQLite, because the second one is `a:1`. In PostgreSQL both are
    /// `a`, so the name fails with 42702, and `CREATE TABLE c AS SELECT 1 AS a, 2 AS a` fails
    /// with 42701.
    pub repeated_columns_get_new_names: bool,

    /// Whether binding names stops at the first error. If not, a later error can replace it.
    /// Example: for `SELECT 1 FROM t WHERE sum(a) = nope`, SQLite reports the missing column
    /// `nope`. PostgreSQL reports the aggregate in WHERE, which comes first.
    pub binding_stops_at_first_error: bool,

    /// Is a mistake in the WINDOW clause an error when no call uses the window? These fail in
    /// PostgreSQL and work in SQLite: `SELECT a FROM t WINDOW w AS (ORDER BY nosuch)`, `WINDOW w
    /// AS (), w AS ()`, and `WINDOW w AS (nosuch)`.
    pub checks_window_clause: bool,

    /// Whether the body of a trigger looks up a table as a statement of the session does: a name
    /// without a qualifier by the search path, and each name with the USAGE checks of the role
    /// that fires the trigger. If not, the body finds a table without a qualifier in the database
    /// of the trigger, and checks no USAGE, as the body of a stored view. Example: a trigger on
    /// `s.t` whose function reads `u` reads `public.u` in PostgreSQL with the default search
    /// path, and reads `p.u` only when the role has USAGE on `p`. In SQLite, a trigger of an
    /// attached database reads the `u` of that database.
    pub trigger_body_looks_up_tables_as_statement: bool,
}

/// What the clauses of a SELECT and its subqueries do.
#[derive(Debug, Clone, Copy)]
pub struct QueryFacts {
    /// What a term of the ORDER BY of a compound SELECT can be.
    /// Example: `SELECT 1 AS a UNION SELECT 2 AS b ORDER BY b` works in SQLite. PostgreSQL
    /// fails with 42703, because only the first SELECT names the columns.
    pub compound_order_by_terms: CompoundOrderByTerms,

    /// Whether HAVING, or an aggregate in ORDER BY or DISTINCT ON, makes a query an aggregate
    /// query when it has no GROUP BY and no aggregate in its result columns. Example:
    /// `SELECT 1 FROM t HAVING true` returns one row in PostgreSQL. SQLite fails: "HAVING
    /// clause on a non-aggregate query". If true, binding does not report an aggregate in
    /// ORDER BY or DISTINCT ON as a misuse.
    pub having_or_sort_aggregate_makes_query_grouped: bool,

    /// How the values of LIMIT and OFFSET are computed and checked.
    /// Example: `SELECT a FROM t LIMIT -1` returns all rows in SQLite. PostgreSQL fails.
    pub limit_offset_evaluation: LimitOffsetEvaluation,

    /// How to compute a frame offset, such as the 2 in `ROWS 2 PRECEDING`. PostgreSQL allows
    /// `RANGE '1 day' PRECEDING` on a date. SQLite allows only numbers.
    pub frame_offset_evaluation: FrameOffsetEvaluation,

    /// When the arguments of a window function are computed. Example: with 0, 1 and 2 in `a`,
    /// `last_value(1 / a) OVER ()` divides by zero only if it is computed for each row.
    pub window_argument_evaluation: WindowArgumentEvaluation,
}

/// What values exist, and when they are computed.
#[derive(Debug, Clone, Copy)]
pub struct ValueFacts {
    /// Whether a REAL can be NaN. Example: `SELECT 'NaN'::float8` returns NaN in PostgreSQL. In
    /// SQLite a result that is not a number is NULL, such as `9e999 - 9e999`. If false, no NaN
    /// is written to a record, and a NaN in a record is read as NULL.
    pub nan_is_a_value: bool,

    /// Whether a constant expression that can fail is computed only when the statement reaches
    /// it. Example: `SELECT abs(-9223372036854775808) FROM t` returns no rows in SQLite when `t`
    /// is empty. PostgreSQL computes constants when it plans the statement, and fails.
    pub evaluates_failing_constants_when_reached: bool,

    /// Whether AND and OR compute their operands from left to right and stop only at an operand
    /// that decides the result: FALSE for AND, and TRUE for OR. Example: for
    /// `CASE WHEN x AND 1 / a > 0 THEN 1 END` with `x` NULL and `a` 0, PostgreSQL divides by zero
    /// and fails. SQLite stops at the NULL, because the condition cannot be true. In a result
    /// column, SQLite computes both operands. The first term of a WHERE clause that is not true
    /// ends the clause in both.
    pub and_or_stop_only_at_deciding_operand: bool,
}

/// When foreign keys are checked, and in which order they apply.
#[derive(Debug, Clone, Copy)]
pub struct ForeignKeyFacts {
    /// Whether a new connection checks foreign keys. [crate::Connection::set_foreign_keys_enabled]
    /// changes it later. PostgreSQL always checks them. SQLite checks them only after
    /// `PRAGMA foreign_keys = ON`.
    pub enforced_by_default: bool,

    /// When a statement refuses a new foreign key with a column that its own table does not have,
    /// or with a different number of columns than the column list after REFERENCES. Example: for
    /// `FOREIGN KEY (x) REFERENCES missing (a, b)`, SQLite reports the number of columns.
    /// PostgreSQL reports that `missing` does not exist.
    pub columns_check: ForeignKeyColumnsCheck,

    /// The order in which the foreign keys that reference a row apply to it when the row is
    /// deleted or its key changes. Example: a child row references the row through an older key
    /// with RESTRICT and a newer key with CASCADE. In SQLite the newer key applies first, so
    /// the DELETE removes the child row and works.
    pub order: ForeignKeyOrder,

    /// Whether RESTRICT looks for a child row that references the old key
    /// before the row changes and before the action of any other key runs. The
    /// end of the statement reports the violation, so a unique or NOT NULL
    /// violation of a later row comes first. If not, RESTRICT is one step in
    /// [Self::order], and fails only if a child row still references the old
    /// key at its turn. In the example of [Self::order], the DELETE fails in
    /// PostgreSQL.
    pub checks_restrict_before_actions: bool,

    /// Whether DROP TABLE and TRUNCATE run the foreign key actions on the rows that they remove,
    /// as DELETE does. Example: with a key that has ON DELETE CASCADE, `DROP TABLE parent`
    /// deletes the child rows in SQLite. PostgreSQL refuses the statement.
    ///
    /// A dialect can say false only if [crate::dialect::DialectChecks::check_removal] refuses to
    /// drop or truncate a table that foreign keys of other tables reference. Then no immediate violation
    /// can remain. The removal does not count rows for deferred keys: a violation that the
    /// transaction counted for a removed row stays counted, and COMMIT fails.
    pub table_removal_runs_actions: bool,

    /// Which UPDATE checks a child key that it assigns without changing it. Example:
    /// `UPDATE child SET x = x` fails in SQLite when the parent row of `x` is missing.
    pub unchanged_child_key_check: UnchangedChildKeyCheck,
}

/// What INSERT, UPDATE and DELETE do, and the triggers that they fire.
#[derive(Debug, Clone, Copy)]
pub struct WriteFacts {
    /// The order in which UPDATE binds SET, RETURNING and WHERE. It decides which use of a
    /// parameter types it, and which error comes first. Example: for
    /// `UPDATE t SET a = nope1 WHERE nope2`, SQLite reports `nope1` and PostgreSQL `nope2`.
    pub update_clause_order: [UpdateClause; 3],

    /// Whether an aggregate in the SET of `UPDATE ... FROM` aggregates over all the joined rows.
    /// Example: `UPDATE t SET a = count(*) FROM u` works in SQLite. PostgreSQL fails: aggregate
    /// functions are not allowed in UPDATE.
    pub update_from_set_computes_aggregates: bool,

    /// Whether an ON CONFLICT target names a unique index when the targets and
    /// the index keys are the same set. PostgreSQL compares the sets, as
    /// `infer_arbiter_indexes` does, so a key that repeats a column counts
    /// once: `UNIQUE (b, b)` is named by the target `(b)` and not by `(a, b)`.
    /// SQLite's `sqlite3UpsertAnalyzeTarget` names an index that has as many
    /// keys as there are targets, each key a target, so `UNIQUE (b, b)` is
    /// named by `(a, b)` and not by `(b)`.
    pub upsert_target_matches_key_set: bool,

    /// Whether INSERT generates a rowid for an `INTEGER PRIMARY KEY` that is NULL or not given.
    /// Example: `INSERT INTO t (id) VALUES (NULL)` writes a new id in SQLite. PostgreSQL refuses
    /// the NULL, and gives a key that is not given the column DEFAULT.
    pub generates_integer_primary_keys: bool,

    /// Whether a generated column has a place among the values of an INSERT, where it takes only
    /// DEFAULT. Example: when the second column is generated, PostgreSQL takes
    /// `INSERT INTO t VALUES (1, DEFAULT, 3)` and SQLite takes `INSERT INTO t VALUES (1, 3)`.
    /// In SQLite, a column list that names the column is an error, also with DEFAULT.
    pub insert_counts_generated_columns: bool,

    /// Whether an UPDATE or an ON CONFLICT DO UPDATE can set a generated column to DEFAULT,
    /// such as `UPDATE t SET g = DEFAULT`. PostgreSQL takes it and computes the column as for
    /// any other UPDATE. SQLite has no DEFAULT in UPDATE, and Turso refuses each SET item of a
    /// generated column in SQLite.
    pub update_sets_generated_columns_to_default: bool,

    /// Whether a statement converts the new values of a row to the types of their columns before
    /// it checks NOT NULL. PostgreSQL does, so a value that its conversion turns into NULL fails
    /// the check. SQLite checks NOT NULL first, unless the table is STRICT and has generated
    /// columns.
    pub converts_values_before_not_null: bool,

    /// Whether constraint errors report the values that broke the constraint. Example: for a
    /// duplicate key, PostgreSQL adds `Key (a)=(1) already exists.` SQLite names only the
    /// column: `UNIQUE constraint failed: t.a`.
    pub constraint_errors_show_values: bool,

    /// Whether the triggers that a statement fires at the same time run in the order of their
    /// names. Example: after `CREATE TRIGGER a` and `CREATE TRIGGER b` on one table, PostgreSQL
    /// runs `a` first. SQLite runs the newest trigger first, so `b`.
    pub fires_triggers_in_name_order: bool,

    /// Whether a statement computes the generated columns of the new row before its BEFORE
    /// triggers, so that the triggers read their values in NEW. SQLite does, and computes them
    /// again after the triggers. PostgreSQL computes them only after the BEFORE triggers, and
    /// before the NOT NULL and CHECK constraints. Its triggers read NULL for them in NEW, and
    /// the expressions read the values that the triggers set, and do not run for a row that a
    /// trigger skips. Example: with `g int GENERATED ALWAYS AS (10 / b) STORED`, a BEFORE
    /// INSERT trigger that returns NULL skips `INSERT INTO t VALUES (1, 0)` in PostgreSQL. In
    /// SQLite, `g AS (abs(b))` fails with integer overflow for `b = -9223372036854775808`, also
    /// when a trigger skips the row.
    pub computes_generated_columns_before_triggers: bool,
}

/// What a database contains, and how its schema is loaded.
#[derive(Debug, Clone, Copy)]
pub struct SchemaFacts {
    /// Whether a database supports namespaces. If true, the objects of a namespace are kept in
    /// the schema rows of the main database under names that contain the id of the namespace,
    /// such as `__turso_ns16384_users`, and no user object can have such a name. PostgreSQL
    /// stores its schemas this way. In SQLite such a name is an ordinary name.
    pub supports_namespaces: bool,

    /// The name that a search path gives the namespace of the dialect's own catalog, whose
    /// objects are in the root namespace of the main database. A search path that does not
    /// name it searches it first. None when the dialect has no such namespace.
    /// Example: in PostgreSQL, with `SET search_path = s, pg_catalog`, the name `pg_class`
    /// finds `s.pg_class` before `pg_catalog.pg_class`.
    pub catalog_namespace_name: Option<&'static str>,

    /// The namespaces that a new database has. PostgreSQL has the schema `public`. The catalog
    /// stores no row for them. When DROP SCHEMA drops one, the catalog records that, and gives
    /// its id to [crate::schema::Schema::load_namespace_names] when the schema is loaded.
    pub default_namespaces: &'static [(NamespaceId, &'static str)],

    /// Whether core registers its built-in table-valued function modules, such as
    /// `generate_series`. `json_each` is in every dialect's schema. PostgreSQL has its own
    /// functions in FROM: `SELECT * FROM generate_series(1, 3)` calls the `pg_proc` function.
    pub registers_engine_table_modules: bool,

    /// Whether an expression stored in the schema is bound when it is created. Example:
    /// `CREATE TABLE t (a DEFAULT (nope(1)))` works in SQLite and fails when an INSERT uses the
    /// default. PostgreSQL refuses the CREATE TABLE.
    ///
    /// Workaround: true also binds stored expressions (DEFAULT, CHECK, generated columns, index
    /// expressions) in a last load step, after the dialect state that they name. Example:
    /// `DEFAULT 'sad'::mood` needs the type `mood` from `CREATE TYPE`.
    // FIXME(pg-schema-load): bind stored expressions last in every load. Then delete
    // `StoredBindFailure::of_load` and the `StoredExpressions` load step.
    pub binds_names_at_create: bool,

    /// The name of the index of a PRIMARY KEY or UNIQUE constraint. The name is the link from
    /// the constraint to the schema row that has the root page of its index. Example: for
    /// `CREATE TABLE t (a text UNIQUE)`, the index is `sqlite_autoindex_t_1` in SQLite and
    /// `t_a_key` in PostgreSQL.
    pub constraint_index_name: ConstraintIndexName,
}

/// The answers of SQLite.
pub const SQLITE_FACTS: DialectFacts = DialectFacts {
    names: NameFacts {
        qualified_column_uses_nearest_table_only: false,
        join_condition_reads_only_tables_since_comma: false,
        using_makes_new_column: false,
        star_looks_up_names: true,
        returning_uses_table_name: true,
        cte_body_sees_queries_around_its_use: true,
        plain_with_query_sees_itself_and_later_queries: true,
        row_id_names: &["_ROWID_", "ROWID", "OID"],
        parenthesized_join_names_row_ids: true,
        repeated_columns_get_new_names: true,
        binding_stops_at_first_error: false,
        checks_window_clause: false,
        trigger_body_looks_up_tables_as_statement: false,
    },
    queries: QueryFacts {
        compound_order_by_terms: CompoundOrderByTerms::AnyArm,
        having_or_sort_aggregate_makes_query_grouped: false,
        limit_offset_evaluation: LimitOffsetEvaluation::MustBeInteger,
        frame_offset_evaluation: FrameOffsetEvaluation::EachPartition,
        window_argument_evaluation: WindowArgumentEvaluation::EachRow,
    },
    values: ValueFacts {
        nan_is_a_value: false,
        evaluates_failing_constants_when_reached: true,
        and_or_stop_only_at_deciding_operand: false,
    },
    foreign_keys: ForeignKeyFacts {
        enforced_by_default: false,
        columns_check: ForeignKeyColumnsCheck::WhenParsed,
        order: ForeignKeyOrder::NewestFirst,
        checks_restrict_before_actions: false,
        table_removal_runs_actions: true,
        unchanged_child_key_check: UnchangedChildKeyCheck::Always,
    },
    writes: WriteFacts {
        update_clause_order: [
            UpdateClause::Set,
            UpdateClause::Returning,
            UpdateClause::Where,
        ],
        update_from_set_computes_aggregates: true,
        upsert_target_matches_key_set: false,
        generates_integer_primary_keys: true,
        insert_counts_generated_columns: false,
        update_sets_generated_columns_to_default: false,
        converts_values_before_not_null: false,
        constraint_errors_show_values: false,
        fires_triggers_in_name_order: false,
        computes_generated_columns_before_triggers: true,
    },
    schema: SchemaFacts {
        supports_namespaces: false,
        catalog_namespace_name: None,
        default_namespaces: &[],
        registers_engine_table_modules: true,
        binds_names_at_create: false,
        constraint_index_name: ConstraintIndexName::TableAndNumber,
    },
};
