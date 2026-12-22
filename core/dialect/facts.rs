//! The answers of a dialect that never change, such as "can a REAL be NaN?".

use super::{CompoundOrderByTerms, LimitOffsetEvaluation};
use crate::translate::planner::ROWID_STRS;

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
}

/// How the names in a statement find what they name.
#[derive(Debug, Clone, Copy)]
pub struct NameFacts {
    /// Whether `t.c` reads only the nearest query that has a table named `t`. If not, the
    /// search goes on in the outer queries when that table has no column `c`. Example:
    /// `SELECT (SELECT t.b FROM (SELECT 1 AS x) AS t) FROM t` reads the outer `t.b` in SQLite.
    /// PostgreSQL fails with 42703.
    pub qualified_column_uses_nearest_table_only: bool,

    /// Whether the ON, USING or NATURAL condition of a join can name only the tables since the
    /// last comma in FROM. Example: `SELECT * FROM a, b JOIN c ON a.x = c.x` works in SQLite.
    /// PostgreSQL fails, because JOIN binds tighter than a comma there.
    pub join_condition_reads_only_tables_since_comma: bool,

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

    /// The names that read the rowid when no column has that name.
    /// Example: `SELECT rowid FROM t` works in SQLite. PostgreSQL has none, so it fails
    /// with 42703.
    pub row_id_names: &'static [&'static str],

    /// Whether binding names stops at the first error. If not, a later error can replace it.
    /// Example: for `SELECT 1 FROM t WHERE sum(a) = nope`, SQLite reports the missing column
    /// `nope`. PostgreSQL reports the aggregate in WHERE, which comes first.
    pub binding_stops_at_first_error: bool,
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

    /// Whether a subquery used as an expression, such as `x = (SELECT a FROM t)`, fails when it
    /// returns more than one row. PostgreSQL fails with 21000. SQLite uses the first row.
    pub rejects_scalar_subquery_with_several_rows: bool,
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
}

/// The answers of SQLite.
pub const SQLITE_FACTS: DialectFacts = DialectFacts {
    names: NameFacts {
        qualified_column_uses_nearest_table_only: false,
        join_condition_reads_only_tables_since_comma: false,
        returning_uses_table_name: true,
        cte_body_sees_queries_around_its_use: true,
        row_id_names: &ROWID_STRS,
        binding_stops_at_first_error: false,
    },
    queries: QueryFacts {
        compound_order_by_terms: CompoundOrderByTerms::AnyArm,
        having_or_sort_aggregate_makes_query_grouped: false,
        limit_offset_evaluation: LimitOffsetEvaluation::MustBeInteger,
        rejects_scalar_subquery_with_several_rows: false,
    },
    values: ValueFacts {
        nan_is_a_value: false,
        evaluates_failing_constants_when_reached: true,
    },
};
