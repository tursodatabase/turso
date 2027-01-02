//! The estimate of the number of rows of a join.
//!
//! The number of rows of the join of a set of tables does not depend on the
//! order of the joins, or on the access method of each table. Thus it is a
//! property of the set of tables and not of a plan, and the search estimates
//! it one time for each set. Sections 2.1 and 5.4.1 of "Extensible Query
//! Optimizers in Practice" (Ding, Narasayya and Chaudhuri, 2024) describe
//! this design: there, the row count is a logical property of a group of the
//! memo of a Cascades optimizer, and a group holds the joins of one set of
//! tables.
//!
//! The estimate has the three assumptions that section 5.4.2 of the monograph
//! gives:
//!
//! - Uniformity: each value of a column has the same number of rows. The
//!   selectivity of a constraint has this assumption.
//! - Independence: the selectivity of two conditions is the product of their
//!   selectivities.
//! - Containment: when conditions make columns of two tables equal, each
//!   value of the columns of the table with fewer values is also in the
//!   other table. The join of `n1` and `n2` rows on columns with `d1` and
//!   `d2` values then has `n1 * n2 / max(d1, d2)` rows.
//!
//! Columns that conditions make equal are a class. `a.x = b.y AND b.y = c.z`
//! makes one class of three columns, and then `a.x = c.z` is true too. A
//! statement can give this third condition. It removes no rows, so the
//! estimate must not multiply by its selectivity. The estimate multiplies by
//! one selectivity for each column of a class, except for one column.
//!
//! # Keys
//!
//! The columns of a table are independent only when nothing is known about
//! them together. Section 5.5.3 of the monograph gives this rule for SQL
//! Server: the columns are independent "unless correlation information
//! (e.g., density) is available". The density of a set of columns is the
//! inverse of its number of values (section 5.5.2), and SQL Server keeps it
//! for each prefix of the columns of a statistics object. An index gives the
//! same number for each prefix of its columns: `sqlite_stat1` has the number
//! of rows for one value of each prefix, and one value of all columns of a
//! unique index has one row. [KeyDensity] holds these numbers. The estimate
//! uses them where conditions give a value to two or more columns of a table:
//!
//! - The values are constants. The table then has the rows that the key
//!   gives for one value.
//! - The values come from one other table. The two tables then join on a
//!   set of columns. The monograph states containment for "the values of
//!   the join column(s)", so the formula above counts the values of the
//!   set.
//!
//! The monograph does not say how to count the values of a set of columns
//! for a join. The rules that follow are a decision of this module. The
//! number of values of a set is at least the number of values of each of its
//! columns. Without a key it is at most the product of these numbers, and at
//! most the number of rows of the table: section 5.4.2 gives
//! `min(N, d1 * ... * dk)` for independent columns.
//!
//! - No table has a key for its columns of the set. The estimate then takes
//!   the columns as independent, and uses the greatest number of values for
//!   each table.
//! - A table has a key for its columns of the set. A statement that joins on
//!   a key usually reads rows that are there: SQL Server states containment
//!   as "users query for data that exists" (`MicrosoftDocs/sql-docs`,
//!   "Cardinality estimation (SQL Server)"). The estimate then supposes that
//!   the other table has values of the key, and uses its least number of
//!   values. The seek of an index made the same assumption before this
//!   module: one value of each column of a unique index finds one row.
//!
//! When the values of the columns of a key come from two or more other
//! tables, no table has the pairs of values, and the key gives no
//! information about them. The estimate then keeps the columns independent.
//! It does the same when constants give a value to a part of the columns and
//! another table gives a value to the other part.
//!
//! # The searches of an index that find rows
//!
//! An index estimates the rows of one search value from its own statistics:
//! the rows of the table, divided by the number of values of the key. That
//! number is right for a value that is in the index. By the containment
//! assumption, when the other tables of the join have more values than the
//! index, only a part of their values are in the index: `d2 / max(d1, d2)`
//! for an index with `d2` values and other tables with `d1` values. The
//! searches for the other values find no rows. [KeyContainment] gives this
//! part to the cost of an index search. The searches then read the rows that
//! the estimate of the join has: `n1 * n2 / max(d1, d2)` rows for `n1`
//! searches. This rule is a decision of this module. PostgreSQL does not
//! have it: for the cost of an index scan, it estimates a join clause as a
//! comparison with an unknown constant (the `varRelid` argument of
//! clauselist_selectivity()), which gives the rows of one value of the
//! index for each search.
//!
//! # Estimates that access methods had
//!
//! Before this module, the access method of a table gave the rows of the
//! table. Some access methods had an estimate that no constraint has. The
//! rows of a join must not depend on the access methods of a plan, so this
//! module has these estimates for each plan:
//!
//! - A multi-index scan estimated an OR term. [selectivity_of_condition]
//!   estimates each OR term from its parts.
//! - The query of an index method estimated the rows of the WHERE term that
//!   it covers, for example the match term of a full-text index. That number
//!   gives the selectivity of the term.
//! - A virtual table estimates its own rows from the constraints that it
//!   gets (`best_index`). The constraints that it can get depend only on the
//!   other tables of the join. [JoinCardinality::own_estimate] asks the
//!   table one time for each set of these tables.

use std::cell::RefCell;

use smallvec::SmallVec;

use super::access_method::{
    best_index_of_virtual_table, grouped_subquery_key_columns, own_rows_of_virtual_table,
    table_function_argument_reads_a_later_table,
};
use super::column_selectivity::ColumnEstimate;
use super::constraints::{
    table_constraints_from_where_clause, Constraint, ConstraintOperator, RangeConstraintRef,
    TableConstraints,
};
use super::cost::{RowCountEstimate, DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX};
use super::join::{
    constraint_output_multipliers_for, outer_join_rows_per_input, JoinPlanningContext,
    JOIN_TABLES_INLINE,
};
use super::lift_common_subexpressions::column_literal_equality;
use super::multi_index::{flatten_and_expr, flatten_or_expr};
use super::IndexMethodCandidate;
use crate::alloc::{TryClone, TursoIteratorExt};
use crate::ast::{Expr, Operator, UnaryOperator};
use crate::schema::Table;
use crate::translate::expr::unwrap_parens;
use crate::translate::plan::{BitSet, JoinOrderMember, JoinOrigin, JoinedTable, WhereTerm};
use crate::translate::planner::{table_mask_from_expr, TableMask};
use crate::util::exprs_are_equivalent;
use crate::vtab::VirtualTableType;
use crate::Result;

/// The estimate of the rows of each join of the tables of one statement.
pub(super) struct JoinCardinality<'a, 'p> {
    planning_context: JoinPlanningContext<'p>,
    joined_tables: &'a [JoinedTable],
    /// The constraints of each table, in the order of `joined_tables`.
    constraints: &'a [TableConstraints],
    /// The number of rows of the input of the first table.
    input_rows: f64,
    /// For each table, in the order of `joined_tables`, how the table changes
    /// the number of rows of a join.
    tables: SmallVec<[TableInJoin; JOIN_TABLES_INLINE]>,
    /// The number of rows of each table, in the order of `joined_tables`.
    base_rows: SmallVec<[f64; JOIN_TABLES_INLINE]>,
    /// The keys of each table, in the order of `joined_tables`.
    keys: SmallVec<[Vec<KeyDensity>; JOIN_TABLES_INLINE]>,
    /// The WHERE terms that read one table and that give it no constraint.
    /// [Self::add_terms_without_constraint] finds them.
    own_terms: Vec<JoinTerm>,
    /// The positions in `joined_tables` of the virtual tables that can
    /// estimate their own rows.
    virtual_tables: SmallVec<[usize; 2]>,
    /// The estimates that these tables made. [Self::own_estimate] keeps
    /// them, because a table makes the same estimate for many joins.
    own_estimates: RefCell<Vec<OwnEstimate>>,
    /// The columns that a WHERE term makes equal to a column of another
    /// table.
    equal_columns: Vec<EqualColumn>,
    /// The WHERE terms that make two columns equal.
    equalities: Vec<Equality>,
    /// For each table, in the order of `joined_tables`: for each side of an
    /// equality that is a column of the table, the position of that column
    /// in `equal_columns` and the table of the other column.
    /// [Self::key_containment] reads them for each join step.
    equalities_of_table: Vec<SmallVec<[(usize, usize); 4]>>,
    /// The pairs of tables that can join on a set of two or more columns: in
    /// the join of all tables, two columns of each table are equal to
    /// different columns of the other table. A pair that is not in this list
    /// has at most one class with a column of each table in each join.
    pairs_with_column_sets: Vec<(usize, usize)>,
    /// The other WHERE terms that read two or more tables.
    other_terms: Vec<JoinTerm>,
}

/// How a table changes the number of rows of a join.
#[derive(Clone, Copy)]
enum TableInJoin {
    /// An inner join multiplies the rows by this number: the rows of the
    /// table that its own conditions keep, and at least one row.
    Inner(f64),
    /// An outer join keeps each input row. The number of rows that it adds
    /// depends on the other tables of the join.
    Outer { base_rows: f64 },
    /// A semi-join or an anti-join adds no rows. The estimate does not know
    /// how many rows it removes, so it removes none.
    SemiOrAnti,
}

/// A list of columns of a table, with the number of rows of the table that
/// have one value of the first columns of the list.
///
/// The number of rows of the table, divided by this number, is the number of
/// values of these columns. Its inverse is the density of section 5.5.2 of
/// the monograph.
struct KeyDensity {
    /// The positions of the columns in the table. No column is in the list
    /// two times.
    columns: SmallVec<[usize; 4]>,
    /// For each column, the number of rows that have one value of the
    /// columns up to it, if it is known.
    rows_per_value: SmallVec<[Option<f64>; 4]>,
}

/// A column that a WHERE term makes equal to a column of another table.
struct EqualColumn {
    table: usize,
    /// The position of the column in the table. `None` is the rowid.
    column: Option<usize>,
    /// The selectivity of `=` with one value on the column: the inverse of
    /// the number of values of the column.
    selectivity: f64,
    /// The part of the rows of the table with a value in the column that is
    /// not NULL. It is 1 for a column without statistics. With a row sample
    /// of the table, it is the part of the rows that pass the conditions of
    /// the table ([SampleFilter::not_null_part]).
    not_null: f64,
    /// `not_null` divided by the part that the statistics of the column have
    /// for all rows of the table. An estimate that the statistics make for
    /// all rows of the table gets this factor.
    not_null_correction: f64,
}

/// A WHERE term that makes two columns equal.
struct Equality {
    /// The position of the term in the WHERE clause.
    term: usize,
    /// The positions of the two columns in
    /// [JoinCardinality::equal_columns].
    columns: (usize, usize),
    /// The selectivity of the equality of the two columns, if the statistics
    /// of each column have a list of the most common values
    /// ([ColumnEstimate::join_selectivity]).
    selectivity_with_lists: Option<f64>,
    /// The selectivity of the equality of the two columns, if the table of
    /// one column has a row sample with each of its rows and the other
    /// column has statistics
    /// ([JoinCardinality::selectivity_with_sample_rows]).
    selectivity_with_rows: Option<f64>,
    /// The selectivity of the equality of the two columns, if the row
    /// samples of the two tables give it
    /// ([JoinCardinality::selectivity_with_join_partners]), and the position
    /// of the table whose conditions this selectivity depends on.
    selectivity_with_partners: Option<(usize, f64)>,
}

/// A WHERE term that is not an equality of two columns, with its estimate.
struct JoinTerm {
    /// The position of the term in the WHERE clause.
    term: usize,
    /// The tables that the term reads.
    tables: TableMask,
    selectivity: f64,
}

/// The estimate that a virtual table made of its own rows.
struct OwnEstimate {
    /// The position of the table in [JoinCardinality::joined_tables].
    table: usize,
    /// The other tables of the join that the constraints of the table read.
    /// The table can get a constraint only when the join has each table
    /// that the constraint reads.
    other_tables: TableMask,
    /// The number of rows of the table for each row of the other tables,
    /// and the WHERE terms that this number counts. `None` if the table gave
    /// no number.
    rows: Option<(f64, BitSet)>,
}

/// The part of the rows of the tables before a table whose values are in
/// the table, by the containment assumption.
pub(super) struct KeyContainment {
    /// The columns of the table that a term makes equal to a column of a
    /// table before it. `None` is the rowid.
    columns: SmallVec<[Option<usize>; 4]>,
    /// The part of the input rows that have values of these columns that
    /// are in the table. It is more than 0 and at most 1.
    pub(super) part_of_inputs: f64,
}

impl KeyContainment {
    /// Whether the seek key `seek_key` has an equality with a table before
    /// the table for each column of [Self::columns]. `part_of_inputs` is for
    /// a search with the values of all these columns, so it says nothing
    /// about a search that has the value of only a part of them.
    pub(super) fn is_of_seek_key(
        &self,
        constraints: &[Constraint],
        seek_key: &[RangeConstraintRef],
    ) -> bool {
        self.columns.iter().all(|column| {
            seek_key.iter().any(|key_column| {
                key_column.eq.as_ref().is_some_and(|eq| {
                    let constraint = &constraints[eq.constraint_pos];
                    constraint.table_col_pos == *column
                        && !constraint.lhs_mask.is_empty()
                        && is_column_equality(constraint)
                })
            })
        })
    }
}

/// The least and the greatest number of values that a set of columns of a
/// table can have.
struct ValuesOfColumns {
    least: f64,
    most: f64,
}

impl ValuesOfColumns {
    /// Whether the two limits give one number.
    fn is_known(&self) -> bool {
        self.least >= self.most
    }
}

impl<'a, 'p> JoinCardinality<'a, 'p> {
    pub(super) fn new(
        planning_context: JoinPlanningContext<'p>,
        joined_tables: &'a [JoinedTable],
        constraints: &'a [TableConstraints],
        base_table_rows: &[RowCountEstimate],
        index_method_candidates: &[IndexMethodCandidate],
        input_rows: f64,
    ) -> Result<Self> {
        let base_rows: SmallVec<[f64; JOIN_TABLES_INLINE]> = (0..joined_tables.len())
            .map(|table| {
                base_table_rows.get(table).map_or_else(
                    || *RowCountEstimate::hardcoded_fallback(planning_context.params),
                    |rows| **rows,
                )
            })
            .collect();
        let keys = joined_tables
            .iter()
            .zip(&base_rows)
            .map(|(table, rows)| keys_of_table(&planning_context, table, *rows))
            .collect();
        // The planner keeps the arguments of a function scan of a typed
        // dialect, so such a table has no `best_index`.
        let virtual_tables = joined_tables
            .iter()
            .enumerate()
            .filter(|(_, table)| {
                matches!(
                    &table.table,
                    Table::Virtual(virtual_table)
                        if !matches!(virtual_table.vtab_type, VirtualTableType::Function(_))
                )
            })
            .map(|(table, _)| table)
            .collect();
        let mut cardinality = JoinCardinality {
            planning_context,
            joined_tables,
            constraints,
            input_rows,
            tables: SmallVec::with_capacity(joined_tables.len()),
            base_rows,
            keys,
            own_terms: Vec::new(),
            virtual_tables,
            own_estimates: RefCell::default(),
            equal_columns: Vec::new(),
            equalities: Vec::new(),
            equalities_of_table: vec![SmallVec::new(); joined_tables.len()],
            pairs_with_column_sets: Vec::new(),
            other_terms: Vec::new(),
        };
        cardinality.add_terms_without_constraint(index_method_candidates)?;
        for table in 0..joined_tables.len() {
            let table_in_join = cardinality.table_in_join(table)?;
            cardinality.tables.push(table_in_join);
        }
        cardinality.add_join_terms()?;
        for equality in &cardinality.equalities {
            let (left, right) = equality.columns;
            let left_table = cardinality.equal_columns[left].table;
            let right_table = cardinality.equal_columns[right].table;
            cardinality.equalities_of_table[left_table].push((left, right_table));
            cardinality.equalities_of_table[right_table].push((right, left_table));
        }
        cardinality.find_pairs_with_column_sets()?;
        Ok(cardinality)
    }

    /// The estimated number of rows of the join of `tables`.
    pub(super) fn rows(&self, tables: &TableMask) -> Result<f64> {
        self.rows_without(tables, &BitSet::default())
    }

    /// The estimated number of rows that the join of `tables` has when the
    /// WHERE terms of `skipped_terms` are not there.
    pub(super) fn rows_without(&self, tables: &TableMask, skipped_terms: &BitSet) -> Result<f64> {
        // The virtual tables of the join that estimate their own rows. The
        // estimate must not count again the WHERE terms that these tables
        // counted.
        let mut own_rows: SmallVec<[(usize, f64); 2]> = SmallVec::new();
        let mut counted_terms = skipped_terms.try_clone()?;
        for &table in &self.virtual_tables {
            if !tables.get(table) {
                continue;
            }
            if let Some((rows, terms)) = self.own_estimate(table, tables)? {
                own_rows.push((table, rows));
                counted_terms.union_with(&terms)?;
            }
        }
        let own_rows_of = |table: usize| {
            own_rows
                .iter()
                .find(|(virtual_table, _)| *virtual_table == table)
                .map(|(_, rows)| *rows)
        };

        let mut rows = 1.0;
        for table in tables {
            rows *= match (self.tables[table], own_rows_of(table)) {
                (TableInJoin::SemiOrAnti, _) => 1.0,
                (TableInJoin::Inner(table_rows), None) if skipped_terms.is_empty() => table_rows,
                // At least one row, as for each inner table.
                (TableInJoin::Inner(_), own_rows) => {
                    let rows_of_table = own_rows.unwrap_or(self.base_rows[table]);
                    (rows_of_table * self.own_selectivity(table, &counted_terms)?).max(1.0)
                }
                (TableInJoin::Outer { base_rows }, own_rows) => self.outer_join_rows_per_input(
                    table,
                    own_rows.unwrap_or(base_rows),
                    tables,
                    &counted_terms,
                ),
            };
        }
        rows *= self.equality_selectivity(tables, &counted_terms);
        for term in &self.other_terms {
            if tables.contains_all_set_bits_of(&term.tables) && !counted_terms.get(term.term) {
                rows *= term.selectivity;
            }
        }
        Ok(self.input_rows * rows)
    }

    /// The estimated number of rows of the table at position `table` that
    /// the conditions that read only this table keep. It is at least one
    /// row, as the rows of an inner table in a join.
    pub(super) fn rows_of_table(&self, table: usize) -> Result<f64> {
        let own_selectivity = self.own_selectivity(table, &BitSet::default())?;
        Ok((self.base_rows[table] * own_selectivity).max(1.0))
    }

    /// The [KeyContainment] of the table at position `table` in the join of
    /// this table with the tables `lhs`. `input_rows` is the estimate of the
    /// join of `lhs`, and `output_rows` is the estimate of the join of `lhs`
    /// and the table.
    ///
    /// The two estimates differ by the rows of the table, the selectivity of
    /// the conditions that read only the table, and the selectivity of the
    /// terms that read the table and tables of `lhs`. The function divides
    /// `output_rows` by each number that is not the selectivity of an
    /// equality of two columns. The result is the rows of the table that
    /// one input row finds through these equalities. One value of the
    /// columns of the table has `rows * selectivity of each column` rows,
    /// so the quotient of the two numbers is the part of the input rows
    /// that find rows.
    ///
    /// The function returns `None` when no term makes a column of the table
    /// equal to a column of `lhs`, or when the estimate of the table is not
    /// a product of these numbers.
    pub(super) fn key_containment(
        &self,
        table: usize,
        lhs: &TableMask,
        input_rows: f64,
        output_rows: f64,
    ) -> Option<KeyContainment> {
        let TableInJoin::Inner(rows_of_table) = self.tables[table] else {
            return None;
        };
        // A virtual table can estimate its own rows again for each join.
        if !self.virtual_tables.is_empty() || input_rows <= 0.0 {
            return None;
        }
        let mut columns: SmallVec<[Option<usize>; 4]> = SmallVec::new();
        let mut selectivity_of_one_value = 1.0;
        for &(column, other_table) in &self.equalities_of_table[table] {
            let column = &self.equal_columns[column];
            if lhs.get(other_table) && !columns.contains(&column.column) {
                columns.push(column.column);
                selectivity_of_one_value *= column.selectivity;
            }
        }
        if columns.is_empty() {
            return None;
        }
        let other_terms: f64 = self
            .other_terms
            .iter()
            .filter(|term| {
                term.tables.get(table)
                    && term
                        .tables
                        .iter()
                        .all(|other| other == table || lhs.get(other))
            })
            .map(|term| term.selectivity)
            .product();
        let base_rows = self.base_rows[table].max(1.0);
        let own_selectivity = rows_of_table / base_rows;
        // The searches read each row of the table with the key.
        let mut tables = lhs.clone();
        tables
            .set(table)
            .expect("a table of the join has a place in a table mask");
        let dependence = self.dependence_on_conditions_of(table, &tables);
        let rows_per_input = output_rows / input_rows / own_selectivity / other_terms / dependence;
        let part_of_inputs = rows_per_input / (base_rows * selectivity_of_one_value);
        (part_of_inputs > 0.0).then_some(KeyContainment {
            columns,
            part_of_inputs: part_of_inputs.min(1.0),
        })
    }

    /// How the table at position `table` changes the number of rows of a
    /// join.
    fn table_in_join(&self, table: usize) -> Result<TableInJoin> {
        let base_rows = self.base_rows[table];
        Ok(match &self.joined_tables[table].join_info {
            Some(join) if join.is_semi_or_anti() => TableInJoin::SemiOrAnti,
            Some(join) if join.is_outer() => TableInJoin::Outer { base_rows },
            // The selectivity of a condition on a column without statistics
            // is a fixed number. On a small table it can give less than one
            // row. Each join with this table would then seem to remove rows,
            // and the search would join the table as early as possible. A
            // statement usually reads a table for rows that are there.
            _ => TableInJoin::Inner(self.rows_of_table(table)?),
        })
    }

    /// The selectivity of the conditions that read only the table at
    /// position `table`, without the WHERE terms of `skipped_terms`.
    fn own_selectivity(&self, table: usize, skipped_terms: &BitSet) -> Result<f64> {
        let no_tables = TableMask::default();
        let mut own_mask = TableMask::default();
        own_mask.set(table)?;
        // The row sample of the table has the exact selectivity of the terms
        // that its filter applied, also when their columns depend on each
        // other. The other terms keep their estimates.
        let mut terms_of_sample = BitSet::default();
        let mut of_sample = 1.0;
        if let Some(filter) = &self.constraints[table].sample_filter {
            let applied: SmallVec<[usize; 8]> = filter
                .applied_terms()
                .iter()
                .copied()
                .filter(|term| !skipped_terms.get(*term))
                .collect();
            // The filter has one selectivity for its terms together, so it
            // applies only when the join counts each of these terms here.
            // A sample of a part of the rows does not replace the estimates
            // of the conditions.
            if !applied.is_empty() && applied.len() == filter.applied_terms().len() {
                if let Some(selectivity) = filter.exact_selectivity() {
                    of_sample = selectivity;
                    for term in skipped_terms.iter().chain(applied) {
                        terms_of_sample.set(term)?;
                    }
                }
            }
        }
        let skipped_terms = if terms_of_sample.is_empty() {
            skipped_terms
        } else {
            &terms_of_sample
        };
        // With no tables before this table, the function gives the
        // selectivity of the constraints that read only this table.
        let of_constraints = constraint_output_multipliers_for(
            &self.planning_context,
            &self.constraints[table],
            &no_tables,
            own_mask,
            skipped_terms,
            &BitSet::default(),
            |_| true,
            |constraint| self.constraint_selectivity(table, constraint),
        );
        let key_correction = self
            .key_correction(table, None, |constraint| {
                !skipped_terms.get(constraint.where_clause_pos.0)
            })
            .map_or(1.0, |(_, correction)| correction);
        let of_other_terms: f64 = self
            .own_terms
            .iter()
            .filter(|term| term.tables.get(table) && !skipped_terms.get(term.term))
            .map(|term| term.selectivity)
            .product();
        Ok(of_sample * of_constraints * key_correction * of_other_terms)
    }

    /// The estimate that the virtual table at position `table` makes of its
    /// own rows in the join of `tables`: the number of rows of the table for
    /// each row of the other tables, and the WHERE terms that this number
    /// counts. `None` if the table gives no estimate.
    ///
    /// A virtual table can get a constraint when the join has each other
    /// table that the constraint reads. The access method of the table asks
    /// the same question for the tables that a plan joins before the table.
    /// The rows of a join do not depend on the order of its tables, so this
    /// estimate gives the table each constraint that the join can give.
    fn own_estimate(&self, table: usize, tables: &TableMask) -> Result<Option<(f64, BitSet)>> {
        let Table::Virtual(virtual_table) = &self.joined_tables[table].table else {
            return Ok(None);
        };
        let constraints = &self.constraints[table].constraints;
        let mut other_tables = TableMask::default();
        for constraint in constraints {
            for other in constraint.lhs_mask.iter() {
                if other != table && tables.get(other) {
                    other_tables.set(other)?;
                }
            }
        }
        if let Some(known) = self
            .own_estimates
            .borrow()
            .iter()
            .find(|known| known.table == table && known.other_tables == other_tables)
        {
            return Ok(known.rows.clone());
        }

        let member = |table: usize| JoinOrderMember {
            table_id: self.joined_tables[table].internal_id,
            original_idx: table,
            is_outer: matches!(self.tables.get(table), Some(TableInJoin::Outer { .. })),
        };
        let join_order: SmallVec<[JoinOrderMember; JOIN_TABLES_INLINE]> =
            other_tables.iter().chain([table]).map(member).collect();
        // A join that does not have each table that an argument of a table
        // function reads has no plan.
        let has_no_plan = table_function_argument_reads_a_later_table(
            &self.joined_tables[table],
            constraints,
            self.planning_context.where_clause,
            &other_tables,
            &join_order,
        );
        let rows = if has_no_plan {
            None
        } else {
            match best_index_of_virtual_table(virtual_table, constraints, &join_order)? {
                Some((vtab_constraints, index_info)) => {
                    own_rows_of_virtual_table(&index_info, &vtab_constraints, constraints)?
                }
                None => None,
            }
        };
        self.own_estimates.borrow_mut().push(OwnEstimate {
            table,
            other_tables,
            rows: rows.clone(),
        });
        Ok(rows)
    }

    /// Find the WHERE terms that give no constraint to a table and that
    /// have an estimate:
    ///
    /// - An OR term. [Self::selectivity_of_or_term] estimates it.
    /// - A term that an index method covers. The index method estimates the
    ///   rows of its table that the term keeps. If two patterns of an index
    ///   method cover the term, the estimate of the term is the higher one:
    ///   a pattern with a LIMIT has the lower one, and the LIMIT is not a
    ///   property of the term.
    ///
    /// A term that reads an outer table, or the table of a semi-join or an
    /// anti-join, gets no estimate here.
    fn add_terms_without_constraint(
        &mut self,
        index_method_candidates: &[IndexMethodCandidate],
    ) -> Result<()> {
        let JoinPlanningContext {
            where_clause,
            table_references,
            subqueries,
            ..
        } = self.planning_context;
        let gives_constraint = |term: usize| {
            self.constraints.iter().any(|table| {
                table
                    .constraints
                    .iter()
                    .any(|constraint| constraint.where_clause_pos.0 == term)
            })
        };
        let mut terms: Vec<JoinTerm> = Vec::new();
        for (term, where_term) in where_clause.iter().enumerate() {
            if where_term.consumed
                || gives_constraint(term)
                || !matches!(
                    unwrap_parens(&where_term.expr),
                    Ok(Expr::Binary(_, Operator::Or, _))
                )
            {
                continue;
            }
            let tables = table_mask_from_expr(&where_term.expr, table_references, subqueries)?;
            if !self.are_inner(&tables) {
                continue;
            }
            if let Some(selectivity) = self.selectivity_of_or_term(term, &tables)? {
                terms.push(JoinTerm {
                    term,
                    tables,
                    selectivity,
                });
            }
        }
        for candidate in index_method_candidates {
            let (Some(term), Some(estimate)) = (candidate.where_covered, candidate.cost_estimate)
            else {
                continue;
            };
            if where_clause[term].consumed || gives_constraint(term) {
                continue;
            }
            let mut tables =
                table_mask_from_expr(&where_clause[term].expr, table_references, subqueries)?;
            tables.set(candidate.table_idx)?;
            if !self.are_inner(&tables) {
                continue;
            }
            let rows_of_table = self.base_rows[candidate.table_idx].max(1.0);
            let selectivity = (estimate.estimated_rows as f64 / rows_of_table).min(1.0);
            match terms.iter_mut().find(|known| known.term == term) {
                Some(known) => known.selectivity = known.selectivity.max(selectivity),
                None => terms.push(JoinTerm {
                    term,
                    tables,
                    selectivity,
                }),
            }
        }
        for term in terms {
            if term.tables.count() == 1 {
                self.own_terms.push(term);
            } else {
                self.other_terms.push(term);
            }
        }
        Ok(())
    }

    /// Whether `tables` has a table, and each of its tables is not an outer
    /// table and not the table of a semi-join or an anti-join.
    fn are_inner(&self, tables: &TableMask) -> bool {
        !tables.is_empty() && tables.iter().all(|table| self.is_inner(table))
    }

    /// The selectivity of the OR term at position `term` of the WHERE
    /// clause, which reads `tables`. `None` if a part of the term has no
    /// estimate.
    ///
    /// The optimizer adds the IN terms that an OR term implies:
    /// `(a.x = 1 AND b.y = 2) OR (a.x = 2 AND b.y = 1)` gives
    /// `a.x IN (1, 2)` and `b.y IN (1, 2)`. A plan can search each table
    /// with its IN term when the other table is not in the join yet. A join
    /// that has the tables of the OR term keeps the rows that the OR term
    /// keeps, and the IN terms remove no more rows. The estimate of the join
    /// multiplies by the selectivity of the IN terms and by the number that
    /// this function returns. Thus the function divides the selectivity of
    /// the OR term by the selectivity of the IN terms.
    fn selectivity_of_or_term(&self, term: usize, tables: &TableMask) -> Result<Option<f64>> {
        let JoinPlanningContext {
            where_clause,
            table_references,
            available_indexes,
            subqueries,
            schema,
            params,
            resolver,
            ..
        } = self.planning_context;
        let where_term = &where_clause[term];
        // The constraints that a part gives to the tables of the term have
        // the selectivity of the part. The constraints need WHERE terms.
        let mut parts: Vec<WhereTerm> = Vec::new();
        selectivity_of_condition(&where_term.expr, &mut |part| {
            parts.push(WhereTerm {
                expr: part.clone(),
                origin: where_term.origin,
                consumed: false,
            });
            None
        });
        let mut of_parts: Vec<Option<f64>> = vec![None; parts.len()];
        let mut collations = vec![None; parts.len()];
        for table in tables {
            let of_table = table_constraints_from_where_clause(
                &self.joined_tables[table],
                &parts,
                &mut collations,
                table_references,
                available_indexes,
                subqueries,
                schema,
                params,
                resolver,
            )?;
            for constraint in &of_table.constraints {
                let selectivity = self.constraint_selectivity(table, constraint);
                let of_part = &mut of_parts[constraint.where_clause_pos.0];
                // A part that makes two columns equal gives a constraint to
                // each of their tables. Containment gives the part the lower
                // selectivity.
                *of_part = Some(of_part.map_or(selectivity, |known| known.min(selectivity)));
            }
        }
        let mut of_parts = of_parts.into_iter();
        let Some(selectivity) =
            selectivity_of_condition(&where_term.expr, &mut |_| of_parts.next().flatten())
        else {
            return Ok(None);
        };

        let branches: Vec<Vec<&Expr>> = flatten_or_expr(&where_term.expr)
            .into_iter()
            .map(flatten_and_expr)
            .collect();
        let is_implied = |column: &Expr, values: &[Box<Expr>]| {
            branches.iter().all(|branch| {
                branch.iter().any(|part| {
                    column_literal_equality(part).is_some_and(|(part_column, part_value)| {
                        exprs_are_equivalent(part_column, column)
                            && values
                                .iter()
                                .any(|value| exprs_are_equivalent(value, part_value))
                    })
                })
            })
        };
        let mut of_implied_terms = 1.0;
        for table in tables {
            for constraint in &self.constraints[table].constraints {
                let other_term = &where_clause[constraint.where_clause_pos.0];
                let Ok(Expr::InList {
                    lhs,
                    not: false,
                    rhs,
                }) = unwrap_parens(&other_term.expr)
                else {
                    continue;
                };
                if !other_term.consumed
                    && matches!(constraint.operator, ConstraintOperator::In { .. })
                    && is_implied(lhs, rhs)
                {
                    of_implied_terms *= self.constraint_selectivity(table, constraint);
                }
            }
        }
        Ok(Some((selectivity / of_implied_terms).min(1.0)))
    }

    /// The selectivity of `constraint`, a constraint of the table at
    /// position `table`, for the rows of a join.
    ///
    /// [Constraint::selectivity] of an IN term supposes that each value of
    /// the IN matches one row. That is the estimate of the IN search of an
    /// index, and the access methods compare that search with other
    /// searches. The rows of a join do not depend on the access method: each
    /// value of the IN keeps the rows that `=` with one value keeps. Thus
    /// `x IN (1)` and `x = 1` have the same estimate, and the estimates of
    /// `x IN (..)` and `x NOT IN (..)` add up to 1.
    ///
    /// The values of an IN are different, so a row is equal to one of them
    /// at most, and the selectivities of the values add up. If the sum is
    /// more than 1, the estimate supposes that the values are independent.
    /// This is the rule of PostgreSQL for `= ANY` and `<> ALL`
    /// (`scalararraysel` in `src/backend/utils/adt/selfuncs.c`: "the
    /// probabilities are disjoint, and we should just sum them", and "if so,
    /// we fall back to the normal calculation").
    ///
    /// The values of an IN with a subquery are values of the result column
    /// of the subquery. The IN is a join of the column of the IN with that
    /// column, so containment applies: of the two columns, the column with
    /// more values has the values of the other column. One value of the
    /// subquery thus keeps the rows of `=` on the column with more values.
    /// The number of values of the result column is its number in its table,
    /// before the conditions of the subquery: section 5.5.3 of the monograph
    /// calls this base containment ("the join selectivity is estimated with
    /// the original histograms, i.e., they are not scaled down as in simple
    /// containment"). The conditions of the subquery change the number of
    /// values that the subquery gives, which is `estimated_values`.
    ///
    /// [Constraint::selectivity] of `=` does not know each key. The seek of
    /// an index knows more, for example that a grouped subquery has one row
    /// for each value of its group key. The rows of a join must not depend
    /// on the index that a plan uses, so this estimate uses the same
    /// knowledge for each plan.
    fn constraint_selectivity(&self, table: usize, constraint: &Constraint) -> f64 {
        // The statistics of the column have the rows of each value.
        if constraint.from_column_stats {
            return constraint.selectivity;
        }
        let of_one_value = |selectivity: f64| {
            self.selectivity_of_first_key_column(table, constraint)
                .map_or(selectivity, |of_key| of_key.min(selectivity))
        };
        match constraint.operator {
            ConstraintOperator::In {
                not,
                estimated_values,
                value_selectivity,
                values_of_subquery_column,
            } => {
                // Base containment: see the comment of this function.
                let of_one_value = of_one_value(value_selectivity)
                    .min(1.0 / values_of_subquery_column.unwrap_or(1.0).max(1.0));
                let sum = estimated_values * of_one_value;
                let (of_some_value, of_no_value) = if sum <= 1.0 {
                    (sum, 1.0 - sum)
                } else {
                    let of_no_value = (1.0 - of_one_value).powf(estimated_values);
                    (1.0 - of_no_value, of_no_value)
                };
                if not {
                    of_no_value
                } else {
                    of_some_value
                }
            }
            _ if is_column_equality(constraint) => of_one_value(constraint.selectivity),
            _ => constraint.selectivity,
        }
    }

    /// The selectivity of `=` with one value on the column of `constraint`,
    /// if a key of the table at position `table` starts with that column.
    fn selectivity_of_first_key_column(
        &self,
        table: usize,
        constraint: &Constraint,
    ) -> Option<f64> {
        let column = constraint.table_col_pos?;
        let rows_per_value = self.keys[table]
            .iter()
            .filter(|key| key.columns[0] == column)
            .filter_map(|key| key.rows_per_value[0])
            .min_by(f64::total_cmp)?;
        Some((rows_per_value / self.base_rows[table].max(1.0)).min(1.0))
    }

    /// The product of the selectivities of `=` on each column of a key
    /// supposes that the columns are independent. If `=` terms give a value
    /// to two or more first columns of a key of the table at position
    /// `table`, return the number of these columns, and the number that
    /// changes that product into the selectivity that the key gives.
    ///
    /// The terms compare the columns with constants if `partner` is `None`,
    /// and with columns of the table at position `partner` if not. A term
    /// counts only if `counts` is true for its constraint.
    fn key_correction(
        &self,
        table: usize,
        partner: Option<usize>,
        counts: impl Fn(&Constraint) -> bool,
    ) -> Option<(usize, f64)> {
        let where_clause = self.planning_context.where_clause;
        let gives_value = |constraint: &&Constraint| {
            let reads_partner = match partner {
                None => constraint.lhs_mask.is_empty(),
                Some(partner) => {
                    constraint.lhs_mask.count() == 1 && constraint.lhs_mask.get(partner)
                }
            };
            reads_partner
                && is_column_equality(constraint)
                && !where_clause[constraint.where_clause_pos.0].consumed
                && counts(constraint)
        };
        let constraint_of = |column: usize| {
            self.constraints[table]
                .constraints
                .iter()
                .filter(gives_value)
                .find(|constraint| constraint.table_col_pos == Some(column))
        };
        let (columns, rows_per_value) =
            self.key_prefix_in(table, |column| constraint_of(column).is_some())?;
        let independent: f64 = columns
            .iter()
            .filter_map(|column| constraint_of(*column))
            .map(|constraint| self.constraint_selectivity(table, constraint))
            .product();
        let of_key = (rows_per_value / self.base_rows[table].max(1.0)).min(1.0);
        Some((columns.len(), of_key / independent))
    }

    /// The longest prefix of two or more columns of a key of the table at
    /// position `table` for which `has_column` is true for each column and
    /// the number of rows of one value is known. Return the columns and that
    /// number of rows.
    fn key_prefix_in(
        &self,
        table: usize,
        has_column: impl Fn(usize) -> bool,
    ) -> Option<(&[usize], f64)> {
        let mut longest: Option<(&[usize], f64)> = None;
        for key in &self.keys[table] {
            let columns = key
                .columns
                .iter()
                .take_while(|column| has_column(**column))
                .count();
            let Some((columns, rows)) = (2..=columns)
                .rev()
                .find_map(|columns| key.rows_per_value[columns - 1].map(|rows| (columns, rows)))
            else {
                continue;
            };
            if longest.is_none_or(|(longest_columns, fewest_rows)| {
                columns > longest_columns.len()
                    || (columns == longest_columns.len() && rows < fewest_rows)
            }) {
                longest = Some((&key.columns[..columns], rows));
            }
        }
        longest
    }

    /// Find the WHERE terms that read two or more tables, from the
    /// constraints that they give to inner tables.
    ///
    /// A term that reads an outer table is in the constraints of that table.
    /// [Self::outer_join_rows_per_input] uses it. A term that reads the table
    /// of a semi-join or an anti-join changes no estimate.
    ///
    /// The optimizer adds the equalities that the terms of the statement
    /// imply, as consumed terms: `a.x = b.y AND b.y = c.z` gives
    /// `a.x = c.z`. A plan can seek `c` with such a term when `b` is not in
    /// the join yet. Thus the equality of a consumed term also links its two
    /// columns, and the join of `a` and `c` is not a cross product.
    fn add_join_terms(&mut self) -> Result<()> {
        let where_clause = self.planning_context.where_clause;
        let constraints = self.constraints;
        for (table, table_constraints) in constraints.iter().enumerate() {
            if !self.is_inner(table) {
                continue;
            }
            for constraint in &table_constraints.constraints {
                let term = constraint.where_clause_pos.0;
                let reads_other_table = constraint.lhs_mask.iter().any(|other| other != table);
                if !reads_other_table
                    || !constraint.lhs_mask.iter().all(|other| self.is_inner(other))
                {
                    continue;
                }
                if let Some((other_table, other_constraint)) =
                    other_side_of_equality(constraints, table, constraint)
                {
                    // The constraint of the other table adds the same pair.
                    if table < other_table {
                        let column = self.equal_column(table, constraint);
                        let other_column = self.equal_column(other_table, other_constraint);
                        let selectivity_with_lists = self
                            .statistics_of(table, constraint)
                            .zip(self.statistics_of(other_table, other_constraint))
                            .and_then(|(left, right)| left.join_selectivity(&right));
                        // The two directions of each rule. The partners of
                        // the rows of a sample say more than the frequency of
                        // a value in all rows of the other table.
                        let pair = (table, constraint, other_table, other_constraint);
                        let swapped = (other_table, other_constraint, table, constraint);
                        let selectivity_with_partners = [pair, swapped].into_iter().find_map(
                            |(table, constraint, other_table, other_constraint)| {
                                self.selectivity_with_join_partners(
                                    table,
                                    constraint,
                                    other_table,
                                    other_constraint,
                                )
                                .map(|selectivity| (table, selectivity))
                            },
                        );
                        let selectivity_with_rows = [pair, swapped].into_iter().find_map(
                            |(table, constraint, other_table, other_constraint)| {
                                self.selectivity_with_sample_rows(
                                    table,
                                    constraint,
                                    other_table,
                                    other_constraint,
                                )
                            },
                        );
                        self.equalities.push(Equality {
                            term,
                            columns: (column, other_column),
                            selectivity_with_lists,
                            selectivity_with_rows,
                            selectivity_with_partners,
                        });
                    }
                    continue;
                }
                if where_clause[term].consumed {
                    continue;
                }
                // A term can give a constraint to each table that it reads.
                match self.other_terms.iter_mut().find(|other| other.term == term) {
                    Some(other) => {
                        other.selectivity = other.selectivity.min(constraint.selectivity);
                    }
                    None => {
                        let mut tables = constraint.lhs_mask.clone();
                        tables.set(table)?;
                        self.other_terms.push(JoinTerm {
                            term,
                            tables,
                            selectivity: constraint.selectivity,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether the table at position `table` is not an outer table and not
    /// the table of a semi-join or an anti-join.
    fn is_inner(&self, table: usize) -> bool {
        self.joined_tables[table]
            .join_info
            .as_ref()
            .is_none_or(|join| !join.is_semi_or_anti() && !join.is_outer())
    }

    /// The position in `equal_columns` of the column of `table` that
    /// `constraint` constrains.
    fn equal_column(&mut self, table: usize, constraint: &Constraint) -> usize {
        let column = constraint.table_col_pos;
        let position = self
            .equal_columns
            .iter()
            .position(|known| known.table == table && known.column == column);
        position.unwrap_or_else(|| {
            // The statistics of the column have its number of values, and
            // the part of its rows that no equality finds because they have
            // NULL. Without them, the number of values comes from a key that
            // starts with the column, or it is a fixed number.
            let (selectivity, not_null_of_table) = match self.statistics_of(table, constraint) {
                Some(statistics) => (1.0 / statistics.values(), statistics.not_null_part()),
                None => (self.constraint_selectivity(table, constraint), 1.0),
            };
            // The rows that pass the conditions of the table can have NULL in
            // the column more often or less often than all rows of the table.
            let not_null = self.constraints[table]
                .sample_filter
                .as_ref()
                .zip(
                    column.and_then(|column| self.joined_tables[table].table.columns().get(column)),
                )
                .and_then(|(filter, column)| filter.not_null_part(column))
                .unwrap_or(not_null_of_table);
            // A column has at most one value for each row of its table. The
            // selectivity of a column without statistics is a fixed number,
            // which gives more values than that on a small table.
            let most_values = self.base_rows[table].max(1.0);
            self.equal_columns.push(EqualColumn {
                table,
                column,
                selectivity: selectivity.max(1.0 / most_values),
                not_null,
                not_null_correction: if not_null_of_table > 0.0 {
                    not_null / not_null_of_table
                } else {
                    1.0
                },
            });
            self.equal_columns.len() - 1
        })
    }

    /// The statistics of the column of the table at position `table` that
    /// `constraint` constrains, if the comparison of the constraint compares
    /// the stored values of the column.
    fn statistics_of(&self, table: usize, constraint: &Constraint) -> Option<ColumnEstimate<'_>> {
        let joined_table = &self.joined_tables[table];
        let column = joined_table
            .table
            .columns()
            .get(constraint.table_col_pos?)?;
        ColumnEstimate::of(
            self.planning_context.schema,
            self.planning_context.resolver,
            joined_table,
            column,
        )
        .filter(|estimate| constraint.compares_stored_values_of(estimate))
    }

    /// The selectivity of the equality that `constraint` of the table at
    /// position `table` and `partner_constraint` of the table at position
    /// `partner_table` make, when the two tables have a row sample and the
    /// sample of the partner table has each of its rows that pass
    /// ([SampleFilter::join_partners]). `None` if not.
    ///
    /// The rows of the table that pass its conditions are a condition for
    /// the values of its join column: for example, `mi.info LIKE 'USA:%'`
    /// keeps only the rows of `movie_info` with one value of `info_type_id`.
    /// The statistics of the join column have the frequency of a value in
    /// all rows of the table, so a rule with these frequencies multiplies
    /// two selectivities that depend on each other. The sample rows that
    /// pass have the values of the join column that these conditions keep.
    fn selectivity_with_join_partners(
        &self,
        table: usize,
        constraint: &Constraint,
        partner_table: usize,
        partner_constraint: &Constraint,
    ) -> Option<f64> {
        let filter = self.constraints[table].sample_filter.as_ref()?;
        let partners = self.constraints[partner_table].sample_filter.as_ref()?;
        let column = self.joined_tables[table]
            .table
            .columns()
            .get(constraint.table_col_pos?)?;
        let partner_column = self.joined_tables[partner_table]
            .table
            .columns()
            .get(partner_constraint.table_col_pos?)?;
        // The equality compares the stored values of the two columns, which
        // are the values of the samples, in one order.
        if !constraint.compares_stored_values_of_column(column)
            || !partner_constraint.compares_stored_values_of_column(partner_column)
        {
            return None;
        }
        let order = constraint.collation.clone()?;
        let partners_of_row = filter.join_partners(column, partners, partner_column, order)?;
        // The estimate of the join multiplies the rows of the two tables
        // that pass by this selectivity.
        let selectivity = partners_of_row / partners.passing_rows().max(1) as f64;
        // A join gives at least one row, as each condition does
        // ([ColumnEstimate::at_least_one_row]).
        Some(selectivity.max(1.0 / self.base_rows[table].max(1.0)))
    }

    /// The selectivity of the equality that `constraint` of the table at
    /// position `table` and `other_constraint` of the table at position
    /// `other_table` make, when the first table has a row sample and the
    /// column of the second table has statistics. `None` if not.
    ///
    /// Each row of the first table that passes its conditions joins the rows
    /// of the second table that have its value: the frequency of that value
    /// in the statistics of the second column (var_eq_const()), times the
    /// rows of the second table. The selectivity is the mean of these
    /// frequencies. The rule without a sample has the frequency of an
    /// average value for each row (eqjoinsel_inner()), which is wrong by
    /// orders of magnitude when a condition keeps the rows of a frequent
    /// value or of a rare value. [SampleFilter] has the source of the rule.
    fn selectivity_with_sample_rows(
        &self,
        table: usize,
        constraint: &Constraint,
        other_table: usize,
        other_constraint: &Constraint,
    ) -> Option<f64> {
        // A sample of a part of the rows has a part of the values that pass,
        // and the statistics do not say which of the other values are
        // frequent.
        let filter = self.constraints[table]
            .sample_filter
            .as_ref()
            .filter(|filter| filter.is_exact())?;
        let column = self.joined_tables[table]
            .table
            .columns()
            .get(constraint.table_col_pos?)?;
        // The equality compares the stored values of the two columns: those
        // of the sample, and those that the statistics count.
        if !constraint.compares_stored_values_of_column(column) {
            return None;
        }
        let other = self.statistics_of(other_table, other_constraint)?;
        let (mut rows, mut frequencies) = (0.0, 0.0);
        for value in filter.values_of(column)? {
            rows += 1.0;
            frequencies += match value {
                // A row with NULL joins no row.
                crate::Value::Null => 0.0,
                value => other.selectivity_of_value(value),
            };
        }
        // The sample has each row of its table. If no row passes the
        // conditions of the table, the join has no row.
        let mean_frequency = if rows > 0.0 { frequencies / rows } else { 0.0 };
        // A join gives at least one row, as each condition does
        // ([ColumnEstimate::at_least_one_row]).
        Some(other.at_least_one_row(mean_frequency))
    }

    /// Fill `pairs_with_column_sets`.
    fn find_pairs_with_column_sets(&mut self) -> Result<()> {
        let all_tables: TableMask = (0..self.joined_tables.len()).try_collect()?;
        // A pair that is in the list for no reason gives no correction.
        // Thus the terms that a virtual table counts in the estimate of its
        // own rows can stay in the classes here.
        let class = self.classes_of_equal_columns(&all_tables, &BitSet::default());
        // For each pair of tables, the first column of each table that is
        // equal to a column of the other table. If a pair has two columns of
        // each table in one class, each of the columns of one table is equal
        // to each of the columns of the other table. Thus the first columns
        // are sufficient to find a second, different pair of columns.
        let mut first_columns: Vec<((usize, usize), (usize, usize))> = Vec::new();
        for (column, equal_column) in self.equal_columns.iter().enumerate() {
            for (other, other_column) in self.equal_columns.iter().enumerate().skip(column + 1) {
                if class[column] != class[other] || equal_column.table == other_column.table {
                    continue;
                }
                let (pair, columns) = if equal_column.table < other_column.table {
                    ((equal_column.table, other_column.table), (column, other))
                } else {
                    ((other_column.table, equal_column.table), (other, column))
                };
                match first_columns.iter().find(|(known, _)| *known == pair) {
                    None => first_columns.push((pair, columns)),
                    Some((_, first)) => {
                        if first.0 != columns.0
                            && first.1 != columns.1
                            && !self.pairs_with_column_sets.contains(&pair)
                        {
                            self.pairs_with_column_sets.push(pair);
                        }
                    }
                }
            }
        }
        // The estimate of a join must not depend on the order of the WHERE
        // terms.
        self.pairs_with_column_sets.sort_unstable();
        Ok(())
    }

    /// The selectivity of the WHERE terms that make two columns of `tables`
    /// equal, without the terms of `counted_terms`.
    ///
    /// The join of `k` tables on one class of columns has the rows of the
    /// product of the tables, times the `k - 1` lowest selectivities of `=`
    /// on the columns. The column with the highest selectivity has the
    /// fewest values, and each of these values finds its rows in the other
    /// columns.
    ///
    /// A row with NULL in a column of a class is in no row of the join, so
    /// the estimate also has the part of the rows of each column that are
    /// not NULL. For two columns this is the estimate of eqjoinsel_inner()
    /// of PostgreSQL without lists of the most common values:
    /// "MIN(1/nd1,1/nd2)*(1-nullfrac1)*(1-nullfrac2)".
    fn equality_selectivity(&self, tables: &TableMask, counted_terms: &BitSet) -> f64 {
        self.equality_selectivity_of(tables, counted_terms, None)
    }

    /// The factor by which the conditions of the table at position `table`
    /// change the selectivity of the equalities of the join of `tables`: the
    /// rows of the table that pass its conditions can have other values in a
    /// join column than all rows of the table
    /// ([Self::selectivity_with_join_partners], [SampleFilter::not_null_part]).
    ///
    /// A search of the table with a join column as its key reads each row of
    /// the table with the key, also the rows that do not pass the conditions
    /// of the table. So the number of rows of a search is the estimate of
    /// the join without this factor.
    fn dependence_on_conditions_of(&self, table: usize, tables: &TableMask) -> f64 {
        let depends = self.equalities.iter().any(|equality| {
            equality
                .selectivity_with_partners
                .is_some_and(|(of_table, _)| of_table == table)
        }) || self
            .equal_columns
            .iter()
            .any(|column| column.table == table && column.not_null_correction != 1.0);
        if !depends {
            return 1.0;
        }
        let no_terms = BitSet::default();
        let independent = self.equality_selectivity_of(tables, &no_terms, Some(table));
        if independent > 0.0 {
            self.equality_selectivity_of(tables, &no_terms, None) / independent
        } else {
            1.0
        }
    }

    /// [Self::equality_selectivity]. With `independent_table`, the estimate
    /// supposes that the conditions of the table at that position do not
    /// change the values of its join columns.
    fn equality_selectivity_of(
        &self,
        tables: &TableMask,
        counted_terms: &BitSet,
        independent_table: Option<usize>,
    ) -> f64 {
        // The part of the rows of the column without NULL, and the factor
        // for an estimate of all rows of its table.
        let not_null_of = |column: &EqualColumn| {
            if Some(column.table) == independent_table {
                (column.not_null / column.not_null_correction, 1.0)
            } else {
                (column.not_null, column.not_null_correction)
            }
        };
        let class = self.classes_of_equal_columns(tables, counted_terms);
        // For the first column of each class: the number of columns of the
        // class, and the selectivity of the class. The selectivity starts as
        // the product of the selectivities of the columns of the class and
        // of their parts that are not NULL.
        let mut columns: SmallVec<[u32; 16]> = SmallVec::from_elem(0, class.len());
        let mut of_class: SmallVec<[f64; 16]> = SmallVec::from_elem(1.0, class.len());
        let mut highest: SmallVec<[f64; 16]> = SmallVec::from_elem(0.0, class.len());
        for (column, equal_column) in self.equal_columns.iter().enumerate() {
            columns[class[column]] += 1;
            of_class[class[column]] *= equal_column.selectivity * not_null_of(equal_column).0;
            highest[class[column]] = highest[class[column]].max(equal_column.selectivity);
        }
        for (column, highest) in highest.iter().enumerate() {
            if class[column] == column {
                of_class[column] /= highest;
            }
        }
        // A class of two columns whose statistics have a list of the most
        // common values gets the estimate of PostgreSQL for the two lists.
        // For a class of three or more columns, PostgreSQL estimates one
        // pair of columns for each join step, so its estimate depends on the
        // join order. Such a class keeps the rule above, which does not.
        // The rows of a sample say more than the two lists: they are the
        // rows that pass the conditions of their table.
        for equality in &self.equalities {
            let (left, right) = equality.columns;
            if class[left] == class[right] && columns[class[left]] == 2 {
                // The two lists have the frequencies of all rows of the two
                // tables.
                let with_lists = equality.selectivity_with_lists.map(|selectivity| {
                    selectivity
                        * not_null_of(&self.equal_columns[left]).1
                        * not_null_of(&self.equal_columns[right]).1
                });
                // The partners of the rows of a sample say more than the
                // frequency of a value in all rows of the other table.
                let with_partners = equality
                    .selectivity_with_partners
                    .filter(|(of_table, _)| Some(*of_table) != independent_table)
                    .map(|(_, selectivity)| selectivity);
                if let Some(selectivity) = with_partners
                    .or(equality.selectivity_with_rows)
                    .or(with_lists)
                {
                    of_class[class[left]] = selectivity;
                }
            }
        }
        // A column is alone in its class when its table is not in `tables`,
        // or when the tables of the columns that are equal to it are not.
        // Its class gives the selectivity 1.
        let mut selectivity: f64 = (0..class.len())
            .filter(|column| class[*column] == *column && columns[*column] >= 2)
            .map(|column| of_class[column])
            .product();

        // Tables that join on one set of columns are as the columns of a
        // class: `k` tables give `k - 1` selectivities. Thus a pair gives no
        // correction when the pairs before it already connect its tables.
        // `connected[table]` is an earlier table that such pairs connect to
        // `table`, or `table`.
        let mut connected: SmallVec<[usize; JOIN_TABLES_INLINE]> = SmallVec::new();
        for &(left, right) in &self.pairs_with_column_sets {
            if !tables.get(left) || !tables.get(right) {
                continue;
            }
            if connected.is_empty() {
                connected.extend(0..self.joined_tables.len());
            }
            let first_of_left = first_of(&connected, left);
            let first_of_right = first_of(&connected, right);
            if first_of_left == first_of_right {
                continue;
            }
            if let Some(correction) = self.column_set_correction(&class, left, right) {
                selectivity *= correction;
                connected[first_of_left.max(first_of_right)] = first_of_left.min(first_of_right);
            }
        }
        selectivity
    }

    /// For each column of `equal_columns`, the first column of its class in
    /// the join of `tables`. The terms of `counted_terms` make no columns
    /// equal.
    fn classes_of_equal_columns(
        &self,
        tables: &TableMask,
        counted_terms: &BitSet,
    ) -> SmallVec<[usize; 16]> {
        // `class[i]` is the position of an earlier column of the class of
        // column `i`, or `i` for the first column of the class.
        let mut class: SmallVec<[usize; 16]> = (0..self.equal_columns.len()).collect();
        for equality in &self.equalities {
            let (left, right) = equality.columns;
            if tables.get(self.equal_columns[left].table)
                && tables.get(self.equal_columns[right].table)
                && !counted_terms.get(equality.term)
            {
                let left = first_of(&class, left);
                let right = first_of(&class, right);
                class[left.max(right)] = left.min(right);
            }
        }
        for column in 0..class.len() {
            // The earlier column already has the first column of the class.
            class[column] = class[class[column]];
        }
        class
    }

    /// `class` has the classes of the equal columns in a join that has the
    /// tables at positions `left` and `right`. If two or more classes have a
    /// column of each of the two tables, the tables join on a set of
    /// columns. [Self::equality_selectivity] multiplies by one selectivity
    /// for each class, which supposes that the columns of the set are
    /// independent. Return the number that changes this product into the
    /// selectivity of the join on the set: the inverse of the number of
    /// values of the set. The module documentation gives the rules for that
    /// number.
    fn column_set_correction(&self, class: &[usize], left: usize, right: usize) -> Option<f64> {
        // For each class with a column of each table: the first such column
        // of each table.
        let mut left_columns: SmallVec<[usize; 4]> = SmallVec::new();
        let mut right_columns: SmallVec<[usize; 4]> = SmallVec::new();
        for (column, equal_column) in self.equal_columns.iter().enumerate() {
            if equal_column.table != left
                || left_columns
                    .iter()
                    .any(|known| class[*known] == class[column])
            {
                continue;
            }
            let other = (0..self.equal_columns.len()).find(|other| {
                self.equal_columns[*other].table == right && class[*other] == class[column]
            });
            if let Some(other) = other {
                left_columns.push(column);
                right_columns.push(other);
            }
        }
        if left_columns.len() < 2 {
            return None;
        }
        let values = |column: &usize| 1.0 / self.equal_columns[*column].selectivity;
        let independent: f64 = left_columns
            .iter()
            .zip(&right_columns)
            .map(|(left, right)| values(left).max(values(right)))
            .product();
        let of_left = self.values_of_columns(left, &left_columns);
        let of_right = self.values_of_columns(right, &right_columns);
        let of_set = if of_left.is_known() || of_right.is_known() {
            of_left.least.max(of_right.least)
        } else {
            of_left.most.max(of_right.most)
        };
        Some(independent / of_set)
    }

    /// The number of values of a set of columns of the table at position
    /// `table`. `columns` has the positions of the columns in
    /// `equal_columns`.
    ///
    /// A key that starts with two or more of the columns gives the number of
    /// values of these columns together. Nothing is known about them and the
    /// other columns together.
    fn values_of_columns(&self, table: usize, columns: &[usize]) -> ValuesOfColumns {
        let rows = self.base_rows[table].max(1.0);
        let position_in_table = |column: &usize| self.equal_columns[*column].column;
        let key = self.key_prefix_in(table, |key_column| {
            columns
                .iter()
                .any(|column| position_in_table(column) == Some(key_column))
        });
        let is_in_key = |column: &&usize| {
            key.is_some_and(|(key_columns, _)| {
                key_columns
                    .iter()
                    .any(|key_column| position_in_table(column) == Some(*key_column))
            })
        };
        let values_of_key = key.map(|(_, rows_per_value)| (rows / rows_per_value).max(1.0));
        let values_of_other_columns = columns
            .iter()
            .filter(|column| !is_in_key(column))
            .map(|column| 1.0 / self.equal_columns[*column].selectivity);
        let mut values = ValuesOfColumns {
            least: 1.0,
            most: 1.0,
        };
        for part in values_of_key.into_iter().chain(values_of_other_columns) {
            values.least = values.least.max(part);
            values.most *= part;
        }
        values.least = values.least.min(rows);
        values.most = values.most.min(rows);
        values
    }

    /// The number of rows that the outer join of `table` gives for each row
    /// of the join of the other tables of `tables`. `rows_of_table` is the
    /// number of rows of the table before its constraints, without the WHERE
    /// terms of `counted_terms`: it has their selectivity.
    fn outer_join_rows_per_input(
        &self,
        table: usize,
        rows_of_table: f64,
        tables: &TableMask,
        counted_terms: &BitSet,
    ) -> f64 {
        let mut other_tables = tables.clone();
        other_tables.clear(table);
        let mut own_mask = TableMask::default();
        own_mask
            .set(table)
            .expect("a table of the join has a place in a table mask");
        let where_clause = self.planning_context.where_clause;
        let is_on_term = |constraint: &Constraint| {
            where_clause[constraint.where_clause_pos.0]
                .origin
                .join_origin()
                == Some(JoinOrigin::Outer(self.joined_tables[table].internal_id))
        };
        // The ON terms can give a value to the columns of a key from
        // constants, or from one of the other tables.
        let key_correction = other_tables
            .iter()
            .map(Some)
            .chain([None])
            .filter_map(|partner| self.key_correction(table, partner, is_on_term))
            .max_by_key(|(columns, _)| *columns)
            .map_or(1.0, |(_, correction)| correction);
        outer_join_rows_per_input(
            &self.planning_context,
            rows_of_table * key_correction,
            &self.constraints[table],
            &other_tables,
            own_mask,
            &self.joined_tables[table],
            counted_terms,
            // A WHERE term that reads two outer tables is in the constraints
            // of the two tables. The later table counts it.
            |constraint| {
                constraint.lhs_mask.iter().all(|other| {
                    other <= table || !matches!(self.tables[other], TableInJoin::Outer { .. })
                })
            },
            |constraint| self.constraint_selectivity(table, constraint),
        )
    }
}

/// The selectivity of a condition that AND, OR and NOT make from other
/// conditions. `of_part` gives the selectivity of a condition that is not
/// made with them, or `None` if it has no estimate. The function calls
/// `of_part` one time for each such part, from left to right. Return `None`
/// if the condition has no estimate.
///
/// Independence gives the selectivity of AND (section 5.4.2 of the
/// monograph): `Sel(p1 AND p2) = Sel(p1) * Sel(p2)`. With independent
/// conditions, a row fails `p1 OR p2` when it fails the two conditions, so
/// `Sel(p1 OR p2) = 1 - (1 - Sel(p1)) * (1 - Sel(p2))`. PostgreSQL has the
/// same rule (`clauselist_selectivity_or` in
/// `src/backend/optimizer/path/clausesel.c`: "Selectivities for an OR clause
/// are computed as s1+s2 - s1*s2 to account for the probable overlap of
/// selected tuple sets").
///
/// A part without an estimate removes no rows of an AND, as a WHERE term
/// without an estimate does. An OR or a NOT that has such a part has no
/// estimate.
fn selectivity_of_condition(
    condition: &Expr,
    of_part: &mut impl FnMut(&Expr) -> Option<f64>,
) -> Option<f64> {
    let condition = unwrap_parens(condition).unwrap_or(condition);
    match condition {
        Expr::Binary(left, Operator::And, right) => {
            let left = selectivity_of_condition(left, of_part);
            let right = selectivity_of_condition(right, of_part);
            match (left, right) {
                (None, None) => None,
                _ => Some(left.unwrap_or(1.0) * right.unwrap_or(1.0)),
            }
        }
        Expr::Binary(left, Operator::Or, right) => {
            let left = selectivity_of_condition(left, of_part);
            let right = selectivity_of_condition(right, of_part);
            Some(1.0 - (1.0 - left?) * (1.0 - right?))
        }
        Expr::Unary(UnaryOperator::Not, inner) => {
            Some(1.0 - selectivity_of_condition(inner, of_part)?)
        }
        part => of_part(part),
    }
}

/// The keys of `table`, which has `base_rows` rows.
fn keys_of_table(
    planning_context: &JoinPlanningContext,
    table: &JoinedTable,
    base_rows: f64,
) -> Vec<KeyDensity> {
    let mut keys = Vec::new();
    if let Table::FromClauseSubquery(subquery) = &table.table {
        // A grouped query has one row for each value of its group key.
        if let Some(mut columns) = grouped_subquery_key_columns(subquery) {
            columns.sort_unstable();
            columns.dedup();
            let mut rows_per_value = SmallVec::from_elem(None, columns.len());
            rows_per_value[columns.len() - 1] = Some(1.0);
            keys.push(KeyDensity {
                columns,
                rows_per_value,
            });
        }
        return keys;
    }
    let statistics = planning_context
        .analyze_stats
        .table_stats(table.namespace.id, table.table.name());
    let indexes = planning_context
        .available_indexes
        .indexes_for_table(table.internal_id);
    for index in indexes.into_iter().flatten() {
        // An index with a WHERE clause does not have each row of the table.
        if index.index_method.is_some() || index.where_clause.is_some() {
            continue;
        }
        let mut columns: SmallVec<[usize; 4]> = SmallVec::new();
        for column in &index.columns {
            if column.expr.is_some() || columns.contains(&column.pos_in_table) {
                break;
            }
            columns.push(column.pos_in_table);
        }
        if columns.is_empty() {
            continue;
        }
        let statistics = statistics.and_then(|statistics| statistics.index_stat(&index.name));
        let mut rows_per_value: SmallVec<[Option<f64>; 4]> = (0..columns.len())
            .map(|column| {
                statistics
                    .and_then(|statistics| statistics.avg_rows_per_distinct_prefix.get(column))
                    .filter(|rows| **rows > 0)
                    .map(|rows| *rows as f64)
            })
            .collect();
        if index.unique {
            if columns.len() == index.columns.len() {
                // `=` is true for no NULL, so the rows that a unique index
                // can have with a NULL in the key do not count.
                rows_per_value[columns.len() - 1] = Some(1.0);
            }
            if statistics.is_none() && index.columns.len() > 1 {
                // The seek of the index has the same default, which is the
                // default of SQLite for the first column of an index.
                rows_per_value[0] = Some(
                    DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX
                        .min(base_rows)
                        .max(1.0),
                );
            }
        }
        if rows_per_value.iter().any(Option::is_some) {
            keys.push(KeyDensity {
                columns,
                rows_per_value,
            });
        }
    }
    keys
}

/// `parents[i]` is an item before `i` in the group of `i`, or `i` for the
/// first item of the group. Return the first item of the group of `item`.
fn first_of(parents: &[usize], mut item: usize) -> usize {
    while parents[item] != item {
        item = parents[item];
    }
    item
}

/// If the term of `constraint` makes a column of `table` equal to a column of
/// one other table, return that table and its constraint from the same term.
fn other_side_of_equality<'a>(
    constraints: &'a [TableConstraints],
    table: usize,
    constraint: &Constraint,
) -> Option<(usize, &'a Constraint)> {
    if !is_column_equality(constraint) || constraint.lhs_mask.count() != 1 {
        return None;
    }
    let other_table = constraint.lhs_mask.iter().next()?;
    let other_constraint = constraints[other_table].constraints.iter().find(|other| {
        other.where_clause_pos.0 == constraint.where_clause_pos.0
            && other.where_clause_pos.1 != constraint.where_clause_pos.1
            && is_column_equality(other)
            && other.lhs_mask.count() == 1
            && other.lhs_mask.get(table)
    })?;
    Some((other_table, other_constraint))
}

/// Whether `constraint` is `=` on a column or on the rowid of its table.
fn is_column_equality(constraint: &Constraint) -> bool {
    constraint.operator.as_ast_operator() == Some(Operator::Equals)
        && constraint.expr.is_none()
        && constraint.constraining_expr.is_none()
        && (constraint.table_col_pos.is_some() || constraint.is_rowid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Expr;
    use crate::index_method::IndexMethodCostEstimate;
    use crate::schema::ident::Ident;
    use crate::schema::{Index, IndexColumn, Schema, Type};
    use crate::stats::IndexStat;
    use crate::sync::Arc;
    use crate::translate::collate::CollationSeq;
    use crate::translate::emitter::Resolver;
    use crate::translate::optimizer::{
        constraints::{
            add_implied_column_equalities, constraints_from_where_clause,
            usable_constraints_for_lhs_mask,
        },
        cost::StatementTables,
        cost_params::DEFAULT_PARAMS,
        join::tests::{
            _create_binary_expr, _create_btree_table, _create_column_expr, _create_column_list,
            _create_column_rowid_alias, _create_numeric_literal, _create_table_reference,
        },
        lift_common_subexpressions::rewrite_or_terms,
        AvailableIndexes,
    };
    use crate::translate::plan::{
        JoinInfo, JoinOrigin, JoinType, TableReferences, WhereTerm, WhereTermOrigin,
    };
    use crate::vdbe::builder::TableRefIdCounter;
    use std::collections::VecDeque;

    /// The column `id` of a test table, which is the rowid. `=` with one
    /// value keeps one row of the 1,000,000 rows of a table without
    /// statistics.
    const ID: usize = 0;
    /// The column `key` of a test table, which has no index. `=` with one
    /// value keeps a tenth of the rows.
    const KEY: usize = 1;
    /// The columns `a` and `b` of a test table. A test can give an index on
    /// them. Without an index, they are as the column `key`.
    const A: usize = 2;
    const B: usize = 3;
    /// The names of the columns of a test table after `id`.
    const COLUMN_NAMES: [&str; 3] = ["key", "a", "b"];
    /// The rows of a test table without statistics.
    const ROWS: f64 = 1_000_000.0;

    /// A WHERE term of a test statement. A column is `(table, column)`.
    #[derive(Clone, Copy)]
    enum Term {
        /// The two columns are equal.
        Equal((usize, usize), (usize, usize)),
        /// The two columns are equal, in the ON clause of the outer join of
        /// the table.
        OnEqual(usize, (usize, usize), (usize, usize)),
        /// The column is equal to a number.
        IsNumber((usize, usize)),
        /// The column `key` of the table is in a list of this many numbers.
        KeyInNumbers(usize, usize),
        /// The column `key` of the table is not in a list of this many
        /// numbers.
        KeyNotInNumbers(usize, usize),
        /// An OR of conditions. Each condition is an AND of parts, and each
        /// part makes a column equal to a number.
        Or(&'static [&'static [((usize, usize), u32)]]),
        /// The column is true, or the column `key` of its table is equal to
        /// a number. No estimate knows the selectivity of the first part.
        IsTrueOrKeyIsNumber((usize, usize)),
        /// The column is true. No estimate knows the selectivity of this
        /// term. A test can give an index method that covers it.
        IsTrue((usize, usize)),
    }

    /// An index of a test table.
    #[derive(Clone, Copy)]
    struct Key {
        table: usize,
        /// The positions of the columns of the index in the table.
        columns: &'static [usize],
        unique: bool,
        /// The numbers of the `sqlite_stat1` row of the index, if it has
        /// one: the rows of the table, then the rows that have one value of
        /// each prefix of the columns.
        statistics: Option<&'static [u64]>,
    }

    /// A unique index on the columns `a` and `b` of `table`, which has 5000
    /// rows. A value of `a` has 100 rows.
    fn unique_key_of_5000_rows(table: usize) -> Key {
        Key {
            table,
            columns: &[A, B],
            unique: true,
            statistics: Some(&[5000, 100, 1]),
        }
    }

    /// As [estimated_rows_with_keys], for tables without indexes.
    fn estimated_rows(
        tables: &[(Option<JoinType>, f64)],
        terms: &[Term],
        joins: &[&[usize]],
    ) -> Result<Vec<f64>> {
        estimated_rows_with_keys(tables, &[], terms, joins)
    }

    /// As [estimated_rows_with_index_methods], without index methods.
    fn estimated_rows_with_keys(
        tables: &[(Option<JoinType>, f64)],
        keys: &[Key],
        terms: &[Term],
        joins: &[&[usize]],
    ) -> Result<Vec<f64>> {
        estimated_rows_with_index_methods(tables, keys, terms, &[], joins)
    }

    /// For a statement that has a table for each entry of `tables`, with a
    /// join type and a number of rows, the indexes `keys` and the WHERE terms
    /// `terms`: the estimated rows of the join of each set of tables of
    /// `joins`. `None` is the join type of a table after a comma.
    ///
    /// Each entry of `index_methods` is a pattern of an index method: the
    /// position of the term that the pattern covers, the table of the index,
    /// and the rows that the index method estimates.
    fn estimated_rows_with_index_methods(
        tables: &[(Option<JoinType>, f64)],
        keys: &[Key],
        terms: &[Term],
        index_methods: &[(usize, usize, u64)],
        joins: &[&[usize]],
    ) -> Result<Vec<f64>> {
        with_cardinality(tables, keys, terms, index_methods, |cardinality, _| {
            joins
                .iter()
                .map(|join| cardinality.rows(&tables_of(join)?))
                .collect()
        })
    }

    fn tables_of(tables: &[usize]) -> Result<TableMask> {
        Ok(tables.iter().copied().try_collect()?)
    }

    /// Call `check` with the estimate of the statement that
    /// [estimated_rows_with_index_methods] describes, and with the
    /// constraints of each table.
    fn with_cardinality<T>(
        tables: &[(Option<JoinType>, f64)],
        keys: &[Key],
        terms: &[Term],
        index_methods: &[(usize, usize, u64)],
        check: impl FnOnce(&JoinCardinality, &[TableConstraints]) -> Result<T>,
    ) -> Result<T> {
        // The constraints read the statistics of the schema.
        let mut schema = Schema::default();
        let resolver = Resolver::empty_for_tests();
        let mut table_ids = TableRefIdCounter::new();
        let joined_tables = tables
            .iter()
            .enumerate()
            .map(|(table, (join_type, _))| {
                let mut columns = vec![_create_column_rowid_alias("id")];
                columns.extend(_create_column_list(&COLUMN_NAMES, Type::Integer));
                _create_table_reference(
                    _create_btree_table(&format!("table_{table}"), columns),
                    join_type.map(|join_type| JoinInfo {
                        join_type,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_ids.next(),
                )
            })
            .collect::<Vec<_>>();

        let mut available_indexes = AvailableIndexes::default();
        for table in 0..tables.len() {
            let table_name = format!("table_{table}");
            let mut indexes = VecDeque::new();
            for (number, key) in keys.iter().enumerate() {
                if key.table != table {
                    continue;
                }
                let index_name = format!("key_{number}");
                if let Some(statistics) = key.statistics {
                    let table_statistics = schema
                        .analyze_stats
                        .table_stats_mut(joined_tables[table].namespace.id, &table_name);
                    table_statistics.row_count = Some(statistics[0]);
                    table_statistics.index_stats.insert(
                        index_name.clone(),
                        IndexStat {
                            total_rows: Some(statistics[0]),
                            avg_rows_per_distinct_prefix: statistics[1..].to_vec(),
                        },
                    );
                }
                let mut columns = crate::alloc::vec![];
                for column in key.columns {
                    columns.push(IndexColumn::new(
                        COLUMN_NAMES[*column - 1],
                        *column,
                        CollationSeq::BINARY,
                    ));
                }
                indexes.push_back(Arc::new(Index {
                    name: Ident::internal(index_name),
                    table_name: table_name.clone(),
                    where_clause: None,
                    prefilter: None,
                    columns,
                    unique: key.unique,
                    ephemeral: false,
                    root_page: 1,
                    has_rowid: true,
                    index_method: None,
                    on_conflict: None,
                    constraint: None,
                    bound: None,
                }));
            }
            if !indexes.is_empty() {
                available_indexes.insert_for_table_name(&joined_tables, &table_name, indexes);
            }
        }

        let column = |(table, column): (usize, usize)| {
            _create_column_expr(joined_tables[table].internal_id, column, column == ID)
        };
        let is_number = |of_table: (usize, usize), number: u32| {
            _create_binary_expr(
                column(of_table),
                Operator::Equals,
                _create_numeric_literal(&number.to_string()),
            )
        };
        let combined = |operator: Operator, parts: Vec<Expr>| {
            parts
                .into_iter()
                .reduce(|left, right| Expr::Binary(Box::new(left), operator, Box::new(right)))
                .expect("a condition has a part")
        };
        let where_term = |expr: Expr| WhereTerm {
            expr,
            origin: WhereTermOrigin::Where,
            consumed: false,
        };
        let mut where_clause = terms
            .iter()
            .map(|term| match *term {
                Term::Equal(left, right) => {
                    _create_binary_expr(column(left), Operator::Equals, column(right))
                }
                Term::OnEqual(table, left, right) => {
                    let mut term =
                        _create_binary_expr(column(left), Operator::Equals, column(right));
                    term.origin =
                        WhereTermOrigin::Join(JoinOrigin::Outer(joined_tables[table].internal_id));
                    term
                }
                Term::IsNumber(of_table) => is_number(of_table, 5),
                Term::Or(conditions) => where_term(combined(
                    Operator::Or,
                    conditions
                        .iter()
                        .map(|parts| {
                            let parts = parts
                                .iter()
                                .map(|(of_table, number)| is_number(*of_table, *number).expr);
                            Expr::Parenthesized(vec![Box::new(combined(
                                Operator::And,
                                parts.collect(),
                            ))])
                        })
                        .collect(),
                )),
                Term::IsTrueOrKeyIsNumber(of_table) => where_term(combined(
                    Operator::Or,
                    vec![column(of_table), is_number((of_table.0, KEY), 5).expr],
                )),
                Term::IsTrue(of_table) => where_term(column(of_table)),
                Term::KeyInNumbers(table, numbers) | Term::KeyNotInNumbers(table, numbers) => {
                    WhereTerm {
                        expr: Expr::InList {
                            lhs: Box::new(column((table, KEY))),
                            not: matches!(term, Term::KeyNotInNumbers(..)),
                            rhs: (0..numbers)
                                .map(|number| {
                                    Box::new(_create_numeric_literal(&number.to_string()))
                                })
                                .collect(),
                        },
                        origin: WhereTermOrigin::Where,
                        consumed: false,
                    }
                }
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        // The optimizer makes these changes to the WHERE clause before it
        // makes the constraints.
        rewrite_or_terms(&mut where_clause, &available_indexes)?;
        add_implied_column_equalities(&mut where_clause, &table_references, &resolver)?;
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &schema,
            &DEFAULT_PARAMS,
            &resolver,
        )?;
        let base_table_rows = tables
            .iter()
            .map(|(_, rows)| RowCountEstimate::AnalyzeStats(*rows))
            .collect::<Vec<_>>();
        let index_method_candidates = index_methods
            .iter()
            .map(|&(term, table, rows)| IndexMethodCandidate {
                table_idx: table,
                index: Arc::new(Index {
                    name: Ident::internal(format!("index_method_{term}")),
                    table_name: format!("table_{table}"),
                    where_clause: None,
                    prefilter: None,
                    columns: crate::alloc::vec![],
                    unique: false,
                    ephemeral: false,
                    root_page: 1,
                    has_rowid: true,
                    index_method: None,
                    on_conflict: None,
                    constraint: None,
                    bound: None,
                }),
                pattern_idx: 0,
                arguments: vec![],
                covered_columns: Default::default(),
                where_covered: Some(term),
                cost_estimate: Some(IndexMethodCostEstimate {
                    estimated_cost: 1.0,
                    estimated_rows: rows,
                }),
            })
            .collect::<Vec<_>>();
        let cardinality = JoinCardinality::new(
            JoinPlanningContext {
                maybe_order_target: None,
                cost_limit: None,
                allow_automatic_index: resolver.automatic_index,
                resolver: &resolver,
                schema: &schema,
                analyze_stats: &schema.analyze_stats,
                available_indexes: &available_indexes,
                table_references: &table_references,
                subqueries: &[],
                where_clause: &where_clause,
                params: &DEFAULT_PARAMS,
                statement_tables: StatementTables::new(&base_table_rows, &DEFAULT_PARAMS),
            },
            table_references.joined_tables(),
            &constraints,
            &base_table_rows,
            &index_method_candidates,
            1.0,
        )?;
        check(&cardinality, &constraints)
    }

    /// The [KeyContainment] of `table` in its join with the tables `lhs`.
    fn key_containment(
        cardinality: &JoinCardinality,
        table: usize,
        lhs: &[usize],
    ) -> Result<Option<KeyContainment>> {
        let lhs = tables_of(lhs)?;
        let mut joined = lhs.try_clone()?;
        joined.set(table)?;
        Ok(cardinality.key_containment(
            table,
            &lhs,
            cardinality.rows(&lhs)?,
            cardinality.rows(&joined)?,
        ))
    }

    fn assert_rows(estimate: f64, expected: f64) {
        assert!(
            (estimate - expected).abs() <= expected.abs() * 1e-9,
            "the estimate is {estimate} rows, not {expected} rows"
        );
    }

    /// `a.key = b.key AND b.key = c.key` makes `a.key = c.key` true, so a
    /// statement that also gives this term has the same rows.
    #[test]
    fn implied_equality_changes_no_estimate() -> Result<()> {
        let tables = [(None, ROWS); 3];
        let two_terms = [
            Term::Equal((0, KEY), (1, KEY)),
            Term::Equal((1, KEY), (2, KEY)),
        ];
        let three_terms = [two_terms[0], two_terms[1], Term::Equal((0, KEY), (2, KEY))];
        let all_tables: &[usize] = &[0, 1, 2];
        let rows = estimated_rows(&tables, &two_terms, &[all_tables])?;
        // Two of the three equal columns each keep a tenth of the rows.
        assert_rows(rows[0], ROWS * ROWS * ROWS * 0.1 * 0.1);
        assert_eq!(rows, estimated_rows(&tables, &three_terms, &[all_tables])?);
        Ok(())
    }

    /// A term changes the estimate of a join only when the join has each
    /// table that the term reads.
    #[test]
    fn term_changes_only_the_joins_of_its_tables() -> Result<()> {
        let terms = [Term::Equal((0, KEY), (1, KEY)), Term::Equal((1, A), (2, A))];
        let rows = estimated_rows(
            &[(None, ROWS); 3],
            &terms,
            &[&[0], &[0, 1], &[1, 2], &[0, 2]],
        )?;
        assert_rows(rows[0], ROWS);
        assert_rows(rows[1], ROWS * ROWS * 0.1);
        assert_rows(rows[2], ROWS * ROWS * 0.1);
        // No term reads only the first table and the last table.
        assert_rows(rows[3], ROWS * ROWS);
        Ok(())
    }

    /// `a.key = b.key AND b.key = c.key` makes `a.key = c.key` true. The
    /// optimizer adds this term, and a plan can use it to join `a` and `c`
    /// before `b`. Thus the join of `a` and `c` is not a cross product.
    #[test]
    fn implied_equality_joins_two_tables_without_the_table_between_them() -> Result<()> {
        let terms = [
            Term::Equal((0, KEY), (1, KEY)),
            Term::Equal((1, KEY), (2, KEY)),
        ];
        let rows = estimated_rows(&[(None, ROWS); 3], &terms, &[&[0, 1], &[0, 2]])?;
        assert_rows(rows[0], ROWS * ROWS * 0.1);
        assert_rows(rows[1], ROWS * ROWS * 0.1);
        Ok(())
    }

    /// The rowid has more values than the column `key`, and each value of
    /// `key` is a rowid of the other table. Thus each row of the first table
    /// finds one row of the second table.
    #[test]
    fn equality_keeps_the_rows_that_the_column_with_more_values_finds() -> Result<()> {
        let rows = estimated_rows(
            &[(None, ROWS); 2],
            &[Term::Equal((0, KEY), (1, ID))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS);
        Ok(())
    }

    /// An outer join gives each row of the other tables at least one time.
    #[test]
    fn outer_join_keeps_each_row_of_the_other_tables() -> Result<()> {
        let rows = estimated_rows(
            &[(None, ROWS), (Some(JoinType::LeftOuter), ROWS)],
            &[Term::OnEqual(1, (0, KEY), (1, ID))],
            &[&[0, 1]],
        )?;
        // One row of the right table matches each row on average. The rows
        // without a match are also in the result.
        assert_rows(rows[0], ROWS * (1.0 + (-1.0f64).exp()));
        Ok(())
    }

    #[test]
    fn semi_join_and_anti_join_change_no_estimate() -> Result<()> {
        for join_type in [JoinType::Semi, JoinType::Anti] {
            let rows = estimated_rows(
                &[(None, ROWS), (Some(join_type), ROWS)],
                &[Term::Equal((0, KEY), (1, KEY))],
                &[&[0], &[0, 1]],
            )?;
            assert_rows(rows[0], ROWS);
            assert_rows(rows[1], ROWS);
        }
        Ok(())
    }

    /// Each value of an IN list keeps the rows that `=` with one value
    /// keeps: a tenth of the rows.
    #[test]
    fn in_list_keeps_the_rows_of_each_value() -> Result<()> {
        let tables = [(None, ROWS), (None, ROWS)];
        let join = Term::Equal((0, KEY), (1, ID));
        let all_tables: &[usize] = &[0, 1];
        let rows = |filter| estimated_rows(&tables, &[filter, join], &[all_tables]);
        assert_rows(rows(Term::KeyInNumbers(0, 3))?[0], ROWS * 0.3);
        assert_eq!(
            rows(Term::KeyInNumbers(0, 1))?,
            rows(Term::IsNumber((0, KEY)))?
        );
        Ok(())
    }

    /// NOT IN keeps the rows that IN with the same values does not keep.
    #[test]
    fn not_in_list_keeps_the_rows_that_in_list_does_not_keep() -> Result<()> {
        let tables = [(None, ROWS), (None, ROWS)];
        let join = Term::Equal((0, KEY), (1, ID));
        let all_tables: &[usize] = &[0, 1];
        let rows = |filter| estimated_rows(&tables, &[filter, join], &[all_tables]);
        assert_rows(rows(Term::KeyNotInNumbers(0, 3))?[0], ROWS * 0.7);
        Ok(())
    }

    /// Each of 20 values keeps a tenth of the rows, and the sum of 2 is not
    /// a selectivity. The estimate then supposes that the values are
    /// independent: no value keeps `0.9^20` of the rows.
    #[test]
    fn in_list_with_a_sum_above_one_supposes_independent_values() -> Result<()> {
        let tables = [(None, ROWS), (None, ROWS)];
        let join = Term::Equal((0, KEY), (1, ID));
        let all_tables: &[usize] = &[0, 1];
        let rows = |filter| estimated_rows(&tables, &[filter, join], &[all_tables]);
        let of_no_value = 0.9_f64.powi(20);
        assert_rows(
            rows(Term::KeyInNumbers(0, 20))?[0],
            ROWS * (1.0 - of_no_value),
        );
        assert_rows(rows(Term::KeyNotInNumbers(0, 20))?[0], ROWS * of_no_value);
        Ok(())
    }

    /// The column `key` of a table of 2 rows has at most 2 values, so `=`
    /// with one value keeps half of the rows, not a tenth. Each row of the
    /// first table then finds one row of the second table.
    #[test]
    fn column_has_at_most_one_value_for_each_row() -> Result<()> {
        let rows = estimated_rows(
            &[(None, 2.0); 2],
            &[Term::Equal((0, KEY), (1, KEY))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], 2.0);
        Ok(())
    }

    /// The condition keeps a tenth of the 4 rows of the first table. The
    /// estimate for the table is one row, not 0.4 rows. Each row finds one
    /// row of the second table, so the join gives one row too.
    #[test]
    fn table_gives_at_least_one_row() -> Result<()> {
        let rows = estimated_rows(
            &[(None, 4.0), (None, ROWS)],
            &[Term::IsNumber((0, KEY)), Term::Equal((0, KEY), (1, ID))],
            &[&[0], &[0, 1]],
        )?;
        assert_rows(rows[0], 1.0);
        assert_rows(rows[1], 1.0);
        Ok(())
    }

    /// Without statistics, one value of the first column of a unique index
    /// on two columns has 10 rows. The seek of the index has this estimate,
    /// and the rows of a join must not depend on the index that a plan uses.
    #[test]
    fn first_column_of_unique_key_has_ten_rows_for_one_value() -> Result<()> {
        let key = Key {
            table: 0,
            columns: &[A, B],
            unique: true,
            statistics: None,
        };
        let rows =
            estimated_rows_with_keys(&[(None, ROWS)], &[key], &[Term::IsNumber((0, A))], &[&[0]])?;
        assert_rows(rows[0], 10.0);
        Ok(())
    }

    /// The statistics of an index give the rows for one value of its two
    /// columns: 50 rows. The product of the selectivities of the two columns
    /// gives 1000 rows for a value of `a`, and a tenth of them for `b`.
    #[test]
    fn constants_for_a_key_prefix_keep_the_rows_of_one_value() -> Result<()> {
        let key = Key {
            table: 0,
            columns: &[A, B],
            unique: false,
            statistics: Some(&[1_000_000, 1000, 50]),
        };
        let rows = estimated_rows_with_keys(
            &[(None, ROWS)],
            &[key],
            &[Term::IsNumber((0, A)), Term::IsNumber((0, B))],
            &[&[0]],
        )?;
        assert_rows(rows[0], 50.0);
        Ok(())
    }

    /// The first table has a unique index on `(a, b)`. Each row of the
    /// second table finds one row of it. The product of the selectivities of
    /// the two columns gives 10 rows: 100 rows for a value of `a`, and a
    /// tenth of them for `b`.
    #[test]
    fn join_on_a_unique_key_of_two_columns_finds_one_row() -> Result<()> {
        let rows = estimated_rows_with_keys(
            &[(None, 5000.0), (None, ROWS)],
            &[unique_key_of_5000_rows(0)],
            &[Term::Equal((0, A), (1, A)), Term::Equal((0, B), (1, B))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS);
        Ok(())
    }

    /// Three tables have the same unique key and join on it. Each row of a
    /// table finds one row of each other table. The three pairs of tables
    /// give two corrections, as the three columns of a class give two
    /// selectivities.
    #[test]
    fn tables_joined_on_one_key_give_one_correction_less_than_tables() -> Result<()> {
        let rows = estimated_rows_with_keys(
            &[(None, 5000.0); 3],
            &[
                unique_key_of_5000_rows(0),
                unique_key_of_5000_rows(1),
                unique_key_of_5000_rows(2),
            ],
            &[
                Term::Equal((0, A), (1, A)),
                Term::Equal((1, A), (2, A)),
                Term::Equal((0, B), (1, B)),
                Term::Equal((1, B), (2, B)),
            ],
            &[&[0, 1, 2]],
        )?;
        assert_rows(rows[0], 5000.0);
        Ok(())
    }

    /// The column `a` of the second table has an index and no statistics,
    /// so it has 1,000 values of 1,000 rows. The rowid of the first table
    /// has 1,000,000 values. A thousandth of them are in the index, and each
    /// value of the index is a rowid.
    #[test]
    fn index_has_a_part_of_the_values_of_a_column_with_more_values() -> Result<()> {
        let index_on_a = Key {
            table: 1,
            columns: &[A],
            unique: false,
            statistics: None,
        };
        let terms = [Term::Equal((0, ID), (1, A)), Term::IsNumber((1, KEY))];
        with_cardinality(
            &[(None, ROWS); 2],
            &[index_on_a],
            &terms,
            &[],
            |cardinality, _| {
                // The condition on `key` reads only the second table. It
                // changes the rows of the join and not the part.
                let of_index = key_containment(cardinality, 1, &[0])?.expect("a join on a column");
                assert_rows(of_index.part_of_inputs, 0.001);
                let of_rowid = key_containment(cardinality, 0, &[1])?.expect("a join on a column");
                assert_rows(of_rowid.part_of_inputs, 1.0);
                Ok(())
            },
        )
    }

    /// The first two tables join on the rowid of the first table and the
    /// column `a` of the second table. The rows of their join have the 1,000
    /// values of that column, and the index of the third table has each of
    /// them.
    #[test]
    fn index_has_each_value_that_an_equal_column_of_the_join_has() -> Result<()> {
        let index_on_a = |table| Key {
            table,
            columns: &[A],
            unique: false,
            statistics: None,
        };
        let terms = [Term::Equal((0, ID), (1, A)), Term::Equal((0, ID), (2, A))];
        with_cardinality(
            &[(None, ROWS); 3],
            &[index_on_a(1), index_on_a(2)],
            &terms,
            &[],
            |cardinality, _| {
                let after_rowid =
                    key_containment(cardinality, 2, &[0])?.expect("a join on a column");
                assert_rows(after_rowid.part_of_inputs, 0.001);
                let after_index =
                    key_containment(cardinality, 2, &[0, 1])?.expect("a join on a column");
                assert_rows(after_index.part_of_inputs, 1.0);
                Ok(())
            },
        )
    }

    /// The estimate has no part of the inputs for a table that no term makes
    /// equal to the tables before it, and for the table of an outer join.
    #[test]
    fn table_without_an_inner_equality_has_no_key_containment() -> Result<()> {
        let terms = [Term::Equal((0, ID), (1, A))];
        with_cardinality(&[(None, ROWS); 3], &[], &terms, &[], |cardinality, _| {
            assert!(key_containment(cardinality, 2, &[0, 1])?.is_none());
            Ok(())
        })?;
        let terms = [Term::OnEqual(1, (0, ID), (1, A))];
        let tables = [(None, ROWS), (Some(JoinType::LeftOuter), ROWS)];
        with_cardinality(&tables, &[], &terms, &[], |cardinality, _| {
            assert!(key_containment(cardinality, 1, &[0])?.is_none());
            Ok(())
        })
    }

    /// The second table joins the first table on its columns `a` and `b`.
    /// The part of the inputs is for a search with the values of the two
    /// columns: the seek key of the index on `a` and `b` has them, and the
    /// seek key of the index on `a` does not.
    #[test]
    fn key_containment_is_for_a_seek_key_with_each_equal_column() -> Result<()> {
        let index = |columns| Key {
            table: 1,
            columns,
            unique: false,
            statistics: None,
        };
        let terms = [Term::Equal((0, A), (1, A)), Term::Equal((0, B), (1, B))];
        with_cardinality(
            &[(None, ROWS); 2],
            &[index(&[A]), index(&[A, B])],
            &terms,
            &[],
            |cardinality, constraints| {
                let containment =
                    key_containment(cardinality, 1, &[0])?.expect("a join on two columns");
                let lhs = tables_of(&[0])?;
                let is_of_seek_key_of = |index_name: &str| {
                    let candidate = constraints[1]
                        .candidates
                        .iter()
                        .find(|candidate| {
                            candidate
                                .index
                                .as_ref()
                                .is_some_and(|index| index.name.as_str() == index_name)
                        })
                        .expect("the table has the index");
                    let seek_key = usable_constraints_for_lhs_mask(
                        &constraints[1].constraints,
                        &candidate.refs,
                        &lhs,
                        1,
                    );
                    assert!(!seek_key.is_empty());
                    containment.is_of_seek_key(&constraints[1].constraints, &seek_key)
                };
                assert!(!is_of_seek_key_of("key_0"));
                assert!(is_of_seek_key_of("key_1"));
                Ok(())
            },
        )
    }

    /// The two columns of the key of the first table get their values from
    /// two different tables. No table has the pairs of values, so the key
    /// gives no information: each column keeps its own selectivity. The 50
    /// values of `a` and the 10 values of `b` are in the rowids of the other
    /// tables.
    #[test]
    fn key_columns_from_two_tables_are_independent() -> Result<()> {
        let rows = estimated_rows_with_keys(
            &[(None, 5000.0), (None, ROWS), (None, ROWS)],
            &[unique_key_of_5000_rows(0)],
            &[Term::Equal((0, A), (1, ID)), Term::Equal((0, B), (2, ID))],
            &[&[0, 1, 2]],
        )?;
        assert_rows(rows[0], 5000.0);
        Ok(())
    }

    /// No table has a key on `(a, b)`. The columns are independent: each
    /// table has 10 values of `a` and 10 values of `b`, thus 100 pairs.
    #[test]
    fn join_on_two_columns_without_a_key_keeps_the_columns_independent() -> Result<()> {
        let rows = estimated_rows(
            &[(None, ROWS); 2],
            &[Term::Equal((0, A), (1, A)), Term::Equal((0, B), (1, B))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS * ROWS / 100.0);
        Ok(())
    }

    /// The rowid of the first table is a key, so each row of the second
    /// table finds at most one row. The second pair of columns cannot find
    /// more values than the first table has rows.
    #[test]
    fn set_of_columns_has_at_most_one_value_for_each_row() -> Result<()> {
        let rows = estimated_rows(
            &[(None, ROWS); 2],
            &[Term::Equal((0, ID), (1, KEY)), Term::Equal((0, A), (1, A))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS);
        Ok(())
    }

    /// The ON terms of an outer join give a value to the two columns of a
    /// unique index, so one row matches each input row.
    #[test]
    fn outer_join_on_a_unique_key_of_two_columns_finds_one_row() -> Result<()> {
        let rows = estimated_rows_with_keys(
            &[(None, ROWS), (Some(JoinType::LeftOuter), 5000.0)],
            &[unique_key_of_5000_rows(1)],
            &[
                Term::OnEqual(1, (0, A), (1, A)),
                Term::OnEqual(1, (0, B), (1, B)),
            ],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS * (1.0 + (-1.0f64).exp()));
        Ok(())
    }

    /// A row fails `key = 5 OR a = 5` when it fails the two parts, and each
    /// part keeps a tenth of the rows.
    #[test]
    fn or_term_keeps_the_rows_that_one_of_its_parts_keeps() -> Result<()> {
        let terms = [Term::Or(&[&[((0, KEY), 5)], &[((0, A), 5)]])];
        let rows = estimated_rows(&[(None, ROWS); 2], &terms, &[&[0], &[0, 1]])?;
        assert_rows(rows[0], ROWS * (1.0 - 0.9 * 0.9));
        assert_rows(rows[1], ROWS * (1.0 - 0.9 * 0.9) * ROWS);
        Ok(())
    }

    /// An OR term that reads two tables changes only the joins that have the
    /// two tables. Each of its conditions keeps a hundredth of the rows.
    #[test]
    fn or_term_of_two_tables_changes_the_joins_of_these_tables() -> Result<()> {
        let terms = [Term::Or(&[
            &[((0, KEY), 5), ((1, KEY), 5)],
            &[((0, A), 5), ((1, A), 5)],
        ])];
        let rows = estimated_rows(&[(None, ROWS); 3], &terms, &[&[0], &[0, 2], &[0, 1]])?;
        assert_rows(rows[0], ROWS);
        assert_rows(rows[1], ROWS * ROWS);
        assert_rows(rows[2], ROWS * ROWS * (1.0 - 0.99 * 0.99));
        Ok(())
    }

    /// The optimizer adds `a.key IN (1, 2)` and `b.key IN (1, 2)` for
    /// `(a.key = 1 AND b.key = 2) OR (a.key = 2 AND b.key = 1)`. The join of
    /// one of the tables with a third table has the rows that the IN term
    /// keeps. The join of the two tables has the rows that the OR term
    /// keeps, and the IN terms remove no more rows.
    #[test]
    fn in_term_that_an_or_term_implies_removes_no_rows_of_the_or_term() -> Result<()> {
        let terms = [Term::Or(&[
            &[((0, KEY), 1), ((1, KEY), 2)],
            &[((0, KEY), 2), ((1, KEY), 1)],
        ])];
        let rows = estimated_rows(&[(None, ROWS); 3], &terms, &[&[0, 2], &[0, 1]])?;
        assert_rows(rows[0], ROWS * 0.2 * ROWS);
        assert_rows(rows[1], ROWS * ROWS * (1.0 - 0.99 * 0.99));
        Ok(())
    }

    /// An OR term keeps each row when a part can keep each row.
    #[test]
    fn or_term_with_a_part_without_estimate_removes_no_rows() -> Result<()> {
        let rows = estimated_rows(
            &[(None, ROWS); 2],
            &[Term::IsTrueOrKeyIsNumber((0, A))],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], ROWS * ROWS);
        Ok(())
    }

    /// An index method estimates the rows of its table that the term that
    /// it covers keeps. Each plan of a join has this estimate, also a plan
    /// that does not use the index method.
    #[test]
    fn term_that_an_index_method_covers_keeps_the_rows_of_its_estimate() -> Result<()> {
        let terms = [Term::IsTrue((0, A)), Term::Equal((0, KEY), (1, ID))];
        let tables: &[&[usize]] = &[&[0], &[0, 1]];
        let rows = estimated_rows(&[(None, ROWS); 2], &terms, tables)?;
        assert_rows(rows[0], ROWS);
        let rows = estimated_rows_with_index_methods(
            &[(None, ROWS); 2],
            &[],
            &terms,
            &[(0, 0, 10_000)],
            tables,
        )?;
        assert_rows(rows[0], 10_000.0);
        // Each row of the first table finds one row of the second table.
        assert_rows(rows[1], 10_000.0);
        Ok(())
    }

    /// A pattern of an index method with a LIMIT estimates fewer rows than
    /// the pattern without it. The LIMIT is not a property of the term.
    #[test]
    fn term_that_two_patterns_cover_has_the_higher_estimate() -> Result<()> {
        let rows = estimated_rows_with_index_methods(
            &[(None, ROWS); 2],
            &[],
            &[Term::IsTrue((0, A))],
            &[(0, 0, 10), (0, 0, 10_000)],
            &[&[0, 1]],
        )?;
        assert_rows(rows[0], 10_000.0 * ROWS);
        Ok(())
    }
}
