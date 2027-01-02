# Join optimizer

The join optimizer chooses a table order and an access method for each table.
Its main goal is to reduce query execution work.

Planning time is not a target for current join work.
Execution usually costs much more than planning.

## Main flow

The optimizer processes a query in this order:

1. It plans a query that has correlated subqueries in its written form.
2. It skips the aggregate rewrites (group-first and join-first) of a one-value
   subquery when the plan searches the inner table with `=` by a unique key of
   the only outer table, and ANALYZE stored no row count for the inner table.
   Each inner row is then read at most one time, while group-first reads all
   of them. Without statistics, the cost comparison cannot see this.
3. It applies the other supported rewrites to a copy of the query, plans the
   copy, and keeps the form with the lower estimated cost. A comparison of
   `count(*)` with 0 or 1, such as `> 0` or `= 0`, becomes a semi-join or an
   anti-join even when step 2 skipped the aggregate rewrites, because the join
   stops at the first matching row.
4. It removes constant conditions and rewrites supported expressions.
5. It changes a left join to an inner join when a later filter rejects null rows.
6. It builds equality classes for compatible inner-join columns.
7. It extracts index constraints from `WHERE` and `ON` terms.
8. It searches for a table order and access methods.
9. It includes sort work when an order can remove a later sort.
10. It writes the selected order, methods, costs, and row estimates into the plan.

## Equality classes

An equality class links columns that must have equal values.
For example, `a.x = b.x AND b.x = c.x` also gives `a.x = c.x`.

The optimizer selects one column as the class representative.
It adds missing links from that column to other class members.
This star shape avoids a quadratic set of links.

The optimizer only infers links for plain column equalities in inner joins.
The columns must have the same affinity and supported collation.
The original terms still verify each result during execution.

## Join search

Queries with at most 12 tables use dynamic programming.
The memo keeps the best plan for each table set and final table.
This retains useful alternatives for later joins and hash joins.

Two plans of all tables can cost the same, for example on tables without statistics.
The plan in the written order then wins.
Between two other plans, the plan whose final table comes first in the `FROM` clause wins.
Thus the result does not depend on the other plans that the search keeps.

The search drops each plan of a part of the tables that costs more than its cost limit.
Such a plan cannot be the start of the best plan, because each join adds cost.
The first limit is the cost of the plan in the written order.
For a join of 5 tables or more, the search also makes the greedy plan, and its cost is the limit if it is lower.
Section 2.4 of "Extensible Query Optimizers in Practice" (Ding, Narasayya and Chaudhuri, 2024) describes a first limit from a quick plan.
This document calls that text the monograph.
The limit changes no plan: the search keeps each plan that costs as much as the greedy plan.
The greedy plan is the result only when the search finds no plan below the limit.

Each prefix finishes an available connected component before it starts a cross join.
This rule prevents repeated scans of unrelated small tables.
The rule still permits a cross join after the current component is complete.

Larger queries use a greedy search.
The greedy search uses the same connected-component rule.

Outer joins, semi-joins, anti-joins, and `CROSS JOIN` can restrict table movement.
The search applies these restrictions before it compares plans.

## Cost and row estimates

Each table access has these estimates:

- Input rows from the current join prefix.
- Output rows for each input row.
- Output rows after the access and ready filters.
- Cost of the table access.
- Total cost through the table access.

The model includes page reads, seeks, row work, filter work, hash work, and sort work.
It uses `sqlite_stat1` data after `ANALYZE`.

Without statistics, the model uses fixed fallback values.
The main fallback assumes one million rows per table.
Fixed selectivity values estimate equality, range, and other filters.

A compound lookup can contain a join key and a constant filter.
The row estimate includes the constant filter even when the index consumes it.

For an outer join, the model estimates both matched and unmatched rows.
It uses a Poisson model when only the average match count is known.
This estimate handles common `LEFT JOIN ... WHERE right.key IS NULL` anti-joins.

### Cost of index searches

A join searches the index of its right table one time for each row of the tables before it.
The cost of these searches has page reads and CPU work.

Page reads: the searches read the same pages again and again, and a page that is in the cache needs no read.
The model uses the approximation of Mackert and Lohman ("Index Scans Using a Finite LRU Buffer: A Validated I/O Model", ACM TODS 14(3), 1989) for the pages that the searches read from the disk.
The formula is the formula of `index_pages_fetched()` of PostgreSQL (`costsize.c`).
PostgreSQL uses it for the pages of the index (`genericcostestimate()`) and for the pages of the table (`cost_index()`), and this model does the same.
The size of the cache is the parameter `effective_cache_pages`.
Its default is 4 GiB, which is the default of `effective_cache_size` of PostgreSQL.
As in PostgreSQL, the tables of the statement share the cache.
These are the differences from PostgreSQL:

- PostgreSQL multiplies the pages by `random_page_cost`. This model has one cost for each page read.
- PostgreSQL gives no read to the pages above the leaf pages. This model reads them one time.
- PostgreSQL rounds to complete pages. This model does not, so that the cost has no steps.

One search, and a repeated scan of all rows of an index, keep the page reads that they had before.

CPU work: a search is a binary search in each page from the root to a leaf, which is about log2(rows) comparisons.
`btcostestimate()` of PostgreSQL counts the same number.
The parameter `cpu_cost_per_seek` is the cost of the search of a B-tree of 1,000 rows, and `search_cpu_cost()` in `cost.rs` multiplies it by `log2(rows) / log2(1000)`.
A row of an index that does not have each column of the statement needs its table row, which is one more search of a B-tree: the table.
SQLite counts this work in the same way (`whereLoopAddBtreeIndex()` in `where.c`).

Two kinds of searches keep the CPU cost that they had before:

- The first search of a statement with one table. It costs `cpu_cost_per_seek` for each size, and its table rows have no search cost.
  The cost of that search decides between an index and a scan of the table.
  This choice also depends on things that the model does not know: the selectivity of a range without statistics is a fixed number, and a LIMIT stops a search early.
  Thus a statement with one table keeps its plan.
  A correlated subquery with one table searches one time for each call, and each search after the first one has the new cost.
- A scan of all rows of an index: its table rows have no search cost.
  With that cost, a scan of an index in the order of ORDER BY costs about as much as a scan of the table and a sort.

The numbers come from a count of the instructions of a release build with callgrind.
Each statement made 200,000 searches with keys in a random order.
One row of a table scan was 472 instructions, and its cost is `cpu_cost_per_row`.

| Rows of the B-tree | 100 | 1,000 | 10,000 | 100,000 | 1,000,000 |
| --- | --- | --- | --- | --- | --- |
| Search of the rowid | | 1,136 | 1,263 | 1,883 | 3,611 |
| Search of an index | 1,629 | 2,406 | 2,896 | 3,746 | 4,838 |
| Table row of an index row | 1,231 | 1,937 | 2,071 | 2,686 | 5,188 |
| `search_cpu_cost()` | 1,050 | 1,575 | 2,100 | 2,625 | 3,149 |

The B-trees of 1,000,000 rows have more pages than the page cache of 2,000 pages.
Their numbers also have the work to get a page that is not in the page cache, which the model does not count.

Rows: an index estimates the rows of a search value that is in the index.
When the other tables of the join have more values than the index, only a part of the searches find rows.
The estimate of the join gives this part (`KeyContainment` in `cardinality.rs`), and the cost counts the rows of these searches only.
The rows that the searches read are then the rows that the estimate of the join has.
The part is for a seek key that has each column that the join makes equal.

A hash join scans its probe table one time or more.
Thus the join step makes a hash join only when the best other access method costs more than one scan of the table, and then the cost decides.

### Hash table on a table of a join

A table of the selected plan can have a hash search (`HashSearch` in `plan.rs`, `hash_search.rs`).
The join order search does not see it, so the plan is the plan without it.
The statement builds a hash table on the table one time, with the conditions that read only that table.
Then it searches the hash table for each row of the tables before.
This is the direction of a hash join of PostgreSQL with a base table as the inner side (`initial_cost_hashjoin()` and `final_cost_hashjoin()` in `costsize.c`).
The hash join of `access_method.rs` has the other direction: its hash table holds rows of the tables before, and it scans the right table.

PostgreSQL selects a hash join from the estimate of the outer rows.
Here, the statement selects at run time.
It starts with the access method of the table (the other access), and it builds the hash table when the searches with that access have cost as much as the build.
This is the rule of the ski rental problem: the statement pays at most two times the cost of the best choice, for each number of searches.
Thus an estimate of the tables before that is too low or too high does not decide.
The rule is a decision of this implementation.

The cost of the searches that ran is measured, not estimated.
The cursors of the other access count two things (`BTreeCursor::page_reads`, `BTreeCursor::root_searches`):

- The pages that they read from outside the page cache.
- The searches that started at the root page. A search for a key of the leaf page that the cursor is on does not start there.

The optimizer cannot estimate these numbers well.
They depend on the order of the values that the statement searches for, and on the pages that stay in the page cache.
The instruction `HashSearchDecide` reads the counts one time for 64 searches.
It gives each page read the cost `hash_search_page_read_cost`, and each search from the root the cost of `search_cpu_cost()`.
It subtracts the cost of the same number of searches of the hash table.

These are measurements on the IMDB data, in microseconds for one search, with a page cache of 2,000 pages:

| Access | Values | Rows of the table | B-tree | Hash table |
| --- | --- | --- | --- | --- |
| Index and table row | No order | 901,000 | 1.31 | 0.34 |
| Index and table row | No order | 1,380,000 | 1.51 | 0.35 |
| Index and table row | In order | 901,000 | 0.26 | 0.18 |
| Index and table row | In order | 1,380,000 | 0.27 | 0.25 |
| Rowid | No order | 2,500,000 | 1.15 | |
| Rowid | In order | 2,500,000 | 0.17 | |

One page that is not in the page cache costs 0.78 to 0.82 microseconds when the file cache of the operating system has it.
The build costs 0.26 to 0.31 microseconds for each row.

A table gets a hash search only when these conditions are true:

- `ANALYZE` stored its number of rows, and the estimate of the hash table is not larger than its memory budget (`DEFAULT_MEM_BUDGET`). If the build finds that the hash table is larger, the statement removes it and continues with the other access.
- The other access gives the rows of one search in the order of the rowid: a search of the rowid, a search with an equality for each column of an index, or a scan of the table. The build reads the table in the order of the rowid, so the hash table gives the rows of one search in that order too. Thus the statement returns the same rows in the same order for each moment of the build, and a plan can use the order of the other access.
- The index of the other access is not a partial index, and it has no expression column. The loop of the table does not test the condition of a partial index, and a hash table of the complete table would need that test on each of its rows.
- The key terms cannot fail for a row that no search finds.

The build applies a condition of the table only if the condition cannot fail for a row that no search finds, and is not volatile.
Another condition stays in the loop of the table, and the hash table then has each row that the conditions of the build keep.
A function call can fail.
A `LIKE` or `GLOB` with a literal pattern and no `ESCAPE` cannot fail (`expression_can_fail_on_input`).

### Rows of a join

The number of rows of the join of a set of tables does not depend on the table order.
It also does not depend on the access method of each table.
Thus the estimate is a property of the set of tables, and not of a plan.
The search makes the estimate one time for each set of tables, and each plan of the set uses it.
Sections 2.1 and 5.4 of the monograph describe this design for the groups of a Cascades memo.

The estimate has three assumptions:

- Uniformity: each value of a column has the same number of rows.
- Independence: the selectivity of two conditions is the product of their selectivities.
- Containment: when a condition makes two columns equal, each value of the column with fewer values is also in the other column.

Columns that conditions make equal are a class.
The estimate multiplies by one selectivity for each column of a class, except for one column.
Thus a condition that the other conditions of a class imply changes no estimate.
The equalities that the optimizer infers from an equality class also make columns equal.
Thus two tables of a class join on the class when the table that links them is not in the join.

A column has at most one value for each row of its table.
Thus the selectivity of `=` on a column is at least the inverse of the number of rows of its table.

The statistics of a column (`PRAGMA analyze_options`) change three things for a class.
They give the number of values of the column, also for a column without an index.
A row with `NULL` in a column of a class is in no row of the join, so the estimate multiplies by the part of the rows of each column that are not `NULL`.
For two columns this is the estimate of PostgreSQL (`eqjoinsel_inner` in `selfuncs.c`): `MIN(1/nd1,1/nd2)*(1-nullfrac1)*(1-nullfrac2)`.
When a class has two columns and the statistics of each column have a list of the most common values, the class gets the estimate of `eqjoinsel_inner` for the two lists.
That estimate is exact for the values that are in the two lists, which a uniform estimate gets wrong for two columns with frequent values.
For a class of three or more columns, PostgreSQL estimates one pair of columns for each join step, so its estimate depends on the join order.
Such a class keeps the rule without lists here, because the estimate of a set of tables must not depend on the order.

A row sample (the option `row_sample_full_scan` of `PRAGMA analyze_options`) removes the uniformity assumption for a join with a small table, and the independence assumption between the conditions of a table and its join column.
ANALYZE stores each row of a table that has at most 1,000 rows, and a uniform sample of 1,000 rows of a larger table.
The optimizer applies the conditions of the table with a constant to these rows (`SampleFilter` in `column_selectivity.rs`), also the terms that AND and OR make from such conditions.
HyPer estimates the conditions of a table in this way: it "uses a random sample of 1000 rows per table and applies the predicates on that sample" (Leis et al., "How Good Are Query Optimizers, Really?", VLDB 2015, section 3.1).
It is also the first step of index-based join sampling (Leis et al., "Cardinality Estimation Done Right: Index-Based Join Sampling", CIDR 2017, section 3.1).
The rows that pass change four things.

- A sample with each row of its table gives the exact selectivity of the conditions that the filter applied, also when the columns of the conditions depend on each other. A sample of a part of the rows does not replace the estimates of the conditions.
- For a class of two columns, a sample with each row gives the rows that pass and thus their join values. Each such row joins the rows of the other table that have its value. If the other table has no condition that its filter applied, the selectivity of the class is the mean of the frequencies of these values in the statistics of the other column (`var_eq_const` in `selfuncs.c`).
- If the other table has such conditions, the optimizer finds the join partners of the rows of its sample that pass: "using a sample of B, one can probe in the index A.p, and finally apply the selection A.x = 1" (section 3.1 of the second paper). The small table is in memory with its conditions applied, so the probe needs no index. The selectivity then has the dependence between the conditions of the other table and its join column. For example, `mi.info LIKE 'USA:%'` keeps only rows with one value of `mi.info_type_id`.
- The part of the rows with NULL in a join column is the part of the sample rows that pass the conditions of the table.

The paper counts the rows of a value in an index at planning time.
The optimizer reads no index at planning time, so it has these partners only for a table whose sample has each row.
For two larger tables, only the NULL part comes from the samples.

A sample with each row of its table has no sampling error: a filter with no row that passes means a join with no row, and the estimate is then the smallest estimate.
A sample of a part of the rows can have no row, or one row, that passes and has a partner.
The estimate of the part is then `ln(2) / (2 m)` for no row and `ln(2) / m` for one row, where `m` is the number of sample rows that pass the conditions of the table (Hertzschuch et al., "Small Selectivities Matter: Lifting the Burden of Empty Samples", SIGMOD 2021, equation 8 and patch 1).

A search of the table with the join column as its key reads each row with the key, also the rows that do not pass the conditions of the table.
Thus the number of rows of such a search is the estimate of the join without the dependence (`dependence_on_conditions_of` in `cardinality.rs`).

The filter keeps the conditions, and it applies them to the rows of the sample when an estimate first needs the rows that pass.
An estimate needs them for a table whose sample has each row, for a join with such a table, and for a join column with NULL in a row of the sample.
A statement that reads one table does not use the sample of a part of the rows.

Each value of an `IN` list keeps the rows that `=` with one value keeps.
The values are different, so the selectivities of the values add up.
Thus `x IN (1)` and `x = 1` have the same estimate, and the estimates of `IN` and `NOT IN` add up to 1.
If the sum is more than 1, the estimate supposes that the values are independent.
PostgreSQL has the same rule for `= ANY` and `<> ALL` (`scalararraysel` in `selfuncs.c`).
The `IN` search of an index keeps its own estimate, which is one row for each value.

The values of an `IN` with a subquery are values of the result column of the subquery.
Such an `IN` is a join of two columns, so containment applies.
One value of the subquery thus keeps the rows of `=` on the column with more values.
The number of values of the result column is its number in its table, before the conditions of the subquery.
Section 5.5.3 of the monograph calls this base containment.
The estimate knows this number for a key, and for the first column of an index with statistics.

An OR term keeps the rows that one of its parts keeps.
With independent parts, a row fails `p1 OR p2` when it fails the two parts.
Thus the selectivity is `1 - (1 - Sel(p1)) * (1 - Sel(p2))`.
PostgreSQL has the same rule (`clauselist_selectivity_or` in `clausesel.c`).
If a part of an OR term has no estimate, the OR term removes no rows.
The optimizer adds the `IN` terms that an OR term implies, so that a plan can search each table.
A join that has the tables of the OR term has the estimate of the OR term, and the `IN` terms remove no more rows.

The table of a semi-join or an anti-join changes no estimate.

### Estimates that do not come from constraints

Some access methods have a row estimate that no constraint has.
The rows of a join must not depend on the access methods of a plan.
Thus the estimate of a join has these numbers for each plan:

- The recursive step of a recursive CTE reads one row of the CTE at a time.
  The CTE thus has one row in the join of the recursive step.
- A function scan of a typed dialect has 1000 rows.
- A virtual table can estimate its own rows from the constraints that it gets (`best_index`).
  The constraints that it can get depend on the other tables of the join.
  The estimate asks the table one time for each set of these tables, and does not count again the terms that the table counted.
- The query of an index method estimates the rows that the term that it covers keeps, for example the match term of a full-text index.
  That number gives the selectivity of the term.
  If two patterns cover one term, the higher estimate counts, because a `LIMIT` of a pattern is not a property of the term.

### One source of row counts

Each row count that the optimizer uses for a plan comes from this estimate.
Thus two forms of one statement, for example a correlated subquery and its join form, count the same rows.
The estimate gives these numbers:

- The rows of each join, and the rows of a statement with one table.
- The rows of the build table of a hash join.
- The rows of a table that a plan joins without a join condition.
- The number of calls of a correlated subquery.
  This is the estimate of the join of the tables that the plan reads before the subquery runs, without the WHERE terms that run after the subquery.

An access method keeps its own estimate of the rows that one search value has, because that number is a part of its cost.
The estimate of the join gives the part of the searches that find rows (see "Cost of index searches").
For a search with `=`, `IS` or `IN` on only the first column of a key, that number comes from the statistics of the column when it has them (`PRAGMA analyze_options`).
The statistics of the index have the average number of rows of one value, and `NULL` is one value there.
The statistics of the column have the rows of a common value, the rows with `NULL`, and the average without the rows with `NULL`.
PostgreSQL also estimates the rows of an index scan from the selectivities of its conditions (`btcostestimate` in `selfuncs.c`).

### Keys

The columns of a table are independent only when nothing is known about them together.
A key gives the number of rows that have one value of its first columns:

- One value of all columns of a unique index has one row.
- `sqlite_stat1` has the number of rows for one value of each prefix of the columns of an index.
- Without statistics, one value of the first column of a unique index on two or more columns has 10 rows.
  This is the default of SQLite.
- One value of the group key of a grouped subquery has one row.

Section 5.5.2 of the monograph describes the same numbers as the density of each prefix of the columns of a statistics object.
The estimate uses a key where conditions give a value to two or more of its first columns:

- The values are constants.
  The table then has the rows that the key gives for one value.
- The values come from one other table.
  The two tables then join on a set of columns, and the containment rule counts the values of the set.

The monograph does not say how to count the values of a set of columns for a join.
The rules that follow are a decision of this optimizer:

- If no table has a key for its columns of the set, the columns are independent.
  A table then has the product of the numbers of values of its columns, and at most its number of rows.
- If a table has a key for its columns of the set, the estimate supposes that the other table has values of the key.
  The seek of an index makes the same assumption: one value of each column of a unique index finds one row.
- Tables that join on one set of columns give one correction less than the number of tables, as the columns of a class do.

The key gives no information in these cases, and its columns stay independent:

- The values of its columns come from two or more other tables.
- Constants give a value to a part of its columns, and another table gives a value to the other part.

### Rows of a GROUP BY

The rows of a grouped SELECT are the rows of a subquery or of a common table expression in the join of the outer statement.
With statistics of each grouped column (`PRAGMA analyze_options`), the estimate is the rule of PostgreSQL (`estimate_num_groups` in `selfuncs.c`):

- An expression with a truth value has two groups.
- Each other expression counts its columns, and a column counts one time.
- Of two columns of different tables that a WHERE term makes equal, only the column with fewer values counts.
- The columns of one table give the product of their numbers of values.
  With two or more columns, the product is at most one tenth of the rows of the table, and not less than the largest number of values.
- The filters of the table keep a part of the values: `n * (1 - ((N - p) / N) ^ (N / n))` for `n` values, `N` rows and `p` rows after the filters (Yao, "Approximating block accesses in database organizations", Communications of the ACM 20(4), 1977, in the form that the PostgreSQL source gives).
- The tables give the product of their numbers, which is at most the rows that the GROUP BY reads.

Without statistics of a grouped column, the estimate is the number of an index that starts with the grouped columns, or 100 groups for each column.

## Observability

Use `EXPLAIN QUERY PLAN FORMAT=JSON` to inspect the selected plan.
Each table access can contain an `estimate` object.
See [`docs/eqp-json.md`](../../../docs/eqp-json.md) for the field definitions.

Use statement metrics to measure actual execution work.
Important counters include rows read, VM steps, seeks, scans, sorts, and hash-table work.

Use [`perf/join-benchmark`](../../../perf/join-benchmark) to collect plans and execution metrics.
The runner consumes result rows instead of printing them.
This keeps large query output out of benchmark logs.

## Source files

- `mod.rs` runs the main optimizer flow and writes the selected plan.
- `constraints.rs` builds equality classes and index constraints.
- `access_method.rs` compares scans, seeks, custom indexes, and hash joins.
- `cost.rs` estimates rows and execution work.
- `cardinality.rs` estimates the rows of the join of a set of tables.
- `join.rs` searches table orders and estimates the cost of join prefixes.
- `hash_search.rs` decides which tables of a join can have a hash search, and the rule for the moment of the build.
- `order.rs` finds plans that can remove sorting.
- `unnest.rs` changes supported subqueries into joins.
