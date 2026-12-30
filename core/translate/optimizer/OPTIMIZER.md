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

The join search has the design of the Cascades optimizer.
Section 2.3 of "Extensible Query Optimizers in Practice" (Ding, Narasayya and
Chaudhuri, 2024) describes this design.
This document calls that text the monograph.

### Memo

The search keeps its data in a memo.
A group of the memo holds the logical expressions that join one set of tables.
The inputs of an expression are groups.
Thus the memo holds the join of a set of tables one time for all the table orders that contain it.

The memo also keeps the best plan for each table set and final table.
The final table is a physical property of a plan, because the cost of the next join depends on it.
This retains useful alternatives for later joins and hash joins.

### Rules

A transformation rule makes new logical expressions from an expression of the memo.
A group of two or more tables starts with one expression: the join of its tables in no order.
One rule makes the table orders from this expression:

- `JoinSet(S) → JoinSet(S - {T}) ⋈ T` makes a join for each table `T` that can be the last table of an order.

The left input is the join of the other tables in no order, so the same rule orders them when a plan needs them.
Thus the rule makes each left-deep table order, and it makes each expression one time.

Guidance limits the expressions that the rule makes:

- The table of a `LEFT JOIN`, a semi-join or an anti-join comes after the tables that its condition reads.
  A `LATERAL` subquery and a function in `FROM` come after the tables that they read.
  Such a table can thus come before a table that is before it in the `FROM` clause.
  These rules come from the conflict detector CD-C of "On the Correct and Complete Enumeration of the Core Search Space" (Moerkotte, Fender and Eich, SIGMOD 2013).
  A plan that adds one table at each step obeys the conflict rules of CD-C when each table comes after the tables that its condition reads, so the search does not test the conflict rules.
- If the condition of such a join does not read a table on each side of the join, the table keeps its place after each table that is before it in the `FROM` clause.
- The right table of a `CROSS JOIN` keeps its place after each table that is before it in the `FROM` clause, as in SQLite.
- A `RIGHT JOIN` or a `FULL JOIN` keeps its place: the tables before it stay before it, and the tables after it stay after it.
- Each prefix finishes an available connected component before it starts a cross join.
  This rule prevents repeated scans of unrelated small tables.
  The rule still permits a cross join after the current component is complete.

A test of only the last table of a join lets the rule make groups with which no table order can start.
An example is the two ends of a chain of join conditions without the tables between them.
Such a group gets no plan, but the search does its tasks.
"Optimal Top-Down Join Enumeration" (DeHaan and Tompa, SIGMOD 2007) shows this cost of a top-down search.
Thus the guidance first finds the sets of tables with which a table order can start.
It walks the join graph from each possible first table, and it looks at each set one time.
The walk also gives the exact size of the memo before the search starts.

An implementation rule makes a plan for a logical expression.
One rule reads the first table of a plan, and one rule joins a table to the plan of the tables before it.
The cost functions select the access method of the table: a scan, a seek, a custom index, or a hash join.

### Tasks and stages

The search keeps its work as tasks on a stack.
A task optimizes a group or an expression, explores a group or an expression, applies a rule, or optimizes the inputs of an expression.
The search makes the expressions of a group only when a task needs them.

The search has stages, as section 2.4 of the monograph describes them.
A query with one table gets its plan without a memo.
A join of at most 12 tables has these stages:

1. Quick plans give the cost limit.
   The first quick plan joins the tables in the written order.
   When the memo is large enough, the greedy search gives a second quick plan.
   The greedy plan is worth its cost only when that cost is a small part of the work of the search.
2. The memo search looks at each table order for a plan that costs less than the limit.
   It drops each partial plan that costs more.
   Each better plan of all tables lowers the limit.

The memo of each table order of a larger join can be too large.
A join of more than 12 tables has these stages:

1. A quick plan.
   The greedy search gives a plan that starts with the table that gives the fewest rows.
2. Stages near the best plan.
   The memo search looks at the table orders near the best plan so far.
   A table of such a table order is at most two places from its place in that plan.
   When a stage finds a better plan, the next stage looks near that plan.
   The first time that a stage finds no better plan, one stage looks at the table orders in which a table is at most three places from its place.
   The stages end the next time that a stage finds no better plan.
   This is the idea of Iterative Dynamic Programming, as "Adaptive Optimization of Very Large Join Queries" (Neumann and Radke, SIGMOD 2018) uses it.
   That paper says that a larger limit gives the search more freedom to correct the mistakes of the greedy plan, and that it costs more time.
   The limits of two and three places for a left-deep plan, and the rule that one stage has the larger limit, are decisions of this optimizer.
   The comment of `WIDE_BAND_WIDTH` in `cascades/mod.rs` has the measurements.
3. The memo search of each table order, when its memo is small enough for the tasks that remain.
   Thus a join of many tables with few join conditions gets the complete search.

The stages of a large join have a limit on their tasks, not on their time.
Thus a statement gets the same plan on each run.
The limit is two tasks for each unit of the cost of the best plan so far, and at most 100,000 tasks.
A statement that reads few rows thus gets its plan quickly.
SQL Server has a limit of the same type.
The limit of 100,000 tasks is about the work of the complete search of a join of 12 tables with many join conditions.

Two plans can cost the same.
The order of the result rows of a statement without `ORDER BY` depends on the plan, so a fixed rule decides.
The plan in the written order wins.
Then the plan whose last table has the highest position in the `FROM` clause wins, and the same rule decides between the plans of the tables before it.
Thus tables that cost the same in each order keep the order of the statement.
This rule is a decision of this optimizer.
It makes the plan of a statement independent of the cost limit of the search.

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

### Rows of a join

The number of rows of the join of a set of tables does not depend on the table order.
It also does not depend on the access method of each table.
Thus the estimate is a logical property of the memo group that holds the joins of these tables.
The search makes the estimate one time for each group, and each plan of the group uses it.
Sections 2.1 and 5.4 of the monograph describe this design.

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
- `cascades/` searches table orders: `memo.rs` has the memo, `rules.rs` has the
  transformation rules, and `search.rs` has the tasks.
- `join.rs` costs each join step, and has the quick plans: the plan in the written order and the greedy search.
- `order.rs` finds plans that can remove sorting.
- `unnest.rs` changes supported subqueries into joins.
