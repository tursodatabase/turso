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

- Outer joins, semi-joins, anti-joins, and `CROSS JOIN` can restrict table movement.
- Each prefix finishes an available connected component before it starts a cross join.
  This rule prevents repeated scans of unrelated small tables.
  The rule still permits a cross join after the current component is complete.

An implementation rule makes a plan for a logical expression.
One rule reads the first table of a plan, and one rule joins a table to the plan of the tables before it.
The cost functions select the access method of the table: a scan, a seek, a custom index, or a hash join.

### Tasks and stages

The search keeps its work as tasks on a stack.
A task optimizes a group or an expression, explores a group or an expression, applies a rule, or optimizes the inputs of an expression.
The search makes the expressions of a group only when a task needs them.

The search has these stages:

1. A query with one table gets its plan without a memo.
2. A query with more than 12 tables gets its plan from a greedy search.
   The greedy search uses the same connected-component rule.
3. The plan in the written order gives the cost limit.
4. The memo search looks for a plan that costs less than the limit.
   It drops each partial plan that costs more.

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
- `cascades/` searches table orders: `memo.rs` has the memo, `rules.rs` has the
  transformation rules, and `search.rs` has the tasks.
- `join.rs` estimates join prefixes and has the greedy search.
- `order.rs` finds plans that can remove sorting.
- `unnest.rs` changes supported subqueries into joins.
