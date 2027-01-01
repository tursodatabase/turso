# Historical TUR-11 measurements before the vendored pg_query rebase

These revisions predate the common vendored `pg_query` base. See
[RESULTS.md](RESULTS.md) for the current comparison.

Measured on 31 December 2026 on macOS. The comparison uses current `main`
(`4d7774228f6311c1c362359213f118bd1fbb763f`), the original Prost-fork
branch `fix/tur-11-depth-errors` (`3c9407440d66c8dbf88ba2b1909fdbe5248432f4`),
and this local decoder branch. The local decoder and translator code was the same in the
release build (`88d6812a73b992e239a586606d66c925ba129890`) and debug build
(`da2a63e865fdb5dddf5fbf5e7011193223202dd0`). Between those two
revisions, only the benchmark runner and frontend formatting changed.

The original branch is based on older `main`. Comparisons with it show what
the two complete solutions do, but include other changes made on `main` since
that branch. The matched current-main comparison gives the effect of this
exploration branch as a whole.

## Method

`run.py` builds each revision from a Git archive, with the same probe code and
its own Cargo target directory. Each case uses seven fresh processes per
revision and build profile. Each process runs the SQL once to warm it, then
measures the next run. The reported value is the median of seven measurements.
The stack and heap measurements use separate worker threads with a fixed
2 MiB stack. The stack worker uses a painted stack; the ordinary worker uses a
counting Rust allocator. The latter also measures wall time, worker thread CPU
time, and process high-water RSS.

Peak Rust heap is the maximum number of requested bytes live above the
pre-query baseline. C allocations are absent from that figure. C allocations
and startup costs are included in process RSS. Cumulative allocation counts
all requested Rust bytes allocated or gained through reallocation during the
measured operation. Stack use is the highest overwritten address on the
painted stack, including the worker's fixed overhead. CPU times below are
thread CPU microseconds. A `54001` is a PostgreSQL program-limit error; `0A000`
means the statement is unsupported. Different outcomes cannot be compared as
resource improvements because an early error skips work. At a depth boundary,
the painted stack can return an error where the ordinary worker succeeds. The
CSV state records both outcomes in that case.

All 101 cases and all seven samples are in `results/`. The `*-medians.csv`
files are readable directly. The `*-samples.csv.gz` files hold every sample.
The commands and metric definitions are in `README.md` and `run.py`.
Each result set has 202 median rows and 1,414 sample rows. Every
revision/case pair has seven samples.

| Revision and build | Success | `54001` | `0A000` | Other or mixed |
| --- | ---: | ---: | ---: | ---: |
| Current main, release | 50 | 0 | 45 | 6 |
| Local decoder, release | 76 | 21 | 0 | 4 |
| Current main, debug | 50 | 0 | 33 | 18 |
| Local decoder, debug | 70 | 26 | 0 | 5 |
| Original Prost fork, release | 83 | 18 | 0 | 0 |
| Original Prost fork, debug | 77 | 24 | 0 | 0 |

The local debug count has one mixed result: the ordinary worker succeeded
while the painted-stack worker returned `54001`.

## Current main versus the local decoder

Both revisions succeeded on 50 of 101 release cases. On those shared cases,
the local branch used less peak Rust heap in 32 and the same amount in 18. Its
cumulative Rust allocation was lower in 43 and unchanged in seven. Stack use
was lower in 36 cases and higher in 14; the largest increase was 400 B.
Thread CPU time was lower in 30, higher in 19, and equal in one. Process RSS
was lower in 43, higher in six, and equal in one. The largest RSS increase was
115 KB. The table gives release medians for representative shared cases.

| SQL work | Main stack / local stack | Main peak Rust heap / local heap | Main CPU / local CPU |
| --- | ---: | ---: | ---: |
| Parse 15 scalar subqueries | 155,712 / 59,968 B | 67,984 / 67,984 B | 21.3 / 22.5 µs |
| Execute 15 scalar subqueries | 162,288 / 132,120 B | 84,218 / 84,159 B | 82.0 / 82.8 µs |
| Prepare 15 nested `PREPARE` | 171,248 / 141,336 B | 149,947 / 82,843 B | 140.5 / 139.3 µs |
| Prepare 16 nested `EXISTS` | 153,952 / 153,808 B | 411,353 / 119,872 B | 139.9 / 114.1 µs |
| Prepare 18 nested `CASE` | 139,648 / 62,016 B | 92,832 / 92,688 B | 66.4 / 67.6 µs |

For 16 nested `EXISTS`, peak Rust heap fell 70.9% and cumulative Rust
allocation fell from 737,926 B to 401,038 B. For 15 nested `PREPARE`, peak
Rust heap fell 44.8%. For 18 nested `CASE`, stack use fell 55.6%.

Debug builds have larger recursive frames. Both revisions succeeded on the
same 50 shared cases. Local stack use was lower in 49 and equal in one. Peak
Rust heap was lower in 32 and equal in 18; cumulative allocation was lower in
43 and equal in seven. CPU time was lower in 22 and higher in 28. Examples of
debug stack use:

| SQL work | Main | Local decoder |
| --- | ---: | ---: |
| Parse 15 scalar subqueries | 1,777,992 B | 325,032 B |
| Execute 15 scalar subqueries | 1,794,248 B | 424,984 B |
| Prepare 15 nested `PREPARE` | 1,833,800 B | 464,584 B |
| Prepare 16 nested `EXISTS` | 1,298,440 B | 517,032 B |
| Prepare 18 nested `CASE` | 1,465,880 B | 414,048 B |

The local branch executes 64 scalar subqueries on the 2 MiB worker in both
builds. Its release stack use was 477,864 B, peak Rust heap was 984,684 B,
and CPU time was 671 µs. Debug stack use was 1,575,464 B and CPU time was
5,634 µs. Current `main` returned `0A000` for that case, so its smaller
error-path measurements are not a valid performance baseline.

## Original Prost fork versus the local decoder

Both revisions succeeded on 76 of 101 release cases. The local branch used
more stack in 61 and less in 14, with one tie. It used more peak Rust heap in
27, less in 37, with 12 ties. Cumulative allocation was higher in 23, lower
in 41, with 12 ties. CPU time was higher in 42, lower in 33, with one tie.
These counts alone cannot identify decoder cost because the branches have
different base revisions.

| SQL work | Original stack / local stack | Original peak Rust heap / local heap | Original CPU / local CPU |
| --- | ---: | ---: | ---: |
| Parse 15 scalar subqueries | 55,232 / 59,968 B | 67,984 / 67,984 B | 23.0 / 22.5 µs |
| Execute 15 scalar subqueries | 128,208 / 132,120 B | 82,976 / 84,159 B | 81.2 / 81.8 µs |
| Prepare 15 nested `PREPARE` | 134,384 / 141,336 B | 81,596 / 82,843 B | 137.1 / 136.9 µs |
| Prepare 16 nested `EXISTS` | 158,976 / 153,808 B | 112,550 / 119,872 B | 110.8 / 108.9 µs |
| Prepare 18 nested `CASE` | 60,336 / 62,016 B | 98,790 / 92,688 B | 296.3 / 66.9 µs |
| Execute 64 scalar subqueries | 473,952 / 477,864 B | 986,237 / 984,684 B | 647.4 / 683.5 µs |

The debug comparison has 70 shared successes. Local stack use was lower in
52 and higher in 18. Peak Rust heap was lower in 34, higher in 26, with ten
ties. CPU time was lower in 23 and higher in 47. For 64 scalar subqueries,
the original branch used 1,800,992 B of stack and 4,932 µs of CPU; local
used 1,575,464 B and 5,634 µs. For 18 nested `CASE`, local used 414,048 B
of stack versus 255,464 B on the original branch, while CPU fell from
2,744 µs to 478 µs.

The original branch parses 256 scalar subqueries in release, while the local
branch returns `54001` at the SQL encoding limit. The original branch
executes 120 `UNION ALL` terms in both builds. The local branch returns
`54001` there because the `SelectStmt.larg` chain has no `Node` wrapper at
each term where the local decoder can renew Prost's recursion budget. At 90
terms, both execute: the original branch allocates 1,471,655 Rust bytes in
total and takes 296 µs CPU in release, while local allocates 2,806,076 B and
takes 508 µs. This is a concrete coverage and CPU regression relative to
the original solution. Current `main` also rejects both `UNION ALL` cases.

## Remaining memory growth and depth boundary

Peak Rust heap for successful scalar execution on the local branch grows
faster than depth. The original branch has nearly the same pattern:

| Scalar depth | Original peak Rust heap | Local peak Rust heap |
| ---: | ---: | ---: |
| 16 | 89,501 B | 90,636 B |
| 32 | 281,917 B | 282,156 B |
| 64 | 986,237 B | 984,684 B |
| 99 | 2,244,067 B | 2,240,834 B |

This pattern is consistent with quadratic growth. The current binder copies
each first scalar subquery into a deduplication cache in
`core/translate/expr/binding.rs`, including the remaining nested tree.
The table measures the full operation; it does not isolate that copy's cost.

In release, the local branch executes 99 scalar subqueries and returns a
controlled `54001` at depth 100. In debug, 64 scalar subqueries execute,
while 99 return `54001` on the 2 MiB worker. For 64 nested `EXISTS` in debug,
the ordinary worker prepares the statement but the painted-stack run returns
`54001`. This is recorded as `heap=ok;stack=54001` in the raw data, so no
single success measurement is claimed for that boundary. Depths 256, 512,
1,000, and 10,000 return controlled errors on the local branch. The worker
does not crash in these seven-sample runs.

## Conclusion

The local decoder restores the TUR-11 scalar nesting case without a
maintained Prost fork and reduces memory against current `main` for all
shared successful cases. It has not matched the original solution for deep
`UNION ALL` chains, and the scalar binder still shows near-quadratic heap
growth. The local branch is an exploration until those two limits are
addressed and the resource results are checked on the intended deployment
platform.
