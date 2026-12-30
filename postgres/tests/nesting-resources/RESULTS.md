# TUR-11 resource comparison after vendoring pg_query

Measured on 31 December 2026 on arm64 macOS with Rust 1.88.0. All three
revisions use the same vendored `pg_query` base, `0b49c917fa`:

| Revision | Measured commit | Decoder |
|---|---|---|
| Main | `0b49c917fab29738c7f71d4760ba180f472d5033` | crates.io Prost limit |
| Prost branch | `7b3a21913960e7ac7634255d338def6ac07a6df8` | patched Prost fork |
| Local branch | `8018d0920bdee76d1728d3c0701304758f47e53f` | stack checks in vendored parser |

The two fix branches also share the expression limit, planner stack checks,
scalar-subquery binder change, and the move of nested `PREPARE` queries into
the deparser. This makes their resource comparison mainly a comparison of
decoder integration. The Prost branch gained an error-code fix after its
measured commit. The local branch gained a unit assertion after its measured
commit. Neither follow-up changes a successful query's measured work.

## Method

The [probe](probe.rs) uses a fixed 2 MiB worker stack. It measures stack
high-water use on a painted pthread stack. A separate worker counts peak and
cumulative requested Rust allocation bytes, process high-water RSS, wall
time, and worker-thread CPU time. Each case warms once and then measures a
second run. The [runner](run.py) builds each revision from a private Git
archive, uses the same probe source, and takes the median of seven fresh
process samples with one job at a time. It records SQL errors and signals
separately. A difference between the ordinary and painted workers is also
recorded, rather than treated as a shared success.

The full medians and all 2,331 samples per profile are in
[release medians](results/rebased-release-medians.csv),
[release samples](results/rebased-release-samples.csv.gz),
[debug medians](results/rebased-debug-medians.csv), and
[debug samples](results/rebased-debug-samples.csv.gz). The Rust allocator
counter excludes allocations inside C `libpg_query`. RSS includes C and
startup memory but varies between fresh processes. No stack size or memory
limit was increased.

## Results and limits

Each profile has 111 SQL cases per revision. Every case had the same outcome
in all seven samples. There were no process crashes or timeouts.

| Profile | Revision | OK | 54001 | 0A000 | 42601 | 22000 | Worker outcomes differ |
|---|---|---:|---:|---:|---:|---:|---:|
| Release | Main | 50 | 0 | 55 | 4 | 2 | 0 |
| Release | Prost | 89 | 18 | 0 | 0 | 4 | 0 |
| Release | Local | 87 | 20 | 0 | 0 | 4 | 0 |
| Debug | Main | 50 | 0 | 43 | 16 | 2 | 0 |
| Debug | Prost | 83 | 23 | 0 | 0 | 4 | 1 |
| Debug | Local | 81 | 25 | 0 | 0 | 4 | 1 |

Main still refuses a 16-level scalar SELECT with `0A000`. Both fixes
execute 64 levels in release and debug. In release, both execute 99 levels
and return `54001` at 100. In debug, both return a controlled error at 99.
The local parser returns `54001` while parsing 99 and 100 levels; the Prost
parser accepts those parse-only cases, but cannot execute them on this
worker. In release, the Prost parser accepts parse-only depths 256 and 512;
the local parser refuses them earlier with `54001`.

The painted stack changes the call layout near a limit. At debug depth 64,
preparing nested `EXISTS` succeeds on each ordinary worker but the painted
worker rejects it. The measured Prost binary reported `42601` for that
painted-worker limit; a later commit maps the engine's exact stack error to
`54001`. The local branch reports `54001` already.

### Stack and peak Rust heap

All values below are bytes. A dash means the query did not succeed on main;
no resource-saving percentage is inferred from an error result.

| Workload | Profile | Main stack | Prost stack | Local stack | Main peak heap | Both fixes peak heap |
|---|---|---:|---:|---:|---:|---:|
| Parse scalar depth 15 | Release | 154,384 | 56,496 | 59,968 | 67,984 | 67,984 |
| Parse scalar depth 15 | Debug | 1,777,992 | 228,280 | 325,032 | 67,984 | 67,984 |
| Execute scalar depth 15 | Release | 160,368 | 132,008 | 132,008 | 84,218 | 84,159 |
| Execute scalar depth 15 | Debug | 1,794,248 | 424,984 | 424,984 | 84,218 | 84,159 |
| Prepare nested PREPARE depth 15 | Release | 168,272 | 139,912 | 139,912 | 149,947 | 82,752 |
| Prepare nested PREPARE depth 15 | Debug | 1,833,800 | 464,584 | 464,584 | 149,947 | 82,752 |
| Prepare EXISTS depth 16 | Release | 151,440 | 151,440 | 151,440 | 411,353 | 119,872 |
| Prepare EXISTS depth 16 | Debug | 1,298,440 | 517,544 | 517,544 | 411,353 | 119,872 |
| Execute scalar depth 64 | Release | — | 480,104 | 480,104 | — | 333,112 |
| Execute scalar depth 64 | Debug | — | 1,577,512 | 1,577,512 | — | 333,112 |
| Execute 512 UNION terms | Release | — | 211,632 | 220,288 | — | 2,141,294 |
| Execute 512 UNION terms | Debug | — | 1,001,333 | 1,001,333 | — | 2,141,294 |

On the 50 cases that succeed on main and the local branch, peak Rust heap
fell in 32 and stayed the same in 18 in both profiles. Stack use fell in
31 release cases and 49 debug cases; it stayed the same in the rest.
For CASE depth 18, main used 137,728 bytes of release stack and the local
branch used 61,024; their peak Rust heaps were 92,832 and 92,688 bytes.

On all 87 shared release successes and 81 shared debug successes, the Prost
and local branches requested exactly the same peak and cumulative Rust
allocation bytes. The local decoder used more stack in 27 shared release
cases, less in one, and the same in 59. It used more in nine shared debug
cases and the same in 72. For parse-only scalar depth 64, local stack use
was 232,448 versus 218,784 bytes in release and 1,299,544 versus 915,848
bytes in debug. Full execution at that depth used the same measured stack.

Release RSS was higher on the local branch in 83 of 87 shared successes,
by a median of 147,456 bytes. Debug RSS split 38 higher, 38 lower, and five
equal. RSS includes process startup and native memory, so these samples do
not isolate a decoder allocation.

### CPU time

Worker-thread CPU medians include the full named operation, in microseconds.

| Workload | Profile | Prost | Local |
|---|---|---:|---:|
| Parse scalar depth 64 | Release | 74.5 | 74.0 |
| Parse scalar depth 64 | Debug | 469.1 | 479.5 |
| Execute scalar depth 64 | Release | 500.0 | 500.0 |
| Execute scalar depth 64 | Debug | 4,703.9 | 4,704.7 |
| Prepare nested PREPARE depth 64 | Release | 1,062.5 | 1,081.8 |
| Prepare nested PREPARE depth 64 | Debug | 11,133.7 | 11,218.1 |
| Execute 512 UNION terms | Release | 9,040.3 | 9,003.9 |
| Execute 512 UNION terms | Debug | 55,482.8 | 55,394.5 |

Across shared successes, local CPU medians were higher in 56 of 87 release
cases and 48 of 81 debug cases; they were lower in 30 and 33, respectively.
The representative differences above are small relative to the whole
operation. The data does not show a clear CPU advantage for either decoder.

### Depth boundary and rejected input

A separate [debug boundary sweep](results/debug-depth-boundary.csv) used
the same 2 MiB binaries and a scalar `SELECT` without a cast. Binary search
found the last success and first error; each boundary was then repeated
seven times with the same result.

| Revision | Ordinary worker: last OK / first error | Painted worker: last OK / first error |
|---|---|---|
| Prost | 76 / 77 | 75 / 76 |
| Local | 69 / 70 | 68 / 69 |

The local branch therefore has less debug depth headroom beyond the required
64 levels. Its errors are `54001`. The measured Prost binary gave `42601`
for an engine stack-limit error at its boundary; the later error-mapping
fix changes that SQLSTATE to `54001`. These boundaries depend on the query,
build profile, worker layout, and host.

A separate policy diagnostic on the earlier `24f78b7c27` base aborted the
Prost branch on a 192 KiB worker while preparing a policy with four nested
scalar subqueries. The local branch's policy test passed on 192 and 240 KiB
workers, accepting the query or returning `54001`. This small-worker
diagnostic was not rerun on the `0b49c917fa` base; it is not part of the
2 MiB result counts above.

On the release error path at scalar depth 256, both fixes return `54001`.
The Prost branch used 1,116,674 bytes of peak Rust heap, 1,122,560 bytes
of stack, and 617.7 microseconds of CPU. The local branch refused the tree
earlier: 4,777 bytes of peak Rust heap, 165,312 bytes of stack, and 104.8
microseconds of CPU. This measures Rust allocations; the C parse step is
included in RSS and CPU. The local worker test also executes 512 UNION
terms, returns `54001` for 1,000 terms, and executes another statement.

## Where allocation growth remains

Before the binder change, `first_scalar_subqueries` cloned each remaining
scalar query tree to find equal subqueries in a clause. Each nesting level
then copied the levels below it. A controlled release run on the previous
vendored base, `24f78b7c27`, changed only that binder choice. The current
fixes use the same binder choice. The raw [medians](results/binder-release-medians.csv)
and [samples](results/binder-release-samples.csv.gz) preserve that run.

| Scalar execute depth | Before: peak Rust heap | After: peak Rust heap | Reduction | Before CPU | After CPU |
|---:|---:|---:|---:|---:|---:|
| 32 | 282,156 B | 168,408 B | 40.3% | 204.9 µs | 164.7 µs |
| 64 | 984,684 B | 333,112 B | 66.2% | 652.6 µs | 495.3 µs |
| 99 | 2,240,834 B | 456,851 B | 79.6% | 1,787.4 µs | 1,345.3 µs |

The before peaks grow close to the square of depth across these points.
The after peaks grow much more slowly. Both final approaches have the same
after peak values on the newer `0b49c917fa` base.

There is still superlinear cumulative allocation in long `UNION ALL`
preparation. The parser's Rust allocation traffic grows close to linearly;
the larger growth appears after parsing and is the same in both approaches.
These are release medians from the local branch; the Prost branch has the
same allocation and peak heap values.

| UNION terms | Parse allocation | Prepare allocation | Prepare peak heap | Prepare CPU |
|---:|---:|---:|---:|---:|
| 120 | 479,595 B | 4,185,732 B | 508,352 B | 735.8 µs |
| 256 | 1,034,755 B | 15,657,244 B | 1,070,592 B | 2,578.7 µs |
| 512 | 2,059,523 B | 54,170,652 B | 2,131,456 B | 8,930.8 µs |

The measurements locate this remaining allocation traffic in preparation.
They do not identify a specific function as its cause.

## Assessment

Both approaches solve TUR-11's depth-64 case on the fixed 2 MiB worker and
return controlled errors for excessive input. The local approach removes
the maintained Prost fork and confines decoder changes to the vendored
PostgreSQL parser. It uses the same Rust heap as the updated Prost approach
on every shared success, with similar CPU time. The Prost approach uses
less parser stack and supports about seven more scalar levels in this debug
worker test. If that extra depth headroom matters, retain the fork. If the
depth-64 requirement is the target, the local decoder is a viable replacement
without a larger stack or memory budget.
