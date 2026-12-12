# Nested PostgreSQL queries on arm64 macOS

I ran [the resource probe](README.md) with Rust 1.88.0, the workspace release
profile and a 2 MiB worker. The three builds were main at `66a4f01b61`,
PR #13493 at `98eea5c3f2`, and PR #13674 at `938f3e576a`. The last build
includes that revision of main. The results below are medians of seven
samples per case. Each of the 99 cases ran in separate processes for heap
and stack measurement. All byte counts below use bytes, including stack.

```sh
python3 postgres/tests/nesting-resources/run.py 66a4f01b61 98eea5c3f2 938f3e576a \
  --samples 7 --output target/nesting-results
```

## Queries that ran on main and #13674

| Operation | Depth | Main stack | #13674 stack | Main peak Rust heap | #13674 peak Rust heap |
|---|---:|---:|---:|---:|---:|
| Execute SELECT 1 | 0 | 23,296 | 21,744 | 6,889 | 6,889 |
| Parse scalar SELECT | 15 | 144,432 | 55,264 | 67,984 | 67,984 |
| Execute scalar SELECT | 15 | 155,056 | 112,048 | 122,328 | 122,328 |
| Prepare PREPARE | 15 | 162,624 | 119,952 | 188,057 | 122,969 |
| Prepare SELECT INTO | 15 | 153,696 | 114,768 | 124,031 | 124,031 |
| Prepare EXISTS | 16 | 138,496 | 141,920 | 412,076 | 165,089 |
| Prepare CASE | 18 | 135,120 | 62,304 | 98,890 | 98,746 |

Of the 55 non-control cases that succeeded on both, peak Rust heap fell
in 21 and stayed the same in 34. The peak was identical across all seven
runs of each case. The net Rust heap change after dropping the result was
zero in every sample. This excludes native allocations.

Stack use fell in 47 cases. It rose by 1,120 to 3,424 bytes in five EXISTS
cases and by 5,032 to 15,752 bytes in three embedded scalar cases. Main
could run the latter queries through its SQLite fallback. With an explicit
PostgreSQL cast, main failed at 16 and 64 levels and #13674 succeeded.
Excluding the four embedded scalar successes above depth 15 leaves 51
cases. Peak process RSS fell in 50 of those and rose by 16,384 bytes for
a 512-column SELECT. RSS varied across samples, including identical SQL.

The parser used 61.7% less stack at depth 15. Between depths 4 and 15 each
additional scalar level used 8,784 bytes on main and 3,232 bytes on #13674.
In the arm64 disassembly, the stack frame for protobuf Node::merge shrank
from 1,984 bytes to 96 bytes. One level calls several functions. Other
stages account for the smaller 27.7% reduction in full execution stack.

For CASE at depth 18 the large saving was in repeated work. Cumulative
allocation requests fell from 855,923,921 to 598,481 bytes. The peak fell
by only 144 bytes because most temporary allocations were short-lived.

## Scalar queries beyond main's decoder limit

Main returned 42601 for all these cases through PgConnection. A percentage
saving for successful work against that error would be misleading.

| Depth | #13674 result | Stack | Peak Rust heap | Peak process RSS |
|---:|---|---:|---:|---:|
| 16 | OK | 118,208 | 125,729 | 23,019,520 |
| 64 | OK | 413,888 | 1,004,517 | 24,903,680 |
| 99 | OK | 629,488 | 2,284,747 | 26,804,224 |
| 100 | 54001 | 341,072 | 432,800 | 23,658,496 |
| 256 | 54001 | 845,264 | 1,094,360 | 25,133,056 |
| 512 | 54001 | 1,672,656 | 2,184,408 | 27,459,584 |
| 1,000 | 54001 | 1,835,952 | 948,777 | 26,869,760 |
| 10,000 | 54001 | 23,328 | 180,072 | 23,658,496 |

Rejected inputs can cost more. At 512 levels main stopped at the decoder
limit with 36,649 bytes of peak Rust heap and 458,128 bytes of stack.
#13674 built the tree before translation refused it. At 1,000 levels
the decoder stopped near the stack reserve. At 10,000 levels the grammar
stopped before decoding. The stack size stayed fixed throughout.

For 64 nested EXISTS, #13493 and #13674 both succeeded. Removing subtree
copies reduced peak Rust heap from 8,815,228 to 949,426 bytes (89.2%).
Whole-process RSS fell from 34,652,160 to 25,460,736 bytes. This comparison
also includes intervening changes on main. For 64 scalar subqueries the
two PRs had the same execution heap peak of 1,004,517 bytes.

## Why scalar preparation still grows quickly

A separate dhat run on #13674 measured a 1,003,837-byte peak during
preparation at depth 64. Allocation stacks containing OneSelect::clone
accounted for 839,727 bytes live at the peak. The [binder](../../../core/translate/expr/binding.rs#L2339)
keeps a copy of each first scalar subquery to find a matching query later in
the clause. At each level the copy includes the whole remaining subtree.

In a disposable build I disabled the first_scalar_subqueries lookup and
insertion in bind_subquery. Five runs per depth gave these medians.

| Scalar depth | #13674 peak Rust heap | With lookup and insertion disabled |
|---:|---:|---:|
| 15 | 122,089 | 122,089 |
| 32 | 288,157 | 246,345 |
| 64 | 1,003,837 | 488,073 |
| 99 | 2,283,752 | 608,841 |

This experiment changes optimizer behavior. The branch keeps the lookup
because the [optimizer](../../../core/translate/optimizer/unnest.rs#L192)
uses it for repeated correlated aggregates. A follow-up could skip copying
when a clause contains only one scalar subquery. It would need tests for
duplicate correlated queries as well as the single-subquery case.
