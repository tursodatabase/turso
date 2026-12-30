#!/usr/bin/env python3
"""Measure the same SQL in isolated builds of multiple git revisions."""
import argparse
import csv
import os
import resource
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
METRICS = ("stack_bytes", "peak_rust_bytes", "allocated_bytes", "retained_bytes", "wall_ns", "cpu_ns", "rss_bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("refs", nargs="+", help="git revision or revision=prebuilt_binary")
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--profile", choices=("debug", "release"), default="release")
    parser.add_argument("--jobs", type=int, default=1, help="concurrent process pairs")
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("need at least one sample")
    if args.jobs < 1:
        parser.error("need at least one job")
    out = args.output.resolve()
    out.mkdir(parents=True)
    binaries = {}
    for ref in args.refs:
        name, _, binary = ref.partition("=")
        sha = subprocess.check_output(["git", "rev-parse", "--verify", name + "^{commit}"],
                                      text=True).strip()
        binaries[sha] = Path(binary).resolve() if binary else build(sha, out, args.profile)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    columns = ["revision", "phase", "shape", "depth", "state", *METRICS]
    # The unoptimized CASE workload on main takes over 15 seconds per process.
    timeout = 120 if args.profile == "debug" else 15
    with (ThreadPoolExecutor(args.jobs) as pool, (out / "samples.csv").open("w") as raw,
          (out / "medians.csv").open("w") as summary):
        samples = csv.writer(raw)
        medians = csv.writer(summary)
        samples.writerow([*columns, "sample"])
        medians.writerow(columns)
        for phase, shape, depth, sql in cases():
            groups = {sha: [] for sha in binaries}
            jobs = [(i, sha, pool.submit(measure, binary, phase, sql, timeout))
                    for i in range(args.samples) for sha, binary in binaries.items()]
            for i, sha, job in jobs:
                state, values = job.result()
                samples.writerow([sha, phase, shape, depth, state, *values, i])
                groups[sha].append((state, values))
            for sha, rows in groups.items():
                states = {state for state, _ in rows}
                if len(states) != 1:
                    # The raw samples retain each outcome. A median across
                    # different outcomes would mix incomparable work.
                    medians.writerow([sha, phase, shape, depth, ",".join(sorted(states)),
                                      *([""] * len(METRICS))])
                    continue
                metrics = zip(*(values for _, values in rows))
                medians.writerow([sha, phase, shape, depth, states.pop(),
                                  *(statistics.median(col) if col[0] != "" else "" for col in metrics)])
            raw.flush()
            summary.flush()


def build(sha, out, profile):
    # Use a private target directory. Two archives can share package versions
    # and timestamps even when their source differs.
    with tempfile.TemporaryDirectory() as tmp:
        tree = Path(tmp)
        with subprocess.Popen(["git", "archive", sha], stdout=subprocess.PIPE) as archive:
            subprocess.run(["tar", "-x", "-C", tmp], stdin=archive.stdout, check=True)
            if archive.wait():
                raise RuntimeError("git archive failed")
        frontend = tree / "postgres/frontend"
        probe = (HERE / "probe.rs").read_text()
        # The old PR has a struct dialect, while main has a unit dialect.
        if "pub struct PostgresDialect {" in (frontend / "catalog.rs").read_text():
            probe = probe.replace("turso_pg::PostgresDialect", "turso_pg::PostgresDialect::default()")
        (frontend / "nesting-resources.rs").write_text(probe)
        manifest = frontend / "Cargo.toml"
        cargo = manifest.read_text().replace("[dependencies]\n", '[dependencies]\nlibc = "0.2"\n')
        manifest.write_text(cargo + '\n[[bin]]\nname = "nesting-resources"\npath = "nesting-resources.rs"\n')
        # libc is already in Cargo.lock. Add only the probe's direct dependency.
        lock = tree / "Cargo.lock"
        prefix, rest = lock.read_text().split('name = "turso_pg"\n', 1)
        lock.write_text(prefix + 'name = "turso_pg"\n' +
                        rest.replace(' "hex",\n', ' "hex",\n "libc",\n', 1))
        cargo_profile = "dev" if profile == "debug" else "release"
        subprocess.run(["cargo", "build", "--locked", "--profile", cargo_profile, "-p", "turso_pg",
                        "--bin", "nesting-resources"], cwd=tree, check=True,
                       env={**os.environ, "CARGO_TARGET_DIR": str(tree / "target")})
        return Path(shutil.copy(tree / "target" / profile / "nesting-resources", out / sha))


def cases():
    yield "control", "empty", 0, ""
    for phase in ("parse", "prepare", "execute", "embedded"):
        for depth in (0, 1, 4, 8, 12, 15, 16, 32, 64, 99, 100, 256, 512, 1000, 10000):
            yield phase, "scalar", depth, "SELECT " + "(SELECT " * depth + "1" + ")" * depth
    # A cast prevents an embedded query from silently succeeding as SQLite.
    for depth in (8, 15, 16, 64, 100):
        yield "embedded", "cast", depth, "SELECT " + "(SELECT " * depth + "1::bigint" + ")" * depth
    for columns in (8, 64, 512):
        yield "prepare", "wide", columns, "SELECT " + ", ".join(map(str, range(columns)))
    for depth in (1, 4, 8, 12, 15, 16, 32, 64):
        scalar = "SELECT " + "(SELECT " * depth + "1" + ")" * depth
        yield "prepare", "exists", depth, "SELECT " + "EXISTS (SELECT FROM t WHERE " * depth + "true" + ")" * depth
        yield "prepare", "prepare", depth, "PREPARE p AS " + scalar
        yield "prepare", "into", depth, scalar + " AS x INTO c"
    for depth in (1, 4, 8, 12, 16, 18):
        yield "prepare", "case", depth, "SELECT " + "CASE WHEN true THEN " * depth + "1" + " ELSE 0 END" * depth
    for terms in (90, 120, 256, 512):
        sql = "SELECT count(*) FROM (" + " UNION ALL ".join(["SELECT 1"] * terms) + ") s"
        for phase in ("parse", "prepare", "execute"):
            yield phase, "union", terms, sql


def measure(binary, phase, sql, timeout=15):
    # A crash, a SQL error and a successful query are distinct observations.
    results = {}
    for mode in ("heap", "stack"):
        try:
            proc = subprocess.run([binary, mode, phase, sql], capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            return "timeout", [""] * len(METRICS)
        if proc.returncode < 0:
            print(binary.name, phase, mode, signal.Signals(-proc.returncode).name,
                  proc.stderr[:240], file=sys.stderr)
            return signal.Signals(-proc.returncode).name, [""] * len(METRICS)
        proc.check_returncode()
        state, *values = proc.stdout.split()
        results[mode] = state, list(map(int, values))
    heap_state, heap = results["heap"]
    stack_state, stack = results["stack"]
    # The watermarked stack run uses different stack pages. Near a depth
    # boundary it can return an error while the heap run succeeds. Record
    # both outcomes so the measurements do not imply that they agree.
    state = heap_state if heap_state == stack_state else f"heap={heap_state};stack={stack_state}"
    return state, [stack[0], *heap[1:]]


if __name__ == "__main__":
    main()
