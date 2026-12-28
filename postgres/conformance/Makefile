# Turso PostgreSQL conformance test Makefile
#
# The .sqltest corpora live here; the runner crates live in testing/sqltest and testing/sqltest-pg.
# The targets that run all tests also run testing/shared-sqltests, the corpus
# for both the SQLite and the PostgreSQL frontends.

# Paths
ROOT_DIR := $(shell cd ../.. && pwd)
RUNNER_DIR := $(ROOT_DIR)/testing/sqltest-pg

# Use release mode in CI, debug mode locally
ifdef CI
    CARGO_PROFILE := --release
    TARGET_DIR := release
    FUZZER_CARGO_PROFILE := --profile pg-dump-fuzzer
    FUZZER_TARGET_DIR := pg-dump-fuzzer
else
    CARGO_PROFILE :=
    TARGET_DIR := debug
    FUZZER_CARGO_PROFILE :=
    FUZZER_TARGET_DIR := debug
endif

# A debug build of the runner is enough when the runner does not run Turso
# itself, as against a PostgreSQL server. SQLTEST_RUNNER_DEBUG=1 selects it.
ifdef SQLTEST_RUNNER_DEBUG
    RUNNER_PROFILE :=
    RUNNER_TARGET_DIR := debug
else
    RUNNER_PROFILE := $(CARGO_PROFILE)
    RUNNER_TARGET_DIR := $(TARGET_DIR)
endif

# Ask Cargo for its target directory, because CARGO_TARGET_DIR,
# CARGO_BUILD_TARGET_DIR and the configuration files of Cargo can all set it.
# $(shell) does not get variables from the make command line, so pass them.
TARGET_ROOT := $(shell cd $(ROOT_DIR) && $(foreach v,CARGO_TARGET_DIR CARGO_BUILD_TARGET_DIR,$(if $($(v)),$(v)="$($(v))")) scripts/cargo-target-dir)
ifeq ($(TARGET_ROOT),)
    $(error scripts/cargo-target-dir printed no directory)
endif
# Cargo reads a relative directory from the current directory, which is not the
# same in all recipes. Give all of them the absolute path.
override CARGO_TARGET_DIR := $(TARGET_ROOT)
export CARGO_TARGET_DIR
TURSOPG := $(TARGET_ROOT)/$(TARGET_DIR)/tursopg
PGDUMP_FUZZER := $(TARGET_ROOT)/$(FUZZER_TARGET_DIR)/pg-dump-fuzzer
PGDUMP_PROFILE ?= compatible
FUZZ_ARGS ?= --cases 100
# `cargo run` finds the runner that it built, also when a setting such as
# CARGO_BUILD_TARGET changes the path. See PREBUILT below.
ifdef PREBUILT
    SQLTEST := $(TARGET_ROOT)/$(RUNNER_TARGET_DIR)/sqltest-pg
else
    SQLTEST := cargo run --manifest-path $(RUNNER_DIR)/Cargo.toml --bin sqltest-pg $(RUNNER_PROFILE)
endif

# Test corpora (relative to this directory)
PG_TESTS := pg-sqltests
ISSUE_REPROS := issue-repros
SHARED_TESTS := ../../testing/shared-sqltests

# Every target that reads pg-sqltests passes --compat-gaps, which turns on the
# gap lints (see the @compat-gap section of testing/sqltest/docs/dsl-spec.md).

# 2 * num_cpu (arbitrary multiplier)
POSTGRES_JOBS ?= $(shell expr 2 \* $$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2))

.PHONY: all build build-tursopg build-runner check run test run-one run-embedded run-one-embedded run-postgres run-one-postgres run-issue-repros issue-results gaps check-gap-removals run-sqlstate-fuzzer run-identifier-fuzzer test-pgdump test-pgdump-integration fuzz-pgdump build-dump-fuzzer run-upstream clean

# Build everything
all: build

# CI builds in a separate step and sets PREBUILT=1. Then the run targets use
# the binaries as they are and do not call cargo again.
ifdef PREBUILT
build build-tursopg build-runner:
else
# Build both tursopg and the sqltest runner. One cargo command builds
# turso_core once. Two commands build it two times, because the packages turn
# on different features of it. One command cannot build two profiles.
ifeq ($(RUNNER_PROFILE),$(CARGO_PROFILE))
build:
	cd $(ROOT_DIR) && cargo build $(CARGO_PROFILE) --package tursopg --package sqltest-pg
else
build: build-tursopg build-runner
endif

# Build the tursopg server binary
build-tursopg:
	cd $(ROOT_DIR) && cargo build $(CARGO_PROFILE) --package tursopg

# Build the sqltest runner
build-runner:
	cd $(ROOT_DIR) && cargo build $(RUNNER_PROFILE) --package sqltest-pg
endif

# Check syntax of all test files
check: build-runner
	$(SQLTEST) check $(PG_TESTS) $(SHARED_TESTS) $(ISSUE_REPROS) --compat-gaps

# Run all tests against a spawned tursopg server
run: build
	$(SQLTEST) run $(PG_TESTS) $(SHARED_TESTS) --timeout 600 --backend tursopg --binary $(TURSOPG) --compat-gaps

# Alias for run
test: run

# Run a single test file: make run-one FILE=pg-sqltests/select.sqltest
run-one: build
	$(SQLTEST) run $(FILE) --backend tursopg --binary $(TURSOPG) --compat-gaps

# Run all tests against turso_pg in the test runner process, without the
# pgwire server.
run-embedded: build-runner
	$(SQLTEST) run $(PG_TESTS) $(SHARED_TESTS) --timeout 600 --backend tursopg-embedded --compat-gaps

# Run a single test file against turso_pg without the pgwire server:
# make run-one-embedded FILE=pg-sqltests/select.sqltest
run-one-embedded: build-runner
	$(SQLTEST) run $(FILE) --backend tursopg-embedded --compat-gaps

# Run all tests against a real PostgreSQL server. Uses the server at PG_DSN,
# or starts a throwaway Docker container (see with-postgres.sh).
run-postgres: build-runner
	./with-postgres.sh sh -c '$(SQLTEST) run $(PG_TESTS) $(SHARED_TESTS) --jobs $(POSTGRES_JOBS) --backend postgres --postgres-dsn "$$PG_DSN" --compat-gaps'

# Run a single test file against a real PostgreSQL server:
# make run-one-postgres FILE=pg-sqltests/select.sqltest
run-one-postgres: build-runner
	./with-postgres.sh sh -c '$(SQLTEST) run $(FILE) --jobs $(POSTGRES_JOBS) --backend postgres --postgres-dsn "$$PG_DSN" --compat-gaps'

# Run the reproducers of open issues. PostgreSQL must give the expected
# answers. On tursopg, a test passes while its issue reproduces, and fails when
# the issue is fixed. Each file runs in its own process, because a reproducer
# can crash or hang.
run-issue-repros: build
	./with-postgres.sh sh -c '$(SQLTEST) run $(ISSUE_REPROS) --jobs $(POSTGRES_JOBS) --backend postgres --postgres-dsn "$$PG_DSN" --compat-gaps $(ARGS)'
	$(SQLTEST) run $(ISSUE_REPROS) --backend tursopg --binary $(TURSOPG) --isolate --timeout 60 --compat-gaps $(ARGS)

# Run the reproducers of open issues and the regression tests of fixed issues
# on tursopg, and write the results as JSON to $(OUT). This run needs no
# PostgreSQL server. CI compares the results of a pull request with the results
# of main (see .github/workflows/issue-tests.yml). A failed test does not fail
# this target: the target fails only when the runner writes no results.
issue-results: build
	$(if $(OUT),,$(error set OUT to the path of the JSON file))
	$(SQLTEST) run $(ISSUE_REPROS) $(PG_TESTS)/issues --backend tursopg --binary $(TURSOPG) --isolate --timeout 60 --compat-gaps --output json $(ARGS) > $(OUT) || test -s $(OUT)

# Print the counts of gap tests (known differences from PostgreSQL) as
# Markdown tables, without running the tests.
# CI appends the output to the job summary: make -s --no-print-directory gaps
gaps: build-runner
	@$(SQLTEST) gaps $(PG_TESTS) $(SHARED_TESTS)

# Fail when a gap test in the checkout at $(BASE) is gone from this one:
# deleted, renamed, or converted into a plain test with other SQL, setups or
# PostgreSQL answer. A fixed gap keeps its test and loses only @compat-gap and
# the expect @tursopg block; the test may move to another file. CI runs it on
# pull requests with BASE set to the target branch:
# make check-gap-removals BASE=/path/to/base/checkout
check-gap-removals: build-runner
	@test -n "$(BASE)" || { echo "set BASE to the checkout to compare with" >&2; exit 2; }
	$(SQLTEST) gap-removals --base $(BASE)/postgres/conformance/$(PG_TESTS) --head $(PG_TESTS)

# Differential SQLSTATE fuzzer: generates a random schema, data, and
# statements and compares every outcome's error code against a real
# PostgreSQL server. Prints its seed; rerun a failure with SEED=<n>, and
# set GEN_CASES=<n> for more statements.
run-sqlstate-fuzzer:
	./with-postgres.sh cargo test -p turso_pg_server --test sqlstate_differential -- --nocapture

# Differential identifier fuzzer: runs scripts that create, reference, rename
# and drop objects whose names differ only in case or quoting, and compares
# every outcome, the rows read back and the catalog with a real PostgreSQL
# server. Rerun a failure with SEED=<n>, and set GEN_CASES=<n> for more scripts.
run-identifier-fuzzer:
	./with-postgres.sh cargo test -p turso_pg_server --test identifier_differential -- --nocapture

build-dump-fuzzer:
	cd $(ROOT_DIR) && cargo build $(FUZZER_CARGO_PROFILE) --package turso_pg_dump_fuzzer

test-pgdump-integration: build-tursopg
	./with-postgres.sh sh -c 'cd $(ROOT_DIR) && TURSOPG_BINARY="$(TURSOPG)" cargo test $(FUZZER_CARGO_PROFILE) --package turso_pg_dump_fuzzer --test pg_dump -- --ignored'

test-pgdump: build-tursopg build-dump-fuzzer test-pgdump-integration
	cd $(ROOT_DIR) && cargo test $(FUZZER_CARGO_PROFILE) --package turso_pg_dump_fuzzer
	@for fixture in $(or $(FILE),$(wildcard pgdump/*.sql)); do \
		./with-postgres.sh "$(PGDUMP_FUZZER)" --binary "$(TURSOPG)" --output pgdump/results replay "$$fixture" || exit $$?; \
	done

fuzz-pgdump: build-tursopg build-dump-fuzzer
	./with-postgres.sh "$(PGDUMP_FUZZER)" --binary "$(TURSOPG)" --output pgdump/results --profile $(PGDUMP_PROFILE) fuzz $(FUZZ_ARGS)

# Run the upstream PostgreSQL regress corpus with pass/fail statuses.
# Exit 0 means every test matched its status in run.py's STATUS table;
# regressions in blessed tests or unblessed new passes fail the run.
run-upstream:
	./run.py

# Clean build artifacts
clean:
	cargo clean --manifest-path $(RUNNER_DIR)/Cargo.toml
