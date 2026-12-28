# Turso SQL conformance test Makefile
#
# The .sqltest corpora live here; the sqltest runner crates live in
# testing/sqltest and testing/sqltest-sqlite. The targets that run all tests also run
# testing/shared-sqltests, the corpus for both the SQLite and the
# PostgreSQL frontends. All sqltest invocations run with this directory as
# the working directory so that relative @database paths in the corpora
# (e.g. database/integrity_*.db) resolve against sqlite/conformance/database.

# Paths
ROOT_DIR := $(shell cd ../.. && pwd)
SQLITE := $(ROOT_DIR)/.sqlite3/sqlite3
RUNNER_DIR := $(ROOT_DIR)/testing/sqltest-sqlite

# Use release mode in CI, debug mode locally
ifdef CI
    CARGO_PROFILE := --release
    TARGET_DIR := release
else
    CARGO_PROFILE :=
    TARGET_DIR := debug
endif

# A debug build of the runner is enough when the runner does not run Turso
# itself, as with the JavaScript backend. SQLTEST_RUNNER_DEBUG=1 selects
# it.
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
TURSODB := $(TARGET_ROOT)/$(TARGET_DIR)/tursodb
# `cargo run` finds the runner that it built, also when a setting such as
# CARGO_BUILD_TARGET changes the path. See PREBUILT below.
ifdef PREBUILT
    TEST_RUNNER := $(TARGET_ROOT)/$(RUNNER_TARGET_DIR)/sqltest
else
    TEST_RUNNER := cargo run --manifest-path $(RUNNER_DIR)/Cargo.toml --bin sqltest $(RUNNER_PROFILE)
endif

# Test corpora (relative to this directory)
SQLITE_TESTS := sqlite-sqltests
TURSO_TESTS := turso-sqltests
ISSUE_REPROS := issue-repros
SHARED_TESTS := ../../testing/shared-sqltests

.PHONY: all build build-tursodb build-runner check run test run-examples install-sqlite test-sqlite convert clean run-js build-js-bindings run-issue-repros issue-results

# Build everything
all: build

# Build both tursodb and test runner
build: build-tursodb build-runner

# CI builds in a separate step and sets PREBUILT=1. Then the run targets use
# the binaries as they are and do not call cargo again.
ifdef PREBUILT
build-tursodb build-runner build-js-bindings:
else
# Build tursodb CLI
build-tursodb:
	cd $(ROOT_DIR) && cargo build $(CARGO_PROFILE) --package turso_cli --features test_helper

# Build the test runner
build-runner:
	cd $(ROOT_DIR) && cargo build $(RUNNER_PROFILE) --package sqltest-sqlite

# Build JavaScript bindings (requires Node.js and yarn)
JS_DIR := $(ROOT_DIR)/bindings/javascript
build-js-bindings:
	cd $(JS_DIR) && yarn install && yarn workspace @tursodatabase/database-common build && yarn workspace @tursodatabase/database build:test-helper
endif

# Check syntax of all test files
check: build-runner
	$(TEST_RUNNER) check $(SQLITE_TESTS)
	$(TEST_RUNNER) check $(TURSO_TESTS)
	$(TEST_RUNNER) check $(SHARED_TESTS)
	$(TEST_RUNNER) check $(ISSUE_REPROS)

# MVCC mode flag (set MVCC=1 to enable)
ifdef MVCC
    MVCC_FLAG := --mvcc
else
    MVCC_FLAG :=
endif

# Backend selection (cli or rust)
BACKEND ?= cli

# Cross-check binary (set CROSS_CHECK_BINARY=path to enable)
ifdef CROSS_CHECK_BINARY
    CROSS_CHECK_FLAG := --cross-check-binary $(CROSS_CHECK_BINARY)
else
    CROSS_CHECK_FLAG :=
endif

# Run all tests with selected backend
run: build
	$(TEST_RUNNER) run $(SQLITE_TESTS) --timeout 600 --backend $(BACKEND) --binary $(TURSODB) $(MVCC_FLAG) $(CROSS_CHECK_FLAG)
	$(TEST_RUNNER) run $(TURSO_TESTS) $(SHARED_TESTS) --backend $(BACKEND) --binary $(TURSODB) $(MVCC_FLAG) $(CROSS_CHECK_FLAG)

# Run tests with CLI backend (spawns tursodb subprocess)
run-cli: build
	$(TEST_RUNNER) run $(SQLITE_TESTS) --timeout 600 --backend cli --binary $(TURSODB) $(MVCC_FLAG) $(CROSS_CHECK_FLAG) $(ARGS)
	$(TEST_RUNNER) run $(TURSO_TESTS) $(SHARED_TESTS) --backend cli --binary $(TURSODB) $(MVCC_FLAG) $(CROSS_CHECK_FLAG) $(ARGS)

# Run tests with Rust backend (native turso bindings)
run-rust: build-runner
	$(TEST_RUNNER) run $(SQLITE_TESTS) --backend rust $(MVCC_FLAG) $(ARGS)
	$(TEST_RUNNER) run $(TURSO_TESTS) $(SHARED_TESTS) --backend rust $(MVCC_FLAG) $(ARGS)

# Run tests with JavaScript backend (Node.js + @tursodatabase/database)
run-js: build-runner build-js-bindings
	$(TEST_RUNNER) run $(SQLITE_TESTS) --backend js $(MVCC_FLAG)
	$(TEST_RUNNER) run $(TURSO_TESTS) $(SHARED_TESTS) --backend js $(MVCC_FLAG)

# Run the reproducers of open issues. SQLite must give the expected answers.
# On Turso, a test passes while its issue reproduces, and fails when the issue
# is fixed. Each file runs in its own process, because a reproducer can crash
# or hang.
run-issue-repros: build-runner
	$(TEST_RUNNER) run $(ISSUE_REPROS) --backend sqlite $(ARGS)
	$(TEST_RUNNER) run $(ISSUE_REPROS) --backend rust --isolate --timeout 60 $(MVCC_FLAG) $(ARGS)

# Run the reproducers of open issues and the regression tests of fixed issues
# on Turso, and write the results as JSON to $(OUT). CI compares the results of
# a pull request with the results of main (see .github/workflows/issue-tests.yml).
# A failed test does not fail this target: the target fails only when the runner
# writes no results.
issue-results: build-runner
	$(if $(OUT),,$(error set OUT to the path of the JSON file))
	$(TEST_RUNNER) run $(ISSUE_REPROS) $(SQLITE_TESTS)/issues --backend rust --isolate --timeout 60 --output json $(ARGS) > $(OUT) || test -s $(OUT)

# Alias for run
test: run

# Run tests with filter
run-filter: build
	$(TEST_RUNNER) run $(SQLITE_TESTS) --binary $(TURSODB) --filter $(FILTER) $(MVCC_FLAG)

# Run a single test file: make run-one FILE=sqlite-sqltests/orderby/memory.sqltest
run-one: build
	$(TEST_RUNNER) run $(FILE) --binary $(TURSODB) $(MVCC_FLAG)

# Run only core tests
run-tests: build
	$(TEST_RUNNER) run $(SQLITE_TESTS) --binary $(TURSODB) $(MVCC_FLAG)

# Run only turso-specific tests
run-turso-tests: build
	$(TEST_RUNNER) run $(TURSO_TESTS) --binary $(TURSODB) $(MVCC_FLAG)

# Run example tests
run-examples: build
	$(TEST_RUNNER) run $(ROOT_DIR)/testing/sqltest/examples --binary $(TURSODB) $(MVCC_FLAG)

# Install SQLite binary
install-sqlite:
	$(ROOT_DIR)/scripts/install-sqlite3.sh

# Run tests against SQLite
test-sqlite: build-runner install-sqlite
	$(TEST_RUNNER) run $(SQLITE_TESTS) $(SHARED_TESTS) --timeout 600 --backend cli --binary $(SQLITE)

# Convert Tcl .test files to .sqltest format
# Usage: make convert                    - convert all .test files in ../testing to ./converted
#        make convert INPUT=path/to/file - convert specific file(s)
#        make convert OUTPUT=./out       - convert to custom output directory
INPUT ?= $(ROOT_DIR)/testing/system
OUTPUT ?= ./converted
convert: build-runner
	$(TEST_RUNNER) convert -o $(OUTPUT) $(INPUT)

# Convert with verbose output
convert-verbose: build-runner
	$(TEST_RUNNER) convert -v -o $(OUTPUT) $(INPUT)

# Clean build artifacts
clean:
	cargo clean --manifest-path $(RUNNER_DIR)/Cargo.toml
