.PHONY: all debug release test test_debug test_release unittest format-fix format-check clippy isql_test pyodbc_test clean

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Only used by pyodbc_test.
PYTHON_BIN?=python3

ifeq ($(OS),Windows_NT)
	DRIVER_FILENAME=duckdb_odbc.dll
else ifeq ($(shell uname -s),Darwin)
	DRIVER_FILENAME=libduckdb_odbc.dylib
else
	DRIVER_FILENAME=libduckdb_odbc.so
endif

CARGO_BUILD_FLAGS=--package duckdb_odbc
CARGO_OUTPUT_DIR=$(or $(CARGO_TARGET_DIR),target)

# RUST_TARGET cross-compiles the driver, for example RUST_TARGET=x86_64-apple-darwin.
ifneq ($(RUST_TARGET),)
	CARGO_BUILD_FLAGS+=--target $(RUST_TARGET)
	CARGO_OUTPUT_DIR:=$(CARGO_OUTPUT_DIR)/$(RUST_TARGET)
endif

# BUNDLED=1 compiles DuckDB into the driver; otherwise libduckdb is linked (see .cargo/config.toml).
CARGO_FEATURES=
ifneq ($(BUNDLED),)
	CARGO_FEATURES=--features bundled
	CARGO_BUILD_FLAGS+=$(CARGO_FEATURES)
endif

DEBUG_DRIVER=$(PROJ_DIR)build/debug/$(DRIVER_FILENAME)
RELEASE_DRIVER=$(PROJ_DIR)build/release/$(DRIVER_FILENAME)

all: debug

# build/<profile>/libduckdb_odbc.so (libduckdb_odbc.dylib on macOS, duckdb_odbc.dll on Windows)
debug:
	cargo build $(CARGO_BUILD_FLAGS)
	mkdir -p build/debug
	cp $(CARGO_OUTPUT_DIR)/debug/$(DRIVER_FILENAME) build/debug/

release:
	cargo build --release $(CARGO_BUILD_FLAGS)
	mkdir -p build/release
	cp $(CARGO_OUTPUT_DIR)/release/$(DRIVER_FILENAME) build/release/

test: test_debug
test_debug: debug unittest
	DUCKDB_ODBC_DRIVER=$(DEBUG_DRIVER) cargo test --no-fail-fast -p duckdb_odbc_tests
test_release: release unittest
	DUCKDB_ODBC_DRIVER=$(RELEASE_DRIVER) cargo test --release --no-fail-fast -p duckdb_odbc_tests

unittest:
	cargo test -p duckdb_odbc -p odbc-defs $(CARGO_FEATURES)

# isql and pyodbc through the unixODBC driver manager, with private odbc.ini / odbcinst.ini files.
ODBC_TEST_DIR=$(PROJ_DIR)build/odbc_test
ISQL_DRIVER?=$(DEBUG_DRIVER)

isql_test:
	$(PROJ_DIR)test/run_isql_tests.sh $(ISQL_DRIVER) $(ODBC_TEST_DIR)/isql

PYODBC_VENV=$(ODBC_TEST_DIR)/venv

pyodbc_test:
	$(PYTHON_BIN) -m venv $(PYODBC_VENV)
	$(PYODBC_VENV)/bin/python3 -m pip install pyodbc
	PYTHON=$(PYODBC_VENV)/bin/python3 $(PROJ_DIR)test/run_pyodbc_tests.sh $(ISQL_DRIVER) $(ODBC_TEST_DIR)/pyodbc

format-fix:
	cargo fmt --all

format-check:
	cargo fmt --all -- --check

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

clean:
	rm -rf build
	cargo clean
