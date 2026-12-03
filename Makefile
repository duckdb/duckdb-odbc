.PHONY: all configure debug release test test_debug test_release unittest format-fix format-check clippy isql_test pyodbc_test clean clean_all

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# The driver is built like a Rust C API extension, but it is a plain cdylib: no metadata footer, no LOAD entrypoint.
EXTENSION_NAME=duckdb_odbc
TARGET_DUCKDB_VERSION=v2.1.0

all: configure debug

include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/rust.Makefile

TARGET_INFO+=--package duckdb_odbc

# BUNDLED=1 compiles DuckDB into the driver; otherwise libduckdb is linked (see .cargo/config.toml).
CARGO_FEATURES=
ifneq ($(BUNDLED),)
	CARGO_FEATURES=--features bundled
	TARGET_INFO+=$(CARGO_FEATURES)
endif

configure: venv platform

# build/<profile>/libduckdb_odbc.so (duckdb_odbc.dll on Windows)
debug: build_extension_library_debug
release: build_extension_library_release

DEBUG_DRIVER=$(PROJ_DIR)$(EXTENSION_BUILD_PATH)/debug/$(EXTENSION_LIB_FILENAME)
RELEASE_DRIVER=$(PROJ_DIR)$(EXTENSION_BUILD_PATH)/release/$(EXTENSION_LIB_FILENAME)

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

pyodbc_test: check_configure
	$(PYTHON_VENV_BIN) -m pip install pyodbc
	PYTHON=$(PROJ_DIR)$(PYTHON_VENV_BIN) $(PROJ_DIR)test/run_pyodbc_tests.sh $(ISQL_DRIVER) $(ODBC_TEST_DIR)/pyodbc

format-fix:
	cargo fmt --all

format-check:
	cargo fmt --all -- --check

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

clean: clean_build clean_rust
clean_all: clean_configure clean
