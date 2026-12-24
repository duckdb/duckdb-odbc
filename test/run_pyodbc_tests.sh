#!/bin/bash
# Usage: run_pyodbc_tests.sh <path to libduckdb_odbc> <scratch directory>
# Runs test/pyodbc-test.py through unixODBC with private odbc.ini / odbcinst.ini files; $PYTHON picks the
# interpreter that has pyodbc installed.

set -e

BASE_DIR=$(cd "$(dirname "$0")" && pwd)
DRIVER_PATH=${1:?driver path required}
WORK_DIR=${2:?scratch directory required}

mkdir -p "$WORK_DIR"
cd "$WORK_DIR"

printf '[DuckDB Driver]\nDriver = %s\n' "$DRIVER_PATH" > odbcinst.ini
printf '[DuckDB]\nDriver = DuckDB Driver\nDatabase = :memory:\n' > odbc.ini
export ODBCSYSINI="$WORK_DIR" ODBCINSTINI=odbcinst.ini ODBCINI="$WORK_DIR/odbc.ini"

"${PYTHON:-python3}" "$BASE_DIR/pyodbc-test.py"
