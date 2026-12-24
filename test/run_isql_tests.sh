#!/bin/bash
# Usage: run_isql_tests.sh <path to libduckdb_odbc> <scratch directory>
# Runs test/isql-test.py through unixODBC's isql with private odbc.ini / odbcinst.ini files.

set -e

BASE_DIR=$(cd "$(dirname "$0")" && pwd)
DRIVER_PATH=${1:?driver path required}
WORK_DIR=${2:?scratch directory required}

mkdir -p "$WORK_DIR"
cd "$WORK_DIR"
rm -f test.db

printf '[DuckDB Driver]\nDriver = %s\n' "$DRIVER_PATH" > odbcinst.ini
printf '[DuckDB]\nDriver = DuckDB Driver\nDatabase = test.db\n' > odbc.ini
export ODBCSYSINI="$WORK_DIR" ODBCINSTINI=odbcinst.ini ODBCINI="$WORK_DIR/odbc.ini"

python3 "$BASE_DIR/isql-test.py" isql

# again with isql's -e option (SQLExecDirect instead of SQLPrepare + SQLExecute)
rm -f test.db
python3 "$BASE_DIR/isql-test.py" isql -e
