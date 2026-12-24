use std::collections::BTreeMap;

use duckdb_odbc_tests::*;

use crate::utils::*;

#[test]
fn test_sqlcolattribute_for_a_query_that_returns_an_int() {
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);
    // run a simple query with ints to get a result set
    exec_sql(hstmt, "SELECT 1 AS a, 2 AS b");
    let expected_int = BTreeMap::from([
        (SQL_DESC_CASE_SENSITIVE, ExpectedResult::int(SQL_FALSE)),
        (SQL_DESC_CATALOG_NAME, ExpectedResult::string("system")),
        (SQL_DESC_CONCISE_TYPE, ExpectedResult::int(SQL_INTEGER)),
        (SQL_DESC_COUNT, ExpectedResult::int(2)),
        (SQL_DESC_DISPLAY_SIZE, ExpectedResult::int(11)),
        (SQL_DESC_FIXED_PREC_SCALE, ExpectedResult::int(SQL_FALSE)),
        (SQL_DESC_LENGTH, ExpectedResult::int(10)),
        (SQL_DESC_LITERAL_PREFIX, ExpectedResult::string("NULL")),
        (SQL_DESC_LITERAL_SUFFIX, ExpectedResult::string("NULL")),
        (SQL_DESC_LOCAL_TYPE_NAME, ExpectedResult::string("")),
        (SQL_DESC_NULLABLE, ExpectedResult::int(SQL_NULLABLE)),
        (SQL_DESC_NUM_PREC_RADIX, ExpectedResult::int(2)),
        (SQL_DESC_PRECISION, ExpectedResult::int(10)),
        (SQL_COLUMN_SCALE as SQLSMALLINT, ExpectedResult::int(0)),
        (SQL_DESC_SCALE, ExpectedResult::int(0)),
        (SQL_DESC_SCHEMA_NAME, ExpectedResult::string("")),
        (SQL_DESC_SEARCHABLE, ExpectedResult::int(SQL_PRED_BASIC)),
        (SQL_DESC_TYPE, ExpectedResult::int(SQL_INTEGER)),
        (SQL_DESC_UNNAMED, ExpectedResult::int(SQL_NAMED)),
        (SQL_DESC_UNSIGNED, ExpectedResult::int(SQL_FALSE)),
        (SQL_DESC_UPDATABLE, ExpectedResult::int(SQL_ATTR_READONLY)),
    ]);
    test_all_fields(hstmt, &expected_int);

    close_and_free_statement(hstmt);

    disconnect_from_database(env, dbc);
}
