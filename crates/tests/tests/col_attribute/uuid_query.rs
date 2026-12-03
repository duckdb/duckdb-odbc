use std::collections::BTreeMap;

use duckdb_odbc_tests::*;

use crate::utils::*;

#[test]
fn test_sqlcolattribute_for_a_query_that_returns_a_uuid() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // run a simple query with uuids to get a result set
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT gen_random_uuid() AS a, uuid() AS b").as_mut_ptr(),
            SQL_NTS
        );
        let expected_chars = BTreeMap::from([
            (SQL_DESC_CASE_SENSITIVE, ExpectedResult::int(SQL_TRUE)),
            (SQL_DESC_CATALOG_NAME, ExpectedResult::string("system")),
            (SQL_DESC_CONCISE_TYPE, ExpectedResult::int(SQL_VARCHAR)),
            (SQL_DESC_COUNT, ExpectedResult::int(2)),
            (SQL_DESC_DISPLAY_SIZE, ExpectedResult::int(0)),
            (SQL_DESC_FIXED_PREC_SCALE, ExpectedResult::int(SQL_FALSE)),
            (SQL_DESC_LENGTH, ExpectedResult::int(SQLINTEGER::MAX)),
            (SQL_DESC_LITERAL_PREFIX, ExpectedResult::string("''''")),
            (SQL_DESC_LITERAL_SUFFIX, ExpectedResult::string("''''")),
            (SQL_DESC_LOCAL_TYPE_NAME, ExpectedResult::string("")),
            (SQL_DESC_NULLABLE, ExpectedResult::int(SQL_NULLABLE)),
            (SQL_DESC_NUM_PREC_RADIX, ExpectedResult::int(0)),
            (SQL_DESC_PRECISION, ExpectedResult::int(-1)),
            (
                SQL_COLUMN_SCALE as SQLSMALLINT,
                ExpectedResult::int(SQL_NO_TOTAL),
            ),
            (SQL_DESC_SCALE, ExpectedResult::int(SQL_NO_TOTAL)),
            (SQL_DESC_SCHEMA_NAME, ExpectedResult::string("")),
            (
                SQL_DESC_SEARCHABLE,
                ExpectedResult::int(SQL_ALL_EXCEPT_LIKE),
            ),
            (SQL_DESC_TYPE, ExpectedResult::int(SQL_VARCHAR)),
            (SQL_DESC_UNNAMED, ExpectedResult::int(SQL_NAMED)),
            (SQL_DESC_UNSIGNED, ExpectedResult::int(SQL_TRUE)),
            (SQL_DESC_UPDATABLE, ExpectedResult::int(SQL_ATTR_READONLY)),
        ]);
        test_all_fields(hstmt, &expected_chars);

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    disconnect_from_database(env, dbc);
}
