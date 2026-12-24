use duckdb_odbc_tests::*;

#[test]
fn test_alter_table_statement() {
    let types_map = initialize_type_column_size_map();

    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);
    unsafe {
        // Create a table to test with
        exec_sql(hstmt, "CREATE TABLE testtbl(t varchar(40))");

        // A simple query against the table, fetch column info
        exec_sql(hstmt, "SELECT * FROM testtbl");

        let mut num_cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut num_cols
        );
        assert_eq!(num_cols, 1);

        metadata_check(
            hstmt,
            num_cols as SQLUSMALLINT,
            "t",
            1,
            SQL_VARCHAR,
            types_map[&SQL_VARCHAR],
            0,
            SQL_NULLABLE_UNKNOWN,
        );

        exec_sql(hstmt, "ALTER TABLE testtbl ALTER t SET DATA TYPE int");

        // Rerun the query to check if the metadata was updated
        exec_sql(hstmt, "SELECT * FROM testtbl");

        let mut num_cols_updated: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut num_cols_updated
        );
        assert_eq!(num_cols_updated, 1);

        metadata_check(
            hstmt,
            num_cols_updated as SQLUSMALLINT,
            "t",
            1,
            SQL_INTEGER,
            types_map[&SQL_INTEGER],
            0,
            SQL_NULLABLE_UNKNOWN,
        );

        close_cursor(hstmt);
    }

    disconnect_from_database(env, dbc);
}
