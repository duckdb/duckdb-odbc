use duckdb_odbc_tests::*;

#[test]
fn test_alter_table_statement() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
    let types_map = initialize_type_column_size_map();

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

        // Create a table to test with
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE TABLE testtbl(t varchar(40))").as_mut_ptr(),
            SQL_NTS
        );

        // A simple query against the table, fetch column info
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM testtbl").as_mut_ptr(),
            SQL_NTS
        );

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

        execute_and_check!(
            "SQLExecDirect (ALTER TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("ALTER TABLE testtbl ALTER t SET DATA TYPE int").as_mut_ptr(),
            SQL_NTS
        );

        // Rerun the query to check if the metadata was updated
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM testtbl").as_mut_ptr(),
            SQL_NTS
        );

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

        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }

    disconnect_from_database(env, dbc);
}
