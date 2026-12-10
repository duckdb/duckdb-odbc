use duckdb_odbc_tests::*;

#[track_caller]
fn check_empty(hstmt: SQLHSTMT, expected_col_count: SQLSMALLINT) {
    unsafe {
        // Check columns
        let mut col_count: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut col_count
        );
        assert_eq!(col_count, expected_col_count);

        // Check that the result set is empty
        let ret = SQLFetch(hstmt);
        assert_eq!(ret, SQL_NO_DATA);
    }
}

// The following functions are stubs that should return empty result sets.
// * SQLPrimaryKeys and SQLPrimaryKeysW
// * SQLForeignKeys and SQLForeignKeysW
// * SQLProcedureColumns and SQLProcedureColumnsW
// * SQLProcedures and SQLProceduresW
// * SQLColumnPrivileges and SQLColumnPrivilegesW
// * SQLTablePrivileges and SQLTablePrivilegesW
// * SQLSpecialColumns and SQLSpecialColumnsW
// * SQLStatistics and SQLStatisticsW
#[test]
fn test_empty_stubs_should_return_empty_result() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);
    primary_keys(hstmt);
    foreign_keys(hstmt);
    procedure_columns(hstmt);
    procedures(hstmt);
    column_privileges(hstmt);
    table_privileges(hstmt);
    special_columns(hstmt);
    statistics(hstmt);

    // Free the statement handle
    close_and_free_statement(hstmt);

    // Disconnect from the database
    disconnect_from_database(env, dbc);
}

fn primary_keys(hstmt: SQLHSTMT) {
    unsafe {
        // SQLPrimaryKeys
        execute_and_check!(
            "SQLPrimaryKeys",
            hstmt,
            SQLPrimaryKeys,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 6);

        // SQLPrimaryKeysW
        execute_and_check!(
            "SQLPrimaryKeysW",
            hstmt,
            SQLPrimaryKeysW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 6);
    }
}

fn foreign_keys(hstmt: SQLHSTMT) {
    unsafe {
        // SQLForeignKeys
        execute_and_check!(
            "SQLForeignKeys",
            hstmt,
            SQLForeignKeys,
            hstmt,
            convert_to_sqlchar("PK_CAT").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("PK_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("PK_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("FK_CAT").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("FK_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("FK_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 14);

        // SQLForeignKeysW
        execute_and_check!(
            "SQLForeignKeysW",
            hstmt,
            SQLForeignKeysW,
            hstmt,
            convert_to_sqlwchar_nts("PK_CAT").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("PK_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("PK_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("FK_CAT").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("FK_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("FK_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 14);
    }
}

fn procedure_columns(hstmt: SQLHSTMT) {
    unsafe {
        // SQLProcedureColumns
        execute_and_check!(
            "SQLProcedureColumns",
            hstmt,
            SQLProcedureColumns,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_PROC").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 19);

        // SQLProcedureColumnsW
        execute_and_check!(
            "SQLProcedureColumnsW",
            hstmt,
            SQLProcedureColumnsW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_PROC").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 19);
    }
}

fn procedures(hstmt: SQLHSTMT) {
    unsafe {
        // SQLProcedures
        execute_and_check!(
            "SQLProcedures",
            hstmt,
            SQLProcedures,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_PROC").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 8);

        // SQLProceduresW
        execute_and_check!(
            "SQLProceduresW",
            hstmt,
            SQLProceduresW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_PROC").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 8);
    }
}

fn column_privileges(hstmt: SQLHSTMT) {
    unsafe {
        // SQLColumnPrivileges
        execute_and_check!(
            "SQLColumnPrivileges",
            hstmt,
            SQLColumnPrivileges,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 8);

        // SQLColumnPrivilegesW
        execute_and_check!(
            "SQLColumnPrivilegesW",
            hstmt,
            SQLColumnPrivilegesW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 8);
    }
}

fn table_privileges(hstmt: SQLHSTMT) {
    unsafe {
        // SQLTablePrivileges
        execute_and_check!(
            "SQLTablePrivileges",
            hstmt,
            SQLTablePrivileges,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 7);

        // SQLTablePrivilegesW
        execute_and_check!(
            "SQLTablePrivilegesW",
            hstmt,
            SQLTablePrivilegesW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        check_empty(hstmt, 7);
    }
}

fn special_columns(hstmt: SQLHSTMT) {
    unsafe {
        // SQLSpecialColumns
        execute_and_check!(
            "SQLSpecialColumns",
            hstmt,
            SQLSpecialColumns,
            hstmt,
            SQL_BEST_ROWID,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            SQL_SCOPE_SESSION,
            SQL_NO_NULLS as SQLUSMALLINT
        );
        check_empty(hstmt, 8);

        // SQLSpecialColumnsW
        execute_and_check!(
            "SQLSpecialColumnsW",
            hstmt,
            SQLSpecialColumnsW,
            hstmt,
            SQL_BEST_ROWID,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            SQL_SCOPE_SESSION,
            SQL_NO_NULLS as SQLUSMALLINT
        );
        check_empty(hstmt, 8);
    }
}

fn statistics(hstmt: SQLHSTMT) {
    unsafe {
        // SQLStatistics
        execute_and_check!(
            "SQLStatistics",
            hstmt,
            SQLStatistics,
            hstmt,
            convert_to_sqlchar("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            SQL_INDEX_UNIQUE,
            SQL_ENSURE
        );
        check_empty(hstmt, 13);

        // SQLStatisticsW
        execute_and_check!(
            "SQLStatisticsW",
            hstmt,
            SQLStatisticsW,
            hstmt,
            convert_to_sqlwchar_nts("MY_CATALOG").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_SCHEMA").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("MY_TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            SQL_INDEX_UNIQUE,
            SQL_ENSURE
        );
        check_empty(hstmt, 13);
    }
}

#[track_caller]
fn check_for_error_and_diagnostic_record(
    ret: SQLRETURN,
    handle: SQLHANDLE,
    handle_type: SQLSMALLINT,
) {
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = access_diagnostic(handle, handle_type);
    assert_eq!(state, "HYC00");
    assert!(message.contains("not implemented"), "{message}");
}

// The following functions are stubs that should return an error.
// * SQLNativeSql and SQLNativeSqlW
// * SQLBrowseConnect
// * SQLBulkOperations
// * SQLSetPos
#[test]
fn test_empty_stubs_should_return_error() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        {
            // SQLNativeSql
            let input_sql = "SELECT 1";
            let mut output_sql = [0 as SQLCHAR; 256];
            let mut output_len: SQLINTEGER = 0;

            let ret = SQLNativeSql(
                dbc,
                convert_to_sqlchar(input_sql).as_mut_ptr(),
                input_sql.len() as SQLINTEGER,
                output_sql.as_mut_ptr(),
                size_of_val(&output_sql) as SQLINTEGER,
                &mut output_len,
            );

            check_for_error_and_diagnostic_record(ret, dbc, SQL_HANDLE_DBC);
        }

        {
            // SQLNativeSqlW
            let input_sql = "SELECT 1";
            let mut output_sql = [0 as SQLWCHAR; 256];
            let mut output_len: SQLINTEGER = 0;

            let ret = SQLNativeSqlW(
                dbc,
                convert_to_sqlwchar_nts(input_sql).as_mut_ptr(),
                input_sql.len() as SQLINTEGER,
                output_sql.as_mut_ptr(),
                output_sql.len() as SQLINTEGER,
                &mut output_len,
            );

            check_for_error_and_diagnostic_record(ret, dbc, SQL_HANDLE_DBC);
        }

        {
            // SQLBrowseConnect
            let connect_str = "DRIVER={Dummy};";
            let mut output_conn = [0 as SQLCHAR; 256];
            let mut output_len: SQLSMALLINT = 0;

            let ret = SQLBrowseConnect(
                dbc,
                convert_to_sqlchar(connect_str).as_mut_ptr(),
                connect_str.len() as SQLSMALLINT,
                output_conn.as_mut_ptr(),
                size_of_val(&output_conn) as SQLSMALLINT,
                &mut output_len,
            );

            check_for_error_and_diagnostic_record(ret, dbc, SQL_HANDLE_DBC);
        }

        {
            // SQLBrowseConnectW
            let connect_str = "DRIVER={Dummy};";
            let mut output_conn = [0 as SQLWCHAR; 256];
            let mut output_len: SQLSMALLINT = 0;

            let ret = SQLBrowseConnectW(
                dbc,
                convert_to_sqlwchar_nts(connect_str).as_mut_ptr(),
                connect_str.len() as SQLSMALLINT,
                output_conn.as_mut_ptr(),
                output_conn.len() as SQLSMALLINT,
                &mut output_len,
            );
            check_for_error_and_diagnostic_record(ret, dbc, SQL_HANDLE_DBC);
        }

        // Allocate a statement handle
        let hstmt = alloc_statement(dbc);

        {
            // SQLBulkOperations
            let ret = SQLBulkOperations(hstmt, SQL_ADD);
            check_for_error_and_diagnostic_record(ret, hstmt, SQL_HANDLE_STMT);
        }

        {
            // SQLSetPos
            let ret = SQLSetPos(hstmt, 1, SQL_POSITION, SQL_LOCK_NO_CHANGE);
            check_for_error_and_diagnostic_record(ret, hstmt, SQL_HANDLE_STMT);
        }

        // Free the statement handle
        close_and_free_statement(hstmt);
    }

    disconnect_from_database(env, dbc);
}
