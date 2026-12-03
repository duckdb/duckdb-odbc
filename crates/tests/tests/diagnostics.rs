use std::ptr::null_mut;

use duckdb_odbc_tests::*;

#[test]
fn test_sqlgetdiagrec_returns_diagnostic_record() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        // Allocate a statement handle
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // TEST 1: Execute a query that will fail and check the diagnostics
        let ret = SQLExecDirect(
            hstmt,
            convert_to_sqlchar("this is not a valid query").as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(
            ret, SQL_ERROR,
            "SQLExecDirect should have failed because the query is invalid"
        );

        // Get the diagnostics
        let mut first_state = String::new();
        let mut first_message = String::new();
        access_diagnostic(&mut first_state, &mut first_message, hstmt, SQL_HANDLE_STMT);

        // Get the diagnostics again to make sure they are the same
        let mut second_state = String::new();
        let mut second_message = String::new();
        access_diagnostic_wide(
            &mut second_state,
            &mut second_message,
            hstmt,
            SQL_HANDLE_STMT,
        );

        // SQLGetDiagRec does not change the state of the statement
        assert_eq!(first_state, second_state);
        assert_eq!(first_message, second_message);

        // TEST 2: Test a veeery long error message
        let long_string = format!("{}END", "x".repeat(1000));

        let ret = SQLExecDirect(
            hstmt,
            convert_to_sqlchar(&long_string).as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(
            ret, SQL_ERROR,
            "SQLExecDirect should have failed because the query is invalid and too long"
        );

        // Get the diagnostics
        let mut long_state = String::new();
        let mut long_message = String::new();
        access_diagnostic(&mut long_state, &mut long_message, hstmt, SQL_HANDLE_STMT);

        assert!(!long_message.is_empty());
        assert_eq!(long_state, "42000");

        // TEST 3: Test SQLEndTran without a transaction
        let ret = SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_ROLLBACK);
        assert_eq!(
            ret, SQL_ERROR,
            "SQLEndTran should have failed because there is no transaction"
        );

        // Get the diagnostics
        let mut first_endtran_state = String::new();
        let mut first_endtran_message = String::new();
        access_diagnostic(
            &mut first_endtran_state,
            &mut first_endtran_message,
            dbc,
            SQL_HANDLE_DBC,
        );

        // Get the diagnostics again to make sure they are the same
        let mut second_endtran_state = String::new();
        let mut second_endtran_message = String::new();
        access_diagnostic(
            &mut second_endtran_state,
            &mut second_endtran_message,
            dbc,
            SQL_HANDLE_DBC,
        );

        // SQLGetDiagRec does not change the state of the connection
        assert_eq!(first_endtran_state, second_endtran_state);
        assert_eq!(first_endtran_message, second_endtran_message);

        // TextLengthPtr is set to the actual length when MessageText is NULL
        let mut text_length: SQLSMALLINT = 0;
        let ret = SQLGetDiagRec(
            SQL_HANDLE_DBC,
            dbc,
            1,
            null_mut(),
            null_mut(),
            null_mut(),
            0,
            &mut text_length,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        assert_eq!(first_endtran_message.len(), text_length as usize);

        // Free the statement handle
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

#[test]
fn test_sqlgetdiagrec_with_a_truncated_message() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        // Allocate a statement handle
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // The binder error lists all candidate functions, so the message is longer than SQL_MAX_MESSAGE_LENGTH
        let ret = SQLExecDirect(
            hstmt,
            convert_to_sqlchar("SELECT DATE '1993-08-14' * 3").as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(
            ret, SQL_ERROR,
            "SQLExecDirect should have failed because there is no matching function"
        );

        // Driver managers read the record with a fixed size buffer first, and read the same record again with a
        // larger buffer when the message is truncated. Reading a record must not create new records.
        let mut sqlstate = [0 as SQLCHAR; 6];
        let mut native_error: SQLINTEGER = 0;
        let mut text_length: SQLSMALLINT = 0;
        let mut small_buf = vec![0 as SQLCHAR; SQL_MAX_MESSAGE_LENGTH + 1];
        let ret = SQLGetDiagRec(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            sqlstate.as_mut_ptr(),
            &mut native_error,
            small_buf.as_mut_ptr(),
            small_buf.len() as SQLSMALLINT,
            &mut text_length,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        assert!(text_length as usize > SQL_MAX_MESSAGE_LENGTH);
        let truncated_message = convert_to_string(&small_buf);
        assert_eq!(truncated_message.len(), SQL_MAX_MESSAGE_LENGTH);

        let mut full_buf = vec![0 as SQLCHAR; text_length as usize + 1];
        let mut full_length: SQLSMALLINT = 0;
        let ret = SQLGetDiagRec(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            sqlstate.as_mut_ptr(),
            &mut native_error,
            full_buf.as_mut_ptr(),
            full_buf.len() as SQLSMALLINT,
            &mut full_length,
        );
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(full_length, text_length);
        let full_message = convert_to_string(&full_buf);
        assert_eq!(full_message.len(), text_length as usize);
        assert!(full_message.starts_with(&truncated_message));
        assert!(full_message.contains("No function matches"));
        assert_eq!(convert_to_string(&sqlstate), "42000");

        let ret = SQLGetDiagRec(
            SQL_HANDLE_STMT,
            hstmt,
            2,
            sqlstate.as_mut_ptr(),
            &mut native_error,
            full_buf.as_mut_ptr(),
            full_buf.len() as SQLSMALLINT,
            &mut full_length,
        );
        assert_eq!(ret, SQL_NO_DATA);

        // The wide char version reports the length in characters
        let mut sqlstate_w = vec![0 as SQLWCHAR; 6];
        let mut small_buf_w = vec![0 as SQLWCHAR; SQL_MAX_MESSAGE_LENGTH + 1];
        let mut text_length_w: SQLSMALLINT = 0;
        let ret = SQLGetDiagRecW(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            sqlstate_w.as_mut_ptr(),
            &mut native_error,
            small_buf_w.as_mut_ptr(),
            small_buf_w.len() as SQLSMALLINT,
            &mut text_length_w,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        assert_eq!(text_length_w, text_length);
        assert_eq!(convert_to_string(&small_buf_w), truncated_message);

        let mut full_buf_w = vec![0 as SQLWCHAR; text_length_w as usize + 1];
        let ret = SQLGetDiagRecW(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            sqlstate_w.as_mut_ptr(),
            &mut native_error,
            full_buf_w.as_mut_ptr(),
            full_buf_w.len() as SQLSMALLINT,
            &mut text_length_w,
        );
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(convert_to_string(&full_buf_w), full_message);

        let ret = SQLGetDiagRecW(
            SQL_HANDLE_STMT,
            hstmt,
            2,
            sqlstate_w.as_mut_ptr(),
            &mut native_error,
            full_buf_w.as_mut_ptr(),
            full_buf_w.len() as SQLSMALLINT,
            &mut text_length_w,
        );
        assert_eq!(ret, SQL_NO_DATA);

        // SQLGetDiagField returns the whole message on every call as well
        let mut field_length: SQLSMALLINT = 0;
        let ret = SQLGetDiagField(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            SQL_DIAG_MESSAGE_TEXT,
            small_buf.as_mut_ptr().cast(),
            small_buf.len() as SQLSMALLINT,
            &mut field_length,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        assert_eq!(field_length, text_length);
        assert_eq!(convert_to_string(&small_buf), truncated_message);

        let ret = SQLGetDiagField(
            SQL_HANDLE_STMT,
            hstmt,
            1,
            SQL_DIAG_MESSAGE_TEXT,
            full_buf.as_mut_ptr().cast(),
            full_buf.len() as SQLSMALLINT,
            &mut field_length,
        );
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(convert_to_string(&full_buf), full_message);

        // Reading the record did not add any records
        let mut diag_number: SQLINTEGER = 0;
        execute_and_check!(
            "SQLGetDiagField (SQL_DIAG_NUMBER)",
            hstmt,
            SQLGetDiagField,
            SQL_HANDLE_STMT,
            hstmt,
            0,
            SQL_DIAG_NUMBER,
            (&raw mut diag_number).cast(),
            0,
            null_mut()
        );
        assert_eq!(diag_number, 1);

        // Free the statement handle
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
