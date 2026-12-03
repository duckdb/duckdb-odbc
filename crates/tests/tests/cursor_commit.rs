use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn allocate_statement(dbc: SQLHANDLE) -> SQLHSTMT {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );
    }
    hstmt
}

// Execute a query that generates a result set
fn simple_cursor_commit_test(dbc: SQLHANDLE) {
    // Allocate a statement handle
    let hstmt = allocate_statement(dbc);

    unsafe {
        execute_and_check!(
            "SQLSetStmtAttr",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_CURSOR_TYPE,
            convert_to_sqlpointer(SQL_CURSOR_STATIC),
            SQL_IS_UINTEGER
        );

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT g FROM generate_series(1,3) g(g)").as_mut_ptr(),
            SQL_NTS
        );

        let mut buf = [0 as SQLCHAR; 1024];
        let mut buf_len: SQLLEN = 0;
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_CHAR,
            (&raw mut buf).cast(),
            size_of_val(&buf) as SQLLEN,
            &raw mut buf_len
        );

        // Commit. This implicitly closes the cursor in the server.
        execute_and_check!(
            "SQLEndTran",
            hstmt,
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            SQL_COMMIT
        );

        for i in 1..4 {
            execute_and_check!(
                "SQLFetchScroll",
                hstmt,
                SQLFetchScroll,
                hstmt,
                SQL_FETCH_NEXT,
                0
            );
            assert_eq!(buf_len, 1);
            assert_eq!(convert_to_string(&buf), i.to_string());
        }

        let ret = SQLFetchScroll(hstmt, SQL_FETCH_NEXT, 0);
        assert_eq!(ret, SQL_NO_DATA);

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

fn prepared_cursor_commit_test(dbc: SQLHANDLE) {
    // Allocate a statement handle
    let hstmt = allocate_statement(dbc);

    unsafe {
        // Try to commit without an open query
        execute_and_check!(
            "SQLEndTran",
            hstmt,
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            SQL_COMMIT
        );

        // Prepare a statement
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::BOOL").as_mut_ptr(),
            SQL_NTS
        );

        // Commit with a prepared statement
        execute_and_check!(
            "SQLEndTran",
            hstmt,
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            SQL_COMMIT
        );

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

fn multiple_hstmt_test(dbc: SQLHANDLE) {
    // Allocate a statement handles
    let hstmt1 = allocate_statement(dbc);
    let hstmt2 = allocate_statement(dbc);

    unsafe {
        // Execute queries on both statement handles
        execute_and_check!(
            "SQLExecDirect",
            hstmt1,
            SQLExecDirect,
            hstmt1,
            convert_to_sqlchar("SELECT g FROM generate_series(1,3) g(g)").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLExecDirect",
            hstmt2,
            SQLExecDirect,
            hstmt2,
            convert_to_sqlchar("SELECT g FROM generate_series(1,3) g(g)").as_mut_ptr(),
            SQL_NTS
        );

        // Free first statement handle
        execute_and_check!(
            "SQLFreeStmt (HSTMT)",
            null_mut(),
            SQLFreeStmt,
            hstmt1,
            SQL_CLOSE
        );
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt1
        );

        // Commit test after the first handle is released
        execute_and_check!(
            "SQLEndTran",
            null_mut(),
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            SQL_COMMIT
        );

        let mut buf: SQLINTEGER = 0;
        let mut buf_len: SQLLEN = 0;

        execute_and_check!(
            "SQLBindCol",
            hstmt2,
            SQLBindCol,
            hstmt2,
            1,
            SQL_C_SLONG,
            (&raw mut buf).cast(),
            size_of_val(&buf) as SQLLEN,
            &raw mut buf_len
        );

        // Fetch from the second statement handle
        for i in 1..4 {
            execute_and_check!(
                "SQLFetchScroll",
                hstmt2,
                SQLFetchScroll,
                hstmt2,
                SQL_FETCH_NEXT,
                0
            );
            assert_eq!(buf_len, size_of_val(&buf) as SQLLEN);
            assert_eq!(buf, i);
        }

        let ret = SQLFetchScroll(hstmt2, SQL_FETCH_NEXT, 0);
        assert_eq!(ret, SQL_NO_DATA);

        // Free second statement handle
        execute_and_check!(
            "SQLFreeStmt (HSTMT)",
            null_mut(),
            SQLFreeStmt,
            hstmt2,
            SQL_CLOSE
        );
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt2
        );
    }
}

// These tests are related to cursor commit behavior. The cursor represents the result set of a query, and is closed
// when the transaction is committed.
#[test]
fn test_setting_cursor_attributes_and_closing_the_cursor() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        execute_and_check!(
            "SQLSetConnectAttr",
            null_mut(),
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_AUTOCOMMIT,
            convert_to_sqlpointer(SQL_AUTOCOMMIT_OFF),
            SQL_IS_INTEGER
        );
    }

    simple_cursor_commit_test(dbc);
    prepared_cursor_commit_test(dbc);
    multiple_hstmt_test(dbc);

    disconnect_from_database(env, dbc);
}
