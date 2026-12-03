use duckdb_odbc_tests::*;

fn connect_and_allocate_statement() -> (SQLHANDLE, SQLHANDLE, SQLHSTMT) {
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
    }
    (env, dbc, hstmt)
}

fn free_statement_and_disconnect(env: SQLHANDLE, dbc: SQLHANDLE, hstmt: SQLHSTMT) {
    unsafe {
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
fn test_explain_output() {
    let (env, dbc, hstmt) = connect_and_allocate_statement();

    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("EXPLAIN SELECT 42").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        let mut cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut cols
        );
        assert_eq!(cols, 2);
        data_check(hstmt, 1, "physical_plan");
    }

    free_statement_and_disconnect(env, dbc, hstmt);
}

#[test]
fn test_call_output() {
    let (env, dbc, hstmt) = connect_and_allocate_statement();

    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "CREATE MACRO hello() AS TABLE SELECT 'Hello' AS column1, 'World' AS column2"
            )
            .as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CALL hello()").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        let mut cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut cols
        );
        assert_eq!(cols, 2);
        data_check(hstmt, 1, "Hello");
        data_check(hstmt, 2, "World");
    }

    free_statement_and_disconnect(env, dbc, hstmt);
}

#[test]
fn test_execute_output() {
    let (env, dbc, hstmt) = connect_and_allocate_statement();

    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("PREPARE p AS SELECT 'Hello' AS column1, 'World' AS column2")
                .as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("EXECUTE p").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        let mut cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut cols
        );
        assert_eq!(cols, 2);
        data_check(hstmt, 1, "Hello");
        data_check(hstmt, 2, "World");
    }

    free_statement_and_disconnect(env, dbc, hstmt);
}

#[test]
fn test_the_result_columns_after_a_failed_sqlexecdirect() {
    let (env, dbc, hstmt) = connect_and_allocate_statement();

    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT 1 AS a, 2 AS b, 3 AS c").as_mut_ptr(),
            SQL_NTS
        );
        let mut cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut cols
        );
        assert_eq!(cols, 3);
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);

        // a column past the last one
        let mut value: SQLINTEGER = 0;
        let mut indicator: SQLLEN = 0;
        assert_eq!(
            SQLGetData(
                hstmt,
                5,
                SQL_C_SLONG,
                (&raw mut value).cast(),
                size_of_val(&value) as SQLLEN,
                &mut indicator
            ),
            SQL_ERROR
        );
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "07009");
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );

        // fails when it is executed: it has no result columns, rather than those of the previous statement
        assert_eq!(
            SQLExecDirect(
                hstmt,
                convert_to_sqlchar("SELECT * FROM table_that_does_not_exist").as_mut_ptr(),
                SQL_NTS
            ),
            SQL_ERROR
        );
        cols = -1;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut cols
        );
        assert_eq!(cols, 0);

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
