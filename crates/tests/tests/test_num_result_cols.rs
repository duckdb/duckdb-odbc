use duckdb_odbc_tests::*;

fn connect_and_allocate_statement() -> (SQLHANDLE, SQLHANDLE, SQLHSTMT) {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);
    (env, dbc, hstmt)
}

fn free_statement_and_disconnect(env: SQLHANDLE, dbc: SQLHANDLE, hstmt: SQLHSTMT) {
    close_and_free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_explain_output() {
    let (env, dbc, hstmt) = connect_and_allocate_statement();

    unsafe {
        exec_sql(hstmt, "EXPLAIN SELECT 42");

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
        exec_sql(
            hstmt,
            "CREATE MACRO hello() AS TABLE SELECT 'Hello' AS column1, 'World' AS column2",
        );
        exec_sql(hstmt, "CALL hello()");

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
        exec_sql(
            hstmt,
            "PREPARE p AS SELECT 'Hello' AS column1, 'World' AS column2",
        );
        exec_sql(hstmt, "EXECUTE p");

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
        exec_sql(hstmt, "SELECT 1 AS a, 2 AS b, 3 AS c");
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
        close_cursor(hstmt);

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

        free_statement(hstmt);
    }
    disconnect_from_database(env, dbc);
}
