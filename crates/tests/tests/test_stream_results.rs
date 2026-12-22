//! Streaming the results of the queries from DuckDB, the 'odbc_stream_results' connection option.

use std::ptr::null_mut;

use duckdb_odbc_tests::*;

const LARGE_ROW_COUNT: i64 = 20_000_000;
// About 8 TB of data, cannot be buffered in memory
const HUGE_QUERY: &str = "SELECT i FROM range(1000000000000) t(i)";
const STREAM: &str = "odbc_stream_results=true;";

#[track_caller]
fn connect(params: &str) -> (SQLHANDLE, SQLHANDLE) {
    driver_connect_to_database(&format!("DSN=duckdbmemory;{params}"))
}

#[track_caller]
fn alloc_stmt(dbc: SQLHANDLE) -> SQLHSTMT {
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

#[track_caller]
fn free_handle(handle_type: SQLSMALLINT, handle: SQLHANDLE) {
    unsafe {
        execute_and_check!(
            "SQLFreeHandle",
            null_mut(),
            SQLFreeHandle,
            handle_type,
            handle
        );
    }
}

#[track_caller]
fn close_cursor(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
}

#[track_caller]
fn bind_bigint(hstmt: SQLHSTMT, value: *mut SQLBIGINT) {
    unsafe {
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_SBIGINT,
            value.cast(),
            0,
            null_mut()
        );
    }
}

#[track_caller]
fn set_stmt_attr(hstmt: SQLHSTMT, attribute: SQLINTEGER, value: SQLPOINTER) {
    unsafe {
        execute_and_check!(
            "SQLSetStmtAttr",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            attribute,
            value,
            0
        );
    }
}

#[track_caller]
fn set_autocommit(dbc: SQLHANDLE, autocommit: SQLUINTEGER) {
    unsafe {
        execute_and_check!(
            "SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)",
            null_mut(),
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_AUTOCOMMIT,
            convert_to_sqlpointer(autocommit),
            SQL_IS_UINTEGER
        );
    }
}

#[track_caller]
fn end_tran(dbc: SQLHANDLE, completion_type: SQLSMALLINT) {
    unsafe {
        execute_and_check!(
            "SQLEndTran",
            null_mut(),
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            completion_type
        );
    }
}

#[track_caller]
fn fetch(hstmt: SQLHSTMT) {
    unsafe { execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt) };
}

#[track_caller]
fn fetch_scroll(hstmt: SQLHSTMT, orientation: SQLSMALLINT, offset: SQLLEN) {
    unsafe {
        execute_and_check!(
            "SQLFetchScroll",
            hstmt,
            SQLFetchScroll,
            hstmt,
            orientation,
            offset
        );
    }
}

#[track_caller]
fn get_bigint(hstmt: SQLHSTMT) -> i64 {
    let mut value: SQLBIGINT = -1;
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_SBIGINT,
            (&raw mut value).cast(),
            size_of_val(&value) as SQLLEN,
            null_mut()
        );
    }
    value
}

/// Executes the query and fetches the first column of its first row, closing the cursor after.
#[track_caller]
fn fetch_first_value(hstmt: SQLHSTMT, query: &str) -> i64 {
    exec_sql(hstmt, query);
    fetch(hstmt);
    let value = get_bigint(hstmt);
    close_cursor(hstmt);
    value
}

/// Fetches the rest of a result of consecutive numbers that starts at `expected`, returns the number after its last
/// one.
#[track_caller]
fn fetch_sequence(hstmt: SQLHSTMT, mut expected: i64, factor: i64) -> i64 {
    loop {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_NO_DATA {
            return expected;
        }
        odbc_check(ret, "SQLFetch", hstmt);
        assert_eq!(get_bigint(hstmt), expected * factor);
        expected += 1;
    }
}

#[track_caller]
fn fetch_rows(hstmt: SQLHSTMT, from: i64, to: i64, factor: i64) {
    for i in from..to {
        fetch(hstmt);
        assert_eq!(get_bigint(hstmt), i * factor);
    }
}

#[track_caller]
fn diagnostic(hstmt: SQLHSTMT) -> (String, String) {
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
    (state, message)
}

fn numbers_query(row_count: i64) -> String {
    format!("SELECT i FROM range({row_count}) t(i)")
}

#[test]
fn test_streaming_a_large_result_to_the_end() {
    const ARRAY_SIZE: usize = 1000;
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc);

    let mut values = vec![0 as SQLBIGINT; ARRAY_SIZE];
    let mut indicators = vec![0 as SQLLEN; ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;
    let rows_fetched_ptr = &raw mut rows_fetched;
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(ARRAY_SIZE as SQLULEN),
    );
    set_stmt_attr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, rows_fetched_ptr.cast());
    let values_ptr = values.as_mut_ptr();
    unsafe {
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_SBIGINT,
            values_ptr.cast(),
            0,
            indicators.as_mut_ptr()
        );
    }

    // the array size does not divide the chunk size, so the rowsets cross the chunk boundaries
    exec_sql(hstmt, &numbers_query(LARGE_ROW_COUNT));
    let mut expected = 0;
    loop {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_NO_DATA {
            break;
        }
        odbc_check(ret, "SQLFetch", hstmt);
        for i in 0..unsafe { *rows_fetched_ptr } {
            assert_eq!(unsafe { *values_ptr.add(i) }, expected);
            expected += 1;
        }
    }
    assert_eq!(expected, LARGE_ROW_COUNT);

    close_cursor(hstmt);
    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_streaming_the_head_of_a_huge_result() {
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc);
    let mut value: SQLBIGINT = -1;
    let value_ptr = &raw mut value;
    bind_bigint(hstmt, value_ptr);

    for _ in 0..2 {
        // only the fetched part of the result is computed
        exec_sql(hstmt, HUGE_QUERY);
        for i in 0..100_000 {
            fetch(hstmt);
            assert_eq!(unsafe { *value_ptr }, i);
        }
        // closing the cursor before reaching the end of the result aborts the query
        close_cursor(hstmt);
    }

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

// The error is raised only when the tail of the result is computed.
const FAILING_QUERY: &str = "SELECT CASE WHEN i < 10000000 THEN i ELSE error('end of stream') END FROM range(20000000) t(i)";

#[test]
fn test_streaming_is_enabled_by_default_and_lazy() {
    let (env, dbc) = connect("");
    let hstmt = alloc_stmt(dbc);

    exec_sql(hstmt, FAILING_QUERY);
    // the head of the result is available
    fetch(hstmt);
    data_check(hstmt, 1, "0");

    // the error is reported when fetching reaches the tail
    let ret = loop {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret != SQL_SUCCESS {
            break ret;
        }
    };
    assert_eq!(ret, SQL_ERROR);
    let (_, message) = diagnostic(hstmt);
    assert!(message.contains("end of stream"), "{message}");

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_streaming_can_be_disabled() {
    let (env, dbc) = connect("odbc_stream_results=false;");
    let hstmt = alloc_stmt(dbc);

    // the whole result is computed on execution
    let ret = unsafe {
        SQLExecDirect(
            hstmt,
            convert_to_sqlchar(FAILING_QUERY).as_mut_ptr(),
            SQL_NTS,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    let (_, message) = diagnostic(hstmt);
    assert!(message.contains("end of stream"), "{message}");

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_streaming_with_multiple_statements_on_the_same_connection() {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);
    let row_count = 100_000;

    exec_sql(hstmt1, &numbers_query(row_count));
    fetch_rows(hstmt1, 0, 10, 1);

    // the open stream of the first statement must not prevent running queries on the second one
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt2,
            SQLPrepare,
            hstmt2,
            convert_to_sqlchar(&format!("SELECT i * 2 FROM range({row_count}) t(i)")).as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLExecute", hstmt2, SQLExecute, hstmt2);
    }
    fetch_rows(hstmt2, 0, 10, 2);

    // both results can be read to the end
    assert_eq!(fetch_sequence(hstmt1, 10, 1), row_count);
    assert_eq!(fetch_sequence(hstmt2, 10, 2), row_count);

    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_invalid_odbc_stream_results_option_value() {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        assert_eq!(
            SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env),
            SQL_SUCCESS
        );
        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0
        );
        execute_and_check!(
            "SQLAllocHandle (DBC)",
            null_mut(),
            SQLAllocHandle,
            SQL_HANDLE_DBC,
            env,
            &mut dbc
        );
        let ret = SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar("DSN=duckdbmemory;odbc_stream_results=foo;").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_COMPLETE,
        );
        assert_eq!(ret, SQL_ERROR);
    }
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    assert_eq!(state, "HY024");
    assert!(message.contains("odbc_stream_results"), "{message}");

    free_handle(SQL_HANDLE_DBC, dbc);
    free_handle(SQL_HANDLE_ENV, env);
}

#[test]
fn test_results_around_the_read_ahead_size_are_fetched_to_the_end() {
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc);

    // the results of up to 2048 rows are read in full when executed, the larger ones are streamed
    for row_count in [
        0, 1, 2047, 2048, 2049, 4095, 4096, 4097, 6144, 10000, 122_880, 122_881,
    ] {
        exec_sql(hstmt, &numbers_query(row_count));
        assert_eq!(fetch_sequence(hstmt, 0, 1), row_count);
        // the end of the result is reported again
        assert_eq!(unsafe { SQLFetch(hstmt) }, SQL_NO_DATA);
        close_cursor(hstmt);
    }

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

// A query that writes, whose cursor is closed without fetching the end of the result: the statement is complete
// already, so that closing the cursor does not abort it, which in manual-commit mode would abort the transaction.
#[test]
fn test_a_small_result_is_complete_when_executed_in_auto_commit_mode() {
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "CREATE SEQUENCE seq");
    close_cursor(hstmt);

    assert_eq!(fetch_first_value(hstmt, "SELECT nextval('seq')"), 1);
    assert_eq!(
        fetch_first_value(hstmt, "SELECT nextval('seq') FROM range(2048)"),
        2
    );
    assert_eq!(fetch_first_value(hstmt, "SELECT nextval('seq')"), 2050);

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_a_small_result_is_complete_when_executed_in_manual_commit_mode() {
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "CREATE SEQUENCE seq");
    close_cursor(hstmt);

    set_autocommit(dbc, SQL_AUTOCOMMIT_OFF);
    exec_sql(hstmt, "CREATE TABLE written (i BIGINT)");
    exec_sql(hstmt, "INSERT INTO written VALUES (42)");
    assert_eq!(fetch_first_value(hstmt, "SELECT nextval('seq')"), 1);
    assert_eq!(
        fetch_first_value(hstmt, "SELECT nextval('seq') FROM range(2048)"),
        2
    );
    // the transaction is still usable and is committed with what it wrote before
    assert_eq!(fetch_first_value(hstmt, "SELECT nextval('seq')"), 2050);
    end_tran(dbc, SQL_COMMIT);
    assert_eq!(fetch_first_value(hstmt, "SELECT i FROM written"), 42);
    end_tran(dbc, SQL_ROLLBACK);
    assert_eq!(fetch_first_value(hstmt, "SELECT i FROM written"), 42);

    free_handle(SQL_HANDLE_STMT, hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_only_the_results_of_queries_are_streamed() {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);
    let count_query = "SELECT count(*) FROM inserted";
    exec_sql(hstmt1, "CREATE TABLE inserted (i BIGINT)");

    // a statement that writes is run to its end when executed, whether its result is fetched or not
    exec_sql(
        hstmt1,
        "INSERT INTO inserted SELECT i FROM range(100000) t(i) RETURNING i",
    );
    fetch_rows(hstmt1, 0, 10, 1);
    assert_eq!(fetch_first_value(hstmt2, count_query), 100_000);
    close_cursor(hstmt1);
    assert_eq!(fetch_first_value(hstmt2, count_query), 100_000);

    // its errors are reported by its execution
    let ret = unsafe {
        SQLExecDirect(
            hstmt1,
            convert_to_sqlchar(
                "INSERT INTO inserted SELECT CASE WHEN i < 50000 THEN i ELSE error('end of insert') END \
                 FROM range(100000) t(i) RETURNING i",
            )
            .as_mut_ptr(),
            SQL_NTS,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    let (_, message) = diagnostic(hstmt1);
    assert!(message.contains("end of insert"), "{message}");
    assert_eq!(fetch_first_value(hstmt2, count_query), 100_000);

    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    disconnect_from_database(env, dbc);
}

const TABLE_ROW_COUNT: i64 = 300_000;
const TABLE_QUERY: &str = "SELECT i FROM streamed ORDER BY i";

/// Runs `test` with a connection and two of its statements, on a database with a table of `TABLE_ROW_COUNT` numbers.
fn with_streamed_table(test: impl FnOnce(SQLHANDLE, SQLHSTMT, SQLHSTMT)) {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);
    exec_sql(
        hstmt1,
        &format!("CREATE TABLE streamed AS SELECT i FROM range({TABLE_ROW_COUNT}) t(i)"),
    );
    test(dbc, hstmt1, hstmt2);
    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_a_streamed_result_is_not_affected_by_writes_to_the_table() {
    with_streamed_table(|_, hstmt1, hstmt2| {
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        exec_sql(
            hstmt2,
            "INSERT INTO streamed SELECT i FROM range(1000000, 1001000) t(i)",
        );
        exec_sql(hstmt2, "DELETE FROM streamed WHERE i < 100000");
        exec_sql(
            hstmt2,
            "UPDATE streamed SET i = i + 5000000 WHERE i >= 200000",
        );
        // the result is the one of the table as it was when the query was executed
        assert_eq!(fetch_sequence(hstmt1, 5000, 1), TABLE_ROW_COUNT);
        assert_eq!(
            fetch_first_value(hstmt2, "SELECT count(*) FROM streamed"),
            TABLE_ROW_COUNT - 100_000 + 1000
        );
    });
}

#[test]
fn test_a_streamed_result_is_not_affected_by_catalog_functions_and_ddl() {
    with_streamed_table(|_, hstmt1, hstmt2| {
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        unsafe {
            execute_and_check!(
                "SQLTables",
                hstmt2,
                SQLTables,
                hstmt2,
                null_mut(),
                0,
                null_mut(),
                0,
                convert_to_sqlchar("streamed").as_mut_ptr(),
                SQL_NTS as SQLSMALLINT,
                null_mut(),
                0
            );
        }
        fetch(hstmt2);
        data_check(hstmt2, 3, "streamed");
        close_cursor(hstmt2);
        exec_sql(hstmt2, "DROP TABLE streamed");
        assert_eq!(fetch_sequence(hstmt1, 5000, 1), TABLE_ROW_COUNT);
    });
}

#[test]
fn test_a_streamed_result_is_preserved_over_the_end_of_the_transaction() {
    with_streamed_table(|dbc, hstmt1, hstmt2| {
        set_autocommit(dbc, SQL_AUTOCOMMIT_OFF);
        exec_sql(hstmt2, "DELETE FROM streamed WHERE i >= 250000");
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        // the cursor is preserved over the rollback, with the rows that the query read in its transaction
        end_tran(dbc, SQL_ROLLBACK);
        fetch_rows(hstmt1, 5000, 10000, 1);
        end_tran(dbc, SQL_COMMIT);
        assert_eq!(fetch_sequence(hstmt1, 10000, 1), 250_000);
        assert_eq!(
            fetch_first_value(hstmt2, "SELECT count(*) FROM streamed"),
            TABLE_ROW_COUNT
        );
    });
}

#[test]
fn test_a_streamed_result_is_preserved_over_the_change_of_the_commit_mode() {
    with_streamed_table(|dbc, hstmt1, _| {
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        set_autocommit(dbc, SQL_AUTOCOMMIT_OFF);
        fetch_rows(hstmt1, 5000, 10000, 1);
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        set_autocommit(dbc, SQL_AUTOCOMMIT_ON);
        assert_eq!(fetch_sequence(hstmt1, 5000, 1), TABLE_ROW_COUNT);
    });
}

#[test]
fn test_a_statement_is_executed_again_in_the_middle_of_its_streamed_result() {
    with_streamed_table(|_, hstmt1, hstmt2| {
        exec_sql(hstmt1, TABLE_QUERY);
        fetch_rows(hstmt1, 0, 5000, 1);
        // without closing the cursor: the result is replaced
        exec_sql(hstmt1, "SELECT i * 3 FROM streamed ORDER BY i");
        assert_eq!(fetch_sequence(hstmt1, 0, 3), TABLE_ROW_COUNT);
        close_cursor(hstmt1);

        let mut factor: SQLBIGINT = 0;
        let factor_ptr = &raw mut factor;
        let mut factor_ind = size_of::<SQLBIGINT>() as SQLLEN;
        unsafe {
            execute_and_check!(
                "SQLPrepare",
                hstmt1,
                SQLPrepare,
                hstmt1,
                convert_to_sqlchar("SELECT (i * ?::BIGINT)::BIGINT FROM streamed ORDER BY i")
                    .as_mut_ptr(),
                SQL_NTS
            );
            execute_and_check!(
                "SQLBindParameter",
                hstmt1,
                SQLBindParameter,
                hstmt1,
                1,
                SQL_PARAM_INPUT,
                SQL_C_SBIGINT,
                SQL_BIGINT,
                0,
                0,
                factor_ptr.cast(),
                size_of::<SQLBIGINT>() as SQLLEN,
                &mut factor_ind
            );
        }
        for value in 2..5 {
            unsafe {
                *factor_ptr = value;
                execute_and_check!("SQLExecute", hstmt1, SQLExecute, hstmt1);
            }
            fetch_rows(hstmt1, 0, 5000, value);
            // another statement in the middle of the result, that is closed before its end after
            assert_eq!(
                fetch_first_value(hstmt2, "SELECT count(*) FROM streamed"),
                TABLE_ROW_COUNT
            );
            fetch_rows(hstmt1, 5000, 10000, value);
            close_cursor(hstmt1);
        }
    });
}

#[test]
fn test_an_error_of_a_streamed_result_that_another_statement_reads_into_memory() {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);

    // DuckDB computes the result ahead of the rows that are fetched: the error is far enough not to be reached by the
    // execution of the query
    exec_sql(hstmt1, FAILING_QUERY);
    fetch_rows(hstmt1, 0, 10, 1);

    // the statement that needs the connection is not the one that fails
    assert_eq!(fetch_first_value(hstmt2, "SELECT 42"), 42);

    // the rows before the error are fetched, the error is reported in their place after them
    let mut expected = 10;
    let ret = loop {
        let ret = unsafe { SQLFetch(hstmt1) };
        if ret != SQL_SUCCESS {
            break ret;
        }
        assert_eq!(get_bigint(hstmt1), expected);
        expected += 1;
    };
    assert_eq!(ret, SQL_ERROR);
    assert!(expected > 10 && expected <= 10_000_000, "{expected}");
    let (_, message) = diagnostic(hstmt1);
    assert!(message.contains("end of stream"), "{message}");
    // the error is reported again, the result does not end silently
    assert_eq!(unsafe { SQLFetch(hstmt1) }, SQL_ERROR);

    // both statements are usable after
    close_cursor(hstmt1);
    assert_eq!(fetch_first_value(hstmt1, "SELECT 43"), 43);
    assert_eq!(fetch_first_value(hstmt2, "SELECT 44"), 44);

    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_scrolling_a_streamed_result() {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);
    let row_count = 100_000;
    set_stmt_attr(
        hstmt1,
        SQL_ATTR_CURSOR_TYPE,
        convert_to_sqlpointer(SQL_CURSOR_STATIC),
    );
    let mut value: SQLBIGINT = -1;
    let value_ptr = &raw mut value;
    let value = || unsafe { *value_ptr };
    bind_bigint(hstmt1, value_ptr);
    exec_sql(hstmt1, &numbers_query(row_count));

    // the rows are read from the stream as the cursor reaches them, and are kept to scroll back to
    fetch_scroll(hstmt1, SQL_FETCH_ABSOLUTE, 50001);
    assert_eq!(value(), 50000);
    fetch_scroll(hstmt1, SQL_FETCH_FIRST, 0);
    assert_eq!(value(), 0);
    fetch_scroll(hstmt1, SQL_FETCH_ABSOLUTE, 70001);
    assert_eq!(value(), 70000);
    // another statement reads the rest of the stream into memory
    assert_eq!(fetch_first_value(hstmt2, "SELECT 42"), 42);
    fetch_scroll(hstmt1, SQL_FETCH_PRIOR, 0);
    assert_eq!(value(), 69999);
    // the last row needs the whole result
    fetch_scroll(hstmt1, SQL_FETCH_ABSOLUTE, -1);
    assert_eq!(value(), row_count - 1);
    assert_eq!(
        unsafe { SQLFetchScroll(hstmt1, SQL_FETCH_NEXT, 0) },
        SQL_NO_DATA
    );
    fetch_scroll(hstmt1, SQL_FETCH_ABSOLUTE, 2);
    assert_eq!(value(), 1);

    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_freeing_and_canceling_the_handles_of_a_streamed_result() {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);

    // the statement is freed in the middle of its result: the connection is free for the other one
    exec_sql(hstmt1, HUGE_QUERY);
    fetch_rows(hstmt1, 0, 10, 1);
    free_handle(SQL_HANDLE_STMT, hstmt1);
    assert_eq!(fetch_first_value(hstmt2, "SELECT 42"), 42);

    // SQLCancel of a statement does not end the result that another one is streaming
    let hstmt1 = alloc_stmt(dbc);
    exec_sql(hstmt1, HUGE_QUERY);
    fetch_rows(hstmt1, 0, 10, 1);
    unsafe { execute_and_check!("SQLCancel", hstmt2, SQLCancel, hstmt2) };
    fetch_rows(hstmt1, 10, 100_000, 1);

    // SQLCancel of the statement itself ends the query of its result, also between two fetches: the rows that were
    // read from DuckDB already are fetched, the result ends with an error after them
    unsafe { execute_and_check!("SQLCancel", hstmt1, SQLCancel, hstmt1) };
    let mut rows_after_cancel = 0;
    let ret = loop {
        let ret = unsafe { SQLFetch(hstmt1) };
        if ret != SQL_SUCCESS {
            break ret;
        }
        rows_after_cancel += 1;
    };
    assert_eq!(ret, SQL_ERROR);
    assert!(rows_after_cancel < 100_000, "{rows_after_cancel}");
    assert_eq!(diagnostic(hstmt1).0, "HY008");
    assert_eq!(unsafe { SQLFetch(hstmt1) }, SQL_ERROR);
    // the connection is free: the canceled result is not read into memory for the next statement
    assert_eq!(fetch_first_value(hstmt2, "SELECT 42"), 42);
    // a result that was read in full is not affected by SQLCancel, neither is the next result of a canceled statement
    exec_sql(hstmt2, &numbers_query(1000));
    fetch_rows(hstmt2, 0, 10, 1);
    unsafe { execute_and_check!("SQLCancel", hstmt2, SQLCancel, hstmt2) };
    assert_eq!(fetch_sequence(hstmt2, 10, 1), 1000);
    exec_sql(hstmt1, HUGE_QUERY);
    fetch_rows(hstmt1, 0, 100_000, 1);

    // the connection is closed in the middle of the result, and its handles are freed after
    unsafe { execute_and_check!("SQLDisconnect", null_mut(), SQLDisconnect, dbc) };
    assert_eq!(unsafe { SQLFetch(hstmt1) }, SQL_ERROR);
    free_handle(SQL_HANDLE_STMT, hstmt1);
    free_handle(SQL_HANDLE_STMT, hstmt2);
    free_handle(SQL_HANDLE_DBC, dbc);
    free_handle(SQL_HANDLE_ENV, env);

    // the connection handle is freed without disconnecting, with a statement in the middle of its result
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc);
    exec_sql(hstmt1, HUGE_QUERY);
    fetch_rows(hstmt1, 0, 10, 1);
    free_handle(SQL_HANDLE_DBC, dbc);
    free_handle(SQL_HANDLE_ENV, env);
}
