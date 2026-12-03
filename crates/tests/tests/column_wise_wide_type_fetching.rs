use duckdb_odbc_tests::*;

const ROW_ARRAY_SIZE: usize = 5;

fn set_rowset_attributes(
    hstmt: SQLHSTMT,
    row_array_size: usize,
    row_array_status: *mut SQLUSMALLINT,
    rows_fetched: *mut SQLULEN,
) {
    unsafe {
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(row_array_size),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_STATUS_PTR,
            row_array_status.cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            rows_fetched.cast(),
            0
        );
    }
}

fn create_table(
    hstmt: SQLHSTMT,
    drop_sql: &str,
    create_sql: &str,
    inserts: impl Iterator<Item = String>,
) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(drop_sql).as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(create_sql).as_mut_ptr(),
            SQL_NTS
        );
        for insert in inserts {
            execute_and_check!(
                "SQLExecDirect (INSERT)",
                hstmt,
                SQLExecDirect,
                hstmt,
                convert_to_sqlchar(&insert).as_mut_ptr(),
                SQL_NTS
            );
        }
    }
}

fn select_and_fetch(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLFetchScroll",
            hstmt,
            SQLFetchScroll,
            hstmt,
            SQL_FETCH_NEXT,
            0
        );
    }
}

fn free_statement(hstmt: SQLHSTMT) {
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
}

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

fn row_succeeded(status: SQLUSMALLINT) -> bool {
    status == SQL_ROW_SUCCESS || status == SQL_ROW_SUCCESS_WITH_INFO
}

#[test]
fn test_column_wise_fetch_of_timestamp_array_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = allocate_statement(dbc);

    create_table(
        hstmt,
        "DROP TABLE IF EXISTS ts_col_test",
        "CREATE TABLE ts_col_test (col1 TIMESTAMP)",
        (0..ROW_ARRAY_SIZE)
            .map(|i| format!("INSERT INTO ts_col_test VALUES ('2026-05-01 00:00:{i:02}')")),
    );

    let mut ts_array = [SQL_TIMESTAMP_STRUCT::default(); ROW_ARRAY_SIZE];
    let mut ts_ind = [0 as SQLLEN; ROW_ARRAY_SIZE];
    let mut row_array_status = [0 as SQLUSMALLINT; ROW_ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;

    set_rowset_attributes(
        hstmt,
        ROW_ARRAY_SIZE,
        (&raw mut row_array_status).cast(),
        &raw mut rows_fetched,
    );

    unsafe {
        execute_and_check!(
            "SQLBindCol (TIMESTAMP)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_TYPE_TIMESTAMP,
            (&raw mut ts_array).cast(),
            size_of::<SQL_TIMESTAMP_STRUCT>() as SQLLEN,
            (&raw mut ts_ind).cast()
        );
    }

    select_and_fetch(hstmt, "SELECT * FROM ts_col_test ORDER BY col1");

    assert_eq!(rows_fetched, ROW_ARRAY_SIZE);

    // Verify that we get back 2026-05-01 00:00:00, 2026-05-01 00:00:01, ..., 2026-05-01 00:00:04.
    for i in 0..rows_fetched {
        if row_succeeded(row_array_status[i]) {
            assert_ne!(ts_ind[i], SQL_NO_DATA as SQLLEN);
            assert_eq!(ts_array[i].year, 2026);
            assert_eq!(ts_array[i].month, 5);
            assert_eq!(ts_array[i].day, 1);
            assert_eq!(ts_array[i].second as usize, i);
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_column_wise_fetch_of_date_array_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = allocate_statement(dbc);

    create_table(
        hstmt,
        "DROP TABLE IF EXISTS date_col_test",
        "CREATE TABLE date_col_test (col1 DATE)",
        (0..ROW_ARRAY_SIZE)
            .map(|i| format!("INSERT INTO date_col_test VALUES ('2026-05-{:02}')", i + 1)),
    );

    let mut date_array = [SQL_DATE_STRUCT::default(); ROW_ARRAY_SIZE];
    let mut date_ind = [0 as SQLLEN; ROW_ARRAY_SIZE];
    let mut row_array_status = [0 as SQLUSMALLINT; ROW_ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;

    set_rowset_attributes(
        hstmt,
        ROW_ARRAY_SIZE,
        (&raw mut row_array_status).cast(),
        &raw mut rows_fetched,
    );

    unsafe {
        execute_and_check!(
            "SQLBindCol (DATE)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_TYPE_DATE,
            (&raw mut date_array).cast(),
            size_of::<SQL_DATE_STRUCT>() as SQLLEN,
            (&raw mut date_ind).cast()
        );
    }

    select_and_fetch(hstmt, "SELECT * FROM date_col_test ORDER BY col1");

    assert_eq!(rows_fetched, ROW_ARRAY_SIZE);
    // Verify that we get back 2026-05-01, 2026-05-02, ..., 2026-05-05.
    for i in 0..rows_fetched {
        if row_succeeded(row_array_status[i]) {
            assert_ne!(date_ind[i], SQL_NO_DATA as SQLLEN);
            assert_eq!(date_array[i].year, 2026);
            assert_eq!(date_array[i].month, 5);
            assert_eq!(date_array[i].day as usize, i + 1);
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_column_wise_fetch_of_time_array_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = allocate_statement(dbc);

    create_table(
        hstmt,
        "DROP TABLE IF EXISTS time_col_test",
        "CREATE TABLE time_col_test (col1 TIME)",
        (0..ROW_ARRAY_SIZE).map(|i| format!("INSERT INTO time_col_test VALUES ('0{i}:0{i}:0{i}')")),
    );

    let mut time_array = [SQL_TIME_STRUCT::default(); ROW_ARRAY_SIZE];
    let mut time_ind = [0 as SQLLEN; ROW_ARRAY_SIZE];
    let mut row_array_status = [0 as SQLUSMALLINT; ROW_ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;

    set_rowset_attributes(
        hstmt,
        ROW_ARRAY_SIZE,
        (&raw mut row_array_status).cast(),
        &raw mut rows_fetched,
    );

    unsafe {
        execute_and_check!(
            "SQLBindCol (TIME)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_TYPE_TIME,
            (&raw mut time_array).cast(),
            size_of::<SQL_TIME_STRUCT>() as SQLLEN,
            (&raw mut time_ind).cast()
        );
    }

    select_and_fetch(hstmt, "SELECT * FROM time_col_test ORDER BY col1");

    assert_eq!(rows_fetched, ROW_ARRAY_SIZE);
    // Verify that we get back 00:00:00, 00:00:01, ..., 00:00:04.
    for i in 0..rows_fetched {
        if row_succeeded(row_array_status[i]) {
            assert_ne!(time_ind[i], SQL_NO_DATA as SQLLEN);
            assert_eq!(time_array[i].hour as usize, i);
            assert_eq!(time_array[i].minute as usize, i);
            assert_eq!(time_array[i].second as usize, i);
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_column_wise_fetch_of_interval_month_array_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = allocate_statement(dbc);

    const ROWS: usize = 12;
    let mut interval_array = [SQL_INTERVAL_STRUCT::default(); ROWS];
    let mut interval_ind = [0 as SQLLEN; ROWS];
    let mut row_array_status = [0 as SQLUSMALLINT; ROWS];
    let mut rows_fetched: SQLULEN = 0;

    set_rowset_attributes(
        hstmt,
        ROWS,
        (&raw mut row_array_status).cast(),
        &raw mut rows_fetched,
    );

    unsafe {
        execute_and_check!(
            "SQLBindCol (INTERVAL)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_INTERVAL_MONTH,
            (&raw mut interval_array).cast(),
            size_of::<SQL_INTERVAL_STRUCT>() as SQLLEN,
            (&raw mut interval_ind).cast()
        );
    }

    // Should return 12 rows with INTERVAL MONTH values of 0, 1, ..., 11.
    select_and_fetch(hstmt, "SELECT INTERVAL (i) MONTH FROM range(12) t(i)");

    assert_eq!(rows_fetched, ROWS);
    for i in 0..ROWS {
        if row_succeeded(row_array_status[i]) {
            assert_ne!(interval_ind[i], SQL_NO_DATA as SQLLEN);
            // interval_type should be SQL_IS_MONTH
            assert_eq!(interval_array[i].interval_type, SQL_IS_MONTH);
            let year_month = unsafe { interval_array[i].intval.year_month };
            assert_eq!(year_month.year, 0);
            assert_eq!(year_month.month as usize, i);
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_column_wise_fetch_of_interval_minutes_array_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = allocate_statement(dbc);

    const ROWS: usize = 10;
    let mut interval_array = [SQL_INTERVAL_STRUCT::default(); ROWS];
    let mut interval_ind = [0 as SQLLEN; ROWS];
    let mut row_array_status = [0 as SQLUSMALLINT; ROWS];
    let mut rows_fetched: SQLULEN = 0;

    set_rowset_attributes(
        hstmt,
        ROWS,
        (&raw mut row_array_status).cast(),
        &raw mut rows_fetched,
    );

    unsafe {
        execute_and_check!(
            "SQLBindCol (INTERVAL)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_INTERVAL_MINUTE,
            (&raw mut interval_array).cast(),
            size_of::<SQL_INTERVAL_STRUCT>() as SQLLEN,
            (&raw mut interval_ind).cast()
        );
    }

    // Should return 10 rows with INTERVAL MINUTES values of 0, 1, ..., 9.
    select_and_fetch(hstmt, "SELECT INTERVAL (i) MINUTES FROM range(10) t(i)");

    assert_eq!(rows_fetched, ROWS);
    for i in 0..ROWS {
        if row_succeeded(row_array_status[i]) {
            assert_ne!(interval_ind[i], SQL_NO_DATA as SQLLEN);
            // interval_type should be SQL_IS_MINUTE
            assert_eq!(interval_array[i].interval_type, SQL_IS_MINUTE);
            let day_second = unsafe { interval_array[i].intval.day_second };
            assert_eq!(day_second.minute as usize, i);
            assert_eq!(day_second.hour, 0);
            assert_eq!(day_second.day, 0);
            assert_eq!(day_second.second, 0);
            assert_eq!(day_second.fraction, 0);
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
