use duckdb_odbc_tests::*;

#[derive(Clone, Copy)]
enum Size {
    Small,
    Large,
}

impl Size {
    fn table_size(self) -> usize {
        match self {
            Size::Small => 120,
            Size::Large => 4096,
        }
    }

    fn array_size(self) -> usize {
        match self {
            Size::Small => 84,
            Size::Large => 512,
        }
    }

    // The rowsets of array_size() rows it takes to fetch the table
    fn block_count(self) -> usize {
        match self {
            Size::Small => 2,
            Size::Large => 8,
        }
    }
}

fn temporary_table(hstmt: SQLHSTMT, s: Size) {
    exec_sql(hstmt, "CREATE TEMPORARY TABLE test (id int4 primary key)");

    // Insert S size rows
    for i in 0..s.table_size() {
        let query = format!("INSERT INTO test VALUES ({i})");
        exec_sql(hstmt, &query);
    }

    close_cursor(hstmt);
}

fn block_cursor(hstmt: SQLHSTMT, s: Size, id: *mut SQLINTEGER, id_ind: *mut SQLLEN) {
    let mut rows_fetched: SQLULEN = 0;

    unsafe {
        // Set the row array size of S
        execute_and_check!(
            "SQLSetStmtAttr (ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(s.array_size()),
            0
        );
        // Set ROWS_FETCHED_PTR to rows_fetched
        execute_and_check!(
            "SQLSetStmtAttr (ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );

        // Bind Column
        execute_and_check!(
            "SQLBindCol (id)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_SLONG,
            id.cast(),
            0,
            id_ind
        );

        // Execute the query
        exec_sql(hstmt, "SELECT * FROM test");

        let expected_rows_fetched = s.block_count();

        let mut total_rows_fetched = 0;

        // Fetch results
        for i in 0..expected_rows_fetched {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            assert!(rows_fetched <= s.array_size());
            total_rows_fetched += rows_fetched;
            assert_eq!(total_rows_fetched, i * s.array_size() + rows_fetched);
        }
        assert_eq!(total_rows_fetched, s.table_size());

        let ret = SQLFetch(hstmt);
        assert_eq!(ret, SQL_NO_DATA);

        close_cursor(hstmt);
    }
}

fn fetch_rows(
    hstmt: SQLHSTMT,
    rows_fetched: *const SQLULEN,
    scroll_orientation: SQLSMALLINT,
    s: Size,
) {
    let mut total_rows_fetched = 0;
    unsafe {
        for _ in 0..s.table_size() {
            execute_and_check!(
                "SQLFetchScroll",
                hstmt,
                SQLFetchScroll,
                hstmt,
                scroll_orientation,
                0
            );
            assert_eq!(*rows_fetched, 1);
            total_rows_fetched += 1;
        }
        assert_eq!(total_rows_fetched, s.table_size());
        assert_eq!(SQLFetchScroll(hstmt, scroll_orientation, 0), SQL_NO_DATA);
    }
}

fn scroll_next(hstmt: SQLHSTMT, s: Size) {
    let mut rows_fetched: SQLULEN = 0;

    unsafe {
        // Set array size to 1,
        execute_and_check!(
            "SQLSetStmtAttr(ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(1),
            SQL_IS_INTEGER
        );
        // Set rows fetched ptr
        execute_and_check!(
            "SQLSetStmtAttr (ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );
        // Cursor Type to Static: which means data in the result set is static
        execute_and_check!(
            "SQLSetStmtAttr(CURSOR_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_CURSOR_TYPE,
            convert_to_sqlpointer(SQL_CURSOR_STATIC),
            0
        );
        // and Concurrency to Rowver: Cursor uses optimistic concurrency control, comparing row versions such as
        // SQLBase ROWID or Sybase TIMESTAMP.
        let ret = SQLSetStmtAttr(
            hstmt,
            SQL_ATTR_CONCURRENCY,
            convert_to_sqlpointer(SQL_CONCUR_ROWVER),
            0,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);

        // Execute the query
        exec_sql(hstmt, "SELECT * FROM test");

        // Fetch results using SQLFetchScroll
        for _ in 0..2 {
            // First check if fetch next works
            fetch_rows(hstmt, &raw const rows_fetched, SQL_FETCH_NEXT, s);

            // Then check if fetch prior works
            fetch_rows(hstmt, &raw const rows_fetched, SQL_FETCH_PRIOR, s);
        }

        // Close the cursor
        close_cursor(hstmt);
        // Unbind the columns
        execute_and_check!("SQLFreeStmt(UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
    }
}

fn fetch_absolute(hstmt: SQLHSTMT, s: Size) {
    let mut rows_fetched: SQLULEN = 0;
    unsafe {
        // Set rows fetched ptr
        execute_and_check!(
            "SQLSetStmtAttr (ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );

        exec_sql(hstmt, "SELECT * FROM test");

        // Fetch beyond the last row, should return SQL_NO_DATA
        let ret = SQLFetchScroll(hstmt, SQL_FETCH_ABSOLUTE, (s.table_size() + 1) as SQLLEN);
        assert_eq!(ret, SQL_NO_DATA);

        execute_and_check!(
            "SQLFetchScroll (ABSOLUTE, 1)",
            hstmt,
            SQLFetchScroll,
            hstmt,
            SQL_FETCH_ABSOLUTE,
            1
        );

        // The cursor is on the first row, which holds 0, keep fetching until we reach the last row
        let mut value: SQLINTEGER = 0;
        let mut value_ind: SQLLEN = 0;
        let mut id: usize = 1;
        loop {
            execute_and_check!(
                "SQLGetData",
                hstmt,
                SQLGetData,
                hstmt,
                1,
                SQL_C_SLONG,
                (&raw mut value).cast(),
                0,
                &mut value_ind
            );
            assert_eq!(value as usize, id - 1);
            if SQLFetchScroll(hstmt, SQL_FETCH_NEXT, 0) == SQL_NO_DATA {
                break;
            }
            id += 1;
        }
        assert_eq!(id, s.table_size());

        // Close the cursor
        close_cursor(hstmt);
    }
}

#[test]
fn test_using_sqlfetchscroll_with_different_orientations() {
    // Perform the tests for both SMALL and LARGE tables
    for size in [Size::Small, Size::Large] {
        // Connect to the database using SQLConnect
        let (env, dbc) = connect_to_database();

        // Allocate a statement handle
        let hstmt = alloc_statement(dbc);

        // Create a temporary table and insert size[i] rows
        temporary_table(hstmt, size);

        let mut id: Vec<SQLINTEGER> = vec![0; size.table_size()];
        let mut id_ind: Vec<SQLLEN> = vec![0; size.table_size()];
        // Block cursor, fetch rows in blocks of size[i]
        block_cursor(hstmt, size, id.as_mut_ptr(), id_ind.as_mut_ptr());

        // Scroll cursor, fetch rows one by one
        scroll_next(hstmt, size);

        // Fetch rows using SQL_FETCH_ABSOLUTE
        fetch_absolute(hstmt, size);

        drop(id);
        drop(id_ind);

        // Free the statement handle
        close_and_free_statement(hstmt);

        disconnect_from_database(env, dbc);
    }
}
