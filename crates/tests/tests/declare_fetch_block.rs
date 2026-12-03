use duckdb_odbc_tests::*;

const TABLE_SIZE: [usize; 2] = [120, 4096];
const ARRAY_SIZE: [usize; 2] = [84, 512];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Size {
    Small = 0,
    Large = 1,
}

fn temporary_table(hstmt: SQLHSTMT, s: Size) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE TEMPORARY TABLE test (id int4 primary key)").as_mut_ptr(),
            SQL_NTS
        );

        // Insert S size rows
        for i in 0..TABLE_SIZE[s as usize] {
            let query = format!("INSERT INTO test VALUES ({i})");
            execute_and_check!(
                "SQLExecDirect (INSERT)",
                hstmt,
                SQLExecDirect,
                hstmt,
                convert_to_sqlchar(&query).as_mut_ptr(),
                SQL_NTS
            );
        }

        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

fn block_cursor(hstmt: SQLHSTMT, s: Size, id: *mut SQLINTEGER, id_ind: *mut SQLLEN) {
    let s_index = s as usize;
    let mut rows_fetched: SQLULEN = 0;

    unsafe {
        // Set array S to ARRAY_SIZE[S]
        execute_and_check!(
            "SQLSetStmtAttr (ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(ARRAY_SIZE[s_index]),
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
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test").as_mut_ptr(),
            SQL_NTS
        );

        let expected_rows_fetched = if s == Size::Small { 2 } else { 8 };

        let mut total_rows_fetched = 0;

        // Fetch results
        for i in 0..expected_rows_fetched {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            assert!(rows_fetched <= ARRAY_SIZE[s_index]);
            total_rows_fetched += rows_fetched;
            assert_eq!(total_rows_fetched, i * ARRAY_SIZE[s_index] + rows_fetched);
        }
        assert_eq!(total_rows_fetched, TABLE_SIZE[s_index]);

        let ret = SQLFetch(hstmt);
        assert_eq!(ret, SQL_NO_DATA);

        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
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
        for _ in 0..TABLE_SIZE[s as usize] {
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
        assert_eq!(total_rows_fetched, TABLE_SIZE[s as usize]);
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
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test").as_mut_ptr(),
            SQL_NTS
        );

        // Fetch results using SQLFetchScroll
        for _ in 0..2 {
            // First check if fetch next works
            fetch_rows(hstmt, &raw const rows_fetched, SQL_FETCH_NEXT, s);

            // Then check if fetch prior works
            fetch_rows(hstmt, &raw const rows_fetched, SQL_FETCH_PRIOR, s);
        }

        // Close the cursor
        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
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

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test").as_mut_ptr(),
            SQL_NTS
        );

        // Fetch beyond the last row, should return SQL_NO_DATA
        let ret = SQLFetchScroll(
            hstmt,
            SQL_FETCH_ABSOLUTE,
            (TABLE_SIZE[s as usize] + 1) as SQLLEN,
        );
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
        assert_eq!(id, TABLE_SIZE[s as usize]);

        // Close the cursor
        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

#[test]
fn test_using_sqlfetchscroll_with_different_orientations() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Perform the tests for both SMALL and LARGE tables
    for size in [Size::Small, Size::Large] {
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
        }

        // Create a temporary table and insert size[i] rows
        temporary_table(hstmt, size);

        let mut id: Vec<SQLINTEGER> = vec![0; TABLE_SIZE[size as usize]];
        let mut id_ind: Vec<SQLLEN> = vec![0; TABLE_SIZE[size as usize]];
        // Block cursor, fetch rows in blocks of size[i]
        block_cursor(hstmt, size, id.as_mut_ptr(), id_ind.as_mut_ptr());

        // Scroll cursor, fetch rows one by one
        scroll_next(hstmt, size);

        // Fetch rows using SQL_FETCH_ABSOLUTE
        fetch_absolute(hstmt, size);

        drop(id);
        drop(id_ind);

        unsafe {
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
}
