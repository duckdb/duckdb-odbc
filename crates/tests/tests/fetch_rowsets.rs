use duckdb_odbc_tests::*;

// Block fetches where the result needs several rowsets. The application's buffers hold exactly one rowset (that is
// all the ODBC spec asks of it), followed by a guard area filled with a sentinel. Every rowset goes to the start of
// the buffers, not to its position in the result chunk, which lies past their end, in the guard area. A column bound
// without a length/indicator buffer (legal for a NOT NULL fixed-width column) gets no indicator on any row.

const ROWSET: SQLULEN = 4;
const TOTAL_ROWS: SQLLEN = 10;
const GUARD: usize = 3 * ROWSET;
const VAL_SENTINEL: SQLINTEGER = -12345;
const IND_SENTINEL: SQLLEN = -777;

// v: NULL on every third row, bound with an indicator; w: never NULL, bound without one
const QUERY: &str = "SELECT CASE WHEN i % 3 = 0 THEN NULL ELSE i END::INTEGER AS v, i::INTEGER AS w \
                     FROM range(10) t(i) ORDER BY i";

fn expect_null(row: SQLLEN) -> bool {
    row % 3 == 0
}

#[test]
fn test_column_wise_block_fetch_over_several_rowsets() {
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

        let mut v = vec![VAL_SENTINEL; ROWSET + GUARD];
        let mut v_ind = vec![IND_SENTINEL; ROWSET + GUARD];
        let mut w = vec![VAL_SENTINEL; ROWSET + GUARD];
        let mut status: Vec<SQLUSMALLINT> = vec![0xFFFF; ROWSET + GUARD];
        let mut rows_fetched: SQLULEN = 0;

        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(ROWSET),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_STATUS_PTR,
            status.as_mut_ptr().cast(),
            0
        );

        execute_and_check!(
            "SQLBindCol (v)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_SLONG,
            v.as_mut_ptr().cast(),
            0,
            v_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindCol (w)",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_C_SLONG,
            w.as_mut_ptr().cast(),
            0,
            std::ptr::null_mut()
        );

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(QUERY).as_mut_ptr(),
            SQL_NTS
        );

        let mut first: SQLLEN = 0;
        while first < TOTAL_ROWS {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            let expected = (ROWSET as SQLLEN).min(TOTAL_ROWS - first);
            assert_eq!(rows_fetched, expected as SQLULEN);
            for r in 0..expected as usize {
                let row = first + r as SQLLEN;
                assert_eq!(status[r], SQL_ROW_SUCCESS);
                assert_eq!(w[r] as SQLLEN, row);
                if expect_null(row) {
                    assert_eq!(v_ind[r], SQL_NULL_DATA);
                } else {
                    assert_eq!(v_ind[r], size_of::<SQLINTEGER>() as SQLLEN);
                    assert_eq!(v[r] as SQLLEN, row);
                }
            }
            // nothing may land past the rowset
            for g in ROWSET..ROWSET + GUARD {
                assert_eq!(v[g], VAL_SENTINEL);
                assert_eq!(v_ind[g], IND_SENTINEL);
                assert_eq!(w[g], VAL_SENTINEL);
                assert_eq!(status[g], 0xFFFF);
            }
            first += expected;
        }
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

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

#[repr(C)]
#[derive(Clone, Copy)]
struct FetchRow {
    v: SQLINTEGER,
    v_ind: SQLLEN,
    w: SQLINTEGER,
}

#[test]
fn test_row_wise_block_fetch_over_several_rowsets() {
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

        let sentinel_row = FetchRow {
            v: VAL_SENTINEL,
            v_ind: IND_SENTINEL,
            w: VAL_SENTINEL,
        };
        let mut rows = vec![sentinel_row; ROWSET + GUARD];
        let mut status: Vec<SQLUSMALLINT> = vec![0xFFFF; ROWSET + GUARD];
        let mut rows_fetched: SQLULEN = 0;

        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_BIND_TYPE,
            convert_to_sqlpointer(size_of::<FetchRow>()),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(ROWSET),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_STATUS_PTR,
            status.as_mut_ptr().cast(),
            0
        );

        let first_row = rows.as_mut_ptr();
        execute_and_check!(
            "SQLBindCol (v)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_SLONG,
            (&raw mut (*first_row).v).cast(),
            0,
            &raw mut (*first_row).v_ind
        );
        execute_and_check!(
            "SQLBindCol (w)",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_C_SLONG,
            (&raw mut (*first_row).w).cast(),
            0,
            std::ptr::null_mut()
        );

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(QUERY).as_mut_ptr(),
            SQL_NTS
        );

        let mut first: SQLLEN = 0;
        while first < TOTAL_ROWS {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            let expected = (ROWSET as SQLLEN).min(TOTAL_ROWS - first);
            assert_eq!(rows_fetched, expected as SQLULEN);
            for r in 0..expected as usize {
                let row = first + r as SQLLEN;
                assert_eq!(status[r], SQL_ROW_SUCCESS);
                assert_eq!(rows[r].w as SQLLEN, row);
                if expect_null(row) {
                    assert_eq!(rows[r].v_ind, SQL_NULL_DATA);
                } else {
                    assert_eq!(rows[r].v_ind, size_of::<SQLINTEGER>() as SQLLEN);
                    assert_eq!(rows[r].v as SQLLEN, row);
                }
            }
            for g in ROWSET..ROWSET + GUARD {
                assert_eq!(rows[g].v, VAL_SENTINEL);
                assert_eq!(rows[g].v_ind, IND_SENTINEL);
                assert_eq!(rows[g].w, VAL_SENTINEL);
                assert_eq!(status[g], 0xFFFF);
            }
            first += expected;
        }
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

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

// Rowsets spanning several result chunks. DuckDB returns a result in chunks of arbitrary sizes (2048 rows for this
// query): a rowset does not stop at the end of a chunk, which would return fewer rows than the rowset size and more
// rowsets than needed. Positioning the cursor (SQL_FETCH_PRIOR, SQL_FETCH_ABSOLUTE) is relative to the whole result,
// not to the current chunk.

const SPANNING_ROWSET: SQLULEN = 300;
const SPANNING_TOTAL_ROWS: SQLLEN = 5000;
const SPANNING_QUERY: &str = "SELECT i::INTEGER AS v FROM range(5000) t(i)";

/// The buffers of a column-wise block fetch of `SPANNING_QUERY`; must not move once bound.
struct SpanningFetch {
    v: Vec<SQLINTEGER>,
    v_ind: Vec<SQLLEN>,
    status: Vec<SQLUSMALLINT>,
    rows_fetched: SQLULEN,
}

impl SpanningFetch {
    fn new() -> Self {
        Self {
            v: vec![0; SPANNING_ROWSET],
            v_ind: vec![0; SPANNING_ROWSET],
            status: vec![0; SPANNING_ROWSET],
            rows_fetched: 0,
        }
    }

    fn bind(&mut self, hstmt: SQLHSTMT) {
        unsafe {
            execute_and_check!(
                "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
                hstmt,
                SQLSetStmtAttr,
                hstmt,
                SQL_ATTR_ROW_ARRAY_SIZE,
                convert_to_sqlpointer(SPANNING_ROWSET),
                0
            );
            execute_and_check!(
                "SQLSetStmtAttr (SQL_ATTR_ROWS_FETCHED_PTR)",
                hstmt,
                SQLSetStmtAttr,
                hstmt,
                SQL_ATTR_ROWS_FETCHED_PTR,
                (&raw mut self.rows_fetched).cast(),
                0
            );
            execute_and_check!(
                "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
                hstmt,
                SQLSetStmtAttr,
                hstmt,
                SQL_ATTR_ROW_STATUS_PTR,
                self.status.as_mut_ptr().cast(),
                0
            );
            execute_and_check!(
                "SQLBindCol (v)",
                hstmt,
                SQLBindCol,
                hstmt,
                1,
                SQL_C_SLONG,
                self.v.as_mut_ptr().cast(),
                0,
                self.v_ind.as_mut_ptr()
            );
        }
    }

    // the rowset holds the rows from first (0-based) on, as many as the rowset size or up to the end of the result
    #[track_caller]
    fn check(&self, first: SQLLEN) {
        let expected = (SPANNING_ROWSET as SQLLEN).min(SPANNING_TOTAL_ROWS - first);
        assert_eq!(self.rows_fetched, expected as SQLULEN);
        for r in 0..expected as usize {
            assert_eq!(self.status[r], SQL_ROW_SUCCESS);
            assert_eq!(self.v_ind[r], size_of::<SQLINTEGER>() as SQLLEN);
            assert_eq!(self.v[r] as SQLLEN, first + r as SQLLEN);
        }
        for status in &self.status[expected as usize..] {
            assert_eq!(*status, SQL_ROW_NOROW);
        }
    }

    #[track_caller]
    fn fetch_scroll(
        &self,
        hstmt: SQLHSTMT,
        orientation: SQLSMALLINT,
        offset: SQLLEN,
        expected_first: SQLLEN,
    ) {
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
        self.check(expected_first);
    }
}

#[test]
fn test_block_fetch_with_rowsets_spanning_result_chunks() {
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

        let mut fetch = SpanningFetch::new();
        fetch.bind(hstmt);
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(SPANNING_QUERY).as_mut_ptr(),
            SQL_NTS
        );

        let mut first: SQLLEN = 0;
        while first < SPANNING_TOTAL_ROWS {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            fetch.check(first);
            first += SPANNING_ROWSET as SQLLEN;
        }
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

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
fn test_scrolling_with_rowsets_spanning_result_chunks() {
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
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_CURSOR_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_CURSOR_TYPE,
            convert_to_sqlpointer(SQL_CURSOR_STATIC),
            0
        );

        let mut fetch = SpanningFetch::new();
        fetch.bind(hstmt);
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(SPANNING_QUERY).as_mut_ptr(),
            SQL_NTS
        );

        // before the start: there is no prior rowset
        assert_eq!(SQLFetchScroll(hstmt, SQL_FETCH_PRIOR, 0), SQL_NO_DATA);
        fetch.fetch_scroll(hstmt, SQL_FETCH_NEXT, 0, 0);

        // 1800 - 2099 and 2100 - 2399 span the first two chunks
        fetch.fetch_scroll(hstmt, SQL_FETCH_ABSOLUTE, 1801, 1800);
        fetch.fetch_scroll(hstmt, SQL_FETCH_NEXT, 0, 2100);
        fetch.fetch_scroll(hstmt, SQL_FETCH_PRIOR, 0, 1800);
        fetch.fetch_scroll(hstmt, SQL_FETCH_PRIOR, 0, 1500);

        // counted from the end: the last 100 rows, the rowset is not full
        fetch.fetch_scroll(hstmt, SQL_FETCH_ABSOLUTE, -100, 4900);
        fetch.fetch_scroll(hstmt, SQL_FETCH_PRIOR, 0, 4600);

        // after the end, the prior rowset is the last full one
        assert_eq!(
            SQLFetchScroll(hstmt, SQL_FETCH_ABSOLUTE, SPANNING_TOTAL_ROWS + 1),
            SQL_NO_DATA
        );
        assert_eq!(SQLFetchScroll(hstmt, SQL_FETCH_NEXT, 0), SQL_NO_DATA);
        fetch.fetch_scroll(
            hstmt,
            SQL_FETCH_PRIOR,
            0,
            SPANNING_TOTAL_ROWS - SPANNING_ROWSET as SQLLEN,
        );

        // fewer rows than the rowset size before the current rowset: the first rowset, with a warning
        fetch.fetch_scroll(hstmt, SQL_FETCH_ABSOLUTE, 101, 100);
        assert_eq!(
            SQLFetchScroll(hstmt, SQL_FETCH_PRIOR, 0),
            SQL_SUCCESS_WITH_INFO
        );
        fetch.check(0);
        assert_eq!(SQLFetchScroll(hstmt, SQL_FETCH_PRIOR, 0), SQL_NO_DATA);

        fetch.fetch_scroll(hstmt, SQL_FETCH_FIRST, 0, 0);
        assert_eq!(SQLFetchScroll(hstmt, SQL_FETCH_ABSOLUTE, 0), SQL_NO_DATA);
        fetch.fetch_scroll(hstmt, SQL_FETCH_NEXT, 0, 0);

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
