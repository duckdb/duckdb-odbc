use duckdb_odbc_tests::*;

const ROW_ARRAY_SIZE: usize = 10;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct OrderInfo {
    order_id: SQLUINTEGER,
    order_id_ind: SQLLEN,
    sales_person: [SQLCHAR; 13],
    sales_person_len_or_ind: SQLLEN,
    status: [SQLCHAR; 8],
    status_len_or_ind: SQLLEN,
}

// This test is taken from
// https://learn.microsoft.com/en-us/sql/odbc/reference/develop-app/row-wise-binding?view=sql-server-ver15
fn test_row_wise_example_table(hstmt: SQLHSTMT) {
    let mut order_info = [OrderInfo::default(); ROW_ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;
    let mut row_array_status = [0 as SQLUSMALLINT; ROW_ARRAY_SIZE];

    // Specify the size of the structure with the SQL_ATTR_ROW_BIND_TYPE statement attribute. This also declares
    // that row-wise binding will be used. Declare the row set size with the SQL_ATTR_ROW_ARRAY_SIZE statement
    // attribute. Set the SQL_ATTR_ROW_STATUS_PTR statement attribute to point to the row status array. Set the
    // SQL_ATTR_ROWS_FETCHED_PTR statement attribute to point to NumRowsFetched.
    let row_bind_type = size_of::<OrderInfo>();
    unsafe {
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_BIND_TYPE,
            convert_to_sqlpointer(row_bind_type),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(ROW_ARRAY_SIZE),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_STATUS_PTR,
            (&raw mut row_array_status).cast(),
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

        // Bind elements of the first structure in the array to the OrderID, SalesPerson, and Status columns.
        let first_row = (&raw mut order_info).cast::<OrderInfo>();
        execute_and_check!(
            "SQLBindCol (OrderID)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_ULONG,
            (&raw mut (*first_row).order_id).cast(),
            0,
            &raw mut (*first_row).order_id_ind
        );
        execute_and_check!(
            "SQLBindCol (SalesPerson)",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_C_CHAR,
            (&raw mut (*first_row).sales_person).cast(),
            size_of::<[SQLCHAR; 13]>() as SQLLEN,
            &raw mut (*first_row).sales_person_len_or_ind
        );
        execute_and_check!(
            "SQLBindCol (Status)",
            hstmt,
            SQLBindCol,
            hstmt,
            3,
            SQL_C_CHAR,
            (&raw mut (*first_row).status).cast(),
            size_of::<[SQLCHAR; 8]>() as SQLLEN,
            &raw mut (*first_row).status_len_or_ind
        );

        // Execute a statement to retrieve rows from the Orders table.
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT i AS OrderID, i::VARCHAR || 'SalesPerson' AS SalesPerson, i::VARCHAR || 'Status' AS Status \
                 FROM range(10) t(i)"
            )
            .as_mut_ptr(),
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
        assert_eq!(rows_fetched, ROW_ARRAY_SIZE);
        for i in 0..rows_fetched {
            if row_array_status[i] == SQL_ROW_SUCCESS
                || row_array_status[i] == SQL_ROW_SUCCESS_WITH_INFO
            {
                let row = &order_info[i];
                assert_ne!(row.order_id_ind, SQL_NO_DATA as SQLLEN);
                assert_eq!(row.order_id as usize, i);
                assert_ne!(row.sales_person_len_or_ind, SQL_NO_DATA as SQLLEN);
                assert_eq!(
                    convert_to_string(&row.sales_person),
                    format!("{i}SalesPerson")
                );
                assert_ne!(row.status_len_or_ind, SQL_NO_DATA as SQLLEN);
                assert_eq!(convert_to_string(&row.status), format!("{i}Status"));
            }
        }

        execute_and_check!("SQLCloseCursor", hstmt, SQLCloseCursor, hstmt);
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct ManySqlTypes {
    // boolean (2 chars because of \0)
    b: [SQLCHAR; 2],
    b_ind: SQLLEN,
    u_i: SQLUINTEGER,
    u_i_ind: SQLLEN,
    i: SQLINTEGER,
    i_ind: SQLLEN,
    d: SQLDOUBLE,
    d_ind: SQLLEN,
    n: SQL_NUMERIC_STRUCT,
    n_ind: SQLLEN,
    vchar: [SQLCHAR; 16],
    vchar_len_or_ind: SQLLEN,
    date: [SQLDATE; 10],
    date_len_or_ind: SQLLEN,
}

fn test_many_sql_types(hstmt: SQLHSTMT) {
    let mut many_sql_types = [ManySqlTypes::default(); ROW_ARRAY_SIZE];
    let mut rows_fetched: SQLULEN = 0;
    let mut row_array_status = [0 as SQLUSMALLINT; ROW_ARRAY_SIZE];

    let row_size = size_of::<ManySqlTypes>();

    unsafe {
        // Specify the size of the structure with the SQL_ATTR_ROW_BIND_TYPE
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_BIND_TYPE,
            convert_to_sqlpointer(row_size),
            0
        );
        // Specify the number of rows to be fetched with the SQL_ATTR_ROW_ARRAY_SIZE
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_ARRAY_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            convert_to_sqlpointer(ROW_ARRAY_SIZE),
            0
        );
        // Specify the address of the array of row status pointers with the SQL_ATTR_ROW_STATUS_PTR
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_STATUS_PTR,
            (&raw mut row_array_status).cast(),
            0
        );
        // Specify the address of the variable that will receive the number of rows fetched with the
        // SQL_ATTR_ROWS_FETCHED_PTR
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROWS_FETCHED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROWS_FETCHED_PTR,
            (&raw mut rows_fetched).cast(),
            0
        );

        // Bind elements of the first structure to the array
        let first_row = (&raw mut many_sql_types).cast::<ManySqlTypes>();
        execute_and_check!(
            "SQLBindCol (b)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_CHAR,
            (&raw mut (*first_row).b).cast(),
            size_of::<[SQLCHAR; 2]>() as SQLLEN,
            &raw mut (*first_row).b_ind
        );
        execute_and_check!(
            "SQLBindCol (u_i)",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_C_ULONG,
            (&raw mut (*first_row).u_i).cast(),
            size_of::<SQLUINTEGER>() as SQLLEN,
            &raw mut (*first_row).u_i_ind
        );
        execute_and_check!(
            "SQLBindCol (i)",
            hstmt,
            SQLBindCol,
            hstmt,
            3,
            SQL_C_LONG,
            (&raw mut (*first_row).i).cast(),
            size_of::<SQLINTEGER>() as SQLLEN,
            &raw mut (*first_row).i_ind
        );
        execute_and_check!(
            "SQLBindCol (d)",
            hstmt,
            SQLBindCol,
            hstmt,
            4,
            SQL_C_DOUBLE,
            (&raw mut (*first_row).d).cast(),
            size_of::<SQLDOUBLE>() as SQLLEN,
            &raw mut (*first_row).d_ind
        );
        execute_and_check!(
            "SQLBindCol (n)",
            hstmt,
            SQLBindCol,
            hstmt,
            5,
            SQL_C_NUMERIC,
            (&raw mut (*first_row).n).cast(),
            size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN,
            &raw mut (*first_row).n_ind
        );
        execute_and_check!(
            "SQLBindCol (vchar)",
            hstmt,
            SQLBindCol,
            hstmt,
            6,
            SQL_C_CHAR,
            (&raw mut (*first_row).vchar).cast(),
            size_of::<[SQLCHAR; 16]>() as SQLLEN,
            &raw mut (*first_row).vchar_len_or_ind
        );
        execute_and_check!(
            "SQLBindCol (date)",
            hstmt,
            SQLBindCol,
            hstmt,
            7,
            SQL_C_TYPE_DATE,
            (&raw mut (*first_row).date).cast(),
            size_of::<[SQLDATE; 10]>() as SQLLEN,
            &raw mut (*first_row).date_len_or_ind
        );

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT i::bool::char, i::uint8, i::int8, i::double, i::numeric, i::varchar || '-Varchar',\
                 ('200' || i::char || '-10-1' || i::char )::date FROM range(10) t(i)"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        // Fetch the data using SQLFetchScroll which fetches the next rowset of data from the result set.
        execute_and_check!(
            "SQLFetchScroll",
            hstmt,
            SQLFetchScroll,
            hstmt,
            SQL_FETCH_NEXT,
            0
        );
        assert_eq!(rows_fetched, ROW_ARRAY_SIZE);

        for (i, row) in many_sql_types.iter().enumerate() {
            assert_ne!(row.b_ind, SQL_NO_DATA as SQLLEN);
            assert_eq!(convert_to_string(&row.b), if i != 0 { "t" } else { "f" });
            assert_ne!(row.u_i_ind, SQL_NO_DATA as SQLLEN);
            assert_eq!(row.u_i as usize, i);
            assert_ne!(row.i_ind, SQL_NO_DATA as SQLLEN);
            assert_eq!(row.i as usize, i);
            assert_ne!(row.d_ind, SQL_NO_DATA as SQLLEN);
            assert_eq!(row.d, i as SQLDOUBLE);
            assert_ne!(row.n_ind, SQL_NO_DATA as SQLLEN);
            // i::numeric is DECIMAL(18,3), val holds the unscaled value
            assert_eq!(row.n.precision, 18);
            assert_eq!(row.n.scale, 3);
            assert_eq!(row.n.sign, 1);
            assert_eq!(
                (row.n.val[0] as usize) | ((row.n.val[1] as usize) << 8),
                i * 1000
            );
            assert_ne!(row.vchar_len_or_ind, SQL_NO_DATA as SQLLEN);
            assert_eq!(convert_to_string(&row.vchar), format!("{i}-Varchar"));
            assert_ne!(row.date_len_or_ind, SQL_NO_DATA as SQLLEN);

            let date = std::ptr::read_unaligned(row.date.as_ptr().cast::<DATE_STRUCT>());
            assert_eq!(date.year as usize, 2000 + i);
            assert_eq!(date.day as usize, 10 + i);
        }

        execute_and_check!("SQLCloseCursor", hstmt, SQLCloseCursor, hstmt);
    }
}

#[test]
fn test_row_wise_testing_and_sqlfetchscroll() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Connect to the database using SQLConnect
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

    // Test taken from ODBC documentation
    test_row_wise_example_table(hstmt);

    test_many_sql_types(hstmt);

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
