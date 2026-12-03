use std::ptr::null_mut;

use duckdb_odbc_tests::*;

#[test]
fn test_sqlbindcol_binding_columns_to_application_buffers() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
    let mut long_value: SQLINTEGER = 0;
    let mut ind_long_value: SQLLEN = 0;
    let mut char_value = [0 as SQLCHAR; 100];
    let mut ind_char_value: SQLLEN = 0;

    // Connect to the database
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

        // Bind the first column (long_value) to a long
        execute_and_check!(
            "SQLBindCol (HSTMT)",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_LONG,
            (&raw mut long_value).cast(),
            size_of::<SQLINTEGER>() as SQLLEN,
            &raw mut ind_long_value
        );

        // Bind the second column (char_value) to a string
        execute_and_check!(
            "SQLBindCol (HSTMT)",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_C_CHAR,
            (&raw mut char_value).cast(),
            size_of_val(&char_value) as SQLLEN,
            &raw mut ind_char_value
        );

        // Execute the query
        execute_and_check!(
            "SQLExecDirect (HSTMT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT id, 'foo' || id FROM generate_series(1, 10) id(id)")
                .as_mut_ptr(),
            SQL_NTS
        );

        let mut row_num = 0;
        let id = [1, 2, 3, 4, 5, 6, 7, 7, 7, 7];
        let foo = [
            "foo1", "foo2", "foo3", "foo3", "foo3", "foo6", "foo7", "foo7", "foo7", "foo10",
        ];

        loop {
            let ret = SQLFetch(hstmt);
            if ret == SQL_NO_DATA {
                break;
            }
            if ret == SQL_SUCCESS {
                assert_eq!(long_value, id[row_num]);
                assert_eq!(convert_to_string(&char_value), foo[row_num]);
            }

            row_num += 1;

            // unbind the text field on row 3
            if row_num == 3 {
                execute_and_check!(
                    "SQLBindCol (HSTMT)",
                    hstmt,
                    SQLBindCol,
                    hstmt,
                    2,
                    SQL_C_CHAR,
                    null_mut(),
                    0,
                    null_mut()
                );
            }
            // rebind the text field on row 5 and 9
            if row_num == 5 || row_num == 9 {
                execute_and_check!(
                    "SQLBindCol (HSTMT)",
                    hstmt,
                    SQLBindCol,
                    hstmt,
                    2,
                    SQL_C_CHAR,
                    (&raw mut char_value).cast(),
                    size_of_val(&char_value) as SQLLEN,
                    &raw mut ind_char_value
                );
            }
            // unbind both fields on row 7 using SQLFreeStmt(SQL_UNBIND)
            if row_num == 7 {
                execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
            }
        }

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
