use duckdb_odbc_tests::*;

/// Checks that bools are correctly converted to char
#[test]
fn test_bools_to_char_conversion() {
    let types_map = initialize_type_column_size_map();

    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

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

        initialize_database(hstmt);

        // A simple query with one text param

        // Prepare a statement
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT id, t, b FROM bool_table WHERE t = ?").as_mut_ptr(),
            SQL_NTS
        );

        // Bind param
        let mut param = convert_to_sqlchar("yes");
        let mut param_len: SQLLEN = SQL_NTS as SQLLEN;
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            5,
            0,
            param.as_mut_ptr().cast(),
            (param.len() - 1) as SQLLEN,
            &mut param_len
        );

        // Execute
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);

        // Fetch result
        metadata_check(
            hstmt,
            3,
            "b",
            1,
            SQL_CHAR,
            types_map[&SQL_CHAR],
            0,
            SQL_NULLABLE_UNKNOWN,
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "2");
        data_check(hstmt, 2, "yes");
        data_check(hstmt, 3, "true");

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

        // A simple query with one boolean param (passed as varchar)

        // Bind param
        param = convert_to_sqlchar("true");
        param_len = SQL_NTS as SQLLEN;
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            5,
            0,
            param.as_mut_ptr().cast(),
            (param.len() - 1) as SQLLEN,
            &mut param_len
        );

        // Execute
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT id, t, b FROM bool_table WHERE b = ?").as_mut_ptr(),
            SQL_NTS
        );

        // Fetch result
        metadata_check(
            hstmt,
            3,
            "b",
            1,
            SQL_CHAR,
            types_map[&SQL_CHAR],
            0,
            SQL_NULLABLE_UNKNOWN,
        );

        let expected_data = [
            ["1", "yeah", "true"],
            ["2", "yes", "true"],
            ["3", "true", "true"],
        ];

        for row in &expected_data {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            data_check(hstmt, 1, row[0]);
            data_check(hstmt, 2, row[1]);
            data_check(hstmt, 3, row[2]);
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
