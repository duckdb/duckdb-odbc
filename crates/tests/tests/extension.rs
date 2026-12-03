use duckdb_odbc_tests::*;

fn exec_fetch_check(hstmt: SQLHSTMT, query: &str, expected: &str) {
    unsafe {
        execute_and_check!(
            format!("SQLExecDirect ({query})"),
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(format!("SQLFetch ({query})"), hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, expected);
}

// If this test fails the version of the vendored DuckDB doesn't have an extension build
#[test]
fn test_extension() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            SQL_NULL_HSTMT,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Install and load the httpfs extension
        execute_and_check!(
            "INSTALL httpfs",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("INSTALL httpfs").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "LOAD httpfs",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("LOAD httpfs").as_mut_ptr(),
            SQL_NTS
        );

        // Check if the extension is loaded
        exec_sql(
            hstmt,
            "SELECT LOADED FROM duckdb_extensions() WHERE extension_name = 'httpfs'",
        );

        // Should return true
        execute_and_check!(
            "SQLFetch (SELECT LOADED FROM duckdb_extensions() WHERE extension_name = 'httpfs')",
            hstmt,
            SQLFetch,
            hstmt
        );
        data_check(hstmt, 1, "true");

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
fn test_extension_auto_load_using_excel_extension() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            SQL_NULL_HSTMT,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );
    }

    // Check that the Excel extension is not yet loaded
    let check_excel_loaded_sql =
        "SELECT LOADED FROM duckdb_extensions() WHERE extension_name = 'excel'";
    exec_fetch_check(hstmt, check_excel_loaded_sql, "false");

    // Check whether the Excel extension can be installed and loaded automatically
    exec_fetch_check(
        hstmt,
        "SELECT excel_text(1_234_567.897, 'h:mm AM/PM')",
        "9:31 PM",
    );

    // Check that the Excel extension is loaded now
    exec_fetch_check(hstmt, check_excel_loaded_sql, "true");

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
fn log_duckdb_version() {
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

        // Get the version of DuckDB
        execute_and_check!(
            "PRAGMA version",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("PRAGMA version").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        let mut content = [0 as SQLCHAR; 256];
        let mut content_len: SQLLEN = 0;

        let ret = SQLGetData(
            hstmt,
            2,
            SQL_C_CHAR,
            content.as_mut_ptr().cast(),
            size_of_val(&content) as SQLLEN,
            &mut content_len,
        );
        odbc_check(ret, "SQLGetData", hstmt);
        println!("Version: {}", convert_to_string(&content));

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
