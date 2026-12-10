use duckdb_odbc_tests::*;

fn exec_fetch_check(hstmt: SQLHSTMT, query: &str, expected: &str) {
    unsafe {
        exec_sql(hstmt, query);
        execute_and_check!(format!("SQLFetch ({query})"), hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, expected);
}

// If this test fails the version of the vendored DuckDB doesn't have an extension build
#[test]
fn test_extension() {
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);
    unsafe {
        // Install and load the httpfs extension
        exec_sql(hstmt, "INSTALL httpfs");

        exec_sql(hstmt, "LOAD httpfs");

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

        close_and_free_statement(hstmt);
    }

    disconnect_from_database(env, dbc);
}

#[test]
fn test_extension_auto_load_using_excel_extension() {
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);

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

    close_and_free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn log_duckdb_version() {
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);
    unsafe {
        // Get the version of DuckDB
        exec_sql(hstmt, "PRAGMA version");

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

        close_and_free_statement(hstmt);
    }

    disconnect_from_database(env, dbc);
}
