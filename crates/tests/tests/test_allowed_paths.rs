use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn check_read_file(
    hstmt: SQLHSTMT,
    path: &str,
    expected_ret: SQLRETURN,
    expected_state: &str,
    expected_msg: &str,
) {
    let text = "foo";

    // Write the file
    write_string_to_file(path, text);

    // Try to read the file
    let ret = unsafe {
        SQLExecDirect(
            hstmt,
            convert_to_sqlchar(&format!("SELECT * FROM read_text('{path}')")).as_mut_ptr(),
            SQL_NTS,
        )
    };

    // Clean up promptly
    let _ = std::fs::remove_file(path);

    // Check expected success or failure
    assert_eq!(ret, expected_ret);

    // Check details
    if expected_ret == SQL_SUCCESS {
        let mut fetched_buf = vec![0 as SQLCHAR; 256];
        unsafe {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            execute_and_check!(
                "SQLGetData",
                hstmt,
                SQLGetData,
                hstmt,
                2,
                SQL_C_CHAR,
                fetched_buf.as_mut_ptr().cast(),
                fetched_buf.len() as SQLLEN,
                null_mut()
            );
        }
        assert_eq!(convert_to_string(&fetched_buf), text);
    } else {
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, expected_state);
        assert!(message.contains(expected_msg), "{message}");
    }
}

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

fn close_and_free_stmt(hstmt: SQLHSTMT) {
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

#[test]
fn test_allowed_paths_option() {
    let tmpdir = TempDirectory::new();
    let dir = &tmpdir.path;
    let file_allowed_1 = format!("{dir}/test_allowed_paths_1.txt");
    let file_allowed_2 = format!("{dir}/test_allowed_paths_2.txt");
    let file_not_allowed_1 = format!("{dir}/test_allowed_paths_3.txt");

    let (env, dbc) = driver_connect_to_database(&format!(
        "Driver={{DuckDB Driver}};enable_external_access=false;allowed_paths=['{file_allowed_1}', '{file_allowed_2}']"
    ));

    let hstmt = alloc_stmt(dbc);

    // Check read from allowed path
    check_read_file(hstmt, &file_allowed_1, SQL_SUCCESS, "", "");

    // Check read from unallowed path
    check_read_file(
        hstmt,
        &file_not_allowed_1,
        SQL_ERROR,
        "42000",
        "Permission Error: Cannot access file",
    );

    close_and_free_stmt(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_allowed_directories_option() {
    let tmpdir = TempDirectory::new();
    let dir = &tmpdir.path;
    let dir_allowed_1 = format!("{dir}/test_allowed_paths_dir_1");
    std::fs::create_dir(&dir_allowed_1).unwrap();
    let dir_allowed_2 = format!("{dir}/test_allowed_paths_dir_2");
    let dir_not_allowed_1 = format!("{dir}/test_allowed_paths_dir_3");
    std::fs::create_dir(&dir_not_allowed_1).unwrap();

    let (env, dbc) = driver_connect_to_database(&format!(
        "Driver={{DuckDB Driver}};enable_external_access=false;allowed_directories=['{dir_allowed_1}', '{dir_allowed_2}']"
    ));

    let hstmt = alloc_stmt(dbc);

    // Check read from allowed path
    check_read_file(
        hstmt,
        &format!("{dir_allowed_1}/foo.txt"),
        SQL_SUCCESS,
        "",
        "",
    );

    // Check read from unallowed path
    check_read_file(
        hstmt,
        &format!("{dir_not_allowed_1}/foo.txt"),
        SQL_ERROR,
        "42000",
        "Permission Error: Cannot access file",
    );

    // Cleanup
    std::fs::remove_dir(&dir_allowed_1).unwrap();
    std::fs::remove_dir(&dir_not_allowed_1).unwrap();

    close_and_free_stmt(hstmt);

    disconnect_from_database(env, dbc);
}
