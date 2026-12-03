use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// SQL_DBMS_VER has to be the version the engine itself reports
fn connect_and_get_library_version() -> (SQLHANDLE, SQLHANDLE, String) {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    // The version according to the engine
    let mut expected_buf = vec![0u8; 64];
    let mut expected_len: SQLLEN = 0;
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
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT library_version FROM pragma_version()").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_CHAR,
            expected_buf.as_mut_ptr().cast(),
            expected_buf.len() as SQLLEN,
            &mut expected_len
        );
    }
    let expected = String::from_utf8_lossy(&expected_buf[..expected_len as usize]).into_owned();
    assert!(!expected.is_empty());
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
    (env, dbc, expected)
}

#[test]
fn test_sqlgetinfo_sql_dbms_ver_sqlgetinfo() {
    let (env, dbc, expected) = connect_and_get_library_version();

    let mut buf = vec![b'x'; 64];
    let mut len: SQLSMALLINT = -1;
    let ret = unsafe {
        SQLGetInfo(
            dbc,
            SQL_DBMS_VER,
            buf.as_mut_ptr().cast(),
            buf.len() as SQLSMALLINT,
            &mut len,
        )
    };
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len, expected.len() as SQLSMALLINT);
    assert_eq!(convert_to_string(&buf), expected);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlgetinfo_sql_dbms_ver_sqlgetinfo_length_only() {
    let (env, dbc, expected) = connect_and_get_library_version();

    let mut len: SQLSMALLINT = -1;
    let ret = unsafe { SQLGetInfo(dbc, SQL_DBMS_VER, null_mut(), 0, &mut len) };
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len, expected.len() as SQLSMALLINT);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlgetinfo_sql_dbms_ver_sqlgetinfow() {
    let (env, dbc, expected) = connect_and_get_library_version();

    let mut len: SQLSMALLINT = -1;
    let ret = unsafe { SQLGetInfoW(dbc, SQL_DBMS_VER, null_mut(), 0, &mut len) };
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len, (expected.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT);

    disconnect_from_database(env, dbc);
}
