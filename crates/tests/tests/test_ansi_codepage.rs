//! The encoding of the SQL_C_CHAR data: the SQL_ATTR_ANSI_APP attribute and the 'ansi_codepage' connection option.

use std::ffi::CStr;
use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// 'Regularização' with c-cedilla (U+00E7) and a-tilde (U+00E3)
const TEXT_QUERY: &str = "SELECT 'Regulariza' || chr(231) || chr(227) || 'o'";
const TEXT_UTF8: &str = "Regulariza\u{e7}\u{e3}o";

/// When the driver manager tells the driver that the application uses the ANSI API.
#[derive(Clone, Copy, PartialEq)]
enum AnsiApp {
    NotSet,
    BeforeConnect,
    AfterConnect,
}

#[track_caller]
fn set_ansi_app(dbc: SQLHANDLE, ansi_app: bool) {
    let value = if ansi_app { SQL_AA_TRUE } else { SQL_AA_FALSE };
    unsafe {
        execute_and_check!(
            "SQLSetConnectAttr (SQL_ATTR_ANSI_APP)",
            null_mut(),
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_ANSI_APP,
            convert_to_sqlpointer(value),
            0
        );
    }
}

#[track_caller]
fn alloc_handles() -> (SQLHANDLE, SQLHANDLE) {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        assert_eq!(
            SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env),
            SQL_SUCCESS
        );
        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0
        );
        execute_and_check!(
            "SQLAllocHandle (DBC)",
            null_mut(),
            SQLAllocHandle,
            SQL_HANDLE_DBC,
            env,
            &mut dbc
        );
    }
    (env, dbc)
}

fn driver_connect(dbc: SQLHANDLE, options: &str) -> SQLRETURN {
    unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(&format!("DSN=duckdbmemory;{options}")).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_COMPLETE,
        )
    }
}

#[track_caller]
fn connect(options: &str, ansi_app: AnsiApp) -> (SQLHANDLE, SQLHANDLE) {
    let (env, dbc) = alloc_handles();
    if ansi_app == AnsiApp::BeforeConnect {
        set_ansi_app(dbc, true);
    }
    odbc_check(driver_connect(dbc, options), "SQLDriverConnect", null_mut());
    if ansi_app == AnsiApp::AfterConnect {
        set_ansi_app(dbc, true);
    }
    (env, dbc)
}

#[track_caller]
fn connect_fails(options: &str, expected_message: &str) {
    let (env, dbc) = alloc_handles();
    assert_eq!(driver_connect(dbc, options), SQL_ERROR);

    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    assert_eq!(state, "HY024");
    assert!(message.contains("ansi_codepage"), "{message}");
    assert!(message.contains(expected_message), "{message}");

    unsafe {
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_DBC)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_DBC,
            dbc
        );
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );
    }
}

#[track_caller]
fn alloc_stmt(dbc: SQLHANDLE) -> SQLHSTMT {
    let mut hstmt: SQLHSTMT = null_mut();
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

#[track_caller]
fn free_stmt(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

#[track_caller]
fn exec_and_fetch(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
}

/// The bytes of the 0-terminated string in `buf`.
#[track_caller]
fn text(buf: &[SQLCHAR]) -> &[u8] {
    CStr::from_bytes_until_nul(buf).unwrap().to_bytes()
}

/// The first column of the current row, read with SQLGetData as SQL_C_CHAR.
#[track_caller]
fn get_char(hstmt: SQLHSTMT) -> Vec<u8> {
    let mut buf = [0 as SQLCHAR; 256];
    let mut len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_CHAR,
            buf.as_mut_ptr().cast(),
            size_of_val(&buf) as SQLLEN,
            &mut len
        );
    }
    let value = text(&buf);
    assert_eq!(value.len() as SQLLEN, len);
    value.to_vec()
}

/// Runs the query and fetches its only value with SQLGetData as SQL_C_CHAR.
#[track_caller]
fn fetch_char(dbc: SQLHANDLE, query: &str) -> Vec<u8> {
    let hstmt = alloc_stmt(dbc);
    exec_and_fetch(hstmt, query);
    let value = get_char(hstmt);
    free_stmt(hstmt);
    value
}

/// The text in the code page of the narrow character data of the process.
#[cfg(not(windows))]
fn text_in_system_codepage() -> Vec<u8> {
    TEXT_UTF8.into()
}

#[cfg(windows)]
fn text_in_system_codepage() -> Vec<u8> {
    use std::ffi::{c_char, c_int};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn WideCharToMultiByte(
            code_page: u32,
            flags: u32,
            wide_char_str: *const u16,
            wide_char_len: c_int,
            multi_byte_str: *mut c_char,
            multi_byte_len: c_int,
            default_char: *const c_char,
            used_default_char: *mut c_int,
        ) -> c_int;
    }

    const CP_ACP: u32 = 0;
    let utf16: Vec<u16> = TEXT_UTF8.encode_utf16().collect();
    let mut buf = [0u8; 64];
    let len = unsafe {
        WideCharToMultiByte(
            CP_ACP,
            0,
            utf16.as_ptr(),
            utf16.len() as c_int,
            buf.as_mut_ptr().cast(),
            buf.len() as c_int,
            std::ptr::null(),
            null_mut(),
        )
    };
    assert!(len > 0);
    buf[..len as usize].to_vec()
}

#[test]
fn test_sql_c_char_data_is_utf8_unless_the_application_is_ansi() {
    for options in [
        "",
        "ansi_codepage=auto",
        "ansi_codepage=AUTO",
        "ansi_codepage=",
    ] {
        let (env, dbc) = connect(options, AnsiApp::NotSet);
        assert_eq!(fetch_char(dbc, TEXT_QUERY), TEXT_UTF8.as_bytes());
        disconnect_from_database(env, dbc);
    }
}

#[test]
fn test_sql_c_char_data_of_an_ansi_application_is_in_the_system_codepage() {
    for ansi_app in [AnsiApp::BeforeConnect, AnsiApp::AfterConnect] {
        let (env, dbc) = connect("", ansi_app);
        assert_eq!(fetch_char(dbc, TEXT_QUERY), text_in_system_codepage());
        // ASCII is the same in any code page
        assert_eq!(fetch_char(dbc, "SELECT 'abc'"), b"abc");
        assert_eq!(fetch_char(dbc, "SELECT 42"), b"42");

        // the application is not ANSI anymore
        set_ansi_app(dbc, false);
        assert_eq!(fetch_char(dbc, TEXT_QUERY), TEXT_UTF8.as_bytes());
        disconnect_from_database(env, dbc);
    }
}

#[test]
fn test_ansi_codepage_option_forces_utf8() {
    for options in [
        "ansi_codepage=utf8",
        "ansi_codepage=UTF-8",
        "ansi_codepage=65001",
    ] {
        for ansi_app in [
            AnsiApp::NotSet,
            AnsiApp::BeforeConnect,
            AnsiApp::AfterConnect,
        ] {
            let (env, dbc) = connect(options, ansi_app);
            assert_eq!(fetch_char(dbc, TEXT_QUERY), TEXT_UTF8.as_bytes());
            disconnect_from_database(env, dbc);
        }
    }
}

#[test]
fn test_ansi_codepage_option_forces_the_system_codepage() {
    for ansi_app in [AnsiApp::NotSet, AnsiApp::BeforeConnect] {
        let (env, dbc) = connect("ansi_codepage=system", ansi_app);
        assert_eq!(fetch_char(dbc, TEXT_QUERY), text_in_system_codepage());
        disconnect_from_database(env, dbc);
    }
}

#[test]
fn test_ansi_codepage_option_invalid_values() {
    connect_fails("ansi_codepage=latin1", "Invalid value 'latin1'");
    connect_fails("ansi_codepage=-1252", "Invalid value '-1252'");
    connect_fails("ansi_codepage=125200", "Invalid value '125200'");
    connect_fails("ansi_codepage=64999", "The code page 64999 ");
    // EBCDIC: ASCII characters are not left as is
    connect_fails("ansi_codepage=37", "The code page 37 ");
    #[cfg(not(windows))]
    connect_fails("ansi_codepage=1252", "on Windows only");
}

#[cfg(windows)]
const TEXT_CP1252: &[u8] = b"Regulariza\xe7\xe3o";

#[cfg(windows)]
#[test]
fn test_ansi_codepage_option_forces_a_codepage_for_the_results() {
    // the code page is used whether the application is ANSI or not
    for ansi_app in [AnsiApp::NotSet, AnsiApp::BeforeConnect] {
        let (env, dbc) = connect("ansi_codepage=1252", ansi_app);

        // SQLGetData
        assert_eq!(fetch_char(dbc, TEXT_QUERY), TEXT_CP1252);
        assert_eq!(fetch_char(dbc, "SELECT 'abc'"), b"abc");
        assert_eq!(fetch_char(dbc, "SELECT 42"), b"42");
        // Characters that the code page does not have: a CJK one and an emoji, which is replaced once for each of the
        // two UTF-16 code units it takes
        assert_eq!(
            fetch_char(dbc, "SELECT 'a' || chr(20013) || 'b' || chr(129414) || 'c'"),
            b"a?b??c"
        );
        // nor are they replaced with a similar character: a fullwidth apostrophe, and a with macron
        assert_eq!(
            fetch_char(dbc, "SELECT 'a' || chr(65287) || 'b' || chr(257) || 'c'"),
            b"a?b?c"
        );
        // the euro sign is a single byte in this code page
        assert_eq!(fetch_char(dbc, "SELECT chr(8364)"), b"\x80");

        let hstmt = alloc_stmt(dbc);
        let mut len: SQLLEN = 0;
        unsafe {
            // SQLBindCol
            let mut buf = [0 as SQLCHAR; 256];
            execute_and_check!(
                "SQLBindCol",
                hstmt,
                SQLBindCol,
                hstmt,
                1,
                SQL_C_CHAR,
                buf.as_mut_ptr().cast(),
                size_of_val(&buf) as SQLLEN,
                &mut len
            );
            exec_and_fetch(hstmt, TEXT_QUERY);
            assert_eq!(len, TEXT_CP1252.len() as SQLLEN);
            assert_eq!(text(&buf), TEXT_CP1252);
            execute_and_check!(
                "SQLFreeStmt (SQL_UNBIND)",
                hstmt,
                SQLFreeStmt,
                hstmt,
                SQL_UNBIND
            );
            execute_and_check!(
                "SQLFreeStmt (SQL_CLOSE)",
                hstmt,
                SQLFreeStmt,
                hstmt,
                SQL_CLOSE
            );

            // SQLGetData in parts: the lengths are the ones of the converted data
            exec_and_fetch(hstmt, TEXT_QUERY);
            let mut part = [0 as SQLCHAR; 12];
            let part_size = size_of_val(&part) as SQLLEN;
            let (first, second) = TEXT_CP1252.split_at(part.len() - 1);
            let mut get_part = || {
                let ret = SQLGetData(
                    hstmt,
                    1,
                    SQL_C_CHAR,
                    part.as_mut_ptr().cast(),
                    part_size,
                    &mut len,
                );
                (ret, len, text(&part).to_vec())
            };
            assert_eq!(
                get_part(),
                (
                    SQL_SUCCESS_WITH_INFO,
                    TEXT_CP1252.len() as SQLLEN,
                    first.to_vec()
                )
            );
            assert_eq!(
                get_part(),
                (SQL_SUCCESS, second.len() as SQLLEN, second.to_vec())
            );
            assert_eq!(get_part().0, SQL_NO_DATA);
            execute_and_check!(
                "SQLFreeStmt (SQL_CLOSE)",
                hstmt,
                SQLFreeStmt,
                hstmt,
                SQL_CLOSE
            );
        }

        // SQL_C_WCHAR data is not affected
        exec_and_fetch(hstmt, TEXT_QUERY);
        data_check_wide(hstmt, 1, TEXT_UTF8);

        free_stmt(hstmt);
        disconnect_from_database(env, dbc);
    }
}

#[cfg(windows)]
#[test]
fn test_ansi_codepage_option_forces_a_codepage_for_the_parameters() {
    let (env, dbc) = connect("ansi_codepage=1252", AnsiApp::NotSet);
    let hstmt = alloc_stmt(dbc);
    let mut param = [TEXT_CP1252, b"\0"].concat();
    let mut ind = SQL_NTS as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar(
                "SELECT ?::VARCHAR, ?::VARCHAR = 'Regulariza' || chr(231) || chr(227) || 'o'"
            )
            .as_mut_ptr(),
            SQL_NTS
        );
        for param_num in 1..=2 {
            execute_and_check!(
                "SQLBindParameter",
                hstmt,
                SQLBindParameter,
                hstmt,
                param_num,
                SQL_PARAM_INPUT,
                SQL_C_CHAR,
                SQL_VARCHAR,
                TEXT_CP1252.len() as SQLULEN,
                0,
                param.as_mut_ptr().cast(),
                param.len() as SQLLEN,
                &mut ind
            );
        }
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }

    // the parameter is stored in UTF-8
    data_check_wide(hstmt, 1, TEXT_UTF8);
    data_check_wide(hstmt, 2, "true");
    // and it is returned in the code page
    assert_eq!(get_char(hstmt), TEXT_CP1252);

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}
