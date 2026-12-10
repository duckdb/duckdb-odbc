//! The shared test helpers: result checks, connections, string conversions and test files.
//!
//! The helpers are safe functions: they only pass handles on to the driver, which validates them.

// Handles are opaque to the helpers, which never dereference them.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_void};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::sync::OnceLock;

use odbc_defs::odbcinst::SQLWritePrivateProfileString;
use odbc_defs::*;

use crate::driver::*;
use crate::serial::{SerialGuard, serial};
use crate::temp_directory::process_scratch_dir;

/// Asserts that `ret` is `SQL_SUCCESS` or `SQL_SUCCESS_WITH_INFO`, printing `msg` and the return code otherwise.
/// On `SQL_ERROR` with a non-null `hstmt`, also prints the statement's diagnostics.
#[track_caller]
pub fn odbc_check(ret: SQLRETURN, msg: &str, hstmt: SQLHANDLE) {
    match ret {
        SQL_SUCCESS => return,
        SQL_SUCCESS_WITH_INFO => eprintln!("{msg}: Success with info"),
        SQL_ERROR => eprintln!("{msg}: Error: Error"),
        SQL_NO_DATA => eprintln!("{msg}: Error: no data"),
        SQL_INVALID_HANDLE => eprintln!("{msg}: Error: invalid handle"),
        _ => eprintln!("{msg}: Unexpected return value"),
    }
    if ret == SQL_ERROR && !hstmt.is_null() {
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        println!("{message}");
    }
    assert!(SQL_SUCCEEDED(ret), "{msg}: return code {ret}");
}

/// Calls `$func($args...)` and checks its return code with [`odbc_check`]`($msg, $hstmt)`.
///
/// `$hstmt` is evaluated before the call, `$msg` is anything `AsRef<str>`. The call needs an `unsafe` context,
/// like a direct call.
#[macro_export]
macro_rules! execute_and_check {
    ($msg:expr, $hstmt:expr, $func:path $(, $arg:expr)* $(,)?) => {{
        let hstmt: $crate::SQLHANDLE = $hstmt;
        let ret = $func($($arg),*);
        $crate::odbc_check(ret, ::core::convert::AsRef::<str>::as_ref(&$msg), hstmt);
    }};
}

/// More records than any test produces. A driver that answers every record number (e.g. on a handle type mismatch)
/// never returns `SQL_NO_DATA`, so the diagnostic readers fail there instead of looping forever.
const MAX_DIAG_RECORDS: SQLSMALLINT = 1000;

/// Reads every diagnostic record of `handle` with `SQLGetDiagRec`: `state` becomes the SQLSTATE of the last
/// record and each message is appended to `message`.
#[track_caller]
pub fn access_diagnostic(
    state: &mut String,
    message: &mut String,
    handle: SQLHANDLE,
    handle_type: SQLSMALLINT,
) {
    let mut sqlstate = [0 as SQLCHAR; 6];
    let mut native_error: SQLINTEGER = 0;
    let mut text_length: SQLSMALLINT = 0;
    let mut rec_num: SQLSMALLINT = 0;
    let mut ret = SQL_SUCCESS;

    while SQL_SUCCEEDED(ret) {
        assert!(
            rec_num < MAX_DIAG_RECORDS,
            "SQLGetDiagRec returned a record for every record number up to {MAX_DIAG_RECORDS}"
        );
        rec_num += 1;
        let mut message_text = vec![0 as SQLCHAR; 256];
        ret = unsafe {
            SQLGetDiagRec(
                handle_type,
                handle,
                rec_num,
                sqlstate.as_mut_ptr(),
                &mut native_error,
                message_text.as_mut_ptr(),
                message_text.len() as SQLSMALLINT,
                &mut text_length,
            )
        };
        // The message was truncated: fetch the record again with a buffer that fits it.
        if ret == SQL_SUCCESS_WITH_INFO && text_length as usize >= message_text.len() {
            message_text.resize(text_length as usize + 1, 0);
            ret = unsafe {
                SQLGetDiagRec(
                    handle_type,
                    handle,
                    rec_num,
                    sqlstate.as_mut_ptr(),
                    &mut native_error,
                    message_text.as_mut_ptr(),
                    message_text.len() as SQLSMALLINT,
                    &mut text_length,
                )
            };
        }
        if SQL_SUCCEEDED(ret) {
            *state = convert_to_string(&sqlstate);
            message.push_str(&convert_to_string(&message_text));
        }
    }

    if ret != SQL_NO_DATA {
        odbc_check(ret, "SQLGetDiagRec", handle);
    }
}

/// Like [`access_diagnostic`] with `SQLGetDiagRecW`, except that `message` becomes the last record's message.
#[track_caller]
pub fn access_diagnostic_wide(
    state: &mut String,
    message: &mut String,
    handle: SQLHANDLE,
    handle_type: SQLSMALLINT,
) {
    let mut sqlstate = [0 as SQLWCHAR; 6];
    let mut native_error: SQLINTEGER = 0;
    let mut text_length: SQLSMALLINT = 0;
    let mut rec_num: SQLSMALLINT = 0;
    let mut ret = SQL_SUCCESS;

    while SQL_SUCCEEDED(ret) {
        assert!(
            rec_num < MAX_DIAG_RECORDS,
            "SQLGetDiagRecW returned a record for every record number up to {MAX_DIAG_RECORDS}"
        );
        rec_num += 1;
        let mut message_text = vec![0 as SQLWCHAR; 256];
        ret = unsafe {
            SQLGetDiagRecW(
                handle_type,
                handle,
                rec_num,
                sqlstate.as_mut_ptr(),
                &mut native_error,
                message_text.as_mut_ptr(),
                message_text.len() as SQLSMALLINT,
                &mut text_length,
            )
        };
        // The message was truncated: fetch the record again with a buffer that fits it.
        if ret == SQL_SUCCESS_WITH_INFO && text_length as usize >= message_text.len() {
            message_text.resize(text_length as usize + 1, 0);
            ret = unsafe {
                SQLGetDiagRecW(
                    handle_type,
                    handle,
                    rec_num,
                    sqlstate.as_mut_ptr(),
                    &mut native_error,
                    message_text.as_mut_ptr(),
                    message_text.len() as SQLSMALLINT,
                    &mut text_length,
                )
            };
        }
        if SQL_SUCCEEDED(ret) {
            *state = convert_to_string(&sqlstate);
            *message = convert_to_string(&message_text);
        }
    }

    if ret != SQL_NO_DATA {
        odbc_check(ret, "SQLGetDiagRecW", null_mut());
    }
}

/// Gets column `col_num` of the current row as `SQL_C_CHAR` (256-byte buffer) and asserts it equals
/// `expected_content`; NULL must be expected as `""`.
#[track_caller]
pub fn data_check(hstmt: SQLHSTMT, col_num: SQLUSMALLINT, expected_content: &str) {
    let mut content = [0 as SQLCHAR; 256];
    let mut content_len: SQLLEN = 0;

    let ret = unsafe {
        SQLGetData(
            hstmt,
            col_num,
            SQL_C_CHAR,
            content.as_mut_ptr().cast(),
            size_of_val(&content) as SQLLEN,
            &mut content_len,
        )
    };
    odbc_check(ret, "SQLGetData", hstmt);
    if content_len == SQL_NULL_DATA {
        assert!(
            expected_content.is_empty(),
            "NULL, expected {expected_content:?}"
        );
        return;
    }
    assert_eq!(convert_to_string(&content), expected_content);
}

/// Like [`data_check`] with `SQL_C_WCHAR` (256 characters).
#[track_caller]
pub fn data_check_wide(hstmt: SQLHSTMT, col_num: SQLUSMALLINT, expected_content: &str) {
    let mut content = vec![0 as SQLWCHAR; 256];
    let mut content_len: SQLLEN = -1;

    let ret = unsafe {
        SQLGetData(
            hstmt,
            col_num,
            SQL_C_WCHAR,
            content.as_mut_ptr().cast(),
            (content.len() * size_of::<SQLWCHAR>()) as SQLLEN,
            &mut content_len,
        )
    };
    odbc_check(ret, "SQLGetData (wide)", hstmt);
    if content_len == SQL_NULL_DATA {
        assert!(
            expected_content.is_empty(),
            "NULL, expected {expected_content:?}"
        );
        return;
    }
    assert_eq!(convert_to_string(&content), expected_content);
}

/// Checks `SQLDescribeCol` and `SQLDescribeColW` of column `col_num` against the expected values; an empty
/// name or a zero skips that check.
#[allow(clippy::too_many_arguments)]
#[track_caller]
pub fn metadata_check(
    hstmt: SQLHSTMT,
    col_num: SQLUSMALLINT,
    expected_col_name: &str,
    expected_col_name_len: SQLSMALLINT,
    expected_col_data_type: SQLSMALLINT,
    expected_col_size: SQLULEN,
    expected_col_decimal_digits: SQLSMALLINT,
    expected_col_nullable: SQLSMALLINT,
) {
    let check = |col_name: String,
                 col_name_len: SQLSMALLINT,
                 col_type: SQLSMALLINT,
                 col_size: SQLULEN,
                 col_decimal_digits: SQLSMALLINT,
                 col_nullable: SQLSMALLINT| {
        if !expected_col_name.is_empty() {
            assert_eq!(expected_col_name, col_name);
        }
        if expected_col_name_len != 0 {
            assert_eq!(col_name_len, expected_col_name_len);
        }
        if expected_col_data_type != 0 {
            assert_eq!(col_type, expected_col_data_type);
        }
        if expected_col_size != 0 {
            assert_eq!(col_size, expected_col_size);
        }
        if expected_col_decimal_digits != 0 {
            assert_eq!(col_decimal_digits, expected_col_decimal_digits);
        }
        if expected_col_nullable != 0 {
            assert_eq!(col_nullable, expected_col_nullable);
        }
    };

    let mut col_name_len: SQLSMALLINT = 0;
    let mut col_type: SQLSMALLINT = 0;
    let mut col_size: SQLULEN = 0;
    let mut col_decimal_digits: SQLSMALLINT = 0;
    let mut col_nullable: SQLSMALLINT = 0;

    let mut col_name = [0 as SQLCHAR; 256];
    let ret = unsafe {
        SQLDescribeCol(
            hstmt,
            col_num,
            col_name.as_mut_ptr(),
            size_of_val(&col_name) as SQLSMALLINT,
            &mut col_name_len,
            &mut col_type,
            &mut col_size,
            &mut col_decimal_digits,
            &mut col_nullable,
        )
    };
    odbc_check(ret, "SQLDescribeCol", hstmt);
    check(
        convert_to_string(&col_name),
        col_name_len,
        col_type,
        col_size,
        col_decimal_digits,
        col_nullable,
    );

    let mut col_name_len: SQLSMALLINT = 0;
    let mut col_type: SQLSMALLINT = 0;
    let mut col_size: SQLULEN = 0;
    let mut col_decimal_digits: SQLSMALLINT = 0;
    let mut col_nullable: SQLSMALLINT = 0;

    // The buffer length is in bytes rather than characters, so the driver must not write past 256 characters.
    let mut col_name = [0 as SQLWCHAR; 512];
    let ret = unsafe {
        SQLDescribeColW(
            hstmt,
            col_num,
            col_name.as_mut_ptr(),
            (256 * size_of::<SQLWCHAR>()) as SQLSMALLINT,
            &mut col_name_len,
            &mut col_type,
            &mut col_size,
            &mut col_decimal_digits,
            &mut col_nullable,
        )
    };
    odbc_check(ret, "SQLDescribeColW", null_mut());
    check(
        convert_to_string(&col_name),
        col_name_len,
        col_type,
        col_size,
        col_decimal_digits,
        col_nullable,
    );
}

/// Allocates an environment (ODBC 3) and a connection, and connects with `SQLDriverConnect`.
///
/// The connection string is `extra_params`, or `DSN=duckdbmemory` when empty; a non-empty
/// `$COMMON_CONNECTION_STRING_FOR_REGRESSION_TEST` is merged in. Returns `(env, dbc)`.
#[track_caller]
pub fn driver_connect_to_database(extra_params: &str) -> (SQLHANDLE, SQLHANDLE) {
    let default_dsn = "duckdbmemory";
    let env_var = std::env::var("COMMON_CONNECTION_STRING_FOR_REGRESSION_TEST").unwrap_or_default();
    let dsn = match (env_var.is_empty(), extra_params.is_empty()) {
        (false, false) => format!("{extra_params};{env_var};{extra_params}"),
        (false, true) => format!("DSN={default_dsn};{env_var}"),
        (true, false) => extra_params.to_string(),
        (true, true) => format!("DSN={default_dsn}"),
    };
    let mut str = [0 as SQLCHAR; 1024];
    let mut strl: SQLSMALLINT = 0;

    let (env, dbc) = allocate_connection();
    unsafe {
        execute_and_check!(
            "SQLDriverConnect",
            null_mut(),
            SQLDriverConnect,
            dbc,
            null_mut(),
            convert_to_sqlchar(&dsn).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            str.as_mut_ptr(),
            size_of_val(&str) as SQLSMALLINT,
            &mut strl,
            SQL_DRIVER_COMPLETE
        );
    }
    (env, dbc)
}

/// Allocates an environment (ODBC 3) and a connection, and connects to the DSN `DuckDB` with `SQLConnect`.
/// Returns `(env, dbc)`.
#[track_caller]
pub fn connect_to_database() -> (SQLHANDLE, SQLHANDLE) {
    let dsn = "DuckDB";
    let (env, dbc) = allocate_connection();
    unsafe {
        execute_and_check!(
            "SQLConnect",
            null_mut(),
            SQLConnect,
            dbc,
            convert_to_sqlchar(dsn).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            0
        );
    }
    (env, dbc)
}

/// Allocates an environment (ODBC 3) and a connection, without connecting. Returns `(env, dbc)`.
#[track_caller]
pub fn allocate_connection() -> (SQLHANDLE, SQLHANDLE) {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        let ret = SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env);
        assert_eq!(ret, SQL_SUCCESS);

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

/// Frees the environment, then disconnects and frees the connection: the driver must allow this order.
#[track_caller]
pub fn disconnect_from_database(env: SQLHANDLE, dbc: SQLHANDLE) {
    unsafe {
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );
        execute_and_check!("SQLDisconnect", null_mut(), SQLDisconnect, dbc);
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_DBC)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_DBC,
            dbc
        );
    }
}

/// Runs `query` with `SQLExecDirect` and checks it succeeds.
#[track_caller]
pub fn exec_sql(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            format!("SQLExecDirect ({query})"),
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

/// Runs `query` with `SQLExecDirectW` and checks it succeeds.
#[track_caller]
pub fn exec_sql_wide(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            format!("SQLExecDirectW ({query})"),
            hstmt,
            SQLExecDirectW,
            hstmt,
            convert_to_sqlwchar_nts(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

/// Runs `query`, fetches its first row and asserts that its first column is `expected` (see [`data_check`]).
#[track_caller]
pub fn check_query_value(hstmt: SQLHSTMT, query: &str, expected: &str) {
    exec_sql(hstmt, query);
    unsafe {
        execute_and_check!(format!("SQLFetch ({query})"), hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, expected);
}

/// Prepares `query` with `SQLPrepare` and checks it succeeds.
#[track_caller]
pub fn prepare(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            format!("SQLPrepare ({query})"),
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

/// Allocates a statement on `dbc` and checks it succeeds.
#[track_caller]
pub fn alloc_statement(dbc: SQLHDBC) -> SQLHSTMT {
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

/// Closes the cursor of `hstmt` (`SQLFreeStmt` with `SQL_CLOSE`) and checks it succeeds.
#[track_caller]
pub fn close_cursor(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
}

/// Frees `hstmt` with `SQLFreeHandle`, without closing its cursor first, and checks it succeeds.
#[track_caller]
pub fn free_statement(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

/// Closes the cursor of `hstmt`, then frees it.
#[track_caller]
pub fn close_and_free_statement(hstmt: SQLHSTMT) {
    close_cursor(hstmt);
    free_statement(hstmt);
}

/// Allocates a descriptor on `dbc` and checks it succeeds.
#[track_caller]
pub fn alloc_desc(dbc: SQLHDBC) -> SQLHDESC {
    let mut desc: SQLHDESC = null_mut();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (DESC)",
            dbc,
            SQLAllocHandle,
            SQL_HANDLE_DESC,
            dbc,
            &mut desc
        );
    }
    desc
}

/// The descriptor handle of the statement attribute `attribute` (e.g. `SQL_ATTR_APP_ROW_DESC`).
#[track_caller]
pub fn get_desc_handle(hstmt: SQLHSTMT, attribute: SQLINTEGER) -> SQLHDESC {
    let mut desc: SQLHDESC = null_mut();
    unsafe {
        execute_and_check!(
            "SQLGetStmtAttr",
            hstmt,
            SQLGetStmtAttr,
            hstmt,
            attribute,
            (&raw mut desc).cast(),
            0,
            null_mut()
        );
    }
    desc
}

/// Creates the tables `test_table_1`, `bool_table`, `bytea_table`, `decimal_table`, `interval_table`,
/// `lo_test_table`, `ducks.test_table_2` and the view `test_view`.
#[track_caller]
pub fn initialize_database(hstmt: SQLHSTMT) {
    exec_sql(hstmt, "DROP TABLE IF EXISTS test_table_1;");
    exec_sql(
        hstmt,
        "CREATE TABLE test_table_1 (id integer PRIMARY KEY, t varchar(20));",
    );
    exec_sql(hstmt, "INSERT INTO test_table_1 VALUES (1, 'foo');");
    exec_sql(hstmt, "INSERT INTO test_table_1 VALUES (2, 'bar');");
    exec_sql(hstmt, "INSERT INTO test_table_1 VALUES (3, 'foobar');");

    exec_sql(hstmt, "DROP TABLE IF EXISTS bool_table;");
    exec_sql(
        hstmt,
        "CREATE TABLE bool_table (id integer, t varchar(5), b boolean);",
    );
    exec_sql(hstmt, "INSERT INTO bool_table VALUES (1, 'yeah', true);");
    exec_sql(hstmt, "INSERT INTO bool_table VALUES (2, 'yes', true);");
    exec_sql(hstmt, "INSERT INTO bool_table VALUES (3, 'true', true);");
    exec_sql(hstmt, "INSERT INTO bool_table VALUES (4, 'false', false);");
    exec_sql(hstmt, "INSERT INTO bool_table VALUES (5, 'not', false);");

    exec_sql(hstmt, "DROP TABLE IF EXISTS bytea_table;");
    exec_sql(hstmt, "CREATE TABLE bytea_table (id integer, t blob);");
    exec_sql(
        hstmt,
        r"INSERT INTO bytea_table VALUES (1, '\x01\x02\x03\x04\x05\x06\x07\x10'::blob);",
    );
    exec_sql(hstmt, "INSERT INTO bytea_table VALUES (2, 'bar');");
    exec_sql(hstmt, "INSERT INTO bytea_table VALUES (3, 'foobar');");
    exec_sql(hstmt, "INSERT INTO bytea_table VALUES (4, 'foo');");
    exec_sql(hstmt, "INSERT INTO bytea_table VALUES (5, 'barf');");

    exec_sql(hstmt, "DROP TABLE IF EXISTS decimal_table;");
    exec_sql(hstmt, "CREATE TABLE decimal_table (col1 DECIMAL(15,2));");

    exec_sql(hstmt, "DROP TABLE IF EXISTS interval_table;");
    exec_sql(
        hstmt,
        "CREATE TABLE interval_table(id integer, iv interval, d varchar(100));",
    );
    exec_sql(
        hstmt,
        "INSERT INTO interval_table VALUES (1, '1 day', 'one day');",
    );
    exec_sql(
        hstmt,
        "INSERT INTO interval_table VALUES (2, '10 seconds', 'ten secs');",
    );
    exec_sql(
        hstmt,
        "INSERT INTO interval_table VALUES (3, '100 years', 'hundred years');",
    );

    exec_sql(
        hstmt,
        "CREATE VIEW test_view AS SELECT * FROM test_table_1;",
    );

    exec_sql(
        hstmt,
        "CREATE TABLE lo_test_table (id int4, large_data blob);",
    );

    exec_sql(hstmt, "CREATE SCHEMA IF NOT EXISTS ducks;");
    exec_sql(hstmt, "DROP TABLE IF EXISTS ducks.test_table_2;");
    exec_sql(
        hstmt,
        "CREATE TABLE ducks.test_table_2 (id integer PRIMARY KEY, t varchar(20));",
    );
    exec_sql(hstmt, "INSERT INTO ducks.test_table_2 VALUES (1, 'quack');");
    exec_sql(
        hstmt,
        "INSERT INTO ducks.test_table_2 VALUES (2, 'quack quack');",
    );
    exec_sql(
        hstmt,
        "INSERT INTO ducks.test_table_2 VALUES (3, 'quack quack quack');",
    );
}

/// The column sizes the driver reports for some SQL types.
pub fn initialize_type_column_size_map() -> BTreeMap<SQLSMALLINT, SQLULEN> {
    BTreeMap::from([
        (SQL_VARCHAR, 8000),
        (SQL_CHAR, 0),
        (SQL_BIGINT, 19),
        (SQL_INTEGER, 10),
        (SQL_SMALLINT, 5),
    ])
}

/// A code unit of an ODBC string: `SQLCHAR` or `SQLWCHAR`.
pub trait OdbcChar: Copy + Default + PartialEq {
    fn decode(units: &[Self]) -> String;
}

impl OdbcChar for SQLCHAR {
    fn decode(units: &[Self]) -> String {
        String::from_utf8_lossy(units).into_owned()
    }
}

impl OdbcChar for SQLWCHAR {
    fn decode(units: &[Self]) -> String {
        String::from_utf16_lossy(units)
    }
}

/// `s` as a NUL-terminated `SQLCHAR` buffer, for `convert_to_sqlchar(s).as_mut_ptr()` with `SQL_NTS`.
pub fn convert_to_sqlchar(s: &str) -> Vec<SQLCHAR> {
    let mut buffer = Vec::with_capacity(s.len() + 1);
    buffer.extend_from_slice(s.as_bytes());
    buffer.push(0);
    buffer
}

/// `s` as UTF-16, without a NUL terminator.
pub fn convert_to_sqlwchar(s: &str) -> Vec<SQLWCHAR> {
    s.encode_utf16().collect()
}

/// `s` as NUL-terminated UTF-16.
pub fn convert_to_sqlwchar_nts(s: &str) -> Vec<SQLWCHAR> {
    s.encode_utf16().chain(Some(0)).collect()
}

/// The number of units in `buffer` before its first NUL (or all of them).
pub fn nul_terminated_len<C: OdbcChar>(buffer: &[C]) -> usize {
    buffer
        .iter()
        .position(|unit| *unit == C::default())
        .unwrap_or(buffer.len())
}

/// The string in `buffer` up to its first NUL (or its end); invalid UTF-8/UTF-16 becomes U+FFFD.
pub fn convert_to_string<C: OdbcChar>(buffer: &[C]) -> String {
    C::decode(&buffer[..nul_terminated_len(buffer)])
}

/// A value that ODBC passes in place of a `SQLPOINTER` (attribute values) or a C string.
pub trait IntoSqlPointer {
    fn into_sqlpointer(self) -> SQLPOINTER;
}

macro_rules! integer_into_sqlpointer {
    ($($ty:ty),*) => {$(
        impl IntoSqlPointer for $ty {
            fn into_sqlpointer(self) -> SQLPOINTER {
                std::ptr::without_provenance_mut(self as usize)
            }
        }
    )*};
}

integer_into_sqlpointer!(u8, u16, u32, u64, usize, i8, i16, i32, i64, isize);

impl IntoSqlPointer for &CStr {
    fn into_sqlpointer(self) -> SQLPOINTER {
        self.as_ptr().cast_mut().cast::<c_void>()
    }
}

/// An integer as a `SQLPOINTER` (`convert_to_sqlpointer(SQL_OV_ODBC3)`), or a C string literal
/// (`convert_to_sqlpointer(c"foo")`).
pub fn convert_to_sqlpointer(value: impl IntoSqlPointer) -> SQLPOINTER {
    value.into_sqlpointer()
}

/// The first `precision` hex digits (upper case) of the bytes `val`, two digits per byte.
pub fn convert_hex_to_string(val: &[SQLCHAR], precision: usize) -> String {
    let mut hex = String::new();
    for byte in val.iter().take(precision) {
        write!(hex, "{byte:02X}").unwrap();
    }
    hex.truncate(precision);
    hex
}

/// The path of a copy of `test/sql/storage_version/storage_version.db` private to this test process.
///
/// Tests may open it read-write and create files next to it (`get_tester_directory() + "test.duckdb"`).
pub fn get_tester_directory() -> String {
    static COPY: OnceLock<String> = OnceLock::new();
    COPY.get_or_init(|| {
        let source = workspace_dir().join("test/sql/storage_version/storage_version.db");
        if !source.is_file() {
            panic!(
                "Could not find storage_version.db file at {}",
                source.display()
            );
        }
        let copy = format!("{}/storage_version.db", process_scratch_dir());
        std::fs::copy(&source, &copy).expect("copy storage_version.db");
        copy
    })
    .clone()
}

/// The root of the cargo workspace (the repository).
pub fn workspace_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace directory")
}

/// Writes `text` to `file_path`, replacing the file; panics on failure.
pub fn write_string_to_file(file_path: impl AsRef<Path>, text: &str) {
    let file_path = file_path.as_ref();
    std::fs::write(file_path, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", file_path.display()));
}

/// Sets entries of the `[DuckDB]` section of the user `odbc.ini` and removes them again on drop.
///
/// Holds [`serial`] while it lives. The user `odbc.ini` is a per-process copy (see the crate docs).
pub struct UserOdbcIni {
    entries: Vec<(CString, CString)>,
    _serial: SerialGuard,
}

impl UserOdbcIni {
    pub fn new(entries: &[(&str, &str)]) -> Self {
        let serial = serial();
        load_driver();
        let entries: Vec<(CString, CString)> = entries
            .iter()
            .map(|(key, value)| (CString::new(*key).unwrap(), CString::new(*value).unwrap()))
            .collect();
        for (key, value) in &entries {
            unsafe {
                SQLWritePrivateProfileString(
                    c"DuckDB".as_ptr(),
                    key.as_ptr(),
                    value.as_ptr(),
                    c"odbc.ini".as_ptr(),
                );
            }
        }
        Self {
            entries,
            _serial: serial,
        }
    }
}

impl Drop for UserOdbcIni {
    fn drop(&mut self) {
        for (key, _) in &self.entries {
            // A null string deletes the entry, an empty one would leave it in place.
            unsafe {
                SQLWritePrivateProfileString(
                    c"DuckDB".as_ptr(),
                    key.as_ptr(),
                    std::ptr::null(),
                    c"odbc.ini".as_ptr(),
                );
            }
        }
    }
}

/// Points `$ODBCINI` at a per-process copy of the user `odbc.ini`, so tests that write it cannot affect other
/// test processes or the user's file. Unix only: Windows keeps DSNs in the registry.
pub(crate) fn isolate_user_odbc_ini() {
    #[cfg(unix)]
    {
        let source = std::env::var_os("ODBCINI")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".odbc.ini")));
        let copy = format!("{}/odbc.ini", process_scratch_dir());
        match source {
            Some(source) if source.is_file() => std::fs::copy(&source, &copy).map(|_| ()),
            _ => std::fs::write(&copy, ""),
        }
        .unwrap_or_else(|error| panic!("create {copy}: {error}"));
        // SAFETY: runs before the driver is loaded and before any use of the installer library (UserOdbcIni
        // loads the driver first), so no thread reads the environment outside of std's lock.
        unsafe { std::env::set_var("ODBCINI", &copy) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversions() {
        assert_eq!(convert_to_sqlchar("ab"), b"ab\0");
        assert_eq!(convert_to_sqlwchar("é"), [0xE9]);
        assert_eq!(convert_to_sqlwchar_nts("a"), [0x61, 0]);
        assert_eq!(convert_to_string(b"ab\0cd"), "ab");
        assert_eq!(
            convert_to_string(&[0x61 as SQLWCHAR, 0xD800, 0]),
            "a\u{FFFD}"
        );
        assert_eq!(convert_to_sqlpointer(SQL_OV_ODBC3) as usize, 3);
        assert_eq!(convert_to_sqlpointer(-1i32) as usize, usize::MAX);
        assert_eq!(convert_hex_to_string(&[0x0A, 0xBC, 0x01], 3), "0AB");
    }
}
