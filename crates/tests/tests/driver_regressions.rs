//! Driver behaviour at the edges of the API: cancelling from another thread, setting the application descriptors of
//! a statement, text that is not UTF-8 (statement text, catalog function arguments, connection strings, odbc.ini
//! values, session init files), sharing a database opened through a symbolic link, the error of a runtime option the
//! engine refuses, the temporary directory of a database file, arrays of string parameters, negative buffer lengths
//! and the fields of an interval struct.
//! Every test except `sqlcancel_interrupts_a_query_running_on_another_thread` and
//! `connections_through_a_symbolic_link_share_the_database` fails against a driver that accepts any descriptor
//! handle, accepts invalid UTF-8 or reports it in other words (or opens a file named with the raw bytes), repeats the
//! error type of an error it reports through the engine, opens a database file without making it the instance's
//! database (spilling to `.tmp`), reads the elements of a parameter array at the wrong offsets, writes past a negative
//! buffer length or leaves the interval fields it does not set as they were.

use std::ffi::CString;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use duckdb_odbc_tests::*;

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
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

#[track_caller]
fn diagnostic(handle: SQLHANDLE, handle_type: SQLSMALLINT) -> (String, String) {
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, handle, handle_type);
    (state, message)
}

#[track_caller]
fn get_desc_handle(hstmt: SQLHSTMT, attribute: SQLINTEGER) -> SQLHDESC {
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

#[track_caller]
fn alloc_desc(dbc: SQLHANDLE) -> SQLHDESC {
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

// A handle that another thread of the test uses.
struct SharedHandle(SQLHANDLE);

// SAFETY: the driver allows SQLCancel on a statement another thread runs.
unsafe impl Sync for SharedHandle {}

impl SharedHandle {
    fn handle(&self) -> SQLHANDLE {
        self.0
    }
}

#[test]
fn sqlcancel_interrupts_a_query_running_on_another_thread() {
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    let shared = SharedHandle(hstmt);
    let done = AtomicBool::new(false);

    let ret = std::thread::scope(|scope| {
        scope.spawn(|| {
            // the query may not have started yet: cancel until it ends
            while !done.load(Ordering::SeqCst) {
                let ret = unsafe { SQLCancel(shared.handle()) };
                assert_eq!(ret, SQL_SUCCESS);
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        // runs for hours unless it is interrupted
        let ret = unsafe {
            SQLExecDirect(
                hstmt,
                convert_to_sqlchar(
                    "SELECT count(*) FROM range(1000000000) a, range(1000000000) b WHERE a.range + b.range < 0",
                )
                .as_mut_ptr(),
                SQL_NTS,
            )
        };
        done.store(true, Ordering::SeqCst);
        ret
    });
    assert_eq!(ret, SQL_ERROR);
    let (_, message) = diagnostic(hstmt, SQL_HANDLE_STMT);
    assert!(message.contains("Interrupted"), "{message}");

    // the statement and the connection are usable afterwards
    exec_sql(hstmt, "SELECT 42");
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, "42");

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[track_caller]
fn set_app_desc(hstmt: SQLHSTMT, attribute: SQLINTEGER, desc: SQLPOINTER) -> SQLRETURN {
    unsafe { SQLSetStmtAttr(hstmt, attribute, desc, 0) }
}

#[track_caller]
fn check_refused(hstmt: SQLHSTMT, attribute: SQLINTEGER, desc: SQLPOINTER, sqlstate: &str) {
    assert_eq!(set_app_desc(hstmt, attribute, desc), SQL_ERROR);
    assert_eq!(diagnostic(hstmt, SQL_HANDLE_STMT).0, sqlstate);
}

#[test]
fn sqlsetstmtattr_takes_only_explicit_descriptors_of_the_connection() {
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let (other_env, other_dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);
    let implicit_ard = get_desc_handle(hstmt, SQL_ATTR_APP_ROW_DESC);
    let implicit_apd = get_desc_handle(hstmt, SQL_ATTR_APP_PARAM_DESC);
    let explicit_desc = alloc_desc(dbc);
    let other_desc = alloc_desc(other_dbc);
    // readable memory that is not a handle
    let mut not_a_handle = [0u64; 64];

    for (attribute, implicit) in [
        (SQL_ATTR_APP_ROW_DESC, implicit_ard),
        (SQL_ATTR_APP_PARAM_DESC, implicit_apd),
    ] {
        // the implicit descriptors of another statement, and the implementation descriptors
        check_refused(
            hstmt,
            attribute,
            get_desc_handle(hstmt2, attribute),
            "HY017",
        );
        check_refused(
            hstmt,
            attribute,
            get_desc_handle(hstmt, SQL_ATTR_IMP_ROW_DESC),
            "HY017",
        );
        check_refused(hstmt, attribute, not_a_handle.as_mut_ptr().cast(), "HY024");
        check_refused(hstmt, attribute, other_desc, "HY024");
        assert_eq!(get_desc_handle(hstmt, attribute), implicit);

        assert_eq!(set_app_desc(hstmt, attribute, explicit_desc), SQL_SUCCESS);
        assert_eq!(get_desc_handle(hstmt, attribute), explicit_desc);
        // the statement's own implicit descriptor, or null, restores it
        assert_eq!(set_app_desc(hstmt, attribute, implicit), SQL_SUCCESS);
        assert_eq!(get_desc_handle(hstmt, attribute), implicit);
        assert_eq!(set_app_desc(hstmt, attribute, explicit_desc), SQL_SUCCESS);
        assert_eq!(set_app_desc(hstmt, attribute, null_mut()), SQL_SUCCESS);
        assert_eq!(get_desc_handle(hstmt, attribute), implicit);
    }

    unsafe {
        execute_and_check!(
            "SQLFreeHandle (DESC)",
            explicit_desc,
            SQLFreeHandle,
            SQL_HANDLE_DESC,
            explicit_desc
        );
        execute_and_check!(
            "SQLFreeHandle (DESC)",
            other_desc,
            SQLFreeHandle,
            SQL_HANDLE_DESC,
            other_desc
        );
    }
    free_stmt(hstmt2);
    free_stmt(hstmt);
    disconnect_from_database(other_env, other_dbc);
    disconnect_from_database(env, dbc);
}

#[test]
fn statement_text_that_is_not_utf8_is_refused() {
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    let mut latin1 = b"SELECT 'caf\xe9'\0".to_vec();

    let ret = unsafe { SQLExecDirect(hstmt, latin1.as_mut_ptr(), SQL_NTS) };
    assert_eq!(ret, SQL_ERROR);
    let (state, message) = diagnostic(hstmt, SQL_HANDLE_STMT);
    assert_eq!(state, "42000");
    assert!(message.contains("Input is not valid UTF-8"), "{message}");

    let ret = unsafe { SQLPrepare(hstmt, latin1.as_mut_ptr(), SQL_NTS) };
    assert_eq!(ret, SQL_ERROR);
    let (state, message) = diagnostic(hstmt, SQL_HANDLE_STMT);
    assert_eq!(state, "42000");
    assert!(message.contains("Input is not valid UTF-8"), "{message}");

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[track_caller]
fn alloc_connection() -> (SQLHANDLE, SQLHANDLE) {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        assert_eq!(
            SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env),
            SQL_SUCCESS
        );
        execute_and_check!(
            "SQLSetEnvAttr",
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

#[track_caller]
fn free_connection(env: SQLHANDLE, dbc: SQLHANDLE) {
    unsafe {
        assert_eq!(SQLFreeHandle(SQL_HANDLE_DBC, dbc), SQL_SUCCESS);
        assert_eq!(SQLFreeHandle(SQL_HANDLE_ENV, env), SQL_SUCCESS);
    }
}

#[test]
fn a_connection_string_that_is_not_utf8_is_refused() {
    let tmpdir = TempDirectory::new();
    let (env, dbc) = alloc_connection();
    let mut conn_str = format!("Database={}/caf", tmpdir.path).into_bytes();
    conn_str.extend_from_slice(b"\xe9.db\0");
    let ret = unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            conn_str.as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_NOPROMPT,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    let (state, message) = diagnostic(dbc, SQL_HANDLE_DBC);
    assert_eq!(state, "HY000");
    assert!(message.contains("Input is not valid UTF-8"), "{message}");
    // no database was created
    assert_eq!(std::fs::read_dir(&tmpdir.path).unwrap().count(), 0);
    free_connection(env, dbc);
}

#[test]
fn sqldriverconnect_refuses_a_negative_buffer_length() {
    let (env, dbc) = alloc_connection();
    let mut out = [0 as SQLCHAR; 256];
    let mut out_len: SQLSMALLINT = 0;
    let ret = unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar("Database=:memory:").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            out.as_mut_ptr(),
            -1,
            &mut out_len,
            SQL_DRIVER_NOPROMPT,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    assert_eq!(diagnostic(dbc, SQL_HANDLE_DBC).0, "HY090");
    free_connection(env, dbc);
}

#[cfg(unix)]
#[test]
fn connections_through_a_symbolic_link_share_the_database() {
    let tmpdir = TempDirectory::new();
    std::fs::create_dir(format!("{}/real", tmpdir.path)).unwrap();
    std::os::unix::fs::symlink(
        format!("{}/real", tmpdir.path),
        format!("{}/link", tmpdir.path),
    )
    .unwrap();

    let (env, dbc) = driver_connect_to_database(&format!("Database={}/real/x.db", tmpdir.path));
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "CREATE TABLE t AS SELECT 42 AS i");
    // the same file through the link, and through `..` after the link
    for path in ["link/x.db", "link/../real/x.db"] {
        let (env2, dbc2) = driver_connect_to_database(&format!("Database={}/{path}", tmpdir.path));
        let hstmt2 = alloc_stmt(dbc2);
        exec_sql(hstmt2, "SELECT i FROM t");
        unsafe {
            execute_and_check!("SQLFetch", hstmt2, SQLFetch, hstmt2);
        }
        data_check(hstmt2, 1, "42");
        free_stmt(hstmt2);
        disconnect_from_database(env2, dbc2);
    }
    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn a_runtime_option_the_engine_refuses_is_reported_with_one_error_type() {
    let tmpdir = TempDirectory::new();
    let (env, dbc) = alloc_connection();
    // set on the new database before it is shared
    let conn_str = format!(
        "Database={}/runtime.db;allowed_directories=notalist",
        tmpdir.path
    );
    let ret = unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(&conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_NOPROMPT,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    let (state, message) = diagnostic(dbc, SQL_HANDLE_DBC);
    assert_eq!(state, "IM003");
    assert!(
        message.ends_with(
            "SQLDriverConnect\nInvalid Input Error: Failed to cast value: Type VARCHAR with value 'notalist' can't \
             be cast to the destination type VARCHAR[]"
        ),
        "{message}"
    );
    free_connection(env, dbc);
}

#[test]
fn a_database_file_spills_next_to_itself() {
    let tmpdir = TempDirectory::new();
    let (env, dbc) = driver_connect_to_database(&format!("Database={}/spill.db", tmpdir.path));
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "SELECT current_setting('temp_directory')");
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    // DuckDB resolves symbolic links in the path, such as /var on macOS
    let dir = if cfg!(windows) {
        tmpdir.path.clone()
    } else {
        let resolved = std::fs::canonicalize(&tmpdir.path).unwrap();
        resolved.to_str().unwrap().to_string()
    };
    data_check(hstmt, 1, &format!("{dir}/spill.db.tmp"));
    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn sqlexecute_reads_an_array_of_wide_string_parameters() {
    const SET_COUNT: usize = 3;
    const ELEMENT_CHARS: usize = 10;
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "CREATE TABLE w (id INTEGER, s VARCHAR)");

    // column-wise: SET_COUNT elements of ELEMENT_CHARS units; the buffer is larger than the array, zeroed
    let mut strings = [[0 as SQLWCHAR; ELEMENT_CHARS]; 2 * SET_COUNT];
    for (element, text) in strings.iter_mut().zip(["a", "bb", "ccc"]) {
        for (unit, c) in element.iter_mut().zip(text.encode_utf16()) {
            *unit = c;
        }
    }
    let mut indicators = [SQL_NTS as SQLLEN; SET_COUNT];
    let mut ids: [SQLINTEGER; SET_COUNT] = [1, 2, 3];
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("INSERT INTO w VALUES (?, ?)").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            SET_COUNT as SQLPOINTER,
            0
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            ids.as_mut_ptr().cast(),
            0,
            null_mut()
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_WCHAR,
            SQL_WVARCHAR,
            (ELEMENT_CHARS - 1) as SQLULEN,
            0,
            strings.as_mut_ptr().cast(),
            (ELEMENT_CHARS * size_of::<SQLWCHAR>()) as SQLLEN,
            indicators.as_mut_ptr()
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!("SQLFreeStmt", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            1 as SQLPOINTER,
            0
        );
    }
    // SQL_NTS became the length in bytes
    assert_eq!(indicators, [2, 4, 6]);

    exec_sql(hstmt, "SELECT string_agg(s, ',' ORDER BY id) FROM w");
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, "a,bb,ccc");

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn sqlgetdata_sets_every_field_of_an_interval_struct() {
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "SELECT INTERVAL 3 YEAR");
    // SAFETY: the struct is plain integers, any bit pattern is one.
    let mut interval: SQL_INTERVAL_STRUCT =
        unsafe { std::mem::transmute([0xABu8; size_of::<SQL_INTERVAL_STRUCT>()]) };
    let mut indicator: SQLLEN = 0;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_INTERVAL_YEAR,
            (&raw mut interval).cast(),
            size_of::<SQL_INTERVAL_STRUCT>() as SQLLEN,
            &mut indicator
        );
    }
    assert_eq!(interval.interval_type, SQL_IS_YEAR);
    assert_eq!(interval.interval_sign, SQL_FALSE);
    // SAFETY: the driver wrote the whole struct.
    let (year_month, day_second) =
        unsafe { (interval.intval.year_month, interval.intval.day_second) };
    assert_eq!(year_month.year, 3);
    assert_eq!(year_month.month, 0);
    assert_eq!(
        (
            day_second.hour,
            day_second.minute,
            day_second.second,
            day_second.fraction
        ),
        (0, 0, 0, 0)
    );

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[track_caller]
fn check_not_utf8(ret: SQLRETURN, handle: SQLHANDLE, handle_type: SQLSMALLINT, sqlstate: &str) {
    assert_eq!(ret, SQL_ERROR);
    let (state, message) = diagnostic(handle, handle_type);
    assert_eq!(state, sqlstate);
    assert!(message.contains("Input is not valid UTF-8"), "{message}");
}

#[test]
fn catalog_function_arguments_that_are_not_utf8_are_refused() {
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    let mut latin1 = b"caf\xe9\0".to_vec();

    let ret = unsafe {
        SQLTables(
            hstmt,
            null_mut(),
            0,
            null_mut(),
            0,
            latin1.as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
        )
    };
    check_not_utf8(ret, hstmt, SQL_HANDLE_STMT, "42000");

    let ret = unsafe {
        SQLColumns(
            hstmt,
            null_mut(),
            0,
            null_mut(),
            0,
            latin1.as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
        )
    };
    check_not_utf8(ret, hstmt, SQL_HANDLE_STMT, "42000");

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[track_caller]
fn driver_connect_dsn(dbc: SQLHANDLE) -> SQLRETURN {
    unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar("DSN=DuckDB").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_NOPROMPT,
        )
    }
}

#[test]
fn an_odbc_ini_value_that_is_not_utf8_is_refused() {
    let tmpdir = TempDirectory::new();
    let _odbc_ini = UserOdbcIni::new(&[("database", ":memory:")]);
    let mut database = format!("{}/caf", tmpdir.path).into_bytes();
    database.extend_from_slice(b"\xe9.db");
    let database = CString::new(database).unwrap();
    let written = unsafe {
        odbc_defs::odbcinst::SQLWritePrivateProfileString(
            c"DuckDB".as_ptr(),
            c"database".as_ptr(),
            database.as_ptr(),
            c"odbc.ini".as_ptr(),
        )
    };
    assert_ne!(written, 0);

    let (env, dbc) = alloc_connection();
    check_not_utf8(driver_connect_dsn(dbc), dbc, SQL_HANDLE_DBC, "HY000");
    // no database was created
    assert_eq!(std::fs::read_dir(&tmpdir.path).unwrap().count(), 0);
    free_connection(env, dbc);
}

#[test]
fn a_session_init_file_that_is_not_utf8_is_refused() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    std::fs::write(&path, b"CREATE TABLE caf\xe9 (i INTEGER);").unwrap();
    let _odbc_ini = UserOdbcIni::new(&[("database", ":memory:"), ("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_connection();
    check_not_utf8(driver_connect_dsn(dbc), dbc, SQL_HANDLE_DBC, "IM003");
    free_connection(env, dbc);
}

#[test]
fn sqlexecute_reads_parameter_arrays_at_buffer_length_strides() {
    const SET_COUNT: usize = 3;
    const STRING_LEN: usize = 8;
    const BLOB_LEN: usize = 4;
    let (env, dbc) = driver_connect_to_database("Database=:memory:");
    let hstmt = alloc_stmt(dbc);
    exec_sql(hstmt, "CREATE TABLE p (id INTEGER, s VARCHAR, b BLOB)");

    // column-wise arrays with elements of BufferLength bytes, smaller than the column size; the buffers are larger
    // than the arrays, zeroed
    let mut strings = [0u8; 1024];
    let mut blobs = [0u8; 1024];
    for (i, text) in ["a", "bb", "ccc"].iter().enumerate() {
        strings[i * STRING_LEN..][..text.len()].copy_from_slice(text.as_bytes());
    }
    for (i, blob) in [&[1u8][..], &[2, 3], &[4, 5, 6]].iter().enumerate() {
        blobs[i * BLOB_LEN..][..blob.len()].copy_from_slice(blob);
    }
    let mut string_indicators = [SQL_NTS as SQLLEN; SET_COUNT];
    let mut blob_indicators: [SQLLEN; SET_COUNT] = [1, 2, 3];
    let mut ids: [SQLINTEGER; SET_COUNT] = [1, 2, 3];
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("INSERT INTO p VALUES (?, ?, ?)").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            SET_COUNT as SQLPOINTER,
            0
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            ids.as_mut_ptr().cast(),
            0,
            null_mut()
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            255,
            0,
            strings.as_mut_ptr().cast(),
            STRING_LEN as SQLLEN,
            string_indicators.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            3,
            SQL_PARAM_INPUT,
            SQL_C_BINARY,
            SQL_VARBINARY,
            255,
            0,
            blobs.as_mut_ptr().cast(),
            BLOB_LEN as SQLLEN,
            blob_indicators.as_mut_ptr()
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!("SQLFreeStmt", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            1 as SQLPOINTER,
            0
        );
    }
    assert_eq!(string_indicators, [1, 2, 3]);

    exec_sql(
        hstmt,
        "SELECT string_agg(s || ':' || hex(b), ',' ORDER BY id) FROM p",
    );
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, "a:01,bb:0203,ccc:040506");

    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}
