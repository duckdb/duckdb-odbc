use std::ptr::null_mut;
use std::sync::atomic::{AtomicUsize, Ordering};

use duckdb_odbc_tests::*;

fn alloc_env_and_dbc() -> (SQLHANDLE, SQLHANDLE) {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle",
            null_mut(),
            SQLAllocHandle,
            SQL_HANDLE_ENV,
            null_mut(),
            &mut env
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

fn free_env_and_dbc(env: SQLHANDLE, dbc: SQLHANDLE) {
    unsafe {
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );
        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_DBC)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_DBC,
            dbc
        );
    }
}

fn driver_connect(dbc: SQLHANDLE, conn_str: &str) -> SQLRETURN {
    unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_DRIVER_COMPLETE,
        )
    }
}

fn exec_direct_and_check(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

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

fn dbc_diagnostic(dbc: SQLHANDLE) -> (String, String) {
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic_wide(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    (state, message)
}

#[test]
fn test_session_init_for_db_only() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(
        &path,
        "CREATE TABLE tab1(col1 int);CREATE TABLE tab2(col2 int);",
    );
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = connect_to_database();

    let hstmt = alloc_stmt(dbc);
    exec_direct_and_check(hstmt, "DROP TABLE tab1");
    exec_direct_and_check(hstmt, "DROP TABLE tab2");

    close_and_free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_session_init_for_db_and_connection() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(
        &path,
        "\nCREATE TABLE tab1(col1 int);\n /* DUCKDB_CONNECTION_INIT_BELOW_MARKER   */ \nINSERT INTO tab1 VALUES(42);\n",
    );
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = connect_to_database();

    let hstmt = alloc_stmt(dbc);
    exec_direct_and_check(hstmt, "SELECT * FROM tab1");

    let mut fetched: i32 = -1;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_SLONG,
            (&raw mut fetched).cast(),
            size_of_val(&fetched) as SQLLEN,
            null_mut()
        );
    }

    close_and_free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_session_init_for_connection_only() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(
        &path,
        "\n /* DUCKDB_CONNECTION_INIT_BELOW_MARKER   */\nCREATE TABLE tab1(col1 int);\n",
    );
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = connect_to_database();

    let hstmt = alloc_stmt(dbc);
    exec_direct_and_check(hstmt, "DROP TABLE tab1");

    close_and_free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_session_init_fail_no_file() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    // Not writing the file
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_env_and_dbc();

    let ret = driver_connect(dbc, "DSN=DuckDB");
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "IM003");
    assert!(
        message.contains("Specified session init SQL file not found"),
        "{message}"
    );

    free_env_and_dbc(env, dbc);
}

#[test]
fn test_session_init_sha256() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(&path, "CREATE TABLE tab1(col1 int)");
    let _odbc_ini = UserOdbcIni::new(&[
        ("session_init_sql_file", &path),
        (
            "session_init_sql_file_sha256",
            "e916fc2bcab2e0fad8d8e94273b8c79ff576aafbca9941e06ab268d9176269ec",
        ),
    ]);

    let (env, dbc) = connect_to_database();

    let hstmt = alloc_stmt(dbc);
    exec_direct_and_check(hstmt, "DROP TABLE tab1");

    close_and_free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_session_init_sha256_fail() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(&path, "CREATE TABLE tab1(col1 int)");
    let _odbc_ini = UserOdbcIni::new(&[
        ("session_init_sql_file", &path),
        (
            "session_init_sql_file_sha256",
            "FAIL_e916fc2bcab2e0fad8d8e94273b8c79ff576aafbca9941e06ab268d9176269ec",
        ),
    ]);

    let (env, dbc) = alloc_env_and_dbc();

    let ret = driver_connect(dbc, "DSN=DuckDB");
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "IM003");
    assert!(
        message.contains("Session init SQL file SHA-256 mismatch"),
        "{message}"
    );

    free_env_and_dbc(env, dbc);
}

#[test]
fn test_session_init_conn_string_prohibited() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(&path, "CREATE TABLE tab1(col1 int)");

    let (env, dbc) = alloc_env_and_dbc();

    let conn_str = format!(
        "driver={{DuckDB Driver}};session_init_sql_file={path};\
         session_init_sql_file_sha256=e916fc2bcab2e0fad8d8e94273b8c79ff576aafbca9941e06ab268d9176269ec;"
    );
    let ret = driver_connect(dbc, &conn_str);
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "01S09");
    assert!(
        message.contains(
            "Options 'session_init_sql_file' and 'session_init_sql_file_sha256' can only be specified in \
             DSN configuration in a file or registry"
        ),
        "{message}"
    );

    free_env_and_dbc(env, dbc);
}

#[test]
fn test_session_init_tracing() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    let init_text = "CREATE TABLE tab1(col1 int)";
    write_string_to_file(&path, init_text);
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_env_and_dbc();

    let ret = driver_connect(dbc, "DSN=DuckDB");
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "01000");
    assert_eq!(
        message,
        "ODBC_DuckDB->SQLDriverConnect\nSession init SQL:\nCREATE TABLE tab1(col1 int)"
    );

    disconnect_from_database(env, dbc);
}

#[test]
fn test_session_init_invalid_file() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(
        &path,
        "\nCREATE TABLE tab1(col1 int);\n /* DUCKDB_CONNECTION_INIT_BELOW_MARKER   */ \nINSERT INTO tab1 VALUES(42);\n \
         /* DUCKDB_CONNECTION_INIT_BELOW_MARKER   */ \nINSERT INTO tab1 VALUES(43);\n",
    );
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_env_and_dbc();

    let ret = driver_connect(dbc, "DSN=DuckDB");
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "IM003");
    assert!(!message.is_empty());

    free_env_and_dbc(env, dbc);
}

#[test]
fn test_session_init_file_with_bad_sql() {
    let tmpdir = TempDirectory::new();
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(
        &path,
        "\nCREATE TABLE tab1(col1 INT NOT NULL);\nINSERT INTO tab1 VALUES(NULL);\n",
    );
    let _odbc_ini = UserOdbcIni::new(&[("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_env_and_dbc();

    let ret = driver_connect(dbc, "DSN=DuckDB");
    assert_eq!(ret, SQL_ERROR);

    let (state, message) = dbc_diagnostic(dbc);
    assert_eq!(state, "42000");
    assert!(!message.is_empty());

    free_env_and_dbc(env, dbc);
}

#[test]
fn test_session_init_failure_releases_the_database() {
    let tmpdir = TempDirectory::new();
    let db_path = format!("{}/session_init_failure.db", tmpdir.path);
    let path = format!("{}/session_init.sql", tmpdir.path);
    write_string_to_file(&path, "SELECT * FROM table_that_does_not_exist;");
    let _odbc_ini = UserOdbcIni::new(&[("database", &db_path), ("session_init_sql_file", &path)]);

    let (env, dbc) = alloc_env_and_dbc();
    assert_eq!(driver_connect(dbc, "DSN=DuckDB"), SQL_ERROR);

    // while the handle of the failed connection is still allocated, the database can be opened with another
    // configuration: the failed connection does not keep it open
    let (env2, dbc2) = driver_connect_to_database(&format!("Database={db_path};threads=1"));
    disconnect_from_database(env2, dbc2);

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

#[test]
fn test_session_init_for_db_runs_before_the_database_is_shared() {
    let tmpdir = TempDirectory::new();
    let db_path = format!("{}/session_init_shared.db", tmpdir.path);
    let path = format!("{}/session_init.sql", tmpdir.path);
    // fails when run a second time on the same database
    write_string_to_file(&path, "CREATE TABLE tab1 AS SELECT 42 AS col1;");
    let _odbc_ini = UserOdbcIni::new(&[("database", &db_path), ("session_init_sql_file", &path)]);

    // every thread connects at once, and keeps its connection until all have connected: the db init SQL runs
    // once, and every connection sees what it created. The threads only count their failures.
    const THREAD_COUNT: usize = 8;
    let connected = AtomicUsize::new(0);
    let failures: Vec<usize> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREAD_COUNT)
            .map(|_| {
                scope.spawn(|| {
                    let mut failures = 0;
                    let mut env: SQLHANDLE = null_mut();
                    let mut dbc: SQLHANDLE = null_mut();
                    unsafe {
                        SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env);
                        SQLSetEnvAttr(
                            env,
                            SQL_ATTR_ODBC_VERSION,
                            convert_to_sqlpointer(SQL_OV_ODBC3),
                            0,
                        );
                        SQLAllocHandle(SQL_HANDLE_DBC, env, &mut dbc);
                        if !SQL_SUCCEEDED(driver_connect(dbc, "DSN=DuckDB")) {
                            failures += 1;
                            connected.fetch_add(1, Ordering::SeqCst);
                        } else {
                            let mut hstmt: SQLHSTMT = null_mut();
                            SQLAllocHandle(SQL_HANDLE_STMT, dbc, &mut hstmt);
                            let mut fetched: i32 = -1;
                            if !SQL_SUCCEEDED(SQLExecDirect(
                                hstmt,
                                convert_to_sqlchar("SELECT col1 FROM tab1").as_mut_ptr(),
                                SQL_NTS,
                            )) || !SQL_SUCCEEDED(SQLFetch(hstmt))
                                || !SQL_SUCCEEDED(SQLGetData(
                                    hstmt,
                                    1,
                                    SQL_C_SLONG,
                                    (&raw mut fetched).cast(),
                                    size_of_val(&fetched) as SQLLEN,
                                    null_mut(),
                                ))
                                || fetched != 42
                            {
                                failures += 1;
                            }
                            SQLFreeHandle(SQL_HANDLE_STMT, hstmt);
                            connected.fetch_add(1, Ordering::SeqCst);
                            while connected.load(Ordering::SeqCst) < THREAD_COUNT {
                                std::thread::yield_now();
                            }
                            SQLDisconnect(dbc);
                        }
                        SQLFreeHandle(SQL_HANDLE_DBC, dbc);
                        SQLFreeHandle(SQL_HANDLE_ENV, env);
                    }
                    failures
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect()
    });
    for failure_count in failures {
        assert_eq!(failure_count, 0);
    }
}
