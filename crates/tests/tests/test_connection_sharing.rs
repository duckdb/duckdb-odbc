use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn fetch_count(hstmt: SQLHSTMT, query: &str) -> SQLBIGINT {
    exec_sql(hstmt, query);
    let mut count: SQLBIGINT = -1;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_SBIGINT,
            (&raw mut count).cast(),
            size_of_val(&count) as SQLLEN,
            null_mut()
        );
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
    count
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

fn close_cursor(hstmt: SQLHSTMT) {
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

fn set_autocommit(dbc: SQLHANDLE, autocommit: SQLUINTEGER) {
    unsafe {
        execute_and_check!(
            "SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)",
            null_mut(),
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_AUTOCOMMIT,
            convert_to_sqlpointer(autocommit),
            SQL_IS_UINTEGER
        );
    }
}

fn end_tran(dbc: SQLHANDLE, completion_type: SQLSMALLINT) {
    let msg = if completion_type == SQL_COMMIT {
        "SQLEndTran (COMMIT)"
    } else {
        "SQLEndTran (ROLLBACK)"
    };
    unsafe {
        execute_and_check!(
            msg,
            null_mut(),
            SQLEndTran,
            SQL_HANDLE_DBC,
            dbc,
            completion_type
        );
    }
}

fn alloc_env_and_dbc() -> (SQLHANDLE, SQLHANDLE) {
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

fn free_env_and_dbc(env: SQLHANDLE, dbc: SQLHANDLE) {
    unsafe {
        execute_and_check!(
            "SQLFreeHandle (DBC)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_DBC,
            dbc
        );
        execute_and_check!(
            "SQLFreeHandle (ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );
    }
}

fn driver_connect(dbc: SQLHANDLE, conn_str: &str) -> SQLRETURN {
    let mut out = [0 as SQLCHAR; 1024];
    let mut out_len: SQLSMALLINT = 0;
    unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            out.as_mut_ptr(),
            size_of_val(&out) as SQLSMALLINT,
            &mut out_len,
            SQL_DRIVER_COMPLETE,
        )
    }
}

fn exec_direct(hstmt: SQLHSTMT, query: &str) -> SQLRETURN {
    unsafe { SQLExecDirect(hstmt, convert_to_sqlchar(query).as_mut_ptr(), SQL_NTS) }
}

struct SendHandles<T>(T);

// SAFETY: ODBC handles may be used from any thread.
unsafe impl<T> Send for SendHandles<T> {}

#[test]
fn test_connections_to_the_same_database_file_share_it() {
    let tmpdir = TempDirectory::new();
    let conn_str = format!("Database={}/shared.db", tmpdir.path);

    let (env1, dbc1) = driver_connect_to_database(&conn_str);
    let (env2, dbc2) = driver_connect_to_database(&conn_str);

    let hstmt1 = alloc_stmt(dbc1);
    let hstmt2 = alloc_stmt(dbc2);

    // a table created through one connection is seen through the other
    exec_sql(
        hstmt1,
        "CREATE TABLE shared AS SELECT range AS i FROM range(10)",
    );
    close_cursor(hstmt1);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM shared"), 10);

    // a connection with a different configuration cannot share the database
    let (env3, dbc3) = alloc_env_and_dbc();
    let other_config = format!("{conn_str};threads=1");
    assert_eq!(driver_connect(dbc3, &other_config), SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc3, SQL_HANDLE_DBC);
    assert_eq!(state, "IM003");
    assert!(message.contains("different configuration"), "{message}");
    free_env_and_dbc(env3, dbc3);

    free_stmt(hstmt1);
    free_stmt(hstmt2);
    disconnect_from_database(env1, dbc1);
    disconnect_from_database(env2, dbc2);

    // once every connection is closed, the database can be opened with another configuration
    let (env3, dbc3) = driver_connect_to_database(&format!("{conn_str};access_mode=read_only"));
    let hstmt3 = alloc_stmt(dbc3);
    assert_eq!(fetch_count(hstmt3, "SELECT count(*) FROM shared"), 10);
    assert_eq!(
        exec_direct(hstmt3, "INSERT INTO shared VALUES (42)"),
        SQL_ERROR
    );
    free_stmt(hstmt3);
    disconnect_from_database(env3, dbc3);
}

#[test]
fn test_concurrent_connections_to_several_database_files() {
    let tmpdir = TempDirectory::new();
    const FILE_COUNT: usize = 3;
    const CONNECTIONS_PER_FILE: usize = 4;
    let mut conn_strs = Vec::new();
    for i in 0..FILE_COUNT {
        conn_strs.push(format!("Database={}/concurrent{i}.db", tmpdir.path));
        let (env, dbc) = driver_connect_to_database(conn_strs.last().unwrap());
        let hstmt = alloc_stmt(dbc);
        exec_sql(hstmt, "CREATE TABLE t (i INTEGER)");
        free_stmt(hstmt);
        disconnect_from_database(env, dbc);
    }

    // every database is opened by connections racing to connect to it, while others connect to the other files.
    // The threads only record their outcome, the assertions run on the test thread.
    struct ConcurrentConnection {
        env: SQLHANDLE,
        dbc: SQLHANDLE,
        connect_ret: SQLRETURN,
        insert_ret: SQLRETURN,
    }
    let connections: Vec<ConcurrentConnection> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..FILE_COUNT * CONNECTIONS_PER_FILE)
            .map(|i| {
                let conn_str = &conn_strs[i % FILE_COUNT];
                scope.spawn(move || {
                    let mut connection = ConcurrentConnection {
                        env: null_mut(),
                        dbc: null_mut(),
                        connect_ret: SQL_ERROR,
                        insert_ret: SQL_ERROR,
                    };
                    unsafe {
                        SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut connection.env);
                        SQLSetEnvAttr(
                            connection.env,
                            SQL_ATTR_ODBC_VERSION,
                            convert_to_sqlpointer(SQL_OV_ODBC3),
                            0,
                        );
                        SQLAllocHandle(SQL_HANDLE_DBC, connection.env, &mut connection.dbc);
                        connection.connect_ret = driver_connect(connection.dbc, conn_str);
                        if SQL_SUCCEEDED(connection.connect_ret) {
                            let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
                            SQLAllocHandle(SQL_HANDLE_STMT, connection.dbc, &mut hstmt);
                            connection.insert_ret = exec_direct(hstmt, "INSERT INTO t VALUES (1)");
                            SQLFreeHandle(SQL_HANDLE_STMT, hstmt);
                        }
                    }
                    SendHandles(connection)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap().0)
            .collect()
    });
    for connection in &connections {
        assert_eq!(connection.connect_ret, SQL_SUCCESS);
        assert_eq!(connection.insert_ret, SQL_SUCCESS);
    }

    // the connections to a file share one database: each sees the rows inserted through the others
    for connection in connections.iter().take(FILE_COUNT) {
        let hstmt = alloc_stmt(connection.dbc);
        assert_eq!(
            fetch_count(hstmt, "SELECT count(*) FROM t"),
            CONNECTIONS_PER_FILE as SQLBIGINT
        );
        free_stmt(hstmt);
    }
    for connection in &connections {
        disconnect_from_database(connection.env, connection.dbc);
    }
}

#[test]
fn test_interleaving_statements_on_one_connection() {
    let (env, dbc) = driver_connect_to_database("");

    let hstmt1 = alloc_stmt(dbc);
    let hstmt2 = alloc_stmt(dbc);

    // a result of several chunks is read from while other statements run on the same connection
    exec_sql(hstmt1, "SELECT range AS i FROM range(10000)");
    let mut expected: SQLBIGINT = 0;
    let mut value: SQLBIGINT = 0;
    unsafe {
        while expected < 10 {
            execute_and_check!("SQLFetch", hstmt1, SQLFetch, hstmt1);
            execute_and_check!(
                "SQLGetData",
                hstmt1,
                SQLGetData,
                hstmt1,
                1,
                SQL_C_SBIGINT,
                (&raw mut value).cast(),
                size_of_val(&value) as SQLLEN,
                null_mut()
            );
            assert_eq!(value, expected);
            expected += 1;
        }
        assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM range(123)"), 123);
        exec_sql(hstmt2, "CREATE TABLE interleaved (i INTEGER)");
        close_cursor(hstmt2);
        while SQLFetch(hstmt1) != SQL_NO_DATA {
            execute_and_check!(
                "SQLGetData",
                hstmt1,
                SQLGetData,
                hstmt1,
                1,
                SQL_C_SBIGINT,
                (&raw mut value).cast(),
                size_of_val(&value) as SQLLEN,
                null_mut()
            );
            assert_eq!(value, expected);
            expected += 1;
        }
    }
    assert_eq!(expected, 10000);

    free_stmt(hstmt1);
    free_stmt(hstmt2);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_manual_commit_mode() {
    let tmpdir = TempDirectory::new();
    let conn_str = format!("Database={}/manual_commit.db", tmpdir.path);

    let (env1, dbc1) = driver_connect_to_database(&conn_str);
    let (env2, dbc2) = driver_connect_to_database(&conn_str);
    let hstmt1 = alloc_stmt(dbc1);
    let hstmt2 = alloc_stmt(dbc2);
    exec_sql(hstmt1, "CREATE TABLE tx (i INTEGER)");
    close_cursor(hstmt1);

    set_autocommit(dbc1, SQL_AUTOCOMMIT_OFF);

    // rolled back
    exec_sql(hstmt1, "INSERT INTO tx VALUES (1)");
    close_cursor(hstmt1);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 0);
    end_tran(dbc1, SQL_ROLLBACK);
    assert_eq!(fetch_count(hstmt1, "SELECT count(*) FROM tx"), 0);

    // committed, and the connection stays in manual-commit mode afterwards
    exec_sql(hstmt1, "INSERT INTO tx VALUES (2)");
    close_cursor(hstmt1);
    end_tran(dbc1, SQL_COMMIT);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 1);
    exec_sql(hstmt1, "INSERT INTO tx VALUES (3)");
    close_cursor(hstmt1);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 1);

    // a COMMIT issued as SQL also keeps the connection in manual-commit mode
    exec_sql(hstmt1, "COMMIT");
    close_cursor(hstmt1);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 2);
    exec_sql(hstmt1, "INSERT INTO tx VALUES (4)");
    close_cursor(hstmt1);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 2);

    // switching back to auto-commit commits the open transaction
    set_autocommit(dbc1, SQL_AUTOCOMMIT_ON);
    assert_eq!(fetch_count(hstmt2, "SELECT count(*) FROM tx"), 3);

    free_stmt(hstmt1);
    free_stmt(hstmt2);
    disconnect_from_database(env1, dbc1);
    disconnect_from_database(env2, dbc2);
}

/// Inserts a row through a manual-commit connection and rolls it back: it must not have been committed on its own.
fn require_in_transaction(hstmt: SQLHSTMT, dbc: SQLHANDLE, check_hstmt: SQLHSTMT) {
    let before = fetch_count(check_hstmt, "SELECT count(*) FROM tm");
    exec_sql(hstmt, "INSERT INTO tm VALUES (100)");
    close_cursor(hstmt);
    end_tran(dbc, SQL_ROLLBACK);
    assert_eq!(fetch_count(check_hstmt, "SELECT count(*) FROM tm"), before);
}

#[test]
fn test_manual_commit_mode_after_commented_or_failed_transaction_statements() {
    let tmpdir = TempDirectory::new();
    let conn_str = format!("Database={}/manual_commit_errors.db", tmpdir.path);

    let (env1, dbc1) = driver_connect_to_database(&conn_str);
    let (env2, dbc2) = driver_connect_to_database(&conn_str);
    let (env3, dbc3) = driver_connect_to_database(&conn_str);
    let hstmt1 = alloc_stmt(dbc1);
    let hstmt2 = alloc_stmt(dbc2);
    let hstmt3 = alloc_stmt(dbc3);
    exec_sql(hstmt3, "CREATE TABLE tm (i INTEGER)");
    close_cursor(hstmt3);
    exec_sql(hstmt3, "CREATE TABLE conflict (i INTEGER PRIMARY KEY)");
    close_cursor(hstmt3);

    for dbc in [dbc1, dbc2] {
        set_autocommit(dbc, SQL_AUTOCOMMIT_OFF);
    }

    // COMMIT and ROLLBACK issued as SQL after a comment
    exec_sql(hstmt1, "/* done */ COMMIT");
    close_cursor(hstmt1);
    require_in_transaction(hstmt1, dbc1, hstmt3);
    exec_sql(hstmt1, "-- done\nROLLBACK");
    close_cursor(hstmt1);
    require_in_transaction(hstmt1, dbc1, hstmt3);

    // a commit that fails on a conflict rolls the transaction back: a new one is started
    let mut key = 0;
    let mut conflict = || {
        // the same key, inserted by two transactions: the second one to commit fails
        key += 1;
        let insert = format!("INSERT INTO conflict VALUES ({key})");
        exec_sql(hstmt1, &insert);
        close_cursor(hstmt1);
        exec_sql(hstmt2, &insert);
        close_cursor(hstmt2);
        end_tran(dbc1, SQL_COMMIT);
    };
    conflict();
    assert_eq!(
        unsafe { SQLEndTran(SQL_HANDLE_DBC, dbc2, SQL_COMMIT) },
        SQL_ERROR
    );
    require_in_transaction(hstmt2, dbc2, hstmt3);

    conflict();
    assert_eq!(exec_direct(hstmt2, "COMMIT"), SQL_ERROR);
    close_cursor(hstmt2);
    require_in_transaction(hstmt2, dbc2, hstmt3);

    // switching to auto-commit fails with the commit, and the connection stays in manual-commit mode
    conflict();
    assert_eq!(
        unsafe {
            SQLSetConnectAttr(
                dbc2,
                SQL_ATTR_AUTOCOMMIT,
                convert_to_sqlpointer(SQL_AUTOCOMMIT_ON),
                SQL_IS_UINTEGER,
            )
        },
        SQL_ERROR
    );
    require_in_transaction(hstmt2, dbc2, hstmt3);

    for hstmt in [hstmt1, hstmt2, hstmt3] {
        free_stmt(hstmt);
    }
    disconnect_from_database(env1, dbc1);
    disconnect_from_database(env2, dbc2);
    disconnect_from_database(env3, dbc3);
}

#[test]
fn test_connecting_a_connected_handle() {
    let (env, dbc) = connect_to_database();
    assert_eq!(driver_connect(dbc, "Database=:memory:"), SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    assert_eq!(state, "08002");

    // the connection is still usable
    let hstmt = alloc_stmt(dbc);
    assert_eq!(fetch_count(hstmt, "SELECT count(*) FROM range(3)"), 3);
    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_connections_with_equivalent_configurations_share_a_database() {
    let tmpdir = TempDirectory::new();
    let connect = |conn_str: &str| {
        let (env, dbc) = alloc_env_and_dbc();
        (env, dbc, driver_connect(dbc, conn_str))
    };

    let database = format!("Database={}/equivalent.db", tmpdir.path);
    // the same settings, written differently: an alias, a different case, a different number format
    let equivalent = [
        format!("{database};threads=3;access_mode=READ_WRITE"),
        format!("{database};worker_threads=3;access_mode=read_write"),
        format!("{database};threads=03;ACCESS_MODE=Read_Write"),
    ];
    let mut handles = Vec::new();
    for conn_str in &equivalent {
        let (env, dbc, ret) = connect(conn_str);
        assert!(SQL_SUCCEEDED(ret), "{conn_str}");
        handles.push((env, dbc));
    }

    // a different setting
    let (env, dbc, ret) = connect(&format!("{database};threads=2;access_mode=read_write"));
    assert_eq!(ret, SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    assert!(message.contains("different configuration"), "{message}");
    free_env_and_dbc(env, dbc);

    for (env, dbc) in handles {
        disconnect_from_database(env, dbc);
    }
}

#[test]
fn test_connecting_while_the_last_connection_to_a_database_closes_it() {
    let tmpdir = TempDirectory::new();
    let conn_str = format!("Database={}/reopen.db", tmpdir.path);
    {
        let (env, dbc) = driver_connect_to_database(&conn_str);
        let hstmt = alloc_stmt(dbc);
        exec_sql(hstmt, "CREATE TABLE t (i INTEGER)");
        free_stmt(hstmt);
        disconnect_from_database(env, dbc);
    }

    // every thread opens and closes the database over and over: often, one connects while another one, holding
    // the last connection, closes it. The threads only count their failures.
    const THREAD_COUNT: usize = 4;
    const ITERATIONS: usize = 25;
    let failures: Vec<usize> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREAD_COUNT)
            .map(|_| {
                scope.spawn(|| {
                    let mut failures = 0;
                    for _ in 0..ITERATIONS {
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
                            let mut ret = driver_connect(dbc, &conn_str);
                            if SQL_SUCCEEDED(ret) {
                                let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
                                SQLAllocHandle(SQL_HANDLE_STMT, dbc, &mut hstmt);
                                ret = exec_direct(hstmt, "INSERT INTO t VALUES (1)");
                                SQLFreeHandle(SQL_HANDLE_STMT, hstmt);
                                SQLDisconnect(dbc);
                            }
                            if !SQL_SUCCEEDED(ret) {
                                failures += 1;
                            }
                            SQLFreeHandle(SQL_HANDLE_DBC, dbc);
                            SQLFreeHandle(SQL_HANDLE_ENV, env);
                        }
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

    // every row was written to the one database, and survives it being closed and reopened
    let (env, dbc) = driver_connect_to_database(&conn_str);
    let hstmt = alloc_stmt(dbc);
    assert_eq!(
        fetch_count(hstmt, "SELECT count(*) FROM t"),
        (THREAD_COUNT * ITERATIONS) as SQLBIGINT
    );
    free_stmt(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_sharing_a_database_requires_the_same_runtime_options() {
    let tmpdir = TempDirectory::new();
    let database = format!("Database={}/runtime_options.db", tmpdir.path);

    let (env1, dbc1) = driver_connect_to_database(&format!(
        "{database};allowed_directories=['{}']",
        tmpdir.path
    ));
    // the same option, set once the database runs: shared
    let (env2, dbc2) = driver_connect_to_database(&format!(
        "{database};allowed_directories=['{}']",
        tmpdir.path
    ));

    // another value: refused
    let (env3, dbc3) = alloc_env_and_dbc();
    let conn_str = format!("{database};allowed_directories=['{}/other']", tmpdir.path);
    assert_eq!(driver_connect(dbc3, &conn_str), SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc3, SQL_HANDLE_DBC);
    assert!(message.contains("different configuration"), "{message}");
    free_env_and_dbc(env3, dbc3);

    disconnect_from_database(env1, dbc1);
    disconnect_from_database(env2, dbc2);
}
