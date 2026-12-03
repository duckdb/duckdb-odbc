use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn allocate_env_and_dbc() -> (SQLHANDLE, SQLHANDLE) {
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

// Connect to database using SQLDriverConnect without a DSN
fn connect_without_dsn() -> (SQLHANDLE, SQLHANDLE) {
    let conn_str = "";
    let mut str = [0 as SQLCHAR; 1024];
    let mut strl: SQLSMALLINT = 0;

    let (env, dbc) = allocate_env_and_dbc();
    unsafe {
        execute_and_check!(
            "SQLDriverConnect",
            null_mut(),
            SQLDriverConnect,
            dbc,
            null_mut(),
            convert_to_sqlchar(conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            str.as_mut_ptr(),
            size_of_val(&str) as SQLSMALLINT,
            &mut strl,
            SQL_DRIVER_COMPLETE
        );
    }
    (env, dbc)
}

fn power_query_sdk_connection_string() -> String {
    format!(
        "DRIVER={{DuckDB Driver}};database={};custom_user_agent=powerbi/v0.0(DuckDB);Trusted_Connection=yes;\
         UID=user1;PWD=password1;allow_unsigned_extensions=true;",
        get_tester_directory()
    )
}

// Connect to a database with extra keywords provided by Power Query SDK
fn connect_with_power_query_sdk() -> (SQLHANDLE, SQLHANDLE) {
    let conn_str = power_query_sdk_connection_string();
    let mut out_str_vec = vec![0 as SQLCHAR; 1024];
    let mut out_str_len: SQLSMALLINT = 0;

    let (env, dbc) = allocate_env_and_dbc();
    unsafe {
        execute_and_check!(
            "SQLDriverConnect",
            null_mut(),
            SQLDriverConnect,
            dbc,
            null_mut(),
            convert_to_sqlchar(&conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            out_str_vec.as_mut_ptr(),
            out_str_vec.len() as SQLSMALLINT,
            &mut out_str_len,
            SQL_DRIVER_COMPLETE
        );
    }
    assert!(out_str_len > 0);
    let out_str = String::from_utf8_lossy(&out_str_vec[..out_str_len as usize]);
    assert_eq!(out_str, conn_str);

    check_config(dbc, "allow_unsigned_extensions", "true");
    (env, dbc)
}

fn connect_with_power_query_sdk_wide() -> (SQLHANDLE, SQLHANDLE) {
    let conn_str = power_query_sdk_connection_string();
    let mut wstr = [0 as SQLWCHAR; 1024];
    let mut wstr_len: SQLSMALLINT = 0;

    let (env, dbc) = allocate_env_and_dbc();
    unsafe {
        execute_and_check!(
            "SQLDriverConnectW",
            null_mut(),
            SQLDriverConnectW,
            dbc,
            null_mut(),
            convert_to_sqlwchar_nts(&conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            wstr.as_mut_ptr(),
            size_of_val(&wstr) as SQLSMALLINT,
            &mut wstr_len,
            SQL_DRIVER_COMPLETE
        );
    }

    assert!(wstr_len > 0);
    assert_eq!(wstr[wstr_len as usize], 0);
    let str = convert_to_string(&wstr);
    assert_eq!(str, conn_str);

    check_config(dbc, "allow_unsigned_extensions", "true");
    (env, dbc)
}

// Connect with incorrect params
fn connect_with_incorrect_param(param: &str) {
    let dsn = format!("DSN=duckdbmemory;{param}");
    let mut str = [0 as SQLCHAR; 1024];
    let mut strl: SQLSMALLINT = 0;

    let (env, dbc) = allocate_env_and_dbc();
    let ret = unsafe {
        SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(&dsn).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            str.as_mut_ptr(),
            size_of_val(&str) as SQLSMALLINT,
            &mut strl,
            SQL_DRIVER_COMPLETE,
        )
    };
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);

    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, dbc, SQL_HANDLE_DBC);
    assert!(message.contains("Invalid keyword"), "{message}");
    assert!(message.contains("Did you mean: "), "{message}");

    disconnect_from_database(env, dbc);
}

// Test sending incorrect parameters to SQLDriverConnect
fn test_incorrect_params() {
    connect_with_incorrect_param("UnsignedAttribute=true");
    connect_with_incorrect_param("dtabase=test.duckdb");
    connect_with_incorrect_param("this_doesnt_exist=?");
}

// Test setting a database from the connection string
fn test_setting_database() {
    let db_path = format!("Database={}", get_tester_directory());

    let (env, dbc) = driver_connect_to_database(&db_path);

    check_database(dbc);

    disconnect_from_database(env, dbc);
}

// Connect with connection string that sets a specific config then checks if correctly set
fn set_config(param: &str, setting: &str, expected_content: &str) {
    let (env, dbc) = driver_connect_to_database(param);

    check_config(dbc, setting, expected_content);

    disconnect_from_database(env, dbc);
}

// Test setting different configs through the connection string
fn test_setting_configs() {
    let tester_database = format!("Database={}test.duckdb;", get_tester_directory());

    // Test setting allow_unsigned_extensions
    set_config(
        &format!("{tester_database}allow_unsigned_extensions=true"),
        "allow_unsigned_extensions",
        "true",
    );
    set_config(
        &format!("{tester_database}allow_unsigned_extensions=false"),
        "allow_unsigned_extensions",
        "false",
    );
    set_config(
        "allow_unsigned_extensions=true",
        "allow_unsigned_extensions",
        "true",
    );
    set_config(
        "allow_unsigned_extensions=false",
        "allow_unsigned_extensions",
        "false",
    );

    // Test setting access_mode
    set_config(
        &format!("{tester_database}access_mode=READ_ONLY"),
        "access_mode",
        "READ_ONLY",
    );
    set_config(
        &format!("{tester_database}access_mode=READ_WRITE"),
        "access_mode",
        "READ_WRITE",
    );

    // Test handling unsupported connection string options
    set_config(
        "unsupported_option_1=value_1;allow_unsigned_extensions=true;",
        "allow_unsigned_extensions",
        "true",
    );

    // Test mixed case
    set_config(
        "Allow_Unsigned_Extensions=True",
        "allow_unsigned_extensions",
        "true",
    );
    set_config(
        "Allow_Unsigned_Extensions=False",
        "allow_unsigned_extensions",
        "false",
    );

    // Test options trimming
    set_config(
        "foo1=bar1;  allow_unsigned_extensions = true ;foo2=bar2;",
        "allow_unsigned_extensions",
        "true",
    );
    set_config(
        "foo1=bar1;  allow_unsigned_extensions = false ;foo2=bar2;",
        "allow_unsigned_extensions",
        "false",
    );
}

fn check_worker_threads(dbc: SQLHANDLE, expected_threads_count: usize) {
    let mut hstmt: SQLHSTMT = null_mut();
    let mut fetched: u64 = u64::MAX;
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
            "SQLExecDirect (worker_threads)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT current_setting('worker_threads')").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLFetch (worker_threads)", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData (worker_threads)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_UBIGINT,
            (&raw mut fetched).cast(),
            size_of_val(&fetched) as SQLLEN,
            null_mut()
        );
        assert_eq!(fetched, expected_threads_count as u64);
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

fn check_user_agent(dbc: SQLHANDLE, query: &str) {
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

        execute_and_check!(
            "SQLExecDirect (get user_agent)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch (get user_agent)", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "true");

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
fn test_sqlconnect_and_sqldriverconnect() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();
    disconnect_from_database(env, dbc);

    // Connect to the database using SQLDriverConnect
    let (env, dbc) = driver_connect_to_database("");
    disconnect_from_database(env, dbc);

    test_incorrect_params();

    test_setting_database();

    test_setting_configs();

    // Each connection overwrites the handles of the previous one; only the last is disconnected.
    let _ = connect_without_dsn();
    let _ = connect_with_power_query_sdk();
    let (env, dbc) = connect_with_power_query_sdk_wide();
    disconnect_from_database(env, dbc);
}

#[test]
fn test_user_agent_in_memory_database() {
    let (env, dbc) = driver_connect_to_database("");

    check_user_agent(
        dbc,
        "SELECT regexp_matches(user_agent, '^duckdb/.*(.*) odbc') FROM pragma_user_agent()",
    );

    disconnect_from_database(env, dbc);
}

#[test]
fn test_user_agent_named_database() {
    let tmpdir = TempDirectory::new();
    let (env, dbc) =
        driver_connect_to_database(&format!("Database={}/test_odbc_named.db", tmpdir.path));

    check_user_agent(
        dbc,
        "SELECT regexp_matches(user_agent, '^duckdb/.*(.*) odbc') FROM pragma_user_agent()",
    );

    disconnect_from_database(env, dbc);
}

#[test]
fn test_user_agent_named_database_custom_useragent() {
    let tmpdir = TempDirectory::new();
    let (env, dbc) = driver_connect_to_database(&format!(
        "Database={}/test_odbc_named_ua.db;custom_user_agent=CUSTOM_STRING",
        tmpdir.path
    ));

    check_user_agent(
        dbc,
        "SELECT regexp_matches(user_agent, '^duckdb/.*(.*) odbc CUSTOM_STRING') FROM pragma_user_agent()",
    );

    disconnect_from_database(env, dbc);
}

// Creates a table, inserts a row, selects the row, fetches the result and checks it, then disconnects and
// reconnects to make sure the data is still there
#[test]
fn connect_with_named_file_disconnect_and_reconnect() {
    let tmpdir = TempDirectory::new();
    let connection_string = format!("Database={}/test_odbc_named.db", tmpdir.path);
    let mut hstmt: SQLHANDLE = SQL_NULL_HSTMT;

    let (env, dbc) = driver_connect_to_database(&connection_string);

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
            "SQLExecDirect (create table)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE OR REPLACE TABLE test_table (a INTEGER)").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLExecDirect (insert row)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("INSERT INTO test_table VALUES (1)").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLExecDirect (select row)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test_table").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch (select row)", hstmt, SQLFetch, hstmt);
    }

    data_check(hstmt, 1, "1");

    disconnect_from_database(env, dbc);

    // Reconnect to the database
    let (env, dbc) = driver_connect_to_database(&connection_string);

    hstmt = SQL_NULL_HSTMT;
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
            "SQLExecDirect (select row)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test_table").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch (select row)", hstmt, SQLFetch, hstmt);
    }

    data_check(hstmt, 1, "1");

    disconnect_from_database(env, dbc);
}

#[test]
fn test_worker_threads() {
    // Single thread
    let (env, dbc) = driver_connect_to_database("threads=1");
    check_worker_threads(dbc, 1);
    disconnect_from_database(env, dbc);

    // Default, must be the number of CPU cores
    let Ok(processor_count) = std::thread::available_parallelism() else {
        println!("Cannot detect the number of CPU cores, skipping 'Test worker threads' test");
        return;
    };
    let (env, dbc) = driver_connect_to_database("");
    check_worker_threads(dbc, processor_count.get());
    disconnect_from_database(env, dbc);
}

#[test]
fn test_connection_string_without_null_terminator() {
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

        let conn_string_prefix = "Driver={DuckDB Driver};";
        // This connection option is deliberately invalid
        let conn_string_suffix = "threads=0;";
        let conn_string_len = conn_string_prefix.len() as SQLSMALLINT;
        let conn_string = format!("{conn_string_prefix}{conn_string_suffix}");

        let ret = SQLDriverConnectW(
            dbc,
            null_mut(),
            convert_to_sqlwchar_nts(&conn_string).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_DRIVER_COMPLETE,
        );
        assert_eq!(ret, SQL_ERROR);

        execute_and_check!(
            "SQLDriverConnectW",
            null_mut(),
            SQLDriverConnectW,
            dbc,
            null_mut(),
            convert_to_sqlwchar(&conn_string).as_mut_ptr(),
            conn_string_len,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_DRIVER_COMPLETE
        );
    }

    disconnect_from_database(env, dbc);
}
