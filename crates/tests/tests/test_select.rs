use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn alloc_statement(dbc: SQLHANDLE) -> SQLHSTMT {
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

fn free_statement(hstmt: SQLHSTMT) {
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

// A query with 1600 columns
fn wide_query() -> String {
    let columns: Vec<String> = (1..1600).map(|i: i32| i.to_string()).collect();
    format!("SELECT {}", columns.join(", "))
}

fn check_union_rows(hstmt: SQLHSTMT) {
    unsafe {
        // Fetch the first row
        execute_and_check!(
            "SQLFetch (SELECT 1 UNION ALL SELECT 2)",
            hstmt,
            SQLFetch,
            hstmt
        );
        data_check(hstmt, 1, "1");

        // Fetch the second row
        execute_and_check!(
            "SQLFetch (SELECT 1 UNION ALL SELECT 2)",
            hstmt,
            SQLFetch,
            hstmt
        );
        data_check(hstmt, 1, "2");

        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
}

fn check_wide_row(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!("SQLFetch (SELECT 1600 columns)", hstmt, SQLFetch, hstmt);
    }
    for i in 1..1600u16 {
        data_check(hstmt, i, &i.to_string());
    }
}

#[test]
fn test_select_statement() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    unsafe {
        execute_and_check!(
            "SQLExecDirect (SELECT 1 UNION ALL SELECT 2)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT 1 UNION ALL SELECT 2").as_mut_ptr(),
            SQL_NTS
        );
    }
    check_union_rows(hstmt);

    unsafe {
        execute_and_check!(
            "SQLExecDirect (SELECT 1600 columns)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(&wide_query()).as_mut_ptr(),
            SQL_NTS
        );
    }
    check_wide_row(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_select_statement_wide() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    unsafe {
        execute_and_check!(
            "SQLExecDirectW (SELECT 1 UNION ALL SELECT 2)",
            hstmt,
            SQLExecDirectW,
            hstmt,
            convert_to_sqlwchar_nts("SELECT 1 UNION ALL SELECT 2").as_mut_ptr(),
            SQL_NTS
        );
    }
    check_union_rows(hstmt);

    unsafe {
        execute_and_check!(
            "SQLExecDirectW (SELECT 1600 columns)",
            hstmt,
            SQLExecDirectW,
            hstmt,
            convert_to_sqlwchar_nts(&wide_query()).as_mut_ptr(),
            SQL_NTS
        );
    }
    check_wide_row(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_empty_string() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let empty_queries = ["", " --", "/* I am a comment */"];
    for query in empty_queries {
        unsafe {
            execute_and_check!(
                "SQLExecDirect (empty string)",
                hstmt,
                SQLExecDirect,
                hstmt,
                convert_to_sqlchar(query).as_mut_ptr(),
                SQL_NTS
            );
            let ret = SQLFetch(hstmt);
            assert_eq!(ret, SQL_ERROR);
        }
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "HY000");
        assert!(message.contains("No statement found"), "{message}");

        let ret = unsafe { SQLPrepare(hstmt, convert_to_sqlchar(query).as_mut_ptr(), SQL_NTS) };
        assert_eq!(ret, SQL_ERROR);
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "42000");
        assert!(message.contains("No statement to prepare"), "{message}");
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

fn get_char_data(hstmt: SQLHSTMT, col: SQLUSMALLINT, ind: *mut SQLLEN) -> String {
    let mut fetched = vec![0 as SQLCHAR; 64];
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            SQL_C_CHAR,
            fetched.as_mut_ptr().cast(),
            fetched.len() as SQLLEN,
            ind
        );
    }
    convert_to_string(&fetched)
}

fn concise_type(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> SQLLEN {
    let mut sql_type: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLColAttribute",
            hstmt,
            SQLColAttribute,
            hstmt,
            col,
            SQL_DESC_CONCISE_TYPE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut sql_type
        );
    }
    sql_type
}

#[test]
fn test_variant() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    unsafe {
        execute_and_check!(
            "SQLExecDirect (VARIANT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT 'foo'::VARCHAR::VARIANT AS col1, NULL::VARIANT AS col2, 42::INTEGER::VARIANT AS col3"
            )
            .as_mut_ptr(),
            SQL_NTS
        );
    }

    assert_eq!(concise_type(hstmt, 3), SQL_VARCHAR as SQLLEN);

    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }

    assert_eq!(get_char_data(hstmt, 1, null_mut()), "foo");

    let mut ind: SQLLEN = 0;
    get_char_data(hstmt, 2, &mut ind);
    assert_eq!(ind, SQL_NULL_DATA);

    assert_eq!(get_char_data(hstmt, 3, null_mut()), "42");

    let mut fetched: i32 = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            3,
            SQL_C_LONG,
            (&raw mut fetched).cast(),
            size_of_val(&fetched) as SQLLEN,
            null_mut()
        );
    }
    assert_eq!(fetched, 42);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_core_geometry() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    exec_sql(hstmt, "CREATE TABLE t1 (g GEOMETRY('OGC:CRS84'))");
    exec_sql(hstmt, "INSERT INTO t1 VALUES('POINT(41.1 42.2)'::GEOMETRY)");
    exec_sql(hstmt, "SELECT g FROM t1");

    assert_eq!(concise_type(hstmt, 1), SQL_VARBINARY as SQLLEN);

    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }

    let mut len: SQLLEN = 0;
    get_char_data(hstmt, 1, &mut len);
    assert_eq!(len, 17);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
