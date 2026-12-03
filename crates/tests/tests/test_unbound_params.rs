use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn check_concise_types(hstmt: SQLHSTMT, expected: [SQLSMALLINT; 2]) {
    let mut ctype: SQLLEN = -1;
    unsafe {
        execute_and_check!(
            "SQLColAttribute",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_CONCISE_TYPE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut ctype
        );
        assert_eq!(ctype, expected[0] as SQLLEN);
        execute_and_check!(
            "SQLColAttribute",
            hstmt,
            SQLColAttribute,
            hstmt,
            2,
            SQL_DESC_CONCISE_TYPE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut ctype
        );
        assert_eq!(ctype, expected[1] as SQLLEN);
    }
}

fn get_int(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> i32 {
    let mut fetched: i32 = -1;
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            SQL_C_SLONG,
            (&raw mut fetched).cast(),
            size_of_val(&fetched) as SQLLEN,
            null_mut()
        );
    }
    fetched
}

fn get_string(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> String {
    let mut fetched = [0 as SQLCHAR; 64];
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            SQL_C_CHAR,
            fetched.as_mut_ptr().cast(),
            size_of_val(&fetched) as SQLLEN,
            null_mut()
        );
    }
    convert_to_string(&fetched)
}

#[test]
fn test_bound_all_parameters_false_case_with_sqlexecdirect() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        // Allocate a statement handle
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Supply parameters
        let mut param1: i32 = 42;
        let mut param1_len: SQLLEN = size_of_val(&param1) as SQLLEN;
        execute_and_check!(
            "SQLBindParameter (param)",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            (&raw mut param1).cast(),
            param1_len,
            &mut param1_len
        );
        let param2 = "foo";
        let mut param2_buffer = convert_to_sqlchar(param2);
        let mut param2_len: SQLLEN = param2.len() as SQLLEN;
        execute_and_check!(
            "SQLBindParameter (param)",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            param2_len as SQLULEN,
            0,
            param2_buffer.as_mut_ptr().cast(),
            param2_len,
            &mut param2_len
        );

        // Run the query: direct execution infers the parameter types from the supplied values, without a warning
        let ret_exec = SQLExecDirect(
            hstmt,
            convert_to_sqlchar("SELECT ?, ?").as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(ret_exec, SQL_SUCCESS);

        // Check that IRD was re-filled correctly
        check_concise_types(hstmt, [SQL_INTEGER, SQL_VARCHAR]);

        // Fetch and check the data
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        assert_eq!(get_int(hstmt, 1), param1);
        assert_eq!(get_string(hstmt, 2), param2);

        // Free the statement handle
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    disconnect_from_database(env, dbc);
}

#[test]
fn test_bound_all_parameters_false_case_with_sqlprepare_and_sqlexecute() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let mut param1: i32 = 42;
    let mut param1_len: SQLLEN = size_of_val(&param1) as SQLLEN;
    let param2 = "foo";
    let mut param2_buffer = convert_to_sqlchar(param2);
    let mut param2_len: SQLLEN = param2.len() as SQLLEN;

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        // Allocate a statement handle
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Prepare the query
        let ret_prepare = SQLPrepare(
            hstmt,
            convert_to_sqlchar("SELECT ?, ?").as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(ret_prepare, SQL_SUCCESS_WITH_INFO);

        // Supply parameters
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
            (&raw mut param1).cast(),
            param1_len,
            &mut param1_len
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
            param2_len as SQLULEN,
            0,
            param2_buffer.as_mut_ptr().cast(),
            param2_len,
            &mut param2_len
        );

        // Run the query
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);

        // Check that IRD was re-filled correctly
        check_concise_types(hstmt, [SQL_INTEGER, SQL_VARCHAR]);

        // Fetch and check the data
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        assert_eq!(get_int(hstmt, 1), param1);
        assert_eq!(get_string(hstmt, 2), param2);

        // Reset parameters before binding them in another order
        execute_and_check!(
            "SQLFreeStmt (PARAMS)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_RESET_PARAMS
        );

        // Supply parameters in reverse order
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            param2_len as SQLULEN,
            0,
            param2_buffer.as_mut_ptr().cast(),
            param2_len,
            &mut param2_len
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            (&raw mut param1).cast(),
            param1_len,
            &mut param1_len
        );

        // Run the query
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);

        // Check that IRD was re-filled correctly
        check_concise_types(hstmt, [SQL_VARCHAR, SQL_INTEGER]);

        // Fetch and check the data
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        assert_eq!(get_string(hstmt, 1), param2);
        assert_eq!(get_int(hstmt, 2), param1);

        // Free the statement handle
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    disconnect_from_database(env, dbc);
}
