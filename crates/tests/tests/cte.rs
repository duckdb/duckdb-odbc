use duckdb_odbc_tests::*;

fn run_data_check_on_table(hstmt: SQLHSTMT, num_rows: i32) {
    for i in 1..=num_rows {
        unsafe {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        }
        data_check(hstmt, 1, &i.to_string());
        data_check(hstmt, 2, &format!("foo{i}"));
    }
}

// Test Simple With Query
fn simple_with_test(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLExectDirect(WITH)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "with recursive cte as (select g, 'foo' || g as foocol from generate_series(1,10) as g(g)) select * \
                 from cte;"
            )
            .as_mut_ptr(),
            SQL_NTS
        );
    }

    run_data_check_on_table(hstmt, 10);

    unsafe {
        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

// Test With Query with Prepare and Execute
fn prepared_with_test(hstmt: SQLHSTMT) {
    let mut param: SQLINTEGER = 3;
    let mut param_len: SQLLEN = size_of_val(&param) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLPrepare(WITH)",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar(
                "with cte as (select g, 'foo' || g as foocol from generate_series(1,10) as g(g)) select * from cte \
                 WHERE g < ?"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_INTEGER,
            SQL_INTEGER,
            0,
            0,
            (&raw mut param).cast(),
            size_of_val(&param) as SQLLEN,
            &mut param_len
        );

        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }

    run_data_check_on_table(hstmt, 2);

    unsafe {
        execute_and_check!("SQLFreeStmt(CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

/// Runs two WITH queries and checks the results
#[test]
fn test_cte() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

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

    simple_with_test(hstmt);
    prepared_with_test(hstmt);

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

    disconnect_from_database(env, dbc);
}
