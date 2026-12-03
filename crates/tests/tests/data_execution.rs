use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn data_at_execution(hstmt: SQLHSTMT) {
    unsafe {
        // Prepare a statement
        execute_and_check!(
            "SQLPrepareW",
            hstmt,
            SQLPrepareW,
            hstmt,
            convert_to_sqlwchar_nts("SELECT id FROM bytea_table WHERE t = ? OR t = ?").as_mut_ptr(),
            SQL_NTS
        );

        let mut param_1 = convert_to_sqlchar("bar");
        let param_1_bytes = convert_to_string(&param_1).len() as SQLLEN;
        let mut param_1_len: SQLLEN = SQL_DATA_AT_EXEC;
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_BINARY,
            SQL_VARCHAR,
            param_1_bytes as SQLULEN,
            0,
            convert_to_sqlpointer(1),
            0,
            &mut param_1_len
        );

        let mut param_2_len: SQLLEN = SQL_DATA_AT_EXEC;
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_BINARY,
            SQL_VARCHAR,
            6,
            0,
            convert_to_sqlpointer(2),
            0,
            &mut param_2_len
        );

        // Execute the statement
        let ret = SQLExecute(hstmt);
        assert_eq!(ret, SQL_NEED_DATA);

        // Set the parameter data
        let mut param_id: SQLPOINTER = null_mut();
        let ret = loop {
            let ret = SQLParamData(hstmt, &mut param_id);
            if ret != SQL_NEED_DATA {
                break ret;
            }
            if param_id == convert_to_sqlpointer(1) {
                execute_and_check!(
                    "SQLPutData",
                    hstmt,
                    SQLPutData,
                    hstmt,
                    param_1.as_mut_ptr().cast(),
                    param_1_bytes
                );
            } else if param_id == convert_to_sqlpointer(2) {
                execute_and_check!(
                    "SQLPutData",
                    hstmt,
                    SQLPutData,
                    hstmt,
                    convert_to_sqlpointer(c"foo"),
                    3
                );
                execute_and_check!(
                    "SQLPutData",
                    hstmt,
                    SQLPutData,
                    hstmt,
                    convert_to_sqlpointer(c"bar"),
                    3
                );
            } else {
                panic!("Unexpected parameter id");
            }
        };
        odbc_check(ret, "SQLParamData", hstmt);

        // Fetch the results
        for i in 2..4 {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            data_check(hstmt, 0, &i.to_string());
        }

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

fn array_binding_data_at_execution(hstmt: SQLHSTMT) {
    let mut str_ind: [SQLLEN; 2] = [SQL_DATA_AT_EXEC, SQL_DATA_AT_EXEC];
    // Not a status value, so a set the driver did not report fails the check.
    let mut status: [SQLUSMALLINT; 2] = [SQLUSMALLINT::MAX; 2];
    let mut num_processed: SQLULEN = 0;

    unsafe {
        // Prepare a statement
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT id FROM bytea_table WHERE t = ?").as_mut_ptr(),
            SQL_NTS
        );

        // Set STMT attributes PARAM_BIND_TYPE, PARAM_STATUS_PTR, PARAMS_PROCESSED_PTR, and PARAMSET_SIZE
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAM_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAM_BIND_TYPE,
            convert_to_sqlpointer(SQL_PARAM_BIND_BY_COLUMN),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttrW(SQL_ATTR_PARAM_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttrW,
            hstmt,
            SQL_ATTR_PARAM_STATUS_PTR,
            status.as_mut_ptr().cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr(SQL_ATTR_PARAMS_PROCESSED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMS_PROCESSED_PTR,
            (&raw mut num_processed).cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr(SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(2),
            0
        );

        // Bind the array
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_BINARY,
            SQL_VARBINARY,
            5,
            0,
            convert_to_sqlpointer(1),
            0,
            str_ind.as_mut_ptr()
        );

        // Execute the statement
        let ret = SQLExecute(hstmt);
        assert_eq!(ret, SQL_NEED_DATA);

        // Set the parameter data
        let mut param_id: SQLPOINTER = null_mut();
        let ret = loop {
            let ret = SQLParamData(hstmt, &mut param_id);
            if ret != SQL_NEED_DATA {
                break ret;
            }
            match num_processed {
                1 => execute_and_check!(
                    "SQLPutData",
                    hstmt,
                    SQLPutData,
                    hstmt,
                    convert_to_sqlpointer(c"foo"),
                    3
                ),
                2 => execute_and_check!(
                    "SQLPutData",
                    hstmt,
                    SQLPutData,
                    hstmt,
                    convert_to_sqlpointer(c"barf"),
                    4
                ),
                _ => panic!("Unexpected parameter id"),
            }
        };
        odbc_check(ret, "SQLParamData", hstmt);

        for &param_status in &status[..num_processed as usize] {
            assert_eq!(param_status, SQL_PARAM_SUCCESS);
        }

        // Fetch the results
        let mut i = 4;
        loop {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            data_check(hstmt, 0, &i.to_string());

            let ret = SQLMoreResults(hstmt);
            if ret == SQL_NO_DATA {
                break;
            } else if ret != SQL_SUCCESS && ret != SQL_SUCCESS_WITH_INFO {
                odbc_check(ret, "SQLMoreResults", hstmt);
            }
            i += 1;
        }
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);
    }
}

#[test]
fn test_sqlbindparameter_sqlparamdata_and_sqlputdata() {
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
    }

    initialize_database(hstmt);

    // Tests data-at-execution for a single parameter
    data_at_execution(hstmt);

    // Tests data-at-execution for an array of parameters
    array_binding_data_at_execution(hstmt);

    unsafe {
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

// Execute a pivot statement
#[test]
fn pivot_statement() {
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

        exec_sql(
            hstmt,
            "CREATE TABLE Cities (Country VARCHAR, Name VARCHAR, Year INT, Population INT);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('NL', 'Amsterdam', 2000, 1005);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('NL', 'Amsterdam', 2010, 1065);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('NL', 'Amsterdam', 2020, 1158);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'Seattle', 2000, 564);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'Seattle', 2010, 608);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'Seattle', 2020, 738);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'New York City', 2000, 8015);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'New York City', 2010, 8175);",
        );
        exec_sql(
            hstmt,
            "INSERT INTO Cities VALUES ('US', 'New York City', 2020, 8772);",
        );

        // Pivot the table
        let ret = SQLExecDirect(
            hstmt,
            convert_to_sqlchar(
                "SELECT * FROM (PIVOT Cities ON Year USING sum(Population) order by Country, Name);",
            )
            .as_mut_ptr(),
            SQL_NTS,
        );
        if ret != SQL_SUCCESS {
            let mut state = String::new();
            let mut message = String::new();
            access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
            panic!("SQLExecDirect failed with state: {state} and message: {message}");
        }

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "NL");
        data_check(hstmt, 2, "Amsterdam");
        data_check(hstmt, 3, "1005");
        data_check(hstmt, 4, "1065");
        data_check(hstmt, 5, "1158");
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "US");
        data_check(hstmt, 2, "New York City");
        data_check(hstmt, 3, "8015");
        data_check(hstmt, 4, "8175");
        data_check(hstmt, 5, "8772");
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "US");
        data_check(hstmt, 2, "Seattle");
        data_check(hstmt, 3, "564");
        data_check(hstmt, 4, "608");
        data_check(hstmt, 5, "738");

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
