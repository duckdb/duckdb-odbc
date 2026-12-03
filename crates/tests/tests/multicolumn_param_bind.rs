use duckdb_odbc_tests::*;

const MAX_INSERT_COUNT: usize = 2;
const MAX_BUFFER_SIZE: usize = 100;

#[test]
fn test_binding_multiple_columsn_at_once() {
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

        // Create a table
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "CREATE TABLE test_tbl (Column1 VARCHAR(100), Column2 VARCHAR(100))"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        // Free and re-allocate the statement handle to clear the statement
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
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Set the SQL_ATTR_PARAM_BIND_TYPE statement attribute to use column-wise binding.
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAM_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAM_BIND_TYPE,
            convert_to_sqlpointer(SQL_PARAM_BIND_BY_COLUMN),
            0
        );

        // Specify an array in which to return the status of each set of parameters.
        // Not a status value, so a set the driver did not report fails the check.
        let mut param_status = [SQLUSMALLINT::MAX; MAX_INSERT_COUNT];
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAM_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAM_STATUS_PTR,
            param_status.as_mut_ptr().cast(),
            0
        );

        // Specify an SQLULEN value into which to return the number of sets of parameters processed.
        let mut params_processed: SQLULEN = 0;
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMS_PROCESSED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMS_PROCESSED_PTR,
            (&raw mut params_processed).cast(),
            0
        );

        // Specify the number of parameter sets to be processed before execution occurs.
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(MAX_INSERT_COUNT),
            0
        );

        let (c1_r1, c1_r2) = ("John Doe", "Jane Doe");
        let (c2_r1, c2_r2) = ("John", "Jane");

        let mut c1_ind: [SQLLEN; MAX_INSERT_COUNT] = [c1_r1.len() as SQLLEN, c1_r2.len() as SQLLEN];
        let mut c2_ind: [SQLLEN; MAX_INSERT_COUNT] = [c2_r1.len() as SQLLEN, c2_r2.len() as SQLLEN];

        let mut c1 = [[0 as SQLCHAR; MAX_BUFFER_SIZE]; MAX_INSERT_COUNT];
        c1[0][..c1_r1.len()].copy_from_slice(c1_r1.as_bytes());
        c1[1][..c1_r2.len()].copy_from_slice(c1_r2.as_bytes());

        let mut c2 = [[0 as SQLCHAR; MAX_BUFFER_SIZE]; MAX_INSERT_COUNT];
        c2[0][..c2_r1.len()].copy_from_slice(c2_r1.as_bytes());
        c2[1][..c2_r2.len()].copy_from_slice(c2_r2.as_bytes());

        // Bind the parameters in column-wise fashion.
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            (MAX_BUFFER_SIZE - 1) as SQLULEN,
            0,
            c1.as_mut_ptr().cast(),
            MAX_BUFFER_SIZE as SQLLEN,
            c1_ind.as_mut_ptr()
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
            (MAX_BUFFER_SIZE - 1) as SQLULEN,
            0,
            c2.as_mut_ptr().cast(),
            MAX_BUFFER_SIZE as SQLLEN,
            c2_ind.as_mut_ptr()
        );

        // Execute the statement
        execute_and_check!(
            "SQLExecDirect (INSERT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("INSERT INTO test_tbl (Column1, Column2) VALUES (?, ?)")
                .as_mut_ptr(),
            SQL_NTS
        );

        // Verify that the correct number of parameter sets were processed.
        for &status in &param_status[..params_processed as usize] {
            assert_eq!(status, SQL_PARAM_SUCCESS);
        }

        // Close the cursor
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );

        // Get the data back and verify it
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test_tbl").as_mut_ptr(),
            SQL_NTS
        );

        loop {
            let ret = SQLFetch(hstmt);
            if ret == SQL_NO_DATA {
                break;
            }
            odbc_check(ret, "SQLFetch", hstmt);
            for j in 0..params_processed as usize {
                execute_and_check!(
                    "SQLGetData",
                    hstmt,
                    SQLGetData,
                    hstmt,
                    1,
                    SQL_C_CHAR,
                    c1[j].as_mut_ptr().cast(),
                    MAX_BUFFER_SIZE as SQLLEN,
                    &mut c1_ind[j]
                );
                execute_and_check!(
                    "SQLGetData",
                    hstmt,
                    SQLGetData,
                    hstmt,
                    2,
                    SQL_C_CHAR,
                    c2[j].as_mut_ptr().cast(),
                    MAX_BUFFER_SIZE as SQLLEN,
                    &mut c2_ind[j]
                );
            }
        }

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
