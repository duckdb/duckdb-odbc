use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// A column-wise parameter array of fixed-length C types has to store each set's own value
#[test]
fn test_parameter_array_with_fixed_length_types() {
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
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "CREATE TABLE param_array_fixed (i INTEGER, b BIGINT, d DOUBLE, dt DATE, ts TIMESTAMP, s VARCHAR)"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        const SET_COUNT: usize = 3;
        let mut i_vals: [SQLINTEGER; SET_COUNT] = [10, 20, 30];
        let mut b_vals: [SQLBIGINT; SET_COUNT] = [10000000000, 20000000000, 30000000000];
        let mut d_vals: [SQLDOUBLE; SET_COUNT] = [1.5, 2.5, 3.5];
        let mut dt_vals: [SQL_DATE_STRUCT; SET_COUNT] =
            [date(2024, 1, 1), date(2024, 2, 29), date(2024, 12, 31)];
        let mut ts_vals: [SQL_TIMESTAMP_STRUCT; SET_COUNT] = [
            timestamp(2024, 1, 1, 1, 2, 3),
            timestamp(2024, 2, 29, 13, 45, 10),
            timestamp(2024, 12, 31, 23, 59, 59),
        ];
        let mut s_vals: [[SQLCHAR; 8]; SET_COUNT] =
            [*b"a\0\0\0\0\0\0\0", *b"bb\0\0\0\0\0\0", *b"ccc\0\0\0\0\0"];
        let mut i_ind: [SQLLEN; SET_COUNT] = [0, SQL_NULL_DATA, 0];
        let mut b_ind: [SQLLEN; SET_COUNT] = [0, 0, 0];
        let mut d_ind: [SQLLEN; SET_COUNT] = [0, 0, 0];
        let mut dt_ind: [SQLLEN; SET_COUNT] = [0, 0, 0];
        let mut ts_ind: [SQLLEN; SET_COUNT] = [0, 0, 0];
        let mut s_ind: [SQLLEN; SET_COUNT] = [SQL_NTS as SQLLEN; SET_COUNT];
        let mut processed: SQLULEN = 0;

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
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(SET_COUNT),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMS_PROCESSED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMS_PROCESSED_PTR,
            (&raw mut processed).cast(),
            0
        );

        execute_and_check!(
            "SQLBindParameter (INTEGER)",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            i_vals.as_mut_ptr().cast(),
            0,
            i_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (BIGINT)",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_SBIGINT,
            SQL_BIGINT,
            0,
            0,
            b_vals.as_mut_ptr().cast(),
            0,
            b_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (DOUBLE)",
            hstmt,
            SQLBindParameter,
            hstmt,
            3,
            SQL_PARAM_INPUT,
            SQL_C_DOUBLE,
            SQL_DOUBLE,
            0,
            0,
            d_vals.as_mut_ptr().cast(),
            0,
            d_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (DATE)",
            hstmt,
            SQLBindParameter,
            hstmt,
            4,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_DATE,
            SQL_TYPE_DATE,
            0,
            0,
            dt_vals.as_mut_ptr().cast(),
            0,
            dt_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (TIMESTAMP)",
            hstmt,
            SQLBindParameter,
            hstmt,
            5,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_TIMESTAMP,
            SQL_TYPE_TIMESTAMP,
            0,
            0,
            ts_vals.as_mut_ptr().cast(),
            0,
            ts_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (VARCHAR)",
            hstmt,
            SQLBindParameter,
            hstmt,
            6,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            8,
            0,
            s_vals.as_mut_ptr().cast(),
            8,
            s_ind.as_mut_ptr()
        );

        execute_and_check!(
            "SQLExecDirect (INSERT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("INSERT INTO param_array_fixed VALUES (?, ?, ?, ?, ?, ?)")
                .as_mut_ptr(),
            SQL_NTS
        );
        assert_eq!(processed, SET_COUNT as SQLULEN);

        execute_and_check!(
            "SQLFreeStmt (SQL_RESET_PARAMS)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_RESET_PARAMS
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(1 as SQLULEN),
            0
        );
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT i, b, d, dt, ts, s FROM param_array_fixed ORDER BY rowid")
                .as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "10");
        data_check(hstmt, 2, "10000000000");
        data_check(hstmt, 3, "1.5");
        data_check(hstmt, 4, "2024-01-01");
        data_check(hstmt, 5, "2024-01-01 01:02:03");
        data_check(hstmt, 6, "a");

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, ""); // the NULL set
        data_check(hstmt, 2, "20000000000");
        data_check(hstmt, 3, "2.5");
        data_check(hstmt, 4, "2024-02-29");
        data_check(hstmt, 5, "2024-02-29 13:45:10");
        data_check(hstmt, 6, "bb");

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "30");
        data_check(hstmt, 2, "30000000000");
        data_check(hstmt, 3, "3.5");
        data_check(hstmt, 4, "2024-12-31");
        data_check(hstmt, 5, "2024-12-31 23:59:59");
        data_check(hstmt, 6, "ccc");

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

// A parameter set whose value cannot be converted is reported as failed and not executed
#[test]
fn test_parameter_array_with_a_value_that_does_not_convert() {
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
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE TABLE param_array_invalid (i INTEGER, dt DATE)")
                .as_mut_ptr(),
            SQL_NTS
        );

        const SET_COUNT: usize = 4;
        let mut i_vals: [SQLINTEGER; SET_COUNT] = [1, 2, 3, 4];
        // the second set has a date that does not exist, the last one too
        let mut dt_vals: [SQL_DATE_STRUCT; SET_COUNT] = [
            date(2024, 1, 1),
            date(2024, 2, 30),
            date(2024, 3, 1),
            date(2023, 2, 29),
        ];
        let mut i_ind: [SQLLEN; SET_COUNT] = [0, 0, 0, 0];
        let mut dt_ind: [SQLLEN; SET_COUNT] = [0, 0, 0, 0];
        // Not a status value, so a set the driver did not report fails the checks.
        let mut status: [SQLUSMALLINT; SET_COUNT] = [SQLUSMALLINT::MAX; SET_COUNT];
        let mut processed: SQLULEN = 0;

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
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(SET_COUNT),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAM_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAM_STATUS_PTR,
            status.as_mut_ptr().cast(),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMS_PROCESSED_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMS_PROCESSED_PTR,
            (&raw mut processed).cast(),
            0
        );
        // the date is bound first: a set fails even when a later parameter of it converts
        execute_and_check!(
            "SQLBindParameter (DATE)",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_DATE,
            SQL_TYPE_DATE,
            0,
            0,
            dt_vals.as_mut_ptr().cast(),
            0,
            dt_ind.as_mut_ptr()
        );
        execute_and_check!(
            "SQLBindParameter (INTEGER)",
            hstmt,
            SQLBindParameter,
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_SLONG,
            SQL_INTEGER,
            0,
            0,
            i_vals.as_mut_ptr().cast(),
            0,
            i_ind.as_mut_ptr()
        );

        let ret = SQLExecDirect(
            hstmt,
            convert_to_sqlchar("INSERT INTO param_array_invalid (dt, i) VALUES (?, ?)")
                .as_mut_ptr(),
            SQL_NTS,
        );
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        assert_eq!(processed, SET_COUNT as SQLULEN);
        assert_eq!(status[0], SQL_PARAM_SUCCESS);
        assert_eq!(status[1], SQL_PARAM_ERROR);
        assert_eq!(status[2], SQL_PARAM_SUCCESS);
        assert_eq!(status[3], SQL_PARAM_ERROR);

        execute_and_check!(
            "SQLFreeStmt (SQL_RESET_PARAMS)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_RESET_PARAMS
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAMSET_SIZE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAMSET_SIZE,
            convert_to_sqlpointer(1 as SQLULEN),
            0
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_PARAM_STATUS_PTR)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_PARAM_STATUS_PTR,
            null_mut(),
            0
        );
        execute_and_check!(
            "SQLExecDirect (SELECT)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT i, dt FROM param_array_invalid ORDER BY i").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "1");
        data_check(hstmt, 2, "2024-01-01");
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "3");
        data_check(hstmt, 2, "2024-03-01");
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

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

fn date(year: SQLSMALLINT, month: SQLUSMALLINT, day: SQLUSMALLINT) -> SQL_DATE_STRUCT {
    SQL_DATE_STRUCT { year, month, day }
}

fn timestamp(
    year: SQLSMALLINT,
    month: SQLUSMALLINT,
    day: SQLUSMALLINT,
    hour: SQLUSMALLINT,
    minute: SQLUSMALLINT,
    second: SQLUSMALLINT,
) -> SQL_TIMESTAMP_STRUCT {
    SQL_TIMESTAMP_STRUCT {
        year,
        month,
        day,
        hour,
        minute,
        second,
        fraction: 0,
    }
}
