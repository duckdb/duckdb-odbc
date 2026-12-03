use std::ptr::null_mut;

use duckdb_odbc_tests::*;

const HELLO_BG_UTF8: [SQLCHAR; 18] = [
    0xd0, 0x97, 0xd0, 0xb4, 0xd1, 0x80, 0xd0, 0xb0, 0xd0, 0xb2, 0xd0, 0xb5, 0xd0, 0xb9, 0xd1, 0x82,
    0xd0, 0xb5,
];
const HELLO_BG_UTF16: [SQLWCHAR; 9] = [
    0x0417, 0x0434, 0x0440, 0x0430, 0x0432, 0x0435, 0x0439, 0x0442, 0x0435,
];

fn utf16_length(buffer: &[SQLWCHAR]) -> usize {
    buffer
        .iter()
        .position(|unit| *unit == 0)
        .unwrap_or(buffer.len())
}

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

fn exec_direct(msg: &str, hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            msg,
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

#[test]
fn test_sqlbindparameter_with_wvarchar_type() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    exec_direct(
        "SQLExecDirect",
        hstmt,
        "CREATE TABLE widechar_bind_test (col1 VARCHAR)",
    );

    let mut hello_bg_utf16 = HELLO_BG_UTF16;
    let hello_bg_utf16_len_bytes = size_of_val(&hello_bg_utf16) as SQLLEN;
    let mut ind: SQLLEN = hello_bg_utf16_len_bytes;
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("INSERT INTO widechar_bind_test VALUES (?)").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_WCHAR,
            SQL_WVARCHAR,
            hello_bg_utf16_len_bytes as SQLULEN,
            0,
            hello_bg_utf16.as_mut_ptr().cast(),
            hello_bg_utf16_len_bytes,
            &mut ind
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }

    // Fetch and check UTF-16
    exec_direct("SQLExecDirect", hstmt, "SELECT * FROM widechar_bind_test");
    let mut buf_utf16 = vec![0 as SQLWCHAR; 256];
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_WCHAR,
            buf_utf16.as_mut_ptr().cast(),
            (buf_utf16.len() * size_of::<SQLWCHAR>()) as SQLLEN,
            null_mut()
        );
    }
    assert_eq!(utf16_length(&buf_utf16), HELLO_BG_UTF16.len());
    assert_eq!(buf_utf16[..HELLO_BG_UTF16.len()], HELLO_BG_UTF16);

    // Fetch and check UTF-8
    exec_direct("SQLExecDirect", hstmt, "SELECT * FROM widechar_bind_test");
    let mut buf_utf8 = vec![0 as SQLCHAR; 256];
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_CHAR,
            buf_utf8.as_mut_ptr().cast(),
            buf_utf8.len() as SQLLEN,
            null_mut()
        );
    }
    let utf8_len = buf_utf8
        .iter()
        .position(|unit| *unit == 0)
        .unwrap_or(buf_utf8.len());
    assert_eq!(utf8_len, HELLO_BG_UTF8.len());
    assert_eq!(buf_utf8[..HELLO_BG_UTF8.len()], HELLO_BG_UTF8);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

mod test_sqlbindparameter_with_mismatched_c_and_sql_types {
    use super::*;

    // ASCII -> UTF-16, for building SQL_C_WCHAR parameter buffers in tests.
    fn widen(s: &str) -> Vec<SQLWCHAR> {
        s.bytes().map(SQLWCHAR::from).collect()
    }

    fn fetch_count(hstmt: SQLHSTMT) -> SQLBIGINT {
        let mut count: SQLBIGINT = -1;
        unsafe {
            execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            execute_and_check!(
                "SQLGetData (count)",
                hstmt,
                SQLGetData,
                hstmt,
                1,
                SQL_C_SBIGINT,
                (&raw mut count).cast(),
                size_of_val(&count) as SQLLEN,
                null_mut()
            );
        }
        count
    }

    struct Fixture {
        env: SQLHANDLE,
        dbc: SQLHANDLE,
        hstmt: SQLHSTMT,
    }

    fn setup() -> Fixture {
        let (env, dbc) = connect_to_database();
        let hstmt = alloc_statement(dbc);
        exec_direct(
            "SQLExecDirect (create)",
            hstmt,
            "CREATE OR REPLACE TABLE param_mix (region VARCHAR, amount DECIMAL(10,2), d DATE, ts TIMESTAMP, \
             tm TIME, flag BOOLEAN, big HUGEINT)",
        );
        exec_direct(
            "SQLExecDirect (insert)",
            hstmt,
            "INSERT INTO param_mix VALUES ('North', 42.00, DATE '2024-01-01', TIMESTAMP '2024-01-01 12:34:56', \
             TIME '12:34:56', true, 123456789012345678901234567890), ('South', 7.50, DATE '2024-02-02', \
             TIMESTAMP '2024-02-02 01:02:03', TIME '01:02:03', false, 1)",
        );
        Fixture { env, dbc, hstmt }
    }

    fn teardown(fixture: Fixture) {
        free_statement(fixture.hstmt);
        disconnect_from_database(fixture.env, fixture.dbc);
    }

    // Prepares `query`, binds the one parameter (`ind` is both the buffer length and the indicator) and executes.
    #[allow(clippy::too_many_arguments)]
    fn prepare_bind_execute(
        hstmt: SQLHSTMT,
        query: &str,
        value_type: SQLSMALLINT,
        parameter_type: SQLSMALLINT,
        column_size: SQLULEN,
        decimal_digits: SQLSMALLINT,
        buffer: SQLPOINTER,
        ind: &mut SQLLEN,
    ) {
        unsafe {
            execute_and_check!(
                "SQLPrepare",
                hstmt,
                SQLPrepare,
                hstmt,
                convert_to_sqlchar(query).as_mut_ptr(),
                SQL_NTS
            );
            execute_and_check!(
                "SQLBindParameter",
                hstmt,
                SQLBindParameter,
                hstmt,
                1,
                SQL_PARAM_INPUT,
                value_type,
                parameter_type,
                column_size,
                decimal_digits,
                buffer,
                *ind,
                ind
            );
            execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        }
    }

    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_varchar() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("North");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE region = ?",
            SQL_C_WCHAR,
            SQL_VARCHAR,
            buf.len() as SQLULEN,
            0,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    // A DECIMAL slicer arrives from Power BI as a text buffer bound against SQL_DECIMAL.
    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_decimal() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("42.00");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE amount = ?",
            SQL_C_WCHAR,
            SQL_DECIMAL,
            10,
            2,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    // Same path via a narrow SQL_C_CHAR buffer.
    #[test]
    fn sql_c_char_buffer_bound_as_sql_decimal() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut s = b"42.00".to_vec();
        let mut ind = s.len() as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE amount = ?",
            SQL_C_CHAR,
            SQL_DECIMAL,
            10,
            2,
            s.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    // A DATE filter arrives as text bound against SQL_TYPE_DATE.
    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_type_date() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("2024-01-01");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE d = ?",
            SQL_C_WCHAR,
            SQL_TYPE_DATE,
            10,
            0,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_type_timestamp() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("2024-01-01 12:34:56");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE ts = ?",
            SQL_C_WCHAR,
            SQL_TYPE_TIMESTAMP,
            23,
            3,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_type_time() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("12:34:56");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE tm = ?",
            SQL_C_WCHAR,
            SQL_TYPE_TIME,
            8,
            0,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    // Boolean: DuckDB casts the text 'true' to BOOLEAN for the comparison.
    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_bit_boolean() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("true");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE flag = ?",
            SQL_C_WCHAR,
            SQL_BIT,
            5,
            0,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }

    // HUGEINT exceeds 64 bits; binding it as text is the only way it round-trips.
    #[test]
    fn sql_c_wchar_buffer_bound_as_sql_numeric_hugeint() {
        let fixture = setup();
        let hstmt = fixture.hstmt;
        let mut buf = widen("123456789012345678901234567890");
        let mut ind = (buf.len() * size_of::<SQLWCHAR>()) as SQLLEN;
        prepare_bind_execute(
            hstmt,
            "SELECT count(*) FROM param_mix WHERE big = ?",
            SQL_C_WCHAR,
            SQL_NUMERIC,
            30,
            0,
            buf.as_mut_ptr().cast(),
            &mut ind,
        );
        assert_eq!(fetch_count(hstmt), 1);
        teardown(fixture);
    }
}
