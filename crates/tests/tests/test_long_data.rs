use duckdb_odbc_tests::*;

struct Handles {
    env: SQLHANDLE,
    dbc: SQLHANDLE,
    hstmt: SQLHSTMT,
}

fn get_data_ready(value: &str) -> Handles {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    let mut value_buf = convert_to_sqlchar(value);
    let mut param_len = value.len() as SQLLEN;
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
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE TABLE longdata_test (col1 VARCHAR)").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("INSERT INTO longdata_test VALUES (?)").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            0,
            0,
            value_buf.as_mut_ptr().cast(),
            param_len,
            &mut param_len
        );

        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM longdata_test").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    Handles { env, dbc, hstmt }
}

fn clean_up(handles: Handles) {
    let hstmt = handles.hstmt;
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
    disconnect_from_database(handles.env, handles.dbc);
}

fn get_data(
    hstmt: SQLHSTMT,
    fetch_type: SQLSMALLINT,
    buf: &mut [u8],
    len_ret: &mut SQLLEN,
) -> SQLRETURN {
    unsafe {
        SQLGetData(
            hstmt,
            1,
            fetch_type,
            buf.as_mut_ptr().cast(),
            buf.len() as SQLLEN,
            len_ret,
        )
    }
}

#[track_caller]
fn check_no_data(hstmt: SQLHSTMT, fetch_type: SQLSMALLINT) {
    let ret = unsafe {
        SQLGetData(
            hstmt,
            1,
            fetch_type,
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(ret, SQL_NO_DATA);
}

// Test long SQLGetData with SQL_CHAR

const VALUE: &str = "abcde";

#[test]
fn test_long_sqlgetdata_with_sql_char_large_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_CHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; 64];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[value.len()], b'\0');
    assert_eq!(convert_to_string(&buf), value);

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_char_exact_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_CHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; value.len() + 1];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[value.len()], b'\0');
    assert_eq!(convert_to_string(&buf), value);

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_char_short_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_CHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; 3];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[0], b'a');
    assert_eq!(buf[1], b'b');
    assert_eq!(buf[2], b'\0');

    let mut buf = vec![b'x'; 3];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, value.len() as SQLLEN - 2);
    assert_eq!(buf[0], b'c');
    assert_eq!(buf[1], b'd');
    assert_eq!(buf[2], b'\0');

    let mut buf = vec![b'x'; 3];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, 1);
    assert_eq!(buf[0], b'e');
    assert_eq!(buf[1], b'\0');
    assert_eq!(buf[2], b'x');

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_char_no_null_term_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_CHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; value.len()];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[value.len() - 1], b'\0');
    assert_eq!(convert_to_string(&buf), value[..value.len() - 1]);

    let mut buf = vec![b'x'; 2];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, 1);
    assert_eq!(buf[0], b'e');
    assert_eq!(buf[1], b'\0');

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

// Test long SQLGetData with SQL_WCHAR

const VALUE_WIDE: [u8; 10] = [b'a', 0, b'b', 0, b'c', 0, b'd', 0, b'e', 0];

#[test]
fn test_long_sqlgetdata_with_sql_wchar_large_buffer() {
    let fetch_type = SQL_C_WCHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(VALUE);

    let mut buf = vec![b'x'; 64];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN);
    assert_eq!(buf[VALUE_WIDE.len()], b'\0');
    assert_eq!(buf[VALUE_WIDE.len() + 1], b'\0');
    assert_eq!(buf[..VALUE_WIDE.len()], VALUE_WIDE);

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_wchar_exact_buffer() {
    let fetch_type = SQL_C_WCHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(VALUE);

    let mut buf = vec![b'x'; VALUE_WIDE.len() + 2];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN);
    assert_eq!(buf[VALUE_WIDE.len()], b'\0');
    assert_eq!(buf[VALUE_WIDE.len() + 1], b'\0');
    assert_eq!(buf[..VALUE_WIDE.len()], VALUE_WIDE);

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_wchar_short_buffer() {
    let fetch_type = SQL_C_WCHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(VALUE);

    let mut buf = vec![b'x'; 6];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN);
    assert_eq!(buf[0], b'a');
    assert_eq!(buf[2], b'b');
    assert_eq!(buf[4], b'\0');
    assert_eq!(buf[5], b'\0');

    let mut buf = vec![b'x'; 6];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN - 4);
    assert_eq!(buf[0], b'c');
    assert_eq!(buf[2], b'd');
    assert_eq!(buf[4], b'\0');
    assert_eq!(buf[5], b'\0');

    let mut buf = vec![b'x'; 6];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN - 8);
    assert_eq!(buf[0], b'e');
    assert_eq!(buf[2], b'\0');
    assert_eq!(buf[3], b'\0');

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_wchar_no_null_term_buffer() {
    let fetch_type = SQL_C_WCHAR;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(VALUE);

    let mut buf = vec![b'x'; VALUE_WIDE.len()];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN);
    assert_eq!(buf[VALUE_WIDE.len() - 2], b'\0');
    assert_eq!(buf[VALUE_WIDE.len() - 1], b'\0');
    assert_eq!(
        buf[..VALUE_WIDE.len() - 2],
        VALUE_WIDE[..VALUE_WIDE.len() - 2]
    );

    let mut buf = vec![b'x'; 4];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, VALUE_WIDE.len() as SQLLEN - 8);
    assert_eq!(buf[0], b'e');
    assert_eq!(buf[2], b'\0');
    assert_eq!(buf[3], b'\0');

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

// Test long SQLGetData with SQL_BINARY

#[test]
fn test_long_sqlgetdata_with_sql_binary_large_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_BINARY;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; 64];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[value.len()], b'x');
    assert_eq!(&buf[..value.len()], value.as_bytes());

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_binary_exact_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_BINARY;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; value.len()];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(&buf[..value.len()], value.as_bytes());

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}

#[test]
fn test_long_sqlgetdata_with_sql_binary_short_buffer() {
    let value = VALUE;
    let fetch_type = SQL_C_BINARY;
    let mut len_ret: SQLLEN = 0;
    let handles = get_data_ready(value);

    let mut buf = vec![b'x'; 2];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);

    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, value.len() as SQLLEN);
    assert_eq!(buf[0], b'a');
    assert_eq!(buf[1], b'b');

    let mut buf = vec![b'x'; 2];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(len_ret, value.len() as SQLLEN - 2);
    assert_eq!(buf[0], b'c');
    assert_eq!(buf[1], b'd');

    let mut buf = vec![b'x'; 2];
    let ret = get_data(handles.hstmt, fetch_type, &mut buf, &mut len_ret);
    assert_eq!(ret, SQL_SUCCESS);
    assert_eq!(len_ret, 1);
    assert_eq!(buf[0], b'e');
    assert_eq!(buf[1], b'x');

    check_no_data(handles.hstmt, fetch_type);

    clean_up(handles);
}
