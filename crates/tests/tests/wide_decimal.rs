//! DECIMAL types wider than 38 digits: the engine stores them as a BIGNUM instead of a fixed-size integer, and
//! binds them by default (the sum of two DECIMAL(38,2) is a DECIMAL(39,2)). The widths below cross the boundaries
//! that matter to the driver: just past the 128-bit tier, the 256-bit range, the last width that fits a byte, and
//! one that does not.

use std::ptr::null_mut;

use duckdb_odbc_tests::*;

#[derive(Clone, Copy)]
struct WideType {
    width: u32,
    scale: u32,
}

const fn wide(width: u32, scale: u32) -> WideType {
    WideType { width, scale }
}

const WIDE_TYPES: [WideType; 4] = [wide(39, 2), wide(76, 10), wide(255, 0), wide(300, 150)];

fn type_name(ty: &WideType) -> String {
    format!("DECIMAL({},{})", ty.width, ty.scale)
}

// A value that uses every digit of the type, e.g. 1234567.89 for DECIMAL(9,2)
fn full_width_value(ty: &WideType, negative: bool) -> String {
    let mut result = String::from(if negative { "-" } else { "" });
    for i in 0..ty.width {
        if i == ty.width - ty.scale {
            result += if i == 0 { "0." } else { "." };
        }
        result.push((b'1' + (i % 9) as u8) as char);
    }
    result
}

fn fetch_char(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> String {
    let mut content = vec![0 as SQLCHAR; 1024];
    let mut content_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData (SQL_C_CHAR)",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            SQL_C_CHAR,
            content.as_mut_ptr().cast(),
            content.len() as SQLLEN,
            &mut content_len
        );
    }
    if content_len == SQL_NULL_DATA {
        return "NULL".to_string();
    }
    let content = convert_to_string(&content);
    assert_eq!(content_len, content.len() as SQLLEN);
    content
}

fn fetch_wchar(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> String {
    let mut content = vec![0 as SQLWCHAR; 1024];
    let mut content_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData (SQL_C_WCHAR)",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            SQL_C_WCHAR,
            content.as_mut_ptr().cast(),
            (content.len() * size_of::<SQLWCHAR>()) as SQLLEN,
            &mut content_len
        );
    }
    if content_len == SQL_NULL_DATA {
        return "NULL".to_string();
    }
    convert_to_string(&content)
}

// Every SQLSTATE in the diagnostic records of the statement
fn diagnostic_states(hstmt: SQLHSTMT) -> Vec<String> {
    let mut states = Vec::new();
    for rec_num in 1.. {
        let mut sqlstate = [0 as SQLCHAR; 6];
        let mut native_error: SQLINTEGER = 0;
        let mut message = [0 as SQLCHAR; 512];
        let mut message_len: SQLSMALLINT = 0;
        let ret = unsafe {
            SQLGetDiagRec(
                SQL_HANDLE_STMT,
                hstmt,
                rec_num,
                sqlstate.as_mut_ptr(),
                &mut native_error,
                message.as_mut_ptr(),
                size_of_val(&message) as SQLSMALLINT,
                &mut message_len,
            )
        };
        if !SQL_SUCCEEDED(ret) {
            break;
        }
        states.push(convert_to_string(&sqlstate));
    }
    states
}

fn has_state(hstmt: SQLHSTMT, state: &str) -> bool {
    diagnostic_states(hstmt).iter().any(|entry| entry == state)
}

fn exec_direct(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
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

// The unscaled value of a SQL_NUMERIC_STRUCT as decimal digits, with the sign
fn numeric_to_string(numeric: &SQL_NUMERIC_STRUCT) -> String {
    let mut val = numeric.val;
    let mut digits = String::new();
    loop {
        // divide the little-endian magnitude by 10
        let mut remainder: u32 = 0;
        let mut nonzero = false;
        for byte in val.iter_mut().rev() {
            let cur = (remainder << 8) | u32::from(*byte);
            *byte = (cur / 10) as u8;
            remainder = cur % 10;
            nonzero = nonzero || *byte != 0;
        }
        digits.insert(0, (b'0' + remainder as u8) as char);
        if !nonzero {
            break;
        }
    }
    format!("{}{digits}", if numeric.sign == 0 { "-" } else { "" })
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
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

fn col_attribute_numeric(
    hstmt: SQLHSTMT,
    col: SQLUSMALLINT,
    field: SQLSMALLINT,
    msg: &str,
) -> SQLLEN {
    let mut attr: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            msg,
            hstmt,
            SQLColAttribute,
            hstmt,
            col,
            field as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut attr
        );
    }
    attr
}

fn col_attribute_type_name(hstmt: SQLHSTMT, col: SQLUSMALLINT) -> String {
    let mut type_name = [0 as SQLCHAR; 64];
    let mut type_name_len: SQLSMALLINT = 0;
    unsafe {
        execute_and_check!(
            "SQLColAttribute (TYPE_NAME)",
            hstmt,
            SQLColAttribute,
            hstmt,
            col,
            SQL_DESC_TYPE_NAME as SQLUSMALLINT,
            type_name.as_mut_ptr().cast(),
            size_of_val(&type_name) as SQLSMALLINT,
            &mut type_name_len,
            null_mut()
        );
    }
    convert_to_string(&type_name)
}

#[test]
fn test_wide_decimal_column_metadata() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let mut query = String::from("SELECT ");
    for ty in &WIDE_TYPES {
        query += &format!("NULL::{} AS d{}, ", type_name(ty), ty.width);
    }
    // decimal arithmetic widens past 38 digits by default
    query += "999999999999999999999999999999999999.99::DECIMAL(38,2) + 1::DECIMAL(38,2) AS s";
    exec_direct(hstmt, &query);

    let mut num_cols: SQLSMALLINT = 0;
    unsafe {
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut num_cols
        );
    }
    assert_eq!(num_cols, 5);

    let mut expected = WIDE_TYPES.to_vec();
    expected.push(wide(39, 2));
    for (col, ty) in (1..).zip(&expected) {
        let mut col_name = [0 as SQLCHAR; 64];
        let mut col_name_len: SQLSMALLINT = 0;
        let mut col_type: SQLSMALLINT = 0;
        let mut col_size: SQLULEN = 0;
        let mut col_decimal_digits: SQLSMALLINT = 0;
        let mut col_nullable: SQLSMALLINT = 0;
        unsafe {
            execute_and_check!(
                "SQLDescribeCol",
                hstmt,
                SQLDescribeCol,
                hstmt,
                col,
                col_name.as_mut_ptr(),
                size_of_val(&col_name) as SQLSMALLINT,
                &mut col_name_len,
                &mut col_type,
                &mut col_size,
                &mut col_decimal_digits,
                &mut col_nullable
            );
        }
        assert_eq!(col_type, SQL_DECIMAL);
        assert_eq!(col_size, ty.width as SQLULEN);
        assert_eq!(col_decimal_digits, ty.scale as SQLSMALLINT);

        let attr = col_attribute_numeric(hstmt, col, SQL_DESC_TYPE, "SQLColAttribute (TYPE)");
        assert_eq!(attr, SQL_DECIMAL as SQLLEN);
        let attr = col_attribute_numeric(
            hstmt,
            col,
            SQL_DESC_PRECISION,
            "SQLColAttribute (PRECISION)",
        );
        assert_eq!(attr, ty.width as SQLLEN);
        let attr = col_attribute_numeric(hstmt, col, SQL_DESC_SCALE, "SQLColAttribute (SCALE)");
        assert_eq!(attr, ty.scale as SQLLEN);
        // the digits, a sign and a decimal point
        let attr = col_attribute_numeric(
            hstmt,
            col,
            SQL_DESC_DISPLAY_SIZE,
            "SQLColAttribute (DISPLAY_SIZE)",
        );
        assert_eq!(attr, (ty.width + 2) as SQLLEN);

        // the type name is the storage of the digits, which is not the 128-bit integer of the widest narrow tier
        assert_eq!(col_attribute_type_name(hstmt, col), "BIGNUM");
    }
    close_cursor(hstmt);

    // the narrow tiers are unchanged
    exec_direct(hstmt, "SELECT 1::DECIMAL(38,2)");
    assert_eq!(col_attribute_type_name(hstmt, 1), "INT128");
    close_cursor(hstmt);

    // a table column, through SQLColumns
    exec_direct(
        hstmt,
        "CREATE OR REPLACE TABLE wide_decimal_meta (d DECIMAL(300,150))",
    );
    unsafe {
        execute_and_check!(
            "SQLColumns",
            hstmt,
            SQLColumns,
            hstmt,
            null_mut(),
            0,
            null_mut(),
            0,
            convert_to_sqlchar("wide_decimal_meta").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    assert_eq!(fetch_char(hstmt, 4), "d");
    assert_eq!(fetch_char(hstmt, 5), SQL_NUMERIC.to_string());
    assert_eq!(fetch_char(hstmt, 7), "300");
    assert_eq!(fetch_char(hstmt, 9), "150");
    close_cursor(hstmt);
    exec_direct(hstmt, "DROP TABLE wide_decimal_meta");

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_fetching_wide_decimal_as_characters() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    for ty in &WIDE_TYPES {
        for negative in [false, true] {
            let value = full_width_value(ty, negative);
            let query = format!(
                "SELECT '{value}'::{}, NULL::{}",
                type_name(ty),
                type_name(ty)
            );
            exec_direct(hstmt, &query);
            unsafe {
                execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            }
            assert_eq!(fetch_char(hstmt, 1), value);
            assert_eq!(fetch_char(hstmt, 2), "NULL");
            close_cursor(hstmt);

            exec_direct(hstmt, &query);
            unsafe {
                execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
            }
            assert_eq!(fetch_wchar(hstmt, 1), value);
            assert_eq!(fetch_wchar(hstmt, 2), "NULL");
            close_cursor(hstmt);
        }
    }

    // the result of arithmetic that no longer fits 38 digits
    exec_direct(
        hstmt,
        "SELECT 999999999999999999999999999999999999.99::DECIMAL(38,2) + 0.01::DECIMAL(38,2)",
    );
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    assert_eq!(
        fetch_char(hstmt, 1),
        "1000000000000000000000000000000000000.00"
    );
    close_cursor(hstmt);

    // bound columns
    let ty = wide(300, 150);
    let value = full_width_value(&ty, true);
    exec_direct(hstmt, &format!("SELECT '{value}'::{}", type_name(&ty)));
    let mut content = vec![0 as SQLCHAR; 1024];
    let mut content_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            1,
            SQL_C_CHAR,
            content.as_mut_ptr().cast(),
            content.len() as SQLLEN,
            &mut content_len
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    assert_eq!(content_len, value.len() as SQLLEN);
    assert_eq!(convert_to_string(&content), value);
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_UNBIND)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_UNBIND
        );
    }
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

// Fetches a value of the type as SQL_C_NUMERIC; the value fits the 38 digits of SQL_NUMERIC_STRUCT
#[track_caller]
fn check_numeric_fits(
    hstmt: SQLHSTMT,
    value: &str,
    ty: WideType,
    expected_unscaled: &str,
    expected_scale: i32,
) {
    exec_direct(hstmt, &format!("SELECT '{value}'::{}", type_name(&ty)));
    let mut numeric = SQL_NUMERIC_STRUCT {
        precision: 0xAB,
        scale: 0xABu8 as SQLSCHAR,
        sign: 0xAB,
        val: [0xAB; SQL_MAX_NUMERIC_LEN],
    };
    let mut numeric_len: SQLLEN = 0;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData (SQL_C_NUMERIC)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_NUMERIC,
            (&raw mut numeric).cast(),
            size_of_val(&numeric) as SQLLEN,
            &mut numeric_len
        );
    }
    assert_eq!(numeric_len, size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN);
    assert_eq!(numeric_to_string(&numeric), expected_unscaled);
    assert_eq!(i32::from(numeric.scale), expected_scale);
    assert_eq!(i32::from(numeric.precision), 38);
    close_cursor(hstmt);
}

// Fetches a value of the type as SQL_C_NUMERIC; the value does not fit SQL_NUMERIC_STRUCT
#[track_caller]
fn check_numeric_out_of_range(hstmt: SQLHSTMT, value: &str, ty: WideType) {
    exec_direct(hstmt, &format!("SELECT '{value}'::{}", type_name(&ty)));
    let mut numeric = SQL_NUMERIC_STRUCT::default();
    let mut numeric_len: SQLLEN = 0;
    let ret = unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        SQLGetData(
            hstmt,
            1,
            SQL_C_NUMERIC,
            (&raw mut numeric).cast(),
            size_of_val(&numeric) as SQLLEN,
            &mut numeric_len,
        )
    };
    assert_eq!(ret, SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
    assert_eq!(state, "22003");
    // the value is still there for a type that holds it (with the zeros that pad the fraction to the scale)
    assert!(fetch_char(hstmt, 1).starts_with(value));
    close_cursor(hstmt);
}

#[test]
fn test_fetching_wide_decimal_as_sql_c_numeric() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let max38 = "99999999999999999999999999999999999999";
    let neg_max38 = format!("-{max38}");

    // values that fit 38 digits at the scale of the column are returned at that scale
    check_numeric_fits(hstmt, "25.21", wide(39, 2), "2521", 2);
    check_numeric_fits(hstmt, "-25.21", wide(39, 2), "-2521", 2);
    check_numeric_fits(hstmt, "0", wide(39, 2), "0", 2);
    check_numeric_fits(
        hstmt,
        "999999999999999999999999999999999999.99",
        wide(39, 2),
        max38,
        2,
    );
    check_numeric_fits(
        hstmt,
        "-999999999999999999999999999999999999.99",
        wide(39, 2),
        &neg_max38,
        2,
    );
    check_numeric_fits(
        hstmt,
        "1234567890.0123456789",
        wide(76, 10),
        "12345678900123456789",
        10,
    );
    check_numeric_fits(hstmt, max38, wide(255, 0), max38, 0);
    check_numeric_fits(hstmt, &neg_max38, wide(255, 0), &neg_max38, 0);
    check_numeric_fits(
        hstmt,
        "12345678901234567890123456789012345678",
        wide(255, 0),
        "12345678901234567890123456789012345678",
        0,
    );
    // 39 digits at the scale of the column, 38 without the last zero of the fraction
    check_numeric_fits(
        hstmt,
        "1000000000000000000000000000000000000.00",
        wide(39, 2),
        &format!("1{}", "0".repeat(37)),
        1,
    );
    check_numeric_fits(
        hstmt,
        "-1000000000000000000000000000000000000.00",
        wide(39, 2),
        &format!("-1{}", "0".repeat(37)),
        1,
    );
    // a scale past 38 digits: trailing zeros of the fraction are dropped until the value fits, which keeps the value
    check_numeric_fits(
        hstmt,
        "1.5",
        wide(300, 150),
        &format!("15{}", "0".repeat(36)),
        37,
    );
    check_numeric_fits(
        hstmt,
        "-12345.000001",
        wide(300, 150),
        &format!("-12345000001{}", "0".repeat(27)),
        33,
    );
    check_numeric_fits(hstmt, "0", wide(300, 150), "0", 38);
    check_numeric_fits(
        hstmt,
        "12345678901234567890123456789012345678",
        wide(300, 150),
        "12345678901234567890123456789012345678",
        0,
    );
    check_numeric_fits(
        hstmt,
        "0.00000000000000000000000000000000000001",
        wide(300, 150),
        "1",
        38,
    );

    // values that need more than 38 digits are refused, never truncated
    check_numeric_out_of_range(
        hstmt,
        "1234567890123456789012345678901234567.89",
        wide(39, 2),
    );
    check_numeric_out_of_range(
        hstmt,
        "1000000000000000000000000000000000000.01",
        wide(39, 2),
    );
    check_numeric_out_of_range(
        hstmt,
        "-1000000000000000000000000000000000000.01",
        wide(39, 2),
    );
    check_numeric_out_of_range(
        hstmt,
        "100000000000000000000000000000000000000",
        wide(255, 0),
    );
    // 2^128 and 2^128 + 1, which wrap to 0 and 1 in 128 bits
    check_numeric_out_of_range(
        hstmt,
        "340282366920938463463374607431768211456",
        wide(255, 0),
    );
    check_numeric_out_of_range(
        hstmt,
        "340282366920938463463374607431768211457",
        wide(255, 0),
    );
    check_numeric_out_of_range(
        hstmt,
        "0.000000000000000000000000000000000000001",
        wide(300, 150),
    );
    check_numeric_out_of_range(
        hstmt,
        "123456789012345678901234567890123456789",
        wide(300, 150),
    );
    check_numeric_out_of_range(
        hstmt,
        "1.000000000000000000000000000000000000001",
        wide(300, 150),
    );
    for ty in WIDE_TYPES {
        check_numeric_out_of_range(hstmt, &full_width_value(&ty, false), ty);
        check_numeric_out_of_range(hstmt, &full_width_value(&ty, true), ty);
    }

    // NULL
    exec_direct(hstmt, "SELECT NULL::DECIMAL(300,150)");
    let mut numeric = SQL_NUMERIC_STRUCT::default();
    let mut numeric_len: SQLLEN = 0;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData (SQL_C_NUMERIC)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_NUMERIC,
            (&raw mut numeric).cast(),
            size_of_val(&numeric) as SQLLEN,
            &mut numeric_len
        );
    }
    assert_eq!(numeric_len, SQL_NULL_DATA);
    close_cursor(hstmt);

    // a conversion the application asks for is the engine's cast
    exec_direct(hstmt, "SELECT '1.5'::DECIMAL(300,150)");
    let mut double_val: SQLDOUBLE = 0.0;
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData (SQL_C_DOUBLE)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_DOUBLE,
            (&raw mut double_val).cast(),
            size_of_val(&double_val) as SQLLEN,
            null_mut()
        );
    }
    assert_eq!(double_val, 1.5);
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_binding_parameters_to_wide_decimal() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    // character parameters, declared as SQL_DECIMAL and as SQL_VARCHAR
    for ty in &WIDE_TYPES {
        for sql_type in [SQL_DECIMAL, SQL_NUMERIC, SQL_VARCHAR] {
            for negative in [false, true] {
                let value = full_width_value(ty, negative);
                let mut value_buf = convert_to_sqlchar(&value);
                let mut value_len: SQLLEN = SQL_NTS as SQLLEN;
                let mut value_len2: SQLLEN = SQL_NTS as SQLLEN;
                unsafe {
                    execute_and_check!(
                        "SQLPrepare",
                        hstmt,
                        SQLPrepare,
                        hstmt,
                        convert_to_sqlchar(&format!(
                            "SELECT ?::{}, typeof(?::{})",
                            type_name(ty),
                            type_name(ty)
                        ))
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
                        SQL_C_CHAR,
                        sql_type,
                        ty.width as SQLULEN,
                        ty.scale as SQLSMALLINT,
                        value_buf.as_mut_ptr().cast(),
                        (value.len() + 1) as SQLLEN,
                        &mut value_len
                    );
                    execute_and_check!(
                        "SQLBindParameter",
                        hstmt,
                        SQLBindParameter,
                        hstmt,
                        2,
                        SQL_PARAM_INPUT,
                        SQL_C_CHAR,
                        sql_type,
                        ty.width as SQLULEN,
                        ty.scale as SQLSMALLINT,
                        value_buf.as_mut_ptr().cast(),
                        (value.len() + 1) as SQLLEN,
                        &mut value_len2
                    );
                    execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
                    execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
                }
                assert_eq!(fetch_char(hstmt, 1), value);
                assert_eq!(fetch_char(hstmt, 2), type_name(ty));
                close_cursor(hstmt);
                unsafe {
                    execute_and_check!(
                        "SQLFreeStmt (SQL_RESET_PARAMS)",
                        hstmt,
                        SQLFreeStmt,
                        hstmt,
                        SQL_RESET_PARAMS
                    );
                }
            }
        }
    }

    // wide character parameters into a table
    exec_direct(
        hstmt,
        "CREATE OR REPLACE TABLE wide_decimal_params (id INTEGER, d DECIMAL(300,150))",
    );
    let ty = wide(300, 150);
    let value = full_width_value(&ty, true);
    let mut wide_value: Vec<SQLWCHAR> = value.bytes().map(SQLWCHAR::from).collect();
    wide_value.push(0);
    let mut wide_len: SQLLEN = SQL_NTS as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("INSERT INTO wide_decimal_params VALUES (1, ?)").as_mut_ptr(),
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
            SQL_DECIMAL,
            ty.width as SQLULEN,
            ty.scale as SQLSMALLINT,
            wide_value.as_mut_ptr().cast(),
            (wide_value.len() * size_of::<SQLWCHAR>()) as SQLLEN,
            &mut wide_len
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!(
            "SQLFreeStmt (SQL_RESET_PARAMS)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_RESET_PARAMS
        );
    }
    exec_direct(hstmt, "SELECT d FROM wide_decimal_params");
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    assert_eq!(fetch_char(hstmt, 1), value);
    close_cursor(hstmt);
    exec_direct(hstmt, "DROP TABLE wide_decimal_params");

    // a SQL_NUMERIC_STRUCT parameter holds at most 38 digits, which a wide DECIMAL takes as they are
    let mut numeric = SQL_NUMERIC_STRUCT {
        sign: 0,
        precision: 38,
        scale: 2,
        // 12345678901234567890123456789012345678
        val: [
            0x4E, 0xF3, 0x38, 0xDE, 0x50, 0x90, 0x49, 0xC4, 0x13, 0x33, 0x02, 0xF0, 0xF6, 0xB0,
            0x49, 0x09,
        ],
    };
    let mut numeric_len: SQLLEN = size_of_val(&numeric) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::DECIMAL(76,10) * 1000000000000::DECIMAL(13,0)")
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
            SQL_C_NUMERIC,
            SQL_NUMERIC,
            38,
            2,
            (&raw mut numeric).cast(),
            size_of_val(&numeric) as SQLLEN,
            &mut numeric_len
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    assert_eq!(
        fetch_char(hstmt, 1),
        "-123456789012345678901234567890123456780000000000.0000000000"
    );
    close_cursor(hstmt);
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_RESET_PARAMS)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_RESET_PARAMS
        );
    }

    // a SQL_NUMERIC_STRUCT parameter declared wider than the 38 digits the struct holds is refused with a
    // diagnostic, also when the width does not fit the 16 bits of the descriptor field
    for precision in [39, 76, 255, 300, 65537 as SQLULEN] {
        unsafe {
            execute_and_check!(
                "SQLPrepare",
                hstmt,
                SQLPrepare,
                hstmt,
                convert_to_sqlchar("SELECT ?::DECIMAL(300,2)").as_mut_ptr(),
                SQL_NTS
            );
            execute_and_check!(
                "SQLBindParameter",
                hstmt,
                SQLBindParameter,
                hstmt,
                1,
                SQL_PARAM_INPUT,
                SQL_C_NUMERIC,
                SQL_NUMERIC,
                precision,
                2,
                (&raw mut numeric).cast(),
                size_of_val(&numeric) as SQLLEN,
                &mut numeric_len
            );
            let ret = SQLExecute(hstmt);
            assert_eq!(ret, SQL_ERROR);
            assert!(has_state(hstmt, "HY104"));
            execute_and_check!(
                "SQLFreeStmt (SQL_RESET_PARAMS)",
                hstmt,
                SQLFreeStmt,
                hstmt,
                SQL_RESET_PARAMS
            );
        }
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
