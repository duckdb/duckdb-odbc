//! DECIMAL types wider than 38 digits: the engine stores them as a BIGNUM instead of a fixed-size integer, and
//! binds them by default (the sum of two DECIMAL(38,2) is a DECIMAL(39,2)). The widths below cross the boundaries
//! that matter to the driver: just past the 128-bit tier, the 256-bit range, the last width that fits a byte, and
//! one that does not.

use std::fmt::Debug;
use std::mem::MaybeUninit;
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

fn fetch(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
}

fn free_stmt_option(hstmt: SQLHSTMT, option: SQLUSMALLINT) {
    unsafe {
        execute_and_check!(
            format!("SQLFreeStmt ({option})"),
            hstmt,
            SQLFreeStmt,
            hstmt,
            option
        );
    }
}

#[test]
fn test_wide_decimal_metadata_that_does_not_fit_the_odbc_fields() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    struct OversizedType {
        // the limit of the session, when not the default
        max_decimal_width: Option<&'static str>,
        type_name: &'static str,
        column_size: SQLULEN,
        precision: SQLLEN,
        scale: SQLLEN,
    }
    let types = [
        // a scale that does not fit the SQLSMALLINT of DECIMAL_DIGITS
        OversizedType {
            max_decimal_width: None,
            type_name: "DECIMAL(100000,40000)",
            column_size: 100_000,
            precision: 100_000,
            scale: 40_000,
        },
        // a width that does not fit the SQLINTEGER of COLUMN_SIZE either
        OversizedType {
            max_decimal_width: Some("4000000000"),
            type_name: "DECIMAL(3000000000,2500000000)",
            column_size: SQLINTEGER::MAX as SQLULEN,
            precision: 3_000_000_000,
            scale: 2_500_000_000,
        },
    ];

    for ty in &types {
        if let Some(max_decimal_width) = ty.max_decimal_width {
            exec_direct(
                hstmt,
                &format!("SET max_decimal_width = {max_decimal_width}"),
            );
        }
        exec_direct(
            hstmt,
            &format!(
                "CREATE OR REPLACE TABLE wide_decimal_oversized (d {}, n DECIMAL(10,2))",
                ty.type_name
            ),
        );

        // the values that do not fit are reported as the largest value of the field, the rows are still returned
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
                convert_to_sqlchar("wide_decimal_oversized").as_mut_ptr(),
                SQL_NTS as SQLSMALLINT,
                null_mut(),
                0
            );
        }
        fetch(hstmt);
        assert_eq!(fetch_char(hstmt, 4), "d");
        assert_eq!(fetch_char(hstmt, 5), SQL_NUMERIC.to_string());
        assert_eq!(fetch_char(hstmt, 7), ty.column_size.to_string());
        assert_eq!(fetch_char(hstmt, 9), SQLSMALLINT::MAX.to_string());
        fetch(hstmt);
        assert_eq!(fetch_char(hstmt, 4), "n");
        assert_eq!(fetch_char(hstmt, 7), "10");
        assert_eq!(fetch_char(hstmt, 9), "2");
        assert_eq!(unsafe { SQLFetch(hstmt) }, SQL_NO_DATA);
        close_cursor(hstmt);

        exec_direct(hstmt, "SELECT d FROM wide_decimal_oversized");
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
                1,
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
        assert_eq!(col_size, ty.column_size);
        assert_eq!(col_decimal_digits, SQLSMALLINT::MAX);
        // the attributes are a SQLLEN, which holds them
        let attr =
            col_attribute_numeric(hstmt, 1, SQL_DESC_PRECISION, "SQLColAttribute (PRECISION)");
        assert_eq!(attr, ty.precision);
        let attr = col_attribute_numeric(hstmt, 1, SQL_DESC_SCALE, "SQLColAttribute (SCALE)");
        assert_eq!(attr, ty.scale);
        close_cursor(hstmt);

        exec_direct(hstmt, "DROP TABLE wide_decimal_oversized");
        if ty.max_decimal_width.is_some() {
            exec_direct(hstmt, "RESET max_decimal_width");
        }
    }

    // a value at a scale that SQL_NUMERIC_STRUCT does not hold
    check_numeric_fits(
        hstmt,
        "1.5",
        wide(100_000, 40_000),
        &format!("15{}", "0".repeat(36)),
        37,
    );
    exec_direct(hstmt, "SELECT '-2.25'::DECIMAL(100000,40000)");
    fetch(hstmt);
    let mut content = vec![0 as SQLCHAR; 40_100];
    let mut content_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData (SQL_C_CHAR)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_CHAR,
            content.as_mut_ptr().cast(),
            content.len() as SQLLEN,
            &mut content_len
        );
    }
    assert_eq!(content_len, 40_003);
    assert_eq!(
        convert_to_string(&content),
        format!("-2.25{}", "0".repeat(39_998))
    );
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

// Fetches the value as the C type: `expected` when the type holds the value, and else (`None`) SQLSTATE 22003 with
// the value still available as characters
#[track_caller]
fn check_fixed_type<T: Copy + Debug + PartialEq>(
    hstmt: SQLHSTMT,
    value: &str,
    ty: &str,
    c_type: SQLSMALLINT,
    expected: Option<T>,
) {
    let context = format!("value {value}::{ty} as C type {c_type}");
    exec_direct(hstmt, &format!("SELECT '{value}'::{ty}"));
    fetch(hstmt);
    let mut target = MaybeUninit::<T>::uninit();
    let mut target_len: SQLLEN = 0;
    let ret = unsafe {
        target.as_mut_ptr().write_bytes(0x5A, 1);
        SQLGetData(
            hstmt,
            1,
            c_type,
            target.as_mut_ptr().cast(),
            size_of::<T>() as SQLLEN,
            &mut target_len,
        )
    };
    if let Some(expected) = expected {
        odbc_check(ret, &format!("SQLGetData ({context})"), hstmt);
        assert_eq!(target_len, size_of::<T>() as SQLLEN, "{context}");
        // SAFETY: every byte was written above, and T is an integer or a floating point type.
        assert_eq!(unsafe { target.assume_init() }, expected, "{context}");
    } else {
        assert_eq!(ret, SQL_ERROR, "{context}");
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "22003", "{context}: {message}");
        assert_eq!(fetch_char(hstmt, 1), value);
    }
    close_cursor(hstmt);
}

#[test]
fn test_fetching_wide_decimal_as_integer_and_floating_point_types() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let ty = "DECIMAL(50,0)";
    let digits50 = "12345678901234567890123456789012345678901234567890";
    let max_i64 = "9223372036854775807";
    let min_i64 = "-9223372036854775808";
    let max_u64 = "18446744073709551615";

    // a value that the C type holds is returned exactly
    check_fixed_type::<SQLSCHAR>(hstmt, "-42", ty, SQL_C_STINYINT, Some(-42));
    check_fixed_type::<SQLSMALLINT>(hstmt, "-42", ty, SQL_C_SSHORT, Some(-42));
    check_fixed_type::<SQLINTEGER>(hstmt, "-42", ty, SQL_C_SLONG, Some(-42));
    check_fixed_type::<SQLBIGINT>(hstmt, "-42", ty, SQL_C_SBIGINT, Some(-42));
    check_fixed_type::<SQLREAL>(hstmt, "-42", ty, SQL_C_FLOAT, Some(-42.0));
    check_fixed_type::<SQLDOUBLE>(hstmt, "-42", ty, SQL_C_DOUBLE, Some(-42.0));
    check_fixed_type::<SQLINTEGER>(hstmt, "0", ty, SQL_C_SLONG, Some(0));
    check_fixed_type::<SQLINTEGER>(hstmt, "2147483647", ty, SQL_C_SLONG, Some(SQLINTEGER::MAX));
    check_fixed_type::<SQLBIGINT>(hstmt, max_i64, ty, SQL_C_SBIGINT, Some(SQLBIGINT::MAX));
    check_fixed_type::<SQLBIGINT>(hstmt, min_i64, ty, SQL_C_SBIGINT, Some(SQLBIGINT::MIN));
    check_fixed_type::<SQLUBIGINT>(hstmt, max_u64, ty, SQL_C_UBIGINT, Some(SQLUBIGINT::MAX));
    let double50: SQLDOUBLE = digits50.parse().unwrap();
    check_fixed_type::<SQLDOUBLE>(hstmt, digits50, ty, SQL_C_DOUBLE, Some(double50));
    check_fixed_type::<SQLDOUBLE>(hstmt, "1.5", "DECIMAL(300,150)", SQL_C_DOUBLE, Some(1.5));
    check_fixed_type::<SQLBIGINT>(hstmt, "7", "DECIMAL(100000,40000)", SQL_C_SBIGINT, Some(7));

    // a value that the C type does not hold is SQLSTATE 22003, it is never returned as zero or truncated
    check_fixed_type::<SQLSCHAR>(hstmt, "128", ty, SQL_C_STINYINT, None);
    check_fixed_type::<SQLSMALLINT>(hstmt, "32768", ty, SQL_C_SSHORT, None);
    check_fixed_type::<SQLINTEGER>(hstmt, "2147483648", ty, SQL_C_SLONG, None);
    check_fixed_type::<SQLUINTEGER>(hstmt, "-1", ty, SQL_C_ULONG, None);
    check_fixed_type::<SQLBIGINT>(hstmt, "9223372036854775808", ty, SQL_C_SBIGINT, None);
    check_fixed_type::<SQLBIGINT>(hstmt, "-9223372036854775809", ty, SQL_C_SBIGINT, None);
    check_fixed_type::<SQLUBIGINT>(hstmt, "18446744073709551616", ty, SQL_C_UBIGINT, None);
    check_fixed_type::<SQLUBIGINT>(hstmt, "-1", ty, SQL_C_UBIGINT, None);
    // 2^128 and 2^128 + 1, which wrap to 0 and 1 in 128 bits
    for value in [
        "340282366920938463463374607431768211456",
        "340282366920938463463374607431768211457",
    ] {
        check_fixed_type::<SQLBIGINT>(hstmt, value, ty, SQL_C_SBIGINT, None);
    }
    for value in [digits50, &format!("-{digits50}")] {
        check_fixed_type::<SQLSCHAR>(hstmt, value, ty, SQL_C_STINYINT, None);
        check_fixed_type::<SQLSMALLINT>(hstmt, value, ty, SQL_C_SSHORT, None);
        check_fixed_type::<SQLINTEGER>(hstmt, value, ty, SQL_C_SLONG, None);
        check_fixed_type::<SQLBIGINT>(hstmt, value, ty, SQL_C_SBIGINT, None);
        check_fixed_type::<SQLUBIGINT>(hstmt, value, ty, SQL_C_UBIGINT, None);
        check_fixed_type::<SQLREAL>(hstmt, value, ty, SQL_C_FLOAT, None);
    }
    let digits400 = format!("1{}", "0".repeat(399));
    check_fixed_type::<SQLDOUBLE>(hstmt, &digits400, "DECIMAL(400,0)", SQL_C_DOUBLE, None);
    // the same for the narrow tiers
    check_fixed_type::<SQLINTEGER>(hstmt, "2147483648", "DECIMAL(18,0)", SQL_C_SLONG, None);
    check_fixed_type::<SQLBIGINT>(
        hstmt,
        "12345678901234567890123456789012345678",
        "DECIMAL(38,0)",
        SQL_C_SBIGINT,
        None,
    );

    // SQL_C_DEFAULT is characters, as for the narrow tiers
    exec_direct(
        hstmt,
        &format!("SELECT '-{digits50}'::DECIMAL(50,0), NULL::DECIMAL(50,0)"),
    );
    fetch(hstmt);
    let mut content = [0 as SQLCHAR; 128];
    let mut content_len: SQLLEN = 0;
    let mut bigint_val: SQLBIGINT = 0;
    let mut bigint_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetData (SQL_C_DEFAULT)",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_DEFAULT,
            content.as_mut_ptr().cast(),
            size_of_val(&content) as SQLLEN,
            &mut content_len
        );
        // NULL
        execute_and_check!(
            "SQLGetData (SQL_C_SBIGINT)",
            hstmt,
            SQLGetData,
            hstmt,
            2,
            SQL_C_SBIGINT,
            (&raw mut bigint_val).cast(),
            size_of_val(&bigint_val) as SQLLEN,
            &mut bigint_len
        );
    }
    assert_eq!(content_len, 51);
    assert_eq!(convert_to_string(&content), format!("-{digits50}"));
    assert_eq!(bigint_len, SQL_NULL_DATA);
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_wide_decimal_nested_in_other_types() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let ty = wide(76, 10);
    let name = type_name(&ty);
    let value = full_width_value(&ty, false);
    let negative = full_width_value(&ty, true);
    let (v, n) = (
        format!("'{value}'::{name}"),
        format!("'{negative}'::{name}"),
    );
    exec_direct(
        hstmt,
        &format!(
            "SELECT [{v}, NULL, {n}] AS l, {{'a': {v}, 'b': NULL::{name}}} AS s, MAP {{{v}: {n}}} AS m, \
             [{n}]::{name}[1] AS a, NULL::{name}[] AS n"
        ),
    );
    fetch(hstmt);
    assert_eq!(fetch_char(hstmt, 1), format!("[{value}, NULL, {negative}]"));
    assert_eq!(fetch_char(hstmt, 2), format!("{{'a': {value}, 'b': NULL}}"));
    assert_eq!(fetch_char(hstmt, 3), format!("{{{value}={negative}}}"));
    assert_eq!(fetch_char(hstmt, 4), format!("[{negative}]"));
    assert_eq!(fetch_char(hstmt, 5), "NULL");
    close_cursor(hstmt);

    exec_direct(hstmt, &format!("SELECT [{v}, NULL, {n}]"));
    fetch(hstmt);
    assert_eq!(
        fetch_wchar(hstmt, 1),
        format!("[{value}, NULL, {negative}]")
    );
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

const ROWSET_SIZE: usize = 4;
const BULK_VALUES: [&str; 7] = ["NULL", "1.25", "2.50", "NULL", "5.00", "6.25", "NULL"];
const BULK_UNSCALED: [&str; 7] = ["", "125", "250", "", "500", "625", ""];
// the row that holds a value of 49 digits, when there is one
const WIDE_ROW: usize = 5;
const WIDE_VALUE: &str = "-12345678901234567890123456789012345678901234567.89";

// The rows of the bulk fetch tests: a NULL in every third row and else a DECIMAL(50,2) that fits 38 digits, except for
// the row `wide_row`
fn bulk_query(wide_row: Option<usize>) -> String {
    let wide_row = wide_row.map_or(-1, |row| row as i64);
    format!(
        "SELECT i::INTEGER AS id, CASE WHEN i % 3 = 0 THEN NULL WHEN i = {wide_row} THEN \
         '{WIDE_VALUE}'::DECIMAL(50,2) ELSE (i * 1.25)::DECIMAL(50,2) END AS d, (i * 2)::INTEGER AS twice \
         FROM range(7) t(i) ORDER BY i"
    )
}

fn set_stmt_attr(hstmt: SQLHSTMT, attribute: SQLINTEGER, value: SQLPOINTER) {
    unsafe {
        execute_and_check!(
            format!("SQLSetStmtAttr ({attribute})"),
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            attribute,
            value,
            0
        );
    }
}

fn bind_col<T>(
    hstmt: SQLHSTMT,
    col: SQLUSMALLINT,
    c_type: SQLSMALLINT,
    target: *mut T,
    ind: *mut SQLLEN,
) {
    unsafe {
        execute_and_check!(
            format!("SQLBindCol ({col})"),
            hstmt,
            SQLBindCol,
            hstmt,
            col,
            c_type,
            target.cast(),
            size_of::<T>() as SQLLEN,
            ind
        );
    }
}

// Buffers that the driver writes through the pointers it was given: they are read back through the same pointer
struct Bound<T>(*mut T);

impl<T> Bound<T> {
    fn new(value: T) -> Self {
        Self(Box::into_raw(Box::new(value)))
    }

    fn get(&self) -> T
    where
        T: Copy,
    {
        // SAFETY: allocated in `new`, freed in `drop`.
        unsafe { self.0.read() }
    }
}

impl<T> Drop for Bound<T> {
    fn drop(&mut self) {
        // SAFETY: allocated in `new`.
        drop(unsafe { Box::from_raw(self.0) });
    }
}

// The next rowset, or false at the end of the result
fn fetch_rowset(hstmt: SQLHSTMT) -> bool {
    let ret = unsafe { SQLFetch(hstmt) };
    if ret == SQL_NO_DATA {
        return false;
    }
    odbc_check(ret, "SQLFetch", hstmt);
    true
}

// The second rowset, which starts at row 4, when its second row holds a value that SQL_NUMERIC_STRUCT does not
#[track_caller]
fn check_failed_rowset(
    hstmt: SQLHSTMT,
    rows_fetched: &Bound<SQLULEN>,
    row_status: &Bound<[SQLUSMALLINT; ROWSET_SIZE]>,
) {
    let ret = unsafe { SQLFetch(hstmt) };
    assert_ne!(ret, SQL_SUCCESS);
    assert_ne!(ret, SQL_NO_DATA);
    assert!(has_state(hstmt, "22003"));
    assert_eq!(rows_fetched.get(), 3);
    assert_eq!(
        row_status.get(),
        [
            SQL_ROW_SUCCESS,
            SQL_ROW_ERROR,
            SQL_ROW_SUCCESS,
            SQL_ROW_NOROW
        ]
    );
}

#[test]
fn test_bulk_fetch_of_wide_decimal_with_column_wise_binding() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let rows_fetched = Bound::new(0 as SQLULEN);
    let row_status = Bound::new([0 as SQLUSMALLINT; ROWSET_SIZE]);
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(ROWSET_SIZE),
    );
    set_stmt_attr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, rows_fetched.0.cast());
    set_stmt_attr(hstmt, SQL_ATTR_ROW_STATUS_PTR, row_status.0.cast());

    let chars = Bound::new([[0 as SQLCHAR; 64]; ROWSET_SIZE]);
    let chars_len = Bound::new([0 as SQLLEN; ROWSET_SIZE]);
    let numerics = Bound::new([SQL_NUMERIC_STRUCT::default(); ROWSET_SIZE]);
    let numerics_len = Bound::new([0 as SQLLEN; ROWSET_SIZE]);
    let twice = Bound::new([0 as SQLINTEGER; ROWSET_SIZE]);
    let twice_len = Bound::new([0 as SQLLEN; ROWSET_SIZE]);
    let bind_twice = || {
        let target = twice.0.cast::<SQLINTEGER>();
        bind_col(hstmt, 3, SQL_C_SLONG, target, twice_len.0.cast());
    };

    // as characters, every value is returned, the wide one included
    exec_direct(hstmt, &bulk_query(Some(WIDE_ROW)));
    let target = chars.0.cast::<[SQLCHAR; 64]>();
    bind_col(hstmt, 2, SQL_C_CHAR, target, chars_len.0.cast());
    bind_twice();
    let mut row = 0;
    while fetch_rowset(hstmt) {
        for i in 0..rows_fetched.get() {
            assert_eq!(row_status.get()[i], SQL_ROW_SUCCESS);
            let expected = if row == WIDE_ROW {
                WIDE_VALUE
            } else {
                BULK_VALUES[row]
            };
            if expected == "NULL" {
                assert_eq!(chars_len.get()[i], SQL_NULL_DATA);
            } else {
                assert_eq!(chars_len.get()[i], expected.len() as SQLLEN);
                assert_eq!(convert_to_string(&chars.get()[i]), expected);
            }
            assert_eq!(twice.get()[i], row as SQLINTEGER * 2);
            row += 1;
        }
    }
    assert_eq!(row, BULK_VALUES.len());
    free_stmt_option(hstmt, SQL_UNBIND);
    close_cursor(hstmt);

    // as SQL_C_NUMERIC, values that fit the struct
    exec_direct(hstmt, &bulk_query(None));
    let target = numerics.0.cast::<SQL_NUMERIC_STRUCT>();
    bind_col(hstmt, 2, SQL_C_NUMERIC, target, numerics_len.0.cast());
    bind_twice();
    let mut row = 0;
    while fetch_rowset(hstmt) {
        for i in 0..rows_fetched.get() {
            assert_eq!(row_status.get()[i], SQL_ROW_SUCCESS);
            if BULK_VALUES[row] == "NULL" {
                assert_eq!(numerics_len.get()[i], SQL_NULL_DATA);
            } else {
                let numeric = numerics.get()[i];
                assert_eq!(
                    numerics_len.get()[i],
                    size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN
                );
                assert_eq!(numeric_to_string(&numeric), BULK_UNSCALED[row]);
                assert_eq!(numeric.scale, 2);
            }
            assert_eq!(twice.get()[i], row as SQLINTEGER * 2);
            row += 1;
        }
    }
    assert_eq!(row, BULK_VALUES.len());
    close_cursor(hstmt);

    // a value that does not fit the struct is an error of its row, also when the columns after it convert
    exec_direct(hstmt, &bulk_query(Some(WIDE_ROW)));
    fetch(hstmt);
    assert_eq!(rows_fetched.get(), ROWSET_SIZE);
    check_failed_rowset(hstmt, &rows_fetched, &row_status);
    assert_eq!(numeric_to_string(&numerics.get()[0]), "500");
    assert_eq!(numerics_len.get()[2], SQL_NULL_DATA);
    // the other columns of the rowset are fetched
    assert_eq!(twice.get()[..3], [8, 10, 12]);
    free_stmt_option(hstmt, SQL_UNBIND);
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[test]
fn test_bulk_fetch_of_wide_decimal_with_row_wise_binding() {
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Row {
        numeric: SQL_NUMERIC_STRUCT,
        numeric_len: SQLLEN,
        twice: SQLINTEGER,
        twice_len: SQLLEN,
    }

    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let rows_fetched = Bound::new(0 as SQLULEN);
    let row_status = Bound::new([0 as SQLUSMALLINT; ROWSET_SIZE]);
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(ROWSET_SIZE),
    );
    set_stmt_attr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, rows_fetched.0.cast());
    set_stmt_attr(hstmt, SQL_ATTR_ROW_STATUS_PTR, row_status.0.cast());
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_BIND_TYPE,
        convert_to_sqlpointer(size_of::<Row>()),
    );

    let rows = Bound::new([Row::default(); ROWSET_SIZE]);
    let first = rows.0.cast::<Row>();
    exec_direct(hstmt, &bulk_query(Some(WIDE_ROW)));
    // SAFETY: the fields of the first row of the buffer.
    let (numeric, numeric_len, twice, twice_len) = unsafe {
        (
            &raw mut (*first).numeric,
            &raw mut (*first).numeric_len,
            &raw mut (*first).twice,
            &raw mut (*first).twice_len,
        )
    };
    bind_col(hstmt, 2, SQL_C_NUMERIC, numeric, numeric_len);
    bind_col(hstmt, 3, SQL_C_SLONG, twice, twice_len);

    fetch(hstmt);
    assert_eq!(rows_fetched.get(), ROWSET_SIZE);
    for (i, row) in rows.get().iter().enumerate() {
        assert_eq!(row_status.get()[i], SQL_ROW_SUCCESS);
        if BULK_VALUES[i] == "NULL" {
            assert_eq!(row.numeric_len, SQL_NULL_DATA);
        } else {
            assert_eq!(row.numeric_len, size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN);
            assert_eq!(numeric_to_string(&row.numeric), BULK_UNSCALED[i]);
        }
        assert_eq!(row.twice, i as SQLINTEGER * 2);
    }

    check_failed_rowset(hstmt, &rows_fetched, &row_status);
    let fetched = rows.get();
    assert_eq!(numeric_to_string(&fetched[0].numeric), "500");
    assert_eq!(fetched[2].numeric_len, SQL_NULL_DATA);
    assert_eq!(fetched[1].twice, 10);
    free_stmt_option(hstmt, SQL_UNBIND);
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

// The failure of a bound column is the outcome of SQLFetch, also when a column bound after it converts
#[test]
fn test_fetch_of_bound_wide_decimal_one_row_at_a_time() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    let row_status = Bound::new(0 as SQLUSMALLINT);
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(1usize),
    );
    set_stmt_attr(hstmt, SQL_ATTR_ROW_STATUS_PTR, row_status.0.cast());

    let numeric = Bound::new(SQL_NUMERIC_STRUCT::default());
    let numeric_len = Bound::new(0 as SQLLEN);
    let twice = Bound::new(0 as SQLINTEGER);
    let twice_len = Bound::new(0 as SQLLEN);
    exec_direct(hstmt, &bulk_query(Some(WIDE_ROW)));
    bind_col(hstmt, 2, SQL_C_NUMERIC, numeric.0, numeric_len.0);
    bind_col(hstmt, 3, SQL_C_SLONG, twice.0, twice_len.0);
    for (row, value) in BULK_VALUES.iter().enumerate() {
        let ret = unsafe { SQLFetch(hstmt) };
        if row == WIDE_ROW {
            assert_eq!(ret, SQL_ERROR);
            assert!(has_state(hstmt, "22003"));
            assert_eq!(row_status.get(), SQL_ROW_ERROR);
            // the value is there for a type that holds it
            assert_eq!(fetch_char(hstmt, 2), WIDE_VALUE);
        } else {
            odbc_check(ret, "SQLFetch", hstmt);
            assert_eq!(row_status.get(), SQL_ROW_SUCCESS);
            if *value == "NULL" {
                assert_eq!(numeric_len.get(), SQL_NULL_DATA);
            } else {
                assert_eq!(numeric_to_string(&numeric.get()), BULK_UNSCALED[row]);
            }
        }
        assert_eq!(twice.get(), row as SQLINTEGER * 2);
    }
    assert_eq!(unsafe { SQLFetch(hstmt) }, SQL_NO_DATA);
    free_stmt_option(hstmt, SQL_UNBIND);
    close_cursor(hstmt);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

// Executes the query with one SQL_C_CHAR parameter; the diagnostics are left on the statement when it fails
fn execute_with_char_param(
    hstmt: SQLHSTMT,
    query: &str,
    value: &str,
    sql_type: SQLSMALLINT,
    column_size: SQLULEN,
    decimal_digits: SQLSMALLINT,
) -> SQLRETURN {
    free_stmt_option(hstmt, SQL_RESET_PARAMS);
    // the buffer is read when the statement is executed
    let mut buffer = convert_to_sqlchar(value);
    let mut value_len = SQL_NTS as SQLLEN;
    unsafe {
        let ret = SQLPrepare(hstmt, convert_to_sqlchar(query).as_mut_ptr(), SQL_NTS);
        if !SQL_SUCCEEDED(ret) {
            return ret;
        }
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            sql_type,
            column_size,
            decimal_digits,
            buffer.as_mut_ptr().cast(),
            buffer.len() as SQLLEN,
            &mut value_len
        );
        SQLExecute(hstmt)
    }
}

#[test]
fn test_wide_decimal_parameters_and_max_decimal_width() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    // 50 digits
    let wide_value = "12345678901234567890123456789012345678901234567.890";
    // 38 digits
    let narrow_value = "12345678901234567890123456789012345.678";
    let count_less = "SELECT count(*) FROM wide_decimal_limit WHERE d < ?";

    exec_direct(
        hstmt,
        "CREATE OR REPLACE TABLE wide_decimal_limit (d DECIMAL(38,3))",
    );
    exec_direct(hstmt, "INSERT INTO wide_decimal_limit VALUES (1.5)");
    // the session has no DECIMAL of more than 38 digits
    exec_direct(hstmt, "SET max_decimal_width = 38");

    for sql_type in [SQL_DECIMAL, SQL_NUMERIC, SQL_VARCHAR] {
        // a parameter of 38 digits is exact; the driver passes the characters on, and does not build a DECIMAL of the
        // declared 50 digits from them
        for (query, value, column_size, expected) in [
            ("SELECT ?::DECIMAL(38,3)", narrow_value, 38, narrow_value),
            (count_less, narrow_value, 38, "1"),
            ("SELECT ?", wide_value, 50, wide_value),
        ] {
            let ret = execute_with_char_param(hstmt, query, value, sql_type, column_size, 3);
            odbc_check(ret, &format!("SQLExecute ({query})"), hstmt);
            fetch(hstmt);
            assert_eq!(
                fetch_char(hstmt, 1),
                expected,
                "{query}, SQL type {sql_type}"
            );
            close_cursor(hstmt);
        }

        // a parameter of 50 digits is an error wherever it becomes a DECIMAL, it is never bound as NULL or truncated
        for query in [
            "SELECT ?::DECIMAL(38,3)",
            "SELECT ?::DECIMAL(50,3)",
            "INSERT INTO wide_decimal_limit VALUES (?)",
            count_less,
            "SELECT count(*) FROM wide_decimal_limit WHERE d IS NOT DISTINCT FROM ?",
        ] {
            let ret = execute_with_char_param(hstmt, query, wide_value, sql_type, 50, 3);
            assert_eq!(ret, SQL_ERROR, "{query}, SQL type {sql_type}");
            assert!(!diagnostic_states(hstmt).is_empty());
            close_cursor(hstmt);
        }
    }
    free_stmt_option(hstmt, SQL_RESET_PARAMS);
    exec_direct(
        hstmt,
        "SELECT count(*), min(d), max(d) FROM wide_decimal_limit",
    );
    fetch(hstmt);
    assert_eq!(fetch_char(hstmt, 1), "1");
    assert_eq!(fetch_char(hstmt, 2), "1.500");
    assert_eq!(fetch_char(hstmt, 3), "1.500");
    close_cursor(hstmt);

    // a SQL_NUMERIC_STRUCT parameter of 38 digits is within every limit of the session, also one below 38
    exec_direct(hstmt, "SET max_decimal_width = 10");
    let mut numeric = SQL_NUMERIC_STRUCT {
        sign: 0,
        precision: 38,
        scale: 3,
        // 12345678901234567890123456789012345678
        val: [
            0x4E, 0xF3, 0x38, 0xDE, 0x50, 0x90, 0x49, 0xC4, 0x13, 0x33, 0x02, 0xF0, 0xF6, 0xB0,
            0x49, 0x09,
        ],
    };
    let numeric_ptr = &raw mut numeric;
    let mut numeric_len = size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN;
    let numeric_len_ptr = &raw mut numeric_len;
    unsafe {
        // the types of the parameters are not known when the statement is prepared, which is a warning
        let ret = SQLPrepare(
            hstmt,
            convert_to_sqlchar("SELECT ?, typeof(?)").as_mut_ptr(),
            SQL_NTS,
        );
        assert!(SQL_SUCCEEDED(ret));
        for param in 1..=2 {
            execute_and_check!(
                "SQLBindParameter",
                hstmt,
                SQLBindParameter,
                hstmt,
                param,
                SQL_PARAM_INPUT,
                SQL_C_NUMERIC,
                SQL_NUMERIC,
                38,
                3,
                numeric_ptr.cast(),
                size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN,
                numeric_len_ptr
            );
        }
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }
    fetch(hstmt);
    assert_eq!(fetch_char(hstmt, 1), format!("-{narrow_value}"));
    assert_eq!(fetch_char(hstmt, 2), "DECIMAL(38,3)");
    close_cursor(hstmt);

    // with the default limit the same parameter of 50 digits is exact as a wide DECIMAL, and still does not fit the
    // column of 38 digits
    free_stmt_option(hstmt, SQL_RESET_PARAMS);
    exec_direct(hstmt, "RESET max_decimal_width");
    let query = "SELECT ?::DECIMAL(50,3)";
    let ret = execute_with_char_param(hstmt, query, wide_value, SQL_DECIMAL, 50, 3);
    odbc_check(ret, "SQLExecute", hstmt);
    fetch(hstmt);
    assert_eq!(fetch_char(hstmt, 1), wide_value);
    close_cursor(hstmt);
    let query = "INSERT INTO wide_decimal_limit VALUES (?)";
    let ret = execute_with_char_param(hstmt, query, wide_value, SQL_DECIMAL, 50, 3);
    assert_eq!(ret, SQL_ERROR);
    assert!(!diagnostic_states(hstmt).is_empty());
    free_stmt_option(hstmt, SQL_RESET_PARAMS);
    exec_direct(hstmt, "SELECT count(*) FROM wide_decimal_limit");
    fetch(hstmt);
    assert_eq!(fetch_char(hstmt, 1), "1");
    close_cursor(hstmt);
    exec_direct(hstmt, "DROP TABLE wide_decimal_limit");

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
