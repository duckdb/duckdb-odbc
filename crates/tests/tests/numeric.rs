use std::fmt::Debug;
use std::mem::MaybeUninit;
use std::ptr::null_mut;

use duckdb_odbc_tests::*;

fn hex_to_int(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        b'A'..=b'F' => c - b'A' + 10,
        _ => panic!("invalid hex-encoded numeric value"),
    }
}

fn build_numeric_struct(sign: u8, hexval: &str, precision: u8, scale: u8) -> SQL_NUMERIC_STRUCT {
    let mut numeric = SQL_NUMERIC_STRUCT {
        precision,
        scale: scale as SQLSCHAR,
        sign,
        ..Default::default()
    };

    // Convert hexval to binary
    let digits: Vec<u8> = hexval.bytes().filter(|&c| c != b' ').collect();
    for (len, pair) in digits.chunks(2).enumerate() {
        if len >= SQL_MAX_NUMERIC_LEN {
            panic!("hex-encoded numeric value too long");
        }
        numeric.val[len] = (hex_to_int(pair[0]) << 4) | hex_to_int(pair[1]);
    }
    numeric
}

fn test_numeric_params(
    hstmt: SQLHSTMT,
    sign: u8,
    hexval: &str,
    precision: u8,
    scale: u8,
    expected: &str,
) {
    test_numeric_params_as(hstmt, sign, hexval, precision, scale, expected, SQL_NUMERIC);
}

fn test_numeric_params_as(
    hstmt: SQLHSTMT,
    sign: u8,
    hexval: &str,
    precision: u8,
    scale: u8,
    expected: &str,
    sql_type: SQLSMALLINT,
) {
    let mut numeric = build_numeric_struct(sign, hexval, precision, scale);

    let mut numeric_len: SQLLEN = size_of_val(&numeric) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLBindParameter (numeric)",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_NUMERIC,
            sql_type,
            precision as SQLULEN,
            scale as SQLSMALLINT,
            (&raw mut numeric).cast(),
            numeric_len,
            &mut numeric_len
        );

        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, expected);
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

// Not a valid result, so a field the driver did not write fails the checks.
fn unset_numeric() -> SQL_NUMERIC_STRUCT {
    SQL_NUMERIC_STRUCT {
        precision: SQLCHAR::MAX,
        scale: SQLSCHAR::MAX,
        sign: SQLCHAR::MAX,
        val: [SQLCHAR::MAX; SQL_MAX_NUMERIC_LEN],
    }
}

/// `SELECT '<num_str>'::numeric(<precision>,<scale>)` fetched as `SQL_C_NUMERIC`; `expected_result` is the hex of
/// the leading bytes of `val`.
#[allow(clippy::too_many_arguments)]
fn test_numeric_result(
    hstmt: SQLHSTMT,
    num_str: &str,
    expected_result: &str,
    expected_precision: u8,
    expected_scale: u8,
    precision: u32,
    scale: u32,
    expected_sign: u8,
) {
    let mut numeric = unset_numeric();

    let query = format!("SELECT '{num_str}'::numeric({precision},{scale})");
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(&query).as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_NUMERIC,
            (&raw mut numeric).cast(),
            size_of_val(&numeric) as SQLLEN,
            null_mut()
        );
    }
    assert_eq!(numeric.precision, expected_precision, "{query}");
    assert_eq!(numeric.scale, expected_scale as SQLSCHAR, "{query}");
    assert_eq!(numeric.sign, expected_sign, "{query}");
    assert_eq!(
        convert_hex_to_string(&numeric.val, expected_result.len()),
        expected_result,
        "{query}"
    );
}

#[test]
fn test_numeric_limits_and_conversion() {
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

        // Test 25.212 with default precision and scale
        execute_and_check!(
            "SQLPrepare (?::numeric)",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(hstmt, 1, "7C62", 5, 3, "25.212");

        // Test 0 (negative and positive) with precision 1 and scale 0
        execute_and_check!(
            "SQLPrepare (?::numeric(1,0))",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric(1,0)").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(hstmt, 1, "00", 1, 0, "0");
        test_numeric_params(hstmt, 0, "00", 1, 0, "0");

        // Test 1 (negative and positive) with precision 1 and scale 0
        execute_and_check!(
            "SQLPrepare (?::numeric(1,0))",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric(1,0)").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(hstmt, 1, "01", 1, 0, "1");
        test_numeric_params(hstmt, 0, "01", 1, 0, "-1");

        // Test 7.70 (negative and positive) with precision 3 and scale 2
        execute_and_check!(
            "SQLPrepare (?::numeric(3,2))",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric(3,2)").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(hstmt, 1, "0203", 3, 2, "7.70");
        test_numeric_params(hstmt, 0, "0203", 3, 2, "-7.70");

        // Test 12345678901234567890123456789012345678 with precision 38 and scale 0
        execute_and_check!(
            "SQLPrepare (?::numeric(38,0))",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric(38,0)").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(
            hstmt,
            1,
            "4EF338DE509049C4133302F0F6B04909",
            38,
            0,
            "12345678901234567890123456789012345678",
        );

        // Test -1234567890123456789.12345 with precision 24 and scale 5 (tests hugeint_t path with negative)
        execute_and_check!(
            "SQLPrepare (?::numeric(24,5))",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::numeric(24,5)").as_mut_ptr(),
            SQL_NTS
        );
        test_numeric_params(
            hstmt,
            0,
            "59DB966CA0101F9B241A",
            24,
            5,
            "-1234567890123456789.12345",
        );
    }

    // Test setting numeric struct within the application
    test_numeric_result(hstmt, "25.212", "7C62000000000000", 18, 3, 18, 3, 1);
    test_numeric_result(
        hstmt,
        "24197857161011715162171839636988778104",
        "7856341278563412",
        38,
        0,
        38,
        0,
        1,
    );
    test_numeric_result(
        hstmt,
        "12345678901234567890123456789012345678",
        "4EF338DE509049C4",
        38,
        0,
        38,
        0,
        1,
    );
    test_numeric_result(hstmt, "-0", "0000000000000000", 18, 3, 18, 3, 1);
    test_numeric_result(hstmt, "0", "0000000000000000", 18, 3, 18, 3, 1);
    test_numeric_result(hstmt, "-1", "0100000000000000", 1, 0, 1, 0, 0);
    test_numeric_result(hstmt, "1", "0100000000000000", 1, 0, 1, 0, 1);
    test_numeric_result(hstmt, "7.70", "0203000000000000", 3, 2, 3, 2, 1);
    test_numeric_result(hstmt, "-7.70", "0203000000000000", 3, 2, 3, 2, 0);
    test_numeric_result(hstmt, "999999999999", "187CC6A47E8D0300", 18, 3, 18, 3, 1);
    test_numeric_result(
        hstmt,
        "-1234567890123456789.12345",
        "59DB966CA0101F9B241A000000000000",
        24,
        5,
        24,
        5,
        0,
    );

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

#[test]
fn test_sql_c_numeric_result_with_zero_fractional_part() {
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

    // val must hold the unscaled value at the column scale, trailing zeros must not be stripped
    test_numeric_result(hstmt, "60.00", "7017000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "-60.00", "7017000000000000", 18, 2, 18, 2, 0);
    test_numeric_result(hstmt, "1.00", "6400000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "100.00", "1027000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "0.60", "3C00000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "60.10", "7A17000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "12.34", "D204000000000000", 18, 2, 18, 2, 1);
    test_numeric_result(hstmt, "30.0", "2C01000000000000", 18, 1, 18, 1, 1);
    test_numeric_result(hstmt, "30", "3075000000000000", 18, 3, 18, 3, 1);
    // DECIMAL backed by int16, int32 and hugeint
    test_numeric_result(hstmt, "60.00", "7017000000000000", 4, 2, 4, 2, 1);
    test_numeric_result(hstmt, "60.00", "7017000000000000", 9, 2, 9, 2, 1);
    test_numeric_result(
        hstmt,
        "100000000000000000000000.00",
        "0000004A48011416954508",
        38,
        2,
        38,
        2,
        1,
    );
    test_numeric_result(
        hstmt,
        "-100000000000000000000000.00",
        "0000004A48011416954508",
        38,
        2,
        38,
        2,
        0,
    );

    unsafe {
        // Same column fetched as SQL_C_CHAR and SQL_C_NUMERIC must decode to the same value
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT d FROM (VALUES (60.00::DECIMAL(18,2)), (0.60), (60.10), (1.00), (100.00), (12.34), \
                 (-60.00)) t(d)"
            )
            .as_mut_ptr(),
            SQL_NTS
        );
        let mut rows = 0;
        while SQLFetch(hstmt) == SQL_SUCCESS {
            let mut char_val = [0 as SQLCHAR; 64];
            execute_and_check!(
                "SQLGetData (SQL_C_CHAR)",
                hstmt,
                SQLGetData,
                hstmt,
                1,
                SQL_C_CHAR,
                char_val.as_mut_ptr().cast(),
                size_of_val(&char_val) as SQLLEN,
                null_mut()
            );
            let mut numeric = unset_numeric();
            let mut numeric_len: SQLLEN = 0;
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
            assert_eq!(numeric_len, size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN);
            assert_eq!(numeric.precision, 18);
            assert_eq!(numeric.scale, 2);

            let mut unscaled: i64 = 0;
            for i in (0..size_of::<i64>()).rev() {
                unscaled = (unscaled << 8) | i64::from(numeric.val[i]);
            }
            if numeric.sign == 0 {
                unscaled = -unscaled;
            }
            let char_str = convert_to_string(&char_val);
            let expected = (char_str.parse::<f64>().expect("decimal") * 100.0).round() as i64;
            assert_eq!(unscaled, expected, "{char_str}");
            rows += 1;
        }
        assert_eq!(rows, 7);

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

fn prepare(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            format!("SQLPrepare ({query})"),
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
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

// SQL_DECIMAL is the SQL type that the driver reports for a DECIMAL column, and takes a SQL_NUMERIC_STRUCT the same
// way as SQL_NUMERIC
#[test]
fn test_sql_c_numeric_parameters_declared_as_sql_decimal() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    for sql_type in [SQL_DECIMAL, SQL_NUMERIC] {
        prepare(hstmt, "SELECT ?::numeric(3,2)");
        test_numeric_params_as(hstmt, 1, "0203", 3, 2, "7.70", sql_type);
        test_numeric_params_as(hstmt, 0, "0203", 3, 2, "-7.70", sql_type);

        // the 128-bit tier
        prepare(hstmt, "SELECT ?::numeric(38,0)");
        test_numeric_params_as(
            hstmt,
            1,
            "4EF338DE509049C4133302F0F6B04909",
            38,
            0,
            "12345678901234567890123456789012345678",
            sql_type,
        );
        let negative = "-1234567890123456789.12345";
        prepare(hstmt, "SELECT ?::numeric(24,5)");
        test_numeric_params_as(hstmt, 0, "59DB966CA0101F9B241A", 24, 5, negative, sql_type);

        // a DECIMAL wider than 38 digits takes the value as it is
        prepare(hstmt, "SELECT ?::numeric(50,5)");
        test_numeric_params_as(hstmt, 0, "59DB966CA0101F9B241A", 24, 5, negative, sql_type);

        // a buffer that is not a SQL_NUMERIC_STRUCT is refused, it is not read as one
        let mut double_val: SQLDOUBLE = 7.7;
        let mut double_len = size_of_val(&double_val) as SQLLEN;
        prepare(hstmt, "SELECT ?::numeric(3,2)");
        unsafe {
            execute_and_check!(
                "SQLBindParameter (double)",
                hstmt,
                SQLBindParameter,
                hstmt,
                1,
                SQL_PARAM_INPUT,
                SQL_C_DOUBLE,
                sql_type,
                3,
                2,
                (&raw mut double_val).cast(),
                size_of_val(&double_val) as SQLLEN,
                &mut double_len
            );
            assert_eq!(SQLExecute(hstmt), SQL_ERROR);
        }
        free_stmt_option(hstmt, SQL_RESET_PARAMS);
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

#[derive(Clone, Copy, Debug)]
enum IntegerOutcome<T> {
    Exact(T),
    Truncated(T),
    OutOfRange,
}

use IntegerOutcome::{Exact, OutOfRange, Truncated};

// Fetches a DECIMAL as an integer C type: the fraction is truncated, which is a warning when it is not zero, and a
// whole part that the type does not hold is an error
#[track_caller]
fn check_decimal_as_integer<T: Copy + Debug + PartialEq>(
    hstmt: SQLHSTMT,
    value: &str,
    ty: &str,
    c_type: SQLSMALLINT,
    outcome: IntegerOutcome<T>,
) {
    let context = format!("value {value}::{ty} as C type {c_type}");
    exec_sql(hstmt, &format!("SELECT '{value}'::{ty}"));
    let mut target = MaybeUninit::<T>::uninit();
    let mut target_len: SQLLEN = 0;
    let ret = unsafe {
        target.as_mut_ptr().write_bytes(0x5A, 1);
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        SQLGetData(
            hstmt,
            1,
            c_type,
            target.as_mut_ptr().cast(),
            size_of::<T>() as SQLLEN,
            &mut target_len,
        )
    };
    let (expected_ret, expected_state, expected) = match outcome {
        Exact(expected) => (SQL_SUCCESS, None, Some(expected)),
        Truncated(expected) => (SQL_SUCCESS_WITH_INFO, Some("01S07"), Some(expected)),
        OutOfRange => (SQL_ERROR, Some("22003"), None),
    };
    assert_eq!(ret, expected_ret, "{context}");
    if let Some(expected_state) = expected_state {
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, expected_state, "{context}: {message}");
    }
    if let Some(expected) = expected {
        assert_eq!(target_len, size_of::<T>() as SQLLEN, "{context}");
        // SAFETY: every byte was written above, and T is an integer.
        assert_eq!(unsafe { target.assume_init() }, expected, "{context}");
    }
    free_stmt_option(hstmt, SQL_CLOSE);
}

#[test]
fn test_decimal_fractions_fetched_as_integer_types() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);

    // every storage tier of DECIMAL, the last two are wider than 38 digits
    for ty in [
        "DECIMAL(4,1)",
        "DECIMAL(9,3)",
        "DECIMAL(18,3)",
        "DECIMAL(38,10)",
        "DECIMAL(50,3)",
        "DECIMAL(100000,40000)",
    ] {
        // the fraction is truncated and not rounded
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "1.5", ty, SQL_C_SLONG, Truncated(1));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "-1.5", ty, SQL_C_SLONG, Truncated(-1));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "2.5", ty, SQL_C_SLONG, Truncated(2));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "0.9", ty, SQL_C_SLONG, Truncated(0));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "-0.9", ty, SQL_C_SLONG, Truncated(0));
        check_decimal_as_integer::<SQLSCHAR>(hstmt, "-99.9", ty, SQL_C_STINYINT, Truncated(-99));
        check_decimal_as_integer::<SQLCHAR>(hstmt, "99.9", ty, SQL_C_UTINYINT, Truncated(99));
        check_decimal_as_integer::<SQLSMALLINT>(hstmt, "-99.9", ty, SQL_C_SSHORT, Truncated(-99));
        check_decimal_as_integer::<SQLUSMALLINT>(hstmt, "99.9", ty, SQL_C_USHORT, Truncated(99));
        check_decimal_as_integer::<SQLUINTEGER>(hstmt, "99.9", ty, SQL_C_ULONG, Truncated(99));
        check_decimal_as_integer::<SQLBIGINT>(hstmt, "-99.9", ty, SQL_C_SBIGINT, Truncated(-99));
        check_decimal_as_integer::<SQLUBIGINT>(hstmt, "99.9", ty, SQL_C_UBIGINT, Truncated(99));
        // the whole part of a negative fraction is zero, which an unsigned type holds
        check_decimal_as_integer::<SQLUBIGINT>(hstmt, "-0.9", ty, SQL_C_UBIGINT, Truncated(0));
        // a fraction of zeros is not truncated
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "7", ty, SQL_C_SLONG, Exact(7));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "-7.0", ty, SQL_C_SLONG, Exact(-7));
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "0", ty, SQL_C_SLONG, Exact(0));
        // the whole part decides whether the value fits
        check_decimal_as_integer::<SQLSCHAR>(hstmt, "127.9", ty, SQL_C_STINYINT, Truncated(127));
        check_decimal_as_integer::<SQLSCHAR>(hstmt, "-128.9", ty, SQL_C_STINYINT, Truncated(-128));
        check_decimal_as_integer::<SQLSCHAR>(hstmt, "128", ty, SQL_C_STINYINT, OutOfRange);
        check_decimal_as_integer::<SQLSCHAR>(hstmt, "-129.5", ty, SQL_C_STINYINT, OutOfRange);
        check_decimal_as_integer::<SQLCHAR>(hstmt, "255.9", ty, SQL_C_UTINYINT, Truncated(255));
        check_decimal_as_integer::<SQLCHAR>(hstmt, "256", ty, SQL_C_UTINYINT, OutOfRange);
        check_decimal_as_integer::<SQLUBIGINT>(hstmt, "-1", ty, SQL_C_UBIGINT, OutOfRange);
        check_decimal_as_integer::<SQLUBIGINT>(hstmt, "-1.5", ty, SQL_C_UBIGINT, OutOfRange);
    }
    let ty = "DECIMAL(3,3)";
    check_decimal_as_integer::<SQLINTEGER>(hstmt, "0.999", ty, SQL_C_SLONG, Truncated(0));
    check_decimal_as_integer::<SQLINTEGER>(hstmt, "-0.999", ty, SQL_C_SLONG, Truncated(0));
    check_decimal_as_integer::<SQLINTEGER>(hstmt, "0", ty, SQL_C_SLONG, Exact(0));
    for ty in ["DECIMAL(38,10)", "DECIMAL(50,10)"] {
        check_decimal_as_integer::<SQLINTEGER>(
            hstmt,
            "2147483647.9999999999",
            ty,
            SQL_C_SLONG,
            Truncated(SQLINTEGER::MAX),
        );
        check_decimal_as_integer::<SQLINTEGER>(
            hstmt,
            "-2147483648.9999999999",
            ty,
            SQL_C_SLONG,
            Truncated(SQLINTEGER::MIN),
        );
        check_decimal_as_integer::<SQLINTEGER>(hstmt, "2147483648", ty, SQL_C_SLONG, OutOfRange);
        check_decimal_as_integer::<SQLBIGINT>(
            hstmt,
            "9223372036854775807.9999999999",
            ty,
            SQL_C_SBIGINT,
            Truncated(SQLBIGINT::MAX),
        );
        check_decimal_as_integer::<SQLBIGINT>(
            hstmt,
            "-9223372036854775808.9999999999",
            ty,
            SQL_C_SBIGINT,
            Truncated(SQLBIGINT::MIN),
        );
        check_decimal_as_integer::<SQLBIGINT>(
            hstmt,
            "9223372036854775808.5",
            ty,
            SQL_C_SBIGINT,
            OutOfRange,
        );
        check_decimal_as_integer::<SQLUBIGINT>(
            hstmt,
            "18446744073709551615.9999999999",
            ty,
            SQL_C_UBIGINT,
            Truncated(SQLUBIGINT::MAX),
        );
        check_decimal_as_integer::<SQLUBIGINT>(
            hstmt,
            "18446744073709551616",
            ty,
            SQL_C_UBIGINT,
            OutOfRange,
        );
    }
    // a DECIMAL without a fraction
    check_decimal_as_integer::<SQLINTEGER>(hstmt, "-42", "DECIMAL(18,0)", SQL_C_SLONG, Exact(-42));
    check_decimal_as_integer::<SQLINTEGER>(hstmt, "-42", "DECIMAL(50,0)", SQL_C_SLONG, Exact(-42));

    // the floating point types keep the fraction
    exec_sql(hstmt, "SELECT 2.5::DECIMAL(18,3), 2.5::DECIMAL(50,3)");
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        for col in 1..=2 {
            let mut double_val: SQLDOUBLE = 0.0;
            let ret = SQLGetData(
                hstmt,
                col,
                SQL_C_DOUBLE,
                (&raw mut double_val).cast(),
                size_of_val(&double_val) as SQLLEN,
                null_mut(),
            );
            assert_eq!(ret, SQL_SUCCESS);
            assert_eq!(double_val, 2.5);
        }
    }
    free_stmt_option(hstmt, SQL_CLOSE);

    // a bound column: the truncation is the outcome of SQLFetch
    exec_sql(
        hstmt,
        "SELECT (i + 0.75)::DECIMAL(18,3), (i + 0.75)::DECIMAL(50,3), i::DECIMAL(18,3) FROM range(3) t(i) ORDER BY i",
    );
    // narrow, wide and whole
    let mut values = [0 as SQLINTEGER; 3];
    let values_ptr = values.as_mut_ptr();
    for (idx, col) in (1..=3).enumerate() {
        unsafe {
            execute_and_check!(
                format!("SQLBindCol ({col})"),
                hstmt,
                SQLBindCol,
                hstmt,
                col,
                SQL_C_SLONG,
                values_ptr.add(idx).cast(),
                size_of::<SQLINTEGER>() as SQLLEN,
                null_mut()
            );
        }
    }
    for row in 0..3 {
        assert_eq!(unsafe { SQLFetch(hstmt) }, SQL_SUCCESS_WITH_INFO);
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "01S07");
        assert_eq!(
            unsafe { values_ptr.cast::<[SQLINTEGER; 3]>().read() },
            [row; 3]
        );
    }
    assert_eq!(unsafe { SQLFetch(hstmt) }, SQL_NO_DATA);
    free_stmt_option(hstmt, SQL_UNBIND);
    free_stmt_option(hstmt, SQL_CLOSE);

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
