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
            SQL_NUMERIC,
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
