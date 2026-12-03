use std::ptr::null_mut;

use duckdb_odbc_tests::*;

use crate::utils::*;

const DECIMAL_QUERY: &str = "SELECT \
                             123.45::DECIMAL(5,2) AS dec_5_2, \
                             9999.9999::DECIMAL(8,4) AS dec_8_4, \
                             0.123456789::DECIMAL(10,9) AS dec_10_9, \
                             12345678901234567890.123456789::DECIMAL(30,9) AS dec_30_9, \
                             99999999999999999999999999999999999999::DECIMAL(38,0) AS dec_38_0, \
                             0.0000000000000000000000000000000000001::DECIMAL(38,37) AS dec_38_37";

struct DecimalTest {
    col: SQLUSMALLINT,
    name: &'static str,
    expected_type: SQLSMALLINT,
    expected_precision: SQLULEN,
    expected_scale: SQLSMALLINT,
}

const DECIMAL_TESTS: [DecimalTest; 6] = [
    DecimalTest {
        col: 1,
        name: "dec_5_2",
        expected_type: SQL_DECIMAL,
        expected_precision: 5,
        expected_scale: 2,
    },
    DecimalTest {
        col: 2,
        name: "dec_8_4",
        expected_type: SQL_DECIMAL,
        expected_precision: 8,
        expected_scale: 4,
    },
    DecimalTest {
        col: 3,
        name: "dec_10_9",
        expected_type: SQL_DECIMAL,
        expected_precision: 10,
        expected_scale: 9,
    },
    DecimalTest {
        col: 4,
        name: "dec_30_9",
        expected_type: SQL_DECIMAL,
        expected_precision: 30,
        expected_scale: 9,
    },
    DecimalTest {
        col: 5,
        name: "dec_38_0",
        expected_type: SQL_DECIMAL,
        expected_precision: 38,
        expected_scale: 0,
    },
    DecimalTest {
        col: 6,
        name: "dec_38_37",
        expected_type: SQL_DECIMAL,
        expected_precision: 38,
        expected_scale: 37,
    },
];

#[test]
fn test_sqlcolattribute_with_decimal_types_precision_and_scale() {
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

        // Test various decimal types with different precision and scale
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(DECIMAL_QUERY).as_mut_ptr(),
            SQL_NTS
        );

        let mut num_cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut num_cols
        );
        assert_eq!(num_cols, 6);

        for test in &DECIMAL_TESTS {
            let mut col_name = [0 as SQLCHAR; 256];
            execute_and_check!(
                "SQLColAttribute (NAME)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_NAME as SQLUSMALLINT,
                col_name.as_mut_ptr().cast(),
                size_of_val(&col_name) as SQLSMALLINT,
                null_mut(),
                null_mut()
            );
            assert_eq!(convert_to_string(&col_name), test.name);

            let mut col_type: SQLLEN = NOT_WRITTEN;
            execute_and_check!(
                "SQLColAttribute (TYPE)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_TYPE as SQLUSMALLINT,
                null_mut(),
                0,
                null_mut(),
                &mut col_type
            );
            assert_eq!(col_type, test.expected_type as SQLLEN);

            let mut precision: SQLLEN = NOT_WRITTEN;
            execute_and_check!(
                "SQLColAttribute (PRECISION)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_PRECISION as SQLUSMALLINT,
                null_mut(),
                0,
                null_mut(),
                &mut precision
            );
            assert_eq!(precision, test.expected_precision as SQLLEN);

            let mut scale: SQLLEN = NOT_WRITTEN;
            execute_and_check!(
                "SQLColAttribute (SCALE)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_SCALE as SQLUSMALLINT,
                null_mut(),
                0,
                null_mut(),
                &mut scale
            );
            assert_eq!(scale, test.expected_scale as SQLLEN);

            let mut display_size: SQLLEN = NOT_WRITTEN;
            execute_and_check!(
                "SQLColAttribute (DISPLAY_SIZE)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_DISPLAY_SIZE as SQLUSMALLINT,
                null_mut(),
                0,
                null_mut(),
                &mut display_size
            );
            // Display size should be precision + 2 (for sign and decimal point)
            assert_eq!(display_size, test.expected_precision as SQLLEN + 2);
        }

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
fn test_sqldescribecol_with_decimal_types_precision_and_scale() {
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
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(DECIMAL_QUERY).as_mut_ptr(),
            SQL_NTS
        );

        let mut num_cols: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut num_cols
        );
        assert_eq!(num_cols, 6);

        for test in &DECIMAL_TESTS {
            let mut col_name = [0 as SQLCHAR; 256];
            let mut name_length: SQLSMALLINT = 0;
            let mut data_type: SQLSMALLINT = 0;
            let mut column_size: SQLULEN = 0;
            let mut decimal_digits: SQLSMALLINT = -1;
            let mut nullable: SQLSMALLINT = 0;

            execute_and_check!(
                "SQLDescribeCol",
                hstmt,
                SQLDescribeCol,
                hstmt,
                test.col,
                col_name.as_mut_ptr(),
                size_of_val(&col_name) as SQLSMALLINT,
                &mut name_length,
                &mut data_type,
                &mut column_size,
                &mut decimal_digits,
                &mut nullable
            );

            assert_eq!(convert_to_string(&col_name), test.name);
            assert_eq!(name_length as usize, test.name.len());
            assert_eq!(data_type, test.expected_type);
            // The column size is the precision, the decimal digits are the scale
            assert_eq!(column_size, test.expected_precision);
            assert_eq!(decimal_digits, test.expected_scale);
            assert_eq!(nullable, SQL_NULLABLE_UNKNOWN);
        }

        // Test with NULL parameters (should still succeed)
        execute_and_check!(
            "SQLDescribeCol with NULLs",
            hstmt,
            SQLDescribeCol,
            hstmt,
            1,
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut()
        );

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
fn test_numeric_type_mapping_numeric_vs_decimal() {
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

        // NUMERIC should behave the same as DECIMAL
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT 123.45::NUMERIC(5,2) AS num_5_2, 123.45::DECIMAL(5,2) AS dec_5_2"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        let mut numeric_type: SQLLEN = NOT_WRITTEN;
        execute_and_check!(
            "SQLColAttribute (NUMERIC TYPE)",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_TYPE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut numeric_type
        );

        let mut decimal_type: SQLLEN = NOT_WRITTEN;
        execute_and_check!(
            "SQLColAttribute (DECIMAL TYPE)",
            hstmt,
            SQLColAttribute,
            hstmt,
            2,
            SQL_DESC_TYPE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut decimal_type
        );

        // Both should map to SQL_DECIMAL
        assert_eq!(numeric_type, SQL_DECIMAL as SQLLEN);
        assert_eq!(decimal_type, SQL_DECIMAL as SQLLEN);

        let mut numeric_precision: SQLLEN = NOT_WRITTEN;
        let mut numeric_scale: SQLLEN = NOT_WRITTEN;
        execute_and_check!(
            "SQLColAttribute (NUMERIC PRECISION)",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_PRECISION as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut numeric_precision
        );
        execute_and_check!(
            "SQLColAttribute (NUMERIC SCALE)",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_SCALE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut numeric_scale
        );

        let mut decimal_precision: SQLLEN = NOT_WRITTEN;
        let mut decimal_scale: SQLLEN = NOT_WRITTEN;
        execute_and_check!(
            "SQLColAttribute (DECIMAL PRECISION)",
            hstmt,
            SQLColAttribute,
            hstmt,
            2,
            SQL_DESC_PRECISION as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut decimal_precision
        );
        execute_and_check!(
            "SQLColAttribute (DECIMAL SCALE)",
            hstmt,
            SQLColAttribute,
            hstmt,
            2,
            SQL_DESC_SCALE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut decimal_scale
        );

        // Both should have the same precision and scale
        assert_eq!(numeric_precision, 5);
        assert_eq!(numeric_scale, 2);
        assert_eq!(decimal_precision, 5);
        assert_eq!(decimal_scale, 2);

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
