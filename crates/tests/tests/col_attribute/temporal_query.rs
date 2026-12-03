use std::ptr::null_mut;

use duckdb_odbc_tests::*;

use crate::utils::*;

struct TemporalColAttributeTest {
    col: SQLUSMALLINT,
    name: &'static str,
    expected_type: SQLSMALLINT,
    expected_precision: SQLLEN,
    expected_scale: SQLLEN,
    expected_display_size: SQLLEN,
}

struct TemporalDescribeColTest {
    col: SQLUSMALLINT,
    name: &'static str,
    expected_type: SQLSMALLINT,
    // The precision for temporal types
    expected_column_size: SQLULEN,
    // The scale for temporal types
    expected_decimal_digits: SQLSMALLINT,
}

#[test]
fn test_sqlcolattribute_with_time_timestamp_precision() {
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

        // Test various TIME/TIMESTAMP types with different precisions
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT \
                 '12:34:56'::TIME AS time_us, \
                 '2023-01-01 12:34:56'::TIMESTAMP AS timestamp_us, \
                 '2023-01-01 12:34:56.123'::timestamp_ms AS timestamp_ms, \
                 '2023-01-01 12:34:56'::timestamp_s AS timestamp_s, \
                 '2023-01-01'::DATE AS date_col"
            )
            .as_mut_ptr(),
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
        assert_eq!(num_cols, 5);

        let tests = [
            TemporalColAttributeTest {
                col: 1,
                name: "time_us",
                expected_type: SQL_TYPE_TIME,
                expected_precision: 6,
                expected_scale: 6,
                expected_display_size: 15,
            },
            TemporalColAttributeTest {
                col: 2,
                name: "timestamp_us",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_precision: 6,
                expected_scale: 6,
                expected_display_size: 26,
            },
            TemporalColAttributeTest {
                col: 3,
                name: "timestamp_ms",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_precision: 3,
                expected_scale: 3,
                expected_display_size: 23,
            },
            TemporalColAttributeTest {
                col: 4,
                name: "timestamp_s",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_precision: 0,
                expected_scale: 0,
                expected_display_size: 19,
            },
            TemporalColAttributeTest {
                col: 5,
                name: "date_col",
                expected_type: SQL_TYPE_DATE,
                expected_precision: 0,
                expected_scale: 0,
                expected_display_size: 10,
            },
        ];

        for test in &tests {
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

            // Only TIME/TIMESTAMP types have a precision and scale to check
            if test.expected_type == SQL_TYPE_TIME || test.expected_type == SQL_TYPE_TIMESTAMP {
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
                assert_eq!(precision, test.expected_precision);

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
                assert_eq!(scale, test.expected_scale);
            }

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
            assert_eq!(display_size, test.expected_display_size);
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
fn test_sqldescribecol_with_time_timestamp_precision() {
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
            convert_to_sqlchar(
                "SELECT \
                 '12:34:56'::TIME AS time_us, \
                 '2023-01-01 12:34:56'::TIMESTAMP AS timestamp_us, \
                 '2023-01-01 12:34:56.123'::timestamp_ms AS timestamp_ms, \
                 '2023-01-01 12:34:56'::timestamp_s AS timestamp_s"
            )
            .as_mut_ptr(),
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
        assert_eq!(num_cols, 4);

        let tests = [
            TemporalDescribeColTest {
                col: 1,
                name: "time_us",
                expected_type: SQL_TYPE_TIME,
                expected_column_size: 15,
                expected_decimal_digits: 6,
            },
            TemporalDescribeColTest {
                col: 2,
                name: "timestamp_us",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_column_size: 26,
                expected_decimal_digits: 6,
            },
            TemporalDescribeColTest {
                col: 3,
                name: "timestamp_ms",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_column_size: 23,
                expected_decimal_digits: 3,
            },
            TemporalDescribeColTest {
                col: 4,
                name: "timestamp_s",
                expected_type: SQL_TYPE_TIMESTAMP,
                expected_column_size: 19,
                expected_decimal_digits: 0,
            },
        ];

        for test in &tests {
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
            assert_eq!(column_size, test.expected_column_size);
            assert_eq!(decimal_digits, test.expected_decimal_digits);
            assert_eq!(nullable, SQL_NULLABLE_UNKNOWN);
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
