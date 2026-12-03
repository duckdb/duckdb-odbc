use std::ptr::null_mut;

use duckdb_odbc_tests::*;

use crate::utils::*;

struct IntegerTest {
    col: SQLUSMALLINT,
    name: &'static str,
    expected_type: SQLSMALLINT,
    expected_display_size: SQLLEN,
    is_unsigned: bool,
}

struct UnsignedIntegerTest {
    col: SQLUSMALLINT,
    name: &'static str,
    expected_type: SQLSMALLINT,
    // The precision for integer types
    expected_column_size: SQLULEN,
}

#[test]
fn test_sqlcolattribute_with_unsigned_integer_types_display_sizes() {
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

        // Test various unsigned integer types
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT \
                 255::UTINYINT AS utinyint_col, \
                 65535::USMALLINT AS usmallint_col, \
                 4294967295::UINTEGER AS uinteger_col, \
                 18446744073709551615::UBIGINT AS ubigint_col, \
                 127::TINYINT AS tinyint_col, \
                 32767::SMALLINT AS smallint_col, \
                 2147483647::INTEGER AS integer_col, \
                 9223372036854775807::BIGINT AS bigint_col"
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
        assert_eq!(num_cols, 8);

        let tests = [
            IntegerTest {
                col: 1,
                name: "utinyint_col",
                expected_type: SQL_TINYINT,
                expected_display_size: 3,
                is_unsigned: true,
            },
            IntegerTest {
                col: 2,
                name: "usmallint_col",
                expected_type: SQL_SMALLINT,
                expected_display_size: 5,
                is_unsigned: true,
            },
            IntegerTest {
                col: 3,
                name: "uinteger_col",
                expected_type: SQL_INTEGER,
                expected_display_size: 10,
                is_unsigned: true,
            },
            IntegerTest {
                col: 4,
                name: "ubigint_col",
                expected_type: SQL_BIGINT,
                expected_display_size: 20,
                is_unsigned: true,
            },
            IntegerTest {
                col: 5,
                name: "tinyint_col",
                expected_type: SQL_TINYINT,
                expected_display_size: 4,
                is_unsigned: false,
            },
            IntegerTest {
                col: 6,
                name: "smallint_col",
                expected_type: SQL_SMALLINT,
                expected_display_size: 6,
                is_unsigned: false,
            },
            IntegerTest {
                col: 7,
                name: "integer_col",
                expected_type: SQL_INTEGER,
                expected_display_size: 11,
                is_unsigned: false,
            },
            IntegerTest {
                col: 8,
                name: "bigint_col",
                expected_type: SQL_BIGINT,
                expected_display_size: 20,
                is_unsigned: false,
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

            let mut unsigned_attr: SQLLEN = NOT_WRITTEN;
            execute_and_check!(
                "SQLColAttribute (UNSIGNED)",
                hstmt,
                SQLColAttribute,
                hstmt,
                test.col,
                SQL_DESC_UNSIGNED as SQLUSMALLINT,
                null_mut(),
                0,
                null_mut(),
                &mut unsigned_attr
            );
            if test.is_unsigned {
                assert_eq!(unsigned_attr, SQL_TRUE as SQLLEN);
            } else {
                assert_eq!(unsigned_attr, SQL_FALSE as SQLLEN);
            }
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
fn test_sqldescribecol_with_unsigned_integer_types_display_sizes() {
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

        // Test various unsigned integer types
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT \
                 255::UTINYINT AS utinyint_col, \
                 65535::USMALLINT AS usmallint_col, \
                 4294967295::UINTEGER AS uinteger_col, \
                 18446744073709551615::UBIGINT AS ubigint_col"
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
            UnsignedIntegerTest {
                col: 1,
                name: "utinyint_col",
                expected_type: SQL_TINYINT,
                expected_column_size: 3,
            },
            UnsignedIntegerTest {
                col: 2,
                name: "usmallint_col",
                expected_type: SQL_SMALLINT,
                expected_column_size: 5,
            },
            UnsignedIntegerTest {
                col: 3,
                name: "uinteger_col",
                expected_type: SQL_INTEGER,
                expected_column_size: 10,
            },
            UnsignedIntegerTest {
                col: 4,
                name: "ubigint_col",
                expected_type: SQL_BIGINT,
                expected_column_size: 20,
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
            // Integer types have no decimal digits
            assert_eq!(decimal_digits, 0);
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
