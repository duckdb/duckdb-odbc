#[path = "col_attribute/char_query.rs"]
mod char_query;
#[path = "col_attribute/decimal_query.rs"]
mod decimal_query;
#[path = "col_attribute/int_query.rs"]
mod int_query;
#[path = "col_attribute/interval_query.rs"]
mod interval_query;
#[path = "col_attribute/temporal_query.rs"]
mod temporal_query;
#[path = "col_attribute/unsigned_int_query.rs"]
mod unsigned_int_query;
#[path = "col_attribute/utils.rs"]
mod utils;
#[path = "col_attribute/uuid_query.rs"]
mod uuid_query;

use std::ptr::null_mut;

use duckdb_odbc_tests::*;

use utils::*;

fn utf16_length(buffer: &[SQLWCHAR]) -> usize {
    buffer
        .iter()
        .position(|unit| *unit == 0)
        .unwrap_or(buffer.len())
}

#[test]
fn test_general_sqlcolattribute_descriptor_information_for_a_column() {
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

        // Get column attributes of a simple query
        execute_and_check!(
            "SQLExectDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "SELECT \
                 '1'::int AS intcol, \
                 'foobar'::text AS textcol, \
                 'varchar string'::varchar as varcharcol, \
                 ''::varchar as empty_varchar_col, \
                 'varchar-5-col'::varchar(5) as varchar5col, \
                 gen_random_uuid() as uuidcol, \
                 '5 days'::interval day to second"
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
        assert_eq!(num_cols, 7);

        // The label, name and base column name of each column, and their length
        let expected_names: [(&str, SQLSMALLINT); 7] = [
            ("intcol", 6),
            ("textcol", 7),
            ("varcharcol", 10),
            ("empty_varchar_col", 17),
            ("varchar5col", 11),
            ("uuidcol", 7),
            ("CAST('5 days' AS INTERVAL)", 26),
        ];
        let expected_type_names = [
            "INT32", "VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "INTERVAL",
        ];

        for i in 1..=num_cols as SQLUSMALLINT {
            let mut buffer = [0 as SQLCHAR; 64];

            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_LABEL as SQLUSMALLINT,
                buffer.as_mut_ptr().cast(),
                size_of_val(&buffer) as SQLSMALLINT,
                null_mut(),
                null_mut()
            );

            let mut col_label_size: SQLSMALLINT = -1;
            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_LABEL as SQLUSMALLINT,
                null_mut(),
                0,
                &mut col_label_size,
                null_mut()
            );

            let mut col_name = [0 as SQLCHAR; 64];
            let mut base_col_name = [0 as SQLCHAR; 64];
            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_NAME as SQLUSMALLINT,
                col_name.as_mut_ptr().cast(),
                size_of_val(&col_name) as SQLSMALLINT,
                null_mut(),
                null_mut()
            );
            let mut col_name_size: SQLSMALLINT = -1;
            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_NAME as SQLUSMALLINT,
                null_mut(),
                0,
                &mut col_name_size,
                null_mut()
            );

            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_BASE_COLUMN_NAME as SQLUSMALLINT,
                base_col_name.as_mut_ptr().cast(),
                size_of_val(&base_col_name) as SQLSMALLINT,
                null_mut(),
                null_mut()
            );
            let mut base_col_name_size: SQLSMALLINT = -1;
            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_BASE_COLUMN_NAME as SQLUSMALLINT,
                null_mut(),
                0,
                &mut base_col_name_size,
                null_mut()
            );

            let mut col_name_utf16 = vec![0 as SQLWCHAR; 64];
            let mut col_name_utf16_len_bytes: SQLSMALLINT = 0;
            execute_and_check!(
                "SQLColAttributeW",
                hstmt,
                SQLColAttributeW,
                hstmt,
                i,
                SQL_DESC_NAME as SQLUSMALLINT,
                col_name_utf16.as_mut_ptr().cast(),
                (col_name_utf16.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut col_name_utf16_len_bytes,
                null_mut()
            );
            let utf16_len_calculated = utf16_length(&col_name_utf16);
            assert_eq!(
                col_name_utf16_len_bytes as usize,
                utf16_len_calculated * size_of::<SQLWCHAR>()
            );
            let col_name_utf8 = convert_to_string(&col_name_utf16);
            assert_eq!(col_name_utf8, convert_to_string(&col_name));

            let (expected_name, expected_size) = expected_names[i as usize - 1];
            assert_eq!(convert_to_string(&buffer), expected_name);
            assert_eq!(convert_to_string(&col_name), expected_name);
            assert_eq!(convert_to_string(&base_col_name), expected_name);
            assert_eq!(col_label_size, expected_size);
            assert_eq!(col_name_size, expected_size);
            assert_eq!(base_col_name_size, expected_size);

            // check_integer always reads column 1, not column i
            check_integer(hstmt, 0, SQL_DESC_OCTET_LENGTH);

            execute_and_check!(
                "SQLColAttribute",
                hstmt,
                SQLColAttribute,
                hstmt,
                i,
                SQL_DESC_TYPE_NAME as SQLUSMALLINT,
                buffer.as_mut_ptr().cast(),
                size_of_val(&buffer) as SQLSMALLINT,
                null_mut(),
                null_mut()
            );
            assert_eq!(
                convert_to_string(&buffer),
                expected_type_names[i as usize - 1]
            );
        }

        // SQLColAttribute should fail if the column number is out of bounds
        let ret = SQLColAttribute(
            hstmt,
            8,
            SQL_DESC_TYPE_NAME as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            null_mut(),
        );
        assert_eq!(ret, SQL_ERROR);

        // The base table name of a statement that is not a SELECT is an error
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("CREATE TABLE test (a INTEGER, b INTEGER)").as_mut_ptr(),
            SQL_NTS
        );
        expect_error(hstmt, SQL_DESC_BASE_TABLE_NAME);

        // SQLColAttribute on a prepared statement succeeds, but the value is undefined
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("create table colattrfoo(col1 int, col2 varchar(20))").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("select * From colattrfoo").as_mut_ptr(),
            SQL_NTS
        );

        let mut fixed_prec_scale: SQLLEN = NOT_WRITTEN;
        execute_and_check!(
            "SQLColAttribute",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_FIXED_PREC_SCALE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut fixed_prec_scale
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
fn test_sqlcolattribute_with_unicode_column_name() {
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

        let hello_bg_utf8: Vec<SQLCHAR> = vec![
            0xd0, 0x97, 0xd0, 0xb4, 0xd1, 0x80, 0xd0, 0xb0, 0xd0, 0xb2, 0xd0, 0xb5, 0xd0, 0xb9,
            0xd1, 0x82, 0xd0, 0xb5,
        ];
        let hello_bg_utf8_str = String::from_utf8(hello_bg_utf8).unwrap();

        execute_and_check!(
            "SQLExectDirectW",
            hstmt,
            SQLExecDirectW,
            hstmt,
            convert_to_sqlwchar_nts(&format!("SELECT 42 as \"{hello_bg_utf8_str}\"")).as_mut_ptr(),
            SQL_NTS
        );

        // Check column name UTF-16
        let mut col_name_utf16 = vec![0 as SQLWCHAR; 64];
        let mut col_name_utf16_len_bytes: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLColAttributeW",
            hstmt,
            SQLColAttributeW,
            hstmt,
            1,
            SQL_DESC_NAME as SQLUSMALLINT,
            col_name_utf16.as_mut_ptr().cast(),
            (col_name_utf16.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
            &mut col_name_utf16_len_bytes,
            null_mut()
        );
        let utf16_len_calculated = utf16_length(&col_name_utf16);
        assert_eq!(
            col_name_utf16_len_bytes as usize,
            utf16_len_calculated * size_of::<SQLWCHAR>()
        );
        let col_name_utf8_converted = convert_to_string(&col_name_utf16);
        assert_eq!(col_name_utf8_converted, hello_bg_utf8_str);

        // Check column name UTF-8
        let mut col_name_utf8 = vec![0 as SQLCHAR; 64];
        let mut col_name_utf8_len_bytes: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLColAttribute",
            hstmt,
            SQLColAttribute,
            hstmt,
            1,
            SQL_DESC_NAME as SQLUSMALLINT,
            col_name_utf8.as_mut_ptr().cast(),
            col_name_utf8.len() as SQLSMALLINT,
            &mut col_name_utf8_len_bytes,
            null_mut()
        );
        let utf8_len_calculated = col_name_utf8
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(col_name_utf8.len());
        assert_eq!(col_name_utf8_len_bytes as usize, utf8_len_calculated);
        let col_name_utf8_str = String::from_utf8_lossy(&col_name_utf8[..utf8_len_calculated]);
        assert_eq!(col_name_utf8_str, hello_bg_utf8_str);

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
