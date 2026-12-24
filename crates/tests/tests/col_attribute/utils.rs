//! Shared helpers of the `SQLColAttribute` tests.

use std::collections::BTreeMap;
use std::ptr::null_mut;

use duckdb_odbc_tests::*;

/// Initial value of the numeric attribute out-parameter, so a value the driver does not write cannot match.
pub const NOT_WRITTEN: SQLLEN = SQLLEN::MIN;

/// The expected value of a column attribute: numeric or character.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedResult {
    Integer(SQLLEN),
    String(String),
}

impl ExpectedResult {
    pub fn int(n: impl IntoSqlLen) -> Self {
        Self::Integer(n.into_sqllen())
    }

    pub fn string(s: &str) -> Self {
        Self::String(s.to_string())
    }
}

/// The integer types of the ODBC constants that are expected as numeric attributes.
pub trait IntoSqlLen {
    fn into_sqllen(self) -> SQLLEN;
}

impl IntoSqlLen for SQLSMALLINT {
    fn into_sqllen(self) -> SQLLEN {
        self as SQLLEN
    }
}

impl IntoSqlLen for SQLINTEGER {
    fn into_sqllen(self) -> SQLLEN {
        self as SQLLEN
    }
}

impl IntoSqlLen for SQLLEN {
    fn into_sqllen(self) -> SQLLEN {
        self
    }
}

/// Gets character attribute `field_identifier` of column 1 and compares it to `expected`.
#[track_caller]
pub fn check_string(handle: SQLHANDLE, expected: &str, field_identifier: SQLSMALLINT) {
    let mut buffer = [0 as SQLCHAR; 64];
    unsafe {
        execute_and_check!(
            "SQLColAttribute",
            null_mut(),
            SQLColAttribute,
            handle,
            1,
            field_identifier as SQLUSMALLINT,
            buffer.as_mut_ptr().cast(),
            size_of_val(&buffer) as SQLSMALLINT,
            null_mut(),
            null_mut()
        );
    }
    assert_eq!(convert_to_string(&buffer), expected);
}

/// Gets numeric attribute `field_identifier` of column 1 and compares it to `expected`.
#[track_caller]
pub fn check_integer(handle: SQLHANDLE, expected: SQLLEN, field_identifier: SQLSMALLINT) {
    let mut number: SQLLEN = NOT_WRITTEN;
    unsafe {
        execute_and_check!(
            "SQLColAttribute",
            null_mut(),
            SQLColAttribute,
            handle,
            1,
            field_identifier as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut number
        );
    }
    assert_eq!(number, expected);
}

/// Asserts that `SQLColAttribute` of column 1 and `field_identifier` returns `SQL_ERROR`.
#[track_caller]
pub fn expect_error(handle: SQLHANDLE, field_identifier: SQLSMALLINT) {
    let ret = unsafe {
        SQLColAttribute(
            handle,
            1,
            field_identifier as SQLUSMALLINT,
            null_mut(),
            size_of::<*mut SQLCHAR>() as SQLSMALLINT,
            null_mut(),
            null_mut(),
        )
    };
    assert_eq!(ret, SQL_ERROR);
}

/// Checks `SQL_DESC_AUTO_UNIQUE_VALUE` and every attribute in `expected` of column 1, in field identifier order.
#[track_caller]
pub fn test_all_fields(hstmt: SQLHSTMT, expected: &BTreeMap<SQLSMALLINT, ExpectedResult>) {
    let mut n: SQLLEN = NOT_WRITTEN;
    let ret = unsafe {
        SQLColAttribute(
            hstmt,
            1,
            SQL_DESC_AUTO_UNIQUE_VALUE as SQLUSMALLINT,
            null_mut(),
            0,
            null_mut(),
            &mut n,
        )
    };
    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
    assert_eq!(n, SQL_FALSE as SQLLEN);

    for (&field_identifier, expected_result) in expected {
        match expected_result {
            ExpectedResult::Integer(expected_n) => {
                if *expected_n == SQL_NO_TOTAL
                    && (field_identifier == SQL_COLUMN_SCALE as SQLSMALLINT
                        || field_identifier == SQL_DESC_SCALE)
                {
                    // SQL_NO_TOTAL comes with SQL_SUCCESS_WITH_INFO
                    n = NOT_WRITTEN;
                    let ret = unsafe {
                        SQLColAttribute(
                            hstmt,
                            1,
                            field_identifier as SQLUSMALLINT,
                            null_mut(),
                            0,
                            null_mut(),
                            &mut n,
                        )
                    };
                    assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
                    assert_eq!(n, SQL_NO_TOTAL);
                    continue;
                }
                check_integer(hstmt, *expected_n, field_identifier);
            }
            ExpectedResult::String(expected_s) => check_string(hstmt, expected_s, field_identifier),
        }
    }
}
