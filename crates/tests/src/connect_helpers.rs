//! Checks of the settings and database of a connection.
//!
//! The helpers are safe functions: they only pass handles on to the driver, which validates them.

// Handles are opaque to the helpers, which never dereference them.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::ptr::null_mut;

use odbc_defs::*;

use crate::common::{convert_to_sqlchar, data_check};
use crate::driver::*;
use crate::execute_and_check;

/// Asserts that `current_setting(setting)` on a new statement of `dbc` is `expected_content`, lower-cased.
#[track_caller]
pub fn check_config(dbc: SQLHANDLE, setting: &str, expected_content: &str) {
    let mut hstmt: SQLHSTMT = null_mut();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        let query = format!("select current_setting('{setting}')");
        execute_and_check!(
            format!("SQLExecDirect ({query})"),
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(&query).as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, &expected_content.to_lowercase());

        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
}

/// Asserts that `dbc` is connected to `storage_version.db`: its `string_values` table starts with `hello world`.
#[track_caller]
pub fn check_database(dbc: SQLHANDLE) {
    let mut hstmt: SQLHSTMT = null_mut();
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
            "SQLExecDirect (FROM string_values)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("FROM string_values").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        data_check(hstmt, 1, "hello world");

        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
}
