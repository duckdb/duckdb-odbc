//! Checks of the settings and database of a connection.
//!
//! The helpers are safe functions: they only pass handles on to the driver, which validates them.

// Handles are opaque to the helpers, which never dereference them.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use odbc_defs::*;

use crate::common::{alloc_statement, close_cursor, data_check, exec_sql};
use crate::driver::*;
use crate::execute_and_check;

/// Asserts that `current_setting(setting)` on a new statement of `dbc` is `expected_content`, lower-cased.
#[track_caller]
pub fn check_config(dbc: SQLHANDLE, setting: &str, expected_content: &str) {
    check_first_value(
        dbc,
        &format!("select current_setting('{setting}')"),
        &expected_content.to_lowercase(),
    );
}

/// Asserts that `dbc` is connected to `storage_version.db`: its `string_values` table starts with `hello world`.
#[track_caller]
pub fn check_database(dbc: SQLHANDLE) {
    check_first_value(dbc, "FROM string_values", "hello world");
}

#[track_caller]
fn check_first_value(dbc: SQLHANDLE, query: &str, expected: &str) {
    let hstmt = alloc_statement(dbc);
    exec_sql(hstmt, query);
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, expected);
    close_cursor(hstmt);
}
