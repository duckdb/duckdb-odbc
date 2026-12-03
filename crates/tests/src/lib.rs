//! Integration tests of the DuckDB ODBC driver. The harness in `src/` loads a driver build and offers the helpers
//! the tests in `tests/` share.
//!
//! # Running
//!
//! The harness loads the driver at run time (see [`driver_path`]) and calls it directly, without a driver manager.
//! `$DUCKDB_ODBC_DRIVER` selects the library, so the suite runs against any build of the driver. Build the driver
//! first (a relative `$CARGO_TARGET_DIR` is relative to `crates/tests`); `cargo test` of this package alone does not:
//!
//! ```text
//! cargo build -p duckdb_odbc && cargo test -p duckdb_odbc_tests
//! # the same tests against another build of the driver
//! DUCKDB_ODBC_DRIVER=/path/to/libduckdb_odbc.so cargo test -p duckdb_odbc_tests
//! # one file, one test
//! cargo test -p duckdb_odbc_tests --test test_connect test_worker_threads
//! ```
//!
//! # Writing a test
//!
//! `use duckdb_odbc_tests::*;` brings in the ODBC definitions ([`odbc_defs`]), every `SQL*` function of the driver
//! with its ODBC signature, the helpers and [`execute_and_check!`]. Each scenario is its own `#[test]`, with setup
//! shared by several tests in a function. The `SQL*` functions are `unsafe`, so test bodies run in an `unsafe` block:
//!
//! ```no_run
//! use duckdb_odbc_tests::*;
//! use std::ptr::null_mut;
//!
//! fn test_cte() {
//!     let (env, dbc) = connect_to_database();
//!     let mut hstmt: SQLHSTMT = null_mut();
//!     unsafe {
//!         execute_and_check!("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &mut hstmt);
//!         execute_and_check!(
//!             "SQLExecDirect",
//!             hstmt,
//!             SQLExecDirect,
//!             hstmt,
//!             convert_to_sqlchar("SELECT 42").as_mut_ptr(),
//!             SQL_NTS
//!         );
//!         execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
//!         data_check(hstmt, 1, "42");
//!         let mut num_cols: SQLSMALLINT = 0;
//!         assert_eq!(SQLNumResultCols(hstmt, &mut num_cols), SQL_SUCCESS);
//!         execute_and_check!("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
//!     }
//!     disconnect_from_database(env, dbc);
//! }
//! ```
//!
//! The main helpers:
//!
//! - [`odbc_check`] and [`execute_and_check!`] assert that a call succeeded, printing its diagnostics otherwise.
//! - [`access_diagnostic`] and [`access_diagnostic_wide`] read the diagnostic records of a handle.
//! - [`data_check`], [`data_check_wide`] and [`metadata_check`] check a column of the current row or result.
//! - [`connect_to_database`] (DSN `DuckDB`) and [`driver_connect_to_database`] (a connection string) return
//!   `(env, dbc)`, which [`disconnect_from_database`] releases.
//! - [`exec_sql`] runs a statement, [`initialize_database`] creates the shared test tables.
//! - [`convert_to_sqlchar`], [`convert_to_sqlwchar_nts`], [`convert_to_string`] and [`convert_to_sqlpointer`]
//!   convert between Rust strings and ODBC buffers and pointers.
//! - [`get_tester_directory`], [`TempDirectory`], [`write_string_to_file`] and [`UserOdbcIni`] provide databases,
//!   scratch files and DSN entries (see the parallel safety rules below).
//!
//! ODBC details: null handles are `null_mut()` or `SQL_NULL_HANDLE`/`SQL_NULL_HSTMT`/…; `SQL_NTS` is a
//! `SQLINTEGER`, so pass `SQL_NTS as SQLSMALLINT` for `SQLSMALLINT` lengths; a buffer size is
//! `size_of_val(&buf) as SQLSMALLINT` (or `SQLLEN`, …); C buffers are arrays like `[0 as SQLCHAR; 256]`;
//! `&mut value` coerces to the `*mut` out-parameter, `buf.as_mut_ptr().cast()` to a `SQLPOINTER`.
//! Under cargo the working directory is `crates/tests`, not the repository root (see [`workspace_dir`]).
//! Tests of driver internals are unit tests in the driver crate instead.
//!
//! # Parallel safety
//!
//! Each file in `tests/` is a separate test process; cargo runs them one after another, but the tests of one file
//! run in parallel threads. Other cargo invocations (other worktrees) may run at the same time. So:
//!
//! - Never create files in the working directory or the repository. Scratch files and file databases go in a
//!   [`TempDirectory`] per test: `format!("Database={}/test.db", tmpdir.path)` instead of
//!   `Database=test.db`. In-memory databases are already private to their connection.
//! - [`get_tester_directory`] returns a copy of `test/sql/storage_version/storage_version.db` private to the
//!   process, so it may be opened read-write. Connections to the same file share one database, and the driver
//!   rejects a second connection with different settings while the first is open: tests of one file that open it
//!   with different settings must not overlap (keep them in one test or take [`serial()`]).
//! - The user `odbc.ini` is a per-process copy (unix): when the driver is loaded the harness points `$ODBCINI` at
//!   a copy of `$ODBCINI` or `~/.odbc.ini`, so [`UserOdbcIni`] never changes the real file nor other processes.
//! - Process-global state (the user `odbc.ini`, environment variables, the working directory) is changed only
//!   while holding [`serial()`], and every test of the same file that depends on that state takes it too (for
//!   example all tests that connect with `DSN=DuckDB` in a file that uses [`UserOdbcIni`]). [`UserOdbcIni`] holds
//!   it while alive; the lock is reentrant. `std::env::set_var` is `unsafe` because DuckDB reads the environment
//!   from its own threads: only call it in a file whose tests all take [`serial()`].
//! - Run a new test file several times to check it is not flaky.
//!
//! [`get_tester_directory`] copies and the `odbc.ini` copy live in a per-process temp directory removed at exit.

pub mod common;
pub mod connect_helpers;
pub mod driver;
pub mod serial;
pub mod temp_directory;

pub use common::*;
pub use connect_helpers::*;
pub use driver::*;
pub use odbc_defs;
pub use odbc_defs::*;
pub use serial::*;
pub use temp_directory::TempDirectory;
