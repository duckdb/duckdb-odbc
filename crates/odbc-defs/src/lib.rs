//! Hand-written ODBC definitions: the subset of `sqltypes.h`, `sql.h`, `sqlext.h`, `sqlucode.h` and `odbcinst.h`
//! the DuckDB ODBC driver and its tests use. Values follow unixODBC 2.3 and the Microsoft headers for ODBC 3.8.
//!
//! Each header is a module; everything but [`odbcinst`] is re-exported at the crate root.
//!
//! # Conventions
//!
//! - Only type aliases, `#[repr(C)]` structs and plain integer constants: no Rust enums, since a driver manager
//!   or application can pass any value.
//! - 64-bit and Windows differences follow the headers: `SQLLEN`/`SQLULEN` are `isize`/`usize`, `SQLSETPOSIROW`
//!   is `SQLULEN` on 64-bit targets, `SQLWCHAR` is `u16`, `SQL_C_BOOKMARK` and `SQL_SPEC_MINOR` depend on the
//!   target.
//! - ODBC functions use the `SQL_API` calling convention, which is `extern "system"` in Rust (`__stdcall` on
//!   32-bit Windows, the C convention elsewhere).
//! - Each constant has the type of the ODBC parameter or field it is predominantly passed as, so most calls need
//!   no cast:
//!   - return codes: `SQLRETURN`;
//!   - handle types, SQL types (`SQL_CHAR`, `SQL_TYPE_DATE`, `SQL_INTERVAL_*`, …), C types (`SQL_C_*`),
//!     datetime interval codes (`SQL_CODE_*`), descriptor fields (`SQL_DESC_*`), diagnostic fields, fetch
//!     orientations, parameter types (`SQL_PARAM_INPUT`, …), `SQL_COMMIT`/`SQL_ROLLBACK`, `SQL_TRUE`/`SQL_FALSE`,
//!     nullability and searchability values: `SQLSMALLINT`;
//!   - info types (`SQLGetInfo`), function ids (`SQL_API_*`), `SQLFreeStmt` options, `SQLDriverConnect`
//!     completions, `SQLSetPos`/`SQLSpecialColumns`/`SQLStatistics` arguments, `SQLColAttributes` fields
//!     (`SQL_COLUMN_*`), row and parameter status values, and the `SQLUSMALLINT` info values (`SQL_CB_*`,
//!     `SQL_IC_*`, …): `SQLUSMALLINT`;
//!   - attributes (`SQL_ATTR_*`), `SQLINTEGER` string-length markers (`SQL_NTS`, `SQL_IS_POINTER`, …), diagnostic
//!     dynamic function codes and `SQL_NO_COLUMN_NUMBER`: `SQLINTEGER`;
//!   - info bitmasks (`SQL_CVT_*`, `SQL_FN_*`, `SQL_OJ_*`, …) and the 32-bit attribute values passed through
//!     `SQLPOINTER` (`SQL_OV_*`, `SQL_AUTOCOMMIT_*`, `SQL_MODE_*`, `SQL_TXN_*`, `SQL_CP_*`, …): `SQLUINTEGER`;
//!   - statement attribute values the spec defines as `SQLULEN` (`SQL_CURSOR_*`, `SQL_CONCUR_*`, `SQL_RD_*`,
//!     `SQL_UB_*`, `SQL_BIND_BY_COLUMN`, `SQL_SCROLLABLE`, `SQL_INSENSITIVE`, …): `SQLULEN`;
//!   - length/indicator values (`SQL_NULL_DATA`, `SQL_NO_TOTAL`, `SQL_DATA_AT_EXEC`, `SQL_DEFAULT_PARAM`, …) and
//!     `SQL_NO_ROW_NUMBER`: `SQLLEN`;
//!   - buffer and array sizes (`SQL_MAX_NUMERIC_LEN`, `SQL_MAX_MESSAGE_LENGTH`, `SQL_SQLSTATE_SIZE`,
//!     `SQL_API_ODBC3_ALL_FUNCTIONS_SIZE`, `SQL_MAX_DSN_LENGTH`): `usize`;
//!   - `SQL_IS_YEAR`, …: `SQLINTERVAL`; null handles: the handle type; `SQL_ALL_CATALOGS`, …: `&str`.
//!
//!   Where a value is passed as another type, cast it (`SQL_NTS as SQLSMALLINT` for `SQLSMALLINT` lengths).
//! - `SQL_SUCCEEDED` and `SQL_LEN_DATA_AT_EXEC` are `const fn`s.

#![no_std]
#![allow(non_camel_case_types, non_snake_case)]

pub mod odbcinst;
pub mod sql;
pub mod sqlext;
pub mod sqltypes;
pub mod sqlucode;

pub use sql::*;
pub use sqlext::*;
pub use sqltypes::*;
pub use sqlucode::*;
