//! The DuckDB ODBC driver.
//!
//! `api` holds the exported `SQL*` entry points; they run through `entry::guarded_on` so no panic crosses the FFI
//! boundary. The other modules implement them: the handles, diagnostics, connecting, statements, fetching and
//! descriptors.

mod api;
mod api_info;
mod common;
mod connect;
mod connection_state;
mod descriptor;
mod diagnostic;
mod driver;
mod entry;
mod file_io;
mod handle_functions;
mod handles;
mod neo_ext;
mod odbc_fetch;
mod odbc_interval;
mod odbc_utils;
mod parameter_descriptor;
mod row_descriptor;
mod sha256;
mod statement_functions;
mod widechar;
