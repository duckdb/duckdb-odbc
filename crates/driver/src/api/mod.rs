//! The exported ODBC entry points, grouped by what they work on: handles, connections, attributes, statements,
//! parameters, results, descriptors, diagnostics, information and the catalog.

mod attribute;
mod binding;
mod column_info;
mod connection;
mod cursor;
mod descriptor;
mod diagnostic;
mod empty_stubs;
mod handle;
mod info;
mod metadata;
mod parameter;
mod result;
mod statement;
mod transaction;
