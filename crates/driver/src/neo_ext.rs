//! Where the driver keeps duckdb-neo objects longer than neo's lifetimes allow.
//!
//! A statement handle (HSTMT) keeps its parsed statement and its prepared statement from one call to the next. A
//! parsed statement is owned (`Statement<'static>`, see [`parse`]), but a prepared statement borrows the connection
//! (`PreparedStatement<'conn>`), which lives in the connection handle (HDBC); neo has no owned prepared statement. The
//! statement functions also need the connection while they change the statement handle that leads to it. The
//! connection is boxed in its HDBC, so its address is stable, and [`detach_connection`] extends a borrow of it.
//! The result that is streamed borrows it too (see [`crate::connection_state::OpenResult`]).
//! Invariant: nothing made from a detached connection outlives the `Box<Connection>`, which
//! [`crate::handles::OdbcHandleDbc::close_connection`] guarantees by dropping the open result and the prepared
//! statements of all its statements first (SQLDisconnect, freeing the HDBC, failed connections).

use duckdb_neo::{
    connection::Connection,
    statement::{PreparedStatement, Statement},
};

use crate::common::OdbcResult;

/// The statements of `query`, parsed before any of them runs.
pub(crate) fn parse(conn: &Connection, query: &str) -> OdbcResult<Vec<Statement<'static>>> {
    let mut statements = Vec::new();
    for statement in conn.parse(query)? {
        statements.push(statement?);
    }
    Ok(statements)
}

/// `statement` prepared for repeated execution on `conn`, kept in the statement handle.
///
/// # Safety
/// As [`detach_connection`]: the prepared statement must be dropped before `conn` is.
pub(crate) unsafe fn prepare(
    statement: &Statement<'static>,
    conn: &Connection,
) -> duckdb_neo::Result<PreparedStatement<'static>> {
    // SAFETY: forwarded from the caller.
    statement.prepare(unsafe { detach_connection(conn) }, false)
}

/// The connection of an HDBC, not bound to the borrow it comes from.
///
/// # Safety
/// `conn` must be the boxed connection of an HDBC, and neither the reference nor anything made from it may be used
/// after the connection is closed (see the module docs).
pub(crate) unsafe fn detach_connection<'a>(conn: &Connection) -> &'a Connection {
    // SAFETY: guaranteed by the caller.
    unsafe { &*(conn as *const Connection) }
}
