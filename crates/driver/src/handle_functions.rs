//! Validating the handles the application passes and recording diagnostics.

use odbc_defs::*;

use crate::descriptor::OdbcHandleDesc;
use crate::diagnostic::{DiagRecord, OdbcDiagnostic, SqlState};
use crate::handles::{
    AsOdbcHandle, OdbcHandle, OdbcHandleDbc, OdbcHandleEnv, OdbcHandleStmt, OdbcHandleType,
};

/// Adds a diagnostic record to `handle` and returns `ret`. `component` names what failed (e.g. "SQLPrepare"), and
/// `server_name` is the data source, both part of the message.
pub(crate) fn set_diagnostic_record<H: AsOdbcHandle + ?Sized>(
    handle: &mut H,
    ret: SQLRETURN,
    component: &str,
    msg: &str,
    sqlstate: SqlState,
    server_name: &str,
) -> SQLRETURN {
    let mut diag_rec = DiagRecord::new(msg, sqlstate, server_name);
    OdbcDiagnostic::format_diagnostic_message(&mut diag_rec, server_name, component);
    handle.base().odbc_diagnostic.diag_records.push(diag_rec);
    ret
}

/// The handle `handle` points to, of any type; `None` unless it is a live handle of the driver.
///
/// # Safety
/// `handle` must be null or point to readable memory of at least the size of an [`OdbcHandle`].
pub(crate) unsafe fn convert_handle<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandle, SQLRETURN> {
    if handle.is_null() {
        return Err(SQL_INVALID_HANDLE);
    }
    let hdl = handle.cast::<OdbcHandle>();
    // SAFETY: the caller guarantees readable memory.
    if unsafe { OdbcHandle::live_type(hdl) }.is_none() {
        return Err(SQL_INVALID_HANDLE);
    }
    // SAFETY: the magic number and type tag tell a live handle of the driver.
    Ok(unsafe { &mut *hdl })
}

/// `handle` as a pointer, without forming a reference, when it is a live handle of type `handle_type`.
///
/// # Safety
/// As [`convert_handle`]; `T` must be the handle struct of `handle_type`.
pub(crate) unsafe fn typed_handle_ptr<T>(
    handle: SQLHANDLE,
    handle_type: OdbcHandleType,
) -> Result<*mut T, SQLRETURN> {
    if handle.is_null()
        // SAFETY: forwarded from the caller.
        || unsafe { OdbcHandle::live_type(handle.cast()) } != Some(handle_type)
    {
        return Err(SQL_INVALID_HANDLE);
    }
    Ok(handle.cast())
}

/// The handle `handle` points to, when it is a live handle of type `handle_type`.
///
/// # Safety
/// As [`convert_handle`]; `T` must be the handle struct of `handle_type`.
pub(crate) unsafe fn convert_typed<'a, T>(
    handle: SQLHANDLE,
    handle_type: OdbcHandleType,
) -> Result<&'a mut T, SQLRETURN> {
    // SAFETY: forwarded from the caller; a live handle of this type is a T, which starts with its OdbcHandle.
    Ok(unsafe { &mut *typed_handle_ptr::<T>(handle, handle_type)? })
}

/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_environment<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleEnv, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    unsafe { convert_typed(handle, OdbcHandleType::Env) }
}

/// A connection handle, before it is connected.
///
/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_dbc_before_connection<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleDbc, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    unsafe { convert_typed(handle, OdbcHandleType::Dbc) }
}

/// A connected connection handle, whose diagnostics are cleared as every ODBC function call must.
///
/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_connection<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleDbc, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    let dbc = unsafe { convert_dbc_before_connection(handle)? };
    if dbc.conn.is_none() {
        return Err(set_diagnostic_record(
            dbc,
            SQL_ERROR,
            "dbc",
            "No database connection found",
            SqlState::ST_08003,
            "",
        ));
    }
    dbc.base.odbc_diagnostic.clean();
    Ok(dbc)
}

/// A statement handle of a connected connection, whose diagnostics are cleared as every ODBC function call must.
///
/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_hstmt<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleStmt, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    let hstmt: &mut OdbcHandleStmt = unsafe { convert_typed(handle, OdbcHandleType::Stmt)? };
    if hstmt.dbc.is_null() || hstmt.dbc().conn.is_none() {
        return Err(set_diagnostic_record(
            hstmt,
            SQL_ERROR,
            "dbc",
            "No database connection found",
            SqlState::ST_08003,
            "",
        ));
    }
    hstmt.base.odbc_diagnostic.clean();
    Ok(hstmt)
}

/// A statement handle with a prepared statement.
///
/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_hstmt_prepared<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleStmt, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    let hstmt = unsafe { convert_hstmt(handle)? };
    let Some(stmt) = &hstmt.stmt else {
        return Err(set_diagnostic_record(
            hstmt,
            SQL_ERROR,
            "stmt",
            "No statement found",
            SqlState::ST_HY000,
            "",
        ));
    };
    if stmt.has_error() {
        let error = stmt.error.clone();
        return Err(hstmt.set_diag(SQL_ERROR, "stmt", &error, SqlState::ST_HY000));
    }
    Ok(hstmt)
}

/// A statement handle with a result.
///
/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_hstmt_result<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleStmt, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    let hstmt = unsafe { convert_hstmt(handle)? };
    if !hstmt.result_error.is_empty() {
        let error = hstmt.result_error.clone();
        return Err(hstmt.set_diag(SQL_ERROR, "stmt", &error, SqlState::ST_HY000));
    }
    if !hstmt.has_result {
        return Err(hstmt.set_diag(SQL_ERROR, "stmt", "No result set found", SqlState::ST_HY000));
    }
    Ok(hstmt)
}

/// # Safety
/// As [`convert_handle`].
pub(crate) unsafe fn convert_descriptor<'a>(
    handle: SQLHANDLE,
) -> Result<&'a mut OdbcHandleDesc, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    unsafe { convert_typed(handle, OdbcHandleType::Desc) }
}

/// Evaluates to the converted handle, or returns the conversion's return code from the entry point.
macro_rules! try_handle {
    ($conversion:expr) => {
        match $conversion {
            Ok(handle) => handle,
            Err(ret) => return ret,
        }
    };
}
pub(crate) use try_handle;
