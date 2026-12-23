//! Freeing handles.

use odbc_defs::*;

use crate::descriptor::OdbcHandleDesc;
use crate::diagnostic::SqlState;
use crate::handle_functions::{convert_typed, set_diagnostic_record, try_handle};
use crate::handles::{OdbcHandleDbc, OdbcHandleEnv, OdbcHandleStmt, OdbcHandleType};

/// SQLFreeHandle.
///
/// # Safety
/// `handle` must be null or point to readable memory of at least the size of a handle header.
pub(crate) unsafe fn free_handle(handle_type: SQLSMALLINT, handle: SQLHANDLE) -> SQLRETURN {
    // SAFETY: the handle is validated before it is freed; each was allocated as a Box of its type.
    unsafe {
        match handle_type {
            SQL_HANDLE_DBC => {
                let dbc = try_handle!(convert_typed::<OdbcHandleDbc>(handle, OdbcHandleType::Dbc));
                drop(Box::from_raw(dbc as *mut OdbcHandleDbc));
            }
            SQL_HANDLE_DESC => {
                let desc: *mut OdbcHandleDesc = try_handle!(convert_typed::<OdbcHandleDesc>(
                    handle,
                    OdbcHandleType::Desc
                ));
                if !(*desc).dbc.is_null() {
                    let dbc = &mut *(*desc).dbc;
                    // an implicit descriptor belongs to its statement, which frees it
                    if !dbc.is_explicit_descriptor(desc) {
                        return set_diagnostic_record(
                            &mut *desc,
                            SQL_ERROR,
                            "SQLFreeHandle",
                            "Invalid use of an automatically allocated descriptor handle",
                            SqlState::ST_HY017,
                            "",
                        );
                    }
                    dbc.reset_stmt_descriptors(desc);
                    dbc.erase_desc_ref(desc);
                }
                drop(Box::from_raw(desc));
            }
            SQL_HANDLE_ENV => {
                let env = try_handle!(convert_typed::<OdbcHandleEnv>(handle, OdbcHandleType::Env));
                drop(Box::from_raw(env as *mut OdbcHandleEnv));
            }
            SQL_HANDLE_STMT => {
                let stmt: *mut OdbcHandleStmt = try_handle!(convert_typed::<OdbcHandleStmt>(
                    handle,
                    OdbcHandleType::Stmt
                ));
                if !(*stmt).dbc.is_null() {
                    (*(*stmt).dbc).erase_stmt_ref(stmt);
                }
                drop(Box::from_raw(stmt));
            }
            _ => return SQL_INVALID_HANDLE,
        }
    }
    SQL_SUCCESS
}
