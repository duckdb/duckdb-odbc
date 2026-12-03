//! Freeing handles.

use odbc_defs::*;

use crate::descriptor::OdbcHandleDesc;
use crate::diagnostic::SqlState;
use crate::handle_functions::{convert_typed, set_diagnostic_record};
use crate::handles::{OdbcHandleDbc, OdbcHandleEnv, OdbcHandleStmt, OdbcHandleType};

/// SQLFreeHandle.
///
/// # Safety
/// `handle` must be null or point to readable memory of at least the size of a handle header.
pub(crate) unsafe fn free_handle(handle_type: SQLSMALLINT, handle: SQLHANDLE) -> SQLRETURN {
    // SAFETY: the handle is validated before it is freed; each was allocated as a Box of its type.
    unsafe {
        match handle_type {
            SQL_HANDLE_DBC => match convert_typed::<OdbcHandleDbc>(handle, OdbcHandleType::Dbc) {
                Ok(dbc) => drop(Box::from_raw(dbc as *mut OdbcHandleDbc)),
                Err(ret) => return ret,
            },
            SQL_HANDLE_DESC => {
                match convert_typed::<OdbcHandleDesc>(handle, OdbcHandleType::Desc) {
                    Ok(desc) => {
                        let desc: *mut OdbcHandleDesc = desc;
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
                    Err(ret) => return ret,
                }
            }
            SQL_HANDLE_ENV => match convert_typed::<OdbcHandleEnv>(handle, OdbcHandleType::Env) {
                Ok(env) => drop(Box::from_raw(env as *mut OdbcHandleEnv)),
                Err(ret) => return ret,
            },
            SQL_HANDLE_STMT => {
                match convert_typed::<OdbcHandleStmt>(handle, OdbcHandleType::Stmt) {
                    Ok(stmt) => {
                        let stmt: *mut OdbcHandleStmt = stmt;
                        if !(*stmt).dbc.is_null() {
                            (*(*stmt).dbc).erase_stmt_ref(stmt);
                        }
                        drop(Box::from_raw(stmt));
                    }
                    Err(ret) => return ret,
                }
            }
            _ => return SQL_INVALID_HANDLE,
        }
    }
    SQL_SUCCESS
}
