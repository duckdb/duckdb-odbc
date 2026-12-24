use odbc_defs::*;

use crate::descriptor::OdbcHandleDesc;
use crate::driver::free_handle;
use crate::entry::{guarded, guarded_on};
use crate::handle_functions::{
    convert_dbc_before_connection, convert_environment, convert_hstmt, try_handle, typed_handle_ptr,
};
use crate::handles::{OdbcHandleDbc, OdbcHandleEnv, OdbcHandleStmt, OdbcHandleType};
use crate::statement_functions;

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLAllocHandle(
    handle_type: SQLSMALLINT,
    input_handle: SQLHANDLE,
    output_handle_ptr: *mut SQLHANDLE,
) -> SQLRETURN {
    guarded_on(input_handle, "SQLAllocHandle", || {
        if output_handle_ptr.is_null() {
            return SQL_ERROR;
        }
        // SAFETY: the application passes its handles and a writable output pointer.
        unsafe {
            let handle: SQLHANDLE = match handle_type {
                SQL_HANDLE_DBC => {
                    try_handle!(convert_environment(input_handle));
                    Box::into_raw(Box::new(OdbcHandleDbc::new())).cast()
                }
                SQL_HANDLE_DESC => {
                    let dbc: *mut OdbcHandleDbc =
                        try_handle!(convert_dbc_before_connection(input_handle));
                    OdbcHandleDesc::alloc_explicit(dbc).cast()
                }
                SQL_HANDLE_ENV => Box::into_raw(Box::new(OdbcHandleEnv::new())).cast(),
                SQL_HANDLE_STMT => {
                    // not borrowed: other threads may be allocating statements too
                    let dbc = try_handle!(typed_handle_ptr::<OdbcHandleDbc>(
                        input_handle,
                        OdbcHandleType::Dbc
                    ));
                    OdbcHandleStmt::alloc(dbc).cast()
                }
                _ => return SQL_INVALID_HANDLE,
            };
            *output_handle_ptr = handle;
        }
        SQL_SUCCESS
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLFreeHandle(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
) -> SQLRETURN {
    // SAFETY: the application passes one of its handles.
    guarded(|| unsafe { free_handle(handle_type, handle) })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLFreeStmt(
    statement_handle: SQLHSTMT,
    option: SQLUSMALLINT,
) -> SQLRETURN {
    if option == SQL_DROP {
        // not guarded_on: after a panic while freeing, the handle may be gone
        // SAFETY: the application passes one of its handles.
        return guarded(|| unsafe {
            try_handle!(convert_hstmt(statement_handle));
            free_handle(SQL_HANDLE_STMT, statement_handle)
        });
    }
    guarded_on(statement_handle, "SQLFreeStmt", || {
        // SAFETY: the application passes one of its handles.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        match option {
            SQL_UNBIND => {
                hstmt.bound_cols.clear();
                SQL_SUCCESS
            }
            SQL_RESET_PARAMS => {
                hstmt.param_desc.clear();
                SQL_SUCCESS
            }
            SQL_CLOSE => statement_functions::close_stmt(hstmt),
            _ => SQL_ERROR,
        }
    })
}
