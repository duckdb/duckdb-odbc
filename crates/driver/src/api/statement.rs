use odbc_defs::*;

use crate::entry::{guarded, guarded_on};
use crate::handle_functions::{convert_hstmt, try_handle};
use crate::odbc_utils::convert_sqlchar_to_bytes;
use crate::statement_functions;
use crate::widechar::Utf16Conv;

unsafe fn prepare_internal(
    statement_handle: SQLHSTMT,
    statement_text: *const SQLCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and statement text.
    unsafe {
        let hstmt = try_handle!(convert_hstmt(statement_handle));
        let query = convert_sqlchar_to_bytes(statement_text, text_length);
        statement_functions::prepare_stmt(hstmt, &query)
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLPrepare(
    statement_handle: SQLHSTMT,
    statement_text: *mut SQLCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and statement text.
    guarded_on(statement_handle, "SQLPrepare", || unsafe {
        prepare_internal(statement_handle, statement_text, text_length)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLPrepareW(
    statement_handle: SQLHSTMT,
    statement_text: *mut SQLWCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLPrepareW", || {
        // SAFETY: the application passes its handle and statement text.
        unsafe {
            let mut conv = Utf16Conv::new(statement_text, text_length as SQLLEN);
            prepare_internal(statement_handle, conv.utf8_str(), conv.utf8_len_int())
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLExecute(statement_handle: SQLHSTMT) -> SQLRETURN {
    guarded_on(statement_handle, "SQLExecute", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        statement_functions::batch_execute_stmt(hstmt)
    })
}

unsafe fn exec_direct_internal(
    statement_handle: SQLHSTMT,
    statement_text: *const SQLCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and statement text.
    unsafe {
        let hstmt = try_handle!(convert_hstmt(statement_handle));
        let query = convert_sqlchar_to_bytes(statement_text, text_length);
        statement_functions::exec_direct_stmt(hstmt, &query)
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLExecDirect(
    statement_handle: SQLHSTMT,
    statement_text: *mut SQLCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and statement text.
    guarded_on(statement_handle, "SQLExecDirect", || unsafe {
        exec_direct_internal(statement_handle, statement_text, text_length)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLExecDirectW(
    statement_handle: SQLHSTMT,
    statement_text: *mut SQLWCHAR,
    text_length: SQLINTEGER,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLExecDirectW", || {
        // SAFETY: the application passes its handle and statement text.
        unsafe {
            let mut conv = Utf16Conv::new(statement_text, text_length as SQLLEN);
            exec_direct_internal(statement_handle, conv.utf8_str(), conv.utf8_len_int())
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLCancel(statement_handle: SQLHSTMT) -> SQLRETURN {
    // no diagnostic on a panic: the statement may be running on another thread
    // SAFETY: the application passes its handle.
    guarded(|| unsafe { statement_functions::cancel_stmt(statement_handle) })
}
