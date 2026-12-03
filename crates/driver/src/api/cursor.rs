use odbc_defs::{SQLHSTMT, SQLRETURN};

use crate::entry::guarded_on;
use crate::handle_functions::{convert_hstmt, try_handle};
use crate::statement_functions;

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLCloseCursor(statement_handle: SQLHSTMT) -> SQLRETURN {
    guarded_on(statement_handle, "SQLCloseCursor", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        statement_functions::close_stmt(hstmt)
    })
}
