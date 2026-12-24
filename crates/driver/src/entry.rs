use std::panic::{AssertUnwindSafe, catch_unwind};

use odbc_defs::{SQL_ERROR, SQLHANDLE, SQLRETURN};

use crate::diagnostic::SqlState;
use crate::handle_functions::{convert_handle, set_diagnostic_record};

/// Runs the body of an exported entry point; a panic must not unwind into the caller, so it becomes `SQL_ERROR`.
pub(crate) fn guarded(body: impl FnOnce() -> SQLRETURN) -> SQLRETURN {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or(SQL_ERROR)
}

/// As [`guarded`], recording an HY000 diagnostic on `handle` for a panic when it is a valid handle.
pub(crate) fn guarded_on(
    handle: SQLHANDLE,
    function: &str,
    body: impl FnOnce() -> SQLRETURN,
) -> SQLRETURN {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|panic| {
        let reason = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        // SAFETY: the application passed the handle to the entry point, which validated it the same way.
        if let Ok(hdl) = unsafe { convert_handle(handle) } {
            set_diagnostic_record(
                hdl,
                SQL_ERROR,
                function,
                &format!("Internal driver error: {reason}"),
                SqlState::ST_HY000,
                "",
            );
        }
        SQL_ERROR
    })
}
