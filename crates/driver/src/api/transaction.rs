use odbc_defs::*;

use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_connection, convert_handle, set_diagnostic_record, try_handle,
};

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLEndTran(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    completion_type: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(handle, "SQLEndTran", || {
        // theoretically this can also be done on an environment, which the driver does not support
        if handle_type != SQL_HANDLE_DBC {
            // SAFETY: the application passes its handle.
            let hdl = try_handle!(unsafe { convert_handle(handle) });
            return set_diagnostic_record(
                hdl,
                SQL_ERROR,
                "SQLEndTran",
                "Invalid handle type, must be SQL_HANDLE_DBC.",
                SqlState::ST_HY092,
                "",
            );
        }
        // SAFETY: the application passes its handle.
        let dbc = try_handle!(unsafe { convert_connection(handle) });
        match completion_type {
            // the results can still be fetched after: they are read in full when their statements are executed, or, for
            // the one that is still streamed, before the transaction ends
            SQL_COMMIT | SQL_ROLLBACK => match dbc.end_transaction(completion_type == SQL_COMMIT) {
                Ok(()) => SQL_SUCCESS,
                Err(error) => {
                    let dsn = dbc.get_data_source_name();
                    set_diagnostic_record(
                        dbc,
                        SQL_ERROR,
                        "SQLEndTran",
                        &error.raw_message(),
                        SqlState::ST_HY115,
                        &dsn,
                    )
                }
            },
            _ => {
                let dsn = dbc.get_data_source_name();
                set_diagnostic_record(
                    dbc,
                    SQL_ERROR,
                    "SQLEndTran",
                    "Invalid completion type.",
                    SqlState::ST_HY012,
                    &dsn,
                )
            }
        }
    })
}
