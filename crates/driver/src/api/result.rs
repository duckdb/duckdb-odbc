use duckdb_neo::query_result::StatementType;
use odbc_defs::*;

use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_hstmt, convert_hstmt_prepared, convert_hstmt_result, try_handle,
};
use crate::handles::OdbcHandleStmt;
use crate::odbc_fetch;
use crate::statement_functions;

// Executes the statement before the first fetch when it has a parameter set left to process.
fn execute_before_fetch(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    // there is a result set: fetch from it
    if hstmt.has_result {
        return SQL_SUCCESS;
    }
    if hstmt.param_desc.has_param_set_to_process() {
        let rc = statement_functions::single_execute_stmt(hstmt);
        if rc == SQL_SUCCESS || rc == SQL_STILL_EXECUTING {
            return SQL_SUCCESS;
        }
        return rc;
    }
    SQL_SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLFetch(statement_handle: SQLHSTMT) -> SQLRETURN {
    guarded_on(statement_handle, "SQLFetch", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_prepared(statement_handle) });
        let ret = odbc_fetch::dummy_fetch(hstmt);
        if ret != SQL_NEED_DATA {
            return ret;
        }

        let ret = execute_before_fetch(hstmt);
        if ret != SQL_SUCCESS {
            return ret;
        }
        statement_functions::fetch_stmt_result(hstmt, SQL_FETCH_NEXT, 0)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLFetchScroll(
    statement_handle: SQLHSTMT,
    fetch_orientation: SQLSMALLINT,
    fetch_offset: SQLLEN,
) -> SQLRETURN {
    guarded_on(
        statement_handle,
        "SQLFetchScroll",
        || match fetch_orientation {
            SQL_FETCH_FIRST | SQL_FETCH_ABSOLUTE | SQL_FETCH_PRIOR | SQL_FETCH_NEXT => {
                // SAFETY: the application passes its handle.
                let hstmt = try_handle!(unsafe { convert_hstmt_result(statement_handle) });
                statement_functions::fetch_stmt_result(hstmt, fetch_orientation, fetch_offset)
            }
            _ => SQL_ERROR,
        },
    )
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetData(
    statement_handle: SQLHSTMT,
    col_or_param_num: SQLUSMALLINT,
    target_type: SQLSMALLINT,
    target_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLGetData", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let hstmt = try_handle!(convert_hstmt_result(statement_handle));
            statement_functions::get_data_stmt_result(
                hstmt,
                col_or_param_num,
                target_type,
                target_value_ptr,
                buffer_length,
                str_len_or_ind_ptr,
            )
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLMoreResults(statement_handle: SQLHSTMT) -> SQLRETURN {
    guarded_on(statement_handle, "SQLMoreResults", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        if !hstmt.param_desc.has_param_set_to_process() {
            return SQL_NO_DATA;
        }
        statement_functions::single_execute_stmt(hstmt)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLRowCount(
    statement_handle: SQLHSTMT,
    row_count_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLRowCount", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_result(statement_handle) });
        if row_count_ptr.is_null() {
            return SQL_ERROR;
        }

        let row_count = match hstmt.get_statement_type() {
            StatementType::Insert | StatementType::Update | StatementType::Delete => {
                hstmt.odbc_fetcher.get_row_count()
            }
            _ => -1,
        };
        // SAFETY: checked above.
        unsafe { row_count_ptr.write_unaligned(row_count) };
        SQL_SUCCESS
    })
}
