use odbc_defs::*;

use crate::entry::guarded_on;
use crate::handle_functions::{convert_hstmt, try_handle};
use crate::statement_functions;

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLBindCol(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    target_type: SQLSMALLINT,
    target_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLBindCol", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        if column_number == 0 {
            // bookmark columns are not supported
            return SQL_ERROR;
        }

        let col_nr = usize::from(column_number);
        if col_nr > hstmt.bound_cols.len() {
            hstmt.bound_cols.resize_with(col_nr, Default::default);
        }

        let bound_col = &mut hstmt.bound_cols[col_nr - 1];
        bound_col.target_type = target_type;
        bound_col.ptr = target_value_ptr;
        bound_col.len = buffer_length;
        bound_col.strlen_or_ind = str_len_or_ind_ptr;
        SQL_SUCCESS
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLBindParameter(
    statement_handle: SQLHSTMT,
    parameter_number: SQLUSMALLINT,
    input_output_type: SQLSMALLINT,
    value_type: SQLSMALLINT,
    parameter_type: SQLSMALLINT,
    column_size: SQLULEN,
    decimal_digits: SQLSMALLINT,
    parameter_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLBindParameter", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
        statement_functions::bind_parameter_stmt(
            hstmt,
            parameter_number,
            input_output_type,
            value_type,
            parameter_type,
            column_size,
            decimal_digits,
            parameter_value_ptr,
            buffer_length,
            str_len_or_ind_ptr,
        )
    })
}
