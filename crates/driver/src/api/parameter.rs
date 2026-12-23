use duckdb_neo::logical_type::LogicalTypeID;
use odbc_defs::*;

use crate::entry::guarded_on;
use crate::handle_functions::{convert_hstmt_prepared, try_handle};
use crate::odbc_utils::write_if_not_null;

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDescribeParam(
    statement_handle: SQLHSTMT,
    parameter_number: SQLUSMALLINT,
    data_type_ptr: *mut SQLSMALLINT,
    parameter_size_ptr: *mut SQLULEN,
    _decimal_digits_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLDescribeParam", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_prepared(statement_handle) });
        let stmt = hstmt
            .stmt
            .as_ref()
            .expect("checked by convert_hstmt_prepared");
        let parameter_number = usize::from(parameter_number);
        if parameter_number == 0 || parameter_number > stmt.parameter_count {
            return SQL_ERROR;
        }

        let param_type_id = stmt
            .parameter_types
            .get(parameter_number - 1)
            .map_or(LogicalTypeID::Invalid, |t| t.id);
        let (odbc_type, odbc_size): (SQLSMALLINT, SQLLEN) = match param_type_id {
            LogicalTypeID::Varchar => (SQL_VARCHAR, SQL_NO_TOTAL),
            LogicalTypeID::Float => (SQL_FLOAT, size_of::<f32>() as SQLLEN),
            LogicalTypeID::Double => (SQL_DOUBLE, size_of::<f64>() as SQLLEN),
            LogicalTypeID::SmallInt => (SQL_SMALLINT, size_of::<i16>() as SQLLEN),
            LogicalTypeID::Integer => (SQL_INTEGER, size_of::<i32>() as SQLLEN),
            _ => return SQL_ERROR,
        };
        // SAFETY: the application passes writable pointers or null.
        unsafe {
            write_if_not_null(data_type_ptr, odbc_type);
            write_if_not_null(parameter_size_ptr, odbc_size as SQLULEN);
            write_if_not_null(nullable_ptr, SQL_NULLABLE_UNKNOWN);
        }
        SQL_SUCCESS
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLNumParams(
    statement_handle: SQLHSTMT,
    parameter_count_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLNumParams", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_prepared(statement_handle) });
        if parameter_count_ptr.is_null() {
            return SQL_ERROR;
        }

        let count = hstmt.stmt.as_ref().map_or(0, |stmt| stmt.parameter_count);
        // SAFETY: checked above.
        unsafe { parameter_count_ptr.write_unaligned(count as SQLSMALLINT) };
        SQL_SUCCESS
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLParamData(
    statement_handle: SQLHSTMT,
    value_ptr_ptr: *mut SQLPOINTER,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLParamData", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_prepared(statement_handle) });
        let ret = hstmt.param_desc.get_next_param(value_ptr_ptr);
        if ret != SQL_NO_DATA {
            return ret;
        }
        SQL_SUCCESS
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLPutData(
    statement_handle: SQLHSTMT,
    data_ptr: SQLPOINTER,
    str_len_or_ind_ptr: SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLPutData", || {
        // SAFETY: the application passes its handle and data.
        unsafe {
            let hstmt = try_handle!(convert_hstmt_prepared(statement_handle));
            // SQL_SUCCESS also when put_data has nowhere to store the data
            hstmt.param_desc.put_data(data_ptr, str_len_or_ind_ptr);
        }
        SQL_SUCCESS
    })
}
