use odbc_defs::*;

use crate::common::utf8_text;
use crate::connect::Connect;
use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_connection, convert_dbc_before_connection, set_diagnostic_record, try_handle,
};
use crate::handles::OdbcHandleDbc;
use crate::odbc_utils::{convert_sqlchar_to_bytes, write_if_not_null, write_string_utf8};
use crate::widechar::{Utf16Conv, utf8_alloc_out_vec, utf16_write_str};

unsafe fn connect_argument(
    dbc: &mut OdbcHandleDbc,
    function: &str,
    s: *const SQLCHAR,
    len: SQLSMALLINT,
) -> Result<String, SQLRETURN> {
    // SAFETY: forwarded from the caller.
    let bytes = unsafe { convert_sqlchar_to_bytes(s, SQLINTEGER::from(len)) };
    match utf8_text(&bytes) {
        Ok(text) => Ok(text.to_owned()),
        Err(error) => Err(set_diagnostic_record(
            dbc,
            SQL_ERROR,
            function,
            error.message(),
            SqlState::ST_HY000,
            "",
        )),
    }
}

unsafe fn connect_internal(
    connection_handle: SQLHDBC,
    server_name: *const SQLCHAR,
    name_length1: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    unsafe {
        let dbc = try_handle!(convert_dbc_before_connection(connection_handle));
        let server_name = try_handle!(connect_argument(
            dbc,
            "SQLConnect",
            server_name,
            name_length1
        ));
        dbc.set_data_source_name(server_name.clone());
        try_handle!(Connect::new(dbc, server_name)).set_connection()
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLConnect(
    connection_handle: SQLHDBC,
    server_name: *mut SQLCHAR,
    name_length1: SQLSMALLINT,
    _user_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _authentication: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    guarded_on(connection_handle, "SQLConnect", || unsafe {
        connect_internal(connection_handle, server_name, name_length1)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLConnectW(
    connection_handle: SQLHDBC,
    server_name: *mut SQLWCHAR,
    name_length1: SQLSMALLINT,
    _user_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _authentication: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLConnectW", || {
        // SAFETY: the application passes its handle and strings.
        unsafe {
            let mut server_name = Utf16Conv::new(server_name, SQLLEN::from(name_length1));
            connect_internal(
                connection_handle,
                server_name.utf8_str(),
                server_name.utf8_len_smallint(),
            )
        }
    })
}

#[allow(clippy::too_many_arguments)]
unsafe fn driver_connect_internal(
    connection_handle: SQLHDBC,
    in_connection_string: *const SQLCHAR,
    string_length1: SQLSMALLINT,
    out_connection_string: *mut SQLCHAR,
    buffer_length: SQLSMALLINT,
    string_length2_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle, strings and buffers.
    unsafe {
        let dbc = try_handle!(convert_dbc_before_connection(connection_handle));
        if buffer_length < 0 && !out_connection_string.is_null() {
            return set_diagnostic_record(
                dbc,
                SQL_ERROR,
                "SQLDriverConnect",
                "Invalid string or buffer length",
                SqlState::ST_HY090,
                "",
            );
        }
        let in_conn_str = try_handle!(connect_argument(
            dbc,
            "SQLDriverConnect",
            in_connection_string,
            string_length1
        ));
        let mut connect = try_handle!(Connect::new(dbc, in_conn_str.clone()));

        let ret = connect.parse_input_str();
        if !connect.set_success_with_info(ret) {
            return ret;
        }
        let ret = connect.set_connection();
        if !connect.set_success_with_info(ret) {
            return ret;
        }

        // the full length, also when the output is truncated
        let full_len = in_conn_str.split('\0').next().unwrap_or_default();
        if !out_connection_string.is_null() {
            write_string_utf8(
                full_len.as_bytes(),
                out_connection_string,
                buffer_length as usize,
            );
            write_if_not_null(string_length2_ptr, full_len.len() as SQLSMALLINT);
        } else {
            write_if_not_null(string_length2_ptr, in_conn_str.len() as SQLSMALLINT);
        }
        if connect.get_success_with_info() {
            SQL_SUCCESS_WITH_INFO
        } else {
            ret
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDriverConnect(
    connection_handle: SQLHDBC,
    _window_handle: SQLHWND,
    in_connection_string: *mut SQLCHAR,
    string_length1: SQLSMALLINT,
    out_connection_string: *mut SQLCHAR,
    buffer_length: SQLSMALLINT,
    string_length2_ptr: *mut SQLSMALLINT,
    _driver_completion: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLDriverConnect", || {
        // SAFETY: the application passes its handle, strings and buffers.
        unsafe {
            driver_connect_internal(
                connection_handle,
                in_connection_string,
                string_length1,
                out_connection_string,
                buffer_length,
                string_length2_ptr,
            )
        }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDriverConnectW(
    connection_handle: SQLHDBC,
    _window_handle: SQLHWND,
    in_connection_string: *mut SQLWCHAR,
    string_length1: SQLSMALLINT,
    out_connection_string: *mut SQLWCHAR,
    buffer_length: SQLSMALLINT,
    string_length2_ptr: *mut SQLSMALLINT,
    _driver_completion: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLDriverConnectW", || {
        // SAFETY: the application passes its handle, strings and buffers.
        unsafe {
            let mut in_conv = Utf16Conv::new(in_connection_string, SQLLEN::from(string_length1));
            let mut out_vec = utf8_alloc_out_vec(buffer_length);
            let out_len = if buffer_length < 0 && !out_connection_string.is_null() {
                buffer_length
            } else {
                out_vec.len() as SQLSMALLINT
            };
            let ret = driver_connect_internal(
                connection_handle,
                in_conv.utf8_str(),
                in_conv.utf8_len_smallint(),
                out_vec.as_mut_ptr(),
                out_len,
                std::ptr::null_mut(),
            );
            let written = utf16_write_str(
                ret,
                &out_vec,
                out_connection_string,
                SQLLEN::from(buffer_length),
            );
            write_if_not_null(string_length2_ptr, written as SQLSMALLINT);
            ret
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDisconnect(connection_handle: SQLHDBC) -> SQLRETURN {
    guarded_on(connection_handle, "SQLDisconnect", || {
        // SAFETY: the application passes its handle.
        let dbc = try_handle!(unsafe { convert_connection(connection_handle) });
        dbc.close_connection();
        SQL_SUCCESS
    })
}
