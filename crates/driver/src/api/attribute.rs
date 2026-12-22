use odbc_defs::*;

use crate::common::OdbcResult;
use crate::descriptor::OdbcHandleDesc;
use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_connection, convert_dbc_before_connection, convert_descriptor, convert_environment,
    convert_hstmt, set_diagnostic_record, try_handle,
};
use crate::handles::{OdbcHandleDbc, OdbcHandleStmt};
use crate::odbc_utils::{
    self, sql_pointer_to_sql_uinteger, store, store_with_length, write_if_not_null,
    write_string_utf8, write_string_utf16,
};
use crate::widechar::Utf16Conv;

// Set by MS Access (Jet engine).
const VENDOR_MSJET: SQLINTEGER = 30002;

//===--------------------------------------------------------------------===//
// SQLGetEnvAttr, SQLSetEnvAttr
//===--------------------------------------------------------------------===//

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetEnvAttr(
    environment_handle: SQLHENV,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _buffer_length: SQLINTEGER,
    _string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    guarded_on(environment_handle, "SQLGetEnvAttr", || {
        if value_ptr.is_null() {
            return SQL_SUCCESS;
        }
        // SAFETY: the application passes its handle and a buffer for the attribute.
        unsafe {
            let env = try_handle!(convert_environment(environment_handle));
            match attribute {
                SQL_ATTR_ODBC_VERSION => store(value_ptr, env.odbc_version),
                SQL_ATTR_CONNECTION_POOLING => store(value_ptr, env.connection_pooling),
                SQL_ATTR_OUTPUT_NTS => store(value_ptr, env.output_nts),
                SQL_ATTR_CP_MATCH => {
                    return set_diagnostic_record(
                        env,
                        SQL_SUCCESS_WITH_INFO,
                        "SQLGetEnvAttr",
                        "Optional feature not implemented.",
                        SqlState::ST_HYC00,
                        "",
                    );
                }
                _ => {}
            }
        }
        SQL_SUCCESS
    })
}

// Values like 380 represent version 3.8: the major version is 3.
fn extract_major_version(value_ptr: SQLPOINTER) -> SQLUINTEGER {
    let full_version = sql_pointer_to_sql_uinteger(value_ptr);
    if full_version > 100 {
        return full_version / 100;
    }
    if full_version > 10 {
        return full_version / 10;
    }
    full_version
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetEnvAttr(
    environment_handle: SQLHENV,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _string_length: SQLINTEGER,
) -> SQLRETURN {
    guarded_on(environment_handle, "SQLSetEnvAttr", || {
        // SAFETY: the application passes its handle.
        let env = try_handle!(unsafe { convert_environment(environment_handle) });
        let value = value_ptr as usize;
        let diag = |env: &mut _, component: &str, msg: &str, sqlstate| {
            set_diagnostic_record(env, SQL_SUCCESS_WITH_INFO, component, msg, sqlstate, "")
        };
        match attribute {
            SQL_ATTR_ODBC_VERSION => {
                let major_version = extract_major_version(value_ptr);
                match major_version {
                    SQL_OV_ODBC3 | SQL_OV_ODBC2 => {
                        env.odbc_version = major_version as SQLINTEGER;
                        SQL_SUCCESS
                    }
                    _ => diag(
                        env,
                        "SQLSetEnvAttr",
                        &format!("ODBC version not supported: {major_version}"),
                        SqlState::ST_HY092,
                    ),
                }
            }
            SQL_ATTR_CONNECTION_POOLING => {
                let pooling = value as SQLINTEGER as SQLUINTEGER;
                match pooling {
                    SQL_CP_OFF | SQL_CP_ONE_PER_DRIVER | SQL_CP_ONE_PER_HENV => {
                        env.connection_pooling = pooling;
                        SQL_SUCCESS
                    }
                    _ => diag(
                        env,
                        "SQLSetConnectAttr",
                        &format!("Connection pooling not supported: {attribute}"),
                        SqlState::ST_HY092,
                    ),
                }
            }
            SQL_ATTR_CP_MATCH => diag(
                env,
                "SQLSetConnectAttr",
                "Optional feature not implemented.",
                SqlState::ST_HY092,
            ),
            SQL_ATTR_OUTPUT_NTS => {
                if value as SQLINTEGER == SQLINTEGER::from(SQL_TRUE) {
                    env.output_nts = SQLINTEGER::from(SQL_TRUE);
                    return SQL_SUCCESS;
                }
                diag(
                    env,
                    "SQLSetConnectAttr",
                    "Optional feature not implemented.  SQL_ATTR_OUTPUT_NTS must be SQL_TRUE",
                    SqlState::ST_HY092,
                )
            }
            _ => diag(
                env,
                "SQLSetEnvAttr",
                "Invalid attribute value",
                SqlState::ST_HY024,
            ),
        }
    })
}

//===--------------------------------------------------------------------===//
// SQLGetConnectAttr, SQLSetConnectAttr
//===--------------------------------------------------------------------===//

#[derive(Clone, Copy, PartialEq, Eq)]
enum CharType {
    Narrow,
    Wide,
}

// Truncates with 01004; `string_length` gets the length in characters.
unsafe fn write_string_conn_attr(
    dbc: &mut OdbcHandleDbc,
    s: &str,
    char_type: CharType,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length: *mut SQLINTEGER,
) -> SQLRETURN {
    let dsn = dbc.get_data_source_name();
    if buffer_length < 0 {
        return set_diagnostic_record(
            dbc,
            SQL_ERROR,
            "SQLGetConnectAttr",
            "Invalid string or buffer length",
            SqlState::ST_HY090,
            &dsn,
        );
    }
    // SAFETY: the application passes a buffer of buffer_length bytes, or null.
    let (written, len) = unsafe {
        match char_type {
            CharType::Narrow => (
                write_string_utf8(
                    s.as_bytes(),
                    character_attribute_ptr.cast(),
                    buffer_length as usize,
                ),
                s.len(),
            ),
            CharType::Wide => {
                let (written, utf16) =
                    write_string_utf16(s, character_attribute_ptr.cast(), buffer_length as usize);
                (written, utf16.len())
            }
        }
    };
    // SAFETY: as above.
    unsafe { write_if_not_null(string_length, len as SQLINTEGER) };
    if !character_attribute_ptr.is_null() && written < len {
        return set_diagnostic_record(
            dbc,
            SQL_SUCCESS_WITH_INFO,
            "SQLGetConnectAttr",
            "String data, right truncated",
            SqlState::ST_01004,
            &dsn,
        );
    }
    SQL_SUCCESS
}

unsafe fn get_connect_attr_internal(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
    char_type: CharType,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and a buffer for the attribute.
    unsafe {
        let dbc = try_handle!(convert_connection(connection_handle));
        match attribute {
            SQL_ATTR_AUTOCOMMIT => {
                store_with_length::<SQLUINTEGER, SQLINTEGER>(
                    SQLUINTEGER::from(dbc.autocommit),
                    value_ptr,
                    string_length_ptr,
                );
                SQL_SUCCESS
            }
            SQL_ATTR_ACCESS_MODE => {
                store_with_length::<SQLUINTEGER, SQLINTEGER>(
                    dbc.sql_attr_access_mode,
                    value_ptr,
                    string_length_ptr,
                );
                SQL_SUCCESS
            }
            SQL_ATTR_CURRENT_CATALOG => {
                let catalog = dbc.sql_attr_current_catalog.clone();
                write_string_conn_attr(
                    dbc,
                    &catalog,
                    char_type,
                    value_ptr,
                    buffer_length,
                    string_length_ptr,
                )
            }
            SQL_ATTR_ASYNC_DBC_EVENT
            | SQL_ATTR_ASYNC_DBC_FUNCTIONS_ENABLE
            | SQL_ATTR_ASYNC_DBC_PCALLBACK
            | SQL_ATTR_ASYNC_DBC_PCONTEXT
            | SQL_ATTR_ASYNC_ENABLE
            | SQL_ATTR_AUTO_IPD
            | SQL_ATTR_CONNECTION_DEAD
            | SQL_ATTR_CONNECTION_TIMEOUT
            | SQL_ATTR_DBC_INFO_TOKEN
            | SQL_ATTR_ENLIST_IN_DTC
            | SQL_ATTR_LOGIN_TIMEOUT
            | SQL_ATTR_METADATA_ID
            | SQL_ATTR_ODBC_CURSORS
            | SQL_ATTR_PACKET_SIZE
            | SQL_ATTR_QUIET_MODE
            | SQL_ATTR_TRACE
            | SQL_ATTR_TRACEFILE
            | SQL_ATTR_TRANSLATE_LIB
            | SQL_ATTR_TRANSLATE_OPTION => SQL_NO_DATA,
            SQL_ATTR_QUERY_TIMEOUT => {
                store_with_length::<SQLINTEGER, SQLINTEGER>(0, value_ptr, string_length_ptr);
                SQL_SUCCESS
            }
            SQL_ATTR_TXN_ISOLATION => {
                store_with_length::<SQLUINTEGER, SQLINTEGER>(
                    SQL_TXN_SERIALIZABLE,
                    value_ptr,
                    string_length_ptr,
                );
                SQL_SUCCESS
            }
            _ => {
                let dsn = dbc.get_data_source_name();
                set_diagnostic_record(
                    dbc,
                    SQL_ERROR,
                    "SQLGetConnectAttr",
                    "Attribute not supported.",
                    SqlState::ST_HY092,
                    &dsn,
                )
            }
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetConnectAttr(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(connection_handle, "SQLGetConnectAttr", || unsafe {
        get_connect_attr_internal(
            connection_handle,
            attribute,
            value_ptr,
            buffer_length,
            string_length_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetConnectAttrW(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLGetConnectAttrW", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let ret = get_connect_attr_internal(
                connection_handle,
                attribute,
                value_ptr,
                buffer_length,
                string_length_ptr,
                CharType::Wide,
            );
            // the length in bytes, also multiplied for the attributes that are not strings
            if SQL_SUCCEEDED(ret) && !string_length_ptr.is_null() {
                *string_length_ptr =
                    (*string_length_ptr).wrapping_mul(size_of::<SQLWCHAR>() as SQLINTEGER);
            }
            ret
        }
    })
}

unsafe fn set_current_catalog(
    dbc: &mut OdbcHandleDbc,
    value_ptr: SQLPOINTER,
    length: SQLINTEGER,
    char_type: CharType,
) -> OdbcResult<()> {
    // SAFETY: the application passes a string of the length, or terminated.
    dbc.sql_attr_current_catalog = unsafe {
        match char_type {
            CharType::Narrow => odbc_utils::convert_sqlchar_to_string(value_ptr.cast(), length)?,
            CharType::Wide => Utf16Conv::new(value_ptr.cast(), length as SQLLEN).to_utf8_str(),
        }
    };
    Ok(())
}

unsafe fn set_connect_attr_internal(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    string_length: SQLINTEGER,
    char_type: CharType,
) -> SQLRETURN {
    // attributes before connection
    if matches!(
        attribute,
        SQL_ATTR_LOGIN_TIMEOUT | SQL_ATTR_ODBC_CURSORS | SQL_ATTR_PACKET_SIZE | VENDOR_MSJET
    ) {
        return SQL_SUCCESS;
    }
    if attribute == SQL_ATTR_ANSI_APP {
        // Set by the driver manager when the application connects, to tell whether it uses the ANSI API: the
        // SQL_C_CHAR data of such an application is in the ANSI code page, see the 'ansi_codepage' option
        // SAFETY: the application passes its handle.
        let dbc = try_handle!(unsafe { convert_dbc_before_connection(connection_handle) });
        dbc.base.odbc_diagnostic.clean();
        dbc.ansi_app = value_ptr as usize != SQL_AA_FALSE as usize;
        return SQL_SUCCESS;
    }
    // SAFETY: the application passes its handle.
    let dbc = try_handle!(unsafe { convert_connection(connection_handle) });
    let dsn = dbc.get_data_source_name();
    let value = value_ptr as usize;
    match attribute {
        SQL_ATTR_AUTOCOMMIT => {
            if value == SQL_AUTOCOMMIT_ON as usize || value == SQL_AUTOCOMMIT_OFF as usize {
                if let Err(error) = dbc.set_auto_commit(value == SQL_AUTOCOMMIT_ON as usize) {
                    return set_diagnostic_record(
                        dbc,
                        SQL_ERROR,
                        "SQLSetConnectAttr",
                        &error.raw_message(),
                        SqlState::ST_HY000,
                        &dsn,
                    );
                }
            } else if value == SQL_ATTR_METADATA_ID as usize {
                // a value of SQL_ATTR_AUTOCOMMIT equal to the id of SQL_ATTR_METADATA_ID sets that attribute
                dbc.sql_attr_metadata_id = sql_pointer_to_sql_uinteger(value_ptr);
            }
            SQL_SUCCESS
        }
        SQL_ATTR_ACCESS_MODE => match sql_pointer_to_sql_uinteger(value_ptr) {
            SQL_MODE_READ_WRITE => {
                dbc.sql_attr_access_mode = SQL_MODE_READ_WRITE;
                SQL_SUCCESS
            }
            SQL_MODE_READ_ONLY => {
                dbc.sql_attr_access_mode = SQL_MODE_READ_ONLY;
                SQL_SUCCESS
            }
            _ => set_diagnostic_record(
                dbc,
                SQL_ERROR,
                "SQLSetConnectAttr",
                "Invalid access mode.",
                SqlState::ST_HY024,
                &dsn,
            ),
        },
        SQL_ATTR_ASYNC_DBC_EVENT
        | SQL_ATTR_ASYNC_DBC_FUNCTIONS_ENABLE
        | SQL_ATTR_ASYNC_DBC_PCALLBACK
        | SQL_ATTR_ASYNC_DBC_PCONTEXT
        | SQL_ATTR_ASYNC_ENABLE => set_diagnostic_record(
            dbc,
            SQL_ERROR,
            "SQLSetConnectAttr",
            "DuckDB does not support asynchronous events.",
            SqlState::ST_HY024,
            &dsn,
        ),
        SQL_ATTR_AUTO_IPD | SQL_ATTR_CONNECTION_DEAD => set_diagnostic_record(
            dbc,
            SQL_ERROR,
            "SQLSetConnectAttr",
            "Read-only attribute.",
            SqlState::ST_HY092,
            &dsn,
        ),
        SQL_ATTR_CONNECTION_TIMEOUT => SQL_SUCCESS,
        SQL_ATTR_CURRENT_CATALOG => {
            if dbc.conn.is_some() {
                return set_diagnostic_record(
                    dbc,
                    SQL_ERROR,
                    "SQLSetConnectAttr",
                    "Connection already established, the database name could not be set.",
                    SqlState::ST_01S00,
                    &dsn,
                );
            }
            // SAFETY: the application passes the catalog name.
            match unsafe { set_current_catalog(dbc, value_ptr, string_length, char_type) } {
                Ok(()) => SQL_SUCCESS,
                Err(error) => set_diagnostic_record(
                    dbc,
                    SQL_ERROR,
                    "SQLSetConnectAttr",
                    error.message(),
                    SqlState::ST_HY000,
                    &dsn,
                ),
            }
        }
        SQL_ATTR_DBC_INFO_TOKEN
        | SQL_ATTR_ENLIST_IN_DTC
        | SQL_ATTR_METADATA_ID
        | SQL_ATTR_QUIET_MODE
        | SQL_ATTR_TRACE
        | SQL_ATTR_TRACEFILE
        | SQL_ATTR_TRANSLATE_LIB
        | SQL_ATTR_TRANSLATE_OPTION
        | SQL_ATTR_TXN_ISOLATION => SQL_SUCCESS,
        _ => set_diagnostic_record(
            dbc,
            SQL_SUCCESS_WITH_INFO,
            "SQLSetConnectAttr",
            &format!("Option value changed:{attribute}"),
            SqlState::ST_01S02,
            &dsn,
        ),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetConnectAttr(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    string_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and the attribute value.
    guarded_on(connection_handle, "SQLSetConnectAttr", || unsafe {
        set_connect_attr_internal(
            connection_handle,
            attribute,
            value_ptr,
            string_length,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetConnectAttrW(
    connection_handle: SQLHDBC,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    string_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and the attribute value.
    guarded_on(connection_handle, "SQLSetConnectAttrW", || unsafe {
        set_connect_attr_internal(
            connection_handle,
            attribute,
            value_ptr,
            string_length,
            CharType::Wide,
        )
    })
}

//===--------------------------------------------------------------------===//
// SQLGetStmtAttr, SQLSetStmtAttr
//===--------------------------------------------------------------------===//

unsafe fn get_stmt_attr_internal(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
    let pointer_attribute = matches!(
        attribute,
        SQL_ATTR_PARAM_BIND_OFFSET_PTR
            | SQL_ATTR_PARAM_BIND_TYPE
            | SQL_ATTR_PARAMS_PROCESSED_PTR
            | SQL_ATTR_PARAMSET_SIZE
            | SQL_ATTR_ROW_ARRAY_SIZE
            | SQL_ATTR_ROWS_FETCHED_PTR
            | SQL_ATTR_ROW_BIND_TYPE
            | SQL_ATTR_ROW_STATUS_PTR
            | SQL_ATTR_CURSOR_TYPE
    );
    if pointer_attribute && value_ptr.is_null() {
        return SQL_ERROR;
    }
    // SAFETY: the application passes a buffer for the attribute.
    unsafe {
        match attribute {
            SQL_ATTR_APP_PARAM_DESC
            | SQL_ATTR_IMP_PARAM_DESC
            | SQL_ATTR_APP_ROW_DESC
            | SQL_ATTR_IMP_ROW_DESC => {
                write_if_not_null(string_length_ptr, SQL_IS_POINTER);
                let desc: *mut OdbcHandleDesc = match attribute {
                    SQL_ATTR_APP_PARAM_DESC => hstmt.param_desc.get_apd(),
                    SQL_ATTR_IMP_PARAM_DESC => hstmt.param_desc.get_ipd(),
                    SQL_ATTR_APP_ROW_DESC => hstmt.row_desc.get_ard(),
                    _ => hstmt.row_desc.get_ird(),
                };
                store::<SQLHDESC>(value_ptr, desc.cast());
            }
            SQL_ATTR_PARAM_BIND_OFFSET_PTR => {
                store(value_ptr, hstmt.param_desc.get_bind_offset_ptr())
            }
            SQL_ATTR_PARAM_BIND_TYPE => {
                store(value_ptr, hstmt.param_desc.apd().header.sql_desc_bind_type)
            }
            SQL_ATTR_PARAMS_PROCESSED_PTR => {
                store(value_ptr, hstmt.param_desc.get_param_processed_ptr())
            }
            SQL_ATTR_PARAMSET_SIZE => {
                store(value_ptr, hstmt.param_desc.apd().header.sql_desc_array_size)
            }
            SQL_ATTR_ROW_ARRAY_SIZE => {
                store(value_ptr, hstmt.row_desc.ard().header.sql_desc_array_size)
            }
            SQL_ATTR_ROWS_FETCHED_PTR => store(value_ptr, hstmt.rows_fetched_ptr),
            // a row-wise binding orientation: the bind type is the size of a row
            SQL_ATTR_ROW_BIND_TYPE => store(
                value_ptr,
                hstmt.row_desc.ard().header.sql_desc_bind_type as SQLULEN,
            ),
            SQL_ATTR_ROW_STATUS_PTR => store(
                value_ptr,
                hstmt.row_desc.ird().header.sql_desc_array_status_ptr,
            ),
            SQL_ATTR_CURSOR_TYPE => store(value_ptr, hstmt.odbc_fetcher.cursor_type),
            SQL_ATTR_CONCURRENCY => store(value_ptr, SQL_CONCUR_LOCK),
            SQL_ATTR_QUERY_TIMEOUT => store::<SQLINTEGER>(value_ptr, 0),
            SQL_ATTR_RETRIEVE_DATA => store(value_ptr, hstmt.retrieve_data),
            SQL_ATTR_CURSOR_SCROLLABLE => store(value_ptr, hstmt.odbc_fetcher.cursor_scrollable),
            SQL_ATTR_MAX_LENGTH => store(value_ptr, hstmt.client_attrs.max_len),
            _ => {
                return hstmt.set_diag(
                    SQL_ERROR,
                    "SQLGetStmtAttr",
                    &format!("Unsupported attribute type:{attribute}"),
                    SqlState::ST_HY092,
                );
            }
        }
    }
    SQL_SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetStmtAttr(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLGetStmtAttr", || unsafe {
        get_stmt_attr_internal(statement_handle, attribute, value_ptr, string_length_ptr)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetStmtAttrW(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLGetStmtAttrW", || unsafe {
        get_stmt_attr_internal(statement_handle, attribute, value_ptr, string_length_ptr)
    })
}

// Null or the statement's own implicit descriptor restores that one.
// Safety: `desc` must be null or point to readable memory of at least the size of a handle header.
unsafe fn set_app_desc(
    hstmt: &mut OdbcHandleStmt,
    attribute: SQLINTEGER,
    desc: *mut OdbcHandleDesc,
) -> SQLRETURN {
    let restores_implicit = desc.is_null()
        || if attribute == SQL_ATTR_APP_ROW_DESC {
            std::ptr::eq(desc, hstmt.row_desc.ard())
        } else {
            std::ptr::eq(desc, hstmt.param_desc.apd())
        };
    if !restores_implicit {
        // SAFETY: guaranteed by the caller.
        let Ok(explicit_desc) = (unsafe { convert_descriptor(desc.cast()) }) else {
            return hstmt.set_diag(
                SQL_ERROR,
                "SQLSetStmtAttr",
                "Invalid attribute value",
                SqlState::ST_HY024,
            );
        };
        let desc_dbc = explicit_desc.dbc;
        // SAFETY: a descriptor's connection outlives it.
        if desc_dbc.is_null() || !unsafe { (*desc_dbc).is_explicit_descriptor(desc) } {
            return hstmt.set_diag(
                SQL_ERROR,
                "SQLSetStmtAttr",
                "Invalid use of an automatically allocated descriptor handle",
                SqlState::ST_HY017,
            );
        }
        if desc_dbc != hstmt.dbc {
            return hstmt.set_diag(
                SQL_ERROR,
                "SQLSetStmtAttr",
                "Invalid attribute value: the descriptor was allocated on another connection",
                SqlState::ST_HY024,
            );
        }
    }
    // SAFETY: desc is null, the implicit descriptor or a live explicit descriptor of the connection.
    unsafe {
        if attribute == SQL_ATTR_APP_ROW_DESC {
            hstmt.row_desc.set_current_ard(desc);
        } else {
            hstmt.param_desc.set_current_apd(desc);
        }
    }
    SQL_SUCCESS
}

unsafe fn set_stmt_attr_internal(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
    let value = value_ptr as SQLULEN;
    match attribute {
        SQL_ATTR_PARAMSET_SIZE => hstmt.param_desc.apd_mut().header.sql_desc_array_size = value,
        SQL_ATTR_PARAM_BIND_TYPE => {
            if !value_ptr.is_null() {
                hstmt.param_desc.apd_mut().header.sql_desc_bind_type = value as SQLINTEGER;
            }
        }
        SQL_ATTR_PARAMS_PROCESSED_PTR => hstmt.param_desc.set_param_processed_ptr(value_ptr.cast()),
        SQL_ATTR_PARAM_STATUS_PTR => hstmt.param_desc.set_array_status_ptr(value_ptr.cast()),
        SQL_ATTR_ROW_ARRAY_SIZE => {
            if !value_ptr.is_null() {
                // this field of the ARD can also be set with SQLSetDescField
                hstmt.row_desc.ard_mut().header.sql_desc_array_size = value;
            }
        }
        SQL_ATTR_ROWS_FETCHED_PTR => {
            hstmt.rows_fetched_ptr = value_ptr.cast();
            hstmt.row_desc.ird_mut().header.sql_desc_rows_processed_ptr = value_ptr.cast();
        }
        SQL_ATTR_ROW_BIND_TYPE => {
            // the value is an integer and not a pointer: the length of a row, or SQL_BIND_BY_COLUMN, which is zero
            hstmt.row_desc.ard_mut().header.sql_desc_bind_type = value as SQLLEN as SQLINTEGER;
        }
        SQL_ATTR_ROW_STATUS_PTR => {
            hstmt.row_desc.ird_mut().header.sql_desc_array_status_ptr = value_ptr.cast()
        }
        SQL_ATTR_CURSOR_TYPE => hstmt.odbc_fetcher.cursor_type = value,
        SQL_ATTR_APP_ROW_DESC | SQL_ATTR_APP_PARAM_DESC => {
            // SAFETY: the application passes a descriptor handle or null.
            return unsafe { set_app_desc(hstmt, attribute, value_ptr.cast()) };
        }
        SQL_ATTR_IMP_PARAM_DESC | SQL_ATTR_IMP_ROW_DESC => {
            return hstmt.set_diag(
                SQL_ERROR,
                "SQLSetStmtAttr",
                &format!("Option value changed:{attribute}"),
                SqlState::ST_HY017,
            );
        }
        SQL_ATTR_PARAM_BIND_OFFSET_PTR => hstmt.param_desc.set_bind_offset_ptr(value_ptr.cast()),
        SQL_ATTR_CONCURRENCY => {
            if value != SQL_CONCUR_LOCK {
                return hstmt.set_diag(
                    SQL_SUCCESS_WITH_INFO,
                    "SQLSetStmtAttr",
                    &format!("Option value changed:{attribute}"),
                    SqlState::ST_01S02,
                );
            }
        }
        SQL_ATTR_QUERY_TIMEOUT => {}
        SQL_ATTR_RETRIEVE_DATA => {
            if value != SQL_RD_ON && value != SQL_RD_OFF {
                return hstmt.set_diag(
                    SQL_ERROR,
                    "SQLSetStmtAttr",
                    &format!("Invalid attribute value: {attribute}"),
                    SqlState::ST_HY024,
                );
            }
            hstmt.retrieve_data = value;
        }
        SQL_ATTR_CURSOR_SCROLLABLE => {
            match value {
                SQL_NONSCROLLABLE => hstmt.odbc_fetcher.cursor_type = SQL_CURSOR_FORWARD_ONLY,
                SQL_SCROLLABLE => hstmt.odbc_fetcher.cursor_type = SQL_CURSOR_STATIC,
                _ => {
                    return hstmt.set_diag(
                        SQL_ERROR,
                        "SQLSetStmtAttr",
                        &format!("Invalid attribute value:{attribute}"),
                        SqlState::ST_HY024,
                    );
                }
            }
            hstmt.odbc_fetcher.cursor_scrollable = value;
        }
        SQL_ATTR_MAX_LENGTH => hstmt.client_attrs.max_len = value,
        _ => {
            return hstmt.set_diag(
                SQL_SUCCESS_WITH_INFO,
                "SQLSetStmtAttr",
                &format!("Option value changed:{attribute}"),
                SqlState::ST_01S02,
            );
        }
    }
    SQL_SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetStmtAttr(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _string_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and the attribute value.
    guarded_on(statement_handle, "SQLSetStmtAttr", || unsafe {
        set_stmt_attr_internal(statement_handle, attribute, value_ptr)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetStmtAttrW(
    statement_handle: SQLHSTMT,
    attribute: SQLINTEGER,
    value_ptr: SQLPOINTER,
    _string_length: SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and the attribute value.
    guarded_on(statement_handle, "SQLSetStmtAttrW", || unsafe {
        set_stmt_attr_internal(statement_handle, attribute, value_ptr)
    })
}
