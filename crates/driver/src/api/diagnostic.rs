use odbc_defs::*;

use crate::diagnostic::{DiagRecord, OdbcDiagnostic};
use crate::entry::guarded_on;
use crate::handle_functions::{convert_handle, try_handle};
use crate::handles::{OdbcHandle, OdbcHandleType};
use crate::odbc_utils::{CharType, store, write_if_not_null, write_string_utf8, write_text};

// `string_length` gets the length in characters; SQL_SUCCESS_WITH_INFO when truncated.
unsafe fn write_string_diag(
    s: &str,
    char_type: CharType,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length: *mut SQLSMALLINT,
) -> SQLRETURN {
    if buffer_length < 0 {
        return SQL_ERROR;
    }
    // SAFETY: the application passes a buffer of buffer_length bytes, or null, and a writable length or null.
    unsafe {
        let (written, len) = write_text(
            s,
            char_type,
            character_attribute_ptr,
            buffer_length as usize,
        );
        write_if_not_null(string_length, len as SQLSMALLINT);
        if !character_attribute_ptr.is_null() && written < len {
            return SQL_SUCCESS_WITH_INFO;
        }
    }
    SQL_SUCCESS
}

#[allow(clippy::too_many_arguments)]
unsafe fn get_diag_field_internal(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    diag_identifier: SQLSMALLINT,
    diag_info_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    char_type: CharType,
) -> SQLRETURN {
    if OdbcHandleType::try_from(handle_type).is_err() {
        return SQL_ERROR;
    }
    // SAFETY: the application passes its handle and a buffer for the field.
    unsafe {
        let hdl: &mut OdbcHandle = try_handle!(convert_handle(handle));
        let is_stmt = hdl.handle_type == OdbcHandleType::Stmt;
        let diagnostic = &hdl.odbc_diagnostic;
        let write_string = |s: &str| {
            write_string_diag(
                s,
                char_type,
                diag_info_ptr,
                buffer_length,
                string_length_ptr,
            )
        };

        if let Some(ret) = header_field(
            diagnostic,
            is_stmt,
            diag_identifier,
            diag_info_ptr,
            write_string,
        ) {
            return ret;
        }

        // verify identifier and record index
        if !OdbcDiagnostic::is_diag_record_field(diag_identifier) || rec_number <= 0 {
            return SQL_ERROR;
        }

        let rec_idx = SQLINTEGER::from(rec_number - 1);
        if !diagnostic.verify_record_index(rec_idx) {
            return SQL_ERROR;
        }

        let rec_idx = rec_idx as usize;
        let diag_record = &diagnostic.diag_records[rec_idx];

        record_field(
            diag_record,
            is_stmt,
            diag_identifier,
            diag_info_ptr,
            write_string,
        )
    }
}

// None for a record field.
unsafe fn header_field(
    diagnostic: &OdbcDiagnostic,
    is_stmt: bool,
    diag_identifier: SQLSMALLINT,
    diag_info_ptr: SQLPOINTER,
    write_string: impl Fn(&str) -> SQLRETURN,
) -> Option<SQLRETURN> {
    // SAFETY: the application passes a buffer for the field.
    unsafe {
        let ret = match diag_identifier {
            SQL_DIAG_CURSOR_ROW_COUNT if is_stmt => {
                store(diag_info_ptr, diagnostic.header.sql_diag_cursor_row_count);
                SQL_SUCCESS
            }
            SQL_DIAG_DYNAMIC_FUNCTION if is_stmt => {
                write_string(diagnostic.get_diag_dynamic_function())
            }
            SQL_DIAG_DYNAMIC_FUNCTION_CODE if is_stmt => {
                store(
                    diag_info_ptr,
                    diagnostic.header.sql_diag_dynamic_function_code,
                );
                SQL_SUCCESS
            }
            // these fields are available only for statement handles
            SQL_DIAG_CURSOR_ROW_COUNT
            | SQL_DIAG_DYNAMIC_FUNCTION
            | SQL_DIAG_DYNAMIC_FUNCTION_CODE
            | SQL_DIAG_ROW_COUNT
                if !is_stmt =>
            {
                SQL_ERROR
            }
            SQL_DIAG_NUMBER => {
                store(diag_info_ptr, diagnostic.diag_records.len() as SQLINTEGER);
                SQL_SUCCESS
            }
            SQL_DIAG_RETURNCODE => {
                store(diag_info_ptr, diagnostic.header.sql_diag_return_code);
                SQL_SUCCESS
            }
            SQL_DIAG_ROW_COUNT => {
                // the return code, not a row count
                store(
                    diag_info_ptr,
                    diagnostic.header.sql_diag_return_code as SQLLEN,
                );
                SQL_SUCCESS
            }
            _ => return None,
        };
        Some(ret)
    }
}

unsafe fn record_field(
    diag_record: &DiagRecord,
    is_stmt: bool,
    diag_identifier: SQLSMALLINT,
    diag_info_ptr: SQLPOINTER,
    write_string: impl Fn(&str) -> SQLRETURN,
) -> SQLRETURN {
    // SAFETY: the application passes a buffer for the field.
    unsafe {
        match diag_identifier {
            SQL_DIAG_CLASS_ORIGIN => write_string(diag_record.class_origin()),
            SQL_DIAG_COLUMN_NUMBER => {
                if !is_stmt {
                    return SQL_ERROR;
                }
                store(diag_info_ptr, diag_record.sql_diag_column_number);
                SQL_SUCCESS
            }
            // connection names are not supported
            SQL_DIAG_CONNECTION_NAME => write_string(""),
            SQL_DIAG_MESSAGE_TEXT => write_string(&diag_record.sql_diag_message_text),
            SQL_DIAG_NATIVE => {
                store(diag_info_ptr, diag_record.sql_diag_native);
                SQL_SUCCESS
            }
            SQL_DIAG_ROW_NUMBER => {
                if !is_stmt {
                    return SQL_ERROR;
                }
                store(diag_info_ptr, diag_record.sql_diag_row_number);
                SQL_SUCCESS
            }
            SQL_DIAG_SERVER_NAME => write_string(&diag_record.sql_diag_server_name),
            SQL_DIAG_SQLSTATE => write_string(diag_record.sql_diag_sqlstate.code()),
            SQL_DIAG_SUBCLASS_ORIGIN => write_string(diag_record.subclass_origin()),
            _ => SQL_ERROR,
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDiagField(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    diag_identifier: SQLSMALLINT,
    diag_info_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(handle, "SQLGetDiagField", || unsafe {
        get_diag_field_internal(
            handle_type,
            handle,
            rec_number,
            diag_identifier,
            diag_info_ptr,
            buffer_length,
            string_length_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDiagFieldW(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    diag_identifier: SQLSMALLINT,
    diag_info_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(handle, "SQLGetDiagFieldW", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let ret = get_diag_field_internal(
                handle_type,
                handle,
                rec_number,
                diag_identifier,
                diag_info_ptr,
                buffer_length,
                string_length_ptr,
                CharType::Wide,
            );
            // the length in bytes, also multiplied for the fields that are not strings
            if SQL_SUCCEEDED(ret) && !string_length_ptr.is_null() {
                *string_length_ptr =
                    (*string_length_ptr).wrapping_mul(size_of::<SQLWCHAR>() as SQLSMALLINT);
            }
            ret
        }
    })
}

// Reports the full length, so that the caller can retry with a larger buffer; SQL_SUCCESS_WITH_INFO when truncated.
unsafe fn write_string_with_len_in_chars(
    msg: &str,
    char_type: CharType,
    message_text: SQLPOINTER,
    buffer_length_chars: SQLSMALLINT,
    text_length_chars_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes a buffer of buffer_length_chars characters, or null.
    unsafe {
        let (len_chars, total) = match char_type {
            CharType::Narrow => {
                let written = if buffer_length_chars > 0 {
                    write_string_utf8(
                        msg.as_bytes(),
                        message_text.cast(),
                        buffer_length_chars as usize,
                    )
                } else {
                    0
                };
                (written, msg.len())
            }
            CharType::Wide => {
                let utf16: Vec<SQLWCHAR> = msg.encode_utf16().collect();
                let mut written = 0;
                if !message_text.is_null() && buffer_length_chars > 0 {
                    written = utf16.len().min(buffer_length_chars as usize - 1);
                    let out = message_text.cast::<SQLWCHAR>();
                    std::ptr::copy_nonoverlapping(utf16.as_ptr(), out, written);
                    *out.add(written) = 0;
                }
                (written, utf16.len())
            }
        };
        write_if_not_null(
            text_length_chars_ptr,
            total.min(SQLSMALLINT::MAX as usize) as SQLSMALLINT,
        );
        if len_chars < total {
            SQL_SUCCESS_WITH_INFO
        } else {
            SQL_SUCCESS
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn get_diag_rec_internal(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    sql_state: SQLPOINTER,
    native_error_ptr: *mut SQLINTEGER,
    message_text: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    text_length_ptr: *mut SQLSMALLINT,
    char_type: CharType,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    unsafe {
        let hdl: &mut OdbcHandle = try_handle!(convert_handle(handle));
        let write_message = |msg: &str| {
            write_string_with_len_in_chars(
                msg,
                char_type,
                message_text,
                buffer_length,
                text_length_ptr,
            )
        };
        let Ok(target_type) = OdbcHandleType::try_from(handle_type) else {
            return SQL_INVALID_HANDLE;
        };
        if hdl.handle_type != target_type {
            write_message(&format!(
                "Handle type {} mismatch with {}",
                hdl.handle_type.as_str(),
                target_type.as_str()
            ));
            // the error message was written to the message text
            return SQL_SUCCESS;
        }
        if rec_number <= 0 {
            write_message("Record number is less than 1");
            return SQL_SUCCESS;
        }
        if buffer_length < 0 {
            write_message("Buffer length is negative");
            return SQL_SUCCESS;
        }

        let diagnostic = &hdl.odbc_diagnostic;
        if rec_number as usize > diagnostic.diag_records.len() {
            return SQL_NO_DATA;
        }

        let diag_record = &diagnostic.diag_records[rec_number as usize - 1];
        if !sql_state.is_null() {
            write_string_with_len_in_chars(
                diag_record.sql_diag_sqlstate.code(),
                char_type,
                sql_state,
                6,
                std::ptr::null_mut(),
            );
        }
        store(native_error_ptr.cast(), diag_record.sql_diag_native);
        // reading a record must not change the diagnostics: driver managers fetch the same record again with a larger
        // buffer when the message is truncated
        write_message(&diag_record.sql_diag_message_text)
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDiagRec(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    sql_state: *mut SQLCHAR,
    native_error_ptr: *mut SQLINTEGER,
    message_text: *mut SQLCHAR,
    buffer_length: SQLSMALLINT,
    text_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(handle, "SQLGetDiagRec", || unsafe {
        get_diag_rec_internal(
            handle_type,
            handle,
            rec_number,
            sql_state.cast(),
            native_error_ptr,
            message_text.cast(),
            buffer_length,
            text_length_ptr,
            CharType::Narrow,
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDiagRecW(
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
    rec_number: SQLSMALLINT,
    sql_state: *mut SQLWCHAR,
    native_error_ptr: *mut SQLINTEGER,
    message_text: *mut SQLWCHAR,
    buffer_length: SQLSMALLINT,
    text_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(handle, "SQLGetDiagRecW", || unsafe {
        get_diag_rec_internal(
            handle_type,
            handle,
            rec_number,
            sql_state.cast(),
            native_error_ptr,
            message_text.cast(),
            buffer_length,
            text_length_ptr,
            CharType::Wide,
        )
    })
}
