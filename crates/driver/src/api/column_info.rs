use duckdb_neo::{logical_type::LogicalTypeID, query_result::ResultType};
use odbc_defs::*;

use crate::api_info;
use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{convert_hstmt_prepared, set_diagnostic_record, try_handle};
use crate::handles::OdbcHandleStmt;
use crate::odbc_utils::{write_if_not_null, write_string_utf8, write_string_utf16};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CharType {
    Narrow,
    Wide,
}

// Truncates with 01004; `string_length` gets the length in characters.
unsafe fn write_string_col(
    caller_name: &str,
    hstmt: &mut OdbcHandleStmt,
    s: &str,
    char_type: CharType,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length: *mut SQLSMALLINT,
) -> SQLRETURN {
    if buffer_length < 0 {
        return hstmt.set_diag(
            SQL_ERROR,
            caller_name,
            "Invalid string or buffer length",
            SqlState::ST_HY090,
        );
    }
    // SAFETY: the application passes a buffer of buffer_length bytes, or null, and a writable length or null.
    let (written, len) = unsafe {
        let (written, len) = match char_type {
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
        };
        write_if_not_null(string_length, len as SQLSMALLINT);
        (written, len)
    };
    if !character_attribute_ptr.is_null() && written < len {
        // the diagnostic of the wide variant has no data source
        let data_source = if char_type == CharType::Narrow {
            hstmt.data_source_name()
        } else {
            String::new()
        };
        return set_diagnostic_record(
            hstmt,
            SQL_SUCCESS_WITH_INFO,
            caller_name,
            "String data, right truncated",
            SqlState::ST_01004,
            &data_source,
        );
    }
    SQL_SUCCESS
}

#[allow(clippy::too_many_arguments)]
unsafe fn describe_col_internal(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    column_name: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    name_length_ptr: *mut SQLSMALLINT,
    data_type_ptr: *mut SQLSMALLINT,
    column_size_ptr: *mut SQLULEN,
    decimal_digits_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
    char_type: CharType,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    unsafe {
        let hstmt = try_handle!(convert_hstmt_prepared(statement_handle));
        let column_number = usize::from(column_number);
        if column_number < 1 || column_number > hstmt.row_desc.ird().get_record_count() {
            return SQL_ERROR;
        }
        let desc_record = hstmt.row_desc.ird_mut().get_desc_record(column_number - 1);
        let name = desc_record.sql_desc_name.clone();
        let col_type = desc_record.logical_type.clone();
        let ret = write_string_col(
            "SQLDescribeCol",
            hstmt,
            &name,
            char_type,
            column_name,
            buffer_length,
            name_length_ptr,
        );

        write_if_not_null(data_type_ptr, api_info::find_related_sql_type(col_type.id));
        write_if_not_null(
            column_size_ptr,
            api_info::get_column_size(&col_type) as SQLULEN,
        );
        let decimal_digits = if col_type.id == LogicalTypeID::Decimal {
            api_info::saturate_to_small_int(u64::from(col_type.decimal_scale))
        } else {
            match api_info::find_related_sql_type(col_type.id) {
                SQL_TYPE_TIME | SQL_TYPE_TIMESTAMP => {
                    SQLSMALLINT::from(api_info::get_temporal_precision(col_type.id))
                }
                _ => 0,
            }
        };
        write_if_not_null(decimal_digits_ptr, decimal_digits);
        write_if_not_null(nullable_ptr, SQL_NULLABLE_UNKNOWN);
        ret
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDescribeCol(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    column_name: *mut SQLCHAR,
    buffer_length: SQLSMALLINT,
    name_length_ptr: *mut SQLSMALLINT,
    data_type_ptr: *mut SQLSMALLINT,
    column_size_ptr: *mut SQLULEN,
    decimal_digits_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLDescribeCol", || unsafe {
        describe_col_internal(
            statement_handle,
            column_number,
            column_name.cast(),
            buffer_length,
            name_length_ptr,
            data_type_ptr,
            column_size_ptr,
            decimal_digits_ptr,
            nullable_ptr,
            CharType::Narrow,
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDescribeColW(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    column_name: *mut SQLWCHAR,
    buffer_length: SQLSMALLINT,
    name_length_ptr: *mut SQLSMALLINT,
    data_type_ptr: *mut SQLSMALLINT,
    column_size_ptr: *mut SQLULEN,
    decimal_digits_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // the buffer length is in characters
    let buffer_length_bytes = buffer_length.wrapping_mul(size_of::<SQLWCHAR>() as SQLSMALLINT);
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLDescribeColW", || unsafe {
        describe_col_internal(
            statement_handle,
            column_number,
            column_name.cast(),
            buffer_length_bytes,
            name_length_ptr,
            data_type_ptr,
            column_size_ptr,
            decimal_digits_ptr,
            nullable_ptr,
            CharType::Wide,
        )
    })
}

// HY013 when there is no pointer.
unsafe fn set_numeric_attribute_ptr(
    hstmt: &mut OdbcHandleStmt,
    val: SQLLEN,
    numeric_attribute_ptr: *mut SQLLEN,
) -> SQLRETURN {
    if !numeric_attribute_ptr.is_null() {
        // SAFETY: the application passes a writable SQLLEN.
        unsafe { numeric_attribute_ptr.write_unaligned(val) };
        return SQL_SUCCESS;
    }
    hstmt.set_diag(
        SQL_ERROR,
        "SQLColAttribute(s)",
        "Memory management error; numeric attribute pointer is null",
        SqlState::ST_HY013,
    )
}

#[allow(clippy::too_many_arguments)]
unsafe fn col_attribute_internal(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    field_identifier: SQLUSMALLINT,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    numeric_attribute_ptr: *mut SQLLEN,
    char_type: CharType,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    unsafe {
        let hstmt = try_handle!(convert_hstmt_prepared(statement_handle));
        const COMPONENT: &str = "SQLColAttribute(s)";
        let field = field_identifier as SQLSMALLINT;
        if field != SQL_DESC_COUNT && hstmt.has_result && hstmt.result_type == ResultType::Nothing {
            return hstmt.set_diag(
                SQL_ERROR,
                COMPONENT,
                "Prepared statement not a cursor-specification",
                SqlState::ST_07005,
            );
        }
        let record_count = hstmt.row_desc.ird().get_record_count();
        // SQL_DESC_TYPE and SQL_DESC_OCTET_LENGTH should return values for column 0
        if column_number < 1 || usize::from(column_number) > record_count {
            return hstmt.set_diag(
                SQL_ERROR,
                COMPONENT,
                "Invalid descriptor index",
                SqlState::ST_07009,
            );
        }
        let record_idx = usize::from(column_number) - 1;
        // taken out of the IRD while the statement's diagnostics change, put back below
        let record = std::mem::take(hstmt.row_desc.ird_mut().get_desc_record(record_idx));
        let numeric = |hstmt: &mut OdbcHandleStmt, val: SQLLEN| {
            set_numeric_attribute_ptr(hstmt, val, numeric_attribute_ptr)
        };
        let string = |hstmt: &mut OdbcHandleStmt, s: &str| {
            write_string_col(
                COMPONENT,
                hstmt,
                s,
                char_type,
                character_attribute_ptr,
                buffer_length,
                string_length_ptr,
            )
        };
        let is_decimal = record.logical_type.id == LogicalTypeID::Decimal;

        let mut attribute = || match field {
            SQL_DESC_AUTO_UNIQUE_VALUE => {
                if numeric(hstmt, SQLLEN::from(record.sql_desc_auto_unique_value)) == SQL_ERROR {
                    return SQL_ERROR;
                }
                hstmt.set_diag(
                    SQL_SUCCESS_WITH_INFO,
                    COMPONENT,
                    "DuckDB does not support autoincrementing columns",
                    SqlState::ST_HYC00,
                )
            }
            SQL_DESC_BASE_COLUMN_NAME => string(hstmt, &record.sql_desc_base_column_name),
            // not known for a result column (nor in fill_ird)
            SQL_DESC_TABLE_NAME | SQL_DESC_BASE_TABLE_NAME => hstmt.set_diag(
                SQL_ERROR,
                COMPONENT,
                "Driver not capable",
                SqlState::ST_HYC00,
            ),
            // DuckDB is case insensitive
            SQL_DESC_CASE_SENSITIVE => numeric(hstmt, record.sql_desc_case_sensitive as SQLLEN),
            SQL_DESC_CATALOG_NAME => string(hstmt, &record.sql_desc_catalog_name),
            SQL_DESC_CONCISE_TYPE => numeric(hstmt, SQLLEN::from(record.sql_desc_concise_type)),
            f if f == SQL_COLUMN_COUNT as SQLSMALLINT || f == SQL_DESC_COUNT => {
                numeric(hstmt, record_count as SQLLEN)
            }
            SQL_DESC_DISPLAY_SIZE => {
                let ret = numeric(hstmt, record.sql_desc_display_size as SQLLEN);
                if record.sql_desc_display_size == 0 {
                    return hstmt.set_diag(
                        SQL_SUCCESS_WITH_INFO,
                        COMPONENT,
                        "Cannot determine the column or parameter length of variable types",
                        SqlState::ST_01000,
                    );
                }
                ret
            }
            SQL_DESC_FIXED_PREC_SCALE => {
                numeric(hstmt, SQLLEN::from(record.sql_desc_fixed_prec_scale))
            }
            SQL_DESC_LABEL => string(hstmt, &record.sql_desc_label),
            f if f == SQL_COLUMN_LENGTH as SQLSMALLINT || f == SQL_DESC_LENGTH => {
                numeric(hstmt, record.sql_desc_length as SQLLEN)
            }
            SQL_DESC_LITERAL_PREFIX => string(hstmt, &record.sql_desc_literal_prefix),
            SQL_DESC_LITERAL_SUFFIX => string(hstmt, &record.sql_desc_literal_suffix),
            SQL_DESC_LOCAL_TYPE_NAME => string(hstmt, &record.sql_desc_local_type_name),
            f if f == SQL_COLUMN_NAME as SQLSMALLINT || f == SQL_DESC_NAME => {
                string(hstmt, &record.sql_desc_name)
            }
            f if f == SQL_COLUMN_NULLABLE as SQLSMALLINT || f == SQL_DESC_NULLABLE => {
                numeric(hstmt, SQLLEN::from(record.sql_desc_nullable))
            }
            SQL_DESC_NUM_PREC_RADIX => numeric(hstmt, record.sql_desc_num_prec_radix as SQLLEN),
            SQL_DESC_OCTET_LENGTH => numeric(hstmt, record.sql_desc_octet_length),
            f if f == SQL_COLUMN_PRECISION as SQLSMALLINT || f == SQL_DESC_PRECISION => {
                if is_decimal {
                    // the attribute is a SQLLEN, which holds the width of a wide DECIMAL that the SQLSMALLINT field
                    // does not
                    return numeric(hstmt, record.logical_type.decimal_width as SQLLEN);
                }
                numeric(hstmt, SQLLEN::from(record.sql_desc_precision))
            }
            f if f == SQL_COLUMN_SCALE as SQLSMALLINT || f == SQL_DESC_SCALE => {
                if is_decimal {
                    return numeric(hstmt, record.logical_type.decimal_scale as SQLLEN);
                }
                if record.sql_desc_scale == -1 {
                    let ret = numeric(hstmt, SQL_NO_TOTAL);
                    if SQL_SUCCEEDED(ret) {
                        return hstmt.set_diag(
                            SQL_SUCCESS_WITH_INFO,
                            COMPONENT,
                            "SQL_NO_TOTAL: Scale is undefined for this column data type",
                            SqlState::ST_01000,
                        );
                    }
                    return ret;
                }
                numeric(hstmt, SQLLEN::from(record.sql_desc_scale))
            }
            SQL_DESC_SCHEMA_NAME => string(hstmt, &record.sql_desc_schema_name),
            SQL_DESC_SEARCHABLE => numeric(hstmt, SQLLEN::from(record.sql_desc_searchable)),
            SQL_DESC_TYPE => numeric(hstmt, SQLLEN::from(record.sql_desc_type)),
            SQL_DESC_TYPE_NAME => string(hstmt, &record.sql_desc_type_name),
            SQL_DESC_UNNAMED => numeric(hstmt, SQLLEN::from(record.sql_desc_unnamed)),
            SQL_DESC_UNSIGNED => numeric(hstmt, SQLLEN::from(record.sql_desc_unsigned)),
            SQL_DESC_UPDATABLE => numeric(hstmt, SQLLEN::from(record.sql_desc_updatable)),
            _ => hstmt.set_diag(
                SQL_ERROR,
                COMPONENT,
                "Invalid descriptor field identifier",
                SqlState::ST_HY091,
            ),
        };
        let ret = attribute();
        *hstmt.row_desc.ird_mut().get_desc_record(record_idx) = record;
        ret
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColAttribute(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    field_identifier: SQLUSMALLINT,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    numeric_attribute_ptr: *mut SQLLEN,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLColAttribute", || unsafe {
        col_attribute_internal(
            statement_handle,
            column_number,
            field_identifier,
            character_attribute_ptr,
            buffer_length,
            string_length_ptr,
            numeric_attribute_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColAttributeW(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    field_identifier: SQLUSMALLINT,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    numeric_attribute_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLColAttributeW", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let ret = col_attribute_internal(
                statement_handle,
                column_number,
                field_identifier,
                character_attribute_ptr,
                buffer_length,
                string_length_ptr,
                numeric_attribute_ptr,
                CharType::Wide,
            );
            // the length in bytes, also multiplied for the attributes that are not strings
            if SQL_SUCCEEDED(ret) && !string_length_ptr.is_null() {
                *string_length_ptr =
                    (*string_length_ptr).wrapping_mul(size_of::<SQLWCHAR>() as SQLSMALLINT);
            }
            ret
        }
    })
}

/// Deprecated: SQLColAttribute.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColAttributes(
    statement_handle: SQLHSTMT,
    column_number: SQLUSMALLINT,
    field_identifier: SQLUSMALLINT,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    numeric_attribute_ptr: *mut SQLLEN,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(statement_handle, "SQLColAttributes", || unsafe {
        col_attribute_internal(
            statement_handle,
            column_number,
            field_identifier,
            character_attribute_ptr,
            buffer_length,
            string_length_ptr,
            numeric_attribute_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLNumResultCols(
    statement_handle: SQLHSTMT,
    column_count_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLNumResultCols", || {
        // SAFETY: the application passes its handle.
        let hstmt = try_handle!(unsafe { convert_hstmt_prepared(statement_handle) });
        if column_count_ptr.is_null() {
            return SQL_ERROR;
        }
        let count = if hstmt.returns_rows() {
            hstmt.row_desc.ird().get_record_count() as SQLSMALLINT
        } else {
            0
        };
        // SAFETY: checked above.
        unsafe { column_count_ptr.write_unaligned(count) };
        SQL_SUCCESS
    })
}
