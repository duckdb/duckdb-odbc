use odbc_defs::*;

use crate::api_info;
use crate::descriptor::OdbcHandleDesc;
use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_descriptor, set_diagnostic_record, try_handle, typed_handle_ptr,
};
use crate::handles::OdbcHandleType;
use crate::odbc_utils::{store, write_if_not_null, write_string_utf8, write_string_utf16};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CharType {
    Narrow,
    Wide,
}

// Written as the C type SQLGetDescField specifies for the field.
enum DescValue {
    SmallInt(SQLSMALLINT),
    Integer(SQLINTEGER),
    Len(SQLLEN),
    ULen(SQLULEN),
    Pointer(SQLPOINTER),
    Str(String),
}

// Truncates with 01004; `write_length` gets the length in characters.
unsafe fn write_string_desc(
    caller_name: &str,
    desc: &mut OdbcHandleDesc,
    s: &str,
    char_type: CharType,
    character_attribute_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    write_length: impl FnOnce(usize),
) -> SQLRETURN {
    if buffer_length < 0 {
        return set_diagnostic_record(
            desc,
            SQL_ERROR,
            caller_name,
            "Invalid string or buffer length",
            SqlState::ST_HY090,
            "",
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
    write_length(len);
    if !character_attribute_ptr.is_null() && written < len {
        return set_diagnostic_record(
            desc,
            SQL_SUCCESS_WITH_INFO,
            caller_name,
            "String data, right truncated",
            SqlState::ST_01004,
            "",
        );
    }
    SQL_SUCCESS
}

//===--------------------------------------------------------------------===//
// SQLGetDescField
//===--------------------------------------------------------------------===//

unsafe fn get_desc_field_internal(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    field_identifier: SQLSMALLINT,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
    char_type: CharType,
) -> SQLRETURN {
    use DescValue::*;

    // SAFETY: the application passes its handle.
    let desc = try_handle!(unsafe { convert_descriptor(descriptor_handle) });

    if api_info::is_numeric_descriptor_field(field_identifier) && value_ptr.is_null() {
        let dsn = desc.data_source_name();
        return set_diagnostic_record(
            desc,
            SQL_ERROR,
            "SQLGetDescField",
            "Invalid null value pointer for descriptor numeric field",
            SqlState::ST_HY009,
            &dsn,
        );
    }

    let is_id = desc.is_id();
    let is_ad = desc.is_ad();
    let is_ird = desc.is_ird();
    let is_ipd = desc.is_ipd();

    // descriptor header fields
    let header = &desc.header;
    let header_value = match field_identifier {
        SQL_DESC_ALLOC_TYPE => Some((true, SmallInt(header.sql_desc_alloc_type))),
        SQL_DESC_ARRAY_SIZE => Some((!is_id, ULen(header.sql_desc_array_size))),
        SQL_DESC_ARRAY_STATUS_PTR => Some((true, Pointer(header.sql_desc_array_status_ptr.cast()))),
        SQL_DESC_BIND_OFFSET_PTR => Some((!is_id, Pointer(header.sql_desc_bind_offset_ptr.cast()))),
        SQL_DESC_BIND_TYPE => Some((!is_id, Integer(header.sql_desc_bind_type))),
        SQL_DESC_COUNT => Some((true, SmallInt(header.sql_desc_count))),
        SQL_DESC_ROWS_PROCESSED_PTR => {
            Some((!is_ad, Pointer(header.sql_desc_rows_processed_ptr.cast())))
        }
        _ => None,
    };

    let (allowed, value) = match header_value {
        Some(header_value) => header_value,
        None => {
            let rec_count = desc.records.len();
            if rec_number <= 0 || rec_number as usize > rec_count {
                let dsn = desc.data_source_name();
                return set_diagnostic_record(
                    desc,
                    SQL_ERROR,
                    "SQLGetDescField",
                    "Invalid descriptor index",
                    SqlState::ST_07009,
                    &dsn,
                );
            }
            let rec = &desc.records[(rec_number - 1) as usize];

            // descriptor record fields
            match field_identifier {
                // DuckDB has no auto-incrementing columns
                SQL_DESC_AUTO_UNIQUE_VALUE => (is_ird, Integer(SQLINTEGER::from(SQL_FALSE))),
                SQL_DESC_BASE_COLUMN_NAME => (is_ird, Str(rec.sql_desc_base_column_name.clone())),
                SQL_DESC_BASE_TABLE_NAME => (is_ird, Str(rec.sql_desc_base_table_name.clone())),
                SQL_DESC_CASE_SENSITIVE => (is_ird, Integer(rec.sql_desc_case_sensitive)),
                SQL_DESC_CATALOG_NAME => (is_ird, Str(rec.sql_desc_catalog_name.clone())),
                SQL_DESC_CONCISE_TYPE => (true, SmallInt(rec.sql_desc_concise_type)),
                SQL_DESC_DATA_PTR => (!is_id, Pointer(rec.sql_desc_data_ptr)),
                SQL_DESC_DATETIME_INTERVAL_CODE => {
                    (true, SmallInt(rec.sql_desc_datetime_interval_code))
                }
                SQL_DESC_DATETIME_INTERVAL_PRECISION => {
                    (true, Integer(rec.sql_desc_datetime_interval_precision))
                }
                SQL_DESC_DISPLAY_SIZE => (is_ird, Len(rec.sql_desc_display_size as SQLLEN)),
                SQL_DESC_FIXED_PREC_SCALE => (is_ird, SmallInt(rec.sql_desc_fixed_prec_scale)),
                SQL_DESC_INDICATOR_PTR => (!is_id, Pointer(rec.sql_desc_indicator_ptr.cast())),
                SQL_DESC_LABEL => (is_ird, Str(rec.sql_desc_label.clone())),
                SQL_DESC_LENGTH => (true, ULen(rec.sql_desc_length)),
                SQL_DESC_LITERAL_PREFIX => (is_ird, Str(rec.sql_desc_literal_prefix.clone())),
                SQL_DESC_LITERAL_SUFFIX => (is_ird, Str(rec.sql_desc_literal_suffix.clone())),
                SQL_DESC_LOCAL_TYPE_NAME => (!is_ad, Str(rec.sql_desc_local_type_name.clone())),
                SQL_DESC_NAME => (!is_ad, Str(rec.sql_desc_name.clone())),
                SQL_DESC_NULLABLE => (is_ad, SmallInt(rec.sql_desc_nullable)),
                SQL_DESC_NUM_PREC_RADIX => (true, Integer(rec.sql_desc_num_prec_radix)),
                SQL_DESC_OCTET_LENGTH => (true, Len(rec.sql_desc_octet_length)),
                SQL_DESC_OCTET_LENGTH_PTR => {
                    (!is_id, Pointer(rec.sql_desc_octet_length_ptr.cast()))
                }
                SQL_DESC_PARAMETER_TYPE => (is_ipd, SmallInt(rec.sql_desc_parameter_type)),
                SQL_DESC_PRECISION => (true, SmallInt(rec.sql_desc_precision)),
                SQL_DESC_ROWVER => (is_ad, SmallInt(rec.sql_desc_rowver)),
                SQL_DESC_SCALE => (true, SmallInt(rec.sql_desc_scale)),
                SQL_DESC_SCHEMA_NAME => (is_ird, Str(rec.sql_desc_schema_name.clone())),
                SQL_DESC_SEARCHABLE => (is_ird, SmallInt(rec.sql_desc_searchable)),
                SQL_DESC_TABLE_NAME => (is_ird, Str(rec.sql_desc_table_name.clone())),
                SQL_DESC_TYPE => (true, SmallInt(rec.sql_desc_type)),
                SQL_DESC_TYPE_NAME => (!is_ad, Str(rec.sql_desc_type_name.clone())),
                SQL_DESC_UNNAMED => (is_ad, SmallInt(rec.sql_desc_unnamed)),
                SQL_DESC_UNSIGNED => (is_ad, SmallInt(rec.sql_desc_unsigned)),
                SQL_DESC_UPDATABLE => (is_ird, SmallInt(rec.sql_desc_updatable)),
                _ => (false, SmallInt(0)),
            }
        }
    };
    if !allowed {
        return desc.return_invalid_field_identifier(false);
    }

    // SAFETY: the application passes a buffer for the field's type (null was rejected for numeric fields), and a
    // writable length or null.
    unsafe {
        match value {
            SmallInt(v) => store(value_ptr, v),
            Integer(v) => store(value_ptr, v),
            Len(v) => store(value_ptr, v),
            ULen(v) => store(value_ptr, v),
            Pointer(v) => store(value_ptr, v),
            Str(s) => {
                return write_string_desc(
                    "SQLGetDescField",
                    desc,
                    &s,
                    char_type,
                    value_ptr,
                    buffer_length,
                    |len| write_if_not_null(string_length_ptr, len as SQLINTEGER),
                );
            }
        }
    }
    SQL_SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDescField(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    field_identifier: SQLSMALLINT,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(descriptor_handle, "SQLGetDescField", || unsafe {
        get_desc_field_internal(
            descriptor_handle,
            rec_number,
            field_identifier,
            value_ptr,
            buffer_length,
            string_length_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDescFieldW(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    field_identifier: SQLSMALLINT,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
    string_length_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    guarded_on(descriptor_handle, "SQLGetDescFieldW", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let ret = get_desc_field_internal(
                descriptor_handle,
                rec_number,
                field_identifier,
                value_ptr,
                buffer_length,
                string_length_ptr,
                CharType::Wide,
            );
            // the length in bytes, also scaling what a numeric field left there
            if SQL_SUCCEEDED(ret) && !string_length_ptr.is_null() {
                let len = string_length_ptr.read_unaligned();
                string_length_ptr
                    .write_unaligned(len.wrapping_mul(size_of::<SQLWCHAR>() as SQLINTEGER));
            }
            ret
        }
    })
}

//===--------------------------------------------------------------------===//
// SQLSetDescField
//===--------------------------------------------------------------------===//

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetDescField(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    field_identifier: SQLSMALLINT,
    value_ptr: SQLPOINTER,
    buffer_length: SQLINTEGER,
) -> SQLRETURN {
    guarded_on(descriptor_handle, "SQLSetDescField", || {
        // SAFETY: the application passes its handle, and a string of buffer_length bytes for a string field.
        unsafe {
            let desc = try_handle!(convert_descriptor(descriptor_handle));
            desc.set_desc_field(rec_number, field_identifier, value_ptr, buffer_length)
        }
    })
}

//===--------------------------------------------------------------------===//
// SQLGetDescRec
//===--------------------------------------------------------------------===//

#[allow(clippy::too_many_arguments)]
unsafe fn get_desc_rec_internal(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    name: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    type_ptr: *mut SQLSMALLINT,
    sub_type_ptr: *mut SQLSMALLINT,
    length_ptr: *mut SQLLEN,
    precision_ptr: *mut SQLSMALLINT,
    scale_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
    char_type: CharType,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    unsafe {
        let desc = try_handle!(convert_descriptor(descriptor_handle));

        // record 0, the bookmark record, is not supported
        if rec_number < 1 {
            return SQL_ERROR;
        }
        if rec_number > desc.header.sql_desc_count {
            return SQL_NO_DATA;
        }
        if desc.is_ird() && (*desc.stmt).is_prepared() {
            return SQL_NO_DATA;
        }

        let desc_record = desc.get_desc_record((rec_number - 1) as usize).clone();
        let sql_type = desc_record.sql_desc_type;

        let ret = write_string_desc(
            "SQLGetDescField",
            desc,
            &desc_record.sql_desc_name,
            char_type,
            name,
            SQLINTEGER::from(buffer_length),
            |len| write_if_not_null(string_length_ptr, len as SQLSMALLINT),
        );
        write_if_not_null(type_ptr, sql_type);
        if sql_type == SQL_DATETIME || sql_type == SQL_INTERVAL {
            write_if_not_null(sub_type_ptr, desc_record.sql_desc_datetime_interval_code);
        }
        write_if_not_null(length_ptr, desc_record.sql_desc_octet_length);
        write_if_not_null(precision_ptr, desc_record.sql_desc_precision);
        write_if_not_null(scale_ptr, desc_record.sql_desc_scale);
        write_if_not_null(nullable_ptr, desc_record.sql_desc_nullable);
        ret
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDescRec(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    name: *mut SQLCHAR,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    type_ptr: *mut SQLSMALLINT,
    sub_type_ptr: *mut SQLSMALLINT,
    length_ptr: *mut SQLLEN,
    precision_ptr: *mut SQLSMALLINT,
    scale_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(descriptor_handle, "SQLGetDescRec", || unsafe {
        get_desc_rec_internal(
            descriptor_handle,
            rec_number,
            name.cast(),
            buffer_length,
            string_length_ptr,
            type_ptr,
            sub_type_ptr,
            length_ptr,
            precision_ptr,
            scale_ptr,
            nullable_ptr,
            CharType::Narrow,
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetDescRecW(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    name: *mut SQLWCHAR,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    type_ptr: *mut SQLSMALLINT,
    sub_type_ptr: *mut SQLSMALLINT,
    length_ptr: *mut SQLLEN,
    precision_ptr: *mut SQLSMALLINT,
    scale_ptr: *mut SQLSMALLINT,
    nullable_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(descriptor_handle, "SQLGetDescRecW", || unsafe {
        get_desc_rec_internal(
            descriptor_handle,
            rec_number,
            name.cast(),
            buffer_length,
            string_length_ptr,
            type_ptr,
            sub_type_ptr,
            length_ptr,
            precision_ptr,
            scale_ptr,
            nullable_ptr,
            CharType::Wide,
        )
    })
}

//===--------------------------------------------------------------------===//
// SQLSetDescRec
//===--------------------------------------------------------------------===//

#[allow(clippy::too_many_arguments)]
unsafe fn set_desc_rec_internal(
    desc: &mut OdbcHandleDesc,
    rec_number: SQLSMALLINT,
    type_: SQLSMALLINT,
    sub_type: SQLSMALLINT,
    length: SQLLEN,
    precision: SQLSMALLINT,
    scale: SQLSMALLINT,
    data_ptr: SQLPOINTER,
    string_length_ptr: *mut SQLLEN,
    indicator_ptr: *mut SQLLEN,
) -> SQLRETURN {
    if desc.is_ird() {
        let dsn = desc.data_source_name();
        return set_diagnostic_record(
            desc,
            SQL_ERROR,
            "SQLSetDescRec",
            "Cannot modify an implementation row descriptor",
            SqlState::ST_HY016,
            &dsn,
        );
    }
    if rec_number <= 0 {
        let dsn = desc.data_source_name();
        return set_diagnostic_record(
            desc,
            SQL_ERROR,
            "SQLSetDescRec",
            "Invalid descriptor index",
            SqlState::ST_07009,
            &dsn,
        );
    }
    if rec_number > desc.header.sql_desc_count {
        desc.add_more_records(rec_number);
    }
    let is_datetime_or_interval = type_ == SQL_DATETIME || type_ == SQL_INTERVAL;
    // SQLSetDescField takes integer values in the pointer argument itself
    let integer = |value: SQLLEN| value as SQLPOINTER;
    let fields: [(SQLSMALLINT, SQLPOINTER); 8] = [
        (SQL_DESC_TYPE, integer(type_.into())),
        (SQL_DESC_DATETIME_INTERVAL_CODE, integer(sub_type.into())),
        (SQL_DESC_OCTET_LENGTH, integer(length)),
        (SQL_DESC_PRECISION, integer(precision.into())),
        (SQL_DESC_SCALE, integer(scale.into())),
        (SQL_DESC_DATA_PTR, data_ptr),
        (SQL_DESC_OCTET_LENGTH_PTR, string_length_ptr.cast()),
        (SQL_DESC_INDICATOR_PTR, indicator_ptr.cast()),
    ];
    let mut ret = SQL_SUCCESS;
    for (field_identifier, value_ptr) in fields {
        if field_identifier == SQL_DESC_DATETIME_INTERVAL_CODE && !is_datetime_or_interval {
            continue;
        }
        // SAFETY: none of the fields is a string.
        ret = unsafe { desc.set_desc_field(rec_number, field_identifier, value_ptr, 0) };
        if !SQL_SUCCEEDED(ret) {
            return ret;
        }
    }
    ret
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetDescRec(
    descriptor_handle: SQLHDESC,
    rec_number: SQLSMALLINT,
    type_: SQLSMALLINT,
    sub_type: SQLSMALLINT,
    length: SQLLEN,
    precision: SQLSMALLINT,
    scale: SQLSMALLINT,
    data_ptr: SQLPOINTER,
    string_length_ptr: *mut SQLLEN,
    indicator_ptr: *mut SQLLEN,
) -> SQLRETURN {
    guarded_on(descriptor_handle, "SQLSetDescRec", || {
        // SAFETY: the application passes its handle; the pointers are only stored.
        unsafe {
            let desc = try_handle!(convert_descriptor(descriptor_handle));
            set_desc_rec_internal(
                desc,
                rec_number,
                type_,
                sub_type,
                length,
                precision,
                scale,
                data_ptr,
                string_length_ptr,
                indicator_ptr,
            )
        }
    })
}

//===--------------------------------------------------------------------===//
// SQLCopyDesc
//===--------------------------------------------------------------------===//

unsafe fn copy_desc_internal(
    source_desc_handle: SQLHDESC,
    target_desc_handle: SQLHDESC,
) -> SQLRETURN {
    // SAFETY: the application passes its handles; they are only borrowed one at a time, as they may be the same.
    unsafe {
        let target: *mut OdbcHandleDesc =
            try_handle!(typed_handle_ptr(target_desc_handle, OdbcHandleType::Desc));
        let source: *mut OdbcHandleDesc =
            try_handle!(typed_handle_ptr(source_desc_handle, OdbcHandleType::Desc));

        if (*target).is_ird() {
            let target = &mut *target;
            let dsn = target.data_source_name();
            return set_diagnostic_record(
                target,
                SQL_ERROR,
                "SQLCopyDesc",
                "Cannot modify an implementation row descriptor.",
                SqlState::ST_HY016,
                &dsn,
            );
        }
        if (*source).is_ird() && !(*(*source).stmt).is_prepared() {
            let source = &mut *source;
            let dsn = source.data_source_name();
            return set_diagnostic_record(
                source,
                SQL_ERROR,
                "SQLCopyDesc",
                "Associated statement is not prepared.",
                SqlState::ST_HY007,
                &dsn,
            );
        }
        if source != target {
            (*target).copy_only_odbc_fields(&*source);
        }
        SQL_SUCCESS
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLCopyDesc(
    source_desc_handle: SQLHDESC,
    target_desc_handle: SQLHDESC,
) -> SQLRETURN {
    // SAFETY: the application passes its handles.
    guarded_on(target_desc_handle, "SQLCopyDesc", || unsafe {
        copy_desc_internal(source_desc_handle, target_desc_handle)
    })
}
