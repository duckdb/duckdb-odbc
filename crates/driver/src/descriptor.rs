//! Descriptors: the records of the application and implementation
//! row and parameter descriptors, and SQLSetDescField on them.

use std::ptr::{NonNull, null_mut};

use odbc_defs::*;

use crate::api_info;
use crate::common::OdbcType;
use crate::diagnostic::SqlState;
use crate::handle_functions::set_diagnostic_record;
use crate::handles::{AsOdbcHandle, OdbcHandle, OdbcHandleDbc, OdbcHandleStmt, OdbcHandleType};
use crate::odbc_interval;
use crate::odbc_utils;

fn small_int_value(value_ptr: SQLPOINTER) -> SQLSMALLINT {
    value_ptr as SQLLEN as SQLSMALLINT
}

#[derive(Debug, Clone)]
pub(crate) struct DescRecord {
    pub(crate) sql_desc_auto_unique_value: SQLSMALLINT,
    pub(crate) sql_desc_base_column_name: String,
    pub(crate) sql_desc_base_table_name: String,
    pub(crate) sql_desc_case_sensitive: SQLINTEGER,
    pub(crate) sql_desc_catalog_name: String,
    pub(crate) sql_desc_concise_type: SQLSMALLINT,
    pub(crate) sql_desc_data_ptr: SQLPOINTER,
    pub(crate) sql_desc_datetime_interval_code: SQLSMALLINT,
    pub(crate) sql_desc_datetime_interval_precision: SQLINTEGER,
    pub(crate) sql_desc_display_size: SQLINTEGER,
    pub(crate) sql_desc_fixed_prec_scale: SQLSMALLINT,
    pub(crate) sql_desc_indicator_ptr: *mut SQLLEN,
    pub(crate) sql_desc_label: String,
    pub(crate) sql_desc_length: SQLULEN,
    pub(crate) sql_desc_literal_prefix: String,
    pub(crate) sql_desc_literal_suffix: String,
    pub(crate) sql_desc_local_type_name: String,
    pub(crate) sql_desc_name: String,
    pub(crate) sql_desc_nullable: SQLSMALLINT,
    pub(crate) sql_desc_num_prec_radix: SQLINTEGER,
    pub(crate) sql_desc_octet_length: SQLLEN,
    pub(crate) sql_desc_octet_length_ptr: *mut SQLLEN,
    pub(crate) sql_desc_parameter_type: SQLSMALLINT,
    pub(crate) sql_desc_precision: SQLSMALLINT,
    pub(crate) sql_desc_rowver: SQLSMALLINT,
    pub(crate) sql_desc_scale: SQLSMALLINT,
    pub(crate) sql_desc_schema_name: String,
    pub(crate) sql_desc_searchable: SQLSMALLINT,
    pub(crate) sql_desc_table_name: String,
    pub(crate) sql_desc_type: SQLSMALLINT,
    pub(crate) sql_desc_type_name: String,
    pub(crate) sql_desc_unnamed: SQLSMALLINT,
    pub(crate) sql_desc_unsigned: SQLSMALLINT,
    pub(crate) sql_desc_updatable: SQLSMALLINT,
    /// Driver-internal, only set for IRD records: the engine type of the result column the record describes.
    pub(crate) logical_type: OdbcType,
}

impl Default for DescRecord {
    fn default() -> Self {
        DescRecord {
            // DuckDB doesn't support auto unique value
            sql_desc_auto_unique_value: SQL_FALSE,
            sql_desc_base_column_name: String::new(),
            sql_desc_base_table_name: String::new(),
            // DuckDB is case insensitive
            sql_desc_case_sensitive: SQLINTEGER::from(SQL_FALSE),
            sql_desc_catalog_name: String::new(),
            sql_desc_concise_type: 0,
            sql_desc_data_ptr: null_mut(),
            sql_desc_datetime_interval_code: 0,
            sql_desc_datetime_interval_precision: 0,
            sql_desc_display_size: 0,
            sql_desc_fixed_prec_scale: 0,
            sql_desc_indicator_ptr: null_mut(),
            sql_desc_label: String::new(),
            sql_desc_length: 0,
            sql_desc_literal_prefix: String::new(),
            sql_desc_literal_suffix: String::new(),
            sql_desc_local_type_name: String::new(),
            sql_desc_name: String::new(),
            sql_desc_nullable: SQL_NULLABLE_UNKNOWN,
            sql_desc_num_prec_radix: 0,
            sql_desc_octet_length: 0,
            sql_desc_octet_length_ptr: null_mut(),
            sql_desc_parameter_type: 0,
            sql_desc_precision: 0,
            sql_desc_rowver: 0,
            sql_desc_scale: 0,
            sql_desc_schema_name: String::new(),
            sql_desc_searchable: 0,
            sql_desc_table_name: String::new(),
            sql_desc_type: 0,
            sql_desc_type_name: String::new(),
            sql_desc_unnamed: 0,
            sql_desc_unsigned: 0,
            sql_desc_updatable: SQL_ATTR_READONLY,
            logical_type: OdbcType::default(),
        }
    }
}

impl DescRecord {
    /// Sets the type fields from the first row of the type table for `sql_type`; false when there is none.
    pub(crate) fn set_sql_desc_type(&mut self, sql_type: SQLSMALLINT) -> bool {
        let Some(type_info) = api_info::find_data_type(sql_type).into_iter().next() else {
            return false;
        };
        // for consistency check set all other fields according to the first returned OdbcTypeInfo
        self.set_sql_data_type(type_info.sql_data_type);

        self.sql_desc_datetime_interval_code = type_info.sql_datetime_sub;
        self.sql_desc_precision = type_info.column_size as SQLSMALLINT;
        self.sql_desc_datetime_interval_precision = SQLINTEGER::from(type_info.interval_precision);
        self.sql_desc_length = type_info.column_size as SQLULEN;
        self.sql_desc_literal_prefix = type_info.literal_prefix.to_owned();
        self.sql_desc_literal_suffix = type_info.literal_suffix.to_owned();
        self.sql_desc_local_type_name = if type_info.local_type_name == "NULL" {
            String::new()
        } else {
            type_info.local_type_name.to_owned()
        };
        self.sql_desc_nullable = type_info.nullable;
        self.sql_desc_case_sensitive = SQLINTEGER::from(type_info.case_sensitive);
        self.sql_desc_scale = type_info.minimum_scale;
        self.sql_desc_searchable = type_info.searchable;
        self.sql_desc_fixed_prec_scale = type_info.fixed_prec_scale;
        self.sql_desc_num_prec_radix = if type_info.num_prec_radix == -1 {
            0
        } else {
            type_info.num_prec_radix
        };
        self.sql_desc_unsigned = type_info.unsigned_attribute;
        true
    }

    pub(crate) fn set_sql_data_type(&mut self, sql_type: SQLSMALLINT) {
        self.sql_desc_type = sql_type;
        self.sql_desc_concise_type = sql_type;
        if let Some(interval_code) = odbc_interval::interval_code(sql_type) {
            self.sql_desc_type = SQL_INTERVAL;
            self.sql_desc_datetime_interval_code = interval_code;
        }
    }

    /// TRUE for an unsigned column and for a non-numeric one, whose type table row has no UNSIGNED_ATTRIBUTE.
    pub(crate) fn set_desc_unsigned_field(&mut self, odbc_type: &OdbcType) {
        use duckdb_neo::logical_type::LogicalTypeID::*;
        if self.sql_desc_unsigned == -1
            || matches!(odbc_type.id, UTinyInt | USmallInt | UInteger | UBigInt)
        {
            self.sql_desc_unsigned = SQL_TRUE;
        }
    }

    fn for_result_column(col_type: &OdbcType, name: &str) -> DescRecord {
        let mut new_record = DescRecord {
            logical_type: col_type.clone(),
            sql_desc_base_column_name: name.to_owned(),
            sql_desc_name: name.to_owned(),
            sql_desc_label: name.to_owned(),
            sql_desc_length: name.len() as SQLULEN,
            sql_desc_unnamed: if name.is_empty() {
                SQL_UNNAMED
            } else {
                SQL_NAMED
            },
            ..DescRecord::default()
        };

        let sql_type = col_type.sql_type();
        if sql_type == SQL_INTERVAL {
            // default mapping from INTERVAL -> SQL_INTERVAL_DAY_TO_SECOND
            new_record.set_sql_desc_type(SQL_INTERVAL_DAY_TO_SECOND);
        } else {
            new_record.set_sql_desc_type(sql_type);
        }

        // unknown types (e.g. UUID) are cast to VARCHAR, see api_info
        new_record.sql_desc_type_name = if sql_type == SQL_UNKNOWN_TYPE {
            "VARCHAR".to_owned()
        } else {
            col_type.physical_type_name.to_owned()
        };

        if sql_type == SQL_DECIMAL || sql_type == SQL_NUMERIC {
            // set_sql_desc_type initializes precision=38, scale=0 for both types; only DECIMAL types need their
            // own precision/scale
            if col_type.id == duckdb_neo::logical_type::LogicalTypeID::Decimal {
                // the descriptor fields are SQLSMALLINT: the width and scale of a wide DECIMAL saturate there,
                // while SQLDescribeCol and SQLColAttribute report them from the type
                new_record.sql_desc_precision =
                    api_info::saturate_to_small_int(u64::from(col_type.decimal_width));
                new_record.sql_desc_scale =
                    api_info::saturate_to_small_int(u64::from(col_type.decimal_scale));
            }
        } else if sql_type == SQL_TYPE_TIME || sql_type == SQL_TYPE_TIMESTAMP {
            let precision = SQLSMALLINT::from(col_type.temporal_precision());
            new_record.sql_desc_precision = precision;
            // ODBC uses scale for fractional seconds
            new_record.sql_desc_scale = precision;
        }

        new_record.sql_desc_display_size = col_type.display_size();
        new_record.set_desc_unsigned_field(col_type);

        // the name of DuckDB's system catalog
        new_record.sql_desc_catalog_name = "system".to_owned();
        // the schema of the column's table is not known: an empty string, as the ODBC docs allow
        new_record.sql_desc_schema_name = String::new();

        new_record
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DescHeader {
    pub(crate) sql_desc_alloc_type: SQLSMALLINT,
    /// The rowset or parameter set size; 1 is a single row (used by the fetcher).
    pub(crate) sql_desc_array_size: SQLULEN,
    pub(crate) sql_desc_array_status_ptr: *mut SQLUSMALLINT,
    pub(crate) sql_desc_bind_offset_ptr: *mut SQLLEN,
    pub(crate) sql_desc_bind_type: SQLINTEGER,
    pub(crate) sql_desc_count: SQLSMALLINT,
    pub(crate) sql_desc_rows_processed_ptr: *mut SQLULEN,
}

impl Default for DescHeader {
    fn default() -> Self {
        DescHeader {
            sql_desc_alloc_type: SQL_DESC_ALLOC_AUTO,
            sql_desc_array_size: 1,
            sql_desc_array_status_ptr: null_mut(),
            sql_desc_bind_offset_ptr: null_mut(),
            sql_desc_bind_type: SQL_BIND_TYPE_DEFAULT as SQLINTEGER,
            sql_desc_count: 0,
            sql_desc_rows_processed_ptr: null_mut(),
        }
    }
}

/// A descriptor handle: explicitly allocated (SQLAllocHandle) or one of the four implicit descriptors of a
/// statement. Only the IRD knows its statement (`stmt`), which is how implementation descriptors are told apart.
#[repr(C)]
pub(crate) struct OdbcHandleDesc {
    pub(crate) base: OdbcHandle,
    pub(crate) header: DescHeader,
    pub(crate) records: Vec<DescRecord>,
    pub(crate) dbc: *mut OdbcHandleDbc,
    pub(crate) stmt: *mut OdbcHandleStmt,
}

impl AsOdbcHandle for OdbcHandleDesc {
    fn base(&mut self) -> &mut OdbcHandle {
        &mut self.base
    }
}

impl OdbcHandleDesc {
    /// A descriptor on the heap, whose address is its handle; freed with [`OdbcHandleDesc::free`]. The IRD's
    /// statement is set once the statement is allocated.
    pub(crate) fn alloc(dbc: *mut OdbcHandleDbc) -> NonNull<OdbcHandleDesc> {
        let desc = Box::into_raw(Box::new(OdbcHandleDesc {
            base: OdbcHandle::new(OdbcHandleType::Desc),
            header: DescHeader::default(),
            records: Vec::new(),
            dbc,
            stmt: null_mut(),
        }));
        // SAFETY: Box::into_raw does not return null.
        unsafe { NonNull::new_unchecked(desc) }
    }

    /// # Safety
    /// `desc` must come from [`OdbcHandleDesc::alloc`] and not be used afterwards.
    pub(crate) unsafe fn free(desc: NonNull<OdbcHandleDesc>) {
        // SAFETY: guaranteed by the caller.
        drop(unsafe { Box::from_raw(desc.as_ptr()) });
    }

    /// Allocates a descriptor on `dbc` for the application (SQLAllocHandle), which the connection keeps track of.
    ///
    /// # Safety
    /// `dbc` must be a live connection handle.
    pub(crate) unsafe fn alloc_explicit(dbc: *mut OdbcHandleDbc) -> *mut OdbcHandleDesc {
        let desc = OdbcHandleDesc::alloc(dbc).as_ptr();
        // SAFETY: guaranteed by the caller.
        unsafe { (*dbc).vec_desc_ref.push(desc) };
        desc
    }

    pub(crate) fn data_source_name(&self) -> String {
        if self.dbc.is_null() {
            return String::new();
        }
        // SAFETY: a descriptor's DBC outlives it: freeing the DBC frees its descriptors.
        unsafe { (*self.dbc).get_data_source_name() }
    }

    /// Adds a diagnostic record with the data source name of the connection and returns `ret`.
    pub(crate) fn set_diag(
        &mut self,
        ret: SQLRETURN,
        component: &str,
        msg: &str,
        sqlstate: SqlState,
    ) -> SQLRETURN {
        let data_source = self.data_source_name();
        set_diagnostic_record(self, ret, component, msg, sqlstate, &data_source)
    }

    fn set_field_error(&mut self, msg: &str, sqlstate: SqlState) -> SQLRETURN {
        self.set_diag(SQL_ERROR, "SQLSetDescField", msg, sqlstate)
    }

    /// Copies the header and records of `other` (SQLCopyDesc); the allocation type is the descriptor's own.
    pub(crate) fn copy_only_odbc_fields(&mut self, other: &OdbcHandleDesc) {
        let alloc_type = self.header.sql_desc_alloc_type;
        self.header = other.header.clone();
        self.header.sql_desc_alloc_type = alloc_type;
        self.records = other.records.clone();
    }

    /// The record at `param_idx`, adding records up to it.
    pub(crate) fn get_desc_record(&mut self, param_idx: usize) -> &mut DescRecord {
        if param_idx >= self.records.len() {
            self.records.resize_with(param_idx + 1, DescRecord::default);
            self.header.sql_desc_count = self.records.len() as SQLSMALLINT;
        }
        &mut self.records[param_idx]
    }

    pub(crate) fn return_invalid_field_identifier(&mut self, is_readonly: bool) -> SQLRETURN {
        let mut msg = String::from("Invalid descriptor field identifier");
        if is_readonly {
            msg += " (read-only field)";
        }
        self.set_field_error(&msg, SqlState::ST_HY092)
    }

    /// SQLSetDescField. The value of an integer or pointer field is `value_ptr` itself, as ODBC passes it.
    ///
    /// # Safety
    /// For a string field, `value_ptr` must point to a string of `buffer_length` bytes, or be terminated.
    pub(crate) unsafe fn set_desc_field(
        &mut self,
        rec_number: SQLSMALLINT,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
    ) -> SQLRETURN {
        if let Some(ret) = self.set_header_field(field_identifier, value_ptr) {
            return ret;
        }

        if rec_number <= 0 {
            return self.set_field_error("Invalid descriptor index.", SqlState::ST_07009);
        }

        let rec_idx = (rec_number - 1) as usize;
        self.get_desc_record(rec_idx);
        match self.is_readonly_record_field(field_identifier) {
            None => return self.return_invalid_field_identifier(false),
            Some(true) => return self.return_invalid_field_identifier(true),
            Some(false) => {}
        }
        // SAFETY: guaranteed by the caller.
        unsafe { self.set_record_field(rec_idx, field_identifier, value_ptr, buffer_length) }
    }

    // None for a field that is not a header field.
    fn set_header_field(
        &mut self,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
    ) -> Option<SQLRETURN> {
        let ret = match field_identifier {
            SQL_DESC_ALLOC_TYPE => self.return_invalid_field_identifier(true),
            SQL_DESC_ARRAY_SIZE => {
                if self.is_id() {
                    return Some(self.return_invalid_field_identifier(false));
                }

                let size = value_ptr as SQLULEN;
                if size == 0 {
                    return Some(self.set_field_error(
                        "Invalid attribute/option identifier.",
                        SqlState::ST_HY092,
                    ));
                }
                self.header.sql_desc_array_size = size;
                SQL_SUCCESS
            }
            SQL_DESC_ARRAY_STATUS_PTR => {
                self.header.sql_desc_array_status_ptr = value_ptr.cast();
                SQL_SUCCESS
            }
            SQL_DESC_BIND_OFFSET_PTR => {
                if self.is_id() {
                    return Some(self.return_invalid_field_identifier(false));
                }
                self.header.sql_desc_bind_offset_ptr = value_ptr.cast();
                SQL_SUCCESS
            }
            SQL_DESC_BIND_TYPE => {
                if self.is_id() {
                    return Some(self.return_invalid_field_identifier(false));
                }
                self.header.sql_desc_bind_type = value_ptr as SQLLEN as SQLINTEGER;
                SQL_SUCCESS
            }
            SQL_DESC_COUNT => {
                if self.is_ird() {
                    return Some(self.return_invalid_field_identifier(false));
                }
                self.header.sql_desc_count = small_int_value(value_ptr);
                SQL_SUCCESS
            }
            SQL_DESC_ROWS_PROCESSED_PTR => {
                if self.is_ad() {
                    return Some(self.return_invalid_field_identifier(false));
                }
                self.header.sql_desc_rows_processed_ptr = value_ptr.cast();
                SQL_SUCCESS
            }
            _ => return None,
        };
        Some(ret)
    }

    // None for a field that is not a record field.
    fn is_readonly_record_field(&self, field_identifier: SQLSMALLINT) -> Option<bool> {
        let readonly = match field_identifier {
            SQL_DESC_AUTO_UNIQUE_VALUE
            | SQL_DESC_BASE_COLUMN_NAME
            | SQL_DESC_BASE_TABLE_NAME
            | SQL_DESC_CASE_SENSITIVE
            | SQL_DESC_CATALOG_NAME
            | SQL_DESC_DISPLAY_SIZE
            | SQL_DESC_FIXED_PREC_SCALE
            | SQL_DESC_LABEL
            | SQL_DESC_LITERAL_PREFIX
            | SQL_DESC_LITERAL_SUFFIX
            | SQL_DESC_LOCAL_TYPE_NAME
            | SQL_DESC_NULLABLE
            | SQL_DESC_ROWVER
            | SQL_DESC_SCHEMA_NAME
            | SQL_DESC_SEARCHABLE
            | SQL_DESC_TABLE_NAME
            | SQL_DESC_TYPE_NAME
            | SQL_DESC_UNSIGNED
            | SQL_DESC_UPDATABLE => true,
            SQL_DESC_CONCISE_TYPE
            | SQL_DESC_DATETIME_INTERVAL_CODE
            | SQL_DESC_DATETIME_INTERVAL_PRECISION
            | SQL_DESC_LENGTH
            | SQL_DESC_NUM_PREC_RADIX
            | SQL_DESC_OCTET_LENGTH
            | SQL_DESC_PRECISION
            | SQL_DESC_SCALE
            | SQL_DESC_TYPE => self.is_ird(),
            SQL_DESC_DATA_PTR | SQL_DESC_INDICATOR_PTR | SQL_DESC_OCTET_LENGTH_PTR => self.is_id(),
            SQL_DESC_NAME | SQL_DESC_PARAMETER_TYPE | SQL_DESC_UNNAMED => !self.is_ipd(),
            _ => return None,
        };
        Some(readonly)
    }

    unsafe fn set_record_field(
        &mut self,
        rec_idx: usize,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
    ) -> SQLRETURN {
        let record = &mut self.records[rec_idx];
        match field_identifier {
            SQL_DESC_CONCISE_TYPE => record.sql_desc_concise_type = small_int_value(value_ptr),
            SQL_DESC_DATA_PTR => record.sql_desc_data_ptr = value_ptr,
            SQL_DESC_DATETIME_INTERVAL_CODE => {
                let sql_type = record.sql_desc_type;
                if !record.set_sql_desc_type(sql_type) {
                    return self.set_field_error(
                        "Inconsistent descriptor information.",
                        SqlState::ST_HY021,
                    );
                }
            }
            SQL_DESC_DATETIME_INTERVAL_PRECISION => {
                record.sql_desc_datetime_interval_precision = value_ptr as SQLLEN as SQLINTEGER
            }
            SQL_DESC_INDICATOR_PTR => record.sql_desc_indicator_ptr = value_ptr.cast(),
            SQL_DESC_LENGTH => record.sql_desc_length = value_ptr as SQLULEN,
            SQL_DESC_NAME => {
                // SAFETY: guaranteed by the caller.
                match unsafe {
                    odbc_utils::convert_sqlchar_to_string(value_ptr.cast(), buffer_length)
                } {
                    Ok(name) => record.sql_desc_name = name,
                    Err(error) => return self.set_field_error(error.message(), SqlState::ST_HY000),
                }
            }
            SQL_DESC_NUM_PREC_RADIX => {
                record.sql_desc_num_prec_radix = value_ptr as SQLLEN as SQLINTEGER
            }
            SQL_DESC_OCTET_LENGTH => record.sql_desc_octet_length = value_ptr as SQLLEN,
            SQL_DESC_OCTET_LENGTH_PTR => record.sql_desc_octet_length_ptr = value_ptr.cast(),
            SQL_DESC_PARAMETER_TYPE => record.sql_desc_parameter_type = small_int_value(value_ptr),
            SQL_DESC_PRECISION => record.sql_desc_precision = small_int_value(value_ptr),
            SQL_DESC_SCALE => record.sql_desc_scale = small_int_value(value_ptr),
            SQL_DESC_TYPE => {
                if !record.set_sql_desc_type(small_int_value(value_ptr)) {
                    return self.set_field_error(
                        "Inconsistent descriptor information.",
                        SqlState::ST_HY021,
                    );
                }
            }
            SQL_DESC_UNNAMED => record.sql_desc_unnamed = small_int_value(value_ptr),
            _ => {}
        }
        SQL_SUCCESS
    }

    pub(crate) fn reset(&mut self) {
        self.records.clear();
    }

    /// Describes the result columns in the IRD.
    pub(crate) fn fill_ird(&mut self, types: &[OdbcType], names: &[String]) {
        self.reset();
        self.header.sql_desc_count = 0;
        for (col_type, name) in types.iter().zip(names) {
            self.records
                .push(DescRecord::for_result_column(col_type, name));
        }
    }

    /// An implementation descriptor; only the IRD knows its statement.
    pub(crate) fn is_id(&self) -> bool {
        !self.stmt.is_null()
    }

    /// An application descriptor.
    pub(crate) fn is_ad(&self) -> bool {
        self.stmt.is_null()
    }

    pub(crate) fn is_ird(&self) -> bool {
        // SAFETY: an implementation descriptor's statement owns it.
        self.is_id() && std::ptr::eq(unsafe { (*self.stmt).row_desc.imp_ptr() }, self)
    }

    pub(crate) fn is_ipd(&self) -> bool {
        // SAFETY: an implementation descriptor's statement owns it.
        self.is_id() && std::ptr::eq(unsafe { (*self.stmt).param_desc.descs.imp_ptr() }, self)
    }

    pub(crate) fn add_more_records(&mut self, new_size: SQLSMALLINT) {
        self.records
            .resize_with(usize::try_from(new_size).unwrap_or(0), DescRecord::default);
        self.header.sql_desc_count = new_size;
    }
}

/// The implicit application and implementation descriptors of a statement's rows or parameters, owned here (the
/// application reaches them through their handles), and the application descriptor in use.
pub(crate) struct DescriptorPair {
    app: NonNull<OdbcHandleDesc>,
    imp: NonNull<OdbcHandleDesc>,
    // `app`, or one the application allocated and set (SQL_ATTR_APP_ROW_DESC, SQL_ATTR_APP_PARAM_DESC)
    cur_app: *mut OdbcHandleDesc,
}

impl Drop for DescriptorPair {
    fn drop(&mut self) {
        // SAFETY: both were allocated in new and are not used after the statement is freed.
        unsafe {
            OdbcHandleDesc::free(self.app);
            OdbcHandleDesc::free(self.imp);
        }
    }
}

impl DescriptorPair {
    pub(crate) fn new(dbc: *mut OdbcHandleDbc) -> Self {
        let app = OdbcHandleDesc::alloc(dbc);
        let imp = OdbcHandleDesc::alloc(dbc);
        DescriptorPair {
            app,
            imp,
            cur_app: app.as_ptr(),
        }
    }

    /// The implicit application descriptor, also when the application set another one.
    pub(crate) fn app(&self) -> &OdbcHandleDesc {
        // SAFETY: owned by self; references to it only live during one entry point call.
        unsafe { self.app.as_ref() }
    }

    pub(crate) fn app_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in app.
        unsafe { self.app.as_mut() }
    }

    pub(crate) fn imp(&self) -> &OdbcHandleDesc {
        // SAFETY: as in app.
        unsafe { self.imp.as_ref() }
    }

    pub(crate) fn imp_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in app.
        unsafe { self.imp.as_mut() }
    }

    pub(crate) fn cur_app(&self) -> &OdbcHandleDesc {
        // SAFETY: the current descriptor is the implicit one, or a live explicit one (freeing it resets the pointer).
        unsafe { &*self.cur_app }
    }

    pub(crate) fn cur_app_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in cur_app.
        unsafe { &mut *self.cur_app }
    }

    pub(crate) fn imp_ptr(&self) -> *mut OdbcHandleDesc {
        self.imp.as_ptr()
    }

    pub(crate) fn cur_app_ptr(&self) -> *mut OdbcHandleDesc {
        self.cur_app
    }

    /// Uses `new_app` as the application descriptor; a null descriptor restores the implicit one.
    ///
    /// # Safety
    /// `new_app` must be null, the implicit descriptor or a live explicit descriptor of the statement's connection.
    pub(crate) unsafe fn set_current_app(&mut self, new_app: *mut OdbcHandleDesc) {
        if new_app.is_null() || new_app == self.app.as_ptr() {
            self.reset_current_app();
            return;
        }
        self.cur_app = new_app;
        self.cur_app_mut().header.sql_desc_alloc_type = SQL_DESC_ALLOC_USER;
    }

    pub(crate) fn reset_current_app(&mut self) {
        self.cur_app = self.app.as_ptr();
    }
}
