//! The parameter descriptors of a statement: the IPD (the parameters' SQL types) and the APD (the application's
//! bound buffers, which may be replaced by an explicitly allocated one), and reading the bound values of a parameter
//! set into DuckDB values, including data sent at execution time (SQLParamData / SQLPutData).

use std::ptr::{NonNull, null_mut};

use duckdb_neo::{
    ToValue,
    connection::Connection,
    types::{BlobValue, DateValue, DecimalValue, TimeValue, TimestampValue},
    value::Value,
};
use odbc_defs::*;

use crate::common::temporal::{date, time, timestamp};
use crate::common::{OdbcResult, create_null, create_varchar};
use crate::descriptor::{DescRecord, OdbcHandleDesc};
use crate::diagnostic::SqlState;
use crate::handles::{OdbcHandleDbc, OdbcHandleStmt};
use crate::odbc_utils::convert_sqlchar_to_bytes;
use crate::widechar;

// The widest DECIMAL that is stored as a 64-bit integer, and the widest DECIMAL that SQL_NUMERIC_STRUCT holds. The
// engine has wider DECIMALs, which are bound as characters.
const MAX_WIDTH_INT64: i32 = 18;
const MAX_WIDTH_DECIMAL: i32 = 38;

const PARAM_SUCCESS: SQLRETURN = SQL_PARAM_SUCCESS as SQLRETURN;
const PARAM_ERROR: SQLRETURN = SQL_PARAM_ERROR as SQLRETURN;

pub(crate) struct ParameterDescriptor {
    // the implicit descriptors, owned here; the application reaches them through their handles
    apd: NonNull<OdbcHandleDesc>,
    ipd: NonNull<OdbcHandleDesc>,
    // `apd`, or one the application allocated and set (SQL_ATTR_APP_PARAM_DESC)
    cur_apd: *mut OdbcHandleDesc,
    // the buffers of the character data sent with SQLPutData
    pool_allocated_ptr: Vec<Box<[u8]>>,
    // the parameter set read next
    paramset_idx: usize,
    // the parameter set and parameter SQLPutData fills
    cur_paramset_idx: usize,
    cur_param_idx: usize,
    /// The values of the current parameter set.
    pub(crate) values: Vec<Value>,
    /// Whether a value of the current parameter set failed to convert: the set is not executed.
    pub(crate) skip_paramset: bool,
}

impl Drop for ParameterDescriptor {
    fn drop(&mut self) {
        // SAFETY: both were allocated in new and are not used after the statement is freed.
        unsafe {
            OdbcHandleDesc::free(self.apd);
            OdbcHandleDesc::free(self.ipd);
        }
    }
}

impl ParameterDescriptor {
    pub(crate) fn new(dbc: *mut OdbcHandleDbc) -> Self {
        let apd = OdbcHandleDesc::alloc(dbc, null_mut(), false);
        let ipd = OdbcHandleDesc::alloc(dbc, null_mut(), false);
        ParameterDescriptor {
            apd,
            ipd,
            cur_apd: apd.as_ptr(),
            pool_allocated_ptr: Vec::new(),
            paramset_idx: 0,
            cur_paramset_idx: 0,
            cur_param_idx: 0,
            values: Vec::new(),
            skip_paramset: false,
        }
    }

    /// The implicit APD, also when the application set another one.
    pub(crate) fn apd(&self) -> &OdbcHandleDesc {
        // SAFETY: owned by self; references to it only live during one entry point call.
        unsafe { self.apd.as_ref() }
    }

    pub(crate) fn apd_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in apd.
        unsafe { self.apd.as_mut() }
    }

    pub(crate) fn ipd(&self) -> &OdbcHandleDesc {
        // SAFETY: as in apd.
        unsafe { self.ipd.as_ref() }
    }

    pub(crate) fn ipd_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in apd.
        unsafe { self.ipd.as_mut() }
    }

    fn cur_apd(&self) -> &OdbcHandleDesc {
        // SAFETY: the current APD is the implicit one, or a live explicit one (freeing it resets the pointer).
        unsafe { &*self.cur_apd }
    }

    fn cur_apd_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in cur_apd.
        unsafe { &mut *self.cur_apd }
    }

    pub(crate) fn get_ipd(&self) -> *mut OdbcHandleDesc {
        self.ipd.as_ptr()
    }

    pub(crate) fn get_apd(&self) -> *mut OdbcHandleDesc {
        self.cur_apd
    }

    pub(crate) fn clear(&mut self) {
        self.ipd_mut().records.clear();
        self.cur_apd_mut().records.clear();
        self.reset();
    }

    /// Uses `new_apd` as the APD; a null descriptor restores the implicit one.
    ///
    /// # Safety
    /// `new_apd` must be null, the implicit APD or a live explicit descriptor of the statement's connection.
    pub(crate) unsafe fn set_current_apd(&mut self, new_apd: *mut OdbcHandleDesc) {
        if new_apd.is_null() || new_apd == self.apd.as_ptr() {
            self.reset_current_apd();
            return;
        }
        self.cur_apd = new_apd;
        self.cur_apd_mut().header.sql_desc_alloc_type = SQL_DESC_ALLOC_USER;
    }

    pub(crate) fn reset(&mut self) {
        self.pool_allocated_ptr.clear();
        self.ipd_mut().header.sql_desc_count = 0;
        self.cur_apd_mut().header.sql_desc_count = 0;
        self.paramset_idx = 0;
        self.cur_paramset_idx = 0;
        self.cur_param_idx = 0;
    }

    pub(crate) fn reset_params(&mut self, count: SQLSMALLINT) {
        self.pool_allocated_ptr.clear();
        let len = usize::try_from(count).unwrap_or(0);
        let ipd = self.ipd_mut();
        ipd.records.resize_with(len, DescRecord::default);
        ipd.header.sql_desc_count = count;
        let cur_apd = self.cur_apd_mut();
        cur_apd.records.resize_with(len, DescRecord::default);
        cur_apd.header.sql_desc_count = count;
    }

    pub(crate) fn reset_current_apd(&mut self) {
        self.cur_apd = self.apd.as_ptr();
    }

    pub(crate) fn set_param_processed_ptr(&mut self, value_ptr: *mut SQLULEN) {
        self.ipd_mut().header.sql_desc_rows_processed_ptr = value_ptr;
        // SAFETY: the application passes a writable SQLULEN or null.
        unsafe { crate::odbc_utils::write_if_not_null(value_ptr, 0) };
    }

    pub(crate) fn get_param_processed_ptr(&self) -> *mut SQLULEN {
        self.ipd().header.sql_desc_rows_processed_ptr
    }

    pub(crate) fn set_array_status_ptr(&mut self, value_ptr: *mut SQLUSMALLINT) {
        self.ipd_mut().header.sql_desc_array_status_ptr = value_ptr;
    }

    pub(crate) fn set_bind_offset_ptr(&mut self, value_ptr: *mut SQLLEN) {
        self.apd_mut().header.sql_desc_bind_offset_ptr = value_ptr;
    }

    pub(crate) fn get_bind_offset_ptr(&self) -> *mut SQLLEN {
        self.apd().header.sql_desc_bind_offset_ptr
    }

    fn bind_offset(&self) -> Option<SQLLEN> {
        let offset_ptr = self.cur_apd().header.sql_desc_bind_offset_ptr;
        // SAFETY: the application keeps the bound offset readable.
        (!offset_ptr.is_null()).then(|| unsafe { offset_ptr.read_unaligned() })
    }

    fn get_sql_desc_data_ptr(&self, apd_record: &DescRecord) -> SQLPOINTER {
        let data_ptr = apd_record.sql_desc_data_ptr;
        match self.bind_offset() {
            Some(offset) if !data_ptr.is_null() => {
                data_ptr.cast::<u8>().wrapping_offset(offset).cast()
            }
            _ => data_ptr,
        }
    }

    // the bind offset counts SQLLENs here
    fn get_sql_desc_indicator_ptr(&self, apd_record: &DescRecord, set_idx: usize) -> *mut SQLLEN {
        let ind_ptr = apd_record.sql_desc_indicator_ptr;
        if ind_ptr.is_null() {
            return ind_ptr;
        }
        let ind_ptr = ind_ptr.wrapping_add(set_idx);
        match self.bind_offset() {
            Some(offset) => ind_ptr.wrapping_offset(offset),
            None => ind_ptr,
        }
    }

    /// The next parameter whose data is sent at execution time (SQLParamData): its data pointer.
    pub(crate) fn get_next_param(&mut self, param: *mut SQLPOINTER) -> SQLRETURN {
        if self.cur_param_idx as SQLSMALLINT >= self.cur_apd().header.sql_desc_count {
            return SQL_NO_DATA;
        }
        let Some(apd_record) = self.cur_apd().records.get(self.cur_param_idx) else {
            return SQL_NO_DATA;
        };
        let data_ptr = self.get_sql_desc_data_ptr(apd_record);
        let ind_ptr = self.get_sql_desc_indicator_ptr(apd_record, self.cur_paramset_idx);
        // SAFETY: the application passes writable pointers and keeps its bound buffers valid.
        unsafe {
            crate::odbc_utils::write_if_not_null(param, data_ptr);
            let rows_processed = self.ipd().header.sql_desc_rows_processed_ptr;
            if !rows_processed.is_null() {
                *rows_processed += 1;
            }
            if !ind_ptr.is_null() && ind_ptr.read_unaligned() == SQL_DATA_AT_EXEC {
                return SQL_NEED_DATA;
            }
        }
        SQL_SUCCESS
    }

    /// SQLPutData: the data of the current parameter.
    ///
    /// # Safety
    /// `data_ptr` must be valid for `str_len_or_ind` bytes.
    pub(crate) unsafe fn put_data(
        &mut self,
        data_ptr: SQLPOINTER,
        str_len_or_ind: SQLLEN,
    ) -> SQLRETURN {
        let cur_param_idx = self.cur_param_idx;
        if cur_param_idx as SQLSMALLINT >= self.cur_apd().header.sql_desc_count
            || cur_param_idx >= self.cur_apd().records.len()
        {
            return SQL_ERROR;
        }
        let c_type = self.cur_apd().records[cur_param_idx].sql_desc_type;
        if c_type == SQL_C_CHAR || c_type == SQL_C_BINARY {
            // SAFETY: forwarded from the caller.
            return unsafe { self.put_char_data(data_ptr, str_len_or_ind) };
        }

        // filling the current param, go to the next one
        self.cur_param_idx += 1;
        if str_len_or_ind == SQL_NULL_DATA {
            let mut ind_ptr = self.cur_apd().records[cur_param_idx].sql_desc_indicator_ptr;
            if let Some(offset) = self.bind_offset() {
                ind_ptr = ind_ptr.wrapping_offset(offset);
            }
            // SAFETY: the application keeps the bound indicator writable.
            unsafe { crate::odbc_utils::write_if_not_null(ind_ptr, SQL_NULL_DATA) };
            return SQL_SUCCESS;
        }
        self.cur_apd_mut().records[cur_param_idx].sql_desc_data_ptr = data_ptr;
        SQL_SUCCESS
    }

    pub(crate) fn has_param_set_to_process(&self) -> bool {
        (self.paramset_idx as SQLULEN) < self.cur_apd().header.sql_desc_array_size
            && !self.ipd().records.is_empty()
    }

    unsafe fn put_char_data(&mut self, data_ptr: SQLPOINTER, str_len_or_ind: SQLLEN) -> SQLRETURN {
        // SAFETY: forwarded from the caller.
        unsafe {
            if self.cur_apd().header.sql_desc_array_size == 1 {
                self.fill_param_char_data_buffer(data_ptr, str_len_or_ind)
            } else {
                self.fill_cur_param_char_set(data_ptr, str_len_or_ind)
            }
        }
    }

    // The number of bytes of a part sent with SQLPutData, at most `limit`: SQL_NTS is up to the terminator.
    unsafe fn put_data_len(
        data_ptr: SQLPOINTER,
        str_len_or_ind: SQLLEN,
        limit: usize,
    ) -> (usize, bool) {
        match usize::try_from(str_len_or_ind) {
            Ok(size) if size < limit => (size, false),
            Ok(_) => (limit, true),
            Err(_) => {
                // SAFETY: a negative length is only valid for terminated character data.
                let len = if str_len_or_ind == SQL_NTS as SQLLEN && !data_ptr.is_null() {
                    unsafe { std::ffi::CStr::from_ptr(data_ptr.cast()) }
                        .to_bytes()
                        .len()
                } else {
                    0
                };
                (len.min(limit), true)
            }
        }
    }

    unsafe fn fill_param_char_data_buffer(
        &mut self,
        data_ptr: SQLPOINTER,
        str_len_or_ind: SQLLEN,
    ) -> SQLRETURN {
        let cur_param_idx = self.cur_param_idx;
        let col_size = self
            .ipd()
            .records
            .get(cur_param_idx)
            .map_or(0, |r| r.sql_desc_length);
        let apd_record = &self.cur_apd().records[cur_param_idx];
        let ind_ptr = self.get_sql_desc_indicator_ptr(apd_record, 0);
        if ind_ptr.is_null() {
            return SQL_ERROR;
        }
        // SAFETY: the application keeps its bound buffers valid; the pool buffer holds col_size bytes.
        unsafe {
            let mut offset = 0usize;
            if ind_ptr.read_unaligned() == SQL_DATA_AT_EXEC {
                let mut buffer = vec![0u8; col_size].into_boxed_slice();
                self.cur_apd_mut().records[cur_param_idx].sql_desc_data_ptr =
                    buffer.as_mut_ptr().cast();
                self.pool_allocated_ptr.push(buffer);
                ind_ptr.write_unaligned(0);
            } else {
                // appending more data into it
                offset = ind_ptr.read_unaligned() as usize;
            }

            let remaining = col_size.wrapping_sub(offset);
            let (size, filled) = Self::put_data_len(data_ptr, str_len_or_ind, remaining);
            if filled {
                // filled the current param buffer data, go to the next one
                self.cur_param_idx += 1;
            }
            let target = self.get_sql_desc_data_ptr(&self.cur_apd().records[cur_param_idx]);
            if size > 0 {
                std::ptr::copy_nonoverlapping(
                    data_ptr.cast::<u8>(),
                    target.cast::<u8>().add(offset),
                    size,
                );
            }
            ind_ptr.write_unaligned(ind_ptr.read_unaligned() + size as SQLLEN);

            let status_ptr = self.ipd().header.sql_desc_array_status_ptr;
            if !status_ptr.is_null() {
                *status_ptr.add(self.cur_param_idx) = SQL_PARAM_SUCCESS;
            }
        }
        PARAM_SUCCESS
    }

    unsafe fn fill_cur_param_char_set(
        &mut self,
        data_ptr: SQLPOINTER,
        str_len_or_ind: SQLLEN,
    ) -> SQLRETURN {
        let cur_param_idx = self.cur_param_idx;
        let cur_paramset_idx = self.cur_paramset_idx;
        let col_size = self
            .ipd()
            .records
            .get(cur_param_idx)
            .map_or(0, |r| r.sql_desc_length);
        let array_size = self.cur_apd().header.sql_desc_array_size;
        let len_ptr = self
            .get_sql_desc_indicator_ptr(&self.cur_apd().records[cur_param_idx], cur_paramset_idx);
        if len_ptr.is_null() {
            return SQL_ERROR;
        }
        // SAFETY: as in fill_param_char_data_buffer; the pool buffer holds a column for each parameter set.
        unsafe {
            if len_ptr.read_unaligned() == SQL_DATA_AT_EXEC && self.pool_allocated_ptr.is_empty() {
                let mut buffer = vec![0u8; col_size * array_size].into_boxed_slice();
                self.cur_apd_mut().records[cur_param_idx].sql_desc_data_ptr =
                    buffer.as_mut_ptr().cast();
                self.pool_allocated_ptr.push(buffer);
            }
            let base = self.get_sql_desc_data_ptr(&self.cur_apd().records[cur_param_idx]);
            let value_ptr = base.cast::<u8>().add(cur_paramset_idx * col_size);
            let (size, _) = Self::put_data_len(data_ptr, str_len_or_ind, col_size);
            if size > 0 {
                std::ptr::copy_nonoverlapping(data_ptr.cast::<u8>(), value_ptr, size);
            }
            len_ptr.write_unaligned(size as SQLLEN);

            let status_ptr = self.ipd().header.sql_desc_array_status_ptr;
            if !status_ptr.is_null() {
                *status_ptr.add(cur_paramset_idx) = SQL_PARAM_SUCCESS;
            }
        }
        self.cur_paramset_idx += 1;
        if self.cur_paramset_idx >= array_size {
            // go to the next param set
            self.cur_paramset_idx = 0;
            self.cur_param_idx += 1;
        }
        PARAM_SUCCESS
    }

    fn set_value(&mut self, value: Value, val_idx: usize) {
        if val_idx >= self.values.len() {
            // the parameters are set in order
            self.values.push(value);
            return;
        }
        // replacing value, i.e., reusing parameter in a prepared stmt
        self.values[val_idx] = value;
    }

    fn set_param_index(&mut self) -> SQLRETURN {
        self.paramset_idx += 1;
        let rows_processed = self.ipd().header.sql_desc_rows_processed_ptr;
        // SAFETY: the application keeps SQL_ATTR_PARAMS_PROCESSED_PTR writable.
        unsafe {
            crate::odbc_utils::write_if_not_null(rows_processed, self.paramset_idx as SQLULEN)
        };
        if self.paramset_idx as SQLULEN == self.cur_apd().header.sql_desc_array_size {
            return SQL_SUCCESS;
        }
        SQL_STILL_EXECUTING
    }
}

/// Reads the values of the current parameter set into `param_desc.values`.
pub(crate) fn get_param_values(stmt: &mut OdbcHandleStmt) -> SQLRETURN {
    stmt.param_desc.skip_paramset = false;
    if stmt.param_desc.ipd().records.is_empty() {
        stmt.param_desc.values.clear();
        return SQL_SUCCESS;
    }
    let paramset_idx = stmt.param_desc.paramset_idx;
    let status_ptr = stmt.param_desc.ipd().header.sql_desc_array_status_ptr;
    let set_status = |status: SQLUSMALLINT| {
        if !status_ptr.is_null() {
            // SAFETY: the application keeps SQL_ATTR_PARAM_STATUS_PTR valid for the parameter set size.
            unsafe { *status_ptr.add(paramset_idx) = status };
        }
    };
    set_status(SQL_PARAM_SUCCESS);
    for rec_idx in 0..stmt.param_desc.ipd().records.len() {
        let ret = set_value(stmt, rec_idx);
        if ret == SQL_NEED_DATA {
            set_status(SQL_NEED_DATA as SQLUSMALLINT);
            return SQL_NEED_DATA;
        }
        if ret != PARAM_SUCCESS {
            stmt.set_diag(
                SQL_SUCCESS_WITH_INFO,
                "GetParamValues",
                "Failed to set parameter value",
                SqlState::ST_01000,
            );
            if status_ptr.is_null() {
                return SQL_ERROR;
            }
            // the parameter set is reported as failed and not executed; the values are kept in parameter order
            set_status(SQL_PARAM_ERROR);
            stmt.param_desc.skip_paramset = true;
            if let Ok(null) = create_null(stmt.dbc().connection()) {
                stmt.param_desc.set_value(null, rec_idx);
            }
        }
    }
    let param_count = stmt.param_desc.ipd().records.len();
    stmt.param_desc.values.truncate(param_count);
    stmt.param_desc.set_param_index()
}

fn set_value(stmt: &mut OdbcHandleStmt, rec_idx: usize) -> SQLRETURN {
    match set_value_internal(stmt, rec_idx) {
        Ok(ret) => ret,
        Err(error) => {
            stmt.set_diag(
                SQL_SUCCESS_WITH_INFO,
                "GetParamValues",
                &error.raw_message(),
                SqlState::ST_22018,
            );
            PARAM_ERROR
        }
    }
}

// Safety: `data_ptr` must point to at least `set_idx + 1` values of `T`.
unsafe fn load_from_set<T: Copy>(data_ptr: SQLPOINTER, set_idx: usize) -> T {
    // SAFETY: forwarded from the caller.
    unsafe { data_ptr.cast::<T>().add(set_idx).read_unaligned() }
}

// Where the value of a parameter of the current parameter set is in the application's buffers.
struct ParamSource {
    // moved by the bind offset
    data_ptr: SQLPOINTER,
    ind_ptr: *mut SQLLEN,
    set_idx: usize,
    // the bytes of an element of a column-wise array of strings or binaries
    element_size: usize,
}

impl ParamSource {
    unsafe fn ind(&self) -> SQLLEN {
        // SAFETY: the application keeps its bound indicators readable.
        unsafe { self.ind_ptr.read_unaligned() }
    }

    fn element(&self) -> *mut u8 {
        self.data_ptr
            .cast::<u8>()
            .wrapping_add(self.set_idx * self.element_size)
    }
}

fn set_value_internal(stmt: &mut OdbcHandleStmt, rec_idx: usize) -> OdbcResult<SQLRETURN> {
    let param_desc = &stmt.param_desc;
    let Some(apd_record) = param_desc.cur_apd().records.get(rec_idx) else {
        return Ok(SQL_ERROR);
    };
    let ipd_record = &param_desc.ipd().records[rec_idx];
    let sql_data_ptr = param_desc.get_sql_desc_data_ptr(apd_record);
    let sql_ind_ptr = param_desc.get_sql_desc_indicator_ptr(apd_record, 0);
    let c_type = apd_record.sql_desc_type;
    let sql_type = ipd_record.sql_desc_type;
    let column_size = ipd_record.sql_desc_length;
    let precision = i32::from(ipd_record.sql_desc_precision);
    let scale = i32::from(ipd_record.sql_desc_scale);
    let octet_length = param_desc
        .apd()
        .records
        .get(rec_idx)
        .map_or(0, |r| r.sql_desc_octet_length);
    // an application's array holds BufferLength bytes per element, the data-at-execution buffer column_size bytes
    let owns_buffer = param_desc
        .pool_allocated_ptr
        .iter()
        .any(|buffer| std::ptr::eq(buffer.as_ptr(), apd_record.sql_desc_data_ptr.cast()));
    let element_size = if octet_length > 0 && !owns_buffer {
        octet_length
    } else {
        column_size as SQLLEN
    } as usize;
    let src = ParamSource {
        data_ptr: sql_data_ptr,
        ind_ptr: param_desc.get_sql_desc_indicator_ptr(apd_record, param_desc.paramset_idx),
        set_idx: param_desc.paramset_idx,
        element_size,
    };

    if sql_data_ptr.is_null() && sql_ind_ptr.is_null() {
        return Ok(SQL_ERROR);
    }
    // SAFETY: the application keeps its bound indicators readable.
    if sql_data_ptr.is_null() || sql_ind_ptr.is_null() || unsafe { src.ind() } == SQL_NULL_DATA {
        let null = create_null(stmt.dbc().connection())?;
        stmt.param_desc.set_value(null, rec_idx);
        return Ok(SQL_SUCCESS);
    }
    // SAFETY: as above.
    let ind = unsafe { src.ind() };
    if ind == SQL_DATA_AT_EXEC
        || ind as SQLULEN == SQL_LEN_DATA_AT_EXEC(column_size as SQLLEN) as SQLULEN
    {
        return Ok(SQL_NEED_DATA);
    }

    // Power BI and .NET bind string buffers to non-string SQL types ("42.00" for a DECIMAL): DuckDB casts the text.
    // A binary target's buffer is not text.
    let binary_target = matches!(sql_type, SQL_BINARY | SQL_VARBINARY | SQL_LONGVARBINARY);
    let text_c_type = (c_type == SQL_C_CHAR || c_type == SQL_C_WCHAR) && !binary_target;
    if matches!(sql_type, SQL_DECIMAL | SQL_NUMERIC) && !text_c_type {
        if c_type != SQL_C_NUMERIC {
            // the buffer is read as a SQL_NUMERIC_STRUCT, which is not what the application bound
            return Ok(PARAM_ERROR);
        }
        if validate_numeric(stmt, precision, scale) == SQL_ERROR {
            return Ok(SQL_ERROR);
        }
    }
    let conn = stmt.dbc().connection();
    // SAFETY: the application's bound buffers hold the parameter sets of the bound C types.
    let value = unsafe {
        if text_c_type {
            let encoding = if c_type == SQL_C_WCHAR {
                StringEncoding::Utf16
            } else {
                StringEncoding::CodePage(stmt.dbc().char_codepage())
            };
            read_string_param(conn, &src, encoding)?
        } else {
            match sql_type {
                SQL_CHAR | SQL_VARCHAR | SQL_LONGVARCHAR => {
                    // the default C type of the character SQL types is SQL_C_CHAR
                    let codepage = if c_type == SQL_C_DEFAULT {
                        stmt.dbc().char_codepage()
                    } else {
                        widechar::CODEPAGE_UTF8
                    };
                    read_string_param(conn, &src, StringEncoding::CodePage(codepage))?
                }
                SQL_WCHAR | SQL_WVARCHAR | SQL_WLONGVARCHAR => {
                    read_string_param(conn, &src, StringEncoding::Utf16)?
                }
                SQL_BINARY | SQL_VARBINARY | SQL_LONGVARBINARY => {
                    let blob_len = src.ind() as u32 as usize;
                    let blob = std::slice::from_raw_parts(src.element(), blob_len).to_vec();
                    BlobValue(blob).value(conn)?
                }
                SQL_DECIMAL | SQL_NUMERIC => read_numeric_param(conn, &src, precision, scale)?,
                _ => match read_fixed_param(conn, &src, sql_type, c_type)? {
                    Some(value) => value,
                    None => return Ok(PARAM_ERROR),
                },
            }
        }
    };
    stmt.param_desc.set_value(value, rec_idx);
    Ok(PARAM_SUCCESS)
}

// The encoding of a bound string buffer.
#[derive(Clone, Copy)]
enum StringEncoding {
    CodePage(u32),
    Utf16,
}

// An SQL_NTS indicator is replaced by the length in bytes.
// Safety: the buffer must hold the strings of the parameter sets, the indicator be writable.
unsafe fn read_string_param(
    conn: &Connection,
    src: &ParamSource,
    encoding: StringEncoding,
) -> OdbcResult<Value> {
    let element = src.element();
    // SAFETY: guaranteed by the caller; wide strings are read unit by unit, as an element need not be aligned.
    unsafe {
        match encoding {
            StringEncoding::Utf16 => {
                let unit = |idx: usize| element.cast::<SQLWCHAR>().add(idx).read_unaligned();
                if src.ind() == SQL_NTS as SQLLEN {
                    let len = (0..).take_while(|&idx| unit(idx) != 0).count();
                    src.ind_ptr
                        .write_unaligned((len * size_of::<SQLWCHAR>()) as SQLLEN);
                }
                let utf16_len = usize::try_from(src.ind()).unwrap_or(0) / size_of::<SQLWCHAR>();
                let utf16: Vec<SQLWCHAR> = (0..utf16_len).map(unit).collect();
                let (utf8, _) = widechar::utf16_to_utf8_lenient(&utf16);
                create_varchar(conn, &utf8)
            }
            StringEncoding::CodePage(codepage) => {
                if src.ind() == SQL_NTS as SQLLEN {
                    let len = std::ffi::CStr::from_ptr(element.cast()).to_bytes().len();
                    src.ind_ptr.write_unaligned(len as SQLLEN);
                }
                let bytes = convert_sqlchar_to_bytes(element, src.ind() as SQLINTEGER);
                let Some(utf8) = widechar::codepage_to_utf8(codepage, bytes) else {
                    return Err(format!(
                        "Could not convert the character data from the code page {codepage}"
                    )
                    .into());
                };
                create_varchar(conn, &utf8)
            }
        }
    }
}

// Safety: the buffer must hold a SQL_NUMERIC_STRUCT for each parameter set.
unsafe fn read_numeric_param(
    conn: &Connection,
    src: &ParamSource,
    precision: i32,
    scale: i32,
) -> OdbcResult<Value> {
    // SAFETY: guaranteed by the caller.
    let numeric = unsafe { load_from_set::<SQL_NUMERIC_STRUCT>(src.data_ptr, src.set_idx) };
    let dec_value = if precision <= MAX_WIDTH_INT64 {
        let mut dec_val = i64::from_le_bytes(numeric.val[..8].try_into().expect("8 bytes"));
        // sign: 0 = negative, 1 = positive
        if numeric.sign == 0 {
            dec_val = dec_val.wrapping_neg();
        }
        i128::from(dec_val)
    } else {
        let magnitude = i128::from_le_bytes(numeric.val);
        if numeric.sign == 0 {
            magnitude.wrapping_neg()
        } else {
            magnitude
        }
    };
    Ok(DecimalValue {
        value: dec_value,
        width: precision as u8 as u32,
        scale: scale as u8 as u32,
    }
    .value(conn)?)
}

// `None` for a SQL type that is not supported.
// Safety: the buffer must hold a value of the C type for each parameter set.
unsafe fn read_fixed_param(
    conn: &Connection,
    src: &ParamSource,
    sql_type: SQLSMALLINT,
    c_type: SQLSMALLINT,
) -> OdbcResult<Option<Value>> {
    let (data_ptr, idx) = (src.data_ptr, src.set_idx);
    // SAFETY: guaranteed by the caller.
    let value = unsafe {
        match sql_type {
            SQL_TINYINT => match c_type {
                SQL_C_UTINYINT => load_from_set::<u8>(data_ptr, idx).value(conn)?,
                _ => load_from_set::<i8>(data_ptr, idx).value(conn)?,
            },
            SQL_SMALLINT => match c_type {
                SQL_C_USHORT => load_from_set::<u16>(data_ptr, idx).value(conn)?,
                _ => load_from_set::<i16>(data_ptr, idx).value(conn)?,
            },
            SQL_INTEGER => match c_type {
                SQL_C_ULONG => load_from_set::<u32>(data_ptr, idx).value(conn)?,
                _ => load_from_set::<i32>(data_ptr, idx).value(conn)?,
            },
            SQL_BIGINT => match c_type {
                SQL_C_UBIGINT => load_from_set::<u64>(data_ptr, idx).value(conn)?,
                _ => load_from_set::<i64>(data_ptr, idx).value(conn)?,
            },
            SQL_FLOAT => load_from_set::<f32>(data_ptr, idx).value(conn)?,
            SQL_DOUBLE => load_from_set::<f64>(data_ptr, idx).value(conn)?,
            SQL_TYPE_TIMESTAMP => {
                let ts = load_from_set::<SQL_TIMESTAMP_STRUCT>(data_ptr, idx);
                let days =
                    date::from_date(i32::from(ts.year), i32::from(ts.month), i32::from(ts.day))?;
                let micros = time::from_time(
                    i32::from(ts.hour),
                    i32::from(ts.minute),
                    i32::from(ts.second),
                    (ts.fraction / 1000) as i32,
                )?;
                TimestampValue(timestamp::from_datetime(days, micros)?).value(conn)?
            }
            SQL_TYPE_DATE => {
                let d = load_from_set::<SQL_DATE_STRUCT>(data_ptr, idx);
                DateValue(date::from_date(
                    i32::from(d.year),
                    i32::from(d.month),
                    i32::from(d.day),
                )?)
                .value(conn)?
            }
            SQL_TYPE_TIME => {
                let t = load_from_set::<SQL_TIME_STRUCT>(data_ptr, idx);
                TimeValue(time::from_time(
                    i32::from(t.hour),
                    i32::from(t.minute),
                    i32::from(t.second),
                    0,
                )?)
                .value(conn)?
            }
            _ => return Ok(None),
        }
    };
    Ok(Some(value))
}

fn validate_numeric(stmt: &mut OdbcHandleStmt, precision: i32, scale: i32) -> SQLRETURN {
    if !(1..=MAX_WIDTH_DECIMAL).contains(&precision)
        || !(0..=MAX_WIDTH_DECIMAL).contains(&scale)
        || scale > precision
    {
        // SQL_NUMERIC_STRUCT holds 38 digits; a wider DECIMAL parameter is bound as characters
        let msg = format!(
            "Numeric precision {precision} and scale {scale} not supported for a SQL_C_NUMERIC parameter: the \
             precision must be between 1 and {MAX_WIDTH_DECIMAL} and the scale between 0 and the precision. Bind a \
             DECIMAL of more digits as SQL_C_CHAR"
        );
        return stmt.set_diag(SQL_ERROR, "SQLBindParameter", &msg, SqlState::ST_HY104);
    }
    SQL_SUCCESS
}
