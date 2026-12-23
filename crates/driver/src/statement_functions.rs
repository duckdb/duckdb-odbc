//! Preparing, executing and reading statements: SQLPrepare, SQLExecDirect,
//! SQLExecute, SQLBindParameter, SQLFetch and the conversions of SQLGetData.

use std::sync::Arc;

use duckdb_neo::{
    FromValue, ToValue,
    connection::Connection,
    logical_type::LogicalTypeID,
    query_result::{QueryResult, StatementType},
    statement::Statement,
    types::{
        BlobValue, DateValue, DecimalValue, TimeValue, TimestampMsValue, TimestampNsValue,
        TimestampSecValue, TimestampTzValue, TimestampValue,
    },
    value::Value,
};
use odbc_defs::*;

use crate::api_info;
use crate::common::temporal::{date, time, timestamp};
use crate::common::{
    OdbcResult, OdbcType, create_varchar, decimal_width_and_scale, type_id_to_string, utf8_text,
};
use crate::connection_state::{CANCELED_MESSAGE, ConnectionGuard};
use crate::diagnostic::SqlState;
use crate::handle_functions::{try_handle, typed_handle_ptr};
use crate::handles::{OdbcHandleStmt, OdbcHandleType, OdbcPreparedStatement};
use crate::neo_ext;
use crate::odbc_fetch;
use crate::odbc_interval::{self, IntervalFields};
use crate::odbc_utils::{self, MAX_NUMERIC_STRUCT_PRECISION};
use crate::parameter_descriptor;
use crate::widechar;

pub(crate) fn prepare_query(hstmt: &mut OdbcHandleStmt) {
    hstmt.clear_result();
    hstmt.stmt = None;
}

// Frees the connection for the statement to run on it, `Err` with the return code when it was canceled before.
fn acquire_connection(
    hstmt: &mut OdbcHandleStmt,
    connection: &mut ConnectionGuard<'_>,
    component: &str,
) -> Result<(), SQLRETURN> {
    if connection.acquire_for(&hstmt.odbc_fetcher.stream) {
        return Ok(());
    }
    // SQLCancel of this statement, while it was reading the result of another one
    Err(hstmt.set_diag(SQL_ERROR, component, CANCELED_MESSAGE, SqlState::ST_HY008))
}

/// Prepares a parsed statement: for repeated execution (SQLPrepare), learning its parameter and result types, or to
/// run it once (SQLExecDirect). A statement that fails to prepare carries the error.
pub(crate) fn prepare_statement(
    hstmt: &OdbcHandleStmt,
    statement: Statement<'static>,
    for_repeated_execution: bool,
) -> Box<OdbcPreparedStatement> {
    let mut result = Box::<OdbcPreparedStatement>::default();
    let conn = hstmt.dbc().connection();
    let described = result.describe(&statement, conn, for_repeated_execution);
    let parameter_names: Vec<String> = statement
        .parameter_names()
        .map(|names| names.into_iter().map(str::to_owned).collect())
        .unwrap_or_default();
    result.statement = Some(statement);
    if let Err(error) = described {
        result.error = error.message().to_owned();
        return result;
    }
    if !for_repeated_execution {
        // SQLExecDirect: the result columns are taken from the result, and the parameter types are inferred when the
        // statement is executed
        return result;
    }

    // Binding learns the result columns and the parameter types. It can only tell when every parameter type can be
    // inferred, which it cannot for e.g. 'SELECT ?': those are known only once the statement is executed.
    let bound = result.bind_types(conn, &parameter_names);
    if bound.is_err() {
        // e.g. a statement that expands into several, whose columns are only known once it runs
        result.bound_all_parameters = false;
    }
    result
}

impl OdbcPreparedStatement {
    fn describe(
        &mut self,
        statement: &Statement<'static>,
        conn: &Connection,
        for_repeated_execution: bool,
    ) -> OdbcResult<()> {
        self.statement_type = statement.get_type()?;
        self.parameter_count = statement.parameter_count()?;
        if for_repeated_execution {
            // SAFETY: the statement handle keeps the prepared statement, which close_connection drops before the
            // connection.
            self.prepared = Some(unsafe { neo_ext::prepare(statement, conn) }?);
        }
        Ok(())
    }

    fn bind_types(&mut self, conn: &Connection, parameter_names: &[String]) -> OdbcResult<()> {
        let signature = self
            .statement
            .as_ref()
            .expect("set by prepare_statement")
            .bind(conn)?;
        let mut all_known = true;
        // the signature orders the parameters by their key ("1", "10", "2", ...): put them in positional order
        self.parameter_types = vec![OdbcType::default(); parameter_names.len()];
        for i in 0..signature.parameters.len()? {
            let odbc_type = OdbcType::try_from(&signature.parameters.field_type(i)?)?;
            all_known = all_known
                && odbc_type.id != LogicalTypeID::Unknown
                && odbc_type.id != LogicalTypeID::Any;
            let name = signature.parameters.name(i)?;
            if let Some(position) = parameter_names.iter().position(|n| n == name) {
                self.parameter_types[position] = odbc_type;
            }
        }
        for i in 0..signature.schema.len()? {
            let odbc_type = OdbcType::try_from(&signature.schema.field_type(i)?)?;
            all_known = all_known && odbc_type.id != LogicalTypeID::Unknown;
            self.types.push(odbc_type);
            self.names.push(signature.schema.name(i)?.to_owned());
        }
        self.bound_all_parameters = all_known;
        self.warn_unbound_parameters = !all_known;
        if !all_known {
            self.parameter_types.clear();
            self.types.clear();
            self.names.clear();
        }
        Ok(())
    }
}

pub(crate) fn finalize_stmt(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    let stmt = hstmt
        .stmt
        .as_ref()
        .expect("finalize_stmt follows prepare_statement");
    if stmt.has_error() {
        let error = stmt.error.clone();
        return hstmt.set_diag(SQL_ERROR, "PrepareStmt", &error, SqlState::ST_42000);
    }

    let parameter_count = stmt.parameter_count as SQLSMALLINT;
    let warn_unbound_parameters = stmt.warn_unbound_parameters;
    let has_prepared = stmt.prepared.is_some();
    let bound_all_parameters = stmt.bound_all_parameters;

    let mut ret = SQL_SUCCESS;
    // the parameters are known from parsing, and do not change on rebind
    hstmt.param_desc.reset_params(parameter_count);

    // Without the parameter types (as for 'SELECT ?') the result columns are unknown too: the bound columns and IRD
    // stay empty and are filled from each execution's result.
    if warn_unbound_parameters {
        ret = hstmt.set_diag(
            SQL_SUCCESS_WITH_INFO,
            "PrepareStmt",
            "Not all parameters are bound",
            SqlState::ST_01000,
        );
    }
    if !has_prepared {
        // SQLExecDirect: the IRD records are filled from the result once the statement ran, keeping the columns bound
        // so far
        hstmt.row_desc.imp_mut().fill_ird(&[], &[]);
        return ret;
    }
    if bound_all_parameters {
        let stmt = hstmt.stmt.as_ref().expect("checked above");
        hstmt.row_desc.imp_mut().fill_ird(&stmt.types, &stmt.names);
    } else {
        hstmt.row_desc.imp_mut().fill_ird(&[], &[]);
    }
    hstmt.resize_bound_cols_to_ird();
    ret
}

/// Executes the statement while there is a parameter set to process: it runs once per parameter set of a bound
/// array of parameters.
pub(crate) fn batch_execute_stmt(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    // the parameter sets are executed one after the other, not interleaved with other statements of the connection
    let state = Arc::clone(&hstmt.state);
    batch_execute(hstmt, &mut state.lock())
}

fn batch_execute(hstmt: &mut OdbcHandleStmt, connection: &mut ConnectionGuard<'_>) -> SQLRETURN {
    let mut skipped_paramset = false;
    let mut ret;
    loop {
        ret = single_execute(hstmt, connection);
        skipped_paramset = skipped_paramset || hstmt.param_desc.skip_paramset;
        if ret != SQL_STILL_EXECUTING {
            break;
        }
    }

    if !SQL_SUCCEEDED(ret) {
        return ret;
    }
    if skipped_paramset {
        // a parameter set that failed to convert was skipped, with a diagnostic
        ret = SQL_SUCCESS_WITH_INFO;
    }

    hstmt.odbc_fetcher.fetch_first();

    // When the result columns were not known when the statement was prepared, the IRD records are corrected after
    // every execution (unless the last parameter set was skipped)
    let bound_all_parameters = hstmt
        .stmt
        .as_ref()
        .is_some_and(|stmt| stmt.bound_all_parameters);
    if !bound_all_parameters && hstmt.has_result {
        hstmt
            .row_desc
            .imp_mut()
            .fill_ird(&hstmt.result_types, &hstmt.result_names);
        hstmt.resize_bound_cols_to_ird();
    }
    ret
}

fn read_result_schema(hstmt: &mut OdbcHandleStmt, res: &QueryResult<'_>) -> OdbcResult<()> {
    // only known once the result was read from, for a statement that expands into several
    let schema = res.schema()?;
    hstmt.result_types.clear();
    hstmt.result_names.clear();
    for i in 0..schema.len()? {
        hstmt
            .result_types
            .push(OdbcType::try_from(&schema.field_type(i)?)?);
        hstmt.result_names.push(schema.name(i)?.to_owned());
    }
    hstmt.result_type = res.result_type()?;
    hstmt.result_statement_type = res.statement_type()?;
    Ok(())
}

// Runs the statement with the current parameter values and reads its result: in full, or its first rows when the result
// is streamed.
fn run_statement(hstmt: &mut OdbcHandleStmt, connection: &mut ConnectionGuard<'_>) -> SQLRETURN {
    // SAFETY: the handle functions checked that the connection is open; the result is dropped before returning, or kept
    // as the open result of the connection, which is closed before it.
    let conn = unsafe { hstmt.detached_connection() };
    let executed = match &hstmt.stmt {
        Some(stmt) => stmt.execute(conn, &hstmt.param_desc.values),
        None => Err("No statement to execute".into()),
    };
    let mut res = match executed {
        Ok(res) => res,
        Err(error) => {
            // binding the statement failed
            hstmt.result_error = error.message().to_owned();
            let msg = hstmt.result_error.clone();
            return hstmt.set_diag(SQL_ERROR, "SingleExecuteStmt", &msg, SqlState::ST_42000);
        }
    };

    // DuckDB executes a statement as its result is read. Only the result of a query is streamed, as DuckDB does: any
    // other statement is run to its end here. A result that is not streamed is read in full, which frees the connection;
    // so is a streamed one that ends within its first rows, and its statement is complete as well then.
    let stream_result = hstmt.dbc().stream_results()
        && hstmt
            .stmt
            .as_ref()
            .is_some_and(|stmt| stmt.statement_type == StatementType::Select);
    let max_rows = if stream_result {
        odbc_fetch::STREAM_READ_AHEAD_ROWS
    } else {
        usize::MAX
    };
    let finished = match odbc_fetch::prefetch(hstmt, &mut res, max_rows) {
        Ok(finished) => finished,
        Err(ret) => return ret,
    };
    if let Err(error) = read_result_schema(hstmt, &res) {
        hstmt.odbc_fetcher.clear_chunks();
        hstmt.result_error = error.message().to_owned();
        let msg = hstmt.result_error.clone();
        return hstmt.set_diag(SQL_ERROR, "SingleExecuteStmt", &msg, SqlState::ST_HY000);
    }
    if !finished {
        // the rest of the result is read as it is fetched, it stays open on the connection until then
        connection.stream(&hstmt.odbc_fetcher.stream, res);
    }
    hstmt.has_result = true;
    SQL_SUCCESS
}

/// Executes the statement once, with the next parameter set.
pub(crate) fn single_execute_stmt(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    let state = Arc::clone(&hstmt.state);
    single_execute(hstmt, &mut state.lock())
}

// The parameter values are created through the connection too, which then runs the statement.
fn single_execute(hstmt: &mut OdbcHandleStmt, connection: &mut ConnectionGuard<'_>) -> SQLRETURN {
    hstmt.clear_result_holding(connection);

    hstmt.open = false;
    // SAFETY: the application keeps SQL_ATTR_ROWS_FETCHED_PTR writable.
    unsafe { odbc_utils::write_if_not_null(hstmt.rows_fetched_ptr, 0) };

    let ret = parameter_descriptor::get_param_values(hstmt);
    if ret == SQL_NEED_DATA || ret == SQL_ERROR {
        return ret;
    }
    if hstmt.param_desc.skip_paramset {
        // reported as SQL_PARAM_ERROR in the parameter status array, with a diagnostic
        return ret;
    }

    if let Err(ret) = acquire_connection(hstmt, connection, "SingleExecuteStmt") {
        return ret;
    }
    let run_ret = run_statement(hstmt, connection);
    // also when the statement failed: e.g. a COMMIT that failed rolled the transaction back
    let statement_type = hstmt
        .stmt
        .as_ref()
        .map_or(StatementType::Invalid, |s| s.statement_type);
    if let Err(error) = connection.after_statement(statement_type) {
        return hstmt.set_diag(
            SQL_ERROR,
            "SingleExecuteStmt",
            error.message(),
            SqlState::ST_HY000,
        );
    }
    if !SQL_SUCCEEDED(run_ret) {
        return run_ret;
    }

    hstmt.open = true;
    if ret == SQL_STILL_EXECUTING {
        return SQL_STILL_EXECUTING;
    }
    SQL_SUCCESS
}

pub(crate) fn fetch_stmt_result(
    hstmt: &mut OdbcHandleStmt,
    fetch_orientation: SQLSMALLINT,
    fetch_offset: SQLLEN,
) -> SQLRETURN {
    if !hstmt.open {
        return SQL_NO_DATA;
    }
    odbc_fetch::fetch(hstmt, fetch_orientation, fetch_offset)
}

//===--------------------------------------------------------------------===//
// SQLGetData
//===--------------------------------------------------------------------===//

fn validate_type(
    input: LogicalTypeID,
    expected: LogicalTypeID,
    hstmt: &mut OdbcHandleStmt,
) -> SQLRETURN {
    if input != expected {
        let msg = format!(
            "Type mismatch error: received {}, but expected {}",
            type_id_to_string(input),
            type_id_to_string(expected)
        );
        return hstmt.set_diag(SQL_ERROR, "ValidateType", &msg, SqlState::ST_07006);
    }
    SQL_SUCCESS
}

fn throw_invalid_cast(
    component: &str,
    from: &Value,
    to_type: LogicalTypeID,
    hstmt: &mut OdbcHandleStmt,
) -> OdbcResult<SQLRETURN> {
    let msg = format!(
        "Not implemented Error: Unimplemented type for cast ({} -> {})",
        from.logical_type()?.to_text()?,
        type_id_to_string(to_type)
    );
    Ok(hstmt.set_diag(SQL_ERROR, component, &msg, SqlState::ST_22007))
}

// A value of a DECIMAL wider than 38 digits, exact at the largest scale up to the column's that fits 38 digits (only
// trailing zeros of the fraction are dropped); 22003 when it needs more digits, it is never rounded.
fn wide_decimal_as_numeric(
    hstmt: &mut OdbcHandleStmt,
    val: &Value,
) -> OdbcResult<(SQL_NUMERIC_STRUCT, SQLRETURN)> {
    let logical_type = val.logical_type()?;
    let mut scale = decimal_width_and_scale(&logical_type)?.1 as usize;
    // the text of a DECIMAL is its digits, with a sign when negative and a decimal point when the scale is not zero
    let text = hstmt.value_to_string(val)?;

    let max_digits = usize::from(MAX_NUMERIC_STRUCT_PRECISION);
    let mut negative = false;
    let mut digits = String::new();
    for c in text.chars() {
        if c == '-' {
            negative = true;
        } else if c.is_ascii_digit() && (c != '0' || !digits.is_empty()) {
            digits.push(c);
        }
    }
    while (digits.len() > max_digits || scale > max_digits)
        && scale > 0
        && (digits.is_empty() || digits.ends_with('0'))
    {
        digits.pop();
        scale -= 1;
    }
    if digits.len() > max_digits || scale > max_digits {
        let msg = format!(
            "Numeric value out of range: the {} value does not fit the 38 digits of SQL_NUMERIC_STRUCT, fetch it as \
             SQL_C_CHAR instead",
            logical_type.to_text()?
        );
        let ret = hstmt.set_diag(SQL_ERROR, "SQLGetData", &msg, SqlState::ST_22003);
        return Ok((SQL_NUMERIC_STRUCT::default(), ret));
    }

    // val is the little-endian magnitude: 38 digits always fit its 16 bytes
    let mut numeric = SQL_NUMERIC_STRUCT::default();
    for c in digits.bytes() {
        let mut carry = u32::from(c - b'0');
        for byte in numeric.val.iter_mut() {
            let cur = u32::from(*byte) * 10 + carry;
            *byte = (cur & 0xFF) as u8;
            carry = cur >> 8;
        }
    }
    numeric.precision = MAX_NUMERIC_STRUCT_PRECISION;
    numeric.scale = scale as SQLSCHAR;
    numeric.sign = if negative { 0 } else { 1 };
    Ok((numeric, SQL_SUCCESS))
}

// Safety: `target_value_ptr` must be valid for writing a `T`, `str_len_or_ind_ptr` null or writable.
unsafe fn get_internal_value<T: FromValue + Default>(
    hstmt: &mut OdbcHandleStmt,
    val: &Value,
    type_id: LogicalTypeID,
    target_value_ptr: SQLPOINTER,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> SQLRETURN {
    // When the driver returns fixed-length data, such as an integer or a date structure, the driver ignores
    // BufferLength (see SQLBindCol in the ODBC docs).
    let casted = hstmt
        .cast(val, type_id)
        .and_then(|casted| Ok(casted.get::<T>()?));
    match casted {
        Ok(casted) => {
            // SAFETY: forwarded from the caller.
            unsafe {
                odbc_utils::store(target_value_ptr, casted.unwrap_or_default());
                odbc_utils::write_if_not_null(str_len_or_ind_ptr, size_of::<T>() as SQLLEN);
            }
            SQL_SUCCESS
        }
        Err(error) => {
            // a DECIMAL casts to every numeric type, so the cast only fails for a value that the target does not hold
            let is_decimal = val
                .logical_type()
                .and_then(|logical_type| logical_type.id())
                .is_ok_and(|id| id == LogicalTypeID::Decimal);
            let state = if is_decimal {
                SqlState::ST_22003
            } else {
                SqlState::ST_07006
            };
            hstmt.set_diag(SQL_ERROR, "GetInternalValue", &error.raw_message(), state)
        }
    }
}

// Returns a value as an integer C type. ODBC truncates the fraction of a number that it converts to an integer and
// reports that as SQLSTATE 01S07, while the cast of the engine rounds: a DECIMAL that has a fraction is truncated
// here, from its text, which also holds for a DECIMAL wider than 38 digits.
// Safety: as get_internal_value.
unsafe fn get_integer_value<T: FromValue + Default>(
    hstmt: &mut OdbcHandleStmt,
    val: &Value,
    type_id: LogicalTypeID,
    target_value_ptr: SQLPOINTER,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> OdbcResult<SQLRETURN> {
    let val_type = val.logical_type()?;
    if val_type.id()? != LogicalTypeID::Decimal || decimal_width_and_scale(&val_type)?.1 == 0 {
        // SAFETY: forwarded from the caller.
        return Ok(unsafe {
            get_internal_value::<T>(hstmt, val, type_id, target_value_ptr, str_len_or_ind_ptr)
        });
    }
    // the text of a DECIMAL is its digits, with a sign when negative and a decimal point before the fraction
    let text = hstmt.value_to_string(val)?;
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let truncated = fraction.bytes().any(|digit| digit != b'0');
    // also for a negative value: when its whole part is zero, an unsigned type holds it
    let whole = if whole.bytes().any(|c| matches!(c, b'1'..=b'9')) {
        whole
    } else {
        "0"
    };
    let casted = create_varchar(hstmt.dbc().connection(), whole.as_bytes())
        .and_then(|whole| hstmt.cast(&whole, type_id))
        .and_then(|casted| Ok(casted.get::<T>()?));
    let casted = match casted {
        Ok(casted) => casted.unwrap_or_default(),
        Err(error) => {
            // the whole part of the value does not fit the integer type
            let msg = format!("Numeric value out of range: {}", error.raw_message());
            return Ok(hstmt.set_diag(SQL_ERROR, "SQLGetData", &msg, SqlState::ST_22003));
        }
    };
    // SAFETY: forwarded from the caller.
    unsafe {
        odbc_utils::store(target_value_ptr, casted);
        odbc_utils::write_if_not_null(str_len_or_ind_ptr, size_of::<T>() as SQLLEN);
    }
    if truncated {
        let msg = format!(
            "Fractional truncation: the fraction of the {} value is not returned in an integer type",
            val_type.to_text()?
        );
        return Ok(hstmt.set_diag(
            SQL_SUCCESS_WITH_INFO,
            "SQLGetData",
            &msg,
            SqlState::ST_01S07,
        ));
    }
    Ok(SQL_SUCCESS)
}

// In the type's own unit.
fn get_timestamp_value(val: &Value, type_id: LogicalTypeID) -> OdbcResult<i64> {
    Ok(match type_id {
        LogicalTypeID::TimestampSec => val.get::<TimestampSecValue>()?.map_or(0, |v| v.0),
        LogicalTypeID::TimestampMs => val.get::<TimestampMsValue>()?.map_or(0, |v| v.0),
        LogicalTypeID::TimestampNs => val.get::<TimestampNsValue>()?.map_or(0, |v| v.0),
        _ => val.get::<TimestampValue>()?.map_or(0, |v| v.0),
    })
}

// As a TIMESTAMP (microseconds), infinities included.
fn get_timestamp(val: &Value, type_id: LogicalTypeID) -> OdbcResult<i64> {
    let input = get_timestamp_value(val, type_id)?;
    if !timestamp::is_finite(input) {
        return Ok(input);
    }
    Ok(match type_id {
        LogicalTypeID::TimestampSec => timestamp::from_epoch_seconds(input)?,
        LogicalTypeID::TimestampMs => timestamp::from_epoch_ms(input)?,
        LogicalTypeID::TimestampNs => timestamp::from_epoch_nano_seconds(input),
        _ => input,
    })
}

// `None` (with a diagnostic) when it does not convert.
fn cast_string_value(
    hstmt: &mut OdbcHandleStmt,
    val: &Value,
    type_id: LogicalTypeID,
) -> Option<Value> {
    match hstmt.cast(val, type_id) {
        Ok(value) => Some(value),
        Err(error) => {
            hstmt.set_diag(
                SQL_ERROR,
                "GetDataStmtResult",
                &error.raw_message(),
                SqlState::ST_07006,
            );
            None
        }
    }
}

// Returns the value in parts over repeated calls (01004 while truncated), then SQL_NO_DATA; the terminator has
// `char_size` bytes. Safety: `target_value_ptr` null or writable for `buffer_length` bytes, the indicator likewise.
unsafe fn get_variable_value(
    col_idx: usize,
    hstmt: &mut OdbcHandleStmt,
    target_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
    val_buf: &[u8],
    char_size: usize,
) -> SQLRETURN {
    let null_terminate = char_size > 0;
    // reset the stored length if the column has changed
    hstmt
        .odbc_fetcher
        .set_last_fetched_variable_val(col_idx as i64);
    // the length of the part of the field that was returned previously
    let last_len = hstmt.odbc_fetcher.get_last_fetched_length();
    // the value was already returned in full by the previous calls
    if !val_buf.is_empty() && last_len >= val_buf.len() {
        return SQL_NO_DATA;
    }
    // the driver counts the null-termination character when returning character data to *TargetValuePtr, which must
    // therefore contain space for it; a negative length compares as a huge one
    let buffer_length_bytes = buffer_length as usize;
    if null_terminate && buffer_length_bytes < char_size {
        return hstmt.set_diag(
            SQL_ERROR,
            "SQLGetData",
            "TargetValuePtr size is insufficient",
            SqlState::ST_HY090,
        );
    }

    let buffer_effective_size = buffer_length_bytes.wrapping_sub(char_size);
    let remaining_len = val_buf.len() - last_len;

    // only the length is requested by the client
    if target_value_ptr.is_null() {
        if !str_len_or_ind_ptr.is_null() {
            // SAFETY: checked above.
            unsafe { str_len_or_ind_ptr.write_unaligned(remaining_len as SQLLEN) };
            return SQL_SUCCESS;
        }
        return hstmt.set_diag(
            SQL_ERROR,
            "SQLGetData",
            "Could not set StrLen_or_IndPtr",
            SqlState::ST_HY090,
        );
    }

    let mut ret = SQL_SUCCESS;
    let mut out_len = remaining_len;
    // the buffer is too small: more calls from the client are needed
    if out_len > buffer_effective_size {
        out_len = buffer_effective_size;
        ret = hstmt.set_diag(
            SQL_SUCCESS_WITH_INFO,
            "SQLGetData",
            "Not all the data for the specified column could be retrieved, the length of the data remaining in the \
             specific column prior to the current call to SQLGetData is returned in *StrLen_or_IndPtr.",
            SqlState::ST_01004,
        );
    }
    // SAFETY: out_len plus the terminator fit buffer_length bytes.
    unsafe {
        let target = target_value_ptr.cast::<u8>();
        std::ptr::copy_nonoverlapping(val_buf[last_len..].as_ptr(), target, out_len);
        std::ptr::write_bytes(target.add(out_len), 0, char_size);
        // the length of the data after conversion and before truncation, terminator excluded
        odbc_utils::write_if_not_null(str_len_or_ind_ptr, remaining_len as SQLLEN);
    }
    // the length of data already written, for the next calls
    hstmt
        .odbc_fetcher
        .set_last_fetched_length(last_len + out_len);
    ret
}

// Not comprehensive: clients are not expected to use SQL_C_DEFAULT.
fn resolve_default_type(type_id: LogicalTypeID, max_len: SQLLEN) -> SQLSMALLINT {
    use LogicalTypeID::*;
    match type_id {
        Boolean => SQL_C_BIT,
        TinyInt => SQL_C_TINYINT,
        UTinyInt => SQL_C_UTINYINT,
        SmallInt => {
            if max_len < 2 {
                SQL_C_TINYINT
            } else {
                SQL_C_SHORT
            }
        }
        USmallInt => {
            if max_len < 2 {
                SQL_C_UTINYINT
            } else {
                SQL_C_USHORT
            }
        }
        Integer => match max_len {
            ..2 => SQL_C_TINYINT,
            2..4 => SQL_C_SHORT,
            _ => SQL_C_LONG,
        },
        UInteger => match max_len {
            ..2 => SQL_C_UTINYINT,
            2..4 => SQL_C_USHORT,
            _ => SQL_C_ULONG,
        },
        BigInt => match max_len {
            ..2 => SQL_C_TINYINT,
            2..4 => SQL_C_SHORT,
            4..8 => SQL_C_LONG,
            _ => SQL_C_SBIGINT,
        },
        UBigInt => match max_len {
            ..2 => SQL_C_UTINYINT,
            2..4 => SQL_C_USHORT,
            4..8 => SQL_C_ULONG,
            _ => SQL_C_UBIGINT,
        },
        Float => SQL_C_FLOAT,
        Double => {
            if max_len < 8 {
                SQL_C_FLOAT
            } else {
                SQL_C_DOUBLE
            }
        }
        _ => SQL_C_CHAR,
    }
}

// The buffer need not be aligned; the struct starts zeroed, so fields `fill` does not set are 0.
// Safety: `ptr` must be writable for a `T`, and `T` an ODBC struct of integers (zero is a valid value).
unsafe fn write_struct<T: Copy>(ptr: SQLPOINTER, fill: impl FnOnce(&mut T)) {
    // SAFETY: guaranteed by the caller.
    unsafe {
        let mut value: T = std::mem::zeroed();
        fill(&mut value);
        ptr.cast::<T>().write_unaligned(value);
    }
}

/// SQLGetData: converts column `col_or_param_num` (1-based) of the current row to `target_type`.
///
/// # Safety
/// `target_value_ptr` must be null or valid for writing a value of `target_type` (or `buffer_length` bytes for
/// variable-length types), `str_len_or_ind_ptr` null or writable.
pub(crate) unsafe fn get_data_stmt_result(
    hstmt: &mut OdbcHandleStmt,
    col_or_param_num: SQLUSMALLINT,
    target_type: SQLSMALLINT,
    target_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> SQLRETURN {
    // SAFETY: forwarded from the caller.
    let result = unsafe {
        get_data_internal(
            hstmt,
            col_or_param_num,
            target_type,
            target_value_ptr,
            buffer_length,
            str_len_or_ind_ptr,
        )
    };
    match result {
        Ok(ret) => ret,
        Err(error) => hstmt.set_diag(SQL_ERROR, "SQLGetData", error.message(), SqlState::ST_HY000),
    }
}

struct GetDataTarget {
    col_idx: usize,
    val: Value,
    val_type_id: LogicalTypeID,
    target: SQLPOINTER,
    buffer_length: SQLLEN,
    ind: *mut SQLLEN,
}

unsafe fn get_data_internal(
    hstmt: &mut OdbcHandleStmt,
    col_or_param_num: SQLUSMALLINT,
    target_type: SQLSMALLINT,
    target_value_ptr: SQLPOINTER,
    buffer_length: SQLLEN,
    str_len_or_ind_ptr: *mut SQLLEN,
) -> OdbcResult<SQLRETURN> {
    if target_value_ptr.is_null() && !odbc_utils::is_char_type(target_type) {
        return Ok(SQL_ERROR);
    }

    let col_idx = usize::from(col_or_param_num.saturating_sub(1));
    if !hstmt.odbc_fetcher.has_current_row() {
        return Ok(hstmt.set_diag(
            SQL_ERROR,
            "SQLGetData",
            "The cursor is not positioned on a row",
            SqlState::ST_24000,
        ));
    }
    if col_idx >= hstmt.row_desc.imp().records.len() {
        return Ok(hstmt.set_diag(
            SQL_ERROR,
            "SQLGetData",
            "Invalid descriptor index",
            SqlState::ST_07009,
        ));
    }

    let mut val = hstmt.odbc_fetcher.get_value(col_idx)?;
    if val.is_null()? {
        if str_len_or_ind_ptr.is_null() {
            return Ok(SQL_ERROR);
        }
        // SAFETY: checked above.
        unsafe { str_len_or_ind_ptr.write_unaligned(SQL_NULL_DATA) };
        return Ok(SQL_SUCCESS);
    }

    let mut val_type_id = val.logical_type()?.id()?;
    if val_type_id == LogicalTypeID::TimestampTz {
        let utc_micros = val.get::<TimestampTzValue>()?.map_or(0, |v| v.0);
        let utc_offset_micros = odbc_utils::get_utc_offset_micros_from_os(utc_micros);
        val = TimestampValue(utc_micros.wrapping_add(utc_offset_micros))
            .value(hstmt.dbc().connection())?;
        val_type_id = LogicalTypeID::Timestamp;
    }

    let target_type_resolved = if target_type == SQL_C_DEFAULT {
        resolve_default_type(val_type_id, buffer_length)
    } else {
        target_type
    };

    let data = GetDataTarget {
        col_idx,
        val,
        val_type_id,
        target: target_value_ptr,
        buffer_length,
        ind: str_len_or_ind_ptr,
    };
    // SAFETY: the caller guarantees the target buffer for the C type.
    unsafe { convert_value(hstmt, &data, target_type_resolved) }
}

// Safety: as get_data_stmt_result.
#[inline(always)]
unsafe fn convert_value(
    hstmt: &mut OdbcHandleStmt,
    data: &GetDataTarget,
    target_type: SQLSMALLINT,
) -> OdbcResult<SQLRETURN> {
    let (val, target, ind) = (&data.val, data.target, data.ind);
    // SAFETY: the caller guarantees the target buffer for the C type.
    unsafe {
        Ok(match target_type {
            SQL_C_SHORT | SQL_C_SSHORT => {
                get_integer_value::<i16>(hstmt, val, LogicalTypeID::SmallInt, target, ind)?
            }
            SQL_C_USHORT => {
                get_integer_value::<u16>(hstmt, val, LogicalTypeID::USmallInt, target, ind)?
            }
            SQL_C_LONG | SQL_C_SLONG => {
                get_integer_value::<i32>(hstmt, val, LogicalTypeID::Integer, target, ind)?
            }
            SQL_C_ULONG => {
                get_integer_value::<u32>(hstmt, val, LogicalTypeID::UInteger, target, ind)?
            }
            SQL_C_FLOAT => get_internal_value::<f32>(hstmt, val, LogicalTypeID::Float, target, ind),
            SQL_C_DOUBLE => {
                get_internal_value::<f64>(hstmt, val, LogicalTypeID::Double, target, ind)
            }
            SQL_C_BIT => {
                // the driver has always converted to the CHAR type here, which no value casts to, so SQL_C_BIT is
                // refused for every column type (see the result_conversion test)
                let msg = format!(
                    "Conversion Error: Unimplemented type for cast ({} -> CHAR)",
                    val.logical_type()?.to_text()?
                );
                hstmt.set_diag(SQL_ERROR, "GetInternalValue", &msg, SqlState::ST_07006)
            }
            SQL_C_TINYINT | SQL_C_STINYINT => {
                get_integer_value::<i8>(hstmt, val, LogicalTypeID::TinyInt, target, ind)?
            }
            SQL_C_UTINYINT => {
                get_integer_value::<u8>(hstmt, val, LogicalTypeID::UTinyInt, target, ind)?
            }
            SQL_C_SBIGINT => {
                get_integer_value::<i64>(hstmt, val, LogicalTypeID::BigInt, target, ind)?
            }
            SQL_C_UBIGINT => {
                get_integer_value::<u64>(hstmt, val, LogicalTypeID::UBigInt, target, ind)?
            }
            SQL_C_WCHAR | SQL_C_BINARY | SQL_C_CHAR => get_variable_data(hstmt, data, target_type)?,
            SQL_C_NUMERIC => get_numeric(hstmt, data)?,
            SQL_C_TYPE_DATE => get_date(hstmt, data)?,
            SQL_C_TYPE_TIME => get_time(hstmt, data)?,
            SQL_C_TYPE_TIMESTAMP => get_timestamp_struct(hstmt, data)?,
            SQL_C_INTERVAL_YEAR
            | SQL_C_INTERVAL_MONTH
            | SQL_C_INTERVAL_DAY
            | SQL_C_INTERVAL_HOUR
            | SQL_C_INTERVAL_MINUTE
            | SQL_C_INTERVAL_SECOND
            | SQL_C_INTERVAL_YEAR_TO_MONTH
            | SQL_C_INTERVAL_DAY_TO_HOUR
            | SQL_C_INTERVAL_DAY_TO_MINUTE
            | SQL_C_INTERVAL_DAY_TO_SECOND
            | SQL_C_INTERVAL_HOUR_TO_MINUTE
            | SQL_C_INTERVAL_HOUR_TO_SECOND
            | SQL_C_INTERVAL_MINUTE_TO_SECOND => get_interval_struct(hstmt, data, target_type)?,
            _ => hstmt.set_diag(
                SQL_ERROR,
                "GetDataStmtResult",
                "Data type not supported",
                SqlState::ST_HY004,
            ),
        })
    }
}

// Safety: as get_data_stmt_result.
unsafe fn get_variable_data(
    hstmt: &mut OdbcHandleStmt,
    data: &GetDataTarget,
    target_type: SQLSMALLINT,
) -> OdbcResult<SQLRETURN> {
    let val = &data.val;
    let (bytes, char_size) = match target_type {
        SQL_C_WCHAR => {
            let val_str = hstmt.value_to_string(val)?;
            // the UTF-16 conversion gives the length (in bytes) even when the data is not returned
            let utf16: Vec<u8> = val_str.encode_utf16().flat_map(u16::to_ne_bytes).collect();
            (utf16, size_of::<SQLWCHAR>())
        }
        SQL_C_BINARY => {
            // binary values are treated as BLOBs
            let blob = if data.val_type_id == LogicalTypeID::Blob {
                val.get::<BlobValue>()?.map_or_else(Vec::new, |b| b.0)
            } else {
                let text = hstmt.value_to_string(val)?;
                let text = create_varchar(hstmt.dbc().connection(), text.as_bytes())?;
                let Some(blob_val) = cast_string_value(hstmt, &text, LogicalTypeID::Blob) else {
                    return Ok(SQL_ERROR);
                };
                blob_val.get::<BlobValue>()?.map_or_else(Vec::new, |b| b.0)
            };
            (blob, 0)
        }
        _ => {
            let val_str = hstmt.value_to_string(val)?;
            // the application may expect the data in an ANSI code page instead of UTF-8
            let codepage = hstmt.dbc().char_codepage();
            let Some(converted) = widechar::utf8_to_codepage(codepage, val_str.into_bytes()) else {
                return Ok(hstmt.set_diag(
                    SQL_ERROR,
                    "SQLGetData",
                    &format!("Could not convert the character data to the code page {codepage}"),
                    SqlState::ST_22018,
                ));
            };
            (converted, 1)
        }
    };
    // SAFETY: forwarded from the caller.
    Ok(unsafe {
        get_variable_value(
            data.col_idx,
            hstmt,
            data.target,
            data.buffer_length,
            data.ind,
            &bytes,
            char_size,
        )
    })
}

// Safety: as get_data_stmt_result.
unsafe fn get_numeric(hstmt: &mut OdbcHandleStmt, data: &GetDataTarget) -> OdbcResult<SQLRETURN> {
    if validate_type(data.val_type_id, LogicalTypeID::Decimal, hstmt) != SQL_SUCCESS {
        return Ok(SQL_ERROR);
    }

    let val = &data.val;
    let width = decimal_width_and_scale(&val.logical_type()?)?.0;
    let mut ret = SQL_SUCCESS;
    let mut error = None;
    // SAFETY: the caller guarantees a buffer for a SQL_NUMERIC_STRUCT.
    unsafe {
        // filled in place: the struct stays zeroed when the value does not convert
        write_struct::<SQL_NUMERIC_STRUCT>(data.target, |numeric| {
            if width > u32::from(MAX_NUMERIC_STRUCT_PRECISION) {
                // a DECIMAL wider than SQL_NUMERIC_STRUCT: exact when the value fits the struct
                match wide_decimal_as_numeric(hstmt, val) {
                    Ok((converted, r)) => {
                        *numeric = converted;
                        ret = r;
                    }
                    Err(e) => error = Some(e),
                }
                return;
            }
            // precision and scale are taken from the column type, val holds the unscaled integer at that scale
            match val.get::<DecimalValue>() {
                Ok(Some(decimal)) => {
                    numeric.precision = decimal.width as SQLCHAR;
                    numeric.scale = decimal.scale as SQLSCHAR;
                    numeric.sign = if decimal.value < 0 { 0 } else { 1 };
                    // cannot overflow: the widest DECIMAL here has 38 digits
                    numeric.val = decimal.value.unsigned_abs().to_le_bytes();
                }
                Ok(None) => {}
                Err(e) => error = Some(e.into()),
            }
        });
    }
    if let Some(error) = error {
        return Err(error);
    }
    if ret == SQL_SUCCESS {
        // SAFETY: the caller guarantees a writable indicator or null.
        unsafe {
            odbc_utils::write_if_not_null(data.ind, size_of::<SQL_NUMERIC_STRUCT>() as SQLLEN)
        };
    }
    Ok(ret)
}

// Safety: as get_data_stmt_result.
unsafe fn get_date(hstmt: &mut OdbcHandleStmt, data: &GetDataTarget) -> OdbcResult<SQLRETURN> {
    let val = &data.val;
    let days = match data.val_type_id {
        LogicalTypeID::Date => val.get::<DateValue>()?.map_or(0, |d| d.0),
        LogicalTypeID::TimestampSec
        | LogicalTypeID::TimestampMs
        | LogicalTypeID::Timestamp
        | LogicalTypeID::TimestampNs => match get_timestamp(val, data.val_type_id) {
            Ok(ts) => timestamp::get_date(ts),
            Err(error) => {
                hstmt.set_diag(
                    SQL_ERROR,
                    "CastTimestampValue",
                    &error.raw_message(),
                    SqlState::ST_22007,
                );
                return Ok(SQL_ERROR);
            }
        },
        LogicalTypeID::Varchar => {
            let Some(date_val) = cast_string_value(hstmt, val, LogicalTypeID::Date) else {
                return Ok(SQL_ERROR);
            };
            date_val.get::<DateValue>()?.map_or(0, |d| d.0)
        }
        _ => return throw_invalid_cast("GetDataStmtResult", val, LogicalTypeID::Date, hstmt),
    };
    // SAFETY: the caller guarantees a buffer for a SQL_DATE_STRUCT and a writable indicator or null.
    unsafe {
        data.target
            .cast::<SQL_DATE_STRUCT>()
            .write_unaligned(date::convert(days).into());
        odbc_utils::write_if_not_null(data.ind, size_of::<SQL_DATE_STRUCT>() as SQLLEN);
    }
    Ok(SQL_SUCCESS)
}

// Safety: as get_data_stmt_result.
unsafe fn get_time(hstmt: &mut OdbcHandleStmt, data: &GetDataTarget) -> OdbcResult<SQLRETURN> {
    let val = &data.val;
    let micros = match data.val_type_id {
        LogicalTypeID::Time => val.get::<TimeValue>()?.map_or(0, |t| t.0),
        LogicalTypeID::TimestampSec
        | LogicalTypeID::TimestampMs
        | LogicalTypeID::Timestamp
        | LogicalTypeID::TimestampNs => {
            match get_timestamp(val, data.val_type_id).and_then(|ts| Ok(timestamp::get_time(ts)?)) {
                Ok(micros) => micros,
                Err(error) => {
                    hstmt.set_diag(
                        SQL_ERROR,
                        "CastTimestampValue",
                        &error.raw_message(),
                        SqlState::ST_22007,
                    );
                    return Ok(SQL_ERROR);
                }
            }
        }
        LogicalTypeID::Varchar => {
            let Some(time_val) = cast_string_value(hstmt, val, LogicalTypeID::Time) else {
                return Ok(SQL_ERROR);
            };
            time_val.get::<TimeValue>()?.map_or(0, |t| t.0)
        }
        _ => return throw_invalid_cast("GetDataStmtResult", val, LogicalTypeID::Time, hstmt),
    };
    // SAFETY: the caller guarantees a buffer for a SQL_TIME_STRUCT and a writable indicator or null.
    unsafe {
        data.target
            .cast::<SQL_TIME_STRUCT>()
            .write_unaligned(time::convert(micros).into());
        odbc_utils::write_if_not_null(data.ind, size_of::<SQL_TIME_STRUCT>() as SQLLEN);
    }
    Ok(SQL_SUCCESS)
}

// Safety: as get_data_stmt_result.
unsafe fn get_timestamp_struct(
    hstmt: &mut OdbcHandleStmt,
    data: &GetDataTarget,
) -> OdbcResult<SQLRETURN> {
    let val = &data.val;
    let ts = match data.val_type_id {
        LogicalTypeID::TimestampSec
        | LogicalTypeID::TimestampMs
        | LogicalTypeID::Timestamp
        | LogicalTypeID::TimestampNs => match get_timestamp(val, data.val_type_id) {
            Ok(ts) => ts,
            Err(error) => {
                return Ok(hstmt.set_diag(
                    SQL_ERROR,
                    "GetDataStmtResult",
                    &error.raw_message(),
                    SqlState::ST_22007,
                ));
            }
        },
        LogicalTypeID::Date => {
            let days = val.get::<DateValue>()?.map_or(0, |d| d.0);
            match timestamp::try_from_date(days) {
                Some(ts) => ts,
                None => {
                    return Ok(hstmt.set_diag(
                        SQL_ERROR,
                        "GetDataStmtResult",
                        "Unimplemented type for cast (DATE -> TIMESTAMP)",
                        SqlState::ST_07006,
                    ));
                }
            }
        }
        // PyODBC requests a TIME column as SQL_TYPE_TIMESTAMP, which the engine does not cast: the time of day on
        // 1970-01-01
        LogicalTypeID::Time => val.get::<TimeValue>()?.map_or(0, |t| t.0),
        LogicalTypeID::Varchar => {
            let Some(ts_val) = cast_string_value(hstmt, val, LogicalTypeID::Timestamp) else {
                return Ok(SQL_ERROR);
            };
            ts_val.get::<TimestampValue>()?.map_or(0, |t| t.0)
        }
        _ => {
            return throw_invalid_cast("GetDataStmtResult", val, LogicalTypeID::Timestamp, hstmt);
        }
    };
    let Ok((d, t)) = timestamp::convert(ts) else {
        return Ok(hstmt.set_diag(
            SQL_ERROR,
            "GetDataStmtResult",
            "Can't get TIME of infinite TIMESTAMP",
            SqlState::ST_22007,
        ));
    };
    let (date_struct, time_struct) = (SQL_DATE_STRUCT::from(d), SQL_TIME_STRUCT::from(t));
    // SAFETY: the caller guarantees a buffer for a SQL_TIMESTAMP_STRUCT and a writable indicator or null.
    unsafe {
        data.target
            .cast::<SQL_TIMESTAMP_STRUCT>()
            .write_unaligned(SQL_TIMESTAMP_STRUCT {
                year: date_struct.year,
                month: date_struct.month,
                day: date_struct.day,
                hour: time_struct.hour,
                minute: time_struct.minute,
                second: time_struct.second,
                fraction: (t.micros as SQLUINTEGER).wrapping_mul(1000),
            });
        odbc_utils::write_if_not_null(data.ind, size_of::<SQL_TIMESTAMP_STRUCT>() as SQLLEN);
    }
    Ok(SQL_SUCCESS)
}

// Safety: as get_data_stmt_result.
unsafe fn get_interval_struct(
    hstmt: &mut OdbcHandleStmt,
    data: &GetDataTarget,
    target_type: SQLSMALLINT,
) -> OdbcResult<SQLRETURN> {
    let val = &data.val;
    let Some(interval) = odbc_interval::get_interval(val, hstmt)? else {
        return throw_invalid_cast("GetDataStmtResult", val, LogicalTypeID::Interval, hstmt);
    };
    // SAFETY: the caller guarantees a buffer for a SQL_INTERVAL_STRUCT and a writable indicator or null.
    unsafe {
        write_struct::<SQL_INTERVAL_STRUCT>(data.target, |interval_struct| {
            interval_struct.set_interval(&interval, target_type)
        });
        odbc_utils::write_if_not_null(data.ind, size_of::<SQL_INTERVAL_STRUCT>() as SQLLEN);
    }
    Ok(SQL_SUCCESS)
}

//===--------------------------------------------------------------------===//
// SQLExecDirect, SQLPrepare, SQLBindParameter
//===--------------------------------------------------------------------===//

fn parse_query(hstmt: &OdbcHandleStmt, query: &[u8]) -> OdbcResult<Vec<Statement<'static>>> {
    neo_ext::parse(hstmt.dbc().connection(), utf8_text(query)?)
}

/// SQLExecDirect: runs the statements in `query` one after another.
pub(crate) fn exec_direct_stmt(hstmt: &mut OdbcHandleStmt, query: impl AsRef<[u8]>) -> SQLRETURN {
    let mut success_with_info = false;
    prepare_query(hstmt);

    // the statements are run one after the other, not interleaved with other statements of the connection
    let state = Arc::clone(&hstmt.state);
    let mut connection = state.lock();
    if let Err(ret) = acquire_connection(hstmt, &mut connection, "SQLExecDirect") {
        return ret;
    }

    // parse all the statements before running any of them
    let statements = match parse_query(hstmt, query.as_ref()) {
        Ok(statements) => statements,
        Err(error) => {
            return hstmt.set_diag(
                SQL_ERROR,
                "SQLExecDirect",
                error.message(),
                SqlState::ST_42000,
            );
        }
    };

    let mut ret = SQL_SUCCESS;
    for statement in statements {
        hstmt.stmt = Some(prepare_statement(hstmt, statement, false));
        ret = finalize_stmt(hstmt);
        if hstmt.stmt.as_ref().is_some_and(|stmt| stmt.has_error()) || !SQL_SUCCEEDED(ret) {
            return ret;
        } else if ret == SQL_SUCCESS_WITH_INFO {
            success_with_info = true;
        }

        ret = batch_execute(hstmt, &mut connection);
        if !SQL_SUCCEEDED(ret) {
            return ret;
        } else if ret == SQL_SUCCESS_WITH_INFO {
            success_with_info = true;
        }
    }
    if success_with_info {
        SQL_SUCCESS_WITH_INFO
    } else {
        ret
    }
}

/// SQLPrepare: prepares the single statement in `query`.
pub(crate) fn prepare_stmt(hstmt: &mut OdbcHandleStmt, query: impl AsRef<[u8]>) -> SQLRETURN {
    prepare_query(hstmt);

    // preparing and binding the statement run on the connection
    let state = Arc::clone(&hstmt.state);
    let mut connection = state.lock();
    if let Err(ret) = acquire_connection(hstmt, &mut connection, "SQLPrepare") {
        return ret;
    }

    let statement =
        parse_query(hstmt, query.as_ref()).and_then(|mut statements| match statements.len() {
            1 => Ok(statements.remove(0)),
            0 => Err("No statement to prepare!".into()),
            _ => Err("Cannot prepare multiple statements at once!".into()),
        });
    match statement {
        Ok(statement) => hstmt.stmt = Some(prepare_statement(hstmt, statement, true)),
        Err(error) => {
            hstmt.stmt = Some(Box::new(OdbcPreparedStatement {
                error: error.message().to_owned(),
                ..OdbcPreparedStatement::default()
            }));
        }
    }
    finalize_stmt(hstmt)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn bind_parameter_stmt(
    hstmt: &mut OdbcHandleStmt,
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
    if input_output_type != SQL_PARAM_INPUT {
        return hstmt.set_diag(
            SQL_ERROR,
            "SQLBindParameter",
            "Only SQL_PARAM_INPUT is supported.",
            SqlState::ST_HYC00,
        );
    }
    if parameter_number < 1 {
        return hstmt.set_diag(
            SQL_ERROR,
            "SQLBindParameter",
            "Invalid descriptor index.",
            SqlState::ST_07009,
        );
    }

    let param_idx = usize::from(parameter_number - 1);

    let ipd_record = hstmt.param_desc.descs.imp_mut().get_desc_record(param_idx);
    ipd_record.sql_desc_parameter_type = input_output_type;
    ipd_record.sql_desc_length = column_size;
    // the precision field is a SQLSMALLINT: a column size that does not fit, such as the width of a wide DECIMAL,
    // must not wrap around to a small precision
    ipd_record.sql_desc_precision = api_info::saturate_to_small_int(column_size as u64);
    ipd_record.sql_desc_scale = decimal_digits;
    ipd_record.set_sql_data_type(parameter_type);

    let apd_record = hstmt.param_desc.descs.app_mut().get_desc_record(param_idx);
    apd_record.set_sql_data_type(value_type);
    apd_record.sql_desc_data_ptr = parameter_value_ptr;
    apd_record.sql_desc_octet_length = buffer_length;
    apd_record.sql_desc_indicator_ptr = str_len_or_ind_ptr;
    apd_record.sql_desc_octet_length_ptr = str_len_or_ind_ptr;
    SQL_SUCCESS
}

/// SQLCancel, see [`crate::connection_state::ConnectionState::cancel`]. It is called from another thread while the
/// statement runs, so it reads the handle through raw pointers only and does not change it, not even its diagnostics.
///
/// # Safety
/// `handle` must be null or point to readable memory of at least the size of a handle header.
pub(crate) unsafe fn cancel_stmt(handle: SQLHANDLE) -> SQLRETURN {
    // SAFETY: guaranteed by the caller.
    let stmt =
        try_handle!(unsafe { typed_handle_ptr::<OdbcHandleStmt>(handle, OdbcHandleType::Stmt) });
    // SAFETY: a live statement handle; both fields are set when it is allocated and do not change.
    let (state, stream) = unsafe {
        (
            &**std::ptr::addr_of!((*stmt).state),
            &**std::ptr::addr_of!((*stmt).odbc_fetcher.stream),
        )
    };
    if !state.is_connected() {
        return SQL_ERROR;
    }
    state.cancel(stream);
    SQL_SUCCESS
}

pub(crate) fn close_stmt(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    hstmt.close();
    SQL_SUCCESS
}
