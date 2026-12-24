//! Fetching: the chunks of a statement's result, the cursor and its rowsets, and filling the
//! bound columns.
//!
//! A result is read when its statement is executed ([`prefetch`]): in full, or its first rows when it is streamed. The
//! chunks wait in the [`ResultStream`] and move to `chunks` as the cursor reaches them; the ones after are read from
//! DuckDB. A forward-only cursor drops the chunks it has moved past.

use std::collections::VecDeque;
use std::sync::Arc;

use duckdb_neo::{query_result::QueryResult, value::Value, vector::Unknown};
use odbc_defs::*;

use crate::api_info;
use crate::common::OdbcResult;
use crate::connection_state::{FetchedChunk, NextChunk, ResultStream, read_chunk};
use crate::diagnostic::SqlState;
use crate::handles::{OdbcBoundCol, OdbcHandleStmt};
use crate::odbc_utils::write_if_not_null;
use crate::statement_functions;

const SINGLE_VALUE_FETCH: SQLULEN = 1;
const ROWSET_BEFORE_START: i64 = -1;
const ROWSET_AFTER_END: i64 = -2;

/// Results of up to this many rows are read in full when their statement is executed, also when streaming.
pub(crate) const STREAM_READ_AHEAD_ROWS: usize = 2048;

/// The part of a variable-length value SQLGetData returned so far.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LastFetchedVariableVal {
    col_idx: i64,
    row_idx: i64,
    length: usize,
}

pub(crate) struct OdbcFetch {
    pub(crate) cursor_type: SQLULEN,
    pub(crate) cursor_scrollable: SQLULEN,
    pub(crate) row_count: SQLLEN,
    last_fetched_variable_val: LastFetchedVariableVal,
    // as DuckDB returns them: their sizes are arbitrary
    chunks: Vec<FetchedChunk>,
    // what was not fetched yet, shared with the other statements of the connection
    pub(crate) stream: Arc<ResultStream>,
    // the first row of each chunk; a forward-only cursor drops the chunks it passed, so the first need not be 0
    chunk_begins: Vec<usize>,
    fetched_rows: usize,
    // the row SQLGetData reads: an index in `chunks` and the row in that chunk
    current_chunk: Option<usize>,
    chunk_row: i64,
    // -1 when there is none
    current_row: i64,
    // the first row of the current rowset, or ROWSET_BEFORE_START / ROWSET_AFTER_END
    rowset_begin: i64,
    // SQL_FETCH_NEXT moves the cursor by it
    last_rowset_size: SQLULEN,
    resultset_end: bool,
}

impl OdbcFetch {
    pub(crate) fn new() -> Self {
        OdbcFetch {
            cursor_type: SQL_CURSOR_FORWARD_ONLY,
            cursor_scrollable: SQL_NONSCROLLABLE,
            row_count: 0,
            last_fetched_variable_val: LastFetchedVariableVal {
                col_idx: -1,
                row_idx: -1,
                length: 0,
            },
            chunks: Vec::new(),
            stream: Arc::default(),
            chunk_begins: Vec::new(),
            fetched_rows: 0,
            current_chunk: None,
            chunk_row: -1,
            current_row: -1,
            rowset_begin: ROWSET_BEFORE_START,
            last_rowset_size: 0,
            resultset_end: false,
        }
    }

    /// Forgets the result, whose stream must be closed (see [`OdbcHandleStmt::clear_result`]).
    pub(crate) fn clear_chunks(&mut self) {
        self.chunks.clear();
        self.stream.clear();
        self.chunk_begins.clear();
        self.fetched_rows = 0;
        self.current_chunk = None;
        self.chunk_row = -1;
        self.current_row = -1;
        self.rowset_begin = ROWSET_BEFORE_START;
        self.last_rowset_size = 0;
        self.row_count = 0;
        self.resultset_end = false;
    }

    /// Whether the cursor is positioned on a row, the one [`Self::get_value`] reads.
    pub(crate) fn has_current_row(&self) -> bool {
        self.current_chunk.is_some() && self.chunk_row >= 0
    }

    /// The value of a column in the current row.
    pub(crate) fn get_value(&self, col_idx: usize) -> OdbcResult<Value> {
        let chunk = &self.chunks[self.current_chunk.expect("checked by has_current_row")].chunk;
        if col_idx >= chunk.col_count() {
            return Err(format!("Column {col_idx} out of range of the result").into());
        }
        Ok(chunk
            .get_vector_at::<Unknown>(col_idx)?
            .get_value_slow(self.chunk_row as usize)?)
    }

    pub(crate) fn reset_last_fetched_variable_val(&mut self) {
        self.last_fetched_variable_val = LastFetchedVariableVal {
            col_idx: -1,
            row_idx: -1,
            length: 0,
        };
    }

    /// Starts over on the parts of a value unless SQLGetData reads the same column of the same row again.
    pub(crate) fn set_last_fetched_variable_val(&mut self, col_idx: i64) {
        let last = &mut self.last_fetched_variable_val;
        if last.col_idx != col_idx || last.row_idx != self.current_row {
            last.length = 0;
        }
        last.col_idx = col_idx;
        last.row_idx = self.current_row;
    }

    pub(crate) fn set_last_fetched_length(&mut self, new_len: usize) {
        self.last_fetched_variable_val.length = new_len;
    }

    pub(crate) fn get_last_fetched_length(&self) -> usize {
        self.last_fetched_variable_val.length
    }

    pub(crate) fn get_row_count(&self) -> SQLLEN {
        // the chunk of the current row, or the first one fetched when the cursor is not on a row
        let chunk = self
            .current_chunk
            .map(|idx| &self.chunks[idx])
            .or(self.chunks.first());
        match chunk {
            Some(chunk) => self.row_count.max(chunk.row_count as SQLLEN),
            None => self.row_count,
        }
    }

    fn add_chunk(&mut self, chunk: FetchedChunk) {
        self.chunk_begins.push(self.fetched_rows);
        self.fetched_rows += chunk.row_count;
        self.chunks.push(chunk);
    }

    /// Takes the first chunk of a statement that was just executed, whose rows SQLRowCount reports; the cursor stays
    /// positioned before the start of the result set. [`prefetch`] read it, so the connection is not needed, which the
    /// caller holds.
    pub(crate) fn fetch_first(&mut self) {
        if self.fetched_rows == 0
            && let NextChunk::Chunk(chunk) = self.stream.take_pending()
        {
            self.add_chunk(chunk);
        }
    }

    fn set_current_row(&mut self, row: usize) {
        let in_current_chunk = self.current_chunk.is_some_and(|idx| {
            row >= self.chunk_begins[idx]
                && row < self.chunk_begins[idx] + self.chunks[idx].row_count
        });
        if !in_current_chunk {
            // the chunk holding the row is the last one beginning at or before it
            let next_chunk = self.chunk_begins.partition_point(|&begin| begin <= row);
            self.current_chunk = Some(next_chunk - 1);
        }

        let idx = self.current_chunk.expect("set above");
        self.chunk_row = (row - self.chunk_begins[idx]) as i64;
        self.current_row = row as i64;
    }

    fn drop_chunks_before(&mut self, row: usize) {
        let drop_count = self
            .chunks
            .iter()
            .zip(&self.chunk_begins)
            .take_while(|(chunk, begin)| *begin + chunk.row_count <= row)
            .count();
        if drop_count == 0 {
            return;
        }
        self.chunks.drain(..drop_count);
        self.chunk_begins.drain(..drop_count);
        // the current row may have been dropped
        self.current_chunk = None;
        self.chunk_row = -1;
        self.current_row = -1;
    }
}

/// Reads the result of a statement that was just executed, whose chunks are then fetched: DuckDB runs a statement as its
/// result is read, so this executes it and reports its errors. Reads until more than `max_rows` rows are read or the
/// result ends, and returns whether it ended: the connection is free then. The caller holds the connection.
pub(crate) fn prefetch(
    hstmt: &mut OdbcHandleStmt,
    result: &mut QueryResult<'_>,
    max_rows: usize,
) -> Result<bool, SQLRETURN> {
    let mut chunks = VecDeque::new();
    let mut read_rows = 0;
    let finished = loop {
        if read_rows > max_rows {
            break false;
        }
        match read_chunk(result) {
            Ok(Some(chunk)) => {
                read_rows += chunk.row_count;
                chunks.push_back(chunk);
            }
            Ok(None) => break true,
            Err(error) => {
                hstmt.open = false;
                hstmt.result_error = error.message().to_owned();
                let msg = hstmt.result_error.clone();
                return Err(hstmt.set_diag(SQL_ERROR, "SQLExecute", &msg, SqlState::ST_HY000));
            }
        }
    };
    hstmt.odbc_fetcher.stream.push_chunks(chunks);
    Ok(finished)
}

// Fetches the next chunk of the result, SQL_NO_DATA at its end.
fn fetch_next(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    let fetcher = &mut hstmt.odbc_fetcher;
    if fetcher.resultset_end {
        return SQL_NO_DATA;
    }
    let mut next = fetcher.stream.take_pending();
    if matches!(next, NextChunk::Streaming) {
        next = hstmt.state.lock().next_chunk(&fetcher.stream);
    }
    match next {
        NextChunk::Chunk(chunk) => {
            fetcher.add_chunk(chunk);
            SQL_SUCCESS
        }
        NextChunk::Error(error) => {
            let sqlstate = if error.canceled {
                SqlState::ST_HY008
            } else {
                SqlState::ST_HY000
            };
            hstmt.set_diag(SQL_ERROR, "SQLFetch", &error.message, sqlstate)
        }
        NextChunk::Streaming | NextChunk::End => {
            fetcher.resultset_end = true;
            SQL_NO_DATA
        }
    }
}

// Fetches until the row at position `row` is fetched, SQL_NO_DATA when there is no such row.
fn fetch_until_row(hstmt: &mut OdbcHandleStmt, row: usize) -> SQLRETURN {
    while hstmt.odbc_fetcher.fetched_rows <= row {
        let ret = fetch_next(hstmt);
        if ret != SQL_SUCCESS {
            return ret;
        }
    }
    SQL_SUCCESS
}

fn fetch_all(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    loop {
        match fetch_next(hstmt) {
            SQL_SUCCESS => {}
            SQL_NO_DATA => return SQL_SUCCESS,
            ret => return ret,
        }
    }
}

/// SQLFetch with SQL_ATTR_RETRIEVE_DATA off: positions on the rowset without reading it; SQL_NEED_DATA when data is
/// to be retrieved.
pub(crate) fn dummy_fetch(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    if hstmt.retrieve_data != SQL_RD_OFF {
        return SQL_NEED_DATA;
    }

    let array_size = hstmt.row_desc.app().header.sql_desc_array_size;
    let fetcher = &hstmt.odbc_fetcher;
    let mut row_set_size = array_size as SQLLEN;
    if fetcher.chunk_row as SQLLEN + row_set_size > fetcher.row_count {
        row_set_size = fetcher.row_count - fetcher.chunk_row as SQLLEN;
    }
    if row_set_size <= 0 {
        return SQL_NO_DATA;
    }

    let status_ptr = hstmt.row_desc.imp().header.sql_desc_array_status_ptr;
    if !status_ptr.is_null() {
        // SAFETY: the application keeps SQL_ATTR_ROW_STATUS_PTR valid for the rowset size.
        unsafe {
            for row_idx in 0..array_size {
                let status = if row_idx < row_set_size as usize {
                    SQL_ROW_SUCCESS
                } else {
                    SQL_ROW_NOROW
                };
                *status_ptr.add(row_idx) = status;
            }
        }
    }
    SQL_SUCCESS
}

fn set_row_status(hstmt: &mut OdbcHandleStmt, row_idx: usize, status: SQLUSMALLINT) {
    let status_ptr = hstmt.row_desc.imp().header.sql_desc_array_status_ptr;
    if !status_ptr.is_null() {
        // SAFETY: the application keeps SQL_ATTR_ROW_STATUS_PTR valid for the rowset size.
        unsafe { *status_ptr.add(row_idx) = status };
    }
}

fn fetch_before_start_diag(hstmt: &mut OdbcHandleStmt) -> SQLRETURN {
    hstmt.set_diag(
        SQL_SUCCESS_WITH_INFO,
        "SQLFetchScroll",
        "Attempt to fetch before the result set returned the first rowset",
        SqlState::ST_01S06,
    )
}

// The tables "Cursor Positioning Rules" of SQLFetchScroll; positions there are 1-based, rowset_begin is 0-based.
// The new rowset begin with SQL_SUCCESS or SQL_SUCCESS_WITH_INFO, else the return code.
fn scroll_rowset_begin(
    hstmt: &mut OdbcHandleStmt,
    fetch_orientation: SQLSMALLINT,
    fetch_offset: SQLLEN,
) -> Result<(i64, SQLRETURN), SQLRETURN> {
    let rowset_size = hstmt.row_desc.app().header.sql_desc_array_size as i64;
    let fetcher = &mut hstmt.odbc_fetcher;
    match fetch_orientation {
        SQL_FETCH_NEXT => {
            if fetcher.rowset_begin == ROWSET_AFTER_END {
                return Err(SQL_NO_DATA);
            }
            // the cursor moves by the rowset size of the previous fetch
            let begin = if fetcher.rowset_begin == ROWSET_BEFORE_START {
                0
            } else {
                fetcher.rowset_begin + fetcher.last_rowset_size as i64
            };
            Ok((begin, SQL_SUCCESS))
        }
        SQL_FETCH_PRIOR => scroll_prior(hstmt, rowset_size),
        SQL_FETCH_ABSOLUTE => scroll_absolute(hstmt, fetch_offset, rowset_size),
        SQL_FETCH_FIRST => Ok((0, SQL_SUCCESS)),
        _ => Err(hstmt.set_diag(
            SQL_ERROR,
            "SQLFetchScroll",
            "Fetch type out of range",
            SqlState::ST_HY106,
        )),
    }
}

/// The outcome of a fetch that had the outcome `ret` so far and `other` for its next column or row: an error is kept
/// over a warning and a warning over a success, so that a later column or row that converts does not hide them.
fn most_severe(ret: SQLRETURN, other: SQLRETURN) -> SQLRETURN {
    if other == SQL_ERROR || (other == SQL_SUCCESS_WITH_INFO && ret != SQL_ERROR) {
        other
    } else {
        ret
    }
}

fn scroll_prior(
    hstmt: &mut OdbcHandleStmt,
    rowset_size: i64,
) -> Result<(i64, SQLRETURN), SQLRETURN> {
    let fetcher = &mut hstmt.odbc_fetcher;
    if fetcher.rowset_begin == ROWSET_BEFORE_START {
        return Err(SQL_NO_DATA);
    }
    if fetcher.rowset_begin == ROWSET_AFTER_END {
        // the last rowset: the size of the result set is needed
        let ret = fetch_all(hstmt);
        if ret != SQL_SUCCESS {
            return Err(ret);
        }
        return Ok((
            (hstmt.odbc_fetcher.fetched_rows as i64 - rowset_size).max(0),
            SQL_SUCCESS,
        ));
    }
    if fetcher.rowset_begin == 0 {
        fetcher.rowset_begin = ROWSET_BEFORE_START;
        return Err(SQL_NO_DATA);
    }
    if fetcher.rowset_begin < rowset_size {
        return Ok((0, fetch_before_start_diag(hstmt)));
    }
    Ok((fetcher.rowset_begin - rowset_size, SQL_SUCCESS))
}

fn scroll_absolute(
    hstmt: &mut OdbcHandleStmt,
    fetch_offset: SQLLEN,
    rowset_size: i64,
) -> Result<(i64, SQLRETURN), SQLRETURN> {
    let fetcher = &mut hstmt.odbc_fetcher;
    if fetch_offset == 0 {
        fetcher.rowset_begin = ROWSET_BEFORE_START;
        return Err(SQL_NO_DATA);
    }
    if fetch_offset > 0 {
        // a row past the end of the result set positions the cursor after it, see fetch
        return Ok((fetch_offset as i64 - 1, SQL_SUCCESS));
    }
    // a negative offset counts from the end: the size of the result set is needed
    let ret = fetch_all(hstmt);
    if ret != SQL_SUCCESS {
        return Err(ret);
    }

    let fetcher = &mut hstmt.odbc_fetcher;
    let rows_from_end = (-(fetch_offset + 1)) as usize + 1;
    if rows_from_end <= fetcher.fetched_rows {
        return Ok(((fetcher.fetched_rows - rows_from_end) as i64, SQL_SUCCESS));
    }
    if rows_from_end as i64 > rowset_size {
        fetcher.rowset_begin = ROWSET_BEFORE_START;
        return Err(SQL_NO_DATA);
    }
    Ok((0, fetch_before_start_diag(hstmt)))
}

/// Fetches the rowset at `fetch_orientation` / `fetch_offset` into the bound columns.
pub(crate) fn fetch(
    hstmt: &mut OdbcHandleStmt,
    fetch_orientation: SQLSMALLINT,
    fetch_offset: SQLLEN,
) -> SQLRETURN {
    if hstmt.odbc_fetcher.cursor_type == SQL_CURSOR_FORWARD_ONLY
        && fetch_orientation != SQL_FETCH_NEXT
    {
        return hstmt.set_diag(
            SQL_ERROR,
            "Fetch",
            "Incorrect fetch orientation for cursor type: SQL_CURSOR_FORWARD_ONLY.",
            SqlState::ST_24000,
        );
    }
    // SQLGetData starts over on the rows of the new rowset
    hstmt.odbc_fetcher.reset_last_fetched_variable_val();

    let (new_rowset_begin, mut ret) =
        match scroll_rowset_begin(hstmt, fetch_orientation, fetch_offset) {
            Ok(scrolled) => scrolled,
            Err(ret) => return ret,
        };
    let rowset_begin_row = new_rowset_begin as usize;

    if hstmt.odbc_fetcher.cursor_type == SQL_CURSOR_FORWARD_ONLY {
        // holding only the chunks of the rowsets to come, to avoid full materialization in memory
        hstmt.odbc_fetcher.drop_chunks_before(rowset_begin_row);
    }

    let fetch_ret = fetch_until_row(hstmt, rowset_begin_row);
    if fetch_ret == SQL_NO_DATA {
        hstmt.odbc_fetcher.rowset_begin = ROWSET_AFTER_END;
        return SQL_NO_DATA;
    }
    if fetch_ret != SQL_SUCCESS {
        return fetch_ret;
    }

    let rowset_size = hstmt.row_desc.app().header.sql_desc_array_size;
    hstmt.odbc_fetcher.rowset_begin = new_rowset_begin;
    hstmt.odbc_fetcher.last_rowset_size = rowset_size;

    // the rows of the rowset are fetched as needed: a rowset may span several chunks
    let mut rowset_idx = 0usize;
    while (rowset_idx as SQLULEN) < rowset_size {
        let row = rowset_begin_row + rowset_idx;
        let fetch_ret = fetch_until_row(hstmt, row);
        if fetch_ret == SQL_NO_DATA {
            break;
        }
        if fetch_ret != SQL_SUCCESS {
            return fetch_ret;
        }
        hstmt.odbc_fetcher.set_current_row(row);

        let row_ret =
            if hstmt.row_desc.app().header.sql_desc_bind_type == SQL_BIND_BY_COLUMN as SQLINTEGER {
                column_wise(hstmt, rowset_idx)
            } else {
                // the bind type is the length of a row of the application's row-wise buffer
                row_wise(hstmt, rowset_idx)
            };
        // report the most severe outcome of the rowset's rows
        ret = most_severe(ret, row_ret);
        rowset_idx += 1;
    }
    for norow_idx in rowset_idx..rowset_size {
        set_row_status(hstmt, norow_idx, SQL_ROW_NOROW);
    }

    // SAFETY: the application keeps SQL_ATTR_ROWS_FETCHED_PTR writable.
    unsafe { write_if_not_null(hstmt.rows_fetched_ptr, rowset_idx as SQLULEN) };
    let fetcher = &mut hstmt.odbc_fetcher;
    fetcher.row_count = fetcher
        .row_count
        .max((rowset_begin_row + rowset_idx) as SQLLEN);
    ret
}

fn column_wise(hstmt: &mut OdbcHandleStmt, rowset_idx: usize) -> SQLRETURN {
    let mut ret = SQL_SUCCESS;
    set_row_status(hstmt, rowset_idx, SQL_ROW_SUCCESS);
    for col_idx in 0..hstmt.bound_cols.len() {
        let bound_col = hstmt.bound_cols[col_idx];
        if !bound_col.is_bound() && !bound_col.is_varchar_bound() {
            continue;
        }

        let mut target_val_addr = bound_col.ptr;
        let mut target_len_addr = bound_col.strlen_or_ind;

        if hstmt.row_desc.app().header.sql_desc_array_size != SINGLE_VALUE_FETCH {
            // the application's buffers hold ONE rowset: index them by the row's position in the rowset
            let mut pointer_size = api_info::pointer_size_of(bound_col.target_type);
            if pointer_size < 0 {
                pointer_size = bound_col.len;
            }
            target_val_addr = target_val_addr
                .cast::<u8>()
                .wrapping_add(rowset_idx * pointer_size as usize)
                .cast();
            // a column may be bound without a length/indicator buffer (NOT NULL, fixed width): keep it null
            if !target_len_addr.is_null() {
                target_len_addr = target_len_addr.wrapping_add(rowset_idx);
            }
        }

        let col_ret = fill_bound_column(
            hstmt,
            rowset_idx,
            col_idx,
            &bound_col,
            target_val_addr,
            target_len_addr,
        );
        ret = most_severe(ret, col_ret);
    }
    ret
}

fn row_wise(hstmt: &mut OdbcHandleStmt, rowset_idx: usize) -> SQLRETURN {
    let mut ret = SQL_SUCCESS;
    let row_size = hstmt.row_desc.app().header.sql_desc_bind_type as SQLULEN;
    set_row_status(hstmt, rowset_idx, SQL_ROW_SUCCESS);
    // the application's buffers hold ONE rowset: index them by the row's position in the rowset
    let row_offset = row_size.wrapping_mul(rowset_idx);

    for col_idx in 0..hstmt.bound_cols.len() {
        let bound_col = hstmt.bound_cols[col_idx];
        if !bound_col.is_bound() {
            continue;
        }

        let target_val_addr = bound_col.ptr.cast::<u8>().wrapping_add(row_offset).cast();
        // a column may be bound without a length/indicator buffer (NOT NULL, fixed width): offsetting a null pointer
        // would hand get_data a non-null garbage address from the second row on
        let target_len_addr = if bound_col.strlen_or_ind.is_null() {
            std::ptr::null_mut()
        } else {
            bound_col
                .strlen_or_ind
                .cast::<u8>()
                .wrapping_add(row_offset)
                .cast()
        };
        let col_ret = fill_bound_column(
            hstmt,
            rowset_idx,
            col_idx,
            &bound_col,
            target_val_addr,
            target_len_addr,
        );
        ret = most_severe(ret, col_ret);
    }
    ret
}

fn fill_bound_column(
    hstmt: &mut OdbcHandleStmt,
    rowset_idx: usize,
    col_idx: usize,
    bound_col: &OdbcBoundCol,
    target_val_addr: SQLPOINTER,
    target_len_addr: *mut SQLLEN,
) -> SQLRETURN {
    // SAFETY: the application keeps the bound buffers valid for the rowset.
    let ret = unsafe {
        statement_functions::get_data_stmt_result(
            hstmt,
            (col_idx + 1) as SQLUSMALLINT,
            bound_col.target_type,
            target_val_addr,
            bound_col.len,
            target_len_addr,
        )
    };
    if !SQL_SUCCEEDED(ret) {
        set_row_status(hstmt, rowset_idx, SQL_ROW_ERROR);
    }
    ret
}
