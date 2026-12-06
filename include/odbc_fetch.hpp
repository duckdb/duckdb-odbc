#ifndef ODBC_FETCH_HPP
#define ODBC_FETCH_HPP

#include "odbc_common.hpp"

#include <deque>

#include <sqltypes.h>
#include <sqlext.h>

namespace duckdb_odbc {

struct OdbcHandleStmt;

class OdbcFetch {
public:
	const static SQLULEN SINGLE_VALUE_FETCH = 1;

	SQLULEN cursor_type;
	SQLULEN cursor_scrollable;
	SQLLEN row_count;

	struct {
		row_t col_idx;
		row_t row_idx;
		size_t length;
	} last_fetched_variable_val;

private:
	OdbcHandleStmt *hstmt_ref;
	// main structure to hold the fetched chunks, as DuckDB returns them: their sizes are arbitrary
	vector<unique_ptr<DataChunk>> chunks;
	// the chunks of the result that were read from DuckDB (see Prefetch and Materialize) but not fetched yet
	std::deque<unique_ptr<DataChunk>> pending_chunks;
	// the result while it is streamed: once the pending chunks are fetched, the next ones are read from it. DuckDB
	// keeps one result open on a connection, it is the one of OdbcHandleDbc::streaming_stmt
	unique_ptr<QueryResult> stream;
	// why reading the stream failed, reported once the chunks that were read before are fetched
	std::string stream_error;
	// whether it failed because it was canceled
	bool stream_canceled;
	// SQLCancel was called for the statement, by another thread, since it was executed: its stream is not read anymore
	std::atomic<bool> cancel_requested;
	// Guards pending_chunks, stream and stream_error: the statement fetches on its own thread, while another statement
	// of the connection, on another thread, may read the rest of the stream into the pending chunks (see Materialize).
	// The stream is only changed holding the connection as well, so holding either is enough to read it. Lock order:
	// the connection, then this mutex.
	std::mutex buffer_mutex;
	// position in the result set of the first row of each chunk in chunks; a forward-only cursor drops the chunks it
	// has moved past, so the first one does not need to start at 0
	vector<idx_t> chunk_begins;
	// number of rows of the result set fetched from DuckDB so far
	idx_t fetched_rows;

	// the current row, the one SQLGetData reads: its chunk and its index in that chunk
	idx_t current_chunk_idx;
	DataChunk *current_chunk;
	row_t chunk_row;
	// position in the result set of the current row, -1 when there is none
	row_t current_row;

	// cursor position: position in the result set of the first row of the current rowset, or one of
	// ROWSET_BEFORE_START / ROWSET_AFTER_END
	row_t rowset_begin;
	// the rowset size used by the last fetch, SQL_FETCH_NEXT moves the cursor by it
	SQLULEN last_rowset_size;

	// flag the end of the result set has reached
	// it's important because ODBC can reuse the result set many times
	bool resultset_end;

	static constexpr row_t ROWSET_BEFORE_START = -1;
	static constexpr row_t ROWSET_AFTER_END = -2;

public:
	explicit OdbcFetch(OdbcHandleStmt *hstmt)
	    : cursor_type(SQL_CURSOR_FORWARD_ONLY), cursor_scrollable(SQL_NONSCROLLABLE), row_count(0), hstmt_ref(hstmt),
	      stream_canceled(false), cancel_requested(false) {
		ClearChunks();
		ResetLastFetchedVariableVal();
	}
	~OdbcFetch();

	inline void AssertCurrentChunk() {
		D_ASSERT(chunk_row <= ((row_t)current_chunk->GetRowCount()));
	}

	SQLRETURN Fetch(OdbcHandleStmt *hstmt, SQLULEN fetch_orientation, SQLLEN fetch_offset);

	SQLRETURN FetchFirst(OdbcHandleStmt *hstmt);

	SQLRETURN DummyFetch();

	//! Whether the cursor is positioned on a row, the one GetValue reads
	bool HasCurrentRow() const {
		return current_chunk && chunk_row >= 0;
	}
	//! The value of a column in the current row
	Value GetValue(SQLUSMALLINT col_idx);

	void ClearChunks();

	//! Results of up to this many rows are read in full when their statement is executed, also when streaming
	static constexpr idx_t STREAM_READ_AHEAD_ROWS = 2048;

	//! Reads the result of a statement that was just executed, whose chunks are then fetched: DuckDB runs a statement
	//! as its result is read, so this is what executes it and reports its errors. Reads until more than `max_rows`
	//! rows are read or the result ends, which `finished` reports: the connection is free for the next statement then.
	//! The caller holds the connection.
	SQLRETURN Prefetch(OdbcHandleStmt *hstmt, QueryResult &result, idx_t max_rows, bool &finished);

	//! Streams the rest of a result that Prefetch did not finish: its chunks are read from DuckDB as they are fetched.
	//! The result stays open on the connection, which the caller holds.
	void Stream(unique_ptr<QueryResult> result);

	//! Reads the rest of the stream into memory, which frees the connection; the chunks are still fetched after. An
	//! error is kept for the fetch that reaches it. Called holding the connection, possibly for another statement
	//! (`requester`, null for the connection itself) on another thread. When the requester is canceled meanwhile, the
	//! stream is left open with what is read so far, and the connection is not freed: returns false.
	bool Materialize(OdbcHandleStmt *requester);

	//! SQLCancel: the stream of the statement, if any, is not read anymore. Called by another thread, while the
	//! statement may be running: only sets a flag.
	void RequestCancel() {
		cancel_requested.store(true);
	}
	bool IsCancelRequested() const {
		return cancel_requested.load();
	}

	void ResetLastFetchedVariableVal();
	void SetLastFetchedVariableVal(row_t col_idx);
	void SetLastFetchedLength(size_t new_len);
	size_t GetLastFetchedLength();

	bool IsInExecutionState();

	SQLLEN GetRowCount();

private:
	//! Computes the first row of the rowset to fetch, stores it in new_rowset_begin
	SQLRETURN ScrollRowsetBegin(OdbcHandleStmt *hstmt, SQLULEN fetch_orientation, SQLLEN fetch_offset,
	                            row_t &new_rowset_begin);

	//! Fills the bound buffers with the row at rowset_idx in the rowset, the row is the current one
	SQLRETURN ColumnWise(OdbcHandleStmt *hstmt, idx_t rowset_idx);

	SQLRETURN RowWise(OdbcHandleStmt *hstmt, idx_t rowset_idx);

	//! Fetches the next chunk from the query result, SQL_NO_DATA at its end
	SQLRETURN FetchNext(OdbcHandleStmt *hstmt);

	//! Takes the next of the pending chunks, or the error that ended the stream. Returns whether there is nothing of
	//! the two and the result is still streamed: the next chunk is then read from DuckDB
	bool TakePendingChunk(unique_ptr<DataChunk> &chunk, std::string &error, bool &canceled);

	//! Closes the stream, which ends its query when it was not read in full. The caller holds the connection.
	void CloseStream();

	//! Closes the stream because of an error, that the fetch reports after the pending chunks. The caller holds the
	//! connection.
	void FailStream(const std::string &error, bool canceled);

	//! Fetches from the query result until the row at position row is fetched, SQL_NO_DATA when there is no such row
	SQLRETURN FetchUntilRow(OdbcHandleStmt *hstmt, idx_t row);

	//! Fetches the whole query result
	SQLRETURN FetchAll(OdbcHandleStmt *hstmt);

	//! Makes the (fetched) row at position row the current one
	void SetCurrentRow(idx_t row);

	//! Drops the chunks entirely before the row at position row
	void DropChunksBefore(idx_t row);

	void SetRowStatus(idx_t row_idx, SQLINTEGER status);
};
} // namespace duckdb_odbc

#endif // ODBC_FETCH_HPP
