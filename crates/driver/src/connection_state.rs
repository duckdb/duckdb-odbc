//! The state of a connection that its statements share, and the streaming of their results from it.
//!
//! DuckDB runs one statement at a time on a connection and keeps one result open on it, while the statements of a
//! connection can be used from different threads. [`ConnectionState::lock`] gives a thread the connection, and with it
//! the open result. A statement that needs the connection while another one is streaming its result reads the rest of
//! that result into memory first ([`ConnectionGuard::materialize`]): the other statement still fetches it after.
//!
//! What the threads of other statements use of a statement is in its [`ResultStream`], not in its handle: a handle is
//! borrowed mutably by the thread that uses it.
//!
//! Lock order: the connection, then any of the other locks here, which are only held for a moment, one at a time (but
//! for the interrupt handle, taken while holding the running statement).

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use duckdb_neo::{
    Parameters,
    connection::{Connection, InterruptHandle},
    data_chunk::DataChunk,
    error::DuckDBError,
    query_result::{QueryResult, StatementType},
};
use odbc_defs::SQLUINTEGER;

use crate::common::{OdbcError, OdbcResult};
use crate::handles::OdbcHandleStmt;
use crate::widechar;

// The error of a result that is not read to its end because its statement was canceled.
pub(crate) const CANCELED_MESSAGE: &str = "Operation canceled";

// A panic while a lock is held is reported by the entry point (see [`crate::entry`]): the state stays usable.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

//===--------------------------------------------------------------------===//
// The result of a statement
//===--------------------------------------------------------------------===//

pub(crate) struct FetchedChunk {
    pub(crate) chunk: DataChunk<'static>,
    pub(crate) row_count: usize,
}

/// Why reading a result failed.
#[derive(Debug, Clone)]
pub(crate) struct StreamError {
    pub(crate) message: String,
    /// Whether it was canceled (SQLCancel).
    pub(crate) canceled: bool,
}

impl StreamError {
    fn canceled() -> Self {
        StreamError {
            message: CANCELED_MESSAGE.to_owned(),
            canceled: true,
        }
    }
}

impl From<OdbcError> for StreamError {
    fn from(error: OdbcError) -> Self {
        StreamError {
            message: error.message().to_owned(),
            canceled: error.code() == Some(DuckDBError::RuntimeInterrupt),
        }
    }
}

/// What comes next in a result.
pub(crate) enum NextChunk {
    Chunk(FetchedChunk),
    /// The error that ended the result, reported every time.
    Error(StreamError),
    /// The next chunk is to be read from DuckDB, see [`ConnectionGuard::next_chunk`].
    Streaming,
    End,
}

#[derive(Default)]
struct StreamBuffer {
    // read from DuckDB, not fetched yet
    pending_chunks: VecDeque<FetchedChunk>,
    // reported once the chunks that were read before are fetched
    error: Option<StreamError>,
    // whether the result is the open one of the connection; only changed holding the connection
    streaming: bool,
}

/// The part of a statement's result that was not fetched yet. The statement fetches it on its own thread, while another
/// statement of the connection may read the rest of it into memory on another thread.
#[derive(Default)]
pub(crate) struct ResultStream {
    buffer: Mutex<StreamBuffer>,
    // SQLCancel was called for the statement since it was executed: its result is not read from DuckDB anymore
    cancel_requested: AtomicBool,
}

impl ResultStream {
    /// Adds the chunks read when the statement was executed.
    pub(crate) fn push_chunks(&self, chunks: VecDeque<FetchedChunk>) {
        lock(&self.buffer).pending_chunks.extend(chunks);
    }

    /// Takes the next of the chunks that were read already.
    pub(crate) fn take_pending(&self) -> NextChunk {
        let mut buffer = lock(&self.buffer);
        if let Some(chunk) = buffer.pending_chunks.pop_front() {
            NextChunk::Chunk(chunk)
        } else if let Some(error) = &buffer.error {
            NextChunk::Error(error.clone())
        } else if buffer.streaming {
            NextChunk::Streaming
        } else {
            NextChunk::End
        }
    }

    pub(crate) fn is_streaming(&self) -> bool {
        lock(&self.buffer).streaming
    }

    /// Forgets the result, which must not be streaming anymore, and a cancel requested for it.
    pub(crate) fn clear(&self) {
        let mut buffer = lock(&self.buffer);
        debug_assert!(!buffer.streaming);
        buffer.pending_chunks.clear();
        buffer.error = None;
        self.cancel_requested.store(false, Ordering::SeqCst);
    }

    fn is_cancel_requested(&self) -> bool {
        self.cancel_requested.load(Ordering::SeqCst)
    }
}

//===--------------------------------------------------------------------===//
// The connection
//===--------------------------------------------------------------------===//

/// The result open on the connection. It borrows the connection, and is closed before it.
pub(crate) struct OpenResult {
    owner: Arc<ResultStream>,
    result: QueryResult<'static>,
}

/// What the statements of a connection handle use of it, shared by the handle and its statements.
pub(crate) struct ConnectionState {
    // Boxed so that its address is stable, see [`crate::neo_ext`]
    conn: UnsafeCell<Option<Box<Connection>>>,
    // the lock of the connection, see `lock`
    open_result: Mutex<Option<OpenResult>>,
    // the statement whose query runs on the connection, which SQLCancel interrupts
    running: Mutex<Option<*const ResultStream>>,
    interrupt: Mutex<Option<InterruptHandle>>,
    // statements can be allocated and freed while another one holds the connection
    stmts: Mutex<Vec<*mut OdbcHandleStmt>>,
    // only changed holding the connection
    autocommit: AtomicBool,
    dsn: Mutex<String>,
    metadata_id: AtomicU32,
    stream_results: AtomicBool,
    ansi_app: AtomicBool,
    // 0 for 'auto'
    ansi_codepage: AtomicU32,
}

// SAFETY: the open result, which is not Send, is only used by the thread that holds the connection. `running` is only
// compared, and `stmts` are dereferenced by functions that are not called while the statements are used (SQLDisconnect,
// SQLFreeHandle). `conn` is only set and cleared by SQLConnect and SQLDisconnect, which the application must not call
// while it uses the statements of the connection. In between it is shared, though it is not Sync: running anything on
// it needs the lock, while the values of the results are created and cast through its factory, without the lock so that
// a fetch does not wait for the query of another statement. The factory is created before the connection is shared
// (`set_connection`); casting only reads the settings of the connection.
unsafe impl Send for ConnectionState {}
unsafe impl Sync for ConnectionState {}

impl ConnectionState {
    pub(crate) fn new() -> Self {
        ConnectionState {
            conn: UnsafeCell::new(None),
            open_result: Mutex::new(None),
            running: Mutex::new(None),
            interrupt: Mutex::new(None),
            stmts: Mutex::new(Vec::new()),
            autocommit: AtomicBool::new(true),
            dsn: Mutex::new(String::new()),
            metadata_id: AtomicU32::new(0),
            stream_results: AtomicBool::new(true),
            ansi_app: AtomicBool::new(false),
            ansi_codepage: AtomicU32::new(0),
        }
    }

    fn try_connection(&self) -> Option<&Connection> {
        // SAFETY: not written while the connection is used, see the Sync implementation.
        unsafe { (*self.conn.get()).as_deref() }
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.try_connection().is_some()
    }

    /// The open connection; callers check that there is one (`convert_connection`, `convert_hstmt`).
    pub(crate) fn connection(&self) -> &Connection {
        self.try_connection()
            .expect("the handle functions check that the connection is open")
    }

    /// Gives the connection to the calling thread until the guard is dropped. Not reentrant: the functions that need
    /// the connection and are called while it is held take the guard.
    pub(crate) fn lock(&self) -> ConnectionGuard<'_> {
        ConnectionGuard {
            open_result: lock(&self.open_result),
            state: self,
        }
    }

    pub(crate) fn add_stmt_ref(&self, stmt: *mut OdbcHandleStmt) {
        lock(&self.stmts).push(stmt);
    }

    pub(crate) fn erase_stmt_ref(&self, stmt: *mut OdbcHandleStmt) {
        lock(&self.stmts).retain(|&s| s != stmt);
    }

    /// The statements allocated on the connection.
    pub(crate) fn stmt_refs(&self) -> Vec<*mut OdbcHandleStmt> {
        lock(&self.stmts).clone()
    }

    /// SQLCancel of the statement that `stream` is of, called by another thread while the statement may be running.
    ///
    /// The query of a result that is streamed runs until the result is read to its end: it is not read anymore, by the
    /// statement itself or by another one that needs the connection. A result that was read in full is not affected.
    /// The connection is interrupted only while it runs the query of the statement: that would end the result that
    /// another statement is streaming from it otherwise.
    pub(crate) fn cancel(&self, stream: &ResultStream) {
        stream.cancel_requested.store(true, Ordering::SeqCst);
        // held while interrupting, so that the connection does not go to another statement meanwhile
        let running = lock(&self.running);
        if running.is_some_and(|running| std::ptr::eq(running, stream))
            && let Some(interrupt) = &*lock(&self.interrupt)
        {
            let _ = interrupt.interrupt();
        }
    }

    pub(crate) fn autocommit(&self) -> bool {
        self.autocommit.load(Ordering::SeqCst)
    }

    /// Switches between auto-commit and manual-commit mode (SQL_ATTR_AUTOCOMMIT).
    pub(crate) fn set_auto_commit(&self, autocommit: bool) -> OdbcResult<()> {
        let mut connection = self.lock();
        if autocommit == self.autocommit() {
            return Ok(());
        }
        if self.is_connected() {
            // switching to auto-commit commits the open transaction, switching to manual-commit opens one
            if autocommit {
                if let Err(error) = connection.execute_internal("COMMIT") {
                    // still in manual-commit mode, whose transaction a failed commit rolled back
                    connection.ensure_transaction()?;
                    return Err(error);
                }
            } else {
                connection.execute_internal("BEGIN TRANSACTION")?;
            }
        }
        self.autocommit.store(autocommit, Ordering::SeqCst);
        Ok(())
    }

    /// Commits (or rolls back) the open transaction, starting the next one in manual-commit mode.
    pub(crate) fn end_transaction(&self, commit: bool) -> OdbcResult<()> {
        let mut connection = self.lock();
        if self.autocommit() {
            if commit {
                // every statement was already committed, but the one whose result is still streamed: its rows can
                // still be fetched after
                connection.materialize(None);
                return Ok(());
            }
            // fails: there is no transaction to roll back
            return connection.execute_internal("ROLLBACK");
        }
        if let Err(error) = connection.execute_internal(if commit { "COMMIT" } else { "ROLLBACK" })
        {
            // a failed commit rolls the transaction back
            connection.ensure_transaction()?;
            return Err(error);
        }
        connection.ensure_transaction()
    }

    /// The DSN of the connection string, see SQLConnect, e.g. "DuckDB" of "DSN=DuckDB".
    pub(crate) fn get_data_source_name(&self) -> String {
        lock(&self.dsn).clone()
    }

    pub(crate) fn set_data_source_name(&self, dsn: String) {
        *lock(&self.dsn) = dsn;
    }

    pub(crate) fn metadata_id(&self) -> SQLUINTEGER {
        self.metadata_id.load(Ordering::Relaxed)
    }

    pub(crate) fn set_metadata_id(&self, metadata_id: SQLUINTEGER) {
        self.metadata_id.store(metadata_id, Ordering::Relaxed);
    }

    /// The 'odbc_stream_results' connection option: whether the results of the queries are streamed from DuckDB as they
    /// are fetched, instead of being read into memory in full when the query is executed.
    pub(crate) fn stream_results(&self) -> bool {
        self.stream_results.load(Ordering::Relaxed)
    }

    pub(crate) fn set_stream_results(&self, stream_results: bool) {
        self.stream_results.store(stream_results, Ordering::Relaxed);
    }

    /// Whether the application uses the ANSI API, which the driver manager tells with SQL_ATTR_ANSI_APP.
    pub(crate) fn set_ansi_app(&self, ansi_app: bool) {
        self.ansi_app.store(ansi_app, Ordering::Relaxed);
    }

    /// The code page the 'ansi_codepage' connection option sets, `None` by default ('auto').
    pub(crate) fn set_ansi_codepage(&self, codepage: Option<u32>) {
        self.ansi_codepage
            .store(codepage.unwrap_or(0), Ordering::Relaxed);
    }

    /// The code page of the character data the application binds as SQL_C_CHAR, which the driver converts to and
    /// from UTF-8: the one of the 'ansi_codepage' connection option; without it the code page of the system for an
    /// ANSI application, and UTF-8 for any other.
    pub(crate) fn char_codepage(&self) -> u32 {
        match self.ansi_codepage.load(Ordering::Relaxed) {
            0 if self.ansi_app.load(Ordering::Relaxed) => widechar::codepage_system(),
            0 => widechar::CODEPAGE_UTF8,
            codepage => codepage,
        }
    }
}

//===--------------------------------------------------------------------===//
// Holding the connection
//===--------------------------------------------------------------------===//

/// The connection, held by the calling thread: for a statement, or for the connection handle itself.
pub(crate) struct ConnectionGuard<'a> {
    state: &'a ConnectionState,
    open_result: MutexGuard<'a, Option<OpenResult>>,
}

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.set_running(None);
    }
}

impl ConnectionGuard<'_> {
    fn set_running(&self, stream: Option<&ResultStream>) {
        *lock(&self.state.running) = stream.map(std::ptr::from_ref);
    }

    /// Opens the connection.
    pub(crate) fn set_connection(&mut self, conn: Connection) {
        *lock(&self.state.interrupt) = Some(conn.interrupt_handle());
        // SAFETY: SQLConnect, nothing uses the connection yet.
        unsafe { *self.state.conn.get() = Some(Box::new(conn)) };
    }

    /// Closes the connection, with the result open on it.
    ///
    /// # Safety
    /// Nothing may refer to the connection anymore: the prepared statements must be dropped before.
    pub(crate) unsafe fn close_connection(&mut self) {
        self.close_open_result(None);
        *lock(&self.state.interrupt) = None;
        // SAFETY: guaranteed by the caller.
        unsafe { *self.state.conn.get() = None };
    }

    /// Frees the connection for the statement that `stream` is of, to run on it: the rest of the result that another
    /// statement is streaming is read into memory. `false` when the statement was canceled (SQLCancel) before.
    pub(crate) fn acquire_for(&mut self, stream: &ResultStream) -> bool {
        // until then the connection only runs the query of the other statement, which is not to be interrupted
        self.set_running(None);
        if !self.materialize(Some(stream)) {
            return false;
        }
        self.set_running(Some(stream));
        true
    }

    /// Reads the rest of the open result, if any, into memory, which frees the connection; its statement still fetches
    /// it after, and gets the error if there is one. Must be called before running anything on the connection. When
    /// the statement that needs it (`requester`, none for the connection itself) is canceled meanwhile, the result
    /// stays open with what is read so far, and `false` is returned.
    pub(crate) fn materialize(&mut self, requester: Option<&ResultStream>) -> bool {
        let Some(OpenResult { owner, result }) = &mut *self.open_result else {
            return true;
        };
        let requester = requester.filter(|requester| !std::ptr::eq(*requester, &**owner));
        let mut chunks = VecDeque::new();
        let error = loop {
            if owner.is_cancel_requested() {
                // the result was abandoned: it is not read into memory, its query ends here
                break Some(StreamError::canceled());
            }
            if requester.is_some_and(ResultStream::is_cancel_requested) {
                owner.push_chunks(chunks);
                return false;
            }
            match read_chunk(result) {
                Ok(Some(chunk)) => chunks.push_back(chunk),
                Ok(None) => break None,
                // the error of the statement that is streamed, not of the one that needs the connection
                Err(error) => break Some(error.into()),
            }
        };
        owner.push_chunks(chunks);
        self.close_open_result(error);
        true
    }

    /// Streams the rest of `result` for the statement that `owner` is of: it stays open on the connection.
    pub(crate) fn stream(&mut self, owner: &Arc<ResultStream>, result: QueryResult<'static>) {
        debug_assert!(self.open_result.is_none());
        lock(&owner.buffer).streaming = true;
        *self.open_result = Some(OpenResult {
            owner: Arc::clone(owner),
            result,
        });
    }

    /// The next chunk of the result of the statement that `stream` is of, read from DuckDB when none is pending.
    pub(crate) fn next_chunk(&mut self, stream: &ResultStream) -> NextChunk {
        // another statement may have used the connection first, reading the rest of the result into memory
        let next = stream.take_pending();
        if !matches!(next, NextChunk::Streaming) {
            return next;
        }
        let Some(open) = &mut *self.open_result else {
            return NextChunk::End;
        };
        debug_assert!(std::ptr::eq(&*open.owner, stream));
        // from here on SQLCancel interrupts the query; one that came before is seen here
        *lock(&self.state.running) = Some(stream);
        let error = if stream.is_cancel_requested() {
            StreamError::canceled()
        } else {
            match read_chunk(&mut open.result) {
                Ok(Some(chunk)) => return NextChunk::Chunk(chunk),
                Ok(None) => {
                    // the end of the result, the connection is free for another one
                    self.close_open_result(None);
                    return NextChunk::End;
                }
                Err(error) => error.into(),
            }
        };
        self.close_open_result(Some(error.clone()));
        NextChunk::Error(error)
    }

    /// Closes the open result if it is the one of the statement that `stream` is of.
    pub(crate) fn close_stream(&mut self, stream: &ResultStream) {
        if self
            .open_result
            .as_ref()
            .is_some_and(|open| std::ptr::eq(&*open.owner, stream))
        {
            self.close_open_result(None);
        }
    }

    // Ends the query of the open result when it was not read in full. An error is reported after the pending chunks.
    fn close_open_result(&mut self, error: Option<StreamError>) {
        if let Some(open) = self.open_result.take() {
            let mut buffer = lock(&open.owner.buffer);
            buffer.streaming = false;
            buffer.error = error;
        }
    }

    /// Executes a statement on the connection for the driver itself, discarding any result.
    pub(crate) fn execute_internal(&mut self, sql: &str) -> OdbcResult<()> {
        self.materialize(None);
        self.state.connection().execute(sql, Parameters::None)?;
        Ok(())
    }

    /// In manual-commit mode, starts a transaction unless one is open, possibly aborted by an error.
    pub(crate) fn ensure_transaction(&mut self) -> OdbcResult<()> {
        if self.state.autocommit() || !self.state.is_connected() {
            return Ok(());
        }
        match self.execute_internal("BEGIN TRANSACTION") {
            // a transaction is open already, or aborted by an error until it is rolled back
            Err(error) if error.code() == Some(DuckDBError::DatabaseTransaction) => Ok(()),
            result => result,
        }
    }

    /// Called after a statement ran, whether it succeeded or not: in manual-commit mode, a transaction statement of
    /// the application (e.g. COMMIT, also one that failed) may have ended the open transaction, so the next one starts.
    pub(crate) fn after_statement(&mut self, statement_type: StatementType) -> OdbcResult<()> {
        if statement_type == StatementType::Transaction {
            return self.ensure_transaction();
        }
        Ok(())
    }
}

/// The next chunk of a result, none at its end. The caller holds the connection.
pub(crate) fn read_chunk(result: &mut QueryResult<'_>) -> OdbcResult<Option<FetchedChunk>> {
    let Some(chunk) = result.next_chunk()? else {
        return Ok(None);
    };
    let row_count = chunk.row_count()?;
    Ok((row_count > 0).then_some(FetchedChunk { chunk, row_count }))
}
