//! The ODBC handles: environment, connection and statement; the
//! descriptor handle is in [`crate::descriptor`].
//!
//! Handles are heap objects handed to the application as raw pointers. Each starts with an [`OdbcHandle`]
//! (`#[repr(C)]`), whose magic number and type tag are checked on every call (see [`crate::handle_functions`]).
//! Handles refer to each other through raw pointers: a statement to its connection, a
//! connection to its statements and explicitly allocated descriptors, a descriptor to its connection (and the IRD to
//! its statement). A connection outlives its statements and descriptors, which the driver frees with it; a statement
//! owns its four implicit descriptors.
//!
//! # Thread safety
//!
//! Each handle is used by one thread at a time: an entry point takes the handle the application passes as `&mut`
//! for the duration of the call, without locking. The statements of one connection share its `Connection`, so an
//! application must not use two statements of a connection, or a statement and its connection, from two threads at
//! once. SQLCancel is the exception: it may be called from another thread while the statement runs, and only reads
//! the connection's interrupt handle.

use std::cell::RefCell;
use std::ptr::{NonNull, null_mut};

use duckdb_neo::{
    Parameters, QueryParameter,
    connection::{Connection, InterruptHandle},
    error::DuckDBError,
    instance::Instance,
    logical_type::{LogicalType, LogicalTypeID},
    query_result::{QueryResult, ResultType, StatementType},
    statement::{PreparedStatement, Statement},
    value::Value,
};
use odbc_defs::*;

use crate::common::{self, OdbcResult, OdbcType, create_type};
use crate::descriptor::{DescriptorPair, OdbcHandleDesc};
use crate::diagnostic::{OdbcDiagnostic, SqlState};
use crate::handle_functions::set_diagnostic_record;
use crate::neo_ext;
use crate::odbc_fetch::OdbcFetch;
use crate::odbc_utils;
use crate::parameter_descriptor::ParameterDescriptor;

// Marks a live handle; cleared when the handle is freed.
const HANDLE_MAGIC: u32 = 0x4455_4B4F;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum OdbcHandleType {
    Env,
    Dbc,
    Stmt,
    Desc,
}

impl TryFrom<u8> for OdbcHandleType {
    type Error = ();

    fn try_from(tag: u8) -> Result<Self, ()> {
        [
            OdbcHandleType::Env,
            OdbcHandleType::Dbc,
            OdbcHandleType::Stmt,
            OdbcHandleType::Desc,
        ]
        .into_iter()
        .find(|handle_type| *handle_type as u8 == tag)
        .ok_or(())
    }
}

impl TryFrom<SQLSMALLINT> for OdbcHandleType {
    type Error = ();

    fn try_from(handle_type: SQLSMALLINT) -> Result<Self, ()> {
        match handle_type {
            SQL_HANDLE_ENV => Ok(OdbcHandleType::Env),
            SQL_HANDLE_DBC => Ok(OdbcHandleType::Dbc),
            SQL_HANDLE_STMT => Ok(OdbcHandleType::Stmt),
            SQL_HANDLE_DESC => Ok(OdbcHandleType::Desc),
            _ => Err(()),
        }
    }
}

impl OdbcHandleType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            OdbcHandleType::Env => "ENV",
            OdbcHandleType::Dbc => "DBC",
            OdbcHandleType::Stmt => "STMT",
            OdbcHandleType::Desc => "DESC",
        }
    }
}

/// The part every handle starts with.
#[repr(C)]
pub(crate) struct OdbcHandle {
    magic: u32,
    pub(crate) handle_type: OdbcHandleType,
    pub(crate) odbc_diagnostic: OdbcDiagnostic,
}

impl OdbcHandle {
    pub(crate) fn new(handle_type: OdbcHandleType) -> Self {
        OdbcHandle {
            magic: HANDLE_MAGIC,
            handle_type,
            odbc_diagnostic: OdbcDiagnostic::default(),
        }
    }

    /// The type of the live handle `handle` points to, read without forming a reference: the application may pass
    /// any pointer.
    ///
    /// # Safety
    /// `handle` must point to readable memory of at least the size of the magic number and type tag.
    pub(crate) unsafe fn live_type(handle: *const OdbcHandle) -> Option<OdbcHandleType> {
        // SAFETY: the caller guarantees readable memory; the fields are read as plain integers.
        let (magic, tag) = unsafe {
            (
                std::ptr::addr_of!((*handle).magic).read_unaligned(),
                std::ptr::addr_of!((*handle).handle_type)
                    .cast::<u8>()
                    .read_unaligned(),
            )
        };
        if magic != HANDLE_MAGIC {
            return None;
        }
        OdbcHandleType::try_from(tag).ok()
    }
}

impl Drop for OdbcHandle {
    fn drop(&mut self) {
        // SAFETY: a plain write to an owned field; volatile so that it is not elided before the memory is freed.
        unsafe { std::ptr::write_volatile(&mut self.magic, 0) };
    }
}

/// A handle type, which starts with an [`OdbcHandle`].
pub(crate) trait AsOdbcHandle {
    fn base(&mut self) -> &mut OdbcHandle;
}

impl AsOdbcHandle for OdbcHandle {
    fn base(&mut self) -> &mut OdbcHandle {
        self
    }
}

//===--------------------------------------------------------------------===//
// Environment
//===--------------------------------------------------------------------===//

#[repr(C)]
pub(crate) struct OdbcHandleEnv {
    pub(crate) base: OdbcHandle,
    pub(crate) odbc_version: SQLINTEGER,
    pub(crate) connection_pooling: SQLUINTEGER,
    pub(crate) output_nts: SQLINTEGER,
}

impl OdbcHandleEnv {
    pub(crate) fn new() -> Self {
        OdbcHandleEnv {
            base: OdbcHandle::new(OdbcHandleType::Env),
            odbc_version: 0,
            connection_pooling: 0,
            output_nts: 0,
        }
    }
}

impl AsOdbcHandle for OdbcHandleEnv {
    fn base(&mut self) -> &mut OdbcHandle {
        &mut self.base
    }
}

//===--------------------------------------------------------------------===//
// Connection
//===--------------------------------------------------------------------===//

#[repr(C)]
pub(crate) struct OdbcHandleDbc {
    pub(crate) base: OdbcHandle,
    /// The connection, boxed so that the prepared statements of the statements can refer to it (see
    /// [`crate::neo_ext`]).
    pub(crate) conn: Option<Box<Connection>>,
    /// The database the connection is open on.
    pub(crate) db: Option<Instance>,
    /// Interrupts the running query from another thread (SQLCancel).
    pub(crate) interrupt: Option<InterruptHandle>,
    pub(crate) autocommit: bool,
    pub(crate) sql_attr_metadata_id: SQLUINTEGER,
    pub(crate) sql_attr_access_mode: SQLUINTEGER,
    /// The database name, see SQLSetConnectAttr.
    pub(crate) sql_attr_current_catalog: String,
    /// The DSN of the connection string, see SQLConnect, e.g. "DuckDB" of "DSN=DuckDB".
    pub(crate) dsn: String,
    /// The statements allocated on the connection.
    pub(crate) vec_stmt_ref: Vec<*mut OdbcHandleStmt>,
    /// The descriptors the application allocated on the connection.
    pub(crate) vec_desc_ref: Vec<*mut OdbcHandleDesc>,
}

impl AsOdbcHandle for OdbcHandleDbc {
    fn base(&mut self) -> &mut OdbcHandle {
        &mut self.base
    }
}

impl OdbcHandleDbc {
    pub(crate) fn new() -> Self {
        OdbcHandleDbc {
            base: OdbcHandle::new(OdbcHandleType::Dbc),
            conn: None,
            db: None,
            interrupt: None,
            autocommit: true,
            sql_attr_metadata_id: 0,
            sql_attr_access_mode: SQL_MODE_READ_WRITE,
            sql_attr_current_catalog: String::new(),
            dsn: String::new(),
            vec_stmt_ref: Vec::new(),
            vec_desc_ref: Vec::new(),
        }
    }

    /// The open connection; callers check that there is one (`convert_connection`, `convert_hstmt`).
    pub(crate) fn connection(&self) -> &Connection {
        self.conn
            .as_deref()
            .expect("the handle functions check that the connection is open")
    }

    /// Opens the connection on `db`.
    pub(crate) fn set_connection(&mut self, conn: Connection, db: Instance) {
        self.interrupt = Some(conn.interrupt_handle());
        self.conn = Some(Box::new(conn));
        self.db = Some(db);
    }

    /// Closes the connection: what the statements hold of it must not outlive it.
    pub(crate) fn close_connection(&mut self) {
        for &stmt in &self.vec_stmt_ref {
            // SAFETY: the statements of a connection are live until they are freed, which removes them here.
            let stmt = unsafe { &mut *stmt };
            stmt.close();
            stmt.stmt = None;
            stmt.cast_types.get_mut().clear();
        }
        self.interrupt = None;
        self.conn = None;
        self.db = None;
    }

    pub(crate) fn erase_stmt_ref(&mut self, stmt: *mut OdbcHandleStmt) {
        if let Some(pos) = self.vec_stmt_ref.iter().position(|&s| s == stmt) {
            self.vec_stmt_ref.remove(pos);
        }
    }

    pub(crate) fn erase_desc_ref(&mut self, desc: *mut OdbcHandleDesc) {
        if let Some(pos) = self.vec_desc_ref.iter().position(|&d| d == desc) {
            self.vec_desc_ref.remove(pos);
        }
    }

    /// Whether the application allocated `desc` on the connection; the other descriptors of the connection are
    /// the implicit descriptors of its statements.
    pub(crate) fn is_explicit_descriptor(&self, desc: *const OdbcHandleDesc) -> bool {
        self.vec_desc_ref.iter().any(|&d| std::ptr::eq(d, desc))
    }

    /// Makes the statements that use `old_desc`, which is being freed, use their implicit descriptors again.
    pub(crate) fn reset_stmt_descriptors(&mut self, old_desc: *mut OdbcHandleDesc) {
        for &stmt in &self.vec_stmt_ref {
            // SAFETY: as in close_connection.
            let stmt = unsafe { &mut *stmt };
            if stmt.param_desc.descs.cur_app_ptr() == old_desc {
                stmt.param_desc.descs.reset_current_app();
            }
            if stmt.row_desc.cur_app_ptr() == old_desc {
                stmt.row_desc.reset_current_app();
            }
        }
    }

    pub(crate) fn set_database_name(&mut self, db_name: &str) {
        if !db_name.is_empty() {
            self.sql_attr_current_catalog = db_name.to_owned();
        }
    }

    pub(crate) fn get_data_source_name(&self) -> String {
        self.dsn.clone()
    }

    /// Adds a diagnostic record with the data source name of the connection and returns `ret`.
    pub(crate) fn set_diag(
        &mut self,
        ret: SQLRETURN,
        component: &str,
        msg: &str,
        sqlstate: SqlState,
    ) -> SQLRETURN {
        let data_source = self.get_data_source_name();
        set_diagnostic_record(self, ret, component, msg, sqlstate, &data_source)
    }

    /// Executes a statement on the connection for the driver itself, discarding any result.
    pub(crate) fn execute_internal(&self, sql: &str) -> OdbcResult<()> {
        self.connection().execute(sql, Parameters::None)?;
        Ok(())
    }

    /// Switches between auto-commit and manual-commit mode (SQL_ATTR_AUTOCOMMIT).
    pub(crate) fn set_auto_commit(&mut self, autocommit: bool) -> OdbcResult<()> {
        if autocommit == self.autocommit {
            return Ok(());
        }
        if self.conn.is_some() {
            // switching to auto-commit commits the open transaction, switching to manual-commit opens one
            if autocommit {
                if let Err(error) = self.execute_internal("COMMIT") {
                    // still in manual-commit mode, whose transaction a failed commit rolled back
                    self.ensure_transaction()?;
                    return Err(error);
                }
            } else {
                self.execute_internal("BEGIN TRANSACTION")?;
            }
        }
        self.autocommit = autocommit;
        Ok(())
    }

    /// Commits (or rolls back) the open transaction, starting the next one in manual-commit mode.
    pub(crate) fn end_transaction(&self, commit: bool) -> OdbcResult<()> {
        if self.autocommit {
            if commit {
                // every statement was already committed
                return Ok(());
            }
            // fails: there is no transaction to roll back
            return self.execute_internal("ROLLBACK");
        }
        if let Err(error) = self.execute_internal(if commit { "COMMIT" } else { "ROLLBACK" }) {
            // a failed commit rolls the transaction back
            self.ensure_transaction()?;
            return Err(error);
        }
        self.ensure_transaction()
    }

    /// In manual-commit mode, starts a transaction unless one is open, possibly aborted by an error.
    pub(crate) fn ensure_transaction(&self) -> OdbcResult<()> {
        if self.autocommit || self.conn.is_none() {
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
    pub(crate) fn after_statement(&self, statement_type: StatementType) -> OdbcResult<()> {
        if statement_type == StatementType::Transaction {
            return self.ensure_transaction();
        }
        Ok(())
    }
}

impl Drop for OdbcHandleDbc {
    fn drop(&mut self) {
        // some applications free the connection without freeing its statements and descriptors
        for stmt in std::mem::take(&mut self.vec_stmt_ref) {
            // SAFETY: the statements were allocated by OdbcHandleStmt::alloc and are still live.
            drop(unsafe { Box::from_raw(stmt) });
        }
        for desc in std::mem::take(&mut self.vec_desc_ref) {
            // SAFETY: the descriptors were allocated by OdbcHandleDesc::alloc_explicit and are still live.
            unsafe { OdbcHandleDesc::free(NonNull::new_unchecked(desc)) };
        }
        self.close_connection();
    }
}

//===--------------------------------------------------------------------===//
// Statement
//===--------------------------------------------------------------------===//

#[derive(Debug, Clone, Copy)]
pub(crate) struct OdbcBoundCol {
    pub(crate) target_type: SQLSMALLINT,
    pub(crate) ptr: SQLPOINTER,
    pub(crate) len: SQLLEN,
    pub(crate) strlen_or_ind: *mut SQLLEN,
}

impl Default for OdbcBoundCol {
    fn default() -> Self {
        OdbcBoundCol {
            target_type: SQL_UNKNOWN_TYPE,
            ptr: null_mut(),
            len: 0,
            strlen_or_ind: null_mut(),
        }
    }
}

impl OdbcBoundCol {
    pub(crate) fn is_bound(&self) -> bool {
        !self.ptr.is_null()
    }

    pub(crate) fn is_varchar_bound(&self) -> bool {
        odbc_utils::is_char_type(self.target_type) && !self.strlen_or_ind.is_null()
    }
}

/// Statement attributes required by clients but not used by the engine.
#[derive(Debug, Default)]
pub(crate) struct OdbcStmtClientAttrs {
    pub(crate) max_len: SQLULEN,
}

/// A statement prepared by SQLPrepare or SQLExecDirect, with what the driver learned about it before executing it.
pub(crate) struct OdbcPreparedStatement {
    /// The statement prepared for repeated execution, by SQLPrepare. SQLExecDirect executes `statement` directly.
    /// Refers to the connection, so it is dropped before it (see [`OdbcHandleDbc::close_connection`]).
    pub(crate) prepared: Option<PreparedStatement<'static>>,
    /// The parsed statement; none when parsing failed.
    pub(crate) statement: Option<Statement<'static>>,
    /// Why the statement could not be prepared; empty when it was.
    pub(crate) error: String,
    pub(crate) statement_type: StatementType,
    pub(crate) parameter_count: usize,
    /// Whether the types of the parameters and of the result columns are known before executing. They are not when a
    /// parameter's type cannot be inferred, as in `SELECT ?`, and then come from each execution's result.
    pub(crate) bound_all_parameters: bool,
    /// Whether to report a statement whose parameter types are unknown with SQL_SUCCESS_WITH_INFO.
    pub(crate) warn_unbound_parameters: bool,
    /// The parameter types, in parameter order, when `bound_all_parameters`.
    pub(crate) parameter_types: Vec<OdbcType>,
    /// The result columns, when `bound_all_parameters`.
    pub(crate) types: Vec<OdbcType>,
    pub(crate) names: Vec<String>,
}

impl Default for OdbcPreparedStatement {
    fn default() -> Self {
        OdbcPreparedStatement {
            prepared: None,
            statement: None,
            error: String::new(),
            statement_type: StatementType::Invalid,
            parameter_count: 0,
            bound_all_parameters: false,
            warn_unbound_parameters: false,
            parameter_types: Vec::new(),
            types: Vec::new(),
            names: Vec::new(),
        }
    }
}

impl OdbcPreparedStatement {
    pub(crate) fn has_error(&self) -> bool {
        !self.error.is_empty()
    }

    /// Executes the statement with positional parameters.
    pub(crate) fn execute<'c>(
        &self,
        conn: &'c Connection,
        values: &[Value],
    ) -> OdbcResult<QueryResult<'c>> {
        let refs: Vec<&dyn QueryParameter> =
            values.iter().map(|v| v as &dyn QueryParameter).collect();
        if let Some(prepared) = &self.prepared {
            return Ok(prepared.execute(Parameters::Positional(&refs))?);
        }
        let statement = self.statement.as_ref().ok_or("No statement to execute")?;
        Ok(statement.query(conn, Parameters::Positional(&refs))?)
    }
}

/// A statement handle. Its connection (`dbc`) is a separate handle that outlives it.
#[repr(C)]
pub(crate) struct OdbcHandleStmt {
    pub(crate) base: OdbcHandle,
    pub(crate) dbc: *mut OdbcHandleDbc,
    pub(crate) stmt: Option<Box<OdbcPreparedStatement>>,
    /// Whether the statement was executed and has a result (that may since have been read in full).
    pub(crate) has_result: bool,
    /// Why executing the statement, or reading its result, failed; empty when it did not.
    pub(crate) result_error: String,
    pub(crate) result_type: ResultType,
    pub(crate) result_statement_type: StatementType,
    pub(crate) result_types: Vec<OdbcType>,
    pub(crate) result_names: Vec<String>,

    pub(crate) bound_cols: Vec<OdbcBoundCol>,
    pub(crate) open: bool,
    pub(crate) retrieve_data: SQLULEN,
    pub(crate) rows_fetched_ptr: *mut SQLULEN,

    pub(crate) client_attrs: OdbcStmtClientAttrs,

    pub(crate) odbc_fetcher: OdbcFetch,
    pub(crate) param_desc: ParameterDescriptor,
    /// The ARD (application) and IRD (implementation) descriptors.
    pub(crate) row_desc: DescriptorPair,
    cast_types: RefCell<Vec<(LogicalTypeID, LogicalType)>>,
}

impl AsOdbcHandle for OdbcHandleStmt {
    fn base(&mut self) -> &mut OdbcHandle {
        &mut self.base
    }
}

impl OdbcHandleStmt {
    /// Allocates a statement on `dbc`, which keeps track of it.
    ///
    /// # Safety
    /// `dbc` must be a live connection handle.
    pub(crate) unsafe fn alloc(dbc: *mut OdbcHandleDbc) -> *mut OdbcHandleStmt {
        let stmt = Box::into_raw(Box::new(OdbcHandleStmt {
            base: OdbcHandle::new(OdbcHandleType::Stmt),
            dbc,
            stmt: None,
            has_result: false,
            result_error: String::new(),
            result_type: ResultType::Nothing,
            result_statement_type: StatementType::Invalid,
            result_types: Vec::new(),
            result_names: Vec::new(),
            bound_cols: Vec::new(),
            open: false,
            retrieve_data: SQL_RD_ON,
            rows_fetched_ptr: null_mut(),
            client_attrs: OdbcStmtClientAttrs::default(),
            odbc_fetcher: OdbcFetch::new(),
            param_desc: ParameterDescriptor::new(dbc),
            row_desc: DescriptorPair::new(dbc),
            cast_types: RefCell::default(),
        }));
        // SAFETY: stmt was just allocated, dbc is live.
        unsafe {
            (*stmt).row_desc.imp_mut().stmt = stmt;
            (*dbc).vec_stmt_ref.push(stmt);
        }
        stmt
    }

    /// The connection handle of the statement.
    pub(crate) fn dbc(&self) -> &OdbcHandleDbc {
        // SAFETY: a connection handle outlives its statements: freeing it frees them.
        unsafe { &*self.dbc }
    }

    /// The open connection, not borrowed from the statement handle, so that the handle can change while the
    /// connection runs its statement.
    ///
    /// # Safety
    /// The connection must be open (see `convert_hstmt`), and the reference must not be used after the connection is
    /// closed or its handle freed (SQLDisconnect, SQLFreeHandle).
    pub(crate) unsafe fn detached_connection<'a>(&self) -> &'a Connection {
        // SAFETY: guaranteed by the caller.
        unsafe { neo_ext::detach_connection(self.dbc().connection()) }
    }

    /// `value` cast to the type with the given id; the statement keeps the type for its next values.
    pub(crate) fn cast(&self, value: &Value, id: LogicalTypeID) -> OdbcResult<Value> {
        self.with_type(id, |conn, target| value.cast(conn, target))
    }

    /// The value rendered as text, as a cast to VARCHAR does.
    pub(crate) fn value_to_string(&self, value: &Value) -> OdbcResult<String> {
        common::value_to_string(value, |value| self.cast(value, LogicalTypeID::Varchar))
    }

    /// A NULL value of the untyped NULL type, which the statement keeps like those of [`Self::cast`].
    pub(crate) fn null_value(&self) -> OdbcResult<Value> {
        self.with_type(LogicalTypeID::SqlNull, Value::null)
    }

    fn with_type<T>(
        &self,
        id: LogicalTypeID,
        use_type: impl FnOnce(&Connection, &LogicalType) -> duckdb_neo::Result<T>,
    ) -> OdbcResult<T> {
        let conn = self.dbc().connection();
        let mut types = self.cast_types.borrow_mut();
        let target = match types.iter().position(|(cached, _)| *cached == id) {
            Some(pos) => &types[pos].1,
            None => {
                types.push((id, create_type(conn, id)?));
                &types[types.len() - 1].1
            }
        };
        Ok(use_type(conn, target)?)
    }

    /// Adds a diagnostic record with the data source name of the connection and returns `ret`.
    pub(crate) fn set_diag(
        &mut self,
        ret: SQLRETURN,
        component: &str,
        msg: &str,
        sqlstate: SqlState,
    ) -> SQLRETURN {
        let data_source = self.dbc().get_data_source_name();
        set_diagnostic_record(self, ret, component, msg, sqlstate, &data_source)
    }

    /// Forgets the result of the last execution.
    pub(crate) fn clear_result(&mut self) {
        self.has_result = false;
        self.result_error.clear();
        self.odbc_fetcher.clear_chunks();
    }

    pub(crate) fn close(&mut self) {
        self.open = false;
        self.clear_result();
        // the parameter values can be reused after
        self.param_desc.reset();
    }

    pub(crate) fn is_prepared(&self) -> bool {
        self.stmt.is_some()
    }

    /// Whether the statement produces a result set (as opposed to a row count or nothing).
    pub(crate) fn returns_rows(&self) -> bool {
        if self.has_result {
            return self.result_type == ResultType::QueryResult;
        }
        let Some(stmt) = &self.stmt else {
            return false;
        };
        matches!(
            stmt.statement_type,
            StatementType::Call
                | StatementType::Execute
                | StatementType::Explain
                | StatementType::Extension
                | StatementType::Pragma
                | StatementType::Select
        )
    }

    /// The kind of statement, as executed when there is a result and as written otherwise.
    pub(crate) fn get_statement_type(&self) -> StatementType {
        if self.has_result && self.result_statement_type != StatementType::Invalid {
            return self.result_statement_type;
        }
        self.stmt
            .as_ref()
            .map_or(StatementType::Invalid, |stmt| stmt.statement_type)
    }

    /// One bound column per IRD record, keeping the bindings of the columns that remain.
    pub(crate) fn resize_bound_cols_to_ird(&mut self) {
        let count = self.row_desc.imp().records.len();
        self.bound_cols.resize_with(count, Default::default);
    }
}
