#ifndef DUCKDB_ODBC_HPP
#define DUCKDB_ODBC_HPP

// needs to be first because BOOL
#include "odbc_common.hpp"

#include "descriptor.hpp"
#include "odbc_diagnostic.hpp"
#include "odbc_utils.hpp"

#include <sqltypes.h>
#include <sqlext.h>

namespace duckdb_odbc {

class OdbcFetch;
class ParameterDescriptor;
class RowDescriptor;
class OdbcDiagnostic;

enum OdbcHandleType { ENV, DBC, STMT, DESC };
std::string OdbcHandleTypeToString(OdbcHandleType type);

struct OdbcHandle {
	explicit OdbcHandle(OdbcHandleType type_p);
	OdbcHandle(const OdbcHandle &other);
	OdbcHandle &operator=(const OdbcHandle &other);

	OdbcHandleType type;

	duckdb_odbc::unique_ptr<OdbcDiagnostic> odbc_diagnostic;
};

struct OdbcHandleEnv : public OdbcHandle {
	OdbcHandleEnv() : OdbcHandle(OdbcHandleType::ENV) {
	}

	SQLINTEGER odbc_version;
	SQLUINTEGER connection_pooling;
	SQLUINTEGER cp_match;
	SQLINTEGER output_nts;
};

struct OdbcHandleStmt;
struct OdbcHandleDesc;
struct OdbcHandleDbc;

//! Holds the connection of a dbc for a statement (or for the dbc itself): the statements of a connection can be used
//! from different threads, while DuckDB runs one statement at a time on a connection and keeps one result open on it.
//! The statement holding the connection is the one SQLCancel can interrupt.
class ConnectionGuard {
public:
	ConnectionGuard(OdbcHandleDbc &dbc_p, OdbcHandleStmt *hstmt);
	~ConnectionGuard();
	ConnectionGuard(const ConnectionGuard &) = delete;
	ConnectionGuard &operator=(const ConnectionGuard &) = delete;

private:
	OdbcHandleDbc &dbc;
	std::unique_lock<std::recursive_mutex> lock;
	OdbcHandleStmt *previous_stmt;
};

struct OdbcHandleDbc : public OdbcHandle {
public:
	explicit OdbcHandleDbc(OdbcHandleEnv *env_p)
	    : OdbcHandle(OdbcHandleType::DBC), env(env_p), autocommit(true), sql_attr_access_mode(SQL_MODE_READ_WRITE) {
		D_ASSERT(env_p);
	};
	~OdbcHandleDbc();
	void AddStmtRef(OdbcHandleStmt *stmt);
	void EraseStmtRef(OdbcHandleStmt *stmt);
	//! Closes the statements and the connection (SQLDisconnect)
	void Disconnect();

	//! Reads into memory the rest of the result that a statement is streaming, if any. DuckDB keeps one result open on
	//! a connection: this frees the connection for another statement, while the result can still be fetched from. Must
	//! be called, holding the connection, before running anything on it: for a statement (`requester`), or for the
	//! connection itself (null). Returns false when the requester was canceled (SQLCancel) before the connection was
	//! free.
	bool MaterializeStream(OdbcHandleStmt *requester);
	void ResetStmtDescriptors(OdbcHandleDesc *old_desc);

	void SetDatabaseName(const string &db_name);
	std::string GetDatabaseName();
	std::string GetDataSourceName();

	//! Executes a statement on the connection for the driver itself, discarding any result. Throws on error.
	void ExecuteInternal(const std::string &sql);
	//! Switches between auto-commit and manual-commit mode (SQL_ATTR_AUTOCOMMIT). Throws on error.
	void SetAutoCommit(bool autocommit_p);
	//! Commits (or rolls back) the open transaction, starting the next one in manual-commit mode. Throws on error.
	void EndTransaction(bool commit);
	//! Called after the driver ran a statement, whether it succeeded or not: in manual-commit mode, a transaction
	//! statement the application issued itself (e.g. COMMIT, or a COMMIT that failed and rolled back) may have ended the
	//! open transaction, so the next one is started.
	void AfterStatement(const cxx::SqlStatement &statement);
	//! In manual-commit mode, starts a transaction unless one is open, possibly aborted by an error. Throws on error.
	void EnsureTransaction();

	//! The code page of the character data that the application binds as SQL_C_CHAR, which the driver converts to
	//! and from UTF-8: see the 'ansi_codepage' connection option.
	uint32_t GetCharCodePage() const;

public:
	OdbcHandleEnv *env;
	//! The database the connection is open on. Declared before `conn`, which must not outlive it.
	shared_ptr<cxx::Instance> db;
	duckdb_odbc::unique_ptr<cxx::Connection> conn;
	bool autocommit;
	SQLUINTEGER sql_attr_metadata_id;
	SQLUINTEGER sql_attr_access_mode;
	// this is the database name, see: SQLSetConnectAttr
	std::string sql_attr_current_catalog;
	// this is DSN get in string connection, see: SQLConnect
	// Ex: "DSN=DuckDB"
	std::string dsn;
	// reference to an open statement handled by this connection
	vector<OdbcHandleStmt *> vec_stmt_ref;
	//! Guards `vec_stmt_ref`: statements can be allocated and freed while another one holds the connection. Lock
	//! order: `conn_mutex`, then this mutex.
	std::mutex stmts_mutex;
	//! Serializes the use of `conn` and of the state the statements share through it (`streaming_stmt` and the result
	//! stream itself), see ConnectionGuard. Recursive: the functions that hold it call one another.
	std::recursive_mutex conn_mutex;
	//! The statement whose result is still being streamed from the connection, if any. Guarded by `conn_mutex`.
	OdbcHandleStmt *streaming_stmt = nullptr;
	//! The statement that holds the connection, the one SQLCancel interrupts. Written holding `conn_mutex`.
	std::atomic<OdbcHandleStmt *> running_stmt {nullptr};
	//! Whether the statement that holds the connection is reading the stream of another one into memory: it is not
	//! interrupted then, that would end the result of the other statement
	std::atomic<bool> materializing_stream {false};
	//! The 'odbc_stream_results' connection option: whether the results of the queries are streamed from DuckDB as they
	//! are fetched, instead of being read into memory in full when the query is executed
	bool stream_results = true;
	//! Whether the application uses the ANSI API, the Driver Manager tells it with SQL_ATTR_ANSI_APP
	bool ansi_app = false;
	//! The 'ansi_codepage' connection option: by default ('auto') the SQL_C_CHAR data of an ANSI application is in the
	//! code page of the system and the one of any other application is in UTF-8, otherwise it is in `ansi_codepage`
	bool ansi_codepage_auto = true;
	uint32_t ansi_codepage = 0;
};

struct OdbcBoundCol {
	OdbcBoundCol() : type(SQL_UNKNOWN_TYPE), ptr(nullptr), len(0), strlen_or_ind(nullptr) {};

	bool IsBound() {
		return ptr != nullptr;
	}

	bool IsVarcharBound() {
		if (OdbcUtils::IsCharType(type)) {
			return strlen_or_ind != nullptr;
		}
		return false;
	}

	SQLSMALLINT type;
	SQLPOINTER ptr;
	SQLLEN len;
	SQLLEN *strlen_or_ind;
};

struct OdbcStmtClientAttrs {
public:
	SQLULEN max_len = 0;
};

//! A statement prepared by SQLPrepare or SQLExecDirect, with what the driver learned about it before executing it.
struct OdbcPreparedStatement {
	bool HasError() const {
		return !error.empty();
	}
	const std::string &GetError() const {
		return error;
	}
	cxx::StatementType GetStatementType() const {
		return statement_type;
	}
	idx_t ParameterCount() const {
		return parameter_count;
	}
	//! Executes the statement with positional parameters.
	unique_ptr<QueryResult> Execute(cxx::Connection &conn, const vector<Value> &values);

	//! The parsed statement.
	unique_ptr<cxx::SqlStatement> statement;
	//! The statement prepared for repeated execution, by SQLPrepare. SQLExecDirect executes `statement` directly.
	unique_ptr<cxx::PreparedStatement> prepared;
	//! Why the statement could not be prepared; empty when it was.
	std::string error;
	cxx::StatementType statement_type = cxx::StatementType::INVALID;
	idx_t parameter_count = 0;
	//! Whether the types of the parameters and of the result columns are known before executing. They are not when a
	//! parameter's type cannot be inferred, as in `SELECT ?`, and then come from each execution's result.
	bool bound_all_parameters = false;
	//! Whether to report a statement whose parameter types are unknown with SQL_SUCCESS_WITH_INFO.
	bool warn_unbound_parameters = false;
	//! The parameter types, in parameter order, when `bound_all_parameters`.
	vector<OdbcType> parameter_types;
	//! The result columns, when `bound_all_parameters`.
	vector<OdbcType> types;
	vector<std::string> names;
};

struct OdbcHandleStmt : public OdbcHandle {
public:
	explicit OdbcHandleStmt(OdbcHandleDbc *dbc_p);
	~OdbcHandleStmt();
	void Close();
	void SetARD(OdbcHandleDesc *new_ard);
	void SetAPD(OdbcHandleDesc *new_apd);
	bool IsPrepared() {
		return stmt != nullptr;
	}
	void FillIRD(const vector<OdbcType> &types, const vector<std::string> &names);
	//! Whether the statement produces a result set (as opposed to a row count or nothing).
	bool ReturnsRows();
	//! The kind of statement, as executed when there is a result and as written otherwise.
	cxx::StatementType GetStatementType();

public:
	OdbcHandleDbc *dbc;
	duckdb_odbc::unique_ptr<OdbcPreparedStatement> stmt;
	//! Whether the statement was executed and has a result (that may since have been read in full).
	bool has_result = false;
	//! Why executing the statement, or reading its result, failed; empty when it did not.
	std::string result_error;
	cxx::ResultType result_type = cxx::ResultType::NOTHING;
	cxx::StatementType result_statement_type = cxx::StatementType::INVALID;
	vector<OdbcType> result_types;
	vector<std::string> result_names;

	vector<OdbcBoundCol> bound_cols;
	bool open;
	SQLULEN retrieve_data = SQL_RD_ON;
	SQLULEN *rows_fetched_ptr;

	// statement attributes required by clients but not used by the engine
	OdbcStmtClientAttrs client_attrs;

	// fetcher
	duckdb_odbc::unique_ptr<OdbcFetch> odbc_fetcher;

	duckdb_odbc::unique_ptr<ParameterDescriptor> param_desc;

	duckdb_odbc::unique_ptr<RowDescriptor> row_desc;
};

struct OdbcHandleDesc : public OdbcHandle {
	//! https://docs.microsoft.com/en-us/sql/odbc/reference/develop-app/descriptors?view=sql-server-ver15
	// TODO requires full implmentation
public:
	explicit OdbcHandleDesc(OdbcHandleDbc *dbc_ptr = nullptr, OdbcHandleStmt *stmt_ptr = nullptr,
	                        bool explicit_desc = false)
	    : OdbcHandle(OdbcHandleType::DESC), dbc(dbc_ptr), stmt(stmt_ptr) {
		header.sql_desc_alloc_type = SQL_DESC_ALLOC_AUTO;
		if (explicit_desc) {
			header.sql_desc_alloc_type = SQL_DESC_ALLOC_USER;
		}
	}
	OdbcHandleDesc(const OdbcHandleDesc &other);
	~OdbcHandleDesc() {
	}
	OdbcHandleDesc &operator=(const OdbcHandleDesc &other);
	void CopyOnlyOdbcFields(const OdbcHandleDesc &other);
	void CopyFieldByField(const OdbcHandleDesc &other);

	SQLRETURN ReturnInvalidFieldIdentifier(bool is_readonly);
	DescRecord *GetDescRecord(idx_t param_idx);
	SQLRETURN SetDescField(SQLSMALLINT rec_number, SQLSMALLINT field_identifier, SQLPOINTER value_ptr,
	                       SQLINTEGER buffer_length);

	idx_t GetRecordCount() {
		return records.size();
	}

	void Clear();
	void Reset();
	void Copy(OdbcHandleDesc &other);

	// verify Implementation Descriptor (ID)
	bool IsID();
	// verify Application Descriptor (AD)
	bool IsAD();
	bool IsIRD();
	bool IsIPD();

	void AddMoreRecords(SQLSMALLINT new_size);

public:
	DescHeader header;
	vector<DescRecord> records;
	OdbcHandleDbc *dbc;
	OdbcHandleStmt *stmt;
};

} // namespace duckdb_odbc

#endif // DUCKDB_ODBC_HPP
