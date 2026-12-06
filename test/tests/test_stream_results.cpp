#include "odbc_test_common.h"

#include <cstdint>
#include <vector>

using namespace odbc_test;

static const int64_t LARGE_ROW_COUNT = 20000000;
// About 8 TB of data, cannot be buffered in memory
static const std::string HUGE_QUERY = "SELECT i FROM range(1000000000000) t(i)";

static void ConnectWithParams(SQLHANDLE &env, SQLHANDLE &dbc, const std::string &params) {
	DRIVER_CONNECT_TO_DATABASE(env, dbc, "DSN=duckdbmemory;" + params);
}

TEST_CASE("Test streaming a large result to the end", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const SQLULEN array_size = 1000;
	std::vector<SQLBIGINT> values(array_size);
	std::vector<SQLLEN> indicators(array_size);
	SQLULEN rows_fetched = 0;
	EXECUTE_AND_CHECK("SQLSetStmtAttr (ROW_ARRAY_SIZE)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROW_ARRAY_SIZE,
	                  ConvertToSQLPOINTER(array_size), 0);
	EXECUTE_AND_CHECK("SQLSetStmtAttr (ROWS_FETCHED_PTR)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROWS_FETCHED_PTR,
	                  &rows_fetched, 0);
	EXECUTE_AND_CHECK("SQLBindCol", hstmt, SQLBindCol, hstmt, 1, SQL_C_SBIGINT, values.data(), 0, indicators.data());

	// Array size does not divide the chunk size, so the rowsets cross the chunk boundaries
	const std::string query = "SELECT i FROM range(" + std::to_string(LARGE_ROW_COUNT) + ") t(i)";
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query), SQL_NTS);

	int64_t expected = 0;
	bool all_match = true;
	SQLRETURN ret;
	while ((ret = SQLFetch(hstmt)) != SQL_NO_DATA) {
		ODBC_CHECK(ret, "SQLFetch", hstmt);
		for (SQLULEN i = 0; i < rows_fetched; i++) {
			all_match = all_match && values[i] == expected;
			expected++;
		}
	}
	REQUIRE(all_match);
	REQUIRE(expected == LARGE_ROW_COUNT);

	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming the head of a huge result", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	SQLBIGINT value = -1;
	EXECUTE_AND_CHECK("SQLBindCol", hstmt, SQLBindCol, hstmt, 1, SQL_C_SBIGINT, &value, 0, nullptr);

	for (int run = 0; run < 2; run++) {
		// Only the fetched part of the result is computed
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(HUGE_QUERY), SQL_NTS);
		for (int64_t i = 0; i < 100000; i++) {
			EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
			REQUIRE(value == i);
		}
		// Closing the cursor before reaching the end of the result aborts the query
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming is lazy and can be disabled", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	// The error is raised only when the tail of the result is computed
	const std::string query =
	    "SELECT CASE WHEN i < 10000000 THEN i ELSE error('end of stream') END FROM range(20000000) t(i)";

	SECTION("Streaming enabled by default") {
		ConnectWithParams(env, dbc, "");
		EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query), SQL_NTS);
		// The head of the result is available
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		DATA_CHECK(hstmt, 1, "0");

		// The error is reported when fetching reaches the tail
		SQLRETURN ret;
		do {
			ret = SQLFetch(hstmt);
		} while (ret == SQL_SUCCESS);
		REQUIRE(ret == SQL_ERROR);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(message.find("end of stream") != std::string::npos);
	}

	SECTION("Streaming disabled") {
		ConnectWithParams(env, dbc, "odbc_stream_results=false;");
		EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

		// The whole result is computed on execution
		SQLRETURN ret = SQLExecDirect(hstmt, ConvertToSQLCHAR(query), SQL_NTS);
		REQUIRE(ret == SQL_ERROR);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(message.find("end of stream") != std::string::npos);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming with multiple statements on the same connection", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);

	const int64_t row_count = 100000;
	SQLBIGINT value1 = -1;
	SQLBIGINT value2 = -1;
	EXECUTE_AND_CHECK("SQLBindCol", hstmt1, SQLBindCol, hstmt1, 1, SQL_C_SBIGINT, &value1, 0, nullptr);
	EXECUTE_AND_CHECK("SQLBindCol", hstmt2, SQLBindCol, hstmt2, 1, SQL_C_SBIGINT, &value2, 0, nullptr);

	EXECUTE_AND_CHECK("SQLExecDirect", hstmt1, SQLExecDirect, hstmt1,
	                  ConvertToSQLCHAR("SELECT i FROM range(" + std::to_string(row_count) + ") t(i)"), SQL_NTS);
	for (int64_t i = 0; i < 10; i++) {
		EXECUTE_AND_CHECK("SQLFetch", hstmt1, SQLFetch, hstmt1);
		REQUIRE(value1 == i);
	}

	// The open stream of the first statement must not prevent running queries on the second one
	EXECUTE_AND_CHECK("SQLPrepare", hstmt2, SQLPrepare, hstmt2,
	                  ConvertToSQLCHAR("SELECT i * 2 FROM range(" + std::to_string(row_count) + ") t(i)"), SQL_NTS);
	EXECUTE_AND_CHECK("SQLExecute", hstmt2, SQLExecute, hstmt2);
	for (int64_t i = 0; i < 10; i++) {
		EXECUTE_AND_CHECK("SQLFetch", hstmt2, SQLFetch, hstmt2);
		REQUIRE(value2 == i * 2);
	}

	// Both results can be read to the end
	int64_t expected1 = 10;
	while (SQLFetch(hstmt1) == SQL_SUCCESS) {
		REQUIRE(value1 == expected1);
		expected1++;
	}
	REQUIRE(expected1 == row_count);

	int64_t expected2 = 10;
	while (SQLFetch(hstmt2) == SQL_SUCCESS) {
		REQUIRE(value2 == expected2 * 2);
		expected2++;
	}
	REQUIRE(expected2 == row_count);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test invalid 'odbc_stream_results' option value", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;

	EXECUTE_AND_CHECK("SQLAllocHandle (ENV)", nullptr, SQLAllocHandle, SQL_HANDLE_ENV, nullptr, &env);
	EXECUTE_AND_CHECK("SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)", nullptr, SQLSetEnvAttr, env, SQL_ATTR_ODBC_VERSION,
	                  ConvertToSQLPOINTER(SQL_OV_ODBC3), 0);
	EXECUTE_AND_CHECK("SQLAllocHandle (DBC)", nullptr, SQLAllocHandle, SQL_HANDLE_DBC, env, &dbc);

	SQLRETURN ret = SQLDriverConnect(dbc, nullptr, ConvertToSQLCHAR("DSN=duckdbmemory;odbc_stream_results=foo;"),
	                                 SQL_NTS, nullptr, 0, nullptr, SQL_DRIVER_COMPLETE);
	REQUIRE(ret == SQL_ERROR);

	SQLFreeHandle(SQL_HANDLE_DBC, dbc);
	SQLFreeHandle(SQL_HANDLE_ENV, env);
}

// Executes the query and fetches the first column of its first row, closing the cursor after
static int64_t FetchFirstValue(HSTMT hstmt, const std::string &query) {
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query), SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQLBIGINT value = -1;
	EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	return value;
}

// Fetches the rest of a result of consecutive numbers that starts at `expected`, returns the number after its last one
static int64_t FetchSequence(HSTMT hstmt, int64_t expected, int64_t factor = 1) {
	SQLBIGINT value = -1;
	SQLRETURN ret;
	bool all_match = true;
	while ((ret = SQLFetch(hstmt)) != SQL_NO_DATA) {
		ODBC_CHECK(ret, "SQLFetch", hstmt);
		EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
		all_match = all_match && value == expected * factor;
		expected++;
	}
	REQUIRE(all_match);
	return expected;
}

static void FetchRows(HSTMT hstmt, int64_t from, int64_t to, int64_t factor = 1) {
	SQLBIGINT value = -1;
	for (int64_t i = from; i < to; i++) {
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
		REQUIRE(value == i * factor);
	}
}

TEST_CASE("Test results around the read-ahead size are fetched to the end", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// The results of up to 2048 rows are read in full when executed, the larger ones are streamed
	for (int64_t row_count : {0, 1, 2047, 2048, 2049, 4095, 4096, 4097, 6144, 10000, 122880, 122881}) {
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt,
		                  ConvertToSQLCHAR("SELECT i FROM range(" + std::to_string(row_count) + ") t(i)"), SQL_NTS);
		REQUIRE(FetchSequence(hstmt, 0) == row_count);
		// The end of the result is reported again
		REQUIRE(SQLFetch(hstmt) == SQL_NO_DATA);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test a small result is complete when executed", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
	EXEC_SQL(hstmt, "CREATE SEQUENCE seq");
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

	// A query that writes, whose cursor is closed without fetching the end of the result: the statement is complete
	// already, so that closing the cursor does not abort it, which in manual-commit mode would abort the transaction
	SECTION("Auto-commit mode") {
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq')") == 1);
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq') FROM range(2048)") == 2);
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq')") == 2050);
	}
	SECTION("Manual-commit mode") {
		EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)", nullptr, SQLSetConnectAttr, dbc,
		                  SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);
		EXEC_SQL(hstmt, "CREATE TABLE written (i BIGINT)");
		EXEC_SQL(hstmt, "INSERT INTO written VALUES (42)");
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq')") == 1);
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq') FROM range(2048)") == 2);
		// The transaction is still usable and is committed with what it wrote before
		REQUIRE(FetchFirstValue(hstmt, "SELECT nextval('seq')") == 2050);
		EXECUTE_AND_CHECK("SQLEndTran (COMMIT)", nullptr, SQLEndTran, SQL_HANDLE_DBC, dbc, SQL_COMMIT);
		REQUIRE(FetchFirstValue(hstmt, "SELECT i FROM written") == 42);
		EXECUTE_AND_CHECK("SQLEndTran (ROLLBACK)", nullptr, SQLEndTran, SQL_HANDLE_DBC, dbc, SQL_ROLLBACK);
		REQUIRE(FetchFirstValue(hstmt, "SELECT i FROM written") == 42);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test only the results of queries are streamed", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);
	EXEC_SQL(hstmt1, "CREATE TABLE inserted (i BIGINT)");

	// A statement that writes is run to its end when executed, whether its result is fetched or not
	EXEC_SQL(hstmt1, "INSERT INTO inserted SELECT i FROM range(100000) t(i) RETURNING i");
	FetchRows(hstmt1, 0, 10);
	REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM inserted") == 100000);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt1, SQLFreeStmt, hstmt1, SQL_CLOSE);
	REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM inserted") == 100000);

	// Its errors are reported by its execution
	SQLRETURN ret = SQLExecDirect(
	    hstmt1,
	    ConvertToSQLCHAR("INSERT INTO inserted SELECT CASE WHEN i < 50000 THEN i ELSE error('end of insert') END "
	                     "FROM range(100000) t(i) RETURNING i"),
	    SQL_NTS);
	REQUIRE(ret == SQL_ERROR);
	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, hstmt1, SQL_HANDLE_STMT);
	REQUIRE(message.find("end of insert") != std::string::npos);
	REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM inserted") == 100000);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test a streamed result is not affected by the statements run after", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	const int64_t row_count = 300000;
	const std::string query = "SELECT i FROM streamed ORDER BY i";

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);
	EXEC_SQL(hstmt1, "CREATE TABLE streamed AS SELECT i FROM range(" + std::to_string(row_count) + ") t(i)");

	SECTION("Statements that write to the table that is read") {
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		EXEC_SQL(hstmt2, "INSERT INTO streamed SELECT i FROM range(1000000, 1001000) t(i)");
		EXEC_SQL(hstmt2, "DELETE FROM streamed WHERE i < 100000");
		EXEC_SQL(hstmt2, "UPDATE streamed SET i = i + 5000000 WHERE i >= 200000");
		// The result is the one of the table as it was when the query was executed
		REQUIRE(FetchSequence(hstmt1, 5000) == row_count);
		REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM streamed") == row_count - 100000 + 1000);
	}

	SECTION("Catalog functions and DDL") {
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		EXECUTE_AND_CHECK("SQLTables", hstmt2, SQLTables, hstmt2, nullptr, 0, nullptr, 0, ConvertToSQLCHAR("streamed"),
		                  SQL_NTS, nullptr, 0);
		EXECUTE_AND_CHECK("SQLFetch", hstmt2, SQLFetch, hstmt2);
		DATA_CHECK(hstmt2, 3, "streamed");
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt2, SQLFreeStmt, hstmt2, SQL_CLOSE);
		EXEC_SQL(hstmt2, "DROP TABLE streamed");
		REQUIRE(FetchSequence(hstmt1, 5000) == row_count);
	}

	SECTION("The end of the transaction") {
		EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)", nullptr, SQLSetConnectAttr, dbc,
		                  SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);
		EXEC_SQL(hstmt2, "DELETE FROM streamed WHERE i >= 250000");
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		// The cursor is preserved over the rollback, with the rows that the query read in its transaction
		EXECUTE_AND_CHECK("SQLEndTran (ROLLBACK)", nullptr, SQLEndTran, SQL_HANDLE_DBC, dbc, SQL_ROLLBACK);
		FetchRows(hstmt1, 5000, 10000);
		EXECUTE_AND_CHECK("SQLEndTran (COMMIT)", nullptr, SQLEndTran, SQL_HANDLE_DBC, dbc, SQL_COMMIT);
		REQUIRE(FetchSequence(hstmt1, 10000) == 250000);
		REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM streamed") == row_count);
	}

	SECTION("The change of the commit mode") {
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)", nullptr, SQLSetConnectAttr, dbc,
		                  SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);
		FetchRows(hstmt1, 5000, 10000);
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)", nullptr, SQLSetConnectAttr, dbc,
		                  SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_ON, SQL_IS_UINTEGER);
		REQUIRE(FetchSequence(hstmt1, 5000) == row_count);
	}

	SECTION("The statement itself executed again") {
		EXEC_SQL(hstmt1, query);
		FetchRows(hstmt1, 0, 5000);
		// Without closing the cursor: the result is replaced
		EXEC_SQL(hstmt1, "SELECT i * 3 FROM streamed ORDER BY i");
		REQUIRE(FetchSequence(hstmt1, 0, 3) == row_count);

		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt1, SQLFreeStmt, hstmt1, SQL_CLOSE);
		EXECUTE_AND_CHECK("SQLPrepare", hstmt1, SQLPrepare, hstmt1,
		                  ConvertToSQLCHAR("SELECT (i * ?::BIGINT)::BIGINT FROM streamed ORDER BY i"), SQL_NTS);
		SQLBIGINT factor = 0;
		SQLLEN factor_ind = sizeof(factor);
		EXECUTE_AND_CHECK("SQLBindParameter", hstmt1, SQLBindParameter, hstmt1, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT,
		                  SQL_BIGINT, 0, 0, &factor, sizeof(factor), &factor_ind);
		for (factor = 2; factor < 5; factor++) {
			EXECUTE_AND_CHECK("SQLExecute", hstmt1, SQLExecute, hstmt1);
			FetchRows(hstmt1, 0, 5000, factor);
			// Another statement in the middle of the result, that is closed before its end after
			REQUIRE(FetchFirstValue(hstmt2, "SELECT count(*) FROM streamed") == row_count);
			FetchRows(hstmt1, 5000, 10000, factor);
			EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt1, SQLFreeStmt, hstmt1, SQL_CLOSE);
		}
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test an error of a streamed result that another statement reads into memory", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);

	// DuckDB computes the result ahead of the rows that are fetched: the error is far enough not to be reached by the
	// execution of the query
	const int64_t error_row = 10000000;
	EXEC_SQL(hstmt1, "SELECT CASE WHEN i < " + std::to_string(error_row) +
	                     " THEN i ELSE error('end of stream') END FROM range(20000000) t(i)");
	FetchRows(hstmt1, 0, 10);

	// The statement that needs the connection is not the one that fails
	REQUIRE(FetchFirstValue(hstmt2, "SELECT 42") == 42);

	// The rows before the error are fetched, the error is reported in their place after them
	SQLBIGINT value = -1;
	int64_t expected = 10;
	SQLRETURN ret;
	bool all_match = true;
	while ((ret = SQLFetch(hstmt1)) == SQL_SUCCESS) {
		EXECUTE_AND_CHECK("SQLGetData", hstmt1, SQLGetData, hstmt1, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
		all_match = all_match && value == expected;
		expected++;
	}
	REQUIRE(all_match);
	REQUIRE(ret == SQL_ERROR);
	REQUIRE(expected > 10);
	REQUIRE(expected <= error_row);
	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, hstmt1, SQL_HANDLE_STMT);
	REQUIRE(message.find("end of stream") != std::string::npos);
	// The error is reported again, the result does not end silently
	REQUIRE(SQLFetch(hstmt1) == SQL_ERROR);

	// Both statements are usable after
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt1, SQLFreeStmt, hstmt1, SQL_CLOSE);
	REQUIRE(FetchFirstValue(hstmt1, "SELECT 43") == 43);
	REQUIRE(FetchFirstValue(hstmt2, "SELECT 44") == 44);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test scrolling a streamed result", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	const int64_t row_count = 100000;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);
	EXECUTE_AND_CHECK("SQLSetStmtAttr (SQL_ATTR_CURSOR_TYPE)", hstmt1, SQLSetStmtAttr, hstmt1, SQL_ATTR_CURSOR_TYPE,
	                  ConvertToSQLPOINTER(SQL_CURSOR_STATIC), 0);

	SQLBIGINT value = -1;
	EXECUTE_AND_CHECK("SQLBindCol", hstmt1, SQLBindCol, hstmt1, 1, SQL_C_SBIGINT, &value, 0, nullptr);
	EXEC_SQL(hstmt1, "SELECT i FROM range(" + std::to_string(row_count) + ") t(i)");

	// The rows are read from the stream as the cursor reaches them, and are kept to scroll back to
	EXECUTE_AND_CHECK("SQLFetchScroll (ABSOLUTE)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_ABSOLUTE, 50001);
	REQUIRE(value == 50000);
	EXECUTE_AND_CHECK("SQLFetchScroll (FIRST)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_FIRST, 0);
	REQUIRE(value == 0);
	EXECUTE_AND_CHECK("SQLFetchScroll (RELATIVE)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_ABSOLUTE, 70001);
	REQUIRE(value == 70000);
	// Another statement reads the rest of the stream into memory
	REQUIRE(FetchFirstValue(hstmt2, "SELECT 42") == 42);
	EXECUTE_AND_CHECK("SQLFetchScroll (PRIOR)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_PRIOR, 0);
	REQUIRE(value == 69999);
	// The last row needs the whole result
	EXECUTE_AND_CHECK("SQLFetchScroll (ABSOLUTE)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_ABSOLUTE, -1);
	REQUIRE(value == row_count - 1);
	REQUIRE(SQLFetchScroll(hstmt1, SQL_FETCH_NEXT, 0) == SQL_NO_DATA);
	EXECUTE_AND_CHECK("SQLFetchScroll (ABSOLUTE)", hstmt1, SQLFetchScroll, hstmt1, SQL_FETCH_ABSOLUTE, 2);
	REQUIRE(value == 1);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test freeing the handles of a streamed result", "[odbc][stream]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;

	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);

	// The statement is freed in the middle of its result: the connection is free for the other one
	EXEC_SQL(hstmt1, HUGE_QUERY);
	FetchRows(hstmt1, 0, 10);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	REQUIRE(FetchFirstValue(hstmt2, "SELECT 42") == 42);

	// SQLCancel of a statement does not end the result that another one is streaming
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXEC_SQL(hstmt1, HUGE_QUERY);
	FetchRows(hstmt1, 0, 10);
	EXECUTE_AND_CHECK("SQLCancel", hstmt2, SQLCancel, hstmt2);
	FetchRows(hstmt1, 10, 100000);

	// SQLCancel of the statement itself ends the query of its result, also between two fetches: the rows that were
	// read from DuckDB already are fetched, the result ends with an error after them
	EXECUTE_AND_CHECK("SQLCancel", hstmt1, SQLCancel, hstmt1);
	SQLRETURN ret;
	int64_t rows_after_cancel = 0;
	while ((ret = SQLFetch(hstmt1)) == SQL_SUCCESS) {
		rows_after_cancel++;
	}
	REQUIRE(ret == SQL_ERROR);
	REQUIRE(rows_after_cancel < 100000);
	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, hstmt1, SQL_HANDLE_STMT);
	REQUIRE(state == "HY008");
	REQUIRE(SQLFetch(hstmt1) == SQL_ERROR);
	// The connection is free: the canceled result is not read into memory for the next statement
	REQUIRE(FetchFirstValue(hstmt2, "SELECT 42") == 42);
	// A result that was read in full is not affected by SQLCancel, neither is the next result of a canceled statement
	EXEC_SQL(hstmt2, "SELECT i FROM range(1000) t(i)");
	FetchRows(hstmt2, 0, 10);
	EXECUTE_AND_CHECK("SQLCancel", hstmt2, SQLCancel, hstmt2);
	REQUIRE(FetchSequence(hstmt2, 10) == 1000);
	EXEC_SQL(hstmt1, HUGE_QUERY);
	FetchRows(hstmt1, 0, 100000);

	// The connection is closed in the middle of the result, and its handles are freed after
	EXECUTE_AND_CHECK("SQLDisconnect", nullptr, SQLDisconnect, dbc);
	REQUIRE(SQLFetch(hstmt1) == SQL_ERROR);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", nullptr, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", nullptr, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	EXECUTE_AND_CHECK("SQLFreeHandle (DBC)", nullptr, SQLFreeHandle, SQL_HANDLE_DBC, dbc);
	EXECUTE_AND_CHECK("SQLFreeHandle (ENV)", nullptr, SQLFreeHandle, SQL_HANDLE_ENV, env);

	// The connection handle is freed without disconnecting, with a statement in the middle of its result
	ConnectWithParams(env, dbc, "odbc_stream_results=true;");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXEC_SQL(hstmt1, HUGE_QUERY);
	FetchRows(hstmt1, 0, 10);
	EXECUTE_AND_CHECK("SQLFreeHandle (DBC)", nullptr, SQLFreeHandle, SQL_HANDLE_DBC, dbc);
	EXECUTE_AND_CHECK("SQLFreeHandle (ENV)", nullptr, SQLFreeHandle, SQL_HANDLE_ENV, env);
}
