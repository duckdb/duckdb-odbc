#include "odbc_test_common.h"

#include <atomic>
#include <cstdint>
#include <thread>

using namespace odbc_test;

// SQLCancel is the one function that is called while another thread is running a function on the same statement.
// Catch's assertions are not thread-safe: the threads record their outcome, that is checked after they are joined.

TEST_CASE("Test SQLCancel from another thread while the statement executes", "[odbc][cancel]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// long enough not to end before it is canceled
	const std::string long_query = "SELECT count(*) FROM range(100000000000) t(i) WHERE i % 7 = 3";

	for (int iteration = 0; iteration < 5; iteration++) {
		std::atomic<bool> done {false};
		SQLRETURN exec_ret = SQL_SUCCESS;
		std::thread exec_thread([&]() {
			exec_ret = SQLExecDirect(hstmt, ConvertToSQLCHAR(long_query), SQL_NTS);
			done = true;
		});
		// a cancel that comes before the query has started is not for it: repeated until the query ends
		while (!done) {
			SQLRETURN cancel_ret = SQLCancel(hstmt);
			if (cancel_ret != SQL_SUCCESS) {
				break;
			}
			std::this_thread::yield();
		}
		exec_thread.join();
		REQUIRE(exec_ret == SQL_ERROR);

		// the diagnostics are the ones of the function that was canceled: SQLCancel does not reset them
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(message.find("nterrupt") != std::string::npos);

		// the statement is usable after
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR("SELECT 42"), SQL_NTS);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		DATA_CHECK(hstmt, 1, "42");
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test SQLCancel from another thread while the statement fetches", "[odbc][cancel]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const int64_t row_count = 300000;
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt,
	                  ConvertToSQLCHAR("SELECT i FROM range(" + std::to_string(row_count) + ") t(i)"), SQL_NTS);

	// The query has ended, there is nothing to cancel: the result is fetched to its end, while every call of SQLFetch
	// and SQLGetData resets the diagnostics of the statement that SQLCancel must not touch
	std::atomic<bool> done {false};
	int64_t rows_fetched = 0;
	bool all_match = true;
	SQLRETURN fetch_ret = SQL_SUCCESS;
	SQLRETURN data_ret = SQL_SUCCESS;
	std::thread fetch_thread([&]() {
		while ((fetch_ret = SQLFetch(hstmt)) == SQL_SUCCESS) {
			SQLBIGINT value = -1;
			SQLLEN indicator = 0;
			data_ret = SQLGetData(hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), &indicator);
			if (data_ret != SQL_SUCCESS) {
				break;
			}
			all_match = all_match && value == rows_fetched;
			rows_fetched++;
		}
		done = true;
	});
	int64_t cancel_count = 0;
	SQLRETURN cancel_ret = SQL_SUCCESS;
	while (!done && cancel_ret == SQL_SUCCESS) {
		cancel_ret = SQLCancel(hstmt);
		cancel_count++;
	}
	fetch_thread.join();
	REQUIRE(cancel_ret == SQL_SUCCESS);
	REQUIRE(cancel_count > 0);
	REQUIRE(data_ret == SQL_SUCCESS);
	REQUIRE(fetch_ret == SQL_NO_DATA);
	REQUIRE(all_match);
	REQUIRE(rows_fetched == row_count);

	// the statement is usable after
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR("SELECT 42"), SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	DATA_CHECK(hstmt, 1, "42");

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test SQLCancel of invalid handles", "[odbc][cancel]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;

	REQUIRE(SQLCancel(nullptr) == SQL_INVALID_HANDLE);

	CONNECT_TO_DATABASE(env, dbc);
	REQUIRE(SQLCancel(dbc) == SQL_INVALID_HANDLE);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// a statement that is doing nothing is not affected, neither are its diagnostics
	REQUIRE(SQLExecDirect(hstmt, ConvertToSQLCHAR("SELECT * FROM no_such_table"), SQL_NTS) == SQL_ERROR);
	EXECUTE_AND_CHECK("SQLCancel", hstmt, SQLCancel, hstmt);
	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
	REQUIRE(message.find("no_such_table") != std::string::npos);
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR("SELECT 42"), SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	DATA_CHECK(hstmt, 1, "42");

	// the statement of a connection that was closed
	EXECUTE_AND_CHECK("SQLDisconnect", nullptr, SQLDisconnect, dbc);
	REQUIRE(SQLCancel(hstmt) == SQL_ERROR);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", nullptr, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	EXECUTE_AND_CHECK("SQLFreeHandle (DBC)", nullptr, SQLFreeHandle, SQL_HANDLE_DBC, dbc);
	EXECUTE_AND_CHECK("SQLFreeHandle (ENV)", nullptr, SQLFreeHandle, SQL_HANDLE_ENV, env);
}
