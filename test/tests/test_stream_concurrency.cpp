#include "odbc_test_common.h"
#include "temp_directory.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

using namespace odbc_test;

// The statements of a connection can be used from different threads, a statement by one thread at a time (but for
// SQLCancel). The results are streamed from the connection, that runs one statement and keeps one result open at a
// time: these tests run the statements of a connection concurrently, so that they take the connection from one another
// in the middle of their results.
//
// Catch's assertions are not thread-safe: the threads record their failures, that are checked after they are joined.

namespace {

class Failures {
public:
	void Add(const std::string &message) {
		std::lock_guard<std::mutex> guard(lock);
		messages.push_back(message);
	}
	void AddDiagnostic(const std::string &what, SQLSMALLINT handle_type, SQLHANDLE handle) {
		SQLCHAR state[6] = {0};
		SQLCHAR text[1024] = {0};
		SQLINTEGER native = 0;
		SQLSMALLINT length = 0;
		SQLGetDiagRec(handle_type, handle, 1, state, &native, text, sizeof(text), &length);
		Add(what + ": " + std::string(reinterpret_cast<char *>(state)) + " " +
		    std::string(reinterpret_cast<char *>(text)));
	}
	void Check() {
		std::lock_guard<std::mutex> guard(lock);
		for (auto &message : messages) {
			UNSCOPED_INFO(message);
		}
		REQUIRE(messages.empty());
	}

private:
	std::mutex lock;
	std::vector<std::string> messages;
};

void Connect(SQLHANDLE &env, SQLHANDLE &dbc, const std::string &params) {
	DRIVER_CONNECT_TO_DATABASE(env, dbc, "DSN=duckdbmemory;" + params);
}

bool Exec(Failures &failures, HSTMT hstmt, const std::string &query) {
	SQLRETURN ret = SQLExecDirect(hstmt, ConvertToSQLCHAR(query), SQL_NTS);
	if (!SQL_SUCCEEDED(ret)) {
		failures.AddDiagnostic("SQLExecDirect (" + query + ")", SQL_HANDLE_STMT, hstmt);
		return false;
	}
	return true;
}

// Fetches the rows of a result of the numbers `from * factor`, `(from + 1) * factor`, ... up to `to`, or to the end of
// the result when `to` is negative. Returns the number after the last one fetched, or -1 on a failure.
int64_t FetchNumbers(Failures &failures, HSTMT hstmt, int64_t from, int64_t to, int64_t factor) {
	int64_t expected = from;
	while (to < 0 || expected < to) {
		SQLRETURN ret = SQLFetch(hstmt);
		if (ret == SQL_NO_DATA) {
			if (to >= 0) {
				failures.Add("The result ended at the row " + std::to_string(expected));
				return -1;
			}
			break;
		}
		if (!SQL_SUCCEEDED(ret)) {
			failures.AddDiagnostic("SQLFetch at the row " + std::to_string(expected), SQL_HANDLE_STMT, hstmt);
			return -1;
		}
		SQLBIGINT value = -1;
		SQLLEN indicator = 0;
		ret = SQLGetData(hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), &indicator);
		if (!SQL_SUCCEEDED(ret)) {
			failures.AddDiagnostic("SQLGetData at the row " + std::to_string(expected), SQL_HANDLE_STMT, hstmt);
			return -1;
		}
		if (value != expected * factor) {
			failures.Add("The row " + std::to_string(expected) + " has the value " + std::to_string(value) +
			             " instead of " + std::to_string(expected * factor));
			return -1;
		}
		expected++;
	}
	return expected;
}

// As FetchNumbers to the end of the result, with rowsets of `array_size` rows bound to buffers
int64_t FetchNumbersInBlocks(Failures &failures, HSTMT hstmt, SQLULEN array_size, int64_t factor) {
	std::vector<SQLBIGINT> values(array_size);
	std::vector<SQLLEN> indicators(array_size);
	SQLULEN rows_fetched = 0;
	SQLSetStmtAttr(hstmt, SQL_ATTR_ROW_ARRAY_SIZE, ConvertToSQLPOINTER(array_size), 0);
	SQLSetStmtAttr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, &rows_fetched, 0);
	SQLBindCol(hstmt, 1, SQL_C_SBIGINT, values.data(), 0, indicators.data());
	int64_t expected = 0;
	int64_t result = -1;
	while (true) {
		SQLRETURN ret = SQLFetch(hstmt);
		if (ret == SQL_NO_DATA) {
			result = expected;
			break;
		}
		if (!SQL_SUCCEEDED(ret)) {
			failures.AddDiagnostic("SQLFetch of the rowset at the row " + std::to_string(expected), SQL_HANDLE_STMT,
			                       hstmt);
			break;
		}
		bool match = true;
		for (SQLULEN i = 0; i < rows_fetched && match; i++) {
			match = values[i] == (expected + static_cast<int64_t>(i)) * factor;
		}
		if (!match) {
			failures.Add("The rowset at the row " + std::to_string(expected) + " does not match");
			break;
		}
		expected += static_cast<int64_t>(rows_fetched);
	}
	SQLFreeStmt(hstmt, SQL_UNBIND);
	SQLSetStmtAttr(hstmt, SQL_ATTR_ROW_ARRAY_SIZE, ConvertToSQLPOINTER(1), 0);
	SQLSetStmtAttr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, nullptr, 0);
	return result;
}

int64_t FetchSingle(Failures &failures, HSTMT hstmt, const std::string &query) {
	if (!Exec(failures, hstmt, query)) {
		return -1;
	}
	SQLBIGINT value = -1;
	SQLLEN indicator = 0;
	if (!SQL_SUCCEEDED(SQLFetch(hstmt)) ||
	    !SQL_SUCCEEDED(SQLGetData(hstmt, 1, SQL_C_SBIGINT, &value, sizeof(value), &indicator))) {
		failures.AddDiagnostic("Fetch (" + query + ")", SQL_HANDLE_STMT, hstmt);
		value = -1;
	}
	SQLFreeStmt(hstmt, SQL_CLOSE);
	return value;
}

void JoinAll(std::vector<std::thread> &threads) {
	for (auto &thread : threads) {
		thread.join();
	}
	threads.clear();
}

} // namespace

TEST_CASE("Test streaming the statements of a connection on several threads", "[odbc][stream][concurrency]") {
	const size_t thread_count = 6;
	const int iterations = 12;
	const int64_t row_count = 30000;

	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");

	Failures failures;
	std::atomic<int64_t> rows_fetched {0};
	std::vector<std::thread> threads;
	for (size_t t = 0; t < thread_count; t++) {
		threads.emplace_back([&failures, &rows_fetched, dbc, t, iterations, row_count]() {
			HSTMT hstmt = SQL_NULL_HSTMT;
			if (!SQL_SUCCEEDED(SQLAllocHandle(SQL_HANDLE_STMT, dbc, &hstmt))) {
				failures.Add("SQLAllocHandle (HSTMT) failed");
				return;
			}
			const int64_t factor = static_cast<int64_t>(t) + 1;
			const std::string query =
			    "SELECT i * " + std::to_string(factor) + " FROM range(" + std::to_string(row_count) + ") t(i)";
			for (int iteration = 0; iteration < iterations; iteration++) {
				if (!Exec(failures, hstmt, query)) {
					break;
				}
				int64_t fetched = 0;
				switch ((iteration + t) % 3) {
				case 0:
					// the result is fetched to its end, row by row
					fetched = FetchNumbers(failures, hstmt, 0, -1, factor);
					if (fetched >= 0 && fetched != row_count) {
						failures.Add("Fetched " + std::to_string(fetched) + " rows");
					}
					break;
				case 1:
					// in rowsets that span the chunks of the result
					fetched = FetchNumbersInBlocks(failures, hstmt, 777, factor);
					if (fetched >= 0 && fetched != row_count) {
						failures.Add("Fetched " + std::to_string(fetched) + " rows in rowsets");
					}
					break;
				default:
					// the cursor is closed in the middle of the result
					fetched = FetchNumbers(failures, hstmt, 0, row_count / 3, factor);
					break;
				}
				if (fetched < 0) {
					break;
				}
				rows_fetched += fetched;
				if (!SQL_SUCCEEDED(SQLFreeStmt(hstmt, SQL_CLOSE))) {
					failures.AddDiagnostic("SQLFreeStmt (SQL_CLOSE)", SQL_HANDLE_STMT, hstmt);
					break;
				}
			}
			if (!SQL_SUCCEEDED(SQLFreeHandle(SQL_HANDLE_STMT, hstmt))) {
				failures.Add("SQLFreeHandle (HSTMT) failed");
			}
		});
	}
	JoinAll(threads);
	failures.Check();
	REQUIRE(rows_fetched.load() > 0);

	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test parameters and converted values of the statements of a connection on several threads",
          "[odbc][stream][concurrency]") {
	const size_t thread_count = 4;
	const int iterations = 6;
	const int64_t row_count = 12000;

	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");

	// the parameters are converted to DuckDB values, and the values of the result to the types they are fetched as,
	// through the connection that the other threads run their statements on
	Failures failures;
	std::vector<std::thread> threads;
	for (size_t t = 0; t < thread_count; t++) {
		threads.emplace_back([&failures, dbc, t, iterations, row_count]() {
			HSTMT hstmt = SQL_NULL_HSTMT;
			SQLAllocHandle(SQL_HANDLE_STMT, dbc, &hstmt);
			SQLRETURN ret =
			    SQLPrepare(hstmt,
			               ConvertToSQLCHAR("SELECT i, (i * ?::BIGINT)::BIGINT, (i::DECIMAL(18,3) / 8)::DECIMAL(18,3), "
			                                "'row ' || ?::VARCHAR || ' ' || i FROM range(" +
			                                std::to_string(row_count) + ") t(i)"),
			               SQL_NTS);
			if (!SQL_SUCCEEDED(ret)) {
				failures.AddDiagnostic("SQLPrepare", SQL_HANDLE_STMT, hstmt);
				return;
			}
			SQLBIGINT factor = 0;
			SQLLEN factor_ind = sizeof(factor);
			SQLCHAR label[32];
			SQLLEN label_ind = SQL_NTS;
			SQLBindParameter(hstmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT, SQL_BIGINT, 0, 0, &factor, sizeof(factor),
			                 &factor_ind);
			SQLBindParameter(hstmt, 2, SQL_PARAM_INPUT, SQL_C_CHAR, SQL_VARCHAR, sizeof(label), 0, label, sizeof(label),
			                 &label_ind);
			for (int iteration = 0; iteration < iterations; iteration++) {
				factor = static_cast<SQLBIGINT>(t) * 100 + iteration + 1;
				std::string label_str = "t" + std::to_string(t) + "i" + std::to_string(iteration);
				snprintf(reinterpret_cast<char *>(label), sizeof(label), "%s", label_str.c_str());
				if (!SQL_SUCCEEDED(SQLExecute(hstmt))) {
					failures.AddDiagnostic("SQLExecute", SQL_HANDLE_STMT, hstmt);
					break;
				}
				int64_t row = 0;
				bool ok = true;
				while (ok && (ret = SQLFetch(hstmt)) == SQL_SUCCESS) {
					SQLBIGINT number = -1;
					SQLCHAR product[64];
					SQLCHAR decimal[64];
					SQLCHAR text[64];
					SQLLEN indicator = 0;
					ok = SQL_SUCCEEDED(SQLGetData(hstmt, 1, SQL_C_SBIGINT, &number, sizeof(number), &indicator)) &&
					     SQL_SUCCEEDED(SQLGetData(hstmt, 2, SQL_C_CHAR, product, sizeof(product), &indicator)) &&
					     SQL_SUCCEEDED(SQLGetData(hstmt, 3, SQL_C_CHAR, decimal, sizeof(decimal), &indicator)) &&
					     SQL_SUCCEEDED(SQLGetData(hstmt, 4, SQL_C_CHAR, text, sizeof(text), &indicator));
					if (!ok) {
						failures.AddDiagnostic("SQLGetData at the row " + std::to_string(row), SQL_HANDLE_STMT, hstmt);
						break;
					}
					char expected_decimal[64];
					snprintf(expected_decimal, sizeof(expected_decimal), "%lld.%03lld", (long long)(row / 8),
					         (long long)((row % 8) * 125));
					ok = number == row && ConvertToString(product) == std::to_string(row * factor) &&
					     ConvertToString(decimal) == expected_decimal &&
					     ConvertToString(text) == "row " + label_str + " " + std::to_string(row);
					if (!ok) {
						failures.Add("Unexpected values at the row " + std::to_string(row) + ": " +
						             std::to_string(number) + ", " + ConvertToString(product) + ", " +
						             ConvertToString(decimal) + ", " + ConvertToString(text));
					}
					row++;
				}
				if (ok && (ret != SQL_NO_DATA || row != row_count)) {
					failures.AddDiagnostic("The result ended after " + std::to_string(row) + " rows", SQL_HANDLE_STMT,
					                       hstmt);
					ok = false;
				}
				SQLFreeStmt(hstmt, SQL_CLOSE);
				if (!ok) {
					break;
				}
			}
			SQLFreeHandle(SQL_HANDLE_STMT, hstmt);
		});
	}
	JoinAll(threads);
	failures.Check();

	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming a table that other threads write to through the connection", "[odbc][stream][concurrency]") {
	const int64_t row_count = 200000;
	const int reader_iterations = 4;

	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");
	HSTMT hstmt = SQL_NULL_HSTMT;
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
	EXEC_SQL(hstmt, "CREATE TABLE streamed AS SELECT i FROM range(" + std::to_string(row_count) + ") t(i)");
	EXEC_SQL(hstmt, "CREATE TABLE written (i BIGINT)");

	Failures failures;
	std::atomic<bool> done {false};
	std::atomic<int64_t> rows_written {0};
	std::vector<std::thread> threads;

	// the reader streams the table over and over, the rows that the writers add are appended after the ones it reads
	// in order: every result is the table as it was when its query was executed
	threads.emplace_back([&failures, &done, dbc, reader_iterations, row_count]() {
		HSTMT reader = SQL_NULL_HSTMT;
		SQLAllocHandle(SQL_HANDLE_STMT, dbc, &reader);
		for (int iteration = 0; iteration < reader_iterations; iteration++) {
			if (!Exec(failures, reader,
			          "SELECT i FROM streamed WHERE i < " + std::to_string(row_count) + " ORDER BY i")) {
				break;
			}
			auto fetched = FetchNumbers(failures, reader, 0, -1, 1);
			if (fetched < 0) {
				break;
			}
			if (fetched != row_count) {
				failures.Add("The reader fetched " + std::to_string(fetched) + " rows");
			}
			SQLFreeStmt(reader, SQL_CLOSE);
		}
		SQLFreeHandle(SQL_HANDLE_STMT, reader);
		done = true;
	});
	for (int w = 0; w < 2; w++) {
		threads.emplace_back([&failures, &done, &rows_written, dbc, w, row_count]() {
			HSTMT writer = SQL_NULL_HSTMT;
			SQLAllocHandle(SQL_HANDLE_STMT, dbc, &writer);
			int64_t next = row_count + w;
			while (!done) {
				bool ok = Exec(failures, writer, "INSERT INTO streamed VALUES (" + std::to_string(next) + ")") &&
				          Exec(failures, writer, "INSERT INTO written VALUES (" + std::to_string(next) + ")") &&
				          Exec(failures, writer, "UPDATE streamed SET i = i + 2 WHERE i = " + std::to_string(next));
				if (!ok) {
					break;
				}
				next += 4;
				rows_written++;
			}
			SQLFreeHandle(SQL_HANDLE_STMT, writer);
		});
	}
	JoinAll(threads);
	failures.Check();
	REQUIRE(rows_written.load() > 0);

	// every statement of the writers was committed
	REQUIRE(FetchSingle(failures, hstmt, "SELECT count(*) FROM written") == rows_written.load());
	REQUIRE(FetchSingle(failures, hstmt, "SELECT count(*) FROM streamed") == row_count + rows_written.load());
	failures.Check();

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming while another thread ends the transactions of the connection",
          "[odbc][stream][concurrency]") {
	const int64_t row_count = 60000;
	const int reader_iterations = 10;

	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");
	HSTMT hstmt = SQL_NULL_HSTMT;
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
	EXEC_SQL(hstmt, "CREATE TABLE streamed AS SELECT i FROM range(" + std::to_string(row_count) + ") t(i)");
	EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_AUTOCOMMIT)", nullptr, SQLSetConnectAttr, dbc, SQL_ATTR_AUTOCOMMIT,
	                  (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);

	Failures failures;
	std::atomic<bool> done {false};
	std::atomic<int64_t> transactions {0};
	std::vector<std::thread> threads;

	// the cursors are preserved over the end of a transaction, and over a change of the commit mode
	for (int r = 0; r < 2; r++) {
		threads.emplace_back([&failures, dbc, reader_iterations, row_count]() {
			HSTMT reader = SQL_NULL_HSTMT;
			SQLAllocHandle(SQL_HANDLE_STMT, dbc, &reader);
			for (int iteration = 0; iteration < reader_iterations; iteration++) {
				if (!Exec(failures, reader, "SELECT i FROM streamed ORDER BY i")) {
					break;
				}
				auto fetched = FetchNumbers(failures, reader, 0, -1, 1);
				if (fetched < 0) {
					break;
				}
				if (fetched != row_count) {
					failures.Add("The reader fetched " + std::to_string(fetched) + " rows");
				}
				SQLFreeStmt(reader, SQL_CLOSE);
			}
			SQLFreeHandle(SQL_HANDLE_STMT, reader);
		});
	}
	std::thread transaction_thread([&failures, &done, &transactions, dbc]() {
		while (!done) {
			auto count = transactions++;
			SQLRETURN ret;
			switch (count % 4) {
			case 0:
				ret = SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_COMMIT);
				break;
			case 1:
				ret = SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_ROLLBACK);
				break;
			case 2:
				ret = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_ON, SQL_IS_UINTEGER);
				break;
			default:
				ret = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);
				break;
			}
			if (!SQL_SUCCEEDED(ret)) {
				failures.AddDiagnostic("Transaction call " + std::to_string(count % 4), SQL_HANDLE_DBC, dbc);
				break;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
	});
	JoinAll(threads);
	done = true;
	transaction_thread.join();
	failures.Check();
	REQUIRE(transactions.load() > 0);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test allocating and freeing statements while another thread streams", "[odbc][stream][concurrency]") {
	const int64_t row_count = 100000;

	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");

	Failures failures;
	std::atomic<bool> done {false};
	std::atomic<int64_t> statements {0};
	std::vector<std::thread> threads;
	for (int t = 0; t < 3; t++) {
		threads.emplace_back([&failures, &done, &statements, dbc, t]() {
			while (!done) {
				HSTMT hstmt = SQL_NULL_HSTMT;
				if (!SQL_SUCCEEDED(SQLAllocHandle(SQL_HANDLE_STMT, dbc, &hstmt))) {
					failures.Add("SQLAllocHandle (HSTMT) failed");
					break;
				}
				auto count = statements++;
				bool ok = true;
				if (count % 3 == 0) {
					// freed in the middle of its own streamed result
					ok = Exec(failures, hstmt, "SELECT i FROM range(50000) t(i)") &&
					     FetchNumbers(failures, hstmt, 0, 100, 1) == 100;
				} else if (count % 3 == 1) {
					ok = FetchSingle(failures, hstmt, "SELECT " + std::to_string(t) + " + 40") == t + 40;
				}
				if (!SQL_SUCCEEDED(SQLFreeHandle(SQL_HANDLE_STMT, hstmt))) {
					failures.Add("SQLFreeHandle (HSTMT) failed");
					break;
				}
				if (!ok) {
					break;
				}
			}
		});
	}
	{
		HSTMT hstmt = SQL_NULL_HSTMT;
		EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
		for (int iteration = 0; iteration < 3; iteration++) {
			REQUIRE(Exec(failures, hstmt, "SELECT i FROM range(" + std::to_string(row_count) + ") t(i)"));
			REQUIRE(FetchNumbers(failures, hstmt, 0, -1, 1) == row_count);
			EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
		}
		EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	}
	done = true;
	JoinAll(threads);
	failures.Check();
	REQUIRE(statements.load() > 0);

	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test SQLCancel of a streamed result from another thread", "[odbc][stream][concurrency]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	Connect(env, dbc, "odbc_stream_results=true;");
	HSTMT hstmt1 = SQL_NULL_HSTMT;
	HSTMT hstmt2 = SQL_NULL_HSTMT;
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt1, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt1);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt2, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt2);

	// large enough not to end before it is canceled, and bounded should the cancel not work
	const std::string long_query = "SELECT i FROM range(400000000) t(i)";
	Failures failures;

	SECTION("The statement is canceled while it fetches") {
		std::atomic<bool> fetching {false};
		std::atomic<bool> done {false};
		std::atomic<int64_t> rows_fetched {0};
		SQLRETURN last_ret = SQL_SUCCESS;
		std::thread fetch_thread([&]() {
			if (!Exec(failures, hstmt1, long_query)) {
				done = true;
				return;
			}
			fetching = true;
			while ((last_ret = SQLFetch(hstmt1)) == SQL_SUCCESS) {
				rows_fetched++;
			}
			done = true;
		});
		while (!fetching && !done) {
			std::this_thread::yield();
		}
		// the query is interrupted when the statement is reading a chunk of the stream, and ends with the next chunk
		// it reads otherwise
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		SQLCancel(hstmt1);
		fetch_thread.join();
		failures.Check();
		REQUIRE(last_ret == SQL_ERROR);
		REQUIRE(rows_fetched.load() < 400000000);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt1, SQL_HANDLE_STMT);
		REQUIRE(state == "HY008");
		// the error is reported again
		REQUIRE(SQLFetch(hstmt1) == SQL_ERROR);
	}

	SECTION("The statement is canceled over and over while it executes and fetches") {
		// every result ends with the cancel or with its last row, whenever the cancel comes
		std::atomic<bool> done {false};
		std::atomic<int> canceled_results {0};
		std::atomic<int> complete_results {0};
		std::thread fetch_thread([&]() {
			for (int iteration = 0; iteration < 200; iteration++) {
				SQLRETURN ret = SQLExecDirect(hstmt1, ConvertToSQLCHAR("SELECT i FROM range(20000) t(i)"), SQL_NTS);
				int64_t rows = 0;
				SQLBIGINT value = -1;
				bool in_order = true;
				if (SQL_SUCCEEDED(ret)) {
					while ((ret = SQLFetch(hstmt1)) == SQL_SUCCESS) {
						SQLGetData(hstmt1, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
						in_order = in_order && value == rows;
						rows++;
					}
				}
				if (!in_order) {
					failures.Add("The rows of a canceled result are out of order");
				}
				if (ret == SQL_NO_DATA && rows == 20000) {
					complete_results++;
				} else if (ret == SQL_ERROR) {
					SQLCHAR state[6] = {0};
					SQLCHAR text[1024] = {0};
					SQLINTEGER native = 0;
					SQLSMALLINT length = 0;
					SQLGetDiagRec(SQL_HANDLE_STMT, hstmt1, 1, state, &native, text, sizeof(text), &length);
					if (std::string(reinterpret_cast<char *>(text)).find("nterrupt") == std::string::npos &&
					    std::string(reinterpret_cast<char *>(state)) != "HY008") {
						failures.Add("Unexpected error of a canceled result: " +
						             std::string(reinterpret_cast<char *>(text)));
					}
					canceled_results++;
				} else {
					failures.Add("A result ended after " + std::to_string(rows) + " rows with " + std::to_string(ret));
				}
				SQLFreeStmt(hstmt1, SQL_CLOSE);
			}
			done = true;
		});
		while (!done) {
			SQLCancel(hstmt1);
			std::this_thread::sleep_for(std::chrono::microseconds(200));
		}
		fetch_thread.join();
		failures.Check();
		REQUIRE(canceled_results.load() + complete_results.load() == 200);
	}

	SECTION("A statement is canceled while it reads the result of another one into memory") {
		REQUIRE(Exec(failures, hstmt1, long_query));
		REQUIRE(FetchNumbers(failures, hstmt1, 0, 10, 1) == 10);

		std::atomic<bool> done {false};
		SQLRETURN exec_ret = SQL_SUCCESS;
		std::string exec_state;
		std::thread exec_thread([&]() {
			// needs the connection: the rest of the streamed result is read into memory first
			exec_ret = SQLExecDirect(hstmt2, ConvertToSQLCHAR("SELECT 42"), SQL_NTS);
			if (exec_ret == SQL_ERROR) {
				SQLCHAR state[6] = {0};
				SQLCHAR text[1024] = {0};
				SQLINTEGER native = 0;
				SQLSMALLINT length = 0;
				SQLGetDiagRec(SQL_HANDLE_STMT, hstmt2, 1, state, &native, text, sizeof(text), &length);
				exec_state = reinterpret_cast<char *>(state);
			}
			done = true;
		});
		// a cancel that comes before the statement is executed is not for it: repeated until it ends
		while (!done) {
			SQLCancel(hstmt2);
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		exec_thread.join();
		REQUIRE(exec_ret == SQL_ERROR);
		REQUIRE(exec_state == "HY008");

		// the result that was read is the one of another statement: it is not ended by the cancel, its rows are
		// fetched in order, the ones that were read into memory and then the ones still streamed
		REQUIRE(FetchNumbers(failures, hstmt1, 10, 3000000, 1) == 3000000);
		failures.Check();
	}

	SECTION("The statement that streams is canceled while another one reads its result into memory") {
		REQUIRE(Exec(failures, hstmt1, long_query));
		REQUIRE(FetchNumbers(failures, hstmt1, 0, 10, 1) == 10);

		SQLBIGINT other_value = -1;
		SQLRETURN exec_ret = SQL_ERROR;
		std::thread exec_thread([&]() {
			exec_ret = SQLExecDirect(hstmt2, ConvertToSQLCHAR("SELECT 42"), SQL_NTS);
			if (SQL_SUCCEEDED(exec_ret) && SQL_SUCCEEDED(SQLFetch(hstmt2))) {
				SQLGetData(hstmt2, 1, SQL_C_SBIGINT, &other_value, sizeof(other_value), nullptr);
			}
		});
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		SQLCancel(hstmt1);
		exec_thread.join();
		// the connection is free for the other statement once the result is abandoned
		REQUIRE(exec_ret == SQL_SUCCESS);
		REQUIRE(other_value == 42);

		// the rows that were read before the cancel are fetched, the result ends with the error after them
		SQLRETURN ret;
		int64_t expected = 10;
		bool all_match = true;
		SQLBIGINT value = -1;
		while ((ret = SQLFetch(hstmt1)) == SQL_SUCCESS) {
			SQLGetData(hstmt1, 1, SQL_C_SBIGINT, &value, sizeof(value), nullptr);
			all_match = all_match && value == expected;
			expected++;
		}
		REQUIRE(all_match);
		REQUIRE(ret == SQL_ERROR);
		REQUIRE(expected < 400000000);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt1, SQL_HANDLE_STMT);
		REQUIRE(state == "HY008");
	}

	// the connection and its statements are usable after
	SQLFreeStmt(hstmt1, SQL_CLOSE);
	SQLFreeStmt(hstmt2, SQL_CLOSE);
	REQUIRE(FetchSingle(failures, hstmt1, "SELECT 43") == 43);
	REQUIRE(FetchSingle(failures, hstmt2, "SELECT 44") == 44);
	REQUIRE(Exec(failures, hstmt1, "SELECT i FROM range(10000) t(i)"));
	REQUIRE(FetchNumbers(failures, hstmt1, 0, -1, 1) == 10000);
	failures.Check();

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt1, SQLFreeHandle, SQL_HANDLE_STMT, hstmt1);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt2, SQLFreeHandle, SQL_HANDLE_STMT, hstmt2);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test streaming on connections that share a database", "[odbc][stream][concurrency]") {
	TempDirectory tmpdir;
	const std::string conn_str = "Database=" + tmpdir.path + "/stream_shared.db;odbc_stream_results=true;";
	const size_t reader_count = 4;
	const int reader_iterations = 6;
	const int64_t row_count = 50000;

	SQLHANDLE env;
	SQLHANDLE dbc;
	DRIVER_CONNECT_TO_DATABASE(env, dbc, conn_str);
	HSTMT hstmt = SQL_NULL_HSTMT;
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
	EXEC_SQL(hstmt, "CREATE TABLE streamed AS SELECT i FROM range(" + std::to_string(row_count) + ") t(i)");

	Failures failures;
	std::atomic<bool> done {false};
	std::atomic<int64_t> rows_written {0};
	std::vector<std::thread> threads;
	for (size_t r = 0; r < reader_count; r++) {
		threads.emplace_back([&failures, &conn_str, r, reader_iterations, row_count]() {
			SQLHANDLE reader_env = nullptr;
			SQLHANDLE reader_dbc = nullptr;
			SQLAllocHandle(SQL_HANDLE_ENV, nullptr, &reader_env);
			SQLSetEnvAttr(reader_env, SQL_ATTR_ODBC_VERSION, ConvertToSQLPOINTER(SQL_OV_ODBC3), 0);
			SQLAllocHandle(SQL_HANDLE_DBC, reader_env, &reader_dbc);
			if (!SQL_SUCCEEDED(SQLDriverConnect(reader_dbc, nullptr, ConvertToSQLCHAR(conn_str), SQL_NTS, nullptr, 0,
			                                    nullptr, SQL_DRIVER_COMPLETE))) {
				failures.AddDiagnostic("SQLDriverConnect", SQL_HANDLE_DBC, reader_dbc);
				return;
			}
			if (r % 2 == 1) {
				SQLSetConnectAttr(reader_dbc, SQL_ATTR_AUTOCOMMIT, (SQLPOINTER)SQL_AUTOCOMMIT_OFF, SQL_IS_UINTEGER);
			}
			HSTMT reader = SQL_NULL_HSTMT;
			SQLAllocHandle(SQL_HANDLE_STMT, reader_dbc, &reader);
			for (int iteration = 0; iteration < reader_iterations; iteration++) {
				if (!Exec(failures, reader,
				          "SELECT i FROM streamed WHERE i < " + std::to_string(row_count) + " ORDER BY i")) {
					break;
				}
				auto fetched = iteration % 2 == 0 ? FetchNumbers(failures, reader, 0, -1, 1)
				                                  : FetchNumbersInBlocks(failures, reader, 1000, 1);
				if (fetched < 0) {
					break;
				}
				if (fetched != row_count) {
					failures.Add("The reader fetched " + std::to_string(fetched) + " rows");
				}
				SQLFreeStmt(reader, SQL_CLOSE);
				if (r % 2 == 1) {
					SQLEndTran(SQL_HANDLE_DBC, reader_dbc, SQL_COMMIT);
				}
			}
			SQLFreeHandle(SQL_HANDLE_STMT, reader);
			SQLDisconnect(reader_dbc);
			SQLFreeHandle(SQL_HANDLE_DBC, reader_dbc);
			SQLFreeHandle(SQL_HANDLE_ENV, reader_env);
		});
	}
	std::thread writer_thread([&failures, &done, &rows_written, hstmt, row_count]() {
		int64_t next = row_count;
		while (!done) {
			if (!Exec(failures, hstmt, "INSERT INTO streamed VALUES (" + std::to_string(next++) + ")")) {
				break;
			}
			rows_written++;
		}
	});
	JoinAll(threads);
	done = true;
	writer_thread.join();
	failures.Check();
	REQUIRE(FetchSingle(failures, hstmt, "SELECT count(*) FROM streamed") == row_count + rows_written.load());
	failures.Check();

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}
