#include "odbc_test_common.h"

#include "widechar.hpp"

#include <sqlext.h>

#ifndef SQL_ATTR_ANSI_APP
#define SQL_ATTR_ANSI_APP 115
#endif
#ifndef SQL_AA_TRUE
#define SQL_AA_TRUE 1L
#endif
#ifndef SQL_AA_FALSE
#define SQL_AA_FALSE 0L
#endif

using namespace odbc_test;

// 'Regularização' with c-cedilla (U+00E7) and a-tilde (U+00E3)
static const std::string TEXT_QUERY = "SELECT 'Regulariza' || chr(231) || chr(227) || 'o'";
static const std::string TEXT_UTF8 = "Regulariza\xc3\xa7\xc3\xa3o";

// When the Driver Manager tells the driver that the application uses the ANSI API
enum class AnsiApp { NOT_SET, BEFORE_CONNECT, AFTER_CONNECT };

static void SetAnsiApp(SQLHANDLE dbc, bool ansi_app) {
	EXECUTE_AND_CHECK("SQLSetConnectAttr (SQL_ATTR_ANSI_APP)", nullptr, SQLSetConnectAttr, dbc, SQL_ATTR_ANSI_APP,
	                  ConvertToSQLPOINTER(static_cast<uint64_t>(ansi_app ? SQL_AA_TRUE : SQL_AA_FALSE)), 0);
}

static void AllocHandles(SQLHANDLE &env, SQLHANDLE &dbc) {
	SQLRETURN ret = SQLAllocHandle(SQL_HANDLE_ENV, nullptr, &env);
	REQUIRE(ret == SQL_SUCCESS);
	EXECUTE_AND_CHECK("SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)", nullptr, SQLSetEnvAttr, env, SQL_ATTR_ODBC_VERSION,
	                  ConvertToSQLPOINTER(SQL_OV_ODBC3), 0);
	EXECUTE_AND_CHECK("SQLAllocHandle (DBC)", nullptr, SQLAllocHandle, SQL_HANDLE_DBC, env, &dbc);
}

static void Connect(SQLHANDLE &env, SQLHANDLE &dbc, const std::string &options, AnsiApp ansi_app = AnsiApp::NOT_SET) {
	AllocHandles(env, dbc);
	if (ansi_app == AnsiApp::BEFORE_CONNECT) {
		SetAnsiApp(dbc, true);
	}
	std::string conn_str = "DSN=duckdbmemory;" + options;
	EXECUTE_AND_CHECK("SQLDriverConnect", nullptr, SQLDriverConnect, dbc, nullptr, ConvertToSQLCHAR(conn_str.c_str()),
	                  SQL_NTS, nullptr, 0, nullptr, SQL_DRIVER_COMPLETE);
	if (ansi_app == AnsiApp::AFTER_CONNECT) {
		SetAnsiApp(dbc, true);
	}
}

static void ConnectFails(const std::string &options, const std::string &expected_message) {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;
	AllocHandles(env, dbc);

	std::string conn_str = "DSN=duckdbmemory;" + options;
	SQLRETURN ret = SQLDriverConnect(dbc, nullptr, ConvertToSQLCHAR(conn_str.c_str()), SQL_NTS, nullptr, 0, nullptr,
	                                 SQL_DRIVER_COMPLETE);
	REQUIRE(ret == SQL_ERROR);

	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, dbc, SQL_HANDLE_DBC);
	REQUIRE(state == "HY024");
	REQUIRE(duckdb_odbc::StringUtil::Contains(message, "ansi_codepage"));
	REQUIRE(duckdb_odbc::StringUtil::Contains(message, expected_message));

	EXECUTE_AND_CHECK("SQLFreeHandle(SQL_HANDLE_DBC)", nullptr, SQLFreeHandle, SQL_HANDLE_DBC, dbc);
	EXECUTE_AND_CHECK("SQLFreeHandle(SQL_HANDLE_ENV)", nullptr, SQLFreeHandle, SQL_HANDLE_ENV, env);
}

// Runs the query and fetches its only value with SQLGetData as SQL_C_CHAR
static std::string FetchChar(SQLHANDLE dbc, const std::string &query) {
	HSTMT hstmt = SQL_NULL_HSTMT;
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query.c_str()), SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);

	char buf[256];
	SQLLEN len = 0;
	EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_CHAR, buf, sizeof(buf), &len);
	REQUIRE(len >= 0);
	REQUIRE(static_cast<size_t>(len) < sizeof(buf));
	REQUIRE(std::strlen(buf) == static_cast<size_t>(len));

	EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	return std::string(buf, static_cast<size_t>(len));
}

// The text in the code page of the narrow character data of the process
static std::string TextInSystemCodePage() {
#ifdef _WIN32
	if (GetACP() == CP_UTF8) {
		return TEXT_UTF8;
	}
	const wchar_t text_utf16[] = L"Regulariza\x00e7\x00e3o";
	char buf[64];
	int len = WideCharToMultiByte(CP_ACP, 0, text_utf16, -1, buf, sizeof(buf), nullptr, nullptr);
	REQUIRE(len > 0);
	return std::string(buf);
#else  // !_WIN32
	return TEXT_UTF8;
#endif // _WIN32
}

TEST_CASE("Test SQL_C_CHAR data is UTF-8 unless the application is ANSI", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;

	for (std::string options : {"", "ansi_codepage=auto", "ansi_codepage=AUTO", "ansi_codepage="}) {
		Connect(env, dbc, options);
		REQUIRE(FetchChar(dbc, TEXT_QUERY) == TEXT_UTF8);
		DISCONNECT_FROM_DATABASE(env, dbc);
	}
}

TEST_CASE("Test SQL_C_CHAR data of an ANSI application is in the system code page", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;

	for (auto ansi_app : {AnsiApp::BEFORE_CONNECT, AnsiApp::AFTER_CONNECT}) {
		Connect(env, dbc, "", ansi_app);
		REQUIRE(FetchChar(dbc, TEXT_QUERY) == TextInSystemCodePage());
		// ASCII is the same in any code page
		REQUIRE(FetchChar(dbc, "SELECT 'abc'") == "abc");
		REQUIRE(FetchChar(dbc, "SELECT 42") == "42");

		// The application is not ANSI anymore
		SetAnsiApp(dbc, false);
		REQUIRE(FetchChar(dbc, TEXT_QUERY) == TEXT_UTF8);
		DISCONNECT_FROM_DATABASE(env, dbc);
	}
}

TEST_CASE("Test ansi_codepage option forces UTF-8", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;

	for (std::string options : {"ansi_codepage=utf8", "ansi_codepage=UTF-8", "ansi_codepage=65001"}) {
		for (auto ansi_app : {AnsiApp::NOT_SET, AnsiApp::BEFORE_CONNECT, AnsiApp::AFTER_CONNECT}) {
			Connect(env, dbc, options, ansi_app);
			REQUIRE(FetchChar(dbc, TEXT_QUERY) == TEXT_UTF8);
			DISCONNECT_FROM_DATABASE(env, dbc);
		}
	}
}

TEST_CASE("Test ansi_codepage option forces the system code page", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;

	for (auto ansi_app : {AnsiApp::NOT_SET, AnsiApp::BEFORE_CONNECT}) {
		Connect(env, dbc, "ansi_codepage=system", ansi_app);
		REQUIRE(FetchChar(dbc, TEXT_QUERY) == TextInSystemCodePage());
		DISCONNECT_FROM_DATABASE(env, dbc);
	}
}

TEST_CASE("Test ansi_codepage option invalid values", "[odbc][codepage]") {
	ConnectFails("ansi_codepage=latin1", "Invalid value 'latin1'");
	ConnectFails("ansi_codepage=-1252", "Invalid value '-1252'");
	ConnectFails("ansi_codepage=125200", "Invalid value '125200'");
	ConnectFails("ansi_codepage=64999", "The code page 64999 ");
	// EBCDIC: ASCII characters are not left as is
	ConnectFails("ansi_codepage=37", "The code page 37 ");
#ifndef _WIN32
	ConnectFails("ansi_codepage=1252", "on Windows only");
#endif // !_WIN32
}

#ifdef _WIN32

static const std::string TEXT_CP1252 = "Regulariza\xe7\xe3o";

TEST_CASE("Test ansi_codepage option forces a code page for the results", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;
	HSTMT hstmt = SQL_NULL_HSTMT;

	// The code page is used whether the application is ANSI or not
	for (auto ansi_app : {AnsiApp::NOT_SET, AnsiApp::BEFORE_CONNECT}) {
		Connect(env, dbc, "ansi_codepage=1252", ansi_app);

		// SQLGetData
		REQUIRE(FetchChar(dbc, TEXT_QUERY) == TEXT_CP1252);
		REQUIRE(FetchChar(dbc, "SELECT 'abc'") == "abc");
		REQUIRE(FetchChar(dbc, "SELECT 42") == "42");
		// Characters that the code page does not have: a CJK one and an emoji, which is replaced once for each of the
		// two UTF-16 code units it takes
		REQUIRE(FetchChar(dbc, "SELECT 'a' || chr(20013) || 'b' || chr(129414) || 'c'") == "a?b??c");
		// Nor are they replaced with a similar character: a fullwidth apostrophe, and a with macron
		REQUIRE(FetchChar(dbc, "SELECT 'a' || chr(65287) || 'b' || chr(257) || 'c'") == "a?b?c");
		// The euro sign is a single byte in this code page
		REQUIRE(FetchChar(dbc, "SELECT chr(8364)") == "\x80");

		EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

		// SQLBindCol
		char buf[256];
		SQLLEN len = 0;
		EXECUTE_AND_CHECK("SQLBindCol", hstmt, SQLBindCol, hstmt, 1, SQL_C_CHAR, buf, sizeof(buf), &len);
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(TEXT_QUERY.c_str()), SQL_NTS);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(len == static_cast<SQLLEN>(TEXT_CP1252.length()));
		REQUIRE(std::string(buf) == TEXT_CP1252);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

		// SQLGetData in parts: the lengths are the ones of the converted data
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(TEXT_QUERY.c_str()), SQL_NTS);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		char part[12];
		SQLRETURN ret = SQLGetData(hstmt, 1, SQL_C_CHAR, part, sizeof(part), &len);
		REQUIRE(ret == SQL_SUCCESS_WITH_INFO);
		REQUIRE(len == static_cast<SQLLEN>(TEXT_CP1252.length()));
		REQUIRE(std::string(part) == TEXT_CP1252.substr(0, sizeof(part) - 1));
		ret = SQLGetData(hstmt, 1, SQL_C_CHAR, part, sizeof(part), &len);
		REQUIRE(ret == SQL_SUCCESS);
		REQUIRE(len == static_cast<SQLLEN>(TEXT_CP1252.length() - (sizeof(part) - 1)));
		REQUIRE(std::string(part) == TEXT_CP1252.substr(sizeof(part) - 1));
		ret = SQLGetData(hstmt, 1, SQL_C_CHAR, part, sizeof(part), &len);
		REQUIRE(ret == SQL_NO_DATA);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

		// SQL_C_WCHAR data is not affected
		EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(TEXT_QUERY.c_str()), SQL_NTS);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		DATA_CHECK_WIDE(hstmt, 1, TEXT_UTF8);

		EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
		EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
		DISCONNECT_FROM_DATABASE(env, dbc);
	}
}

TEST_CASE("Test ansi_codepage option forces a code page for the parameters", "[odbc][codepage]") {
	SQLHANDLE env = nullptr;
	SQLHANDLE dbc = nullptr;
	HSTMT hstmt = SQL_NULL_HSTMT;

	Connect(env, dbc, "ansi_codepage=1252");
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	EXECUTE_AND_CHECK("SQLPrepare", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::VARCHAR, ?::VARCHAR = 'Regulariza' || chr(231) || chr(227) || 'o'"),
	                  SQL_NTS);
	std::string param = TEXT_CP1252;
	SQLLEN ind = SQL_NTS;
	for (SQLUSMALLINT param_num = 1; param_num <= 2; param_num++) {
		EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, param_num, SQL_PARAM_INPUT, SQL_C_CHAR,
		                  SQL_VARCHAR, param.length(), 0, &param[0], param.length() + 1, &ind);
	}
	EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);

	// The parameter is stored in UTF-8
	DATA_CHECK_WIDE(hstmt, 1, TEXT_UTF8);
	DATA_CHECK_WIDE(hstmt, 2, "true");
	// And it is returned in the code page
	char buf[256];
	SQLLEN len = 0;
	EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_CHAR, buf, sizeof(buf), &len);
	REQUIRE(len == static_cast<SQLLEN>(TEXT_CP1252.length()));
	REQUIRE(std::string(buf) == TEXT_CP1252);

	EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

#endif // _WIN32
