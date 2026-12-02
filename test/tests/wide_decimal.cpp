#include "odbc_test_common.h"

#include <vector>

using namespace odbc_test;

// DECIMAL types wider than 38 digits: the engine stores them as a BIGNUM instead of a fixed-size integer, and binds
// them by default (the sum of two DECIMAL(38,2) is a DECIMAL(39,2)). The widths below cross the boundaries that
// matter to the driver: just past the 128-bit tier, the 256-bit range, the last width that fits a byte, and one
// that does not.

namespace {

struct WideType {
	uint32_t width;
	uint32_t scale;
};

const WideType WIDE_TYPES[] = {{39, 2}, {76, 10}, {255, 0}, {300, 150}};

std::string TypeName(const WideType &type) {
	return "DECIMAL(" + std::to_string(type.width) + "," + std::to_string(type.scale) + ")";
}

// A value that uses every digit of the type, e.g. 1234567.89 for DECIMAL(9,2)
std::string FullWidthValue(const WideType &type, bool negative) {
	std::string result = negative ? "-" : "";
	for (uint32_t i = 0; i < type.width; i++) {
		if (i == type.width - type.scale) {
			result += i == 0 ? "0." : ".";
		}
		result += static_cast<char>('1' + i % 9);
	}
	return result;
}

std::string FetchChar(HSTMT &hstmt, SQLUSMALLINT col) {
	std::vector<SQLCHAR> content(1024);
	SQLLEN content_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_CHAR)", hstmt, SQLGetData, hstmt, col, SQL_C_CHAR, content.data(),
	                  static_cast<SQLLEN>(content.size()), &content_len);
	if (content_len == SQL_NULL_DATA) {
		return "NULL";
	}
	REQUIRE(content_len == static_cast<SQLLEN>(strlen(reinterpret_cast<char *>(content.data()))));
	return ConvertToString(content.data());
}

std::string FetchWChar(HSTMT &hstmt, SQLUSMALLINT col) {
	std::vector<SQLWCHAR> content(1024);
	SQLLEN content_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_WCHAR)", hstmt, SQLGetData, hstmt, col, SQL_C_WCHAR, content.data(),
	                  static_cast<SQLLEN>(content.size() * sizeof(SQLWCHAR)), &content_len);
	if (content_len == SQL_NULL_DATA) {
		return "NULL";
	}
	return ConvertToString(content.data());
}

// Every SQLSTATE in the diagnostic records of the statement
std::vector<std::string> DiagnosticStates(HSTMT &hstmt) {
	std::vector<std::string> states;
	for (SQLSMALLINT rec_num = 1;; rec_num++) {
		SQLCHAR sqlstate[6];
		SQLINTEGER native_error;
		SQLCHAR message[512];
		SQLSMALLINT message_len;
		auto ret = SQLGetDiagRec(SQL_HANDLE_STMT, hstmt, rec_num, sqlstate, &native_error, message, sizeof(message),
		                         &message_len);
		if (!SQL_SUCCEEDED(ret)) {
			break;
		}
		states.push_back(ConvertToString(sqlstate));
	}
	return states;
}

bool HasState(HSTMT &hstmt, const std::string &state) {
	for (auto &entry : DiagnosticStates(hstmt)) {
		if (entry == state) {
			return true;
		}
	}
	return false;
}

void ExecDirect(HSTMT &hstmt, const std::string &query) {
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query), SQL_NTS);
}

void CloseCursor(HSTMT &hstmt) {
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
}

// The unscaled value of a SQL_NUMERIC_STRUCT as decimal digits, with the sign
std::string NumericToString(const SQL_NUMERIC_STRUCT &numeric) {
	unsigned char val[SQL_MAX_NUMERIC_LEN];
	memcpy(val, numeric.val, SQL_MAX_NUMERIC_LEN);
	std::string digits;
	while (true) {
		// divide the little-endian magnitude by 10
		unsigned int remainder = 0;
		bool nonzero = false;
		for (int i = SQL_MAX_NUMERIC_LEN - 1; i >= 0; i--) {
			unsigned int cur = (remainder << 8) | val[i];
			val[i] = static_cast<unsigned char>(cur / 10);
			remainder = cur % 10;
			nonzero = nonzero || val[i] != 0;
		}
		digits.insert(digits.begin(), static_cast<char>('0' + remainder));
		if (!nonzero) {
			break;
		}
	}
	return (numeric.sign == 0 ? "-" : "") + digits;
}

} // namespace

TEST_CASE("Test wide DECIMAL column metadata", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	std::string query = "SELECT ";
	for (auto &type : WIDE_TYPES) {
		query += "NULL::" + TypeName(type) + " AS d" + std::to_string(type.width) + ", ";
	}
	// decimal arithmetic widens past 38 digits by default
	query += "999999999999999999999999999999999999.99::DECIMAL(38,2) + 1::DECIMAL(38,2) AS s";
	ExecDirect(hstmt, query);

	SQLSMALLINT num_cols;
	EXECUTE_AND_CHECK("SQLNumResultCols", hstmt, SQLNumResultCols, hstmt, &num_cols);
	REQUIRE(num_cols == 5);

	std::vector<WideType> expected(std::begin(WIDE_TYPES), std::end(WIDE_TYPES));
	expected.push_back({39, 2});
	for (SQLUSMALLINT col = 1; col <= expected.size(); col++) {
		auto &type = expected[col - 1];

		SQLCHAR col_name[64];
		SQLSMALLINT col_name_len;
		SQLSMALLINT col_type;
		SQLULEN col_size;
		SQLSMALLINT col_decimal_digits;
		SQLSMALLINT col_nullable;
		EXECUTE_AND_CHECK("SQLDescribeCol", hstmt, SQLDescribeCol, hstmt, col, col_name, sizeof(col_name),
		                  &col_name_len, &col_type, &col_size, &col_decimal_digits, &col_nullable);
		REQUIRE(col_type == SQL_DECIMAL);
		REQUIRE(col_size == type.width);
		REQUIRE(col_decimal_digits == static_cast<SQLSMALLINT>(type.scale));

		SQLLEN attr;
		EXECUTE_AND_CHECK("SQLColAttribute (TYPE)", hstmt, SQLColAttribute, hstmt, col, SQL_DESC_TYPE, nullptr, 0,
		                  nullptr, &attr);
		REQUIRE(attr == SQL_DECIMAL);
		EXECUTE_AND_CHECK("SQLColAttribute (PRECISION)", hstmt, SQLColAttribute, hstmt, col, SQL_DESC_PRECISION,
		                  nullptr, 0, nullptr, &attr);
		REQUIRE(attr == static_cast<SQLLEN>(type.width));
		EXECUTE_AND_CHECK("SQLColAttribute (SCALE)", hstmt, SQLColAttribute, hstmt, col, SQL_DESC_SCALE, nullptr, 0,
		                  nullptr, &attr);
		REQUIRE(attr == static_cast<SQLLEN>(type.scale));
		// the digits, a sign and a decimal point
		EXECUTE_AND_CHECK("SQLColAttribute (DISPLAY_SIZE)", hstmt, SQLColAttribute, hstmt, col, SQL_DESC_DISPLAY_SIZE,
		                  nullptr, 0, nullptr, &attr);
		REQUIRE(attr == static_cast<SQLLEN>(type.width + 2));

		// the type name is the storage of the digits, which is not the 128-bit integer of the widest narrow tier
		SQLCHAR type_name[64];
		SQLSMALLINT type_name_len;
		EXECUTE_AND_CHECK("SQLColAttribute (TYPE_NAME)", hstmt, SQLColAttribute, hstmt, col, SQL_DESC_TYPE_NAME,
		                  type_name, sizeof(type_name), &type_name_len, nullptr);
		REQUIRE(ConvertToString(type_name) == "BIGNUM");
	}
	CloseCursor(hstmt);

	// the narrow tiers are unchanged
	ExecDirect(hstmt, "SELECT 1::DECIMAL(38,2)");
	SQLCHAR type_name[64];
	SQLSMALLINT type_name_len;
	EXECUTE_AND_CHECK("SQLColAttribute (TYPE_NAME)", hstmt, SQLColAttribute, hstmt, 1, SQL_DESC_TYPE_NAME, type_name,
	                  sizeof(type_name), &type_name_len, nullptr);
	REQUIRE(ConvertToString(type_name) == "INT128");
	CloseCursor(hstmt);

	// a table column, through SQLColumns
	ExecDirect(hstmt, "CREATE OR REPLACE TABLE wide_decimal_meta (d DECIMAL(300,150))");
	EXECUTE_AND_CHECK("SQLColumns", hstmt, SQLColumns, hstmt, nullptr, 0, nullptr, 0,
	                  ConvertToSQLCHAR("wide_decimal_meta"), SQL_NTS, nullptr, 0);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 4) == "d");
	REQUIRE(FetchChar(hstmt, 5) == std::to_string(SQL_NUMERIC));
	REQUIRE(FetchChar(hstmt, 7) == "300");
	REQUIRE(FetchChar(hstmt, 9) == "150");
	CloseCursor(hstmt);
	ExecDirect(hstmt, "DROP TABLE wide_decimal_meta");

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test fetching wide DECIMAL as characters", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	for (auto &type : WIDE_TYPES) {
		for (auto negative : {false, true}) {
			auto value = FullWidthValue(type, negative);
			ExecDirect(hstmt, "SELECT '" + value + "'::" + TypeName(type) + ", NULL::" + TypeName(type));
			EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
			REQUIRE(FetchChar(hstmt, 1) == value);
			REQUIRE(FetchChar(hstmt, 2) == "NULL");
			CloseCursor(hstmt);

			ExecDirect(hstmt, "SELECT '" + value + "'::" + TypeName(type) + ", NULL::" + TypeName(type));
			EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
			REQUIRE(FetchWChar(hstmt, 1) == value);
			REQUIRE(FetchWChar(hstmt, 2) == "NULL");
			CloseCursor(hstmt);
		}
	}

	// the result of arithmetic that no longer fits 38 digits
	ExecDirect(hstmt, "SELECT 999999999999999999999999999999999999.99::DECIMAL(38,2) + 0.01::DECIMAL(38,2)");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "1000000000000000000000000000000000000.00");
	CloseCursor(hstmt);

	// bound columns
	WideType type {300, 150};
	auto value = FullWidthValue(type, true);
	ExecDirect(hstmt, "SELECT '" + value + "'::" + TypeName(type));
	std::vector<SQLCHAR> content(1024);
	SQLLEN content_len = 0;
	EXECUTE_AND_CHECK("SQLBindCol", hstmt, SQLBindCol, hstmt, 1, SQL_C_CHAR, content.data(),
	                  static_cast<SQLLEN>(content.size()), &content_len);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(content_len == static_cast<SQLLEN>(value.size()));
	REQUIRE(ConvertToString(content.data()) == value);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
	CloseCursor(hstmt);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

// Fetches a value of the type as SQL_C_NUMERIC; the value fits the 38 digits of SQL_NUMERIC_STRUCT
static void CheckNumericFits(HSTMT &hstmt, const std::string &value, const WideType &type,
                             const std::string &expected_unscaled, int expected_scale) {
	ExecDirect(hstmt, "SELECT '" + value + "'::" + TypeName(type));
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQL_NUMERIC_STRUCT numeric;
	memset(&numeric, 0xAB, sizeof(numeric));
	SQLLEN numeric_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_NUMERIC)", hstmt, SQLGetData, hstmt, 1, SQL_C_NUMERIC, &numeric,
	                  sizeof(numeric), &numeric_len);
	REQUIRE(numeric_len == sizeof(SQL_NUMERIC_STRUCT));
	REQUIRE(NumericToString(numeric) == expected_unscaled);
	REQUIRE(static_cast<int>(numeric.scale) == expected_scale);
	REQUIRE(static_cast<int>(numeric.precision) == 38);
	CloseCursor(hstmt);
}

// Fetches a value of the type as SQL_C_NUMERIC; the value does not fit SQL_NUMERIC_STRUCT
static void CheckNumericOutOfRange(HSTMT &hstmt, const std::string &value, const WideType &type) {
	ExecDirect(hstmt, "SELECT '" + value + "'::" + TypeName(type));
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQL_NUMERIC_STRUCT numeric;
	memset(&numeric, 0, sizeof(numeric));
	SQLLEN numeric_len = 0;
	auto ret = SQLGetData(hstmt, 1, SQL_C_NUMERIC, &numeric, sizeof(numeric), &numeric_len);
	REQUIRE(ret == SQL_ERROR);
	std::string state;
	std::string message;
	ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
	REQUIRE(state == "22003");
	// the value is still there for a type that holds it (with the zeros that pad the fraction to the scale)
	REQUIRE(FetchChar(hstmt, 1).rfind(value, 0) == 0);
	CloseCursor(hstmt);
}

TEST_CASE("Test fetching wide DECIMAL as SQL_C_NUMERIC", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const std::string max38 = "99999999999999999999999999999999999999";

	// values that fit 38 digits at the scale of the column are returned at that scale
	CheckNumericFits(hstmt, "25.21", {39, 2}, "2521", 2);
	CheckNumericFits(hstmt, "-25.21", {39, 2}, "-2521", 2);
	CheckNumericFits(hstmt, "0", {39, 2}, "0", 2);
	CheckNumericFits(hstmt, "999999999999999999999999999999999999.99", {39, 2}, max38, 2);
	CheckNumericFits(hstmt, "-999999999999999999999999999999999999.99", {39, 2}, "-" + max38, 2);
	CheckNumericFits(hstmt, "1234567890.0123456789", {76, 10}, "12345678900123456789", 10);
	CheckNumericFits(hstmt, max38, {255, 0}, max38, 0);
	CheckNumericFits(hstmt, "-" + max38, {255, 0}, "-" + max38, 0);
	CheckNumericFits(hstmt, "12345678901234567890123456789012345678", {255, 0},
	                 "12345678901234567890123456789012345678", 0);
	// 39 digits at the scale of the column, 38 without the last zero of the fraction
	CheckNumericFits(hstmt, "1000000000000000000000000000000000000.00", {39, 2}, "1" + std::string(37, '0'), 1);
	CheckNumericFits(hstmt, "-1000000000000000000000000000000000000.00", {39, 2}, "-1" + std::string(37, '0'), 1);
	// a scale past 38 digits: trailing zeros of the fraction are dropped until the value fits, which keeps the value
	CheckNumericFits(hstmt, "1.5", {300, 150}, "15" + std::string(36, '0'), 37);
	CheckNumericFits(hstmt, "-12345.000001", {300, 150}, "-12345000001" + std::string(27, '0'), 33);
	CheckNumericFits(hstmt, "0", {300, 150}, "0", 38);
	CheckNumericFits(hstmt, "12345678901234567890123456789012345678", {300, 150},
	                 "12345678901234567890123456789012345678", 0);
	CheckNumericFits(hstmt, "0.00000000000000000000000000000000000001", {300, 150}, "1", 38);

	// values that need more than 38 digits are refused, never truncated
	CheckNumericOutOfRange(hstmt, "1234567890123456789012345678901234567.89", {39, 2});
	CheckNumericOutOfRange(hstmt, "1000000000000000000000000000000000000.01", {39, 2});
	CheckNumericOutOfRange(hstmt, "-1000000000000000000000000000000000000.01", {39, 2});
	CheckNumericOutOfRange(hstmt, "100000000000000000000000000000000000000", {255, 0});
	// 2^128 and 2^128 + 1, which wrap to 0 and 1 in 128 bits
	CheckNumericOutOfRange(hstmt, "340282366920938463463374607431768211456", {255, 0});
	CheckNumericOutOfRange(hstmt, "340282366920938463463374607431768211457", {255, 0});
	CheckNumericOutOfRange(hstmt, "0.000000000000000000000000000000000000001", {300, 150});
	CheckNumericOutOfRange(hstmt, "123456789012345678901234567890123456789", {300, 150});
	CheckNumericOutOfRange(hstmt, "1.000000000000000000000000000000000000001", {300, 150});
	for (auto &type : WIDE_TYPES) {
		CheckNumericOutOfRange(hstmt, FullWidthValue(type, false), type);
		CheckNumericOutOfRange(hstmt, FullWidthValue(type, true), type);
	}

	// NULL
	ExecDirect(hstmt, "SELECT NULL::DECIMAL(300,150)");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQL_NUMERIC_STRUCT numeric;
	SQLLEN numeric_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_NUMERIC)", hstmt, SQLGetData, hstmt, 1, SQL_C_NUMERIC, &numeric,
	                  sizeof(numeric), &numeric_len);
	REQUIRE(numeric_len == SQL_NULL_DATA);
	CloseCursor(hstmt);

	// a conversion the application asks for is the engine's cast
	ExecDirect(hstmt, "SELECT '1.5'::DECIMAL(300,150)");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQLDOUBLE double_val = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_DOUBLE)", hstmt, SQLGetData, hstmt, 1, SQL_C_DOUBLE, &double_val,
	                  sizeof(double_val), nullptr);
	REQUIRE(double_val == 1.5);
	CloseCursor(hstmt);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test binding parameters to wide DECIMAL", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// character parameters, declared as SQL_DECIMAL and as SQL_VARCHAR
	for (auto &type : WIDE_TYPES) {
		for (auto sql_type : {SQL_DECIMAL, SQL_NUMERIC, SQL_VARCHAR}) {
			for (auto negative : {false, true}) {
				auto value = FullWidthValue(type, negative);
				EXECUTE_AND_CHECK(
				    "SQLPrepare", hstmt, SQLPrepare, hstmt,
				    ConvertToSQLCHAR("SELECT ?::" + TypeName(type) + ", typeof(?::" + TypeName(type) + ")"), SQL_NTS);
				SQLLEN value_len = SQL_NTS;
				SQLLEN value_len2 = SQL_NTS;
				EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_CHAR,
				                  static_cast<SQLSMALLINT>(sql_type), type.width, static_cast<SQLSMALLINT>(type.scale),
				                  ConvertToSQLCHAR(value), static_cast<SQLLEN>(value.size() + 1), &value_len);
				EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 2, SQL_PARAM_INPUT, SQL_C_CHAR,
				                  static_cast<SQLSMALLINT>(sql_type), type.width, static_cast<SQLSMALLINT>(type.scale),
				                  ConvertToSQLCHAR(value), static_cast<SQLLEN>(value.size() + 1), &value_len2);
				EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);
				EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
				REQUIRE(FetchChar(hstmt, 1) == value);
				REQUIRE(FetchChar(hstmt, 2) == TypeName(type));
				CloseCursor(hstmt);
				EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
			}
		}
	}

	// wide character parameters into a table
	ExecDirect(hstmt, "CREATE OR REPLACE TABLE wide_decimal_params (id INTEGER, d DECIMAL(300,150))");
	WideType type {300, 150};
	auto value = FullWidthValue(type, true);
	std::vector<SQLWCHAR> wide_value;
	for (auto c : value) {
		wide_value.push_back(static_cast<SQLWCHAR>(c));
	}
	wide_value.push_back(0);
	EXECUTE_AND_CHECK("SQLPrepare", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("INSERT INTO wide_decimal_params VALUES (1, ?)"), SQL_NTS);
	SQLLEN wide_len = SQL_NTS;
	EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_WCHAR, SQL_DECIMAL,
	                  type.width, static_cast<SQLSMALLINT>(type.scale), wide_value.data(),
	                  static_cast<SQLLEN>(wide_value.size() * sizeof(SQLWCHAR)), &wide_len);
	EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	ExecDirect(hstmt, "SELECT d FROM wide_decimal_params");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == value);
	CloseCursor(hstmt);
	ExecDirect(hstmt, "DROP TABLE wide_decimal_params");

	// a SQL_NUMERIC_STRUCT parameter holds at most 38 digits, which a wide DECIMAL takes as they are
	SQL_NUMERIC_STRUCT numeric;
	memset(&numeric, 0, sizeof(numeric));
	numeric.sign = 0;
	numeric.precision = 38;
	numeric.scale = 2;
	// 12345678901234567890123456789012345678
	const unsigned char magnitude[] = {0x4E, 0xF3, 0x38, 0xDE, 0x50, 0x90, 0x49, 0xC4,
	                                   0x13, 0x33, 0x02, 0xF0, 0xF6, 0xB0, 0x49, 0x09};
	memcpy(numeric.val, magnitude, sizeof(magnitude));
	SQLLEN numeric_len = sizeof(numeric);
	EXECUTE_AND_CHECK("SQLPrepare", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::DECIMAL(76,10) * 1000000000000::DECIMAL(13,0)"), SQL_NTS);
	EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_NUMERIC,
	                  SQL_NUMERIC, 38, 2, &numeric, sizeof(numeric), &numeric_len);
	EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "-123456789012345678901234567890123456780000000000.0000000000");
	CloseCursor(hstmt);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);

	// a SQL_NUMERIC_STRUCT parameter declared wider than the 38 digits the struct holds is refused with a diagnostic,
	// also when the width does not fit the 16 bits of the descriptor field
	for (SQLULEN precision : {39, 76, 255, 300, 65537}) {
		EXECUTE_AND_CHECK("SQLPrepare", hstmt, SQLPrepare, hstmt, ConvertToSQLCHAR("SELECT ?::DECIMAL(300,2)"),
		                  SQL_NTS);
		EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_NUMERIC,
		                  SQL_NUMERIC, precision, 2, &numeric, sizeof(numeric), &numeric_len);
		auto ret = SQLExecute(hstmt);
		REQUIRE(ret == SQL_ERROR);
		REQUIRE(HasState(hstmt, "HY104"));
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test wide DECIMAL metadata that does not fit the ODBC fields", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const std::string max_smallint = std::to_string(std::numeric_limits<SQLSMALLINT>::max());
	const std::string max_integer = std::to_string(std::numeric_limits<SQLINTEGER>::max());

	struct OversizedType {
		// the limit of the session, empty for the default
		std::string max_decimal_width;
		std::string type;
		std::string column_size;
		SQLLEN precision;
		SQLLEN scale;
	};
	const OversizedType types[] = {
	    // a scale that does not fit the SQLSMALLINT of DECIMAL_DIGITS
	    {"", "DECIMAL(100000,40000)", "100000", 100000, 40000},
	    // a width that does not fit the SQLINTEGER of COLUMN_SIZE either
	    {"4000000000", "DECIMAL(3000000000,2500000000)", max_integer, 3000000000LL, 2500000000LL}};

	for (auto &type : types) {
		if (!type.max_decimal_width.empty()) {
			ExecDirect(hstmt, "SET max_decimal_width = " + type.max_decimal_width);
		}
		ExecDirect(hstmt, "CREATE OR REPLACE TABLE wide_decimal_oversized (d " + type.type + ", n DECIMAL(10,2))");

		// the values that do not fit are reported as the largest value of the field, the rows are still returned
		EXECUTE_AND_CHECK("SQLColumns", hstmt, SQLColumns, hstmt, nullptr, 0, nullptr, 0,
		                  ConvertToSQLCHAR("wide_decimal_oversized"), SQL_NTS, nullptr, 0);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(FetchChar(hstmt, 4) == "d");
		REQUIRE(FetchChar(hstmt, 5) == std::to_string(SQL_NUMERIC));
		REQUIRE(FetchChar(hstmt, 7) == type.column_size);
		REQUIRE(FetchChar(hstmt, 9) == max_smallint);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(FetchChar(hstmt, 4) == "n");
		REQUIRE(FetchChar(hstmt, 7) == "10");
		REQUIRE(FetchChar(hstmt, 9) == "2");
		REQUIRE(SQLFetch(hstmt) == SQL_NO_DATA);
		CloseCursor(hstmt);

		ExecDirect(hstmt, "SELECT d FROM wide_decimal_oversized");
		SQLCHAR col_name[64];
		SQLSMALLINT col_name_len;
		SQLSMALLINT col_type;
		SQLULEN col_size;
		SQLSMALLINT col_decimal_digits;
		SQLSMALLINT col_nullable;
		EXECUTE_AND_CHECK("SQLDescribeCol", hstmt, SQLDescribeCol, hstmt, 1, col_name, sizeof(col_name), &col_name_len,
		                  &col_type, &col_size, &col_decimal_digits, &col_nullable);
		REQUIRE(col_type == SQL_DECIMAL);
		REQUIRE(std::to_string(col_size) == type.column_size);
		REQUIRE(col_decimal_digits == std::numeric_limits<SQLSMALLINT>::max());
		// the attributes are a SQLLEN, which holds them
		SQLLEN attr;
		EXECUTE_AND_CHECK("SQLColAttribute (PRECISION)", hstmt, SQLColAttribute, hstmt, 1, SQL_DESC_PRECISION, nullptr,
		                  0, nullptr, &attr);
		REQUIRE(attr == type.precision);
		EXECUTE_AND_CHECK("SQLColAttribute (SCALE)", hstmt, SQLColAttribute, hstmt, 1, SQL_DESC_SCALE, nullptr, 0,
		                  nullptr, &attr);
		REQUIRE(attr == type.scale);
		CloseCursor(hstmt);

		ExecDirect(hstmt, "DROP TABLE wide_decimal_oversized");
		if (!type.max_decimal_width.empty()) {
			ExecDirect(hstmt, "RESET max_decimal_width");
		}
	}

	// a value at a scale that SQL_NUMERIC_STRUCT does not hold
	CheckNumericFits(hstmt, "1.5", {100000, 40000}, "15" + std::string(36, '0'), 37);
	ExecDirect(hstmt, "SELECT '-2.25'::DECIMAL(100000,40000)");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	std::vector<SQLCHAR> content(40100);
	SQLLEN content_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_CHAR)", hstmt, SQLGetData, hstmt, 1, SQL_C_CHAR, content.data(),
	                  static_cast<SQLLEN>(content.size()), &content_len);
	REQUIRE(content_len == 40003);
	REQUIRE(ConvertToString(content.data()) == "-2.25" + std::string(39998, '0'));
	CloseCursor(hstmt);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

// Fetches the value as the C type: `expected` when the type holds the value, and else SQLSTATE 22003 with the value
// still available as characters
template <class T>
static void CheckFixedType(HSTMT &hstmt, const std::string &value, const std::string &type, SQLSMALLINT c_type,
                           bool fits, T expected = T()) {
	INFO("value " << value << "::" << type << " as C type " << c_type);
	ExecDirect(hstmt, "SELECT '" + value + "'::" + type);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	T target;
	memset(&target, 0x5A, sizeof(target));
	SQLLEN target_len = 0;
	auto ret = SQLGetData(hstmt, 1, c_type, &target, sizeof(target), &target_len);
	if (fits) {
		ODBC_CHECK(ret, "SQLGetData", hstmt);
		REQUIRE(target_len == sizeof(T));
		REQUIRE(target == expected);
	} else {
		REQUIRE(ret == SQL_ERROR);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(state == "22003");
		REQUIRE(FetchChar(hstmt, 1) == value);
	}
	CloseCursor(hstmt);
}

TEST_CASE("Test fetching wide DECIMAL as integer and floating point types", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const std::string wide = "DECIMAL(50,0)";
	const std::string digits50 = "12345678901234567890123456789012345678901234567890";

	// a value that the C type holds is returned exactly
	CheckFixedType<SQLSCHAR>(hstmt, "-42", wide, SQL_C_STINYINT, true, -42);
	CheckFixedType<SQLSMALLINT>(hstmt, "-42", wide, SQL_C_SSHORT, true, -42);
	CheckFixedType<SQLINTEGER>(hstmt, "-42", wide, SQL_C_SLONG, true, -42);
	CheckFixedType<SQLBIGINT>(hstmt, "-42", wide, SQL_C_SBIGINT, true, -42);
	CheckFixedType<SQLREAL>(hstmt, "-42", wide, SQL_C_FLOAT, true, -42.0f);
	CheckFixedType<SQLDOUBLE>(hstmt, "-42", wide, SQL_C_DOUBLE, true, -42.0);
	CheckFixedType<SQLINTEGER>(hstmt, "0", wide, SQL_C_SLONG, true, 0);
	CheckFixedType<SQLINTEGER>(hstmt, "2147483647", wide, SQL_C_SLONG, true, 2147483647);
	CheckFixedType<SQLBIGINT>(hstmt, "9223372036854775807", wide, SQL_C_SBIGINT, true, 9223372036854775807LL);
	CheckFixedType<SQLBIGINT>(hstmt, "-9223372036854775808", wide, SQL_C_SBIGINT, true,
	                          std::numeric_limits<SQLBIGINT>::min());
	CheckFixedType<SQLUBIGINT>(hstmt, "18446744073709551615", wide, SQL_C_UBIGINT, true, 18446744073709551615ULL);
	CheckFixedType<SQLDOUBLE>(hstmt, digits50, wide, SQL_C_DOUBLE, true,
	                          12345678901234567890123456789012345678901234567890.0);
	CheckFixedType<SQLDOUBLE>(hstmt, "1.5", "DECIMAL(300,150)", SQL_C_DOUBLE, true, 1.5);
	CheckFixedType<SQLBIGINT>(hstmt, "7", "DECIMAL(100000,40000)", SQL_C_SBIGINT, true, 7);

	// a value that the C type does not hold is SQLSTATE 22003, it is never returned as zero or truncated
	CheckFixedType<SQLSCHAR>(hstmt, "128", wide, SQL_C_STINYINT, false);
	CheckFixedType<SQLSMALLINT>(hstmt, "32768", wide, SQL_C_SSHORT, false);
	CheckFixedType<SQLINTEGER>(hstmt, "2147483648", wide, SQL_C_SLONG, false);
	CheckFixedType<SQLUINTEGER>(hstmt, "-1", wide, SQL_C_ULONG, false);
	CheckFixedType<SQLBIGINT>(hstmt, "9223372036854775808", wide, SQL_C_SBIGINT, false);
	CheckFixedType<SQLBIGINT>(hstmt, "-9223372036854775809", wide, SQL_C_SBIGINT, false);
	CheckFixedType<SQLUBIGINT>(hstmt, "18446744073709551616", wide, SQL_C_UBIGINT, false);
	CheckFixedType<SQLUBIGINT>(hstmt, "-1", wide, SQL_C_UBIGINT, false);
	// 2^128 and 2^128 + 1, which wrap to 0 and 1 in 128 bits
	CheckFixedType<SQLBIGINT>(hstmt, "340282366920938463463374607431768211456", wide, SQL_C_SBIGINT, false);
	CheckFixedType<SQLBIGINT>(hstmt, "340282366920938463463374607431768211457", wide, SQL_C_SBIGINT, false);
	for (auto &value : {digits50, "-" + digits50}) {
		CheckFixedType<SQLSCHAR>(hstmt, value, wide, SQL_C_STINYINT, false);
		CheckFixedType<SQLSMALLINT>(hstmt, value, wide, SQL_C_SSHORT, false);
		CheckFixedType<SQLINTEGER>(hstmt, value, wide, SQL_C_SLONG, false);
		CheckFixedType<SQLBIGINT>(hstmt, value, wide, SQL_C_SBIGINT, false);
		CheckFixedType<SQLUBIGINT>(hstmt, value, wide, SQL_C_UBIGINT, false);
		CheckFixedType<SQLREAL>(hstmt, value, wide, SQL_C_FLOAT, false);
	}
	CheckFixedType<SQLDOUBLE>(hstmt, "1" + std::string(399, '0'), "DECIMAL(400,0)", SQL_C_DOUBLE, false);
	// the same for the narrow tiers
	CheckFixedType<SQLINTEGER>(hstmt, "2147483648", "DECIMAL(18,0)", SQL_C_SLONG, false);
	CheckFixedType<SQLBIGINT>(hstmt, "12345678901234567890123456789012345678", "DECIMAL(38,0)", SQL_C_SBIGINT, false);

	// SQL_C_DEFAULT is characters, as for the narrow tiers
	ExecDirect(hstmt, "SELECT '-" + digits50 + "'::DECIMAL(50,0), NULL::DECIMAL(50,0)");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	SQLCHAR content[128];
	SQLLEN content_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_DEFAULT)", hstmt, SQLGetData, hstmt, 1, SQL_C_DEFAULT, content,
	                  sizeof(content), &content_len);
	REQUIRE(content_len == 51);
	REQUIRE(ConvertToString(content) == "-" + digits50);
	// NULL
	SQLBIGINT bigint_val = 0;
	SQLLEN bigint_len = 0;
	EXECUTE_AND_CHECK("SQLGetData (SQL_C_SBIGINT)", hstmt, SQLGetData, hstmt, 2, SQL_C_SBIGINT, &bigint_val,
	                  sizeof(bigint_val), &bigint_len);
	REQUIRE(bigint_len == SQL_NULL_DATA);
	CloseCursor(hstmt);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test wide DECIMAL nested in other types", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	WideType type {76, 10};
	auto value = FullWidthValue(type, false);
	auto negative = FullWidthValue(type, true);
	auto cast = "'::" + TypeName(type);
	ExecDirect(hstmt, "SELECT ['" + value + cast + ", NULL, '" + negative + cast + "] AS l, {'a': '" + value + cast +
	                      ", 'b': NULL::" + TypeName(type) + "} AS s, MAP {'" + value + cast + ": '" + negative + cast +
	                      "} AS m, ['" + negative + cast + "]::" + TypeName(type) +
	                      "[1] AS a, NULL::" + TypeName(type) + "[] AS n");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "[" + value + ", NULL, " + negative + "]");
	REQUIRE(FetchChar(hstmt, 2) == "{'a': " + value + ", 'b': NULL}");
	REQUIRE(FetchChar(hstmt, 3) == "{" + value + "=" + negative + "}");
	REQUIRE(FetchChar(hstmt, 4) == "[" + negative + "]");
	REQUIRE(FetchChar(hstmt, 5) == "NULL");
	CloseCursor(hstmt);

	ExecDirect(hstmt, "SELECT ['" + value + cast + ", NULL, '" + negative + cast + "]");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchWChar(hstmt, 1) == "[" + value + ", NULL, " + negative + "]");
	CloseCursor(hstmt);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

// The rows of the bulk fetch tests: a NULL in every third row and else a DECIMAL(50,2) that fits 38 digits, except for
// the row `wide_row` (when not negative), which holds a value of 49 digits
static std::string BulkQuery(int wide_row) {
	return "SELECT i::INTEGER AS id, CASE WHEN i % 3 = 0 THEN NULL WHEN i = " + std::to_string(wide_row) +
	       " THEN '-12345678901234567890123456789012345678901234567.89'::DECIMAL(50,2) ELSE (i * 1.25)::DECIMAL(50,2) "
	       "END AS d, (i * 2)::INTEGER AS twice FROM range(7) t(i) ORDER BY i";
}

static std::string BulkValue(int row) {
	const char *values[] = {"NULL", "1.25", "2.50", "NULL", "5.00", "6.25", "NULL"};
	return values[row];
}

static std::string BulkUnscaled(int row) {
	const char *values[] = {"", "125", "250", "", "500", "625", ""};
	return values[row];
}

TEST_CASE("Test bulk fetch of wide DECIMAL", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const SQLULEN ROWSET_SIZE = 4;
	const int ROW_COUNT = 7;
	const std::string wide_value = "-12345678901234567890123456789012345678901234567.89";
	SQLULEN rows_fetched = 0;
	SQLUSMALLINT row_status[ROWSET_SIZE];
	EXECUTE_AND_CHECK("SQLSetStmtAttr (ROW_ARRAY_SIZE)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROW_ARRAY_SIZE,
	                  reinterpret_cast<SQLPOINTER>(ROWSET_SIZE), 0);
	EXECUTE_AND_CHECK("SQLSetStmtAttr (ROWS_FETCHED_PTR)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROWS_FETCHED_PTR,
	                  &rows_fetched, 0);
	EXECUTE_AND_CHECK("SQLSetStmtAttr (ROW_STATUS_PTR)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROW_STATUS_PTR,
	                  row_status, 0);

	SECTION("column-wise binding") {
		SQLCHAR chars[ROWSET_SIZE][64];
		SQLLEN chars_len[ROWSET_SIZE];
		SQL_NUMERIC_STRUCT numerics[ROWSET_SIZE];
		SQLLEN numerics_len[ROWSET_SIZE];
		SQLINTEGER twice[ROWSET_SIZE];
		SQLLEN twice_len[ROWSET_SIZE];

		// as characters, every value is returned, the wide one included
		ExecDirect(hstmt, BulkQuery(5));
		EXECUTE_AND_CHECK("SQLBindCol (chars)", hstmt, SQLBindCol, hstmt, 2, SQL_C_CHAR, chars, sizeof(chars[0]),
		                  chars_len);
		EXECUTE_AND_CHECK("SQLBindCol (twice)", hstmt, SQLBindCol, hstmt, 3, SQL_C_SLONG, twice, sizeof(twice[0]),
		                  twice_len);
		int row = 0;
		while (true) {
			auto ret = SQLFetch(hstmt);
			if (ret == SQL_NO_DATA) {
				break;
			}
			ODBC_CHECK(ret, "SQLFetch", hstmt);
			for (SQLULEN i = 0; i < rows_fetched; i++, row++) {
				REQUIRE(row_status[i] == SQL_ROW_SUCCESS);
				auto expected = row == 5 ? wide_value : BulkValue(row);
				if (expected == "NULL") {
					REQUIRE(chars_len[i] == SQL_NULL_DATA);
				} else {
					REQUIRE(chars_len[i] == static_cast<SQLLEN>(expected.size()));
					REQUIRE(ConvertToString(chars[i]) == expected);
				}
				REQUIRE(twice[i] == row * 2);
			}
		}
		REQUIRE(row == ROW_COUNT);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
		CloseCursor(hstmt);

		// as SQL_C_NUMERIC, values that fit the struct
		ExecDirect(hstmt, BulkQuery(-1));
		EXECUTE_AND_CHECK("SQLBindCol (numerics)", hstmt, SQLBindCol, hstmt, 2, SQL_C_NUMERIC, numerics,
		                  sizeof(numerics[0]), numerics_len);
		EXECUTE_AND_CHECK("SQLBindCol (twice)", hstmt, SQLBindCol, hstmt, 3, SQL_C_SLONG, twice, sizeof(twice[0]),
		                  twice_len);
		row = 0;
		while (true) {
			auto ret = SQLFetch(hstmt);
			if (ret == SQL_NO_DATA) {
				break;
			}
			ODBC_CHECK(ret, "SQLFetch", hstmt);
			for (SQLULEN i = 0; i < rows_fetched; i++, row++) {
				REQUIRE(row_status[i] == SQL_ROW_SUCCESS);
				if (BulkValue(row) == "NULL") {
					REQUIRE(numerics_len[i] == SQL_NULL_DATA);
				} else {
					REQUIRE(numerics_len[i] == sizeof(SQL_NUMERIC_STRUCT));
					REQUIRE(NumericToString(numerics[i]) == BulkUnscaled(row));
					REQUIRE(static_cast<int>(numerics[i].scale) == 2);
				}
				REQUIRE(twice[i] == row * 2);
			}
		}
		REQUIRE(row == ROW_COUNT);
		CloseCursor(hstmt);

		// a value that does not fit the struct is an error of its row, also when the columns after it convert: it
		// is in the second rowset, which starts at row 4
		ExecDirect(hstmt, BulkQuery(5));
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(rows_fetched == ROWSET_SIZE);
		auto ret = SQLFetch(hstmt);
		REQUIRE(ret != SQL_SUCCESS);
		REQUIRE(ret != SQL_NO_DATA);
		REQUIRE(HasState(hstmt, "22003"));
		REQUIRE(rows_fetched == 3);
		REQUIRE(row_status[0] == SQL_ROW_SUCCESS);
		REQUIRE(row_status[1] == SQL_ROW_ERROR);
		REQUIRE(row_status[2] == SQL_ROW_SUCCESS);
		REQUIRE(row_status[3] == SQL_ROW_NOROW);
		REQUIRE(NumericToString(numerics[0]) == "500");
		REQUIRE(numerics_len[2] == SQL_NULL_DATA);
		// the other columns of the rowset are fetched
		REQUIRE(twice[0] == 8);
		REQUIRE(twice[1] == 10);
		REQUIRE(twice[2] == 12);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
		CloseCursor(hstmt);
	}

	SECTION("row-wise binding") {
		struct Row {
			SQL_NUMERIC_STRUCT numeric;
			SQLLEN numeric_len;
			SQLINTEGER twice;
			SQLLEN twice_len;
		};
		Row rows[ROWSET_SIZE];
		EXECUTE_AND_CHECK("SQLSetStmtAttr (ROW_BIND_TYPE)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROW_BIND_TYPE,
		                  reinterpret_cast<SQLPOINTER>(sizeof(Row)), 0);
		ExecDirect(hstmt, BulkQuery(5));
		EXECUTE_AND_CHECK("SQLBindCol (numeric)", hstmt, SQLBindCol, hstmt, 2, SQL_C_NUMERIC, &rows[0].numeric,
		                  sizeof(rows[0].numeric), &rows[0].numeric_len);
		EXECUTE_AND_CHECK("SQLBindCol (twice)", hstmt, SQLBindCol, hstmt, 3, SQL_C_SLONG, &rows[0].twice,
		                  sizeof(rows[0].twice), &rows[0].twice_len);

		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(rows_fetched == ROWSET_SIZE);
		for (SQLULEN i = 0; i < rows_fetched; i++) {
			REQUIRE(row_status[i] == SQL_ROW_SUCCESS);
			if (BulkValue(static_cast<int>(i)) == "NULL") {
				REQUIRE(rows[i].numeric_len == SQL_NULL_DATA);
			} else {
				REQUIRE(rows[i].numeric_len == sizeof(SQL_NUMERIC_STRUCT));
				REQUIRE(NumericToString(rows[i].numeric) == BulkUnscaled(static_cast<int>(i)));
			}
			REQUIRE(rows[i].twice == static_cast<SQLINTEGER>(i * 2));
		}

		auto ret = SQLFetch(hstmt);
		REQUIRE(ret != SQL_SUCCESS);
		REQUIRE(ret != SQL_NO_DATA);
		REQUIRE(HasState(hstmt, "22003"));
		REQUIRE(rows_fetched == 3);
		REQUIRE(row_status[0] == SQL_ROW_SUCCESS);
		REQUIRE(row_status[1] == SQL_ROW_ERROR);
		REQUIRE(row_status[2] == SQL_ROW_SUCCESS);
		REQUIRE(NumericToString(rows[0].numeric) == "500");
		REQUIRE(rows[2].numeric_len == SQL_NULL_DATA);
		REQUIRE(rows[1].twice == 10);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
		CloseCursor(hstmt);
	}

	SECTION("one row at a time") {
		// the failure of a bound column is the outcome of SQLFetch, also when a column bound after it converts
		SQL_NUMERIC_STRUCT numeric;
		SQLLEN numeric_len = 0;
		SQLINTEGER twice = 0;
		SQLLEN twice_len = 0;
		EXECUTE_AND_CHECK("SQLSetStmtAttr (ROW_ARRAY_SIZE)", hstmt, SQLSetStmtAttr, hstmt, SQL_ATTR_ROW_ARRAY_SIZE,
		                  reinterpret_cast<SQLPOINTER>(1), 0);
		ExecDirect(hstmt, BulkQuery(5));
		EXECUTE_AND_CHECK("SQLBindCol (numeric)", hstmt, SQLBindCol, hstmt, 2, SQL_C_NUMERIC, &numeric, sizeof(numeric),
		                  &numeric_len);
		EXECUTE_AND_CHECK("SQLBindCol (twice)", hstmt, SQLBindCol, hstmt, 3, SQL_C_SLONG, &twice, sizeof(twice),
		                  &twice_len);
		for (int row = 0; row < ROW_COUNT; row++) {
			auto ret = SQLFetch(hstmt);
			if (row == 5) {
				REQUIRE(ret == SQL_ERROR);
				REQUIRE(HasState(hstmt, "22003"));
				REQUIRE(row_status[0] == SQL_ROW_ERROR);
				// the value is there for a type that holds it
				REQUIRE(FetchChar(hstmt, 2) == wide_value);
			} else {
				ODBC_CHECK(ret, "SQLFetch", hstmt);
				REQUIRE(row_status[0] == SQL_ROW_SUCCESS);
				if (BulkValue(row) == "NULL") {
					REQUIRE(numeric_len == SQL_NULL_DATA);
				} else {
					REQUIRE(NumericToString(numeric) == BulkUnscaled(row));
				}
			}
			REQUIRE(twice == row * 2);
		}
		REQUIRE(SQLFetch(hstmt) == SQL_NO_DATA);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
		CloseCursor(hstmt);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

// Executes the query with one SQL_C_CHAR parameter; the diagnostics are left on the statement when it fails
static SQLRETURN ExecuteWithCharParam(HSTMT &hstmt, const std::string &query, const std::string &value,
                                      SQLSMALLINT sql_type, SQLULEN column_size, SQLSMALLINT decimal_digits) {
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	auto ret = SQLPrepare(hstmt, ConvertToSQLCHAR(query), SQL_NTS);
	if (!SQL_SUCCEEDED(ret)) {
		return ret;
	}
	// the buffer is read when the statement is executed
	std::vector<SQLCHAR> buffer(value.begin(), value.end());
	buffer.push_back('\0');
	SQLLEN value_len = SQL_NTS;
	EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_CHAR, sql_type,
	                  column_size, decimal_digits, buffer.data(), static_cast<SQLLEN>(buffer.size()), &value_len);
	return SQLExecute(hstmt);
}

TEST_CASE("Test wide DECIMAL parameters and max_decimal_width", "[odbc][wide_decimal]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// 50 digits
	const std::string wide_value = "12345678901234567890123456789012345678901234567.890";
	// 38 digits
	const std::string narrow_value = "12345678901234567890123456789012345.678";

	ExecDirect(hstmt, "CREATE OR REPLACE TABLE wide_decimal_limit (d DECIMAL(38,3))");
	ExecDirect(hstmt, "INSERT INTO wide_decimal_limit VALUES (1.5)");
	// the session has no DECIMAL of more than 38 digits
	ExecDirect(hstmt, "SET max_decimal_width = 38");

	for (auto sql_type : {SQL_DECIMAL, SQL_NUMERIC, SQL_VARCHAR}) {
		auto type = static_cast<SQLSMALLINT>(sql_type);

		// a parameter of 38 digits is exact
		ODBC_CHECK(ExecuteWithCharParam(hstmt, "SELECT ?::DECIMAL(38,3)", narrow_value, type, 38, 3), "SQLExecute",
		           hstmt);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(FetchChar(hstmt, 1) == narrow_value);
		CloseCursor(hstmt);
		ODBC_CHECK(ExecuteWithCharParam(hstmt, "SELECT count(*) FROM wide_decimal_limit WHERE d < ?", narrow_value,
		                                type, 38, 3),
		           "SQLExecute", hstmt);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(FetchChar(hstmt, 1) == "1");
		CloseCursor(hstmt);

		// the driver passes the characters on, and does not build a DECIMAL of the declared 50 digits from them
		ODBC_CHECK(ExecuteWithCharParam(hstmt, "SELECT ?", wide_value, type, 50, 3), "SQLExecute", hstmt);
		EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
		REQUIRE(FetchChar(hstmt, 1) == wide_value);
		CloseCursor(hstmt);

		// a parameter of 50 digits is an error wherever it becomes a DECIMAL, it is never bound as NULL or truncated
		for (auto &query : {std::string("SELECT ?::DECIMAL(38,3)"), std::string("SELECT ?::DECIMAL(50,3)"),
		                    std::string("INSERT INTO wide_decimal_limit VALUES (?)"),
		                    std::string("SELECT count(*) FROM wide_decimal_limit WHERE d < ?"),
		                    std::string("SELECT count(*) FROM wide_decimal_limit WHERE d IS NOT DISTINCT FROM ?")}) {
			INFO("query " << query << ", SQL type " << type);
			REQUIRE(ExecuteWithCharParam(hstmt, query, wide_value, type, 50, 3) == SQL_ERROR);
			REQUIRE_FALSE(DiagnosticStates(hstmt).empty());
			CloseCursor(hstmt);
		}
	}
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	ExecDirect(hstmt, "SELECT count(*), min(d), max(d) FROM wide_decimal_limit");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "1");
	REQUIRE(FetchChar(hstmt, 2) == "1.500");
	REQUIRE(FetchChar(hstmt, 3) == "1.500");
	CloseCursor(hstmt);

	// a SQL_NUMERIC_STRUCT parameter of 38 digits is within every limit of the session, also one below 38
	ExecDirect(hstmt, "SET max_decimal_width = 10");
	SQL_NUMERIC_STRUCT numeric;
	memset(&numeric, 0, sizeof(numeric));
	numeric.sign = 0;
	numeric.precision = 38;
	numeric.scale = 3;
	// 12345678901234567890123456789012345678
	const unsigned char magnitude[] = {0x4E, 0xF3, 0x38, 0xDE, 0x50, 0x90, 0x49, 0xC4,
	                                   0x13, 0x33, 0x02, 0xF0, 0xF6, 0xB0, 0x49, 0x09};
	memcpy(numeric.val, magnitude, sizeof(magnitude));
	SQLLEN numeric_len = sizeof(numeric);
	// the types of the parameters are not known when the statement is prepared, which is a warning
	REQUIRE(SQL_SUCCEEDED(SQLPrepare(hstmt, ConvertToSQLCHAR("SELECT ?, typeof(?)"), SQL_NTS)));
	EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_NUMERIC,
	                  SQL_NUMERIC, 38, 3, &numeric, sizeof(numeric), &numeric_len);
	EXECUTE_AND_CHECK("SQLBindParameter", hstmt, SQLBindParameter, hstmt, 2, SQL_PARAM_INPUT, SQL_C_NUMERIC,
	                  SQL_NUMERIC, 38, 3, &numeric, sizeof(numeric), &numeric_len);
	EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "-" + narrow_value);
	REQUIRE(FetchChar(hstmt, 2) == "DECIMAL(38,3)");
	CloseCursor(hstmt);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);

	// with the default limit the same parameter of 50 digits is exact as a wide DECIMAL, and still does not fit the
	// column of 38 digits
	ExecDirect(hstmt, "RESET max_decimal_width");
	ODBC_CHECK(ExecuteWithCharParam(hstmt, "SELECT ?::DECIMAL(50,3)", wide_value, SQL_DECIMAL, 50, 3), "SQLExecute",
	           hstmt);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == wide_value);
	CloseCursor(hstmt);
	REQUIRE(ExecuteWithCharParam(hstmt, "INSERT INTO wide_decimal_limit VALUES (?)", wide_value, SQL_DECIMAL, 50, 3) ==
	        SQL_ERROR);
	REQUIRE_FALSE(DiagnosticStates(hstmt).empty());
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	ExecDirect(hstmt, "SELECT count(*) FROM wide_decimal_limit");
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	REQUIRE(FetchChar(hstmt, 1) == "1");
	CloseCursor(hstmt);
	ExecDirect(hstmt, "DROP TABLE wide_decimal_limit");

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}
