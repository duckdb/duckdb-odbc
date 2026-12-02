#include "odbc_test_common.h"

#include <cmath>

using namespace odbc_test;

static unsigned char HexToInt(char c) {
	if (c >= '0' && c <= '9') {
		return static_cast<unsigned char>(c - '0');
	} else if (c >= 'a' && c <= 'f') {
		return static_cast<unsigned char>(c - 'a' + 10);
	} else if (c >= 'A' && c <= 'F') {
		return static_cast<unsigned char>(c - 'A' + 10);
	} else {
		FAIL("invalid hex-encoded numeric value");
		return 0;
	}
}

static void BuildNumericStruct(SQL_NUMERIC_STRUCT *numeric, unsigned char sign, const char *hexval,
                               unsigned char precision, unsigned char scale) {
	memset(numeric, 0, sizeof(SQL_NUMERIC_STRUCT));
	numeric->sign = sign;
	numeric->precision = precision;
	numeric->scale = scale;

	// Convert hexval to binary
	int len = 0;
	while (*hexval) {
		if (*hexval == ' ') {
			hexval++;
			continue;
		}
		if (len >= SQL_MAX_NUMERIC_LEN) {
			FAIL("hex-encoded numeric value too long");
		}
		numeric->val[len] = HexToInt(*hexval) << 4 | HexToInt(*(hexval + 1));
		hexval += 2;
		len++;
	}
}

static void TestNumericParams(HSTMT &hstmt, unsigned char sign, const char *hexval, unsigned char precision,
                              unsigned char scale, const std::string &expected, SQLSMALLINT sql_type = SQL_NUMERIC) {
	SQL_NUMERIC_STRUCT numeric;
	BuildNumericStruct(&numeric, sign, hexval, precision, scale);

	SQLLEN numeric_len = sizeof(numeric);
	EXECUTE_AND_CHECK("SQLBindParameter (numeric)", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_NUMERIC,
	                  sql_type, precision, scale, &numeric, numeric_len, &numeric_len);

	EXECUTE_AND_CHECK("SQLExecute", hstmt, SQLExecute, hstmt);

	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	DATA_CHECK(hstmt, 1, expected);
	EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
}

static void TestNumericResult(HSTMT &hstmt, const char *num_str, const std::string &expected_result,
                              unsigned char expected_precision = 18, unsigned char expected_scale = 3,
                              unsigned int precision = 18, unsigned int scale = 3, unsigned int expected_sign = 1) {
	SQL_NUMERIC_STRUCT numeric;

	std::string query = "SELECT '" + std::string(num_str) + "'::numeric(" + std::to_string(precision) + "," +
	                    std::to_string(scale) + ")";
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR(query), SQL_NTS);

	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	EXECUTE_AND_CHECK("SQLGetData", hstmt, SQLGetData, hstmt, 1, SQL_C_NUMERIC, &numeric, sizeof(numeric), nullptr);
	REQUIRE(numeric.precision == expected_precision);
	REQUIRE(numeric.scale == expected_scale);
	REQUIRE(numeric.sign == expected_sign);
	REQUIRE(ConvertHexToString(numeric.val, expected_result.length()) == expected_result);
}

TEST_CASE("Test numeric limits and conversion", "[odbc]") {
	SQLHANDLE env;
	SQLHANDLE dbc;

	HSTMT hstmt = SQL_NULL_HSTMT;

	// Connect to the database using SQLConnect
	CONNECT_TO_DATABASE(env, dbc);

	// Allocate a statement handle
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// Test 25.212 with default precision and scale
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric)", hstmt, SQLPrepare, hstmt, ConvertToSQLCHAR("SELECT ?::numeric"),
	                  SQL_NTS);
	TestNumericParams(hstmt, 1, "7C62", 5, 3, "25.212");

	// Test 0 (negative and positive) with precision 1 and scale 0
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric(1,0))", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::numeric(1,0)"), SQL_NTS);
	TestNumericParams(hstmt, 1, "00", 1, 0, "0");
	TestNumericParams(hstmt, 0, "00", 1, 0, "0");

	// Test 1 (negative and positive) with precision 1 and scale 0
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric(1,0))", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::numeric(1,0)"), SQL_NTS);
	TestNumericParams(hstmt, 1, "01", 1, 0, "1");
	TestNumericParams(hstmt, 0, "01", 1, 0, "-1");

	// Test 7.70 (negative and positive) with precision 3 and scale 2
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric(3,2))", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::numeric(3,2)"), SQL_NTS);
	TestNumericParams(hstmt, 1, "0203", 3, 2, "7.70");
	TestNumericParams(hstmt, 0, "0203", 3, 2, "-7.70");

	// Test 12345678901234567890123456789012345678 with precision 38 and scale 0
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric(38,0))", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::numeric(38,0)"), SQL_NTS);
	TestNumericParams(hstmt, 1, "4EF338DE509049C4133302F0F6B04909", 38, 0, "12345678901234567890123456789012345678");

	// Test -1234567890123456789.12345 with precision 24 and scale 5 (tests hugeint_t path with negative)
	EXECUTE_AND_CHECK("SQLPrepare (?::numeric(24,5))", hstmt, SQLPrepare, hstmt,
	                  ConvertToSQLCHAR("SELECT ?::numeric(24,5)"), SQL_NTS);
	TestNumericParams(hstmt, 0, "59DB966CA0101F9B241A", 24, 5, "-1234567890123456789.12345");

	// Test setting numeric struct within the application
	TestNumericResult(hstmt, "25.212", "7C62000000000000", 18, 3);
	TestNumericResult(hstmt, "24197857161011715162171839636988778104", "7856341278563412", 38, 0, 38, 0);
	TestNumericResult(hstmt, "12345678901234567890123456789012345678", "4EF338DE509049C4", 38, 0, 38, 0);
	TestNumericResult(hstmt, "-0", "0000000000000000", 18, 3);
	TestNumericResult(hstmt, "0", "0000000000000000", 18, 3);
	TestNumericResult(hstmt, "-1", "0100000000000000", 1, 0, 1, 0, 0);
	TestNumericResult(hstmt, "1", "0100000000000000", 1, 0, 1, 0);
	TestNumericResult(hstmt, "7.70", "0203000000000000", 3, 2, 3, 2);
	TestNumericResult(hstmt, "-7.70", "0203000000000000", 3, 2, 3, 2, 0);
	TestNumericResult(hstmt, "999999999999", "187CC6A47E8D0300", 18, 3);
	TestNumericResult(hstmt, "-1234567890123456789.12345", "59DB966CA0101F9B241A000000000000", 24, 5, 24, 5, 0);

	// Free the statement handle
	EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);

	DISCONNECT_FROM_DATABASE(env, dbc);
}

TEST_CASE("Test SQL_C_NUMERIC result with zero fractional part", "[odbc]") {
	SQLHANDLE env;
	SQLHANDLE dbc;

	HSTMT hstmt = SQL_NULL_HSTMT;

	// Connect to the database using SQLConnect
	CONNECT_TO_DATABASE(env, dbc);

	// Allocate a statement handle
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	// val must hold the unscaled value at the column scale, trailing zeros must not be stripped
	TestNumericResult(hstmt, "60.00", "7017000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "-60.00", "7017000000000000", 18, 2, 18, 2, 0);
	TestNumericResult(hstmt, "1.00", "6400000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "100.00", "1027000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "0.60", "3C00000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "60.10", "7A17000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "12.34", "D204000000000000", 18, 2, 18, 2);
	TestNumericResult(hstmt, "30.0", "2C01000000000000", 18, 1, 18, 1);
	TestNumericResult(hstmt, "30", "3075000000000000", 18, 3);
	// DECIMAL backed by int16, int32 and hugeint
	TestNumericResult(hstmt, "60.00", "7017000000000000", 4, 2, 4, 2);
	TestNumericResult(hstmt, "60.00", "7017000000000000", 9, 2, 9, 2);
	TestNumericResult(hstmt, "100000000000000000000000.00", "0000004A48011416954508", 38, 2, 38, 2);
	TestNumericResult(hstmt, "-100000000000000000000000.00", "0000004A48011416954508", 38, 2, 38, 2, 0);

	// Same column fetched as SQL_C_CHAR and SQL_C_NUMERIC must decode to the same value
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt,
	                  ConvertToSQLCHAR("SELECT d FROM (VALUES (60.00::DECIMAL(18,2)), (0.60), (60.10), (1.00), "
	                                   "(100.00), (12.34), (-60.00)) t(d)"),
	                  SQL_NTS);
	int rows = 0;
	while (SQLFetch(hstmt) == SQL_SUCCESS) {
		SQLCHAR char_val[64];
		EXECUTE_AND_CHECK("SQLGetData (SQL_C_CHAR)", hstmt, SQLGetData, hstmt, 1, SQL_C_CHAR, char_val,
		                  sizeof(char_val), nullptr);
		SQL_NUMERIC_STRUCT numeric;
		SQLLEN numeric_len = 0;
		EXECUTE_AND_CHECK("SQLGetData (SQL_C_NUMERIC)", hstmt, SQLGetData, hstmt, 1, SQL_C_NUMERIC, &numeric,
		                  sizeof(numeric), &numeric_len);
		REQUIRE(numeric_len == sizeof(SQL_NUMERIC_STRUCT));
		REQUIRE(numeric.precision == 18);
		REQUIRE(numeric.scale == 2);

		int64_t unscaled = 0;
		for (int i = sizeof(int64_t) - 1; i >= 0; i--) {
			unscaled = (unscaled << 8) | numeric.val[i];
		}
		if (numeric.sign == 0) {
			unscaled = -unscaled;
		}
		std::string char_str = ConvertToString(char_val);
		REQUIRE(unscaled == std::llround(std::stod(char_str) * 100));
		rows++;
	}
	REQUIRE(rows == 7);

	// Free the statement handle
	EXECUTE_AND_CHECK("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);

	DISCONNECT_FROM_DATABASE(env, dbc);
}

// SQL_DECIMAL is the SQL type that the driver reports for a DECIMAL column, and takes a SQL_NUMERIC_STRUCT the same
// way as SQL_NUMERIC
TEST_CASE("Test SQL_C_NUMERIC parameters declared as SQL_DECIMAL", "[odbc]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	for (auto sql_type : {SQL_DECIMAL, SQL_NUMERIC}) {
		auto type = static_cast<SQLSMALLINT>(sql_type);
		EXECUTE_AND_CHECK("SQLPrepare (?::numeric(3,2))", hstmt, SQLPrepare, hstmt,
		                  ConvertToSQLCHAR("SELECT ?::numeric(3,2)"), SQL_NTS);
		TestNumericParams(hstmt, 1, "0203", 3, 2, "7.70", type);
		TestNumericParams(hstmt, 0, "0203", 3, 2, "-7.70", type);

		// the 128-bit tier
		EXECUTE_AND_CHECK("SQLPrepare (?::numeric(38,0))", hstmt, SQLPrepare, hstmt,
		                  ConvertToSQLCHAR("SELECT ?::numeric(38,0)"), SQL_NTS);
		TestNumericParams(hstmt, 1, "4EF338DE509049C4133302F0F6B04909", 38, 0, "12345678901234567890123456789012345678",
		                  type);
		EXECUTE_AND_CHECK("SQLPrepare (?::numeric(24,5))", hstmt, SQLPrepare, hstmt,
		                  ConvertToSQLCHAR("SELECT ?::numeric(24,5)"), SQL_NTS);
		TestNumericParams(hstmt, 0, "59DB966CA0101F9B241A", 24, 5, "-1234567890123456789.12345", type);

		// a DECIMAL wider than 38 digits takes the value as it is
		EXECUTE_AND_CHECK("SQLPrepare (?::numeric(50,5))", hstmt, SQLPrepare, hstmt,
		                  ConvertToSQLCHAR("SELECT ?::numeric(50,5)"), SQL_NTS);
		TestNumericParams(hstmt, 0, "59DB966CA0101F9B241A", 24, 5, "-1234567890123456789.12345", type);

		// a buffer that is not a SQL_NUMERIC_STRUCT is refused, it is not read as one
		SQLDOUBLE double_val = 7.7;
		SQLLEN double_len = sizeof(double_val);
		EXECUTE_AND_CHECK("SQLPrepare (?::numeric(3,2))", hstmt, SQLPrepare, hstmt,
		                  ConvertToSQLCHAR("SELECT ?::numeric(3,2)"), SQL_NTS);
		EXECUTE_AND_CHECK("SQLBindParameter (double)", hstmt, SQLBindParameter, hstmt, 1, SQL_PARAM_INPUT, SQL_C_DOUBLE,
		                  type, 3, 2, &double_val, sizeof(double_val), &double_len);
		REQUIRE(SQLExecute(hstmt) == SQL_ERROR);
		EXECUTE_AND_CHECK("SQLFreeStmt (SQL_RESET_PARAMS)", hstmt, SQLFreeStmt, hstmt, SQL_RESET_PARAMS);
	}

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}

enum class IntegerOutcome { EXACT, TRUNCATED, OUT_OF_RANGE };

// Fetches a DECIMAL as an integer C type: the fraction is truncated, which is a warning when it is not zero, and a
// whole part that the type does not hold is an error
template <class T>
static void CheckDecimalAsInteger(HSTMT &hstmt, const std::string &value, const std::string &type, SQLSMALLINT c_type,
                                  IntegerOutcome outcome, T expected = T()) {
	INFO("value " << value << "::" << type << " as C type " << c_type);
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt, ConvertToSQLCHAR("SELECT '" + value + "'::" + type),
	                  SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	T target;
	memset(&target, 0x5A, sizeof(target));
	SQLLEN target_len = 0;
	auto ret = SQLGetData(hstmt, 1, c_type, &target, sizeof(target), &target_len);
	std::string state;
	std::string message;
	switch (outcome) {
	case IntegerOutcome::EXACT:
		REQUIRE(ret == SQL_SUCCESS);
		break;
	case IntegerOutcome::TRUNCATED:
		REQUIRE(ret == SQL_SUCCESS_WITH_INFO);
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(state == "01S07");
		break;
	case IntegerOutcome::OUT_OF_RANGE:
		REQUIRE(ret == SQL_ERROR);
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(state == "22003");
		break;
	}
	if (outcome != IntegerOutcome::OUT_OF_RANGE) {
		REQUIRE(target_len == sizeof(T));
		REQUIRE(target == expected);
	}
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
}

TEST_CASE("Test DECIMAL fractions fetched as integer types", "[odbc]") {
	SQLHANDLE env;
	SQLHANDLE dbc;
	HSTMT hstmt = SQL_NULL_HSTMT;
	CONNECT_TO_DATABASE(env, dbc);
	EXECUTE_AND_CHECK("SQLAllocHandle (HSTMT)", hstmt, SQLAllocHandle, SQL_HANDLE_STMT, dbc, &hstmt);

	const auto EXACT = IntegerOutcome::EXACT;
	const auto TRUNCATED = IntegerOutcome::TRUNCATED;
	const auto OUT_OF_RANGE = IntegerOutcome::OUT_OF_RANGE;

	// every storage tier of DECIMAL, the last two are wider than 38 digits
	for (auto &type :
	     {std::string("DECIMAL(4,1)"), std::string("DECIMAL(9,3)"), std::string("DECIMAL(18,3)"),
	      std::string("DECIMAL(38,10)"), std::string("DECIMAL(50,3)"), std::string("DECIMAL(100000,40000)")}) {
		// the fraction is truncated and not rounded
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "1.5", type, SQL_C_SLONG, TRUNCATED, 1);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-1.5", type, SQL_C_SLONG, TRUNCATED, -1);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "2.5", type, SQL_C_SLONG, TRUNCATED, 2);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "0.9", type, SQL_C_SLONG, TRUNCATED, 0);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-0.9", type, SQL_C_SLONG, TRUNCATED, 0);
		CheckDecimalAsInteger<SQLSCHAR>(hstmt, "-99.9", type, SQL_C_STINYINT, TRUNCATED, -99);
		CheckDecimalAsInteger<SQLCHAR>(hstmt, "99.9", type, SQL_C_UTINYINT, TRUNCATED, 99);
		CheckDecimalAsInteger<SQLSMALLINT>(hstmt, "-99.9", type, SQL_C_SSHORT, TRUNCATED, -99);
		CheckDecimalAsInteger<SQLUSMALLINT>(hstmt, "99.9", type, SQL_C_USHORT, TRUNCATED, 99);
		CheckDecimalAsInteger<SQLUINTEGER>(hstmt, "99.9", type, SQL_C_ULONG, TRUNCATED, 99);
		CheckDecimalAsInteger<SQLBIGINT>(hstmt, "-99.9", type, SQL_C_SBIGINT, TRUNCATED, -99);
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "99.9", type, SQL_C_UBIGINT, TRUNCATED, 99);
		// the whole part of a negative fraction is zero, which an unsigned type holds
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "-0.9", type, SQL_C_UBIGINT, TRUNCATED, 0);
		// a fraction of zeros is not truncated
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "7", type, SQL_C_SLONG, EXACT, 7);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-7.0", type, SQL_C_SLONG, EXACT, -7);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "0", type, SQL_C_SLONG, EXACT, 0);
		// the whole part decides whether the value fits
		CheckDecimalAsInteger<SQLSCHAR>(hstmt, "127.9", type, SQL_C_STINYINT, TRUNCATED, 127);
		CheckDecimalAsInteger<SQLSCHAR>(hstmt, "-128.9", type, SQL_C_STINYINT, TRUNCATED, -128);
		CheckDecimalAsInteger<SQLSCHAR>(hstmt, "128", type, SQL_C_STINYINT, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLSCHAR>(hstmt, "-129.5", type, SQL_C_STINYINT, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLCHAR>(hstmt, "255.9", type, SQL_C_UTINYINT, TRUNCATED, 255);
		CheckDecimalAsInteger<SQLCHAR>(hstmt, "256", type, SQL_C_UTINYINT, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "-1", type, SQL_C_UBIGINT, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "-1.5", type, SQL_C_UBIGINT, OUT_OF_RANGE);
	}
	CheckDecimalAsInteger<SQLINTEGER>(hstmt, "0.999", "DECIMAL(3,3)", SQL_C_SLONG, TRUNCATED, 0);
	CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-0.999", "DECIMAL(3,3)", SQL_C_SLONG, TRUNCATED, 0);
	CheckDecimalAsInteger<SQLINTEGER>(hstmt, "0", "DECIMAL(3,3)", SQL_C_SLONG, EXACT, 0);
	for (auto &type : {std::string("DECIMAL(38,10)"), std::string("DECIMAL(50,10)")}) {
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "2147483647.9999999999", type, SQL_C_SLONG, TRUNCATED, 2147483647);
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-2147483648.9999999999", type, SQL_C_SLONG, TRUNCATED,
		                                  std::numeric_limits<SQLINTEGER>::min());
		CheckDecimalAsInteger<SQLINTEGER>(hstmt, "2147483648", type, SQL_C_SLONG, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLBIGINT>(hstmt, "9223372036854775807.9999999999", type, SQL_C_SBIGINT, TRUNCATED,
		                                 std::numeric_limits<SQLBIGINT>::max());
		CheckDecimalAsInteger<SQLBIGINT>(hstmt, "-9223372036854775808.9999999999", type, SQL_C_SBIGINT, TRUNCATED,
		                                 std::numeric_limits<SQLBIGINT>::min());
		CheckDecimalAsInteger<SQLBIGINT>(hstmt, "9223372036854775808.5", type, SQL_C_SBIGINT, OUT_OF_RANGE);
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "18446744073709551615.9999999999", type, SQL_C_UBIGINT, TRUNCATED,
		                                  std::numeric_limits<SQLUBIGINT>::max());
		CheckDecimalAsInteger<SQLUBIGINT>(hstmt, "18446744073709551616", type, SQL_C_UBIGINT, OUT_OF_RANGE);
	}
	// a DECIMAL without a fraction
	CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-42", "DECIMAL(18,0)", SQL_C_SLONG, EXACT, -42);
	CheckDecimalAsInteger<SQLINTEGER>(hstmt, "-42", "DECIMAL(50,0)", SQL_C_SLONG, EXACT, -42);

	// the floating point types keep the fraction
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt,
	                  ConvertToSQLCHAR("SELECT 2.5::DECIMAL(18,3), 2.5::DECIMAL(50,3)"), SQL_NTS);
	EXECUTE_AND_CHECK("SQLFetch", hstmt, SQLFetch, hstmt);
	for (SQLUSMALLINT col = 1; col <= 2; col++) {
		SQLDOUBLE double_val = 0;
		REQUIRE(SQLGetData(hstmt, col, SQL_C_DOUBLE, &double_val, sizeof(double_val), nullptr) == SQL_SUCCESS);
		REQUIRE(double_val == 2.5);
	}
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

	// a bound column: the truncation is the outcome of SQLFetch
	EXECUTE_AND_CHECK("SQLExecDirect", hstmt, SQLExecDirect, hstmt,
	                  ConvertToSQLCHAR("SELECT (i + 0.75)::DECIMAL(18,3), (i + 0.75)::DECIMAL(50,3), i::DECIMAL(18,3) "
	                                   "FROM range(3) t(i) ORDER BY i"),
	                  SQL_NTS);
	SQLINTEGER narrow = 0;
	SQLINTEGER wide = 0;
	SQLINTEGER whole = 0;
	EXECUTE_AND_CHECK("SQLBindCol (narrow)", hstmt, SQLBindCol, hstmt, 1, SQL_C_SLONG, &narrow, sizeof(narrow),
	                  nullptr);
	EXECUTE_AND_CHECK("SQLBindCol (wide)", hstmt, SQLBindCol, hstmt, 2, SQL_C_SLONG, &wide, sizeof(wide), nullptr);
	EXECUTE_AND_CHECK("SQLBindCol (whole)", hstmt, SQLBindCol, hstmt, 3, SQL_C_SLONG, &whole, sizeof(whole), nullptr);
	for (SQLINTEGER row = 0; row < 3; row++) {
		REQUIRE(SQLFetch(hstmt) == SQL_SUCCESS_WITH_INFO);
		std::string state;
		std::string message;
		ACCESS_DIAGNOSTIC(state, message, hstmt, SQL_HANDLE_STMT);
		REQUIRE(state == "01S07");
		REQUIRE(narrow == row);
		REQUIRE(wide == row);
		REQUIRE(whole == row);
	}
	REQUIRE(SQLFetch(hstmt) == SQL_NO_DATA);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_UNBIND)", hstmt, SQLFreeStmt, hstmt, SQL_UNBIND);
	EXECUTE_AND_CHECK("SQLFreeStmt (SQL_CLOSE)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);

	EXECUTE_AND_CHECK("SQLFreeHandle (HSTMT)", hstmt, SQLFreeHandle, SQL_HANDLE_STMT, hstmt);
	DISCONNECT_FROM_DATABASE(env, dbc);
}
