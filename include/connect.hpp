#ifndef DUCKDB_CONNECT_H
#define DUCKDB_CONNECT_H

#include "duckdb_odbc.hpp"
#include "handle_functions.hpp"

#include <locale>
#include <map>
#include <odbcinst.h>

#define ROW_DEL     ';'
#define KEY_VAL_DEL '='

namespace duckdb_odbc {

class Connect {
public:
	Connect(OdbcHandleDbc *dbc_p, std::string input_str_p);
	~Connect() = default;

	bool SetSuccessWithInfo(SQLRETURN ret);
	SQLRETURN ParseInputStr();
	// Splits the row into a key and value, and using SetVal sets the variable for the key
	SQLRETURN FindKeyValPair(const std::string &row);
	// Find the key that matches the keyname
	SQLRETURN FindMatchingKey(const std::string &input, string &key);
	SQLRETURN ReadFromIniFile();
	// Executes the connection
	SQLRETURN SetConnection();
	std::string GetOptionFromConfigMap(const std::string &key, const std::string &default_val = std::string());
	void NormalizeWindowsPathSeparators(const std::string &option_name);
	// Sets the encoding of the SQL_C_CHAR data from the 'ansi_codepage' option
	SQLRETURN SetAnsiCodePage();
	// Enables or disables the streaming of the query results from the 'odbc_stream_results' option
	SQLRETURN SetStreamResults();

	// getters
	std::string GetInputStr() {
		return input_str;
	}
	bool GetSuccessWithInfo() const {
		return success_with_info;
	}

private:
	// Ignore keys automatically added by Excel, PowerBI and other popular ODBC clients
	static const std::vector<std::string> IGNORE_KEYS;
	// The encoding of the SQL_C_CHAR data: 'auto', 'utf8', 'system' or the number of a code page
	static const std::string ANSI_CODEPAGE_OPTION;
	// ODBC-local option to enable or disable the streaming of the query results: 'true' (default) or 'false'
	static const std::string STREAM_RESULTS_OPTION;

	OdbcHandleDbc *dbc;
	std::string input_str;
	bool success_with_info = false;

	std::map<string, bool> seen_config_options;
	case_insensitive_map_t<std::string> config_map;
};

} // namespace duckdb_odbc
#endif // DUCKDB_CONNECT_H
