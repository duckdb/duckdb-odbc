
#ifndef WIDECHAR_HPP
#define WIDECHAR_HPP

#pragma once

#include "duckdb_odbc.hpp"

namespace duckdb_odbc {
namespace widechar {

DUCKDB_API std::vector<SQLCHAR> utf16_to_utf8_lenient(const SQLWCHAR *in_buf, size_t in_buf_len,
                                           const SQLWCHAR **first_invalid_char = nullptr);

DUCKDB_API std::vector<SQLWCHAR> utf8_to_utf16_lenient(const SQLCHAR *in_buf, size_t in_buf_len,
                                                       const SQLCHAR **first_invalid_char = nullptr);

DUCKDB_API size_t utf16_length(const SQLWCHAR *buf);

DUCKDB_API size_t utf16_length(const std::string &utf8_str);

DUCKDB_API std::vector<SQLCHAR> utf8_alloc_out_vec(SQLSMALLINT utf16_len);

DUCKDB_API size_t utf16_write_str(SQLRETURN ret, const std::vector<SQLCHAR> &utf8_vec, SQLWCHAR *utf16_str_out,
                                SQLLEN buffer_len_chars);

//! The UTF-8 code page: character data in it is exchanged with the application as is
static const uint32_t CODEPAGE_UTF8 = 65001;

//! The code page of the narrow character data of the process: the ANSI code page on Windows, UTF-8 elsewhere
DUCKDB_API uint32_t codepage_system();

//! Whether narrow character data can be converted to and from the code page. Besides UTF-8 these are the code pages
//! of Windows that leave ASCII as is, such as the ANSI ones.
DUCKDB_API bool codepage_supported(uint32_t codepage);

//! Converts the UTF-8 string to the code page in place, characters that the code page does not have are replaced.
//! Returns false if the conversion failed.
DUCKDB_API bool utf8_to_codepage(uint32_t codepage, std::string &str);

//! Converts the string in the code page to UTF-8 in place. Returns false if the conversion failed.
DUCKDB_API bool codepage_to_utf8(uint32_t codepage, std::string &str);

struct utf16_conv {
public:
  SQLWCHAR *utf16_str = 0;
  size_t utf16_len = 0;
  std::vector<SQLCHAR> utf8_vec;
  SQLCHAR *utf8_str = 0;

  DUCKDB_API utf16_conv(SQLWCHAR *utf16_str, SQLLEN utf16_str_len);
  DUCKDB_API utf16_conv(const utf16_conv &) = delete;
  DUCKDB_API utf16_conv(utf16_conv &&other);

  DUCKDB_API utf16_conv &operator=(const utf16_conv &) = delete;
  DUCKDB_API utf16_conv &operator=(utf16_conv &&other);
  
  DUCKDB_API size_t utf8_len();
  DUCKDB_API SQLSMALLINT utf8_len_smallint();
  DUCKDB_API SQLINTEGER utf8_len_int();
  DUCKDB_API std::string to_utf8_str();
};

} // namespace widechar
} // namespace duckdb_odbc

#endif // WIDECHAR_HPP 