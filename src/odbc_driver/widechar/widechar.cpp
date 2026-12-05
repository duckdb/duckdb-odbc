
#include "widechar.hpp"

#include <limits>

#define UTF_CPP_CPLUSPLUS 199711L
#include "utf8.h"

#include "duckdb_odbc.hpp"

#include "widechar_utf16.hpp"

namespace duckdb_odbc {
namespace widechar {

static const uint32_t invalid_char_replacement = 0xfffd;
static const size_t utf8_byte_len_coef = 3;

std::vector<SQLCHAR> utf16_to_utf8_lenient(const SQLWCHAR *in_buf, size_t in_buf_len,
                                           const SQLWCHAR **first_invalid_char) {
	std::vector<SQLCHAR> res;
	auto res_bi = std::back_inserter(res);

	const SQLWCHAR *in_buf_end = in_buf + in_buf_len;
	const SQLWCHAR *first_invalid_found = utf16_find_invalid(in_buf, in_buf_end);

	if (first_invalid_found == in_buf_end) {
		utf8::unchecked::utf16to8(in_buf, in_buf_end, res_bi);
		if (first_invalid_char != nullptr) {
			*first_invalid_char = nullptr;
		}
	} else {
		std::vector<SQLWCHAR> replaced;
		auto replaced_bi = std::back_inserter(replaced);
		utf16_replace_invalid(in_buf, in_buf_end, replaced_bi, invalid_char_replacement);
		utf8::unchecked::utf16to8(replaced.begin(), replaced.end(), res_bi);
		if (first_invalid_char != nullptr) {
			*first_invalid_char = first_invalid_found;
		}
	}

	return res;
}

std::vector<SQLWCHAR> utf8_to_utf16_lenient(const SQLCHAR *in_buf, size_t in_buf_len,
                                            const SQLCHAR **first_invalid_char) {
	std::vector<SQLWCHAR> res;
	auto res_bi = std::back_inserter(res);

	const SQLCHAR *in_buf_end = in_buf + in_buf_len;
	const SQLCHAR *first_invalid_found = utf8::find_invalid(in_buf, in_buf_end);

	if (first_invalid_found == in_buf_end) {
		utf8::unchecked::utf8to16(in_buf, in_buf_end, res_bi);
		if (first_invalid_char != nullptr) {
			*first_invalid_char = nullptr;
		}
	} else {
		std::vector<SQLCHAR> replaced;
		auto replaced_bi = std::back_inserter(replaced);
		utf8::replace_invalid(in_buf, in_buf_end, replaced_bi, invalid_char_replacement);
		utf8::unchecked::utf8to16(replaced.begin(), replaced.end(), res_bi);
		if (first_invalid_char != nullptr) {
			*first_invalid_char = first_invalid_found;
		}
	}

	return res;
}

size_t utf16_length(const SQLWCHAR *buf) {
	if (!buf) {
		return 0;
	}

	const SQLWCHAR *ptr = buf;
	while (*ptr != 0) {
		ptr++;
	}

	return static_cast<size_t>(ptr - buf);
}

size_t utf16_length(const std::string &utf8_str) {
	if (utf8_str.length() == 0) {
		return 0;
	}
	auto wstr = utf8_to_utf16_lenient(reinterpret_cast<const SQLCHAR *>(utf8_str.c_str()), utf8_str.length());
	return wstr.size();
}

std::vector<SQLCHAR> utf8_alloc_out_vec(SQLSMALLINT utf16_len) {
	std::vector<SQLCHAR> vec;
	size_t utf8_len_sizet = static_cast<size_t>(utf16_len) * utf8_byte_len_coef;
	size_t utf8_len_max = static_cast<size_t>(std::numeric_limits<SQLSMALLINT>::max());
	vec.resize(std::min(utf8_len_sizet, utf8_len_max));
	return vec;
}

size_t utf16_write_str(SQLRETURN ret, const std::vector<SQLCHAR> &utf8_vec, SQLWCHAR *utf16_str_out,
                       SQLLEN buffer_len_chars) {
	// DB operation failed
	if (!SQL_SUCCEEDED(ret)) {
		return 0;
	}

	// No data to write
	if (utf8_vec.size() == 0 || buffer_len_chars <= 0) {
		return 0;
	}

	// Find out the first NULL terminator
	size_t len_utf8 = std::strlen(reinterpret_cast<const char *>(utf8_vec.data()));

	// Write out empty string
	if (len_utf8 == 0 || buffer_len_chars == 1) {
		if (utf16_str_out != nullptr) {
			utf16_str_out[0] = 0;
		}
		return 0;
	}

	// Convert and write UTF-16 string
	auto utf16_vec = duckdb_odbc::widechar::utf8_to_utf16_lenient(utf8_vec.data(), len_utf8);
	size_t len_chars = std::min(utf16_vec.size(), static_cast<size_t>(buffer_len_chars - 1));
	if (utf16_str_out != nullptr) {
		std::memcpy(utf16_str_out, utf16_vec.data(), len_chars * sizeof(SQLWCHAR));
		utf16_str_out[len_chars] = 0;
	}

	return len_chars;
}

static bool is_ascii(const std::string &str) {
	const char *buf = str.data();
	size_t len = str.length();
	size_t i = 0;
	for (; i + sizeof(uint64_t) <= len; i += sizeof(uint64_t)) {
		uint64_t word;
		std::memcpy(&word, buf + i, sizeof(uint64_t));
		if ((word & 0x8080808080808080ULL) != 0) {
			return false;
		}
	}
	for (; i < len; i++) {
		if ((static_cast<unsigned char>(buf[i]) & 0x80) != 0) {
			return false;
		}
	}
	return true;
}

#ifdef _WIN32

// The conversion functions of Windows take the lengths as ints
static const size_t codepage_max_len = static_cast<size_t>(std::numeric_limits<int>::max());

uint32_t codepage_system() {
	return static_cast<uint32_t>(GetACP());
}

static bool codepage_valid(uint32_t codepage) {
	return IsValidCodePage(codepage) != 0;
}

static bool utf16_to_codepage(uint32_t codepage, const std::vector<SQLWCHAR> &in, std::string &out) {
	out.clear();
	if (in.empty()) {
		return true;
	}
	if (in.size() > codepage_max_len) {
		return false;
	}
	auto in_buf = reinterpret_cast<const wchar_t *>(in.data());
	int in_len = static_cast<int>(in.size());
	// Characters that the code page does not have are replaced with its default character, once for each UTF-16 code
	// unit. They are not replaced with a similar character ("best fit"), which could turn data into characters that
	// mean something to the application, such as a fullwidth apostrophe into an apostrophe.
	DWORD flags = WC_NO_BEST_FIT_CHARS;
	int out_len = WideCharToMultiByte(codepage, flags, in_buf, in_len, nullptr, 0, nullptr, nullptr);
	if (out_len <= 0 && GetLastError() == ERROR_INVALID_FLAGS) {
		// some code pages, such as GB18030 and the ISO-2022 ones, take no flags
		flags = 0;
		out_len = WideCharToMultiByte(codepage, flags, in_buf, in_len, nullptr, 0, nullptr, nullptr);
	}
	if (out_len <= 0) {
		return false;
	}
	out.resize(static_cast<size_t>(out_len));
	int written = WideCharToMultiByte(codepage, flags, in_buf, in_len, &out[0], out_len, nullptr, nullptr);
	if (written <= 0) {
		return false;
	}
	out.resize(static_cast<size_t>(written));
	return true;
}

static bool codepage_to_utf16(uint32_t codepage, const std::string &in, std::vector<SQLWCHAR> &out) {
	out.clear();
	if (in.empty()) {
		return true;
	}
	if (in.length() > codepage_max_len) {
		return false;
	}
	int in_len = static_cast<int>(in.length());
	int out_len = MultiByteToWideChar(codepage, 0, in.data(), in_len, nullptr, 0);
	if (out_len <= 0) {
		return false;
	}
	out.resize(static_cast<size_t>(out_len));
	int written = MultiByteToWideChar(codepage, 0, in.data(), in_len, reinterpret_cast<wchar_t *>(out.data()), out_len);
	if (written <= 0) {
		return false;
	}
	out.resize(static_cast<size_t>(written));
	return true;
}

#else // !_WIN32

uint32_t codepage_system() {
	return CODEPAGE_UTF8;
}

static bool codepage_valid(uint32_t) {
	return false;
}

static bool utf16_to_codepage(uint32_t, const std::vector<SQLWCHAR> &, std::string &) {
	return false;
}

static bool codepage_to_utf16(uint32_t, const std::string &, std::vector<SQLWCHAR> &) {
	return false;
}

#endif // _WIN32

bool codepage_supported(uint32_t codepage) {
	if (codepage == CODEPAGE_UTF8) {
		return true;
	}
	if (!codepage_valid(codepage)) {
		return false;
	}
	// ASCII strings are not converted, so the code page must leave ASCII as is in both directions
	std::string ascii;
	std::vector<SQLWCHAR> ascii_utf16;
	for (int ch = 1; ch < 0x80; ch++) {
		ascii.push_back(static_cast<char>(ch));
		ascii_utf16.push_back(static_cast<SQLWCHAR>(ch));
	}
	std::string converted;
	std::vector<SQLWCHAR> converted_utf16;
	return utf16_to_codepage(codepage, ascii_utf16, converted) && converted == ascii &&
	       codepage_to_utf16(codepage, ascii, converted_utf16) && converted_utf16 == ascii_utf16;
}

bool utf8_to_codepage(uint32_t codepage, std::string &str) {
	if (codepage == CODEPAGE_UTF8 || is_ascii(str)) {
		return true;
	}
	auto utf16_vec = utf8_to_utf16_lenient(reinterpret_cast<const SQLCHAR *>(str.data()), str.length());
	std::string converted;
	if (!utf16_to_codepage(codepage, utf16_vec, converted)) {
		return false;
	}
	str = std::move(converted);
	return true;
}

bool codepage_to_utf8(uint32_t codepage, std::string &str) {
	if (codepage == CODEPAGE_UTF8 || is_ascii(str)) {
		return true;
	}
	std::vector<SQLWCHAR> utf16_vec;
	if (!codepage_to_utf16(codepage, str, utf16_vec)) {
		return false;
	}
	auto utf8_vec = utf16_to_utf8_lenient(utf16_vec.data(), utf16_vec.size());
	str.assign(reinterpret_cast<const char *>(utf8_vec.data()), utf8_vec.size());
	return true;
}

utf16_conv::utf16_conv(SQLWCHAR *utf16_str, SQLLEN utf16_str_len) {
	this->utf16_str = utf16_str;
	if (utf16_str_len == SQL_NTS) {
		this->utf16_len = utf16_length(utf16_str);
	} else {
		this->utf16_len = static_cast<size_t>(utf16_str_len);
	}
	if (utf16_str == nullptr) {
		this->utf8_vec = std::vector<SQLCHAR>();
		this->utf8_vec.push_back(0);
		this->utf8_str = nullptr;
	} else {
		this->utf8_vec = utf16_to_utf8_lenient(utf16_str, this->utf16_len);
		this->utf8_vec.push_back(0);
		this->utf8_str = this->utf8_vec.data();
	}
}

utf16_conv::utf16_conv(utf16_conv &&other)
    : utf16_str(other.utf16_str), utf16_len(other.utf16_len), utf8_vec(std::move(other.utf8_vec)),
      utf8_str(other.utf8_str) {
}

utf16_conv &utf16_conv::operator=(utf16_conv &&other) {
	this->utf16_str = other.utf16_str;
	this->utf16_len = other.utf16_len;
	this->utf8_vec = std::move(other.utf8_vec);
	this->utf8_str = other.utf8_str;
	return *this;
}

size_t utf16_conv::utf8_len() {
	return this->utf8_vec.size() - 1;
}

template <typename INT_TYPE>
static INT_TYPE utf16_conv_utf8_len_internal(utf16_conv &conv) {
	size_t len = conv.utf8_len();
	size_t max = static_cast<size_t>(std::numeric_limits<INT_TYPE>::max());
	return static_cast<INT_TYPE>(len > max ? max : len);
}

SQLSMALLINT utf16_conv::utf8_len_smallint() {
	return utf16_conv_utf8_len_internal<SQLSMALLINT>(*this);
}

SQLINTEGER utf16_conv::utf8_len_int() {
	return utf16_conv_utf8_len_internal<int32_t>(*this);
}

std::string utf16_conv::to_utf8_str() {
	auto data = reinterpret_cast<const char *>(this->utf8_vec.data());
	auto len = this->utf8_vec.size() - 1;
	return std::string(data, len);
}

} // namespace widechar
} // namespace duckdb_odbc
