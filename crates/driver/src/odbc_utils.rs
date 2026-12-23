//! Helpers shared by the entry points: the writes into application buffers (strings with truncation, fixed-size
//! values, lengths), argument conversions, the catalog queries and the client's UTC offset.

use std::ffi::c_void;

use jiff::{Timestamp, tz::TimeZone};
use odbc_defs::*;

use crate::common::temporal::date;
use crate::common::temporal::interval::{self, MICROS_PER_SEC};
use crate::common::{OdbcResult, utf8_text};

/// The precision of SQL_NUMERIC_STRUCT: ODBC defines its SQL_MAX_NUMERIC_LEN (16) bytes of unscaled value as at most
/// 38 digits. Wider DECIMALs are read and bound as characters.
pub(crate) const MAX_NUMERIC_STRUCT_PRECISION: u8 = 38;

/// Writes `s` as a 0-terminated string into a buffer of `buf_len` bytes, truncated; returns the bytes written, the
/// terminator excluded.
///
/// # Safety
/// `out_buf` must be null or valid for writing `buf_len` bytes.
pub(crate) unsafe fn write_string_utf8(s: &[u8], out_buf: *mut SQLCHAR, buf_len: usize) -> usize {
    if out_buf.is_null() || buf_len == 0 {
        return 0;
    }

    let len_bytes = s.len().min(buf_len - 1);
    // SAFETY: len_bytes + 1 <= buf_len bytes fit the buffer.
    unsafe {
        std::ptr::copy_nonoverlapping(s.as_ptr(), out_buf, len_bytes);
        *out_buf.add(len_bytes) = 0;
    }
    len_bytes
}

/// Writes `utf8_str` as a 0-terminated UTF-16 string into a buffer of `buf_len_bytes` bytes, truncated; returns the
/// units written, the terminator excluded, and the whole UTF-16 conversion.
///
/// # Safety
/// `out_buf` must be null or valid for writing `buf_len_bytes` bytes.
pub(crate) unsafe fn write_string_utf16(
    utf8_str: &str,
    out_buf: *mut SQLWCHAR,
    buf_len_bytes: usize,
) -> (usize, Vec<SQLWCHAR>) {
    let utf16_vec: Vec<SQLWCHAR> = utf8_str.encode_utf16().collect();
    if out_buf.is_null() {
        return (0, utf16_vec);
    }

    let unit = size_of::<SQLWCHAR>();
    let buf_len_even = buf_len_bytes - buf_len_bytes % 2;
    if buf_len_even <= unit {
        if buf_len_even == unit {
            // SAFETY: the buffer holds one unit.
            unsafe { *out_buf = 0 };
        }
        return (0, utf16_vec);
    }

    let len_chars = (utf16_vec.len() * unit).min(buf_len_even - unit) / unit;
    // SAFETY: len_chars + 1 units fit buf_len_even bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(utf16_vec.as_ptr(), out_buf, len_chars);
        *out_buf.add(len_chars) = 0;
    }
    (len_chars, utf16_vec)
}

/// The character width of the strings an entry point writes: UTF-8 for the narrow variant, UTF-16 for the wide one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CharType {
    Narrow,
    Wide,
}

/// Writes `s` as a 0-terminated `char_type` string into a buffer of `buf_len` bytes, truncated; returns the
/// characters written, the terminator excluded, and the length of the whole string in characters.
///
/// # Safety
/// `out_buf` must be null or valid for writing `buf_len` bytes.
pub(crate) unsafe fn write_text(
    s: &str,
    char_type: CharType,
    out_buf: SQLPOINTER,
    buf_len: usize,
) -> (usize, usize) {
    // SAFETY: forwarded from the caller.
    unsafe {
        match char_type {
            CharType::Narrow => (
                write_string_utf8(s.as_bytes(), out_buf.cast(), buf_len),
                s.len(),
            ),
            CharType::Wide => {
                let (written, utf16) = write_string_utf16(s, out_buf.cast(), buf_len);
                (written, utf16.len())
            }
        }
    }
}

/// Stores `val` at `ptr`, which need not be aligned; nothing happens for a null pointer.
///
/// # Safety
/// `ptr` must be null or valid for writing a `T`.
pub(crate) unsafe fn store<T>(ptr: *mut c_void, val: T) {
    // SAFETY: forwarded from the caller.
    unsafe { write_if_not_null(ptr.cast::<T>(), val) };
}

/// Writes `val` to `ptr` unless it is null.
///
/// # Safety
/// `ptr` must be null or valid for writing a `T`.
pub(crate) unsafe fn write_if_not_null<T>(ptr: *mut T, val: T) {
    if !ptr.is_null() {
        // SAFETY: the caller guarantees a writable T.
        unsafe { ptr.write_unaligned(val) };
    }
}

/// Stores a fixed-size attribute value and its size, each when its pointer is not null.
///
/// # Safety
/// `ptr` must be null or valid for writing a `V`, `length_ptr` null or valid for writing an `L`.
pub(crate) unsafe fn store_with_length<V, L: TryFrom<usize>>(
    val: V,
    ptr: SQLPOINTER,
    length_ptr: *mut L,
) {
    // SAFETY: forwarded from the caller.
    unsafe {
        store(ptr, val);
        if let Ok(len) = L::try_from(size_of::<V>()) {
            write_if_not_null(length_ptr, len);
        }
    }
}

pub(crate) fn is_char_type(sql_type: SQLSMALLINT) -> bool {
    matches!(
        sql_type,
        SQL_CHAR
            | SQL_WCHAR
            | SQL_VARCHAR
            | SQL_WVARCHAR
            | SQL_LONGVARCHAR
            | SQL_WLONGVARCHAR
            | SQL_BINARY
    )
}

pub(crate) fn sql_pointer_to_sql_uinteger(value: SQLPOINTER) -> SQLUINTEGER {
    value as usize as SQLUINTEGER
}

/// The bytes of a narrow string argument: `str_len` bytes, or up to the terminator for `SQL_NTS`.
///
/// # Safety
/// `str` must be null, or valid for `str_len` bytes, or 0-terminated when `str_len` is `SQL_NTS`.
pub(crate) unsafe fn convert_sqlchar_to_bytes(str: *const SQLCHAR, str_len: SQLINTEGER) -> Vec<u8> {
    if str.is_null() {
        return Vec::new();
    }
    if str_len == SQL_NTS {
        // SAFETY: an SQL_NTS string is terminated.
        return unsafe { std::ffi::CStr::from_ptr(str.cast()) }
            .to_bytes()
            .to_vec();
    }

    let len = usize::try_from(str_len).unwrap_or(0);
    // SAFETY: the caller guarantees len readable bytes.
    unsafe { std::slice::from_raw_parts(str, len) }.to_vec()
}

/// A narrow string argument as text, with DuckDB's error when it is not UTF-8.
///
/// # Safety
/// As [`convert_sqlchar_to_bytes`].
pub(crate) unsafe fn convert_sqlchar_to_string(
    str: *const SQLCHAR,
    str_len: SQLINTEGER,
) -> OdbcResult<String> {
    // SAFETY: forwarded from the caller.
    let bytes = unsafe { convert_sqlchar_to_bytes(str, str_len) };
    Ok(utf8_text(&bytes)?.to_owned())
}

fn is_ecma_line_terminator(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

// Collapses runs of two or more spaces into one; drops trailing spaces, and leading ones when `trim_leading`.
fn collapse_spaces(s: &str, trim_leading: bool) -> String {
    let body = s.trim_end_matches(' ');
    let body = if trim_leading {
        body.trim_start_matches(' ')
    } else {
        body
    };
    let mut result = String::with_capacity(body.len());
    let mut previous_space = false;
    for c in body.chars() {
        if c == ' ' && previous_space {
            continue;
        }
        previous_space = c == ' ';
        result.push(c);
    }
    result
}

/// An identifier argument with `SQL_ATTR_METADATA_ID` set: a quoted one keeps its case, an unquoted one is
/// upper-cased.
pub(crate) fn get_string_as_identifier(s: &str) -> String {
    let quoted = s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
        && !s.chars().any(is_ecma_line_terminator);
    if quoted {
        collapse_spaces(s, true)
    } else {
        collapse_spaces(s, false).to_ascii_uppercase()
    }
}

/// The SQL condition of a catalog function's pattern (or identifier) argument.
pub(crate) fn parse_string_filter(
    filter_name: &str,
    filter_value: &str,
    sql_attr_metadata_id: SQLUINTEGER,
    coalesce_str: &str,
) -> String {
    let mut filter = if filter_value.is_empty() {
        if coalesce_str.is_empty() {
            format!("COALESCE({filter_name},'') LIKE  '%'")
        } else {
            format!("COALESCE({filter_name},'{coalesce_str}') LIKE '{coalesce_str}'")
        }
    } else if sql_attr_metadata_id == SQL_TRUE as SQLUINTEGER {
        format!("{filter_name}={}", get_string_as_identifier(filter_value))
    } else {
        format!("{filter_name} LIKE '{filter_value}'")
    };
    // Handle escape character passed by Power Query SDK
    filter += " ESCAPE '\\'";
    filter
}

// The query of SQLColumns without its WHERE and ORDER BY clauses.
const DUCKDB_COLUMNS_SELECT: &str = r#"
        SELECT * EXCLUDE (mapping, data_type_no_typmod)
        FROM (
            SELECT NULL::VARCHAR AS "TABLE_CAT",
            SCHEMA_NAME AS "TABLE_SCHEM",
            TABLE_NAME AS "TABLE_NAME",
            COLUMN_NAME AS "COLUMN_NAME",
            MAP {
                'BOOLEAN': 1, -- SQL_CHAR
                'TINYINT': -6, -- SQL_TINYINT
                'UTINYINT': -6, -- SQL_TINYINT
                'SMALLINT': 5, -- SQL_SMALLINT
                'USMALLINT': 5, -- SQL_SMALLINT
                'INTEGER': 4, -- SQL_INTEGER
                'UINTEGER': 4, -- SQL_INTEGER
                'BIGINT': -5, -- SQL_BIGINT
                'UBIGINT': -5, -- SQL_BIGINT
                'HUGEINT': 2, -- SQL_NUMERIC
                'UHUGEINT': 2, -- SQL_NUMERIC
                'FLOAT': 6, -- SQL_FLOAT
                'DOUBLE': 8, -- SQL_DOUBLE
                'DATE': 91, -- SQL_TYPE_DATE
                'TIME': 92, -- SQL_TYPE_TIME
                'VARCHAR': 12, -- SQL_VARCHAR
                'BLOB': -3, -- SQL_VARBINARY
                'INTERVAL': 10, -- SQL_INTERVAL
                'DECIMAL': 2, -- SQL_NUMERIC
                'BIT': -7, -- SQL_BIT
                'LIST': 12 -- SQL_VARCHAR
            } AS mapping,
            STRING_SPLIT(data_type, '(')[1] AS data_type_no_typmod,
            CASE
                -- value 93 is SQL_TIMESTAMP
                WHEN data_type LIKE 'TIMESTAMP%' THEN 93::SMALLINT
                WHEN mapping[data_type_no_typmod] IS NOT NULL THEN mapping[data_type_no_typmod]::SMALLINT
                ELSE data_type_id::SMALLINT
            END AS "DATA_TYPE",
            CASE
                WHEN data_type_no_typmod = 'DECIMAL' THEN 'NUMERIC'
                WHEN data_type LIKE 'TIMESTAMP%' THEN 'TIMESTAMP'
                ELSE data_type_no_typmod
            END AS "TYPE_NAME",
            CASE
                WHEN data_type='DATE' THEN 12
                WHEN data_type='TIME' THEN 15
                WHEN data_type LIKE 'TIMESTAMP%' THEN 26
                WHEN data_type='CHAR'
                    OR data_type='BOOLEAN' THEN 1
                WHEN data_type='VARCHAR'
                    OR data_type='BLOB' THEN character_maximum_length
                WHEN data_type LIKE '%INT%' THEN numeric_precision
                -- numeric_precision is a BIGINT, a DECIMAL can be wider than an INTEGER COLUMN_SIZE can report
                WHEN data_type like 'DECIMAL%' THEN LEAST(numeric_precision, 2147483647)
                WHEN data_type='FLOAT'
                    OR data_type='DOUBLE' THEN numeric_precision
                ELSE NULL
            END::INTEGER AS "COLUMN_SIZE",
            CASE
                WHEN data_type='DATE' THEN 4
                WHEN data_type LIKE 'TIMESTAMP%' THEN 8
                WHEN data_type LIKE 'TIME%' THEN 8 
                WHEN data_type='CHAR'
                    OR data_type='BOOLEAN' THEN 1
                WHEN data_type='VARCHAR'
                    OR data_type='BLOB' THEN 16
                WHEN data_type LIKE '%TINYINT' THEN 1
                WHEN data_type LIKE '%SMALLINT' THEN 2
                WHEN data_type LIKE '%INTEGER' THEN 4
                WHEN data_type LIKE '%BIGINT' THEN 8
                WHEN data_type='HUGEINT' THEN 16
                WHEN data_type like 'DECIMAL%' THEN 16
                WHEN data_type='FLOAT' THEN 4
                WHEN data_type='DOUBLE' THEN 8
                ELSE NULL
            END AS "BUFFER_LENGTH",
            -- numeric_scale is a BIGINT, the scale of a wide DECIMAL can be larger than a SMALLINT holds
            LEAST(numeric_scale, 32767)::SMALLINT AS "DECIMAL_DIGITS",
            numeric_precision_radix::SMALLINT "NUM_PREC_RADIX",
            CASE is_nullable
                WHEN FALSE THEN 0::SMALLINT
                WHEN TRUE THEN 1::SMALLINT
                ELSE 2::SMALLINT
            END AS "NULLABLE",
            '' AS "REMARKS",
            column_default AS "COLUMN_DEF",
            CASE
                WHEN data_type LIKE 'TIMESTAMP%' THEN 93::SMALLINT
                WHEN mapping[data_type_no_typmod] IS NOT NULL THEN mapping[data_type_no_typmod]::SMALLINT
                ELSE data_type_id::SMALLINT
            END AS "SQL_DATA_TYPE",
            CASE
                WHEN data_type='DATE' then 1::SMALLINT
                WHEN data_type LIKE 'TIMESTAMP%' THEN 3::SMALLINT
                WHEN data_type LIKE 'TIME%' THEN 2::SMALLINT
                ELSE NULL::SMALLINT
            END AS "SQL_DATETIME_SUB",
            CASE
                WHEN data_type='%CHAR'
                     OR data_type='BLOB' THEN character_maximum_length
                ELSE NULL
            END AS "CHAR_OCTET_LENGTH",
            column_index AS "ORDINAL_POSITION",
            CASE is_nullable
                WHEN FALSE THEN 'NO'
                WHEN TRUE THEN 'YES'
                ELSE ''
            END AS "IS_NULLABLE"
            FROM duckdb_columns
        )
	"#;

/// The query of SQLColumns.
pub(crate) fn get_query_duckdb_columns(
    catalog_filter: &str,
    schema_filter: &str,
    table_filter: &str,
    column_filter: &str,
) -> String {
    let mut sql_duckdb_columns = String::from(DUCKDB_COLUMNS_SELECT);
    sql_duckdb_columns += " WHERE ";
    for filter in [catalog_filter, schema_filter, table_filter] {
        if !filter.is_empty() {
            sql_duckdb_columns += filter;
            sql_duckdb_columns += " AND ";
        }
    }
    sql_duckdb_columns += column_filter;
    sql_duckdb_columns += r#"
		ORDER BY
			"TABLE_CAT",
			"TABLE_SCHEM",
			"TABLE_NAME",
			"ORDINAL_POSITION"
	"#;
    sql_duckdb_columns
}

/// The query of SQLTables.
pub(crate) fn get_query_duckdb_tables(
    catalog_filter: &str,
    schema_filter: &str,
    table_filter: &str,
    table_type_filter: &str,
) -> String {
    let mut sql_duckdb_tables = String::from(
        r#"
		SELECT
			table_catalog::VARCHAR "TABLE_CAT",
			table_schema::VARCHAR "TABLE_SCHEM",
			table_name::VARCHAR "TABLE_NAME",
			CASE
				WHEN table_type='BASE TABLE'
				THEN 'TABLE'::VARCHAR
				ELSE table_type::VARCHAR
			END "TABLE_TYPE",
			''::VARCHAR "REMARKS"
			FROM information_schema.tables
	"#,
    );
    sql_duckdb_tables +=
        &format!(" WHERE {catalog_filter}\n AND {schema_filter}\n AND {table_filter}");
    if !table_type_filter.is_empty() && table_type_filter != "'%'" {
        sql_duckdb_tables += &format!("\n AND table_type IN ({table_type_filter}) ");
    }
    sql_duckdb_tables += "\n AND table_catalog NOT LIKE '__ducklake_%' ";
    sql_duckdb_tables += "\n ORDER BY TABLE_TYPE, TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME";
    sql_duckdb_tables
}

const SECONDS_PER_400_YEARS: u64 =
    (date::DAYS_PER_400_YEARS * (interval::MICROS_PER_DAY / MICROS_PER_SEC)) as u64;

/// The offset of the client's local time zone from UTC at `utc_micros`, in microseconds.
pub(crate) fn get_utc_offset_micros_from_os(utc_micros: i64) -> i64 {
    utc_offset_micros(&TimeZone::system(), utc_micros)
}

fn utc_offset_micros(time_zone: &TimeZone, utc_micros: i64) -> i64 {
    // truncated toward zero like a C time_t, which picks the side of a transition before 1970
    let seconds = utc_micros / MICROS_PER_SEC;
    // jiff's instants end at the years -9999 and 9999; beyond a zone's transitions its rule repeats every 400 years
    let excess = seconds - seconds.clamp(Timestamp::MIN.as_second(), Timestamp::MAX.as_second());
    let cycles = excess.signum() * excess.unsigned_abs().div_ceil(SECONDS_PER_400_YEARS) as i64;
    let instant = Timestamp::from_second(seconds - cycles * SECONDS_PER_400_YEARS as i64)
        .expect("shifted into jiff's range");
    i64::from(time_zone.to_offset(instant).seconds()) * MICROS_PER_SEC
}

#[cfg(test)]
mod tests {
    use super::*;

    // hours and minutes of the offset
    fn offset(time_zone: &str, utc_micros: i64) -> (i64, i64) {
        let time_zone = TimeZone::get(time_zone).unwrap();
        let minutes = utc_offset_micros(&time_zone, utc_micros) / interval::MICROS_PER_MINUTE;
        (minutes / 60, minutes % 60)
    }

    fn utc(year: i32, month: i32, day: i32, hour: i32, minute: i32, second: i32) -> i64 {
        let days = date::from_date(year, month, day).unwrap();
        let micros = crate::common::temporal::time::from_time(hour, minute, second, 0).unwrap();
        crate::common::temporal::timestamp::from_datetime(days, micros).unwrap()
    }

    #[test]
    fn utc_offset_follows_dst() {
        let new_york = "America/New_York";
        assert_eq!(offset(new_york, utc(2024, 3, 10, 6, 59, 59)), (-5, 0));
        assert_eq!(offset(new_york, utc(2024, 3, 10, 7, 0, 0)), (-4, 0));
        assert_eq!(offset(new_york, utc(2024, 11, 3, 5, 59, 59)), (-4, 0));
        assert_eq!(offset(new_york, utc(2024, 11, 3, 6, 0, 0)), (-5, 0));
        let lord_howe = "Australia/Lord_Howe";
        assert_eq!(offset(lord_howe, utc(2024, 4, 6, 14, 59, 59)), (11, 0));
        assert_eq!(offset(lord_howe, utc(2024, 4, 6, 15, 0, 0)), (10, 30));
        assert_eq!(offset(lord_howe, utc(2024, 10, 5, 15, 29, 59)), (10, 30));
        assert_eq!(offset(lord_howe, utc(2024, 10, 5, 15, 30, 0)), (11, 0));
        assert_eq!(
            offset("Asia/Kolkata", utc(2004, 7, 19, 10, 23, 54)),
            (5, 30)
        );
        // before 1970, half a second before a transition is truncated to the transition
        let dst_start_1969 = utc(1969, 4, 27, 7, 0, 0);
        assert_eq!(offset(new_york, dst_start_1969 - 1_000_000), (-5, 0));
        assert_eq!(offset(new_york, dst_start_1969 - 500_000), (-4, 0));
    }

    #[test]
    fn utc_offset_beyond_jiff_range() {
        let new_york = "America/New_York";
        // the zone's rule for the years after its last transition
        assert_eq!(offset(new_york, utc(9999, 7, 1, 12, 0, 0)), (-4, 0));
        assert_eq!(offset(new_york, utc(12000, 7, 1, 12, 0, 0)), (-4, 0));
        assert_eq!(offset(new_york, utc(12000, 1, 1, 12, 0, 0)), (-5, 0));
        assert_eq!(offset(new_york, utc(200000, 7, 1, 12, 0, 0)), (-4, 0));
        assert_eq!(offset(new_york, i64::MAX), (-5, 0));
        assert_eq!(offset("Australia/Lord_Howe", i64::MAX), (11, 0));
        // local mean time (-4:56:02) before the first transition
        let new_york_lmt = (-4, -56);
        assert_eq!(offset(new_york, utc(-9999, 1, 3, 0, 0, 0)), new_york_lmt);
        assert_eq!(offset(new_york, utc(-20000, 7, 1, 0, 0, 0)), new_york_lmt);
        assert_eq!(offset(new_york, -i64::MAX), new_york_lmt);
    }

    #[test]
    fn get_string_as_identifier_upper_cases_unquoted() {
        assert_eq!(get_string_as_identifier("abc  def  "), "ABC DEF");
        assert_eq!(get_string_as_identifier(" abc"), " ABC");
        assert_eq!(get_string_as_identifier("  \"Abc\"  "), " \"ABC\"");
        assert_eq!(get_string_as_identifier("\" Abc  d \""), "\" Abc d \"");
        assert_eq!(get_string_as_identifier("'x'"), "'x'");
    }

    #[test]
    fn write_string_utf16_truncates_to_even_buffers() {
        let mut buf = [0x55u16; 4];
        let (written, all) = unsafe { write_string_utf16("abcdef", buf.as_mut_ptr(), 7) };
        assert_eq!(written, 2);
        assert_eq!(all.len(), 6);
        assert_eq!(buf, [b'a' as u16, b'b' as u16, 0, 0x55]);
        let (written, _) = unsafe { write_string_utf16("abc", buf.as_mut_ptr(), 2) };
        assert_eq!(written, 0);
        assert_eq!(buf[0], 0);
    }

    #[test]
    fn write_string_utf8_truncates() {
        let mut buf = [0x55u8; 4];
        assert_eq!(
            unsafe { write_string_utf8(b"abcdef", buf.as_mut_ptr(), 4) },
            3
        );
        assert_eq!(&buf, b"abc\0");
        assert_eq!(
            unsafe { write_string_utf8(b"abcdef", buf.as_mut_ptr(), 0) },
            0
        );
    }
}
