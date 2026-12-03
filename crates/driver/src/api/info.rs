use std::ptr::null_mut;

use odbc_defs::*;

use crate::api_info;
use crate::common::IN_MEMORY_PATH;
use crate::diagnostic::SqlState;
use crate::driver::free_handle;
use crate::entry::guarded_on;
use crate::handle_functions::{
    convert_connection, convert_dbc_before_connection, convert_environment, convert_hstmt,
    set_diagnostic_record, try_handle,
};
use crate::handles::{OdbcHandleDbc, OdbcHandleStmt};
use crate::odbc_utils::{
    store_with_length, write_if_not_null, write_string_utf8, write_string_utf16,
};
use crate::statement_functions;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CharType {
    Narrow,
    Wide,
}

// Written as the C type SQLGetInfo specifies for the info type.
enum InfoValue {
    Str(String),
    UInteger(SQLUINTEGER),
    USmallInt(SQLUSMALLINT),
    SmallInt(SQLSMALLINT),
    // as for SQL_BOOKMARK_PERSISTENCE (bookmarks are not supported)
    Unwritten,
}

// Truncates with 01004; `string_length` gets the length in characters.
unsafe fn write_string_info(
    connection_handle: SQLHDBC,
    s: &str,
    char_type: CharType,
    info_value_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle, a buffer of buffer_length bytes or null, and a writable length or
    // null.
    unsafe {
        let dbc = convert_connection(connection_handle);
        if buffer_length < 0 {
            return match dbc {
                Ok(dbc) => {
                    let dsn = dbc.get_data_source_name();
                    set_diagnostic_record(
                        dbc,
                        SQL_ERROR,
                        "SQLGetInfo",
                        "Invalid string or buffer length",
                        SqlState::ST_HY090,
                        &dsn,
                    )
                }
                Err(_) => SQL_ERROR,
            };
        }
        let (written, len) = match char_type {
            CharType::Narrow => (
                write_string_utf8(s.as_bytes(), info_value_ptr.cast(), buffer_length as usize),
                s.len(),
            ),
            CharType::Wide => {
                let (written, utf16) =
                    write_string_utf16(s, info_value_ptr.cast(), buffer_length as usize);
                (written, utf16.len())
            }
        };
        write_if_not_null(string_length, len as SQLSMALLINT);
        if info_value_ptr.is_null() || written >= len {
            return SQL_SUCCESS;
        }
        // the narrow variant also reports the truncation on a connection that is not connected
        let dbc = match (char_type, dbc) {
            (_, Ok(dbc)) => dbc,
            (CharType::Narrow, Err(_)) => match convert_dbc_before_connection(connection_handle) {
                Ok(dbc) => dbc,
                Err(_) => return SQL_SUCCESS_WITH_INFO,
            },
            (CharType::Wide, Err(_)) => return SQL_SUCCESS,
        };
        let dsn = dbc.get_data_source_name();
        set_diagnostic_record(
            dbc,
            SQL_SUCCESS_WITH_INFO,
            "SQLGetInfo",
            "String data, right truncated",
            SqlState::ST_01004,
            &dsn,
        )
    }
}

// Each keyword is followed by a comma.
unsafe fn reserved_keywords(connection_handle: SQLHDBC) -> Result<String, SQLRETURN> {
    // SAFETY: the application passes its handle; the statement is freed before returning.
    unsafe {
        let dbc: *mut OdbcHandleDbc = convert_dbc_before_connection(connection_handle)?;
        let stmt = OdbcHandleStmt::alloc(dbc);
        let keywords = read_reserved_keywords(stmt);
        free_handle(SQL_HANDLE_STMT, stmt.cast());
        keywords
    }
}

unsafe fn read_reserved_keywords(stmt: *mut OdbcHandleStmt) -> Result<String, SQLRETURN> {
    // SAFETY: stmt was just allocated.
    let hstmt = unsafe { convert_hstmt(stmt.cast())? };
    let ret = statement_functions::exec_direct_stmt(
        hstmt,
        "SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category='reserved'",
    );
    if !SQL_SUCCEEDED(ret) {
        return Err(ret);
    }
    let mut keyword = [0 as SQLCHAR; 100];
    let mut reserved_keywords = String::new();
    loop {
        let ret = statement_functions::fetch_stmt_result(hstmt, SQL_FETCH_NEXT, 0);
        if ret == SQL_NO_DATA {
            break;
        }
        if !SQL_SUCCEEDED(ret) {
            return Err(ret);
        }
        // SAFETY: the buffer has the length passed.
        let ret = unsafe {
            statement_functions::get_data_stmt_result(
                hstmt,
                1,
                SQL_C_CHAR,
                keyword.as_mut_ptr().cast(),
                keyword.len() as SQLLEN,
                null_mut(),
            )
        };
        if !SQL_SUCCEEDED(ret) {
            return Err(ret);
        }
        let len = keyword
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(keyword.len());
        reserved_keywords += &String::from_utf8_lossy(&keyword[..len]);
        reserved_keywords.push(',');
    }
    Ok(reserved_keywords)
}

unsafe fn get_info_internal(
    connection_handle: SQLHDBC,
    info_type: SQLUSMALLINT,
    info_value_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
    char_type: CharType,
) -> SQLRETURN {
    use InfoValue::*;

    // SAFETY: the application passes its handle and buffers.
    unsafe {
        if api_info::is_numeric_info_type(info_type) && info_value_ptr.is_null() {
            let dbc = try_handle!(convert_connection(connection_handle));
            let dsn = dbc.get_data_source_name();
            return set_diagnostic_record(
                dbc,
                SQL_ERROR,
                "SQLGetInfo",
                "Invalid null value pointer for numeric info type.",
                SqlState::ST_HY024,
                &dsn,
            );
        }

        let yes = || Str("Y".to_owned());
        let no = || Str("N".to_owned());

        let value = match info_type {
            SQL_ACCESSIBLE_PROCEDURES => no(),
            SQL_ACCESSIBLE_TABLES => yes(),
            SQL_ACTIVE_ENVIRONMENTS => USmallInt(0),
            SQL_AGGREGATE_FUNCTIONS => UInteger(
                SQL_AF_ALL
                    | SQL_AF_AVG
                    | SQL_AF_COUNT
                    | SQL_AF_DISTINCT
                    | SQL_AF_MAX
                    | SQL_AF_MIN
                    | SQL_AF_SUM,
            ),
            SQL_ALTER_DOMAIN => UInteger(0),
            // the options DuckDB's tables support
            SQL_ALTER_TABLE => UInteger(
                SQL_AT_ADD_COLUMN_COLLATION
                    | SQL_AT_ADD_COLUMN_DEFAULT
                    | SQL_AT_ADD_COLUMN_SINGLE
                    | SQL_AT_ADD_CONSTRAINT
                    | SQL_AT_ADD_TABLE_CONSTRAINT
                    | SQL_AT_DROP_COLUMN_DEFAULT
                    | SQL_AT_SET_COLUMN_DEFAULT,
            ),
            SQL_ASYNC_DBC_FUNCTIONS => UInteger(SQL_ASYNC_DBC_NOT_CAPABLE),
            SQL_ASYNC_MODE => UInteger(SQL_AM_NONE),
            SQL_ASYNC_NOTIFICATION => UInteger(SQL_ASYNC_NOTIFICATION_NOT_CAPABLE),
            SQL_BATCH_ROW_COUNT => UInteger(SQL_BRC_EXPLICIT),
            SQL_BATCH_SUPPORT => UInteger(SQL_BS_SELECT_EXPLICIT | SQL_BS_ROW_COUNT_EXPLICIT),
            SQL_BOOKMARK_PERSISTENCE => Unwritten,
            SQL_CATALOG_LOCATION => USmallInt(SQL_CL_START),
            SQL_CATALOG_NAME => yes(),
            SQL_CATALOG_NAME_SEPARATOR => Str(".".to_owned()),
            SQL_CATALOG_TERM => Str(String::new()),
            SQL_CATALOG_USAGE => UInteger(SQL_CU_DML_STATEMENTS | SQL_CU_TABLE_DEFINITION),
            SQL_COLLATION_SEQ => Str("UTF-8".to_owned()),
            SQL_COLUMN_ALIAS => yes(),
            SQL_CONCAT_NULL_BEHAVIOR => USmallInt(SQL_CB_NON_NULL),
            SQL_CONVERT_TINYINT | SQL_CONVERT_SMALLINT | SQL_CONVERT_INTEGER
            | SQL_CONVERT_BIGINT => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_BIT
                    | SQL_CVT_CHAR
                    | SQL_CVT_DECIMAL
                    | SQL_CVT_DOUBLE
                    | SQL_CVT_FLOAT
                    | SQL_CVT_INTEGER
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_NUMERIC
                    | SQL_CVT_REAL
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_BINARY | SQL_CONVERT_LONGVARBINARY | SQL_CONVERT_VARBINARY => UInteger(
                SQL_CVT_BINARY
                    | SQL_CVT_CHAR
                    | SQL_CVT_LONGVARBINARY
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_VARBINARY
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_BIT => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_BIT
                    | SQL_CVT_CHAR
                    | SQL_CVT_INTEGER
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_CHAR | SQL_CONVERT_VARCHAR | SQL_CONVERT_LONGVARCHAR => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_BINARY
                    | SQL_CVT_BIT
                    | SQL_CVT_CHAR
                    | SQL_CVT_DATE
                    | SQL_CVT_DECIMAL
                    | SQL_CVT_DOUBLE
                    | SQL_CVT_FLOAT
                    | SQL_CVT_INTEGER
                    | SQL_CVT_INTERVAL_DAY_TIME
                    | SQL_CVT_INTERVAL_YEAR_MONTH
                    | SQL_CVT_LONGVARBINARY
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_NUMERIC
                    | SQL_CVT_REAL
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TIME
                    | SQL_CVT_TIMESTAMP
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARBINARY
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_GUID => UInteger(0),
            SQL_CONVERT_DATE => UInteger(
                SQL_CVT_CHAR
                    | SQL_CVT_DATE
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_TIMESTAMP
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_DECIMAL | SQL_CONVERT_NUMERIC => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_CHAR
                    | SQL_CVT_DECIMAL
                    | SQL_CVT_DOUBLE
                    | SQL_CVT_FLOAT
                    | SQL_CVT_INTEGER
                    | SQL_CVT_INTERVAL_DAY_TIME
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_NUMERIC
                    | SQL_CVT_REAL
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_DOUBLE | SQL_CONVERT_REAL | SQL_CONVERT_FLOAT => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_CHAR
                    | SQL_CVT_DECIMAL
                    | SQL_CVT_DOUBLE
                    | SQL_CVT_FLOAT
                    | SQL_CVT_INTEGER
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_NUMERIC
                    | SQL_CVT_REAL
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_INTERVAL_DAY_TIME => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_CHAR
                    | SQL_CVT_INTEGER
                    | SQL_CVT_INTERVAL_DAY_TIME
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TIME
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_INTERVAL_YEAR_MONTH => UInteger(
                SQL_CVT_BIGINT
                    | SQL_CVT_CHAR
                    | SQL_CVT_INTEGER
                    | SQL_CVT_INTERVAL_YEAR_MONTH
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_SMALLINT
                    | SQL_CVT_TINYINT
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_TIME => UInteger(
                SQL_CVT_CHAR
                    | SQL_CVT_INTERVAL_DAY_TIME
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_TIME
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_TIMESTAMP => UInteger(
                SQL_CVT_CHAR
                    | SQL_CVT_DATE
                    | SQL_CVT_LONGVARCHAR
                    | SQL_CVT_TIME
                    | SQL_CVT_TIMESTAMP
                    | SQL_CVT_VARCHAR,
            ),
            SQL_CONVERT_FUNCTIONS => UInteger(SQL_FN_CVT_CAST),
            SQL_CORRELATION_NAME => USmallInt(SQL_CN_ANY),
            // 0: the statement is not supported
            SQL_CONVERT_WCHAR
            | SQL_CONVERT_WLONGVARCHAR
            | SQL_CONVERT_WVARCHAR
            | SQL_CREATE_ASSERTION
            | SQL_CREATE_CHARACTER_SET
            | SQL_CREATE_COLLATION
            | SQL_CREATE_DOMAIN
            | SQL_CREATE_TRANSLATION => UInteger(0),
            SQL_CREATE_SCHEMA => UInteger(SQL_CS_CREATE_SCHEMA),
            SQL_CREATE_TABLE => UInteger(
                SQL_CT_COLUMN_CONSTRAINT
                    | SQL_CT_COLUMN_DEFAULT
                    | SQL_CT_CONSTRAINT_NAME_DEFINITION
                    | SQL_CT_CREATE_TABLE
                    | SQL_CT_LOCAL_TEMPORARY
                    | SQL_CT_TABLE_CONSTRAINT
                    | SQL_CT_COLUMN_COLLATION,
            ),
            SQL_CREATE_VIEW => UInteger(SQL_CV_CREATE_VIEW | SQL_CV_CHECK_OPTION),
            SQL_CURSOR_COMMIT_BEHAVIOR => USmallInt(SQL_CB_PRESERVE),
            SQL_CURSOR_ROLLBACK_BEHAVIOR => USmallInt(SQL_CB_CLOSE),
            SQL_CURSOR_SENSITIVITY => UInteger(SQL_INSENSITIVE as SQLUINTEGER),
            SQL_DATA_SOURCE_NAME => {
                let dbc = try_handle!(convert_connection(connection_handle));
                Str(dbc.get_data_source_name())
            }
            SQL_DATA_SOURCE_READ_ONLY => no(),
            SQL_DATABASE_NAME => {
                let dbc = try_handle!(convert_connection(connection_handle));
                let db_name = dbc.get_database_name();
                Str(if db_name == IN_MEMORY_PATH {
                    String::new()
                } else {
                    db_name
                })
            }
            SQL_DATETIME_LITERALS => UInteger(
                SQL_DL_SQL92_DATE
                    | SQL_DL_SQL92_TIME
                    | SQL_DL_SQL92_TIMESTAMP
                    | SQL_DL_SQL92_INTERVAL_YEAR
                    | SQL_DL_SQL92_INTERVAL_MONTH
                    | SQL_DL_SQL92_INTERVAL_DAY
                    | SQL_DL_SQL92_INTERVAL_HOUR
                    | SQL_DL_SQL92_INTERVAL_MINUTE
                    | SQL_DL_SQL92_INTERVAL_SECOND
                    | SQL_DL_SQL92_INTERVAL_YEAR_TO_MONTH
                    | SQL_DL_SQL92_INTERVAL_DAY_TO_HOUR
                    | SQL_DL_SQL92_INTERVAL_DAY_TO_MINUTE
                    | SQL_DL_SQL92_INTERVAL_DAY_TO_SECOND
                    | SQL_DL_SQL92_INTERVAL_HOUR_TO_MINUTE
                    | SQL_DL_SQL92_INTERVAL_HOUR_TO_SECOND
                    | SQL_DL_SQL92_INTERVAL_MINUTE_TO_SECOND,
            ),
            SQL_DRIVER_NAME | SQL_DBMS_NAME => Str("DuckDB".to_owned()),
            // the engine is part of this process: its version needs no statement
            SQL_DBMS_VER => Str(duckdb_neo::library_version().unwrap_or("").to_owned()),
            SQL_DDL_INDEX => UInteger(0),
            SQL_DEFAULT_TXN_ISOLATION => UInteger(SQL_TXN_SERIALIZABLE),
            SQL_DESCRIBE_PARAMETER => yes(),
            SQL_DM_VER => Str(format!("{SQL_SPEC_MAJOR}.{SQL_SPEC_MINOR}.####.####")),
            SQL_DRIVER_AWARE_POOLING_SUPPORTED => UInteger(SQL_DRIVER_AWARE_POOLING_NOT_CAPABLE),
            SQL_DRIVER_ODBC_VER => Str("03.51".to_owned()),
            SQL_DRIVER_VER => Str("03.51.0000".to_owned()),
            SQL_DROP_ASSERTION | SQL_DROP_CHARACTER_SET | SQL_DROP_COLLATION | SQL_DROP_DOMAIN => {
                UInteger(0)
            }
            SQL_DROP_SCHEMA => UInteger(SQL_DS_DROP_SCHEMA | SQL_DS_CASCADE | SQL_DS_RESTRICT),
            SQL_DROP_TABLE => UInteger(SQL_DT_DROP_TABLE | SQL_DT_CASCADE | SQL_DT_RESTRICT),
            SQL_DROP_TRANSLATION => UInteger(0),
            SQL_DROP_VIEW => UInteger(SQL_DV_DROP_VIEW | SQL_DV_CASCADE | SQL_DV_RESTRICT),
            SQL_DYNAMIC_CURSOR_ATTRIBUTES1 => {
                UInteger(SQL_CA1_ABSOLUTE | SQL_CA1_NEXT | SQL_CA1_RELATIVE)
            }
            SQL_DYNAMIC_CURSOR_ATTRIBUTES2 => UInteger(0),
            SQL_EXPRESSIONS_IN_ORDERBY => yes(),
            SQL_FILE_USAGE => USmallInt(SQL_FILE_NOT_SUPPORTED),
            SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1 => UInteger(SQL_CA1_NEXT),
            SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2 => UInteger(0),
            SQL_GETDATA_EXTENSIONS => {
                UInteger(SQL_GD_ANY_COLUMN | SQL_GD_ANY_ORDER | SQL_GD_BOUND | SQL_GD_BLOCK)
            }
            SQL_GROUP_BY => USmallInt(SQL_GB_NO_RELATION),
            SQL_IDENTIFIER_CASE => USmallInt(SQL_IC_LOWER),
            SQL_IDENTIFIER_QUOTE_CHAR => Str("\"".to_owned()),
            SQL_INDEX_KEYWORDS => UInteger(SQL_IK_NONE),
            SQL_INFO_SCHEMA_VIEWS => UInteger(0),
            SQL_INSERT_STATEMENT => UInteger(SQL_IS_INSERT_LITERALS),
            SQL_INTEGRITY => no(),
            SQL_KEYSET_CURSOR_ATTRIBUTES1 => {
                UInteger(SQL_CA1_ABSOLUTE | SQL_CA1_NEXT | SQL_CA1_RELATIVE)
            }
            SQL_KEYSET_CURSOR_ATTRIBUTES2 => UInteger(0),
            SQL_KEYWORDS => match reserved_keywords(connection_handle) {
                Ok(keywords) => Str(keywords),
                Err(ret) => return ret,
            },
            SQL_LIKE_ESCAPE_CLAUSE => yes(),
            SQL_MAX_ASYNC_CONCURRENT_STATEMENTS
            | SQL_MAX_BINARY_LITERAL_LEN
            | SQL_MAX_CHAR_LITERAL_LEN
            | SQL_MAX_INDEX_SIZE
            | SQL_MAX_ROW_SIZE
            | SQL_MAX_STATEMENT_LEN => UInteger(0),
            SQL_MAX_CATALOG_NAME_LEN
            | SQL_MAX_COLUMN_NAME_LEN
            | SQL_MAX_COLUMNS_IN_GROUP_BY
            | SQL_MAX_COLUMNS_IN_INDEX
            | SQL_MAX_COLUMNS_IN_ORDER_BY
            | SQL_MAX_COLUMNS_IN_SELECT
            | SQL_MAX_COLUMNS_IN_TABLE
            | SQL_MAX_CONCURRENT_ACTIVITIES
            | SQL_MAX_CURSOR_NAME_LEN
            | SQL_MAX_IDENTIFIER_LEN
            | SQL_MAX_PROCEDURE_NAME_LEN
            | SQL_MAX_SCHEMA_NAME_LEN
            | SQL_MAX_TABLE_NAME_LEN
            | SQL_MAX_TABLES_IN_SELECT
            | SQL_MAX_USER_NAME_LEN => USmallInt(0),
            // the maximum number of active connections
            SQL_MAX_DRIVER_CONNECTIONS => USmallInt(1),
            SQL_MAX_ROW_SIZE_INCLUDES_LONG => yes(),
            SQL_MULT_RESULT_SETS => no(),
            SQL_MULTIPLE_ACTIVE_TXN => yes(),
            SQL_NEED_LONG_DATA_LEN => no(),
            SQL_NON_NULLABLE_COLUMNS => USmallInt(SQL_NNC_NON_NULL),
            SQL_NULL_COLLATION => USmallInt(SQL_NC_START),
            SQL_NUMERIC_FUNCTIONS => UInteger(
                SQL_FN_NUM_ABS
                    | SQL_FN_NUM_ACOS
                    | SQL_FN_NUM_ASIN
                    | SQL_FN_NUM_ATAN
                    | SQL_FN_NUM_ATAN2
                    | SQL_FN_NUM_CEILING
                    | SQL_FN_NUM_COS
                    | SQL_FN_NUM_COT
                    | SQL_FN_NUM_DEGREES
                    | SQL_FN_NUM_EXP
                    | SQL_FN_NUM_FLOOR
                    | SQL_FN_NUM_LOG
                    | SQL_FN_NUM_LOG10
                    | SQL_FN_NUM_MOD
                    | SQL_FN_NUM_PI
                    | SQL_FN_NUM_POWER
                    | SQL_FN_NUM_RADIANS
                    | SQL_FN_NUM_ROUND
                    | SQL_FN_NUM_SIGN
                    | SQL_FN_NUM_SIN
                    | SQL_FN_NUM_SQRT
                    | SQL_FN_NUM_TAN,
            ),
            SQL_ODBC_INTERFACE_CONFORMANCE => UInteger(SQL_OIC_CORE),
            SQL_ODBC_API_CONFORMANCE => SmallInt(SQL_OAC_LEVEL1),
            SQL_OJ_CAPABILITIES => UInteger(
                SQL_OJ_LEFT | SQL_OJ_RIGHT | SQL_OJ_FULL | SQL_OJ_INNER | SQL_OJ_ALL_COMPARISON_OPS,
            ),
            SQL_ORDER_BY_COLUMNS_IN_SELECT => yes(),
            SQL_PARAM_ARRAY_ROW_COUNTS => UInteger(SQL_PARC_BATCH),
            SQL_PARAM_ARRAY_SELECTS => UInteger(SQL_PAS_BATCH),
            SQL_POS_OPERATIONS => UInteger(0),
            SQL_PROCEDURE_TERM => Str(String::new()),
            SQL_PROCEDURES => no(),
            SQL_QUOTED_IDENTIFIER_CASE => USmallInt(SQL_IC_SENSITIVE),
            SQL_ROW_UPDATES => no(),
            SQL_SCHEMA_TERM => Str("schema".to_owned()),
            SQL_SCHEMA_USAGE => UInteger(SQL_SU_DML_STATEMENTS | SQL_SU_TABLE_DEFINITION),
            // the info type's own value rather than a bitmask of scroll options
            SQL_SCROLL_OPTIONS => UInteger(SQLUINTEGER::from(SQL_SCROLL_OPTIONS)),
            SQL_SEARCH_PATTERN_ESCAPE => Str("\\".to_owned()),
            SQL_SERVER_NAME => Str(String::new()),
            SQL_SPECIAL_CHARACTERS => Str("!%&'()*+,-./;:<=>?@[]^{}|~".to_owned()),
            SQL_SQL_CONFORMANCE => UInteger(SQL_SC_SQL92_ENTRY),
            SQL_SQL92_DATETIME_FUNCTIONS => {
                UInteger(SQL_SDF_CURRENT_DATE | SQL_SDF_CURRENT_TIME | SQL_SDF_CURRENT_TIMESTAMP)
            }
            SQL_SQL92_FOREIGN_KEY_DELETE_RULE
            | SQL_SQL92_FOREIGN_KEY_UPDATE_RULE
            | SQL_SQL92_GRANT => UInteger(0),
            SQL_SQL92_NUMERIC_VALUE_FUNCTIONS => UInteger(
                SQL_SNVF_BIT_LENGTH | SQL_SNVF_EXTRACT | SQL_SNVF_OCTET_LENGTH | SQL_SNVF_POSITION,
            ),
            SQL_SQL92_PREDICATES => UInteger(
                SQL_SP_BETWEEN
                    | SQL_SP_COMPARISON
                    | SQL_SP_EXISTS
                    | SQL_SP_IN
                    | SQL_SP_ISNOTNULL
                    | SQL_SP_ISNULL
                    | SQL_SP_LIKE,
            ),
            SQL_SQL92_RELATIONAL_JOIN_OPERATORS => UInteger(
                SQL_SRJO_CROSS_JOIN
                    | SQL_SRJO_FULL_OUTER_JOIN
                    | SQL_SRJO_INNER_JOIN
                    | SQL_SRJO_LEFT_OUTER_JOIN
                    | SQL_SRJO_NATURAL_JOIN
                    | SQL_SRJO_RIGHT_OUTER_JOIN,
            ),
            SQL_SQL92_REVOKE => UInteger(0),
            SQL_SQL92_ROW_VALUE_CONSTRUCTOR => UInteger(
                SQL_SRVC_VALUE_EXPRESSION
                    | SQL_SRVC_NULL
                    | SQL_SRVC_DEFAULT
                    | SQL_SRVC_ROW_SUBQUERY,
            ),
            SQL_SQL92_STRING_FUNCTIONS => UInteger(
                SQL_SSF_CONVERT
                    | SQL_SSF_LOWER
                    | SQL_SSF_UPPER
                    | SQL_SSF_SUBSTRING
                    | SQL_SSF_TRIM_BOTH
                    | SQL_SSF_TRIM_LEADING
                    | SQL_SSF_TRIM_TRAILING,
            ),
            SQL_SQL92_VALUE_EXPRESSIONS => {
                UInteger(SQL_SVE_CASE | SQL_SVE_CAST | SQL_SVE_COALESCE | SQL_SVE_NULLIF)
            }
            SQL_STANDARD_CLI_CONFORMANCE => UInteger(0),
            SQL_STATIC_CURSOR_ATTRIBUTES1 => {
                UInteger(SQL_CA1_NEXT | SQL_CA1_ABSOLUTE | SQL_CA1_RELATIVE)
            }
            SQL_STATIC_CURSOR_ATTRIBUTES2 => UInteger(0),
            SQL_STRING_FUNCTIONS => UInteger(
                SQL_FN_STR_ASCII
                    | SQL_FN_STR_BIT_LENGTH
                    | SQL_FN_STR_CONCAT
                    | SQL_FN_STR_LCASE
                    | SQL_FN_STR_LEFT
                    | SQL_FN_STR_LENGTH
                    | SQL_FN_STR_LOCATE
                    | SQL_FN_STR_LTRIM
                    | SQL_FN_STR_REPEAT
                    | SQL_FN_STR_REPLACE
                    | SQL_FN_STR_RIGHT
                    | SQL_FN_STR_RTRIM
                    | SQL_FN_STR_SUBSTRING
                    | SQL_FN_STR_UCASE,
            ),
            SQL_SUBQUERIES => UInteger(
                SQL_SQ_CORRELATED_SUBQUERIES
                    | SQL_SQ_COMPARISON
                    | SQL_SQ_EXISTS
                    | SQL_SQ_IN
                    | SQL_SQ_QUANTIFIED,
            ),
            SQL_SYSTEM_FUNCTIONS => UInteger(0),
            SQL_TABLE_TERM => Str("table".to_owned()),
            SQL_TIMEDATE_ADD_INTERVALS | SQL_TIMEDATE_DIFF_INTERVALS => UInteger(
                SQL_FN_TSI_FRAC_SECOND
                    | SQL_FN_TSI_SECOND
                    | SQL_FN_TSI_MINUTE
                    | SQL_FN_TSI_HOUR
                    | SQL_FN_TSI_DAY
                    | SQL_FN_TSI_WEEK
                    | SQL_FN_TSI_MONTH
                    | SQL_FN_TSI_QUARTER
                    | SQL_FN_TSI_YEAR,
            ),
            SQL_TIMEDATE_FUNCTIONS => UInteger(
                SQL_FN_TD_CURRENT_DATE
                    | SQL_FN_TD_CURRENT_TIME
                    | SQL_FN_TD_CURRENT_TIMESTAMP
                    | SQL_FN_TD_DAYNAME
                    | SQL_FN_TD_DAYOFMONTH
                    | SQL_FN_TD_DAYOFWEEK
                    | SQL_FN_TD_DAYOFYEAR
                    | SQL_FN_TD_EXTRACT
                    | SQL_FN_TD_HOUR
                    | SQL_FN_TD_MINUTE
                    | SQL_FN_TD_MONTH
                    | SQL_FN_TD_MONTHNAME
                    | SQL_FN_TD_NOW
                    | SQL_FN_TD_QUARTER
                    | SQL_FN_TD_SECOND
                    | SQL_FN_TD_WEEK
                    | SQL_FN_TD_YEAR,
            ),
            SQL_TXN_CAPABLE => USmallInt(SQL_TC_ALL),
            SQL_TXN_ISOLATION_OPTION => UInteger(SQL_TXN_SERIALIZABLE),
            SQL_UNION => UInteger(SQL_U_UNION | SQL_U_UNION_ALL),
            SQL_USER_NAME | SQL_XOPEN_CLI_YEAR => Str(String::new()),
            // ODBC 4 info types asked for by Power Query and Power BI
            SQL_DTC_TRANSACTION_COST | SQL_RETURN_ESCAPE_CLAUSE => UInteger(0),
            _ => {
                let dbc = try_handle!(convert_connection(connection_handle));
                let dsn = dbc.get_data_source_name();
                // a success, with a record of the unknown info type
                return set_diagnostic_record(
                    dbc,
                    SQL_SUCCESS,
                    "SQLGetInfo",
                    &format!("Unrecognized attribute: {info_type}"),
                    SqlState::ST_HY092,
                    &dsn,
                );
            }
        };

        match value {
            Str(s) => write_string_info(
                connection_handle,
                &s,
                char_type,
                info_value_ptr,
                buffer_length,
                string_length_ptr,
            ),
            UInteger(v) => {
                store_with_length(v, info_value_ptr, string_length_ptr);
                SQL_SUCCESS
            }
            USmallInt(v) => {
                store_with_length(v, info_value_ptr, string_length_ptr);
                SQL_SUCCESS
            }
            SmallInt(v) => {
                store_with_length(v, info_value_ptr, string_length_ptr);
                SQL_SUCCESS
            }
            Unwritten => SQL_SUCCESS,
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetInfo(
    connection_handle: SQLHDBC,
    info_type: SQLUSMALLINT,
    info_value_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and buffers.
    guarded_on(connection_handle, "SQLGetInfo", || unsafe {
        get_info_internal(
            connection_handle,
            info_type,
            info_value_ptr,
            buffer_length,
            string_length_ptr,
            CharType::Narrow,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetInfoW(
    connection_handle: SQLHDBC,
    info_type: SQLUSMALLINT,
    info_value_ptr: SQLPOINTER,
    buffer_length: SQLSMALLINT,
    string_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLGetInfoW", || {
        // SAFETY: the application passes its handle and buffers.
        unsafe {
            let ret = get_info_internal(
                connection_handle,
                info_type,
                info_value_ptr,
                buffer_length,
                string_length_ptr,
                CharType::Wide,
            );
            // the length in bytes, also scaling what a numeric (or unwritten) value left there
            if SQL_SUCCEEDED(ret) && !string_length_ptr.is_null() {
                let len = string_length_ptr.read_unaligned();
                string_length_ptr
                    .write_unaligned(len.wrapping_mul(size_of::<SQLWCHAR>() as SQLSMALLINT));
            }
            ret
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetFunctions(
    connection_handle: SQLHDBC,
    function_id: SQLUSMALLINT,
    supported_ptr: *mut SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLGetFunctions", || {
        if supported_ptr.is_null() {
            return SQL_ERROR;
        }
        // SAFETY: the application passes an array of the size function_id asks for.
        unsafe {
            if function_id == SQL_API_ODBC3_ALL_FUNCTIONS {
                api_info::get_functions30(supported_ptr)
            } else {
                api_info::get_functions(function_id, supported_ptr)
            }
        }
    })
}

unsafe fn get_type_info_internal(statement_handle: SQLHSTMT, data_type: SQLSMALLINT) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });

    let mut query = String::from("SELECT * FROM (VALUES ");
    if data_type == SQL_ALL_TYPES {
        api_info::write_info_types_to_query_string(api_info::ODBC_SUPPORTED_SQL_TYPES, &mut query);
    } else {
        api_info::write_info_types_to_query_string(
            &api_info::find_data_type(data_type),
            &mut query,
        );
    }
    query += concat!(
        "\n\t) AS odbc_types (\n",
        "\t\t\"TYPE_NAME\",\n",
        "\t\t\"DATA_TYPE\",\n",
        "\t\t\"COLUMN_SIZE\",\n",
        "\t\t\"LITERAL_PREFIX\",\n",
        "\t\t\"LITERAL_SUFFIX\",\n",
        "\t\t\"CREATE_PARAMS\",\n",
        "\t\t\"NULLABLE\",\n",
        "\t\t\"CASE_SENSITIVE\",\n",
        "\t\t\"SEARCHABLE\",\n",
        "\t\t\"UNSIGNED_ATTRIBUTE\",\n",
        "\t\t\"FIXED_PREC_SCALE\",\n",
        "\t\t\"AUTO_UNIQUE_VALUE\",\n",
        "\t\t\"LOCAL_TYPE_NAME\",\n",
        "\t\t\"MINIMUM_SCALE\",\n",
        "\t\t\"MAXIMUM_SCALE\",\n",
        "\t\t\"SQL_DATA_TYPE\",\n",
        "\t\t\"SQL_DATETIME_SUB\",\n",
        "\t\t\"NUM_PREC_RADIX\",\n",
        "\t\t\"INTERVAL_PRECISION\"\n",
        "\t)",
    );
    statement_functions::exec_direct_stmt(hstmt, &query)
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetTypeInfo(
    statement_handle: SQLHSTMT,
    data_type: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    guarded_on(statement_handle, "SQLGetTypeInfo", || unsafe {
        get_type_info_internal(statement_handle, data_type)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetTypeInfoW(
    statement_handle: SQLHSTMT,
    data_type: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    guarded_on(statement_handle, "SQLGetTypeInfoW", || unsafe {
        get_type_info_internal(statement_handle, data_type)
    })
}

unsafe fn driver_manager_only(environment_handle: SQLHENV, function: &str) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let env = try_handle!(unsafe { convert_environment(environment_handle) });
    set_diagnostic_record(
        env,
        SQL_ERROR,
        function,
        "Driver Manager only function",
        SqlState::ST_HY000,
        "",
    )
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDataSources(
    environment_handle: SQLHENV,
    _direction: SQLUSMALLINT,
    _server_name: *mut SQLCHAR,
    _buffer_length1: SQLSMALLINT,
    _name_length1_ptr: *mut SQLSMALLINT,
    _description: *mut SQLCHAR,
    _buffer_length2: SQLSMALLINT,
    _name_length2_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    guarded_on(environment_handle, "SQLDataSources", || unsafe {
        driver_manager_only(environment_handle, "SQLDataSources")
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDataSourcesW(
    environment_handle: SQLHENV,
    _direction: SQLUSMALLINT,
    _server_name: *mut SQLWCHAR,
    _buffer_length1: SQLSMALLINT,
    _name_length1_ptr: *mut SQLSMALLINT,
    _description: *mut SQLWCHAR,
    _buffer_length2: SQLSMALLINT,
    _name_length2_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    guarded_on(environment_handle, "SQLDataSourcesW", || unsafe {
        driver_manager_only(environment_handle, "SQLDataSources")
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLDrivers(
    environment_handle: SQLHENV,
    _direction: SQLUSMALLINT,
    _driver_description: *mut SQLCHAR,
    _buffer_length1: SQLSMALLINT,
    _description_length_ptr: *mut SQLSMALLINT,
    _driver_attributes: *mut SQLCHAR,
    _buffer_length2: SQLSMALLINT,
    _attributes_length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    guarded_on(environment_handle, "SQLDrivers", || unsafe {
        driver_manager_only(environment_handle, "SQLDrivers")
    })
}
