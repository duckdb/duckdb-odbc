//! What the driver reports about types and functions: the type table of SQLGetTypeInfo, the SQL type, column size
//! and display size of each DuckDB type, and the functions of SQLGetFunctions.

use duckdb_neo::logical_type::LogicalTypeID;
use odbc_defs::*;

use crate::common::OdbcType;

/// A row of SQLGetTypeInfo. The text fields are SQL literals, e.g. `'CHAR'` or `NULL`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OdbcTypeInfo {
    pub(crate) type_name: &'static str,
    pub(crate) data_type: SQLSMALLINT,
    pub(crate) column_size: SQLINTEGER,
    pub(crate) literal_prefix: &'static str,
    pub(crate) literal_suffix: &'static str,
    pub(crate) create_params: &'static str,
    pub(crate) nullable: SQLSMALLINT,
    pub(crate) case_sensitive: SQLSMALLINT,
    pub(crate) searchable: SQLSMALLINT,
    pub(crate) unsigned_attribute: SQLSMALLINT,
    pub(crate) fixed_prec_scale: SQLSMALLINT,
    pub(crate) auto_unique_value: SQLSMALLINT,
    pub(crate) local_type_name: &'static str,
    pub(crate) minimum_scale: SQLSMALLINT,
    pub(crate) maximum_scale: SQLSMALLINT,
    pub(crate) sql_data_type: SQLSMALLINT,
    pub(crate) sql_datetime_sub: SQLSMALLINT,
    pub(crate) num_prec_radix: SQLINTEGER,
    pub(crate) interval_precision: SQLSMALLINT,
}

const MAX_COLUMN_SIZE: SQLINTEGER = SQLINTEGER::MAX;

// MSDASQL provider uses these values to determine the max string size when accessing DuckDB as linked ODBC source
// from MSSQL. Any values over 8000 (max VARCHAR size in MSSQL without using VARCHAR(MAX)) cause MSDASQL to not be
// able to read strings at all.
const MAX_VARCHAR_COLUMN_SIZE: SQLINTEGER = 8000;
const MAX_VARBINARY_COLUMN_SIZE: SQLINTEGER = MAX_VARCHAR_COLUMN_SIZE;

const BASE_SUPPORTED_FUNCTIONS: &[SQLUSMALLINT] = &[
    SQL_API_SQLALLOCHANDLE,
    SQL_API_SQLFREEHANDLE,
    SQL_API_SQLGETCONNECTATTR,
    SQL_API_SQLSETENVATTR,
    SQL_API_SQLSETCONNECTATTR,
    SQL_API_SQLSETSTMTATTR,
    SQL_API_SQLDRIVERCONNECT,
    SQL_API_SQLCONNECT,
    SQL_API_SQLGETINFO,
    SQL_API_SQLENDTRAN,
    SQL_API_SQLDISCONNECT,
    SQL_API_SQLTABLES,
    SQL_API_SQLCOLUMNS,
    SQL_API_SQLPREPARE,
    SQL_API_SQLEXECDIRECT,
    SQL_API_SQLFREESTMT,
    SQL_API_SQLDESCRIBEPARAM,
    SQL_API_SQLDESCRIBECOL,
    SQL_API_SQLCOLATTRIBUTES,
    SQL_API_SQLFETCHSCROLL,
    SQL_API_SQLROWCOUNT,
    SQL_API_SQLGETDIAGFIELD,
    SQL_API_SQLGETDIAGREC,
    SQL_API_SQLGETFUNCTIONS,
    SQL_API_SQLBINDPARAMETER,
    SQL_API_SQLGETDATA,
    SQL_API_SQLFETCH,
    SQL_API_SQLEXECUTE,
    SQL_API_SQLNUMRESULTCOLS,
    SQL_API_SQLGETTYPEINFO,
    SQL_API_SQLBINDCOL,
    SQL_API_SQLCANCEL,
    SQL_API_SQLNUMPARAMS,
    SQL_API_SQLPARAMDATA,
    SQL_API_SQLPUTDATA,
    SQL_API_SQLMORERESULTS,
    SQL_API_SQLGETSTMTATTR,
];

const ODBC3_EXTRA_SUPPORTED_FUNCTIONS: &[SQLUSMALLINT] = &[
    SQL_API_SQLCLOSECURSOR,
    SQL_API_SQLCOPYDESC,
    SQL_API_SQLDATASOURCES,
    SQL_API_SQLDRIVERS,
    SQL_API_SQLGETCURSORNAME,
    SQL_API_SQLGETDESCFIELD,
    SQL_API_SQLGETENVATTR,
    SQL_API_SQLNATIVESQL,
    SQL_API_SQLSETCURSORNAME,
    SQL_API_SQLSETDESCFIELD,
    SQL_API_SQLSPECIALCOLUMNS,
    SQL_API_SQLSTATISTICS,
    SQL_API_SQLBROWSECONNECT,
    SQL_API_SQLBULKOPERATIONS,
    SQL_API_SQLCOLUMNPRIVILEGES,
    SQL_API_SQLFOREIGNKEYS,
    SQL_API_SQLGETDESCREC,
    SQL_API_SQLPRIMARYKEYS,
    SQL_API_SQLPROCEDURECOLUMNS,
    SQL_API_SQLPROCEDURES,
    SQL_API_SQLSETDESCREC,
    SQL_API_SQLSETPOS,
    SQL_API_SQLTABLEPRIVILEGES,
];

#[allow(clippy::too_many_arguments)]
const fn type_info(
    type_name: &'static str,
    data_type: SQLSMALLINT,
    column_size: SQLINTEGER,
    literal_prefix: &'static str,
    literal_suffix: &'static str,
    create_params: &'static str,
    case_sensitive: SQLSMALLINT,
    searchable: SQLSMALLINT,
    unsigned_attribute: SQLSMALLINT,
    fixed_prec_scale: SQLSMALLINT,
    auto_unique_value: SQLSMALLINT,
    local_type_name: &'static str,
    minimum_scale: SQLSMALLINT,
    maximum_scale: SQLSMALLINT,
    sql_data_type: SQLSMALLINT,
    sql_datetime_sub: SQLSMALLINT,
    num_prec_radix: SQLINTEGER,
) -> OdbcTypeInfo {
    OdbcTypeInfo {
        type_name,
        data_type,
        column_size,
        literal_prefix,
        literal_suffix,
        create_params,
        nullable: SQL_NULLABLE,
        case_sensitive,
        searchable,
        unsigned_attribute,
        fixed_prec_scale,
        auto_unique_value,
        local_type_name,
        minimum_scale,
        maximum_scale,
        sql_data_type,
        sql_datetime_sub,
        num_prec_radix,
        interval_precision: -1,
    }
}

const F: SQLSMALLINT = SQL_FALSE;
const T: SQLSMALLINT = SQL_TRUE;

/// The rows of SQLGetTypeInfo, grouped by `data_type`.
///
/// DECIMAL and NUMERIC report a COLUMN_SIZE and MAXIMUM_SCALE of 38 although the engine has wider DECIMALs: 38 digits
/// is what SQL_NUMERIC_STRUCT, the C type of these SQL types, transfers, so it is the precision an application can use
/// with every C type. A wider DECIMAL column reports its own width (SQLDescribeCol, SQLColAttribute, SQLColumns) and is
/// transferred as characters.
#[rustfmt::skip]
pub(crate) const ODBC_SUPPORTED_SQL_TYPES: &[OdbcTypeInfo] = &[
    type_info("'CHAR'", SQL_CHAR, MAX_COLUMN_SIZE, "''''", "''''", "'length'", T, SQL_SEARCHABLE, -1, F, F, "NULL", -1, -1, SQL_CHAR, -1, -1),
    type_info("'BOOLEAN'", SQL_BIT, 1, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, T, T, F, "'boolean'", -1, -1, SQL_BIT, -1, -1),
    type_info("'TINYINT'", SQL_TINYINT, 3, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_TINYINT, -1, 2),
    type_info("'SMALLINT'", SQL_SMALLINT, 5, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_SMALLINT, -1, 2),
    type_info("'INTEGER'", SQL_INTEGER, 10, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_INTEGER, -1, 2),
    type_info("'BIGINT'", SQL_BIGINT, 19, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_BIGINT, -1, 2),
    type_info("'DATE'", SQL_TYPE_DATE, 10, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, F, "NULL", -1, -1, SQL_TYPE_DATE, SQL_CODE_DATE, -1),
    type_info("'TIME'", SQL_TYPE_TIME, 8, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, F, "NULL", 0, 0, SQL_TYPE_TIME, SQL_CODE_TIME, -1),
    type_info("'TIMESTAMP'", SQL_TYPE_TIMESTAMP, 26, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, F, "NULL", 0, 0, SQL_TYPE_TIMESTAMP, SQL_CODE_TIMESTAMP, -1),
    type_info("'DECIMAL'", SQL_DECIMAL, 38, "''''", "''''", "'precision,scale'", F, SQL_PRED_BASIC, -1, F, F, "NULL", 0, 38, SQL_DECIMAL, -1, 10),
    type_info("'NUMERIC'", SQL_NUMERIC, 38, "''''", "''''", "'precision,scale'", F, SQL_PRED_BASIC, -1, F, F, "NULL", 0, 38, SQL_NUMERIC, -1, 10),
    type_info("'FLOAT'", SQL_FLOAT, 24, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_FLOAT, -1, 2),
    type_info("'DOUBLE'", SQL_DOUBLE, 53, "NULL", "NULL", "NULL", F, SQL_PRED_BASIC, F, F, F, "NULL", 0, 0, SQL_DOUBLE, -1, 2),
    type_info("'VARCHAR'", SQL_VARCHAR, MAX_COLUMN_SIZE, "''''", "''''", "'length'", T, SQL_SEARCHABLE, -1, F, -1, "NULL", -1, -1, SQL_VARCHAR, -1, -1),
    type_info("'VARCHAR'", SQL_WVARCHAR, MAX_COLUMN_SIZE, "''''", "''''", "'length'", T, SQL_SEARCHABLE, -1, F, -1, "NULL", -1, -1, SQL_WVARCHAR, -1, -1),
    type_info("'BLOB'", SQL_VARBINARY, MAX_COLUMN_SIZE, "'x'''", "''''", "'length'", T, SQL_PRED_BASIC, -1, F, F, "NULL", -1, -1, SQL_VARBINARY, -1, -1),
    type_info("'UUID'", SQL_UNKNOWN_TYPE, MAX_COLUMN_SIZE, "''''", "''''", "'length'", T, SQL_PRED_BASIC, -1, F, F, "NULL", -1, -1, SQL_VARCHAR, -1, -1),
    type_info("'INTERVAL YEAR'", SQL_INTERVAL_YEAR, 9, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_YEAR, -1),
    type_info("'INTERVAL MONTH'", SQL_INTERVAL_MONTH, 10, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_MONTH, -1),
    type_info("'INTERVAL DAY'", SQL_INTERVAL_DAY, 5, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_DAY, -1),
    type_info("'INTERVAL HOUR'", SQL_INTERVAL_HOUR, 6, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_HOUR, -1),
    type_info("'INTERVAL MINUTE'", SQL_INTERVAL_MINUTE, 8, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_MINUTE, -1),
    type_info("'INTERVAL SECOND'", SQL_INTERVAL_SECOND, 10, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_SECOND, -1),
    type_info("'INTERVAL YEAR TO MONTH'", SQL_INTERVAL_YEAR_TO_MONTH, 12, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_YEAR_TO_MONTH, -1),
    type_info("'INTERVAL DAY TO HOUR'", SQL_INTERVAL_DAY_TO_HOUR, 8, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_DAY_TO_HOUR, -1),
    type_info("'INTERVAL DAY TO MINUTE'", SQL_INTERVAL_DAY_TO_MINUTE, 11, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_DAY_TO_MINUTE, -1),
    type_info("'INTERVAL DAY TO SECOND'", SQL_INTERVAL_DAY_TO_SECOND, 14, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_DAY_TO_SECOND, -1),
    type_info("'INTERVAL HOUR TO MINUTE'", SQL_INTERVAL_HOUR_TO_MINUTE, 9, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_HOUR_TO_MINUTE, -1),
    type_info("'INTERVAL HOUR TO SECOND'", SQL_INTERVAL_HOUR_TO_SECOND, 12, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_HOUR_TO_SECOND, -1),
    type_info("'INTERVAL MINUTE TO SECOND'", SQL_INTERVAL_MINUTE_TO_SECOND, 12, "''''", "''''", "NULL", F, SQL_PRED_BASIC, -1, F, -1, "NULL", 0, 0, SQL_VARCHAR, SQL_CODE_MINUTE_TO_SECOND, -1),
];

/// The rows of the type table for `data_type`: the first group of consecutive rows with it.
pub(crate) fn find_data_type(data_type: SQLSMALLINT) -> Vec<OdbcTypeInfo> {
    let Some(first) = ODBC_SUPPORTED_SQL_TYPES
        .iter()
        .position(|info| info.data_type == data_type)
    else {
        return Vec::new();
    };
    ODBC_SUPPORTED_SQL_TYPES[first..]
        .iter()
        .take_while(|info| info.data_type == data_type)
        .copied()
        .collect()
}

/// The VALUES rows of the SQLGetTypeInfo query for `vec_types`.
pub(crate) fn write_info_types_to_query_string(vec_types: &[OdbcTypeInfo], query: &mut String) {
    let rows: Vec<String> = vec_types
        .iter()
        .map(|info| {
            format!(
                "(CAST({} AS VARCHAR),CAST({} AS SMALLINT),CAST({} AS INTEGER),CAST({} AS VARCHAR),CAST({} AS VARCHAR),\
                 CAST({} AS VARCHAR),CAST({} AS SMALLINT),CAST({} AS SMALLINT),CAST({} AS SMALLINT),CAST({} AS SMALLINT),\
                 CAST({} AS SMALLINT),CAST({} AS SMALLINT),CAST({} AS VARCHAR),CAST({} AS SMALLINT),CAST({} AS SMALLINT),\
                 CAST({} AS SMALLINT),CAST({} AS SMALLINT),CAST({} AS integer),CAST({} AS SMALLINT))",
                info.type_name,
                info.data_type,
                info.column_size,
                info.literal_prefix,
                info.literal_suffix,
                info.create_params,
                info.nullable,
                info.case_sensitive,
                info.searchable,
                info.unsigned_attribute,
                info.fixed_prec_scale,
                info.auto_unique_value,
                info.local_type_name,
                info.minimum_scale,
                info.maximum_scale,
                info.sql_data_type,
                info.sql_datetime_sub,
                info.num_prec_radix,
                info.interval_precision,
            )
        })
        .collect();
    *query += &rows.join(",");
}

/// The number of `SQLUSMALLINT`s of the `SQL_API_ALL_FUNCTIONS` array of SQLGetFunctions.
pub(crate) const ALL_FUNCTIONS_SIZE: usize = 100;

/// SQLGetFunctions for an ODBC 2 function id or `SQL_API_ALL_FUNCTIONS`.
///
/// # Safety
/// `supported_ptr` must be valid for writing one `SQLUSMALLINT`, or [`ALL_FUNCTIONS_SIZE`] of them for
/// `SQL_API_ALL_FUNCTIONS`.
pub(crate) unsafe fn get_functions(
    function_id: SQLUSMALLINT,
    supported_ptr: *mut SQLUSMALLINT,
) -> SQLRETURN {
    if function_id == SQL_API_ALL_FUNCTIONS {
        // SAFETY: the caller guarantees the array.
        let flags = unsafe { std::slice::from_raw_parts_mut(supported_ptr, ALL_FUNCTIONS_SIZE) };
        flags.fill(SQL_FALSE as SQLUSMALLINT);
        for &function in BASE_SUPPORTED_FUNCTIONS {
            if let Some(flag) = flags.get_mut(usize::from(function)) {
                *flag = SQL_TRUE as SQLUSMALLINT;
            }
        }
        return SQL_SUCCESS;
    }
    let supported = BASE_SUPPORTED_FUNCTIONS.contains(&function_id);
    // SAFETY: the caller guarantees one writable value.
    unsafe { *supported_ptr = if supported { SQL_TRUE } else { SQL_FALSE } as SQLUSMALLINT };
    SQL_SUCCESS
}

/// SQLGetFunctions for `SQL_API_ODBC3_ALL_FUNCTIONS`: a bitmap of the supported functions.
///
/// # Safety
/// `supported_ptr` must be valid for writing `SQL_API_ODBC3_ALL_FUNCTIONS_SIZE` `SQLUSMALLINT`s.
pub(crate) unsafe fn get_functions30(supported_ptr: *mut SQLUSMALLINT) -> SQLRETURN {
    // SAFETY: the caller guarantees the array.
    let flags =
        unsafe { std::slice::from_raw_parts_mut(supported_ptr, SQL_API_ODBC3_ALL_FUNCTIONS_SIZE) };
    flags.fill(0);
    for &function in BASE_SUPPORTED_FUNCTIONS
        .iter()
        .chain(ODBC3_EXTRA_SUPPORTED_FUNCTIONS)
    {
        flags[usize::from(function >> 4)] |= 1 << (function & 0xF);
    }
    SQL_SUCCESS
}

/// The size of a value of the C type `sql_type` in a bound array, -1 for a variable-length type such as a string.
pub(crate) fn pointer_size_of(sql_type: SQLSMALLINT) -> SQLLEN {
    let size = match sql_type {
        SQL_C_SSHORT => size_of::<i16>(),
        SQL_C_USHORT => size_of::<u16>(),
        SQL_C_LONG | SQL_C_SLONG => size_of::<i32>(),
        SQL_C_ULONG => size_of::<u32>(),
        SQL_C_FLOAT => size_of::<f32>(),
        SQL_C_DOUBLE => size_of::<f64>(),
        SQL_C_STINYINT => size_of::<i8>(),
        SQL_C_UTINYINT => size_of::<u8>(),
        SQL_C_SBIGINT => size_of::<i64>(),
        SQL_C_UBIGINT => size_of::<u64>(),
        SQL_C_NUMERIC => size_of::<SQL_NUMERIC_STRUCT>(),
        SQL_C_TYPE_DATE => size_of::<SQL_DATE_STRUCT>(),
        SQL_C_TYPE_TIME => size_of::<SQL_TIME_STRUCT>(),
        SQL_C_TYPE_TIMESTAMP => size_of::<SQL_TIMESTAMP_STRUCT>(),
        SQL_C_INTERVAL_YEAR
        | SQL_C_INTERVAL_MONTH
        | SQL_C_INTERVAL_DAY
        | SQL_C_INTERVAL_HOUR
        | SQL_C_INTERVAL_MINUTE
        | SQL_C_INTERVAL_SECOND
        | SQL_C_INTERVAL_YEAR_TO_MONTH
        | SQL_C_INTERVAL_DAY_TO_HOUR
        | SQL_C_INTERVAL_DAY_TO_MINUTE
        | SQL_C_INTERVAL_DAY_TO_SECOND
        | SQL_C_INTERVAL_HOUR_TO_MINUTE
        | SQL_C_INTERVAL_HOUR_TO_SECOND
        | SQL_C_INTERVAL_MINUTE_TO_SECOND => size_of::<SQL_INTERVAL_STRUCT>(),
        SQL_C_BIT => size_of::<std::ffi::c_char>(),
        _ => return -1,
    };
    size as SQLLEN
}

pub(crate) fn is_numeric_descriptor_field(field_identifier: SQLSMALLINT) -> bool {
    matches!(
        field_identifier,
        SQL_DESC_ALLOC_TYPE
            | SQL_DESC_ARRAY_SIZE
            | SQL_DESC_BIND_TYPE
            | SQL_DESC_COUNT
            | SQL_DESC_AUTO_UNIQUE_VALUE
            | SQL_DESC_CASE_SENSITIVE
            | SQL_DESC_CONCISE_TYPE
            | SQL_DESC_DATETIME_INTERVAL_CODE
            | SQL_DESC_DATETIME_INTERVAL_PRECISION
            | SQL_DESC_DISPLAY_SIZE
            | SQL_DESC_FIXED_PREC_SCALE
            | SQL_DESC_LENGTH
            | SQL_DESC_NULLABLE
            | SQL_DESC_NUM_PREC_RADIX
            | SQL_DESC_OCTET_LENGTH
            | SQL_DESC_PARAMETER_TYPE
            | SQL_DESC_PRECISION
            | SQL_DESC_ROWVER
            | SQL_DESC_SCALE
            | SQL_DESC_SEARCHABLE
            | SQL_DESC_TYPE
            | SQL_DESC_UNNAMED
            | SQL_DESC_UNSIGNED
            | SQL_DESC_UPDATABLE
    )
}

pub(crate) fn is_numeric_info_type(info_type: SQLUSMALLINT) -> bool {
    matches!(
        info_type,
        SQL_ACTIVE_ENVIRONMENTS
            | SQL_AGGREGATE_FUNCTIONS
            | SQL_ALTER_DOMAIN
            | SQL_ALTER_TABLE
            | SQL_ASYNC_DBC_FUNCTIONS
            | SQL_ASYNC_MODE
            | SQL_ASYNC_NOTIFICATION
            | SQL_BATCH_ROW_COUNT
            | SQL_BOOKMARK_PERSISTENCE
            | SQL_CATALOG_LOCATION
            | SQL_CATALOG_USAGE
            | SQL_CONCAT_NULL_BEHAVIOR
            | SQL_CONVERT_BIGINT
            | SQL_CONVERT_BINARY
            | SQL_CONVERT_BIT
            | SQL_CONVERT_CHAR
            | SQL_CONVERT_DATE
            | SQL_CONVERT_DECIMAL
            | SQL_CONVERT_DOUBLE
            | SQL_CONVERT_FLOAT
            | SQL_CONVERT_INTEGER
            | SQL_CONVERT_INTERVAL_YEAR_MONTH
            | SQL_CONVERT_INTERVAL_DAY_TIME
            | SQL_CONVERT_LONGVARBINARY
            | SQL_CONVERT_LONGVARCHAR
            | SQL_CONVERT_NUMERIC
            | SQL_CONVERT_REAL
            | SQL_CONVERT_SMALLINT
            | SQL_CONVERT_TIME
            | SQL_CONVERT_TIMESTAMP
            | SQL_CONVERT_TINYINT
            | SQL_CONVERT_VARBINARY
            | SQL_CONVERT_VARCHAR
            | SQL_CONVERT_FUNCTIONS
            | SQL_CORRELATION_NAME
            | SQL_CREATE_ASSERTION
            | SQL_CREATE_CHARACTER_SET
            | SQL_CREATE_COLLATION
            | SQL_CREATE_DOMAIN
            | SQL_CREATE_SCHEMA
            | SQL_CREATE_TABLE
            | SQL_CREATE_TRANSLATION
            | SQL_CREATE_VIEW
            | SQL_CURSOR_COMMIT_BEHAVIOR
            | SQL_CURSOR_ROLLBACK_BEHAVIOR
            | SQL_CURSOR_SENSITIVITY
            | SQL_DATETIME_LITERALS
            | SQL_DDL_INDEX
            | SQL_DEFAULT_TXN_ISOLATION
            | SQL_DRIVER_AWARE_POOLING_SUPPORTED
            | SQL_DRIVER_HDESC
            | SQL_DRIVER_HSTMT
            | SQL_DROP_ASSERTION
            | SQL_DROP_CHARACTER_SET
            | SQL_DROP_COLLATION
            | SQL_DROP_DOMAIN
            | SQL_DROP_SCHEMA
            | SQL_DROP_TABLE
            | SQL_DROP_TRANSLATION
            | SQL_DROP_VIEW
            | SQL_DYNAMIC_CURSOR_ATTRIBUTES1
            | SQL_DYNAMIC_CURSOR_ATTRIBUTES2
            | SQL_FILE_USAGE
            | SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1
            | SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2
            | SQL_GETDATA_EXTENSIONS
            | SQL_GROUP_BY
            | SQL_IDENTIFIER_CASE
            | SQL_INDEX_KEYWORDS
            | SQL_INFO_SCHEMA_VIEWS
            | SQL_INSERT_STATEMENT
            | SQL_KEYSET_CURSOR_ATTRIBUTES1
            | SQL_KEYSET_CURSOR_ATTRIBUTES2
            | SQL_MAX_ASYNC_CONCURRENT_STATEMENTS
            | SQL_MAX_BINARY_LITERAL_LEN
            | SQL_MAX_CATALOG_NAME_LEN
            | SQL_MAX_CHAR_LITERAL_LEN
            | SQL_MAX_COLUMN_NAME_LEN
            | SQL_MAX_COLUMNS_IN_GROUP_BY
            | SQL_MAX_COLUMNS_IN_INDEX
            | SQL_MAX_COLUMNS_IN_ORDER_BY
            | SQL_MAX_COLUMNS_IN_SELECT
            | SQL_MAX_COLUMNS_IN_TABLE
            | SQL_MAX_CONCURRENT_ACTIVITIES
            | SQL_MAX_CURSOR_NAME_LEN
            | SQL_MAX_DRIVER_CONNECTIONS
            | SQL_MAX_IDENTIFIER_LEN
            | SQL_MAX_INDEX_SIZE
            | SQL_MAX_PROCEDURE_NAME_LEN
            | SQL_MAX_SCHEMA_NAME_LEN
            | SQL_MAX_STATEMENT_LEN
            | SQL_MAX_TABLE_NAME_LEN
            | SQL_MAX_TABLES_IN_SELECT
            | SQL_MAX_USER_NAME_LEN
            | SQL_NON_NULLABLE_COLUMNS
            | SQL_NULL_COLLATION
            | SQL_NUMERIC_FUNCTIONS
            | SQL_OJ_CAPABILITIES
            | SQL_PARAM_ARRAY_ROW_COUNTS
            | SQL_PARAM_ARRAY_SELECTS
            | SQL_POS_OPERATIONS
            | SQL_QUOTED_IDENTIFIER_CASE
            | SQL_SCHEMA_USAGE
            | SQL_SCROLL_OPTIONS
            | SQL_SQL_CONFORMANCE
            | SQL_SQL92_FOREIGN_KEY_DELETE_RULE
            | SQL_SQL92_FOREIGN_KEY_UPDATE_RULE
            | SQL_SQL92_GRANT
            | SQL_SQL92_NUMERIC_VALUE_FUNCTIONS
            | SQL_SQL92_PREDICATES
            | SQL_SQL92_RELATIONAL_JOIN_OPERATORS
            | SQL_SQL92_REVOKE
            | SQL_SQL92_STRING_FUNCTIONS
            | SQL_SQL92_VALUE_EXPRESSIONS
            | SQL_STATIC_CURSOR_ATTRIBUTES1
            | SQL_STATIC_CURSOR_ATTRIBUTES2
            | SQL_STRING_FUNCTIONS
            | SQL_SUBQUERIES
            | SQL_SYSTEM_FUNCTIONS
            | SQL_TIMEDATE_ADD_INTERVALS
            | SQL_TIMEDATE_DIFF_INTERVALS
            | SQL_TIMEDATE_FUNCTIONS
            | SQL_TXN_CAPABLE
            | SQL_TXN_ISOLATION_OPTION
            | SQL_UNION
    )
}

impl OdbcType {
    /// The SQL type the driver reports for the type.
    pub(crate) fn sql_type(&self) -> SQLSMALLINT {
        use LogicalTypeID::*;
        match self.id {
            Boolean => SQL_CHAR,
            TinyInt | UTinyInt => SQL_TINYINT,
            SmallInt | USmallInt => SQL_SMALLINT,
            Integer | UInteger => SQL_INTEGER,
            BigInt | UBigInt => SQL_BIGINT,
            HugeInt | UHugeInt => SQL_NUMERIC,
            Float => SQL_FLOAT,
            Double => SQL_DOUBLE,
            Date => SQL_TYPE_DATE,
            Timestamp | TimestampMs | TimestampSec | TimestampNs | TimestampTz => {
                SQL_TYPE_TIMESTAMP
            }
            Time => SQL_TYPE_TIME,
            Varchar => SQL_VARCHAR,
            Blob | Geometry => SQL_VARBINARY,
            Interval => SQL_INTERVAL,
            Decimal => SQL_DECIMAL,
            List => SQL_VARCHAR,
            Bit => SQL_BIT,
            _ => SQL_UNKNOWN_TYPE,
        }
    }

    /// The digits of the fraction of seconds of a temporal type.
    pub(crate) fn temporal_precision(&self) -> u8 {
        match self.id {
            LogicalTypeID::Time | LogicalTypeID::Timestamp | LogicalTypeID::TimestampTz => 6,
            LogicalTypeID::TimestampMs => 3,
            LogicalTypeID::TimestampSec => 0,
            LogicalTypeID::TimestampNs => 9,
            _ => 0,
        }
    }

    /// See "Column Size" in the ODBC docs.
    pub(crate) fn column_size(&self) -> SQLINTEGER {
        match self.sql_type() {
            SQL_DECIMAL | SQL_NUMERIC => match self.id {
                LogicalTypeID::HugeInt | LogicalTypeID::UHugeInt => 38,
                // the width of a DECIMAL wider than 38 digits is a u32
                _ => self.decimal_width.min(SQLINTEGER::MAX as u32) as SQLINTEGER,
            },
            SQL_BIT => 1,
            SQL_TINYINT => 3,
            SQL_SMALLINT => 5,
            SQL_INTEGER => 10,
            SQL_BIGINT => {
                if self.is_unsigned() {
                    20
                } else {
                    19
                }
            }
            SQL_REAL => 7,
            SQL_FLOAT | SQL_DOUBLE => 15,
            SQL_TYPE_DATE => 10,
            SQL_TYPE_TIME => self.temporal_size(8),
            SQL_TYPE_TIMESTAMP => self.temporal_size(19),
            SQL_VARCHAR => MAX_VARCHAR_COLUMN_SIZE,
            SQL_VARBINARY => MAX_VARBINARY_COLUMN_SIZE,
            _ => 0,
        }
    }

    /// See "Display Size" in the ODBC docs.
    pub(crate) fn display_size(&self) -> SQLINTEGER {
        let unsigned = self.is_unsigned();
        match self.sql_type() {
            SQL_DECIMAL | SQL_NUMERIC => match self.id {
                LogicalTypeID::HugeInt | LogicalTypeID::UHugeInt => 40,
                // the digits, a sign and a decimal point
                _ => (u64::from(self.decimal_width) + 2).min(SQLINTEGER::MAX as u64) as SQLINTEGER,
            },
            SQL_BIT => 1,
            SQL_TINYINT => {
                if unsigned {
                    3
                } else {
                    4
                }
            }
            SQL_SMALLINT => {
                if unsigned {
                    5
                } else {
                    6
                }
            }
            SQL_INTEGER => {
                if unsigned {
                    10
                } else {
                    11
                }
            }
            SQL_BIGINT => 20,
            SQL_REAL => 14,
            SQL_FLOAT | SQL_DOUBLE => 24,
            SQL_TYPE_DATE => 10,
            SQL_TYPE_TIME => self.temporal_size(8),
            SQL_TYPE_TIMESTAMP => self.temporal_size(19),
            SQL_VARCHAR => MAX_VARCHAR_COLUMN_SIZE,
            SQL_VARBINARY => MAX_VARBINARY_COLUMN_SIZE,
            _ => 0,
        }
    }

    fn temporal_size(&self, base: SQLINTEGER) -> SQLINTEGER {
        let precision = SQLINTEGER::from(self.temporal_precision());
        if precision > 0 {
            base + 1 + precision
        } else {
            base
        }
    }
}

/// A width or scale as the SQLSMALLINT that ODBC gives the precision and scale fields: one that does not fit, as that
/// of a wide DECIMAL can, is reported as the largest SQLSMALLINT instead of wrapping around.
pub(crate) fn saturate_to_small_int(value: u64) -> SQLSMALLINT {
    value.min(SQLSMALLINT::MAX as u64) as SQLSMALLINT
}
