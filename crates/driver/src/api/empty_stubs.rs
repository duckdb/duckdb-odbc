//! Catalog functions that return an empty result set of the columns the spec gives them, and functions the driver
//! does not implement (HYC00).

use odbc_defs::*;

use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{convert_handle, convert_hstmt, set_diagnostic_record, try_handle};
use crate::statement_functions;

const PRIMARY_KEYS: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "TABLE_CAT",
	CAST('' AS VARCHAR) AS "TABLE_SCHEM",
	CAST('' AS VARCHAR) AS "TABLE_NAME",
	CAST('' AS VARCHAR) AS "COLUMN_NAME",
	CAST(0 AS SMALLINT) AS "KEY_SEQ",
	CAST('' AS VARCHAR) AS "PK_NAME"
WHERE 1 < 0
"#;

const FOREIGN_KEYS: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "PKTABLE_CAT",
	CAST('' AS VARCHAR) AS "PKTABLE_SCHEM",
	CAST('' AS VARCHAR) AS "PKTABLE_NAME",
	CAST('' AS VARCHAR) AS "PKCOLUMN_NAME",
	CAST('' AS VARCHAR) AS "FKTABLE_CAT",
	CAST('' AS VARCHAR) AS "FKTABLE_SCHEM",
	CAST('' AS VARCHAR) AS "FKTABLE_NAME",
	CAST('' AS VARCHAR) AS "FKCOLUMN_NAME",
	CAST(0 AS SMALLINT) AS "KEY_SEQ",
	CAST(0 AS SMALLINT) AS "UPDATE_RULE",
	CAST(0 AS SMALLINT) AS "DELETE_RULE",
	CAST('' AS VARCHAR) AS "FK_NAME",
	CAST('' AS VARCHAR) AS "PK_NAME",
	CAST(0 AS SMALLINT) AS "DEFERRABILITY"
WHERE 1 < 0
"#;

const PROCEDURE_COLUMNS: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "PROCEDURE_CAT",
	CAST('' AS VARCHAR) AS "PROCEDURE_SCHEM",
	CAST('' AS VARCHAR) AS "PROCEDURE_NAME",
	CAST('' AS VARCHAR) AS "COLUMN_NAME",
	CAST(0 AS SMALLINT) AS "COLUMN_TYPE",
	CAST(0 AS SMALLINT) AS "DATA_TYPE",
	CAST('' AS VARCHAR) AS "TYPE_NAME",
	CAST(0 AS INT) AS "COLUMN_SIZE",
	CAST(0 AS INT) AS "BUFFER_LENGTH",
	CAST(0 AS SMALLINT) AS "DECIMAL_DIGITS",
	CAST(0 AS SMALLINT) AS "NUM_PREC_RADIX",
	CAST(0 AS SMALLINT) AS "NULLABLE",
	CAST('' AS VARCHAR) AS "REMARKS",
	CAST('' AS VARCHAR) AS "COLUMN_DEF",
	CAST(0 AS SMALLINT) AS "SQL_DATA_TYPE",
	CAST(0 AS SMALLINT) AS "SQL_DATETIME_SUB",
	CAST(0 AS INT) AS "CHAR_OCTET_LENGTH",
	CAST(0 AS INT) AS "ORDINAL_POSITION",
	CAST('' AS VARCHAR) AS "IS_NULLABLE"
WHERE 1 < 0
"#;

const PROCEDURES: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "PROCEDURE_CAT",
	CAST('' AS VARCHAR) AS "PROCEDURE_SCHEM",
	CAST('' AS VARCHAR) AS "PROCEDURE_NAME",
	CAST(0 AS INT) AS "NUM_INPUT_PARAMS",
	CAST(0 AS INT) AS "NUM_OUTPUT_PARAMS",
	CAST(0 AS INT) AS "NUM_RESULT_SETS",
	CAST('' AS VARCHAR) AS "REMARKS",
	CAST(0 AS SMALLINT) AS "PROCEDURE_TYPE"
WHERE 1 < 0
"#;

const COLUMN_PRIVILEGES: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "TABLE_CAT",
	CAST('' AS VARCHAR) AS "TABLE_SCHEM",
	CAST('' AS VARCHAR) AS "TABLE_NAME",
	CAST('' AS VARCHAR) AS "COLUMN_NAME",
	CAST('' AS VARCHAR) AS "GRANTOR",
	CAST('' AS VARCHAR) AS "GRANTEE",
	CAST('' AS VARCHAR) AS "PRIVILEGE",
	CAST('' AS VARCHAR) AS "IS_GRANTABLE"
WHERE 1 < 0
"#;

const TABLE_PRIVILEGES: &str = r#"
SELECT
	CAST('' AS VARCHAR) AS "TABLE_CAT",
	CAST('' AS VARCHAR) AS "TABLE_SCHEM",
	CAST('' AS VARCHAR) AS "TABLE_NAME",
	CAST('' AS VARCHAR) AS "GRANTOR",
	CAST('' AS VARCHAR) AS "GRANTEE",
	CAST('' AS VARCHAR) AS "PRIVILEGE",
	CAST('' AS VARCHAR) AS "IS_GRANTABLE"
WHERE 1 < 0
"#;

const SPECIAL_COLUMNS: &str = r#"
SELECT
	CAST(0  AS SMALLINT) AS "SCOPE",
	CAST('' AS VARCHAR ) AS "COLUMN_NAME",
	CAST(0  AS SMALLINT) AS "DATA_TYPE",
	CAST('' AS VARCHAR ) AS "TYPE_NAME",
	CAST(0  AS INT     ) AS "COLUMN_SIZE",
	CAST(0  AS INT     ) AS "BUFFER_LENGTH",
	CAST(0  AS SMALLINT) AS "DECIMAL_DIGITS",
	CAST(0  AS SMALLINT) AS "PSEUDO_COLUMN"
WHERE 1 < 0
"#;

const STATISTICS: &str = r#"
SELECT
	CAST('' AS VARCHAR ) AS "TABLE_CAT",
	CAST('' AS VARCHAR ) AS "TABLE_SCHEM",
	CAST('' AS VARCHAR ) AS "TABLE_NAME",
	CAST(0  AS SMALLINT) AS "NON_UNIQUE",
	CAST('' AS VARCHAR ) AS "INDEX_QUALIFIER",
	CAST('' AS VARCHAR ) AS "INDEX_NAME",
	CAST(0  AS SMALLINT) AS "TYPE",
	CAST(0  AS SMALLINT) AS "ORDINAL_POSITION",
	CAST('' AS VARCHAR ) AS "COLUMN_NAME",
	CAST('' AS CHAR(1) ) AS "ASC_OR_DESC",
	CAST(0  AS INT     ) AS "CARDINALITY",
	CAST(0  AS INT     ) AS "PAGES",
	CAST('' AS VARCHAR ) AS "FILTER_CONDITION"
WHERE 1 < 0
"#;

unsafe fn empty_result(statement_handle: SQLHSTMT, query: &str) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let hstmt = try_handle!(unsafe { convert_hstmt(statement_handle) });
    statement_functions::exec_direct_stmt(hstmt, query)
}

unsafe fn not_implemented(handle: SQLHANDLE, function: &str) -> SQLRETURN {
    // SAFETY: the application passes its handle.
    let hdl = try_handle!(unsafe { convert_handle(handle) });
    set_diagnostic_record(
        hdl,
        SQL_ERROR,
        function,
        &format!("{function} is not implemented"),
        SqlState::ST_HYC00,
        "",
    )
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLPrimaryKeys(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLPrimaryKeys", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PRIMARY_KEYS) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLPrimaryKeysW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLPrimaryKeysW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PRIMARY_KEYS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLForeignKeys(
    statement_handle: SQLHSTMT,
    _pk_catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _pk_schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _pk_table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
    _fk_catalog_name: *mut SQLCHAR,
    _name_length4: SQLSMALLINT,
    _fk_schema_name: *mut SQLCHAR,
    _name_length5: SQLSMALLINT,
    _fk_table_name: *mut SQLCHAR,
    _name_length6: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLForeignKeys", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, FOREIGN_KEYS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLForeignKeysW(
    statement_handle: SQLHSTMT,
    _pk_catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _pk_schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _pk_table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
    _fk_catalog_name: *mut SQLWCHAR,
    _name_length4: SQLSMALLINT,
    _fk_schema_name: *mut SQLWCHAR,
    _name_length5: SQLSMALLINT,
    _fk_table_name: *mut SQLWCHAR,
    _name_length6: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLForeignKeysW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, FOREIGN_KEYS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLProcedureColumns(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _proc_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
    _column_name: *mut SQLCHAR,
    _name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLProcedureColumns", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PROCEDURE_COLUMNS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLProcedureColumnsW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _proc_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
    _column_name: *mut SQLWCHAR,
    _name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLProcedureColumnsW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PROCEDURE_COLUMNS) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLProcedures(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _proc_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLProcedures", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PROCEDURES) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLProceduresW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _proc_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLProceduresW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, PROCEDURES) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColumnPrivileges(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
    _column_name: *mut SQLCHAR,
    _name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLColumnPrivileges", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, COLUMN_PRIVILEGES) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColumnPrivilegesW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
    _column_name: *mut SQLWCHAR,
    _name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLColumnPrivilegesW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, COLUMN_PRIVILEGES) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLTablePrivileges(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLTablePrivileges", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, TABLE_PRIVILEGES) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLTablePrivilegesW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLTablePrivilegesW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, TABLE_PRIVILEGES) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSpecialColumns(
    statement_handle: SQLHSTMT,
    _identifier_type: SQLUSMALLINT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
    _scope: SQLUSMALLINT,
    _nullable: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLSpecialColumns", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, SPECIAL_COLUMNS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSpecialColumnsW(
    statement_handle: SQLHSTMT,
    _identifier_type: SQLUSMALLINT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
    _scope: SQLUSMALLINT,
    _nullable: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLSpecialColumnsW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, SPECIAL_COLUMNS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLStatistics(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLCHAR,
    _name_length3: SQLSMALLINT,
    _unique: SQLUSMALLINT,
    _reserved: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLStatistics", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, STATISTICS) }
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLStatisticsW(
    statement_handle: SQLHSTMT,
    _catalog_name: *mut SQLWCHAR,
    _name_length1: SQLSMALLINT,
    _schema_name: *mut SQLWCHAR,
    _name_length2: SQLSMALLINT,
    _table_name: *mut SQLWCHAR,
    _name_length3: SQLSMALLINT,
    _unique: SQLUSMALLINT,
    _reserved: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLStatisticsW", || {
        // SAFETY: the application passes its handle.
        unsafe { empty_result(statement_handle, STATISTICS) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLNativeSql(
    connection_handle: SQLHDBC,
    _in_statement_text: *mut SQLCHAR,
    _text_length1: SQLINTEGER,
    _out_statement_text: *mut SQLCHAR,
    _buffer_length: SQLINTEGER,
    _text_length2_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLNativeSql", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(connection_handle, "SQLNativeSql") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLNativeSqlW(
    connection_handle: SQLHDBC,
    _in_statement_text: *mut SQLWCHAR,
    _text_length1: SQLINTEGER,
    _out_statement_text: *mut SQLWCHAR,
    _buffer_length: SQLINTEGER,
    _text_length2_ptr: *mut SQLINTEGER,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLNativeSqlW", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(connection_handle, "SQLNativeSql") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLBrowseConnect(
    connection_handle: SQLHDBC,
    _in_connection_string: *mut SQLCHAR,
    _string_length1: SQLSMALLINT,
    _out_connection_string: *mut SQLCHAR,
    _buffer_length: SQLSMALLINT,
    _string_length2_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLBrowseConnect", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(connection_handle, "SQLBrowseConnect") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLBrowseConnectW(
    connection_handle: SQLHDBC,
    _in_connection_string: *mut SQLWCHAR,
    _string_length1: SQLSMALLINT,
    _out_connection_string: *mut SQLWCHAR,
    _buffer_length: SQLSMALLINT,
    _string_length2_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(connection_handle, "SQLBrowseConnectW", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(connection_handle, "SQLBrowseConnect") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLBulkOperations(
    statement_handle: SQLHSTMT,
    _operation: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLBulkOperations", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLBulkOperations") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetPos(
    statement_handle: SQLHSTMT,
    _row_number: SQLSETPOSIROW,
    _operation: SQLUSMALLINT,
    _lock_type: SQLUSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLSetPos", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLSetPos") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetCursorName(
    statement_handle: SQLHSTMT,
    _cursor_name: *mut SQLCHAR,
    _name_length: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLSetCursorName", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLSetCursorName") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLSetCursorNameW(
    statement_handle: SQLHSTMT,
    _cursor_name: *mut SQLWCHAR,
    _name_length: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLSetCursorNameW", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLSetCursorNameW") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetCursorName(
    statement_handle: SQLHSTMT,
    _cursor_name: *mut SQLCHAR,
    _name_length: SQLSMALLINT,
    _length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLGetCursorName", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLGetCursorName") }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLGetCursorNameW(
    statement_handle: SQLHSTMT,
    _cursor_name: *mut SQLWCHAR,
    _name_length: SQLSMALLINT,
    _length_ptr: *mut SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLGetCursorNameW", || {
        // SAFETY: the application passes its handle.
        unsafe { not_implemented(statement_handle, "SQLGetCursorNameW") }
    })
}
