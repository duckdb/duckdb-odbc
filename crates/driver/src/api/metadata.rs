use odbc_defs::*;

use crate::common::{OdbcError, OdbcResult, string_util};
use crate::diagnostic::SqlState;
use crate::entry::guarded_on;
use crate::handle_functions::{convert_hstmt, try_handle};
use crate::handles::OdbcHandleStmt;
use crate::odbc_utils::{
    convert_sqlchar_to_string, get_query_duckdb_columns, get_query_duckdb_tables,
    get_string_as_identifier, parse_string_filter,
};
use crate::statement_functions;
use crate::widechar::Utf16Conv;

const DEFAULT_SCHEMA: &str = "main";

// Tries the patterns in order at each position, as the regular expression `(pattern1|pattern2)` would.
fn replace_alternatives(s: &str, patterns: &[&str], replacement: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if let Some(pattern) = patterns.iter().find(|pattern| rest.starts_with(**pattern)) {
            result += replacement;
            rest = &rest[pattern.len()..];
        } else {
            result.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    result
}

// Replaces each match of the regular expression `,\s*,` by one comma.
fn collapse_empty_list_entries(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if c == ',' {
            let after_space = rest[1..]
                .trim_start_matches(|c: char| c.is_ascii() && string_util::is_space(c as u8));
            if let Some(after_comma) = after_space.strip_prefix(',') {
                result.push(',');
                rest = after_comma;
                continue;
            }
        }
        result.push(c);
        rest = &rest[c.len_utf8()..];
    }
    result
}

// The TableType argument of SQLTables as a SQL list of `information_schema.tables.table_type` values.
fn table_type_list(table_type: &str) -> String {
    // "SYSTEM TABLE" does not exist in DuckDB, but the .NET ODBC driver's GetSchema() asks for it
    let table_type = replace_alternatives(table_type, &["'SYSTEM TABLE'", "SYSTEM TABLE"], "");
    let table_type = collapse_empty_list_entries(&table_type);

    let table_type = replace_alternatives(&table_type, &["'TABLE'", "TABLE"], "'BASE TABLE'");
    let table_type = replace_alternatives(&table_type, &["'VIEW'", "VIEW"], "'VIEW'");
    replace_alternatives(&table_type, &["'%'", "%"], "'%'")
}

// The arguments become part of the query, so text that is not UTF-8 fails as the query text of SQLExecDirect does.
fn refuse_query_text(hstmt: &mut OdbcHandleStmt, error: OdbcError) -> SQLRETURN {
    statement_functions::prepare_query(hstmt);
    hstmt.set_diag(
        SQL_ERROR,
        "SQLExecDirect",
        error.message(),
        SqlState::ST_42000,
    )
}

unsafe fn text_arguments(arguments: [(*const SQLCHAR, SQLSMALLINT); 4]) -> OdbcResult<[String; 4]> {
    let mut texts: [String; 4] = Default::default();
    for (text, (ptr, len)) in texts.iter_mut().zip(arguments) {
        // SAFETY: the application passes strings of the lengths, or terminated.
        *text = unsafe { convert_sqlchar_to_string(ptr, SQLINTEGER::from(len)) }?;
    }
    Ok(texts)
}

// The catalogs: all columns but TABLE_CAT are NULL.
const CATALOGS_QUERY: &str = r#"
SELECT DISTINCT
	CAST(catalog_name AS VARCHAR) AS "TABLE_CAT",
	CAST(NULL         AS VARCHAR) AS "TABLE_SCHEM",
	CAST(NULL         AS VARCHAR) AS "TABLE_NAME",
	CAST(NULL         AS VARCHAR) AS "TABLE_TYPE",
	CAST(NULL         AS VARCHAR) AS "REMARKS"
FROM information_schema.schemata
WHERE catalog_name NOT IN (
	'system',
	'temp')
AND catalog_name NOT LIKE '__ducklake_%'
ORDER BY "TABLE_CAT"
"#;

// The schemas: all columns but TABLE_SCHEM are NULL.
const SCHEMAS_QUERY: &str = r#"
SELECT
	CAST(NULL        AS VARCHAR) AS "TABLE_CAT",
	CAST(schema_name AS VARCHAR) AS "TABLE_SCHEM",
	CAST(NULL        AS VARCHAR) AS "TABLE_NAME",
	CAST(NULL        AS VARCHAR) AS "TABLE_TYPE",
	CAST(NULL        AS VARCHAR) AS "REMARKS"
FROM information_schema.schemata
WHERE catalog_name NOT IN (
	'system',
	'temp')
AND catalog_name NOT LIKE '__ducklake_%'
ORDER BY "TABLE_SCHEM"
"#;

// The table types: all columns but TABLE_TYPE are NULL.
const TABLE_TYPES_QUERY: &str = r#"
SELECT
	CAST(NULL AS VARCHAR) AS "TABLE_CAT",
	CAST(NULL AS VARCHAR) AS "TABLE_SCHEM",
	CAST(NULL AS VARCHAR) AS "TABLE_NAME",
	UNNEST([
		CAST('TABLE' AS VARCHAR),
		CAST('VIEW'  AS VARCHAR)
	]) AS "TABLE_TYPE",
	CAST(NULL AS VARCHAR) AS "REMARKS"
"#;

#[allow(clippy::too_many_arguments)]
unsafe fn tables_internal(
    statement_handle: SQLHSTMT,
    catalog_name: *const SQLCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *const SQLCHAR,
    name_length2: SQLSMALLINT,
    table_name: *const SQLCHAR,
    name_length3: SQLSMALLINT,
    table_type: *const SQLCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    unsafe {
        let hstmt = try_handle!(convert_hstmt(statement_handle));
        let metadata_id = hstmt.dbc().sql_attr_metadata_id;

        let arguments = text_arguments([
            (catalog_name, name_length1),
            (schema_name, name_length2),
            (table_name, name_length3),
            (table_type, name_length4),
        ]);
        let [catalog_n, schema_n, table_n, table_tp] = match arguments {
            Ok(arguments) => arguments,
            Err(error) => return refuse_query_text(hstmt, error),
        };
        let catalog_filter = parse_string_filter("\"TABLE_CAT\"", &catalog_n, metadata_id, "");
        let schema_filter = parse_string_filter("\"TABLE_SCHEM\"", &schema_n, metadata_id, "");
        let table_filter = parse_string_filter("\"TABLE_NAME\"", &table_n, metadata_id, "");

        // Excel passes CatalogName=SQL_ALL_CATALOGS and TableType="TABLE,VIEW" to list tables, against the special
        // cases of the spec, so these also check for an empty TableType
        let tables_query = if catalog_n == SQL_ALL_CATALOGS
            && schema_n.is_empty()
            && table_n.is_empty()
            && table_tp.is_empty()
        {
            CATALOGS_QUERY.to_owned()
        } else if schema_n == SQL_ALL_SCHEMAS
            && catalog_n.is_empty()
            && table_n.is_empty()
            && table_tp.is_empty()
        {
            SCHEMAS_QUERY.to_owned()
        } else if table_tp == SQL_ALL_TABLE_TYPES
            && catalog_n.is_empty()
            && schema_n.is_empty()
            && table_n.is_empty()
        {
            TABLE_TYPES_QUERY.to_owned()
        } else {
            get_query_duckdb_tables(
                &catalog_filter,
                &schema_filter,
                &table_filter,
                &table_type_list(&table_tp),
            )
        };

        statement_functions::exec_direct_stmt(hstmt, &tables_query)
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLTables(
    statement_handle: SQLHSTMT,
    catalog_name: *mut SQLCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *mut SQLCHAR,
    name_length2: SQLSMALLINT,
    table_name: *mut SQLCHAR,
    name_length3: SQLSMALLINT,
    table_type: *mut SQLCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    guarded_on(statement_handle, "SQLTables", || unsafe {
        tables_internal(
            statement_handle,
            catalog_name,
            name_length1,
            schema_name,
            name_length2,
            table_name,
            name_length3,
            table_type,
            name_length4,
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLTablesW(
    statement_handle: SQLHSTMT,
    catalog_name: *mut SQLWCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *mut SQLWCHAR,
    name_length2: SQLSMALLINT,
    table_name: *mut SQLWCHAR,
    name_length3: SQLSMALLINT,
    table_type: *mut SQLWCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLTablesW", || {
        // SAFETY: the application passes its handle and strings.
        unsafe {
            let mut catalog_name = Utf16Conv::new(catalog_name, SQLLEN::from(name_length1));
            let mut schema_name = Utf16Conv::new(schema_name, SQLLEN::from(name_length2));
            let mut table_name = Utf16Conv::new(table_name, SQLLEN::from(name_length3));
            let mut table_type = Utf16Conv::new(table_type, SQLLEN::from(name_length4));
            tables_internal(
                statement_handle,
                catalog_name.utf8_str(),
                catalog_name.utf8_len_smallint(),
                schema_name.utf8_str(),
                schema_name.utf8_len_smallint(),
                table_name.utf8_str(),
                table_name.utf8_len_smallint(),
                table_type.utf8_str(),
                table_type.utf8_len_smallint(),
            )
        }
    })
}

#[allow(clippy::too_many_arguments)]
unsafe fn columns_internal(
    statement_handle: SQLHSTMT,
    catalog_name: *const SQLCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *const SQLCHAR,
    name_length2: SQLSMALLINT,
    table_name: *const SQLCHAR,
    name_length3: SQLSMALLINT,
    column_name: *const SQLCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    unsafe {
        let hstmt = try_handle!(convert_hstmt(statement_handle));
        let metadata_id = hstmt.dbc().sql_attr_metadata_id;

        let arguments = text_arguments([
            (catalog_name, name_length1),
            (schema_name, name_length2),
            (table_name, name_length3),
            (column_name, name_length4),
        ]);
        let [catalog_n, schema_n, table_n, column_n] = match arguments {
            Ok(arguments) => arguments,
            Err(error) => return refuse_query_text(hstmt, error),
        };
        let catalog_filter = if catalog_n.is_empty() {
            "\"TABLE_CAT\" IS NULL".to_owned()
        } else if metadata_id == SQL_TRUE as SQLUINTEGER {
            format!("\"TABLE_CAT\"={}", get_string_as_identifier(&catalog_n))
        } else {
            String::new()
        };

        let schema_filter =
            parse_string_filter("\"TABLE_SCHEM\"", &schema_n, metadata_id, DEFAULT_SCHEMA);

        let table_filter = parse_string_filter("\"TABLE_NAME\"", &table_n, metadata_id, "");

        let column_filter = parse_string_filter("\"COLUMN_NAME\"", &column_n, metadata_id, "");

        let sql_columns = get_query_duckdb_columns(
            &catalog_filter,
            &schema_filter,
            &table_filter,
            &column_filter,
        );
        let ret = statement_functions::exec_direct_stmt(hstmt, &sql_columns);
        if !SQL_SUCCEEDED(ret) {
            return ret;
        }
        SQL_SUCCESS
    }
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColumns(
    statement_handle: SQLHSTMT,
    catalog_name: *mut SQLCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *mut SQLCHAR,
    name_length2: SQLSMALLINT,
    table_name: *mut SQLCHAR,
    name_length3: SQLSMALLINT,
    column_name: *mut SQLCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    // SAFETY: the application passes its handle and strings.
    guarded_on(statement_handle, "SQLColumns", || unsafe {
        columns_internal(
            statement_handle,
            catalog_name,
            name_length1,
            schema_name,
            name_length2,
            table_name,
            name_length3,
            column_name,
            name_length4,
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn SQLColumnsW(
    statement_handle: SQLHSTMT,
    catalog_name: *mut SQLWCHAR,
    name_length1: SQLSMALLINT,
    schema_name: *mut SQLWCHAR,
    name_length2: SQLSMALLINT,
    table_name: *mut SQLWCHAR,
    name_length3: SQLSMALLINT,
    column_name: *mut SQLWCHAR,
    name_length4: SQLSMALLINT,
) -> SQLRETURN {
    guarded_on(statement_handle, "SQLColumnsW", || {
        // SAFETY: the application passes its handle and strings.
        unsafe {
            let mut catalog_name = Utf16Conv::new(catalog_name, SQLLEN::from(name_length1));
            let mut schema_name = Utf16Conv::new(schema_name, SQLLEN::from(name_length2));
            let mut table_name = Utf16Conv::new(table_name, SQLLEN::from(name_length3));
            let mut column_name = Utf16Conv::new(column_name, SQLLEN::from(name_length4));
            columns_internal(
                statement_handle,
                catalog_name.utf8_str(),
                catalog_name.utf8_len_smallint(),
                schema_name.utf8_str(),
                schema_name.utf8_len_smallint(),
                table_name.utf8_str(),
                table_name.utf8_len_smallint(),
                column_name.utf8_str(),
                column_name.utf8_len_smallint(),
            )
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_type_list_maps_odbc_table_types() {
        assert_eq!(table_type_list("TABLE,VIEW"), "'BASE TABLE','VIEW'");
        assert_eq!(table_type_list("'TABLE','VIEW'"), "'BASE TABLE','VIEW'");
        assert_eq!(
            table_type_list("'TABLE','SYSTEM TABLE','VIEW'"),
            "'BASE TABLE','VIEW'"
        );
        assert_eq!(table_type_list("SYSTEM TABLE, TABLE"), ", 'BASE TABLE'");
        assert_eq!(table_type_list("%"), "'%'");
        assert_eq!(table_type_list("'%'"), "'%'");
        assert_eq!(table_type_list(""), "");
    }

    #[test]
    fn collapse_empty_list_entries_is_not_overlapping() {
        assert_eq!(collapse_empty_list_entries("a,,b"), "a,b");
        assert_eq!(collapse_empty_list_entries("a, \t,b"), "a,b");
        assert_eq!(collapse_empty_list_entries(",,,"), ",,");
        assert_eq!(collapse_empty_list_entries("a,b"), "a,b");
    }
}
