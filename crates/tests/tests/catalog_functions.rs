// Tests the catalog functions SQLGetTypeInfo, SQLTables, SQLColumns and SQLGetInfo.

use std::collections::BTreeMap;
use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// A fetch of a catalog result may warn (07006) about a value it could not convert.
#[track_caller]
fn check_catalog_fetch(ret: SQLRETURN, hstmt: SQLHSTMT) {
    if ret == SQL_SUCCESS_WITH_INFO {
        let mut state = String::new();
        let mut message = String::new();
        access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
        assert_eq!(state, "07006");
        assert!(message.contains("Invalid Input Error"), "{message}");
    } else {
        odbc_check(ret, "SQLFetch", hstmt);
    }
}

fn metadata(col_name: &str, col_type: SQLSMALLINT) -> MetadataData {
    MetadataData {
        col_name: col_name.to_string(),
        col_type,
    }
}

fn test_get_type_info(hstmt: SQLHSTMT, types_map: &BTreeMap<SQLSMALLINT, SQLULEN>) {
    let mut col_count: SQLSMALLINT = 0;

    unsafe {
        // Check for SQLGetTypeInfo
        execute_and_check!("SQLGetTypeInfo", hstmt, SQLGetTypeInfo, hstmt, SQL_VARCHAR);

        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut col_count
        );
        assert_eq!(col_count, 19);

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }

    let max_col_size = SQLINTEGER::MAX.to_string();

    let expected_data = [
        (metadata("TYPE_NAME", SQL_VARCHAR), "VARCHAR"),
        (metadata("DATA_TYPE", SQL_SMALLINT), "12"),
        (metadata("COLUMN_SIZE", SQL_INTEGER), max_col_size.as_str()),
        (metadata("LITERAL_PREFIX", SQL_VARCHAR), "'"),
        (metadata("LITERAL_SUFFIX", SQL_VARCHAR), "'"),
        (metadata("CREATE_PARAMS", SQL_VARCHAR), "length"),
        (metadata("NULLABLE", SQL_SMALLINT), "1"),
        (metadata("CASE_SENSITIVE", SQL_SMALLINT), "1"),
        (metadata("SEARCHABLE", SQL_SMALLINT), "3"),
        (metadata("UNSIGNED_ATTRIBUTE", SQL_SMALLINT), "-1"),
        (metadata("FIXED_PREC_SCALE", SQL_SMALLINT), "0"),
        (metadata("AUTO_UNIQUE_VALUE", SQL_SMALLINT), "-1"),
        (metadata("LOCAL_TYPE_NAME", SQL_VARCHAR), ""),
        (metadata("MINIMUM_SCALE", SQL_SMALLINT), "-1"),
        (metadata("MAXIMUM_SCALE", SQL_SMALLINT), "-1"),
        (metadata("SQL_DATA_TYPE", SQL_SMALLINT), "12"),
        (metadata("SQL_DATETIME_SUB", SQL_SMALLINT), "-1"),
        (metadata("NUM_PREC_RADIX", SQL_INTEGER), "-1"),
        (metadata("INTERVAL_PRECISION", SQL_SMALLINT), "-1"),
    ];

    for (i, (entry, expected_value)) in expected_data.iter().enumerate().take(col_count as usize) {
        let col_num = (i + 1) as SQLUSMALLINT;
        metadata_check(
            hstmt,
            col_num,
            &entry.col_name,
            entry.col_name.len() as SQLSMALLINT,
            entry.col_type,
            types_map[&entry.col_type],
            0,
            SQL_NULLABLE_UNKNOWN,
        );
        data_check(hstmt, col_num, expected_value);
    }

    // Test SQLGetTypeInfoW with SQL_ALL_TYPES and data_type
    let mut data_type: SQLINTEGER = 0;
    let mut row_count = 0;
    let mut len_or_ind_ptr: SQLLEN = 0;
    let data_types: [SQLSMALLINT; 30] = [
        SQL_CHAR,
        SQL_BIT,
        SQL_TINYINT,
        SQL_SMALLINT,
        SQL_INTEGER,
        SQL_BIGINT,
        SQL_TYPE_DATE,
        SQL_TYPE_TIME,
        SQL_TYPE_TIMESTAMP,
        SQL_DECIMAL,
        SQL_NUMERIC,
        SQL_FLOAT,
        SQL_DOUBLE,
        SQL_VARCHAR,
        SQL_WVARCHAR,
        SQL_VARBINARY,
        SQL_UNKNOWN_TYPE,
        SQL_INTERVAL_YEAR,
        SQL_INTERVAL_MONTH,
        SQL_INTERVAL_DAY,
        SQL_INTERVAL_HOUR,
        SQL_INTERVAL_MINUTE,
        SQL_INTERVAL_SECOND,
        SQL_INTERVAL_YEAR_TO_MONTH,
        SQL_INTERVAL_DAY_TO_HOUR,
        SQL_INTERVAL_DAY_TO_MINUTE,
        SQL_INTERVAL_DAY_TO_SECOND,
        SQL_INTERVAL_HOUR_TO_MINUTE,
        SQL_INTERVAL_HOUR_TO_SECOND,
        SQL_INTERVAL_MINUTE_TO_SECOND,
    ];
    unsafe {
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_INTEGER,
            (&raw mut data_type).cast(),
            size_of_val(&data_type) as SQLLEN,
            &mut len_or_ind_ptr
        );
        execute_and_check!(
            "SQLGetTypeInfoW(SQL_ALL_TYPES)",
            hstmt,
            SQLGetTypeInfoW,
            hstmt,
            SQL_ALL_TYPES
        );

        while SQLFetch(hstmt) != SQL_NO_DATA {
            assert_eq!(data_type, data_types[row_count] as SQLINTEGER);
            row_count += 1;
        }

        // unbind column
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            2,
            SQL_INTEGER,
            null_mut(),
            0,
            null_mut()
        );
    }
}

fn test_sql_tables(hstmt: SQLHSTMT, types_map: &BTreeMap<SQLSMALLINT, SQLULEN>) {
    let mut col_count: SQLSMALLINT = 0;
    unsafe {
        execute_and_check!(
            "SQLTables",
            hstmt,
            SQLTables,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );

        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut col_count
        );
    }
    assert_eq!(col_count, 5);

    let expected_metadata = [
        metadata("TABLE_CAT", SQL_VARCHAR),
        metadata("TABLE_SCHEM", SQL_VARCHAR),
        metadata("TABLE_NAME", SQL_VARCHAR),
        metadata("TABLE_TYPE", SQL_VARCHAR),
        metadata("REMARKS", SQL_VARCHAR),
    ];

    for (i, entry) in expected_metadata
        .iter()
        .enumerate()
        .take(col_count as usize)
    {
        metadata_check(
            hstmt,
            (i + 1) as SQLUSMALLINT,
            &entry.col_name,
            entry.col_name.len() as SQLSMALLINT,
            entry.col_type,
            types_map[&entry.col_type],
            0,
            SQL_NULLABLE_UNKNOWN,
        );
    }

    let mut fetch_count = 0;
    loop {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_NO_DATA {
            break;
        }
        check_catalog_fetch(ret, hstmt);
        fetch_count += 1;

        data_check(hstmt, 1, "memory");
        data_check(hstmt, 2, "main");

        match fetch_count {
            1 => data_check(hstmt, 3, "bool_table"),
            2 => data_check(hstmt, 3, "bytea_table"),
            3 => data_check(hstmt, 3, "decimal_table"),
            4 => data_check(hstmt, 3, "interval_table"),
            5 => data_check(hstmt, 3, "lo_test_table"),
            6 => data_check(hstmt, 3, "test_table_1"),
            _ => {}
        }

        data_check(hstmt, 4, "TABLE");
        if ret != SQL_SUCCESS {
            break;
        }
    }
}

fn test_sql_tables_schema(hstmt: SQLHSTMT) {
    let mut col_count: SQLSMALLINT = 0;
    unsafe {
        execute_and_check!(
            "SQLTables",
            hstmt,
            SQLTables,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("ducks").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );

        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut col_count
        );
        assert_eq!(col_count, 5);

        SQLFetch(hstmt);
    }
    data_check(hstmt, 1, "memory");
    data_check(hstmt, 2, "ducks");
    data_check(hstmt, 3, "test_table_2");
    data_check(hstmt, 4, "TABLE");

    // No schema name should give all tables, including main schema
    unsafe {
        execute_and_check!(
            "SQLTables",
            hstmt,
            SQLTables,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("TABLE").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
    }

    let expected_data = [
        ("test_table_2", "ducks"),
        ("bool_table", "main"),
        ("bytea_table", "main"),
        ("decimal_table", "main"),
        ("interval_table", "main"),
        ("lo_test_table", "main"),
        ("test_table_1", "main"),
    ];

    for (table_name, schema_name) in expected_data {
        let ret = unsafe { SQLFetch(hstmt) };
        check_catalog_fetch(ret, hstmt);

        data_check(hstmt, 1, "memory");
        data_check(hstmt, 2, schema_name);
        data_check(hstmt, 3, table_name);
        data_check(hstmt, 4, "TABLE");
    }

    // List schemas only
    unsafe {
        execute_and_check!(
            "SQLTables",
            hstmt,
            SQLTables,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar(SQL_ALL_SCHEMAS).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT
        );
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check_wide(hstmt, 2, "ducks");
    data_check_wide(hstmt, 4, "");
}

// Check that complex table type can be processed without errors
fn test_sql_tables_system_table(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLTables",
            hstmt,
            SQLTables,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("'TABLE','VIEW','SYSTEM TABLE','ALIAS','SYNONYM'").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
    }
}

#[track_caller]
fn exec_sql_wide(hstmt: SQLHSTMT, msg: &str, query: &str) {
    unsafe {
        execute_and_check!(
            msg,
            hstmt,
            SQLExecDirectW,
            hstmt,
            convert_to_sqlwchar_nts(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

#[track_caller]
fn fetch_and_check_wide(hstmt: SQLHSTMT, expected: &[(SQLUSMALLINT, &str)]) {
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    for (col_num, expected_content) in expected {
        data_check_wide(hstmt, *col_num, expected_content);
    }
}

fn test_sql_tables_catalog(hstmt: SQLHSTMT) {
    // Prepare 2 catalogs with tables
    exec_sql_wide(hstmt, "SQLExecDirectW", "CREATE TABLE tab0(col1 INT)");
    exec_sql_wide(hstmt, "SQLExecDirectW", "ATTACH ':memory:' as mem1db");
    exec_sql_wide(
        hstmt,
        "SQLExecDirectW",
        "CREATE TABLE mem1db.tab1(col1 INT)",
    );
    exec_sql_wide(hstmt, "SQLExecDirectW", "ATTACH ':memory:' as mem2db");
    exec_sql_wide(
        hstmt,
        "SQLExecDirectW",
        "CREATE TABLE mem2db.tab2(col2 INT)",
    );
    // Mimic DuckLate catalog that has '__ducklake_metadata_<db_name>' naming
    exec_sql_wide(
        hstmt,
        "SQLExecDirectW",
        "ATTACH ':memory:' as __ducklake_metadata_foo",
    );

    unsafe {
        // List catalogs without passing the length
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            convert_to_sqlwchar_nts(SQL_ALL_CATALOGS).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        fetch_and_check_wide(hstmt, &[(1, "mem1db"), (4, "")]);
        fetch_and_check_wide(hstmt, &[(1, "mem2db"), (4, "")]);
        fetch_and_check_wide(hstmt, &[(1, "memory"), (4, "")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

        // List catalogs with with explicit length
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            convert_to_sqlwchar_nts(SQL_ALL_CATALOGS).as_mut_ptr(),
            1,
            convert_to_sqlwchar_nts("foo").as_mut_ptr(),
            0,
            convert_to_sqlwchar_nts("bar").as_mut_ptr(),
            0,
            convert_to_sqlwchar_nts("baz").as_mut_ptr(),
            0
        );
        fetch_and_check_wide(hstmt, &[(1, "mem1db"), (4, "")]);
        fetch_and_check_wide(hstmt, &[(1, "mem2db"), (4, "")]);
        fetch_and_check_wide(hstmt, &[(1, "memory"), (4, "")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);

        // Empty catalog
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        fetch_and_check_wide(hstmt, &[(1, "mem1db"), (3, "tab1"), (4, "TABLE")]);
        fetch_and_check_wide(hstmt, &[(1, "mem2db"), (3, "tab2"), (4, "TABLE")]);

        // Filter by catalog
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            convert_to_sqlwchar_nts("mem1%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        fetch_and_check_wide(hstmt, &[(1, "mem1db"), (3, "tab1"), (4, "TABLE")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);
    }

    // Clean up
    exec_sql_wide(hstmt, "SQLExecDirectW", "DETACH __ducklake_metadata_foo");
    exec_sql_wide(hstmt, "SQLExecDirectW", "DETACH mem2db");
    exec_sql_wide(hstmt, "SQLExecDirectW", "DETACH mem1db");
    exec_sql_wide(hstmt, "SQLExecDirectW", "DROP TABLE tab0");
}

fn test_sql_tables_types(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts(SQL_ALL_TABLE_TYPES).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        fetch_and_check_wide(hstmt, &[(3, ""), (4, "TABLE")]);
        fetch_and_check_wide(hstmt, &[(3, ""), (4, "VIEW")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);
    }
}

fn test_sql_tables_unicode(hstmt: SQLHSTMT) {
    let query = "CREATE TABLE tab_unicode_🦆 (col_🦆 INT)";
    exec_sql_wide(hstmt, "SQLExecDirectW (CREATE TABLE)", query);
    unsafe {
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("tab_unicode_🦆").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts(SQL_ALL_TABLE_TYPES).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        fetch_and_check_wide(hstmt, &[(3, "tab_unicode_🦆")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);
    }
    exec_sql_wide(
        hstmt,
        "SQLExecDirectW (DROP TABLE)",
        "DROP TABLE tab_unicode_🦆",
    );
}

fn test_sql_columns(hstmt: SQLHSTMT, types_map: &BTreeMap<SQLSMALLINT, SQLULEN>) {
    let mut col_count: SQLSMALLINT = 0;
    unsafe {
        execute_and_check!(
            "SQLColumns",
            hstmt,
            SQLColumns,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );
        execute_and_check!(
            "SQLColumnsW",
            hstmt,
            SQLColumnsW,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlwchar_nts("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("%").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );

        execute_and_check!(
            "SQLNumResultCols",
            hstmt,
            SQLNumResultCols,
            hstmt,
            &mut col_count
        );
    }
    assert_eq!(col_count, 18);

    let expected_metadata = [
        metadata("TABLE_CAT", SQL_VARCHAR),
        metadata("TABLE_SCHEM", SQL_VARCHAR),
        metadata("TABLE_NAME", SQL_VARCHAR),
        metadata("COLUMN_NAME", SQL_VARCHAR),
        metadata("DATA_TYPE", SQL_SMALLINT),
        metadata("TYPE_NAME", SQL_VARCHAR),
        metadata("COLUMN_SIZE", SQL_INTEGER),
        metadata("BUFFER_LENGTH", SQL_INTEGER),
        metadata("DECIMAL_DIGITS", SQL_SMALLINT),
        metadata("NUM_PREC_RADIX", SQL_SMALLINT),
        metadata("NULLABLE", SQL_SMALLINT),
        metadata("REMARKS", SQL_VARCHAR),
        metadata("COLUMN_DEF", SQL_VARCHAR),
        metadata("SQL_DATA_TYPE", SQL_SMALLINT),
        metadata("SQL_DATETIME_SUB", SQL_SMALLINT),
        metadata("CHAR_OCTET_LENGTH", SQL_INTEGER),
        metadata("ORDINAL_POSITION", SQL_INTEGER),
        metadata("IS_NULLABLE", SQL_VARCHAR),
    ];

    for (i, entry) in expected_metadata
        .iter()
        .enumerate()
        .take(col_count as usize)
    {
        metadata_check(
            hstmt,
            (i + 1) as SQLUSMALLINT,
            &entry.col_name,
            entry.col_name.len() as SQLSMALLINT,
            entry.col_type,
            types_map[&entry.col_type],
            0,
            SQL_NULLABLE_UNKNOWN,
        );
    }

    let expected_data = [
        ["bool_table", "id", "4", "INTEGER"],
        ["bool_table", "t", "12", "VARCHAR"],
        ["bool_table", "b", "1", "BOOLEAN"],
        ["bytea_table", "id", "4", "INTEGER"],
        ["bytea_table", "t", "-3", "BLOB"],
        ["decimal_table", "col1", "2", "NUMERIC"],
        ["interval_table", "id", "4", "INTEGER"],
        ["interval_table", "iv", "10", "INTERVAL"],
        ["interval_table", "d", "12", "VARCHAR"],
        ["lo_test_table", "id", "4", "INTEGER"],
        ["lo_test_table", "large_data", "-3", "BLOB"],
        ["test_table_1", "id", "4", "INTEGER"],
        ["test_table_1", "t", "12", "VARCHAR"],
        ["test_view", "id", "4", "INTEGER"],
        ["test_view", "t", "12", "VARCHAR"],
    ];

    for entry in expected_data {
        let ret = unsafe { SQLFetch(hstmt) };
        check_catalog_fetch(ret, hstmt);

        data_check(hstmt, 1, "");
        data_check(hstmt, 2, "main");
        data_check(hstmt, 3, entry[0]);
        data_check(hstmt, 4, entry[1]);
        data_check(hstmt, 5, entry[2]);
        data_check(hstmt, 6, entry[3]);
    }
}

fn test_sql_columns_unicode(hstmt: SQLHSTMT) {
    let query = "CREATE TABLE tab_unicode_🦆 (col_🦆 INT)";
    exec_sql_wide(hstmt, "SQLExecDirectW (CREATE TABLE)", query);
    unsafe {
        execute_and_check!(
            "SQLTablesW",
            hstmt,
            SQLTablesW,
            hstmt,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("tab_unicode_🦆").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts(SQL_ALL_TABLE_TYPES).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT
        );
        execute_and_check!(
            "SQLColumnsW",
            hstmt,
            SQLColumnsW,
            hstmt,
            null_mut(),
            0,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("tab_unicode_🦆").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );
        fetch_and_check_wide(hstmt, &[(3, "tab_unicode_🦆"), (4, "col_🦆")]);
        assert_eq!(SQLFetch(hstmt), SQL_NO_DATA);
    }
    exec_sql_wide(
        hstmt,
        "SQLExecDirectW (DROP TABLE)",
        "DROP TABLE tab_unicode_🦆",
    );
}

#[test]
fn test_catalog_functions_sqlgettypeinfo_sqltables_sqlcolumns_sqlgetinfo() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let types_map = initialize_type_column_size_map();

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Initializes the database with dummy data
        initialize_database(hstmt);

        // Drop the test table if it exists
        execute_and_check!(
            "SQLExecDirect (DROP TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("DROP TABLE IF EXISTS test_table").as_mut_ptr(),
            SQL_NTS
        );
    }

    // Check for SQLGetTypeInfo
    test_get_type_info(hstmt, &types_map);

    // Check for SQLTables
    test_sql_tables(hstmt, &types_map);
    test_sql_tables_schema(hstmt);
    test_sql_tables_catalog(hstmt);
    test_sql_tables_system_table(hstmt);
    test_sql_tables_types(hstmt);
    test_sql_tables_unicode(hstmt);

    // Check for SQLColumns
    test_sql_columns(hstmt, &types_map);
    test_sql_columns_unicode(hstmt);

    unsafe {
        // Test SQLGetInfo; the info types are constants, so the driver answers them for a statement handle too
        let mut database_name = [0 as SQLCHAR; 128];
        let mut len: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLGetInfo (SQL_TABLE_TERM)",
            hstmt,
            SQLGetInfo,
            hstmt,
            SQL_TABLE_TERM,
            database_name.as_mut_ptr().cast(),
            size_of_val(&database_name) as SQLSMALLINT,
            &mut len
        );
        assert_eq!(convert_to_string(&database_name), "table");

        let mut database_name_utf16 = vec![0 as SQLWCHAR; 128];
        let mut len_utf16: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLGetInfoW (SQL_TABLE_TERM)",
            hstmt,
            SQLGetInfoW,
            hstmt,
            SQL_TABLE_TERM,
            database_name_utf16.as_mut_ptr().cast(),
            database_name_utf16.len() as SQLSMALLINT,
            &mut len_utf16
        );
        assert!(len_utf16 > 0);
        assert!((len_utf16 as usize) < database_name_utf16.len());
        assert_eq!(database_name_utf16[len_utf16 as usize], 0);
        let database_name_utf8 = convert_to_string(&database_name_utf16);
        assert_eq!(database_name_utf8, "table");

        let mut oac_val: SQLSMALLINT = 0;
        let mut oac_val_len: SQLSMALLINT = 0;
        execute_and_check!(
            "SQLGetInfo (SQL_ODBC_API_CONFORMANCE)",
            hstmt,
            SQLGetInfo,
            hstmt,
            SQL_ODBC_API_CONFORMANCE,
            (&raw mut oac_val).cast(),
            2,
            &mut oac_val_len
        );
        assert_eq!(SQL_OAC_LEVEL1, oac_val);
        // required by MS Access
        assert_eq!(2, oac_val_len);

        // Free the statement handle
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    // Disconnect from the database
    disconnect_from_database(env, dbc);
}

#[track_caller]
fn check_columns_data_types(
    hstmt: SQLHSTMT,
    sql_types: &[SQLSMALLINT],
    data_type: *const SQLINTEGER,
    sql_data_type: *const SQLINTEGER,
) {
    for &sql_type in sql_types {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_SUCCESS_WITH_INFO {
            let mut state = String::new();
            let mut message = String::new();
            access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
            assert_eq!(state, "07006");
            assert!(message.contains("Invalid Input Error"), "{message}");
        } else {
            odbc_check(ret, "SQLFetch", null_mut());
        }

        unsafe {
            assert_eq!(data_type.read(), sql_type as SQLINTEGER);
            assert_eq!(sql_data_type.read(), sql_type as SQLINTEGER);
        }
    }
}

// SQLColumns DATA_TYPE and SQL_DATA_TYPE should return SQL types and should be the same as the column type in
// SQLDescribeCol
#[test]
fn test_sqlcolumns_data_type_and_sql_data_type_and_compare_to_sqldescribecol() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    let sql_types = [
        SQL_VARCHAR,
        SQL_SMALLINT,
        SQL_INTEGER,
        SQL_FLOAT,
        SQL_DOUBLE,
        SQL_BIT,
        SQL_TINYINT,
        SQL_BIGINT,
        SQL_VARBINARY,
        SQL_TYPE_DATE,
        SQL_TYPE_TIME,
    ];

    let mut query = String::from("CREATE TABLE test_table (");
    for (i, sql_type) in sql_types.iter().enumerate() {
        query += &format!("c{i} ");
        query += match *sql_type {
            SQL_VARCHAR => "VARCHAR",
            SQL_SMALLINT => "SMALLINT",
            SQL_INTEGER => "INTEGER",
            SQL_FLOAT => "FLOAT",
            SQL_DOUBLE => "DOUBLE",
            SQL_BIT => "BIT",
            SQL_TINYINT => "TINYINT",
            SQL_BIGINT => "BIGINT",
            SQL_VARBINARY => "BLOB",
            SQL_TYPE_DATE => "DATE",
            SQL_TYPE_TIME => "TIME",
            _ => "",
        };
        query += if i == sql_types.len() - 1 { ")" } else { ", " };
    }

    // The bound columns stay bound until the statement is freed, so the buffers live until then.
    let mut sql_data_type: SQLINTEGER = 0;
    let mut data_type: SQLINTEGER = 0;
    let mut len_or_ind_ptr: SQLLEN = 0;
    let mut sql_data_type_w: SQLINTEGER = 0;
    let mut data_type_w: SQLINTEGER = 0;
    let mut len_or_ind_ptr_w: SQLLEN = 0;

    unsafe {
        // Allocate a statement handle
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        // Create a table with different SQL types
        execute_and_check!(
            "SQLExecDirect (CREATE TABLE)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(&query).as_mut_ptr(),
            SQL_NTS
        );

        // Insert data into the table
        execute_and_check!(
            "SQLExecDirect (INSERT INTO)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(
                "INSERT INTO test_table VALUES ('a', 1, 2, 3.14, 3.14159, true, 1, 10000000000, 'blob', \
                 '2021-01-01', '12:00:00')"
            )
            .as_mut_ptr(),
            SQL_NTS
        );

        // Call SQLColumns to get the columns of the test_table
        execute_and_check!(
            "SQLColumns",
            hstmt,
            SQLColumns,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlchar("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlchar("test_table").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );

        // Retrieve SQL_DATA_TYPE and DATA_TYPE for each column
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            5,
            SQL_INTEGER,
            (&raw mut data_type).cast(),
            size_of_val(&data_type) as SQLLEN,
            &mut len_or_ind_ptr
        );
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            14,
            SQL_INTEGER,
            (&raw mut sql_data_type).cast(),
            size_of_val(&sql_data_type) as SQLLEN,
            &mut len_or_ind_ptr
        );

        // Fetch the results
        check_columns_data_types(
            hstmt,
            &sql_types,
            &raw const data_type,
            &raw const sql_data_type,
        );

        // Call SQLColumnsW to get the columns of the test_table
        execute_and_check!(
            "SQLColumnsW",
            hstmt,
            SQLColumnsW,
            hstmt,
            null_mut(),
            0,
            convert_to_sqlwchar_nts("main").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            convert_to_sqlwchar_nts("test_table").as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0
        );

        // Retrieve SQL_DATA_TYPE and DATA_TYPE for each column
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            5,
            SQL_INTEGER,
            (&raw mut data_type_w).cast(),
            size_of_val(&data_type_w) as SQLLEN,
            &mut len_or_ind_ptr_w
        );
        execute_and_check!(
            "SQLBindCol",
            hstmt,
            SQLBindCol,
            hstmt,
            14,
            SQL_INTEGER,
            (&raw mut sql_data_type_w).cast(),
            size_of_val(&sql_data_type_w) as SQLLEN,
            &mut len_or_ind_ptr_w
        );

        // Fetch the results
        check_columns_data_types(
            hstmt,
            &sql_types,
            &raw const data_type_w,
            &raw const sql_data_type_w,
        );

        // Use SQLDescribeCol to assert that the data type is the same for each column
        // Select * from the table
        execute_and_check!(
            "SQLExecDirect (SELECT *)",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT * FROM test_table").as_mut_ptr(),
            SQL_NTS
        );

        // Fetch the results
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }

    // Check the data types of the columns using metadata_check which calls SQLDescribeCol
    for (i, sql_type) in sql_types.iter().enumerate() {
        let col_name = format!("c{i}");
        metadata_check(
            hstmt,
            (i + 1) as SQLUSMALLINT,
            &col_name,
            col_name.len() as SQLSMALLINT,
            *sql_type,
            0,
            0,
            SQL_NULLABLE_UNKNOWN,
        );
    }

    unsafe {
        // Free the statement handle
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    // Disconnect from the database
    disconnect_from_database(env, dbc);
}
