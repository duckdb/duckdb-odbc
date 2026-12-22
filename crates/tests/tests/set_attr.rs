use std::ptr::null_mut;

use duckdb_odbc_tests::*;

#[test]
fn test_sql_attr_row_bind_type_and_sql_attr_max_length_attributes_in_sqlsetstmtattr() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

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

        // Set the statement attribute SQL_ATTR_ROW_BIND_TYPE
        let row_len: u64 = 256;
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_BIND_TYPE,
            convert_to_sqlpointer(row_len),
            SQL_IS_INTEGER
        );

        // Check the statement attribute SQL_ATTR_ROW_BIND_TYPE
        {
            let mut buf: SQLULEN = 0;
            execute_and_check!(
                "SQLGetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
                hstmt,
                SQLGetStmtAttr,
                hstmt,
                SQL_ATTR_ROW_BIND_TYPE,
                (&raw mut buf).cast(),
                size_of_val(&buf) as SQLINTEGER,
                null_mut()
            );
            assert_eq!(row_len, buf as u64);
        }
        {
            let mut buf: SQLULEN = 0;
            execute_and_check!(
                "SQLGetStmtAttrW (SQL_ATTR_ROW_BIND_TYPE)",
                hstmt,
                SQLGetStmtAttrW,
                hstmt,
                SQL_ATTR_ROW_BIND_TYPE,
                (&raw mut buf).cast(),
                size_of_val(&buf) as SQLINTEGER,
                null_mut()
            );
            assert_eq!(row_len, buf as u64);
        }

        // Column-wise binding, the default, can be set again: SQL_BIND_BY_COLUMN is zero, which is not a null pointer
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_BIND_TYPE,
            convert_to_sqlpointer(SQL_BIND_BY_COLUMN),
            SQL_IS_INTEGER
        );
        {
            let mut buf: SQLULEN = 42;
            execute_and_check!(
                "SQLGetStmtAttr (SQL_ATTR_ROW_BIND_TYPE)",
                hstmt,
                SQLGetStmtAttr,
                hstmt,
                SQL_ATTR_ROW_BIND_TYPE,
                (&raw mut buf).cast(),
                size_of_val(&buf) as SQLINTEGER,
                null_mut()
            );
            assert_eq!(buf, SQL_BIND_BY_COLUMN);
        }

        // Check that SQL_ATTR_MAX_LENGTH client attr cant be set and is preserved
        let mut max_len_buf: SQLULEN = 1;
        execute_and_check!(
            "SQLGetStmtAttr (SQL_ATTR_MAX_LENGTH)",
            hstmt,
            SQLGetStmtAttr,
            hstmt,
            SQL_ATTR_MAX_LENGTH,
            (&raw mut max_len_buf).cast(),
            size_of_val(&max_len_buf) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(0, max_len_buf);
        let max_len: SQLULEN = 42;
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_MAX_LENGTH)",
            hstmt,
            SQLSetStmtAttr,
            hstmt,
            SQL_ATTR_MAX_LENGTH,
            convert_to_sqlpointer(max_len),
            SQL_IS_INTEGER
        );
        execute_and_check!(
            "SQLGetStmtAttr (SQL_ATTR_MAX_LENGTH)",
            hstmt,
            SQLGetStmtAttr,
            hstmt,
            SQL_ATTR_MAX_LENGTH,
            (&raw mut max_len_buf).cast(),
            size_of_val(&max_len_buf) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(42, max_len_buf);

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    disconnect_from_database(env, dbc);
}

#[test]
fn test_ms_access_attribute_in_sqlsetconnectattr() {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();

    unsafe {
        let ret = SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env);
        assert_eq!(ret, SQL_SUCCESS);

        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0
        );

        execute_and_check!(
            "SQLAllocHandle (DBC)",
            null_mut(),
            SQLAllocHandle,
            SQL_HANDLE_DBC,
            env,
            &mut dbc
        );

        // Check this vendor-specific attribute can be set before the connection is open
        execute_and_check!(
            "SQLSetConnectAttr (30002)",
            null_mut(),
            SQLSetConnectAttr,
            dbc,
            30002,
            convert_to_sqlpointer(SQL_TRUE),
            SQL_IS_INTEGER
        );

        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );

        execute_and_check!(
            "SQLFreeHandle(SQL_HANDLE_DBC)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_DBC,
            dbc
        );
    }
}

#[test]
fn test_sql_attr_access_mode_and_sql_attr_metadata_id_attribute_in_sqlsetconnectattr() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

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

        // Set the Connect attribute SQL_ATTR_ACCESS_MODE to SQL_MODE_READ_ONLY
        execute_and_check!(
            "SQLSetConnectAttr (SQL_ATTR_ACCESS_MODE)",
            hstmt,
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_ACCESS_MODE,
            convert_to_sqlpointer(SQL_MODE_READ_ONLY),
            SQL_IS_INTEGER
        );

        // Check the Connect attribute SQL_ATTR_ACCESS_MODE
        let mut buf: SQLUINTEGER = 0;
        execute_and_check!(
            "SQLGetConnectAttr (SQL_ATTR_ACCESS_MODE)",
            hstmt,
            SQLGetConnectAttr,
            dbc,
            SQL_ATTR_ACCESS_MODE,
            (&raw mut buf).cast(),
            size_of_val(&buf) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(SQL_MODE_READ_ONLY, buf);

        // Set the Connect attribute SQL_ATTR_ACCESS_MODE to SQL_MODE_READ_WRITE
        execute_and_check!(
            "SQLSetConnectAttr (SQL_ATTR_ACCESS_MODE)",
            hstmt,
            SQLSetConnectAttr,
            dbc,
            SQL_ATTR_ACCESS_MODE,
            convert_to_sqlpointer(SQL_MODE_READ_WRITE),
            SQL_IS_INTEGER
        );

        // Check the Connect attribute SQL_ATTR_ACCESS_MODE
        execute_and_check!(
            "SQLGetConnectAttr (SQL_ATTR_ACCESS_MODE)",
            hstmt,
            SQLGetConnectAttr,
            dbc,
            SQL_ATTR_ACCESS_MODE,
            (&raw mut buf).cast(),
            size_of_val(&buf) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(SQL_MODE_READ_WRITE, buf);

        // Set the Connect attribute SQL_ATTR_METADATA_ID to SQL_TRUE
        execute_and_check!(
            "SQLSetConnectAttrW (SQL_ATTR_METADATA_ID)",
            hstmt,
            SQLSetConnectAttrW,
            dbc,
            SQL_ATTR_METADATA_ID,
            convert_to_sqlpointer(SQL_TRUE),
            SQL_IS_INTEGER
        );

        // The buffer length is the element count rather than the byte count; the catalog name fits either way.
        let mut current_catalog_utf16 = vec![0 as SQLWCHAR; 64];
        execute_and_check!(
            "SQLGetConnectAttrW (SQL_ATTR_CURRENT_CATALOG)",
            hstmt,
            SQLGetConnectAttrW,
            dbc,
            SQL_ATTR_CURRENT_CATALOG,
            current_catalog_utf16.as_mut_ptr().cast(),
            current_catalog_utf16.len() as SQLINTEGER,
            null_mut()
        );
        let current_catalog_utf8 = convert_to_string(&current_catalog_utf16);
        assert_eq!(current_catalog_utf8, ":memory:");

        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlsetenvattr_and_sqlgetenvattr() {
    let mut env: SQLHANDLE = null_mut();

    unsafe {
        execute_and_check!(
            "SQLAllocHandle (ENV)",
            null_mut(),
            SQLAllocHandle,
            SQL_HANDLE_ENV,
            null_mut(),
            &mut env
        );

        // Set the env attribute SQL_ATTR_ODBC_VERSION to SQL_OV_ODBC3
        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0
        );
        let mut odbc_version: SQLINTEGER = 0;
        execute_and_check!(
            "SQLGetEnvAttr (SQL_ATTR_ODBC_VERSION)",
            null_mut(),
            SQLGetEnvAttr,
            env,
            SQL_ATTR_ODBC_VERSION,
            (&raw mut odbc_version).cast(),
            size_of_val(&odbc_version) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(odbc_version, SQL_OV_ODBC3 as SQLINTEGER);

        // Set the env attribute SQL_ATTR_OUTPUT_NTS to SQL_TRUE
        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_OUTPUT_NTS)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_OUTPUT_NTS,
            convert_to_sqlpointer(SQL_TRUE),
            0
        );
        let mut output_nts: SQLINTEGER = 0;
        execute_and_check!(
            "SQLGetEnvAttr (SQL_ATTR_OUTPUT_NTS)",
            null_mut(),
            SQLGetEnvAttr,
            env,
            SQL_ATTR_OUTPUT_NTS,
            (&raw mut output_nts).cast(),
            size_of_val(&output_nts) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(output_nts, SQL_TRUE as SQLINTEGER);

        // Set the env attribute SQL_ATTR_CONNECTION_POOLING to SQL_CP_ONE_PER_DRIVER
        execute_and_check!(
            "SQLSetEnvAttr (SQL_ATTR_CONNECTION_POOLING)",
            null_mut(),
            SQLSetEnvAttr,
            env,
            SQL_ATTR_CONNECTION_POOLING,
            convert_to_sqlpointer(SQL_CP_ONE_PER_DRIVER),
            0
        );
        let mut connection_pooling: SQLUINTEGER = 0;
        execute_and_check!(
            "SQLGetEnvAttr (SQL_ATTR_CONNECTION_POOLING)",
            null_mut(),
            SQLGetEnvAttr,
            env,
            SQL_ATTR_CONNECTION_POOLING,
            (&raw mut connection_pooling).cast(),
            size_of_val(&connection_pooling) as SQLINTEGER,
            null_mut()
        );
        assert_eq!(connection_pooling, SQL_CP_ONE_PER_DRIVER);

        execute_and_check!(
            "SQLFreeHandle (ENV)",
            null_mut(),
            SQLFreeHandle,
            SQL_HANDLE_ENV,
            env
        );
    }
}
