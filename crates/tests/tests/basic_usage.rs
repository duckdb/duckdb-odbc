use std::ptr::null_mut;

use duckdb_odbc_tests::*;

#[test]
fn basic_odbc_usage() {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    let mut stmt: SQLHANDLE = null_mut();
    let dsn = "DuckDB";

    unsafe {
        let ret = SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env);
        assert_eq!(ret, SQL_SUCCESS);

        let ret = SQLSetEnvAttr(
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0,
        );
        odbc_check(
            ret,
            "SQLSetEnvAttr (SQL_ATTR_ODBC_VERSION ODBC3)",
            null_mut(),
        );

        let ret = SQLAllocHandle(SQL_HANDLE_DBC, env, &mut dbc);
        odbc_check(ret, "SQLAllocHandle (DBC)", null_mut());

        let ret = SQLConnectW(
            dbc,
            convert_to_sqlwchar_nts(dsn).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            SQL_NTS as SQLSMALLINT,
        );
        odbc_check(ret, "SQLConnectW", null_mut());

        let ret = SQLAllocHandle(SQL_HANDLE_STMT, dbc, &mut stmt);
        odbc_check(ret, "SQLAllocHandle (STMT)", stmt);

        let ret = SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        odbc_check(ret, "SQLFreeHandle (STMT)", stmt);

        let ret = SQLDisconnect(dbc);
        odbc_check(ret, "SQLDisconnect", stmt);

        let ret = SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        odbc_check(ret, "SQLFreeHandle (DBC)", stmt);

        let ret = SQLFreeHandle(SQL_HANDLE_ENV, env);
        odbc_check(ret, "SQLFreeHandle (ENV)", stmt);
    }
}
