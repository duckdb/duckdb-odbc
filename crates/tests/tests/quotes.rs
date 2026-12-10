use duckdb_odbc_tests::*;

/// Binds `param`, executes `query` and checks that the first row is `expected_result`.
fn bind_param_and_execute(hstmt: SQLHSTMT, query: &str, param: &str, expected_result: &[&str]) {
    let mut param = convert_to_sqlchar(param);
    let mut len: SQLLEN = convert_to_string(&param).len() as SQLLEN;

    unsafe {
        execute_and_check!(
            "SQLBindParameter (param)",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_CHAR,
            20,
            0,
            param.as_mut_ptr().cast(),
            len,
            &mut len
        );

        exec_sql(hstmt, query);

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        for (i, expected) in expected_result.iter().enumerate() {
            data_check(hstmt, i as SQLUSMALLINT + 1, expected);
        }

        close_cursor(hstmt);
    }
}

#[test]
fn test_parameter_quoting_and_in_combination_with_special_characters() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);

    // Check that the driver escapes quotes correctly
    bind_param_and_execute(
        hstmt,
        "SELECT 'foo', ?::text",
        "param'quote",
        &["foo", "param'quote"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT 'foo', ?::text",
        "param\\backlash",
        &["foo", "param\\backlash"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT 'foo', ?::text",
        "ends with backslash\\",
        &["foo", "ends with backslash\\"],
    );

    // Check that the driver's build-in parser interprets quotes correctly. Check that it distinguishes between ?
    // parameter markers and ? literals.
    bind_param_and_execute(
        hstmt,
        "SELECT 'doubled '' quotes', ?::text",
        "param",
        &["doubled ' quotes", "param"],
    );
    // E'' escape strings (E'escaped quote\' here') are not supported by the parser.
    bind_param_and_execute(
        hstmt,
        "SELECT $$dollar quoted string$$, ?::text",
        "param",
        &["dollar quoted string", "param"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT $xx$complex $dollar quotes$xx$, ?::text",
        "param",
        &["complex $dollar quotes", "param"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT $dollar$more complex $dollar quotes$dollar$, ?::text",
        "param",
        &["more complex $dollar quotes", "param"],
    );

    // Test backlash escaping without the E'' syntax
    bind_param_and_execute(
        hstmt,
        "SELECT 'escaped quote'' here', ?::text",
        "param",
        &["escaped quote' here", "param"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT ?::text, '1' a$1",
        "$ in an identifier",
        &["$ in an identifier", "1"],
    );
    bind_param_and_execute(
        hstmt,
        "SELECT '1'::text a$$S1,?::text,$$2 $'s in an identifier$$::text",
        "param",
        &["1", "param", "2 $'s in an identifier"],
    );

    // Free the statement handle
    close_and_free_statement(hstmt);

    disconnect_from_database(env, dbc);
}
