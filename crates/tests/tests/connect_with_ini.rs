use duckdb_odbc_tests::*;

// Sets up the `[DuckDB]` DSN: the tester database, read-only, with unsigned extensions allowed.
fn duckdb_dsn() -> UserOdbcIni {
    let database = get_tester_directory();
    UserOdbcIni::new(&[
        ("Driver", "DuckDB Driver"),
        ("database", &database),
        ("access_mode", "read_only"),
        ("allow_unsigned_extensions", "true"),
    ])
}

// Connect to the database using the ini file
#[test]
fn test_sqlconnect_with_ini_file() {
    let _odbc_ini = duckdb_dsn();

    let (env, dbc) = driver_connect_to_database("DSN=DuckDB");

    // Check that the database is set
    check_database(dbc);

    // Check that database is read only
    check_config(dbc, "access_mode", "read_only");

    // Check that allow_unsigned_extensions is set
    check_config(dbc, "allow_unsigned_extensions", "true");

    disconnect_from_database(env, dbc);
}

// Connect to the database using the ini file when connection string has extra options and a trailing semicolon
#[test]
fn test_sqlconnect_with_ini_file_with_extra_options() {
    let _odbc_ini = duckdb_dsn();

    let (env, dbc) = driver_connect_to_database("DSN=DuckDB;allow_unsigned_extensions=false;");

    // Check that the database is set
    check_database(dbc);

    // Check that allow_unsigned_extensions is set from connection string
    check_config(dbc, "allow_unsigned_extensions", "false");

    disconnect_from_database(env, dbc);
}

// Connect to the database using the ini file checking that DSN is set correctly when unsupported options are
// present in the connection string
#[test]
fn test_sqlconnect_with_ini_file_with_unsupported_options() {
    let _odbc_ini = duckdb_dsn();

    let (env, dbc) = driver_connect_to_database("DSN=DuckDB;unsupported_option_1=value_1;");

    // Check that the database is set
    check_database(dbc);

    disconnect_from_database(env, dbc);
}
