use std::ffi::c_int;
use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// The fetched structs start with values the driver never writes, so a field it skips fails the checks.
fn unset_date() -> SQL_DATE_STRUCT {
    SQL_DATE_STRUCT {
        year: SQLSMALLINT::MAX,
        month: SQLUSMALLINT::MAX,
        day: SQLUSMALLINT::MAX,
    }
}

fn unset_time() -> SQL_TIME_STRUCT {
    SQL_TIME_STRUCT {
        hour: SQLUSMALLINT::MAX,
        minute: SQLUSMALLINT::MAX,
        second: SQLUSMALLINT::MAX,
    }
}

fn unset_timestamp() -> SQL_TIMESTAMP_STRUCT {
    SQL_TIMESTAMP_STRUCT {
        year: SQLSMALLINT::MAX,
        month: SQLUSMALLINT::MAX,
        day: SQLUSMALLINT::MAX,
        hour: SQLUSMALLINT::MAX,
        minute: SQLUSMALLINT::MAX,
        second: SQLUSMALLINT::MAX,
        fraction: SQLUINTEGER::MAX,
    }
}

fn timestamp(
    year: SQLSMALLINT,
    month: SQLUSMALLINT,
    day: SQLUSMALLINT,
    hour: SQLUSMALLINT,
    minute: SQLUSMALLINT,
    second: SQLUSMALLINT,
    fraction: SQLUINTEGER,
) -> SQL_TIMESTAMP_STRUCT {
    SQL_TIMESTAMP_STRUCT {
        year,
        month,
        day,
        hour,
        minute,
        second,
        fraction,
    }
}

fn get_data<T>(hstmt: SQLHSTMT, col: SQLUSMALLINT, c_type: SQLSMALLINT, value: &mut T) {
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            c_type,
            (value as *mut T).cast(),
            size_of::<T>() as SQLLEN,
            null_mut()
        );
    }
}

fn alloc_statement(dbc: SQLHANDLE) -> SQLHSTMT {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );
    }
    hstmt
}

fn free_statement(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
}

fn exec_direct(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

fn prepare(hstmt: SQLHSTMT, query: &str) {
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar(query).as_mut_ptr(),
            SQL_NTS
        );
    }
}

fn fetch(hstmt: SQLHSTMT) {
    unsafe {
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
}

#[test]
fn test_sqlbindparameter_with_timestamp_type() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);

    // Create table
    exec_direct(
        hstmt,
        "CREATE TABLE timestamp_bind_test (col1 INT, col2 TIMESTAMP)",
    );

    // Insert literal value
    exec_direct(
        hstmt,
        "INSERT INTO timestamp_bind_test VALUES(41, '2000-01-01 12:10:30.123456'::TIMESTAMP)",
    );
    // Fetch and check
    exec_direct(
        hstmt,
        "SELECT col2 FROM timestamp_bind_test WHERE col1 = 41",
    );
    fetch(hstmt);
    {
        let mut fetched = unset_timestamp();
        get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched);
        assert_eq!(fetched.year, 2000);
        assert_eq!(fetched.month, 1);
        assert_eq!(fetched.day, 1);
        assert_eq!(fetched.hour, 12);
        assert_eq!(fetched.minute, 10);
        assert_eq!(fetched.second, 30);
        assert_eq!(fetched.fraction, 123456000);
    }

    // Insert parametrized value
    prepare(hstmt, "INSERT INTO timestamp_bind_test VALUES (42, ?)");
    let mut param = timestamp(2000, 2, 2, 12, 10, 30, 123456789);
    let mut param_len: SQLLEN = size_of_val(&param) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_TIMESTAMP,
            SQL_TYPE_TIMESTAMP,
            0,
            0,
            (&raw mut param).cast(),
            param_len,
            &mut param_len
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }

    // Fetch and check
    exec_direct(
        hstmt,
        "SELECT col2 FROM timestamp_bind_test WHERE col1 = 42",
    );
    fetch(hstmt);
    {
        let mut fetched = unset_timestamp();
        get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched);
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
        assert_eq!(fetched.fraction, 123456000);
    }

    // Free the statement handle
    free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlbindparameter_with_date_type() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);

    // Create table
    exec_direct(hstmt, "CREATE TABLE date_bind_test (col1 DATE)");

    // Insert value
    prepare(hstmt, "INSERT INTO date_bind_test VALUES (?)");
    let mut param = SQL_DATE_STRUCT {
        year: 2000,
        month: 1,
        day: 2,
    };
    let mut param_len: SQLLEN = size_of_val(&param) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_DATE,
            SQL_TYPE_DATE,
            0,
            0,
            (&raw mut param).cast(),
            param_len,
            &mut param_len
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }

    {
        // Fetch and check as DATE
        exec_direct(hstmt, "SELECT * FROM date_bind_test");
        fetch(hstmt);
        let mut fetched = unset_date();
        get_data(hstmt, 1, SQL_C_TYPE_DATE, &mut fetched);
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
    }

    {
        // Fetch and check as TIMESTAMP
        exec_direct(hstmt, "SELECT * FROM date_bind_test");
        fetch(hstmt);
        let mut fetched = unset_timestamp();
        get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched);
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
        assert_eq!(fetched.hour, 0);
        assert_eq!(fetched.minute, 0);
        assert_eq!(fetched.second, 0);
        assert_eq!(fetched.fraction, 0);
    }

    // Free the statement handle
    free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlbindparameter_with_time_type() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);

    // Create table
    exec_direct(hstmt, "CREATE TABLE time_bind_test (col1 TIME)");

    // Insert value
    prepare(hstmt, "INSERT INTO time_bind_test VALUES (?)");
    let mut param = SQL_TIME_STRUCT {
        hour: 12,
        minute: 34,
        second: 56,
    };
    let mut param_len: SQLLEN = size_of_val(&param) as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_TYPE_TIME,
            SQL_TYPE_TIME,
            0,
            0,
            (&raw mut param).cast(),
            param_len,
            &mut param_len
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
    }

    {
        // Fetch and check as TIME
        exec_direct(hstmt, "SELECT * FROM time_bind_test");
        fetch(hstmt);
        let mut fetched = unset_time();
        get_data(hstmt, 1, SQL_C_TYPE_TIME, &mut fetched);
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
    }

    {
        // Fetch and check as TIMESTAMP
        exec_direct(hstmt, "SELECT * FROM time_bind_test");
        fetch(hstmt);
        let mut fetched = unset_timestamp();
        get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched);
        assert_eq!(fetched.year, 1970);
        assert_eq!(fetched.month, 1);
        assert_eq!(fetched.day, 1);
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
        assert_eq!(fetched.fraction, 0);
    }

    // Free the statement handle
    free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

/// The C `struct tm` and the reentrant time functions of the C runtime, which apply the OS time zone.
mod c_time {
    use std::ffi::c_int;
    #[cfg(not(windows))]
    use std::ffi::{c_char, c_long};

    #[cfg(not(windows))]
    pub type TimeT = c_long;
    #[cfg(windows)]
    pub type TimeT = i64;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct Tm {
        pub tm_sec: c_int,
        pub tm_min: c_int,
        pub tm_hour: c_int,
        pub tm_mday: c_int,
        pub tm_mon: c_int,
        pub tm_year: c_int,
        pub tm_wday: c_int,
        pub tm_yday: c_int,
        pub tm_isdst: c_int,
        #[cfg(not(windows))]
        pub tm_gmtoff: c_long,
        #[cfg(not(windows))]
        pub tm_zone: *const c_char,
    }

    impl Default for Tm {
        fn default() -> Self {
            Self {
                tm_sec: 0,
                tm_min: 0,
                tm_hour: 0,
                tm_mday: 0,
                tm_mon: 0,
                tm_year: 0,
                tm_wday: 0,
                tm_yday: 0,
                tm_isdst: 0,
                #[cfg(not(windows))]
                tm_gmtoff: 0,
                #[cfg(not(windows))]
                tm_zone: std::ptr::null(),
            }
        }
    }

    #[cfg(not(windows))]
    mod sys {
        use super::{TimeT, Tm};

        unsafe extern "C" {
            fn mktime(tm: *mut Tm) -> TimeT;
            fn localtime_r(time: *const TimeT, result: *mut Tm) -> *mut Tm;
            fn gmtime_r(time: *const TimeT, result: *mut Tm) -> *mut Tm;
        }

        pub fn make_time(tm: &mut Tm) -> TimeT {
            unsafe { mktime(tm) }
        }

        pub fn local_time(time: TimeT, result: &mut Tm) -> bool {
            !unsafe { localtime_r(&time, result) }.is_null()
        }

        pub fn utc_time(time: TimeT, result: &mut Tm) -> bool {
            !unsafe { gmtime_r(&time, result) }.is_null()
        }
    }

    #[cfg(windows)]
    mod sys {
        use super::{TimeT, Tm};
        use std::ffi::c_int;

        unsafe extern "C" {
            fn _mktime64(tm: *mut Tm) -> TimeT;
            fn _localtime64_s(result: *mut Tm, time: *const TimeT) -> c_int;
            fn _gmtime64_s(result: *mut Tm, time: *const TimeT) -> c_int;
        }

        pub fn make_time(tm: &mut Tm) -> TimeT {
            unsafe { _mktime64(tm) }
        }

        pub fn local_time(time: TimeT, result: &mut Tm) -> bool {
            unsafe { _localtime64_s(result, &time) == 0 }
        }

        pub fn utc_time(time: TimeT, result: &mut Tm) -> bool {
            unsafe { _gmtime64_s(result, &time) == 0 }
        }
    }

    // time_t is 32-bit on some targets.
    #[allow(clippy::useless_conversion)]
    pub fn mktime(tm: &mut Tm) -> i64 {
        i64::from(sys::make_time(tm))
    }

    pub fn localtime(time: i64) -> Tm {
        let mut result = Tm::default();
        assert!(sys::local_time(time as TimeT, &mut result), "localtime");
        result
    }

    pub fn gmtime(time: i64) -> Tm {
        let mut result = Tm::default();
        assert!(sys::utc_time(time as TimeT, &mut result), "gmtime");
        result
    }
}

fn os_utc_offset_seconds(timestamp_st: &str) -> i64 {
    // timestamp_st is "%Y-%m-%d %H:%M:%S"
    let fields: Vec<c_int> = timestamp_st
        .split(['-', ' ', ':'])
        .map(|field| field.parse().expect("timestamp field"))
        .collect();
    let mut input_time = c_time::Tm {
        tm_year: fields[0] - 1900,
        tm_mon: fields[1] - 1,
        tm_mday: fields[2],
        tm_hour: fields[3],
        tm_min: fields[4],
        tm_sec: fields[5],
        ..Default::default()
    };
    let input_instant = c_time::mktime(&mut input_time);
    let mut local_time = c_time::localtime(input_instant);
    local_time.tm_isdst = 0;
    let mut utc_time = c_time::gmtime(input_instant);
    let local_instant = c_time::mktime(&mut local_time);
    let utc_instant = c_time::mktime(&mut utc_time);
    local_instant - utc_instant
}

fn sql_timestamp_to_tm(ts: &SQL_TIMESTAMP_STRUCT) -> c_time::Tm {
    c_time::Tm {
        tm_year: ts.year as c_int - 1900,
        tm_mon: ts.month as c_int - 1,
        tm_mday: ts.day as c_int,
        tm_hour: ts.hour as c_int,
        tm_min: ts.minute as c_int,
        tm_sec: ts.second as c_int,
        ..Default::default()
    }
}

fn sql_timestamp_diff_seconds(ts1: &SQL_TIMESTAMP_STRUCT, ts2: &SQL_TIMESTAMP_STRUCT) -> i64 {
    let mut tm1 = sql_timestamp_to_tm(ts1);
    let mut tm2 = sql_timestamp_to_tm(ts2);
    let instant1 = c_time::mktime(&mut tm1);
    let instant2 = c_time::mktime(&mut tm2);
    instant1 - instant2
}

#[test]
fn test_fetching_timestamp_tz_values_as_timestamp() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    // Allocate a statement handle
    let hstmt = alloc_statement(dbc);

    let tm_local_st = "2004-07-19 10:23:54";

    // Process this date as TIMESTAMP_TZ and fetch is as SQL_C_TYPE_TIMESTAMP,
    // return value must be converted to local using OS-configured time-zone
    exec_direct(
        hstmt,
        &format!("SELECT '{tm_local_st}+00'::TIMESTAMP WITH TIME ZONE"),
    );
    fetch(hstmt);
    let mut fetched_timestamp_tz = unset_timestamp();
    get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched_timestamp_tz);

    // Process the same date as TIMESTAMP, no time-zone conversion performed
    exec_direct(
        hstmt,
        &format!("SELECT '{tm_local_st}'::TIMESTAMP WITHOUT TIME ZONE"),
    );
    fetch(hstmt);
    let mut fetched_timestamp = unset_timestamp();
    get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, &mut fetched_timestamp);
    assert_eq!(fetched_timestamp.year, 2004);
    assert_eq!(fetched_timestamp.month, 7);
    assert_eq!(fetched_timestamp.day, 19);
    assert_eq!(fetched_timestamp.hour, 10);
    assert_eq!(fetched_timestamp.minute, 23);
    assert_eq!(fetched_timestamp.second, 54);
    assert_eq!(fetched_timestamp.fraction, 0);

    // Get OS time zone offset and compare the fetched results
    let os_utc_offset = os_utc_offset_seconds(tm_local_st);
    let fetched_diff = sql_timestamp_diff_seconds(&fetched_timestamp_tz, &fetched_timestamp);
    assert_eq!(fetched_diff, os_utc_offset);

    // Free the statement handle
    free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

/// Binds the parameters of a prepared statement to `param`, executes it and fetches its row.
/// `param_len` must stay alive while the parameters are bound.
fn execute_with_parameter<T>(
    hstmt: SQLHSTMT,
    query: &str,
    c_type: SQLSMALLINT,
    sql_type: SQLSMALLINT,
    param: &mut T,
    param_len: &mut SQLLEN,
) -> SQLRETURN {
    *param_len = size_of::<T>() as SQLLEN;
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
        prepare(hstmt, query);
        let mut param_count: SQLSMALLINT = 0;
        execute_and_check!("SQLNumParams", hstmt, SQLNumParams, hstmt, &mut param_count);
        for i in 1..=param_count as SQLUSMALLINT {
            execute_and_check!(
                "SQLBindParameter",
                hstmt,
                SQLBindParameter,
                hstmt,
                i,
                SQL_PARAM_INPUT,
                c_type,
                sql_type,
                0,
                0,
                (param as *mut T).cast(),
                *param_len,
                param_len
            );
        }
        let ret = SQLExecute(hstmt);
        if SQL_SUCCEEDED(ret) {
            fetch(hstmt);
        }
        ret
    }
}

fn diagnostic(hstmt: SQLHSTMT) -> String {
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, hstmt, SQL_HANDLE_STMT);
    state
}

#[test]
fn test_date_time_and_timestamp_conversions_at_the_edges_of_their_ranges() {
    let (env, dbc) = connect_to_database();
    let hstmt = alloc_statement(dbc);
    let mut param_len: SQLLEN = 0;

    // TIMESTAMP parameters, as DuckDB prints them and fetched back
    let mut timestamps = [
        (timestamp(1970, 1, 1, 0, 0, 0, 0), "1970-01-01 00:00:00"),
        (
            timestamp(1969, 12, 31, 23, 59, 59, 999999000),
            "1969-12-31 23:59:59.999999",
        ),
        (timestamp(2024, 2, 29, 12, 30, 0, 0), "2024-02-29 12:30:00"),
        (
            timestamp(1900, 3, 1, 1, 2, 3, 4000),
            "1900-03-01 01:02:03.000004",
        ),
        (timestamp(1, 1, 1, 0, 0, 0, 0), "0001-01-01 00:00:00"),
        (
            timestamp(9999, 12, 31, 23, 59, 59, 999999000),
            "9999-12-31 23:59:59.999999",
        ),
    ];
    for (param, expected) in &mut timestamps {
        let ret = execute_with_parameter(
            hstmt,
            "SELECT ?::TIMESTAMP::VARCHAR, ?::TIMESTAMP",
            SQL_C_TYPE_TIMESTAMP,
            SQL_TYPE_TIMESTAMP,
            param,
            &mut param_len,
        );
        odbc_check(ret, &format!("SQLExecute ({expected})"), hstmt);
        data_check(hstmt, 1, expected);
        let mut fetched = unset_timestamp();
        get_data(hstmt, 2, SQL_C_TYPE_TIMESTAMP, &mut fetched);
        assert_eq!(fetched.year, param.year, "{expected}");
        assert_eq!(fetched.month, param.month, "{expected}");
        assert_eq!(fetched.day, param.day, "{expected}");
        assert_eq!(fetched.hour, param.hour, "{expected}");
        assert_eq!(fetched.minute, param.minute, "{expected}");
        assert_eq!(fetched.second, param.second, "{expected}");
        assert_eq!(fetched.fraction, param.fraction, "{expected}");
    }

    // DATE parameters
    let mut leap_day = SQL_DATE_STRUCT {
        year: 2000,
        month: 2,
        day: 29,
    };
    odbc_check(
        execute_with_parameter(
            hstmt,
            "SELECT ?::DATE::VARCHAR",
            SQL_C_TYPE_DATE,
            SQL_TYPE_DATE,
            &mut leap_day,
            &mut param_len,
        ),
        "SQLExecute",
        hstmt,
    );
    data_check(hstmt, 1, "2000-02-29");

    // dates and times that do not exist
    let mut invalid_timestamps = [
        timestamp(2023, 2, 29, 0, 0, 0, 0),
        timestamp(1900, 2, 29, 0, 0, 0, 0),
        timestamp(2023, 13, 1, 0, 0, 0, 0),
        timestamp(2023, 0, 1, 0, 0, 0, 0),
        timestamp(2023, 4, 31, 0, 0, 0, 0),
        timestamp(2023, 1, 1, 24, 0, 0, 0),
        timestamp(2023, 1, 1, 0, 60, 0, 0),
        timestamp(2023, 1, 1, 0, 0, 60, 0),
    ];
    for param in &mut invalid_timestamps {
        let info = format!(
            "{}-{}-{} {}:{}:{}",
            param.year, param.month, param.day, param.hour, param.minute, param.second
        );
        assert_eq!(
            execute_with_parameter(
                hstmt,
                "SELECT ?::TIMESTAMP",
                SQL_C_TYPE_TIMESTAMP,
                SQL_TYPE_TIMESTAMP,
                param,
                &mut param_len,
            ),
            SQL_ERROR,
            "{info}"
        );
    }
    let mut invalid_date = SQL_DATE_STRUCT {
        year: 2023,
        month: 2,
        day: 29,
    };
    assert_eq!(
        execute_with_parameter(
            hstmt,
            "SELECT ?::DATE",
            SQL_C_TYPE_DATE,
            SQL_TYPE_DATE,
            &mut invalid_date,
            &mut param_len,
        ),
        SQL_ERROR
    );
    let mut invalid_time = SQL_TIME_STRUCT {
        hour: 25,
        minute: 0,
        second: 0,
    };
    assert_eq!(
        execute_with_parameter(
            hstmt,
            "SELECT ?::TIME",
            SQL_C_TYPE_TIME,
            SQL_TYPE_TIME,
            &mut invalid_time,
            &mut param_len,
        ),
        SQL_ERROR
    );

    // values before 1970 and before the common era, fetched as DATE, TIME and TIMESTAMP
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
    exec_direct(
        hstmt,
        "SELECT TIMESTAMP '1969-12-31 23:59:59.999999', DATE '0044-03-15 (BC)'",
    );
    fetch(hstmt);
    {
        let mut date = unset_date();
        get_data(hstmt, 1, SQL_C_TYPE_DATE, &mut date);
        assert_eq!(date.year, 1969);
        assert_eq!(date.month, 12);
        assert_eq!(date.day, 31);
        let mut time = unset_time();
        get_data(hstmt, 1, SQL_C_TYPE_TIME, &mut time);
        assert_eq!(time.hour, 23);
        assert_eq!(time.minute, 59);
        assert_eq!(time.second, 59);
        get_data(hstmt, 2, SQL_C_TYPE_DATE, &mut date);
        assert_eq!(date.year, -43);
        assert_eq!(date.month, 3);
        assert_eq!(date.day, 15);
        let mut timestamp = unset_timestamp();
        get_data(hstmt, 2, SQL_C_TYPE_TIMESTAMP, &mut timestamp);
        assert_eq!(timestamp.year, -43);
        assert_eq!(timestamp.month, 3);
        assert_eq!(timestamp.day, 15);
        assert_eq!(timestamp.hour, 0);
    }

    // infinite values have no date and time parts
    unsafe {
        execute_and_check!(
            "SQLFreeStmt (SQL_CLOSE)",
            hstmt,
            SQLFreeStmt,
            hstmt,
            SQL_CLOSE
        );
    }
    exec_direct(hstmt, "SELECT 'infinity'::TIMESTAMP, '-infinity'::DATE");
    fetch(hstmt);
    for col in 1..=2 {
        let mut timestamp = unset_timestamp();
        let ret = unsafe {
            SQLGetData(
                hstmt,
                col,
                SQL_C_TYPE_TIMESTAMP,
                (&raw mut timestamp).cast(),
                size_of_val(&timestamp) as SQLLEN,
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_ERROR);
        assert_eq!(diagnostic(hstmt), "22007");
    }

    free_statement(hstmt);
    disconnect_from_database(env, dbc);
}
