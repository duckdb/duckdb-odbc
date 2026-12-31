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

// Column `col` of the current row as a `T`, which stays `initial` where the driver writes nothing.
fn get_data<T>(hstmt: SQLHSTMT, col: SQLUSMALLINT, c_type: SQLSMALLINT, initial: T) -> T {
    let mut value = initial;
    unsafe {
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            col,
            c_type,
            (&raw mut value).cast(),
            size_of::<T>() as SQLLEN,
            null_mut()
        );
    }
    value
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

    let hstmt = alloc_statement(dbc);

    // Create table
    exec_sql(
        hstmt,
        "CREATE TABLE timestamp_bind_test (col1 INT, col2 TIMESTAMP)",
    );

    // Insert literal value
    exec_sql(
        hstmt,
        "INSERT INTO timestamp_bind_test VALUES(41, '2000-01-01 12:10:30.123456'::TIMESTAMP)",
    );
    // Fetch and check
    exec_sql(
        hstmt,
        "SELECT col2 FROM timestamp_bind_test WHERE col1 = 41",
    );
    fetch(hstmt);
    {
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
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
    exec_sql(
        hstmt,
        "SELECT col2 FROM timestamp_bind_test WHERE col1 = 42",
    );
    fetch(hstmt);
    {
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
        assert_eq!(fetched.fraction, 123456000);
    }

    close_and_free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlbindparameter_with_date_type() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);

    // Create table
    exec_sql(hstmt, "CREATE TABLE date_bind_test (col1 DATE)");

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
        exec_sql(hstmt, "SELECT * FROM date_bind_test");
        fetch(hstmt);
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_DATE, unset_date());
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
    }

    {
        // Fetch and check as TIMESTAMP
        exec_sql(hstmt, "SELECT * FROM date_bind_test");
        fetch(hstmt);
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
        assert_eq!(fetched.year, param.year);
        assert_eq!(fetched.month, param.month);
        assert_eq!(fetched.day, param.day);
        assert_eq!(fetched.hour, 0);
        assert_eq!(fetched.minute, 0);
        assert_eq!(fetched.second, 0);
        assert_eq!(fetched.fraction, 0);
    }

    close_and_free_statement(hstmt);

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlbindparameter_with_time_type() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);

    // Create table
    exec_sql(hstmt, "CREATE TABLE time_bind_test (col1 TIME)");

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
        exec_sql(hstmt, "SELECT * FROM time_bind_test");
        fetch(hstmt);
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_TIME, unset_time());
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
    }

    {
        // Fetch and check as TIMESTAMP
        exec_sql(hstmt, "SELECT * FROM time_bind_test");
        fetch(hstmt);
        let fetched = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
        assert_eq!(fetched.year, 1970);
        assert_eq!(fetched.month, 1);
        assert_eq!(fetched.day, 1);
        assert_eq!(fetched.hour, param.hour);
        assert_eq!(fetched.minute, param.minute);
        assert_eq!(fetched.second, param.second);
        assert_eq!(fetched.fraction, 0);
    }

    close_and_free_statement(hstmt);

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

        pub fn make_time(mut tm: Tm) -> TimeT {
            unsafe { mktime(&mut tm) }
        }

        pub fn local_time(time: TimeT) -> Option<Tm> {
            let mut result = Tm::default();
            (!unsafe { localtime_r(&time, &mut result) }.is_null()).then_some(result)
        }

        pub fn utc_time(time: TimeT) -> Option<Tm> {
            let mut result = Tm::default();
            (!unsafe { gmtime_r(&time, &mut result) }.is_null()).then_some(result)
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

        pub fn make_time(mut tm: Tm) -> TimeT {
            unsafe { _mktime64(&mut tm) }
        }

        pub fn local_time(time: TimeT) -> Option<Tm> {
            let mut result = Tm::default();
            (unsafe { _localtime64_s(&mut result, &time) } == 0).then_some(result)
        }

        pub fn utc_time(time: TimeT) -> Option<Tm> {
            let mut result = Tm::default();
            (unsafe { _gmtime64_s(&mut result, &time) } == 0).then_some(result)
        }
    }

    // time_t is 32-bit on some targets.
    #[allow(clippy::useless_conversion)]
    pub fn mktime(tm: Tm) -> i64 {
        i64::from(sys::make_time(tm))
    }

    pub fn localtime(time: i64) -> Tm {
        sys::local_time(time as TimeT).expect("localtime")
    }

    pub fn gmtime(time: i64) -> Tm {
        sys::utc_time(time as TimeT).expect("gmtime")
    }
}

fn os_utc_offset_seconds(timestamp_st: &str) -> i64 {
    // timestamp_st is "%Y-%m-%d %H:%M:%S"
    let fields: Vec<c_int> = timestamp_st
        .split(['-', ' ', ':'])
        .map(|field| field.parse().expect("timestamp field"))
        .collect();
    let input_time = c_time::Tm {
        tm_year: fields[0] - 1900,
        tm_mon: fields[1] - 1,
        tm_mday: fields[2],
        tm_hour: fields[3],
        tm_min: fields[4],
        tm_sec: fields[5],
        ..Default::default()
    };
    let input_instant = c_time::mktime(input_time);
    let mut local_time = c_time::localtime(input_instant);
    local_time.tm_isdst = 0;
    let utc_time = c_time::gmtime(input_instant);
    let local_instant = c_time::mktime(local_time);
    let utc_instant = c_time::mktime(utc_time);
    local_instant - utc_instant
}

impl From<&SQL_TIMESTAMP_STRUCT> for c_time::Tm {
    fn from(ts: &SQL_TIMESTAMP_STRUCT) -> Self {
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
}

fn sql_timestamp_diff_seconds(ts1: &SQL_TIMESTAMP_STRUCT, ts2: &SQL_TIMESTAMP_STRUCT) -> i64 {
    let instant1 = c_time::mktime(c_time::Tm::from(ts1));
    let instant2 = c_time::mktime(c_time::Tm::from(ts2));
    instant1 - instant2
}

#[test]
fn test_fetching_timestamp_tz_values_as_timestamp() {
    // Connect to the database using SQLConnect
    let (env, dbc) = connect_to_database();

    let hstmt = alloc_statement(dbc);

    let tm_local_st = "2004-07-19 10:23:54";

    // Process this date as TIMESTAMP_TZ and fetch is as SQL_C_TYPE_TIMESTAMP,
    // return value must be converted to local using OS-configured time-zone
    exec_sql(
        hstmt,
        &format!("SELECT '{tm_local_st}+00'::TIMESTAMP WITH TIME ZONE"),
    );
    fetch(hstmt);
    let fetched_timestamp_tz = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());

    // Process the same date as TIMESTAMP, no time-zone conversion performed
    exec_sql(
        hstmt,
        &format!("SELECT '{tm_local_st}'::TIMESTAMP WITHOUT TIME ZONE"),
    );
    fetch(hstmt);
    let fetched_timestamp = get_data(hstmt, 1, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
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

    close_and_free_statement(hstmt);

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
        close_cursor(hstmt);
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
        let fetched = get_data(hstmt, 2, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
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
        timestamp(2023, 1, 1, 24, 0, 1, 0),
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

    // the end of the day is a TIME in DuckDB
    let mut end_of_day = SQL_TIME_STRUCT {
        hour: 24,
        minute: 0,
        second: 0,
    };
    odbc_check(
        execute_with_parameter(
            hstmt,
            "SELECT ?::TIME::VARCHAR, ?::TIME",
            SQL_C_TYPE_TIME,
            SQL_TYPE_TIME,
            &mut end_of_day,
            &mut param_len,
        ),
        "SQLExecute",
        hstmt,
    );
    data_check(hstmt, 1, "24:00:00");
    let fetched = get_data(hstmt, 2, SQL_C_TYPE_TIME, unset_time());
    assert_eq!((fetched.hour, fetched.minute, fetched.second), (24, 0, 0));

    // in a TIMESTAMP it is the start of the next day
    let mut end_of_day = timestamp(2023, 1, 1, 24, 0, 0, 0);
    odbc_check(
        execute_with_parameter(
            hstmt,
            "SELECT ?::TIMESTAMP::VARCHAR",
            SQL_C_TYPE_TIMESTAMP,
            SQL_TYPE_TIMESTAMP,
            &mut end_of_day,
            &mut param_len,
        ),
        "SQLExecute",
        hstmt,
    );
    data_check(hstmt, 1, "2023-01-02 00:00:00");

    fetch_values_before_1970_and_the_common_era(hstmt);
    fetch_infinite_values(hstmt);

    close_and_free_statement(hstmt);
    disconnect_from_database(env, dbc);
}

fn fetch_values_before_1970_and_the_common_era(hstmt: SQLHSTMT) {
    // values before 1970 and before the common era, fetched as DATE, TIME and TIMESTAMP
    close_cursor(hstmt);
    exec_sql(
        hstmt,
        "SELECT TIMESTAMP '1969-12-31 23:59:59.999999', DATE '0044-03-15 (BC)'",
    );
    fetch(hstmt);
    {
        let date = get_data(hstmt, 1, SQL_C_TYPE_DATE, unset_date());
        assert_eq!(date.year, 1969);
        assert_eq!(date.month, 12);
        assert_eq!(date.day, 31);
        let time = get_data(hstmt, 1, SQL_C_TYPE_TIME, unset_time());
        assert_eq!(time.hour, 23);
        assert_eq!(time.minute, 59);
        assert_eq!(time.second, 59);
        // the date of column 1 stays where the driver writes nothing
        let date = get_data(hstmt, 2, SQL_C_TYPE_DATE, date);
        assert_eq!(date.year, -43);
        assert_eq!(date.month, 3);
        assert_eq!(date.day, 15);
        let timestamp = get_data(hstmt, 2, SQL_C_TYPE_TIMESTAMP, unset_timestamp());
        assert_eq!(timestamp.year, -43);
        assert_eq!(timestamp.month, 3);
        assert_eq!(timestamp.day, 15);
        assert_eq!(timestamp.hour, 0);
    }
}

fn fetch_infinite_values(hstmt: SQLHSTMT) {
    // infinite values have no date and time parts
    close_cursor(hstmt);
    exec_sql(hstmt, "SELECT 'infinity'::TIMESTAMP, '-infinity'::DATE");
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
        assert_eq!(access_diagnostic(hstmt, SQL_HANDLE_STMT).0, "22007");
    }
}
