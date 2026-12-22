use duckdb_odbc_tests::*;

const EXPECTED_ERROR: &str = "error";
const E: &str = EXPECTED_ERROR;
const EPSILON: f64 = 0.0000001;

const ALL_TYPES: [[&str; 2]; 15] = [
    ["boolean", "true"],
    ["bytea", r"\x464F4F"],
    ["char", "x"],
    ["int8", "1234567890"],
    ["int2", "12345"],
    ["int4", "1234567"],
    ["text", "textdata"],
    ["float4", "1.234"],
    ["double", "1.23456789012"],
    ["varchar", "foobar"],
    ["date", "2011-02-13"],
    ["time", "13:23:34"],
    ["timestamp", "2011-02-15 15:49:18"],
    ["interval", "10 years -11 months -12 days 13:14:00"],
    ["numeric", "1234.567890"],
];

const ALL_SQL_TYPES: [SQLSMALLINT; 34] = [
    SQL_C_CHAR,
    SQL_C_WCHAR,
    SQL_C_SSHORT,
    SQL_C_USHORT,
    SQL_C_SLONG,
    SQL_C_ULONG,
    SQL_C_FLOAT,
    SQL_C_DOUBLE,
    SQL_C_BIT,
    SQL_C_STINYINT,
    SQL_C_UTINYINT,
    SQL_C_SBIGINT,
    SQL_C_UBIGINT,
    SQL_C_BINARY,
    SQL_C_BOOKMARK,
    SQL_C_VARBOOKMARK,
    SQL_C_TYPE_DATE,
    SQL_C_TYPE_TIME,
    SQL_C_TYPE_TIMESTAMP,
    SQL_C_NUMERIC,
    SQL_C_GUID,
    SQL_C_INTERVAL_YEAR,
    SQL_C_INTERVAL_MONTH,
    SQL_C_INTERVAL_DAY,
    SQL_C_INTERVAL_HOUR,
    SQL_C_INTERVAL_MINUTE,
    SQL_C_INTERVAL_SECOND,
    SQL_C_INTERVAL_YEAR_TO_MONTH,
    SQL_C_INTERVAL_DAY_TO_HOUR,
    SQL_C_INTERVAL_DAY_TO_MINUTE,
    SQL_C_INTERVAL_DAY_TO_SECOND,
    SQL_C_INTERVAL_HOUR_TO_MINUTE,
    SQL_C_INTERVAL_HOUR_TO_SECOND,
    SQL_C_INTERVAL_MINUTE_TO_SECOND,
];

// RESULTS[type_index][sql_type_index] is ALL_TYPES[type_index] fetched as ALL_SQL_TYPES[sql_type_index], in rows of
// CHAR, WCHAR / SSHORT..DOUBLE / BIT..UBIGINT / BINARY, BOOKMARK, VARBOOKMARK / DATE..GUID / INTERVAL YEAR..SECOND /
// INTERVAL YEAR_TO_MONTH..MINUTE_TO_SECOND.
#[rustfmt::skip]
const RESULTS: [[&str; 34]; 15] = [
    // boolean
    [
        "true", "true",
        "1", "1", "1", "1", "1.000000", "1.000000",
        E, "1", "1", "1", "1",
        "74727565", "1", "74727565",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // bytea
    [
        "F4F4F", "F4F4F",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "4634463446", E, "4634463446",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // char
    [
        "x", "x",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "78", E, "78",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // int8
    [
        "1234567890", "1234567890",
        E, E, "1234567890", "1234567890", "1234567936.000000", "1234567890.000000",
        E, E, E, "1234567890", "1234567890",
        "31323334353637383930", "1234567890", "31323334353637383930",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // int2
    [
        "12345", "12345",
        "12345", "12345", "12345", "12345", "12345.000000", "12345.000000",
        E, E, E, "12345", "12345",
        "3132333435", "12345", "3132333435",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // int4
    [
        "1234567", "1234567",
        E, E, "1234567", "1234567", "1234567.000000", "1234567.000000",
        E, E, E, "1234567", "1234567",
        "31323334353637", "1234567", "31323334353637",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // text
    [
        "textdata", "textdata",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "7465787464617461", E, "7465787464617461",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // float4
    [
        "1.234", "1.234",
        "1", "1", "1", "1", "1.234000", "1.2339999676",
        E, "1", "1", "1", "1",
        "312E323334", "1", "312E323334",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // double
    [
        "1.23456789012", "1.23456789012",
        "1", "1", "1", "1", "1.234568", "1.234568",
        E, "1", "1", "1", "1",
        "312E3233343536373839303132", "1", "312E3233343536373839303132",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // varchar
    [
        "foobar", "foobar",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "666F6F626172", E, "666F6F626172",
        E, E, E, E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // date
    [
        "2011-02-13", "2011-02-13",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "323031312D30322D3133", E, "323031312D30322D3133",
        "2011-2-13", E, "2011-2-13-0-0-0-0", E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // time
    [
        "13:23:34", "13:23:34",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "31333A32333A3334", E, "31333A32333A3334",
        E, "13-23-34", "1970-01-01-13-23-34-0", E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // timestamp
    [
        "2011-02-15 15:49:18", "2011-02-15 15:49:18",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "323031312D30322D31352031353A34393A3138", E, "323031312D30322D31352031353A34393A3138",
        "2011-2-15", "15-49-18", "2011-2-15-15-49-18-0", E, E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
    // interval
    [
        "9 years 1 month -12 days 13:14:00", "9 years 1 month -12 days 13:14:00",
        E, E, E, E, E, E,
        E, E, E, E, E,
        "392079656172732031206D6F6E7468202D313220646179732031333A31343A3030", E, "392079656172732031206D6F6E7468202D313220646179732031333A31343A3030",
        E, E, E, E, E,
        "0-9", "0-109", "0-3258", "0-78205", "0-4692314", "0-281538840",
        "0-9-1", "0-3258-13", "0-3258-13-14", "0-3258-13-14-0-0", "0-78205-14", "0-78205-14-0-0", "0-4692314-0-0",
    ],
    // numeric
    [
        "1234.568", "1234.568",
        "1234", "1234", "1234", "1234", "1234.567993", "1234.568000",
        E, E, E, "1234", "1234",
        "313233342E353638", "1234", "313233342E353638",
        E, E, E, "18:3:1:88D61200000000000000000000000000", E,
        E, E, E, E, E, E,
        E, E, E, E, E, E, E,
    ],
];

// Equal within `EPSILON`, or within a relative tolerance of 100 `f32` epsilons.
fn approx_eq(actual: f64, expected: f64) -> bool {
    let margin_comparison =
        |margin: f64| expected + margin >= actual && actual + margin >= expected;
    margin_comparison(EPSILON)
        || margin_comparison(f64::from(f32::EPSILON) * 100.0 * expected.abs())
}

fn stoi(s: &str) -> i64 {
    s.parse()
        .unwrap_or_else(|_| panic!("not an integer: {s:?}"))
}

fn stoull(s: &str) -> u64 {
    s.parse()
        .unwrap_or_else(|_| panic!("not an integer: {s:?}"))
}

fn read<T: Copy>(result: &[u8]) -> T {
    assert!(result.len() >= size_of::<T>());
    unsafe { result.as_ptr().cast::<T>().read_unaligned() }
}

#[track_caller]
fn convert_to_types(sql_type: SQLSMALLINT, result: &[u8], expected_result: &str) {
    match sql_type {
        SQL_C_CHAR => {
            assert_eq!(convert_to_string(result), expected_result);
        }
        SQL_C_WCHAR => {
            for (i, expected_char) in expected_result.bytes().enumerate() {
                let wresult = SQLWCHAR::from_ne_bytes([result[2 * i], result[2 * i + 1]]);
                assert_eq!(wresult, SQLWCHAR::from(expected_char));
            }
        }
        SQL_C_SSHORT => assert_eq!(read::<i16>(result), stoi(expected_result) as i16),
        SQL_C_USHORT => assert_eq!(read::<u16>(result), stoi(expected_result) as u16),
        SQL_C_SLONG => assert_eq!(
            read::<SQLINTEGER>(result),
            stoi(expected_result) as SQLINTEGER
        ),
        SQL_C_ULONG => assert_eq!(
            read::<SQLUINTEGER>(result),
            stoi(expected_result) as SQLUINTEGER
        ),
        SQL_C_FLOAT => {
            let actual = read::<SQLREAL>(result);
            let expected: SQLREAL = expected_result.parse().unwrap();
            assert!(
                approx_eq(f64::from(actual), f64::from(expected)),
                "{actual} != Approx({expected})"
            );
        }
        SQL_C_DOUBLE => {
            let actual = read::<SQLDOUBLE>(result);
            let expected: SQLDOUBLE = expected_result.parse().unwrap();
            assert!(
                approx_eq(actual, expected),
                "{actual} != Approx({expected})"
            );
        }
        SQL_C_BIT => assert_eq!(read::<u8>(result), stoi(expected_result) as u8),
        SQL_C_STINYINT => assert_eq!(read::<i8>(result), stoi(expected_result) as i8),
        SQL_C_UTINYINT => assert_eq!(read::<u8>(result), stoi(expected_result) as u8),
        SQL_C_SBIGINT => assert_eq!(read::<SQLBIGINT>(result), stoi(expected_result)),
        // SQL_C_BOOKMARK is SQL_C_UBIGINT (64-bit) or SQL_C_ULONG, SQL_C_VARBOOKMARK is SQL_C_BINARY.
        SQL_C_UBIGINT => assert_eq!(read::<SQLUBIGINT>(result), stoull(expected_result)),
        SQL_C_BINARY => {
            assert_eq!(
                convert_hex_to_string(result, expected_result.len()),
                expected_result
            );
        }
        SQL_C_TYPE_DATE => {
            let date = read::<SQL_DATE_STRUCT>(result);
            let split_expected_result: Vec<&str> = expected_result.split('-').collect();
            assert_eq!(i64::from(date.year), stoi(split_expected_result[0]));
            assert_eq!(i64::from(date.month), stoi(split_expected_result[1]));
            assert_eq!(i64::from(date.day), stoi(split_expected_result[2]));
        }
        SQL_C_TYPE_TIME => {
            let time = read::<SQL_TIME_STRUCT>(result);
            let split_expected_result: Vec<&str> = expected_result.split('-').collect();
            assert_eq!(i64::from(time.hour), stoi(split_expected_result[0]));
            assert_eq!(i64::from(time.minute), stoi(split_expected_result[1]));
            assert_eq!(i64::from(time.second), stoi(split_expected_result[2]));
        }
        SQL_C_TYPE_TIMESTAMP => {
            let timestamp = read::<SQL_TIMESTAMP_STRUCT>(result);
            let split_expected_result: Vec<&str> = expected_result.split('-').collect();
            assert_eq!(i64::from(timestamp.year), stoi(split_expected_result[0]));
            assert_eq!(i64::from(timestamp.month), stoi(split_expected_result[1]));
            assert_eq!(i64::from(timestamp.day), stoi(split_expected_result[2]));
            assert_eq!(i64::from(timestamp.hour), stoi(split_expected_result[3]));
            assert_eq!(i64::from(timestamp.minute), stoi(split_expected_result[4]));
            assert_eq!(i64::from(timestamp.second), stoi(split_expected_result[5]));
            assert_eq!(
                i64::from(timestamp.fraction),
                stoi(split_expected_result[6])
            );
        }
        SQL_C_NUMERIC => {
            let numeric = read::<SQL_NUMERIC_STRUCT>(result);
            let split_expected_result: Vec<&str> = expected_result.split(':').collect();
            assert_eq!(i64::from(numeric.precision), stoi(split_expected_result[0]));
            assert_eq!(i64::from(numeric.scale), stoi(split_expected_result[1]));
            assert_eq!(i64::from(numeric.sign), stoi(split_expected_result[2]));
            assert_eq!(
                convert_hex_to_string(&numeric.val, split_expected_result[3].len()),
                split_expected_result[3]
            );
        }
        // Never reached: the conversion never succeeds.
        SQL_C_GUID => {}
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
        | SQL_C_INTERVAL_MINUTE_TO_SECOND => {
            let interval = read::<SQL_INTERVAL_STRUCT>(result);
            let split_expected_result: Vec<i64> = expected_result.split('-').map(stoi).collect();
            assert_eq!(i64::from(interval.interval_sign), split_expected_result[0]);
            // SAFETY: both union members are plain integers.
            let (year_month, day_second) =
                unsafe { (interval.intval.year_month, interval.intval.day_second) };
            let expected = &split_expected_result[1..];
            let actual: Vec<SQLUINTEGER> = match interval.interval_type {
                SQL_IS_YEAR => vec![year_month.year],
                SQL_IS_MONTH => vec![year_month.month],
                SQL_IS_DAY => vec![day_second.day],
                SQL_IS_HOUR => vec![day_second.hour],
                SQL_IS_MINUTE => vec![day_second.minute],
                SQL_IS_SECOND => vec![day_second.second],
                SQL_IS_YEAR_TO_MONTH => vec![year_month.year, year_month.month],
                SQL_IS_DAY_TO_HOUR => vec![day_second.day, day_second.hour],
                SQL_IS_DAY_TO_MINUTE => vec![day_second.day, day_second.hour, day_second.minute],
                SQL_IS_DAY_TO_SECOND => vec![
                    day_second.day,
                    day_second.hour,
                    day_second.minute,
                    day_second.second,
                    day_second.fraction,
                ],
                SQL_IS_HOUR_TO_MINUTE => vec![day_second.hour, day_second.minute],
                SQL_IS_HOUR_TO_SECOND => vec![
                    day_second.hour,
                    day_second.minute,
                    day_second.second,
                    day_second.fraction,
                ],
                SQL_IS_MINUTE_TO_SECOND => {
                    vec![day_second.minute, day_second.second, day_second.fraction]
                }
                other => panic!("Unknown interval type {other}"),
            };
            assert!(
                expected.len() >= actual.len(),
                "{expected_result:?} for interval type {}",
                interval.interval_type
            );
            for (actual, expected) in actual.iter().zip(expected) {
                assert_eq!(i64::from(*actual), *expected);
            }
        }
        _ => panic!("Unknown type {sql_type}"),
    }
}

// Names the conversion that failed when an assertion panics while it lives.
struct ConversionContext(String);

impl Drop for ConversionContext {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("while checking {}", self.0);
        }
    }
}

#[track_caller]
fn convert_and_check(
    hstmt: SQLHSTMT,
    type_: &str,
    type_to_convert: &str,
    sql_type: SQLSMALLINT,
    expected_result: &str,
    content_size: SQLLEN,
) {
    let query = format!("SELECT $${type_to_convert}$$::{type_}");
    let _context = ConversionContext(format!(
        "{query} as C type {sql_type} (buffer length {content_size})"
    ));

    // Not zeroed, so a missing terminator does not go unnoticed.
    let mut content = [0xCD as SQLCHAR; 256];
    let mut content_len: SQLLEN = 0;
    let ret = unsafe {
        execute_and_check!(
            &query,
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar(&query).as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        SQLGetData(
            hstmt,
            1,
            sql_type,
            content.as_mut_ptr().cast(),
            content_size,
            &mut content_len,
        )
    };
    if expected_result == EXPECTED_ERROR {
        assert_eq!(ret, SQL_ERROR, "{query} as C type {sql_type}");
        return;
    }
    if ret != SQL_SUCCESS && ret != SQL_SUCCESS_WITH_INFO {
        panic!("SQLGetData failed: {query} as C type {sql_type} returned {ret}");
    }
    convert_to_types(sql_type, &content, expected_result);

    unsafe {
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
}

#[test]
fn test_converting_using_sqlgetdata() {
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
    }

    for (type_index, [type_, type_to_convert]) in ALL_TYPES.iter().enumerate() {
        for (sql_type_index, sql_type) in ALL_SQL_TYPES.iter().enumerate() {
            convert_and_check(
                hstmt,
                type_,
                type_to_convert,
                *sql_type,
                RESULTS[type_index][sql_type_index],
                256,
            );
        }
    }

    // Conversion to GUID throws error if the string is not of correct form
    convert_and_check(
        hstmt,
        "text",
        "543c5e21-435a-440b-943c-64af1ad571f1",
        SQL_C_GUID,
        EXPECTED_ERROR,
        256,
    );

    // Test for truncations
    convert_and_check(hstmt, "text", "foobar", SQL_C_CHAR, "foob", 5);
    convert_and_check(hstmt, "text", "foobar", SQL_C_CHAR, "fooba", 6);
    convert_and_check(hstmt, "text", "foobar", SQL_C_CHAR, "foobar", 7);

    convert_and_check(hstmt, "text", "foobar", SQL_C_WCHAR, "foob", 10);
    convert_and_check(hstmt, "text", "foobar", SQL_C_WCHAR, "foob", 11);
    convert_and_check(hstmt, "text", "foobar", SQL_C_WCHAR, "fooba", 12);
    convert_and_check(hstmt, "text", "foobar", SQL_C_WCHAR, "fooba", 13);
    convert_and_check(hstmt, "text", "foobar", SQL_C_WCHAR, "foobar", 14);

    convert_and_check(hstmt, "text", "", SQL_C_CHAR, "", 256);

    // Timestamp subtypes -> DATE, TIME and TIMESTAMP
    for (sql_type, expected_result) in [
        (SQL_C_TYPE_DATE, "2021-7-15"),
        (SQL_C_TYPE_TIME, "12-30-0"),
        (SQL_C_TYPE_TIMESTAMP, "2021-7-15-12-30-0-0"),
    ] {
        for type_ in ["timestamp_s", "timestamp_ms", "timestamp", "timestamp_ns"] {
            convert_and_check(
                hstmt,
                type_,
                "2021-07-15 12:30:00",
                sql_type,
                expected_result,
                256,
            );
        }
    }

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

    disconnect_from_database(env, dbc);
}

#[test]
fn test_sqlgetdata_with_sql_c_default_type() {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;

    let (env, dbc) = connect_to_database();

    let mut value: SQLSMALLINT = 0;
    let mut out_len: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );

        execute_and_check!(
            "SQLExecDirect",
            hstmt,
            SQLExecDirect,
            hstmt,
            convert_to_sqlchar("SELECT CAST(42 AS BIGINT)").as_mut_ptr(),
            SQL_NTS
        );

        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
        execute_and_check!(
            "SQLGetData",
            hstmt,
            SQLGetData,
            hstmt,
            1,
            SQL_C_DEFAULT,
            (&raw mut value).cast(),
            size_of_val(&value) as SQLLEN,
            &mut out_len
        );
    }
    assert_eq!(42, value);
    assert_eq!(2, out_len);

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

    disconnect_from_database(env, dbc);
}
