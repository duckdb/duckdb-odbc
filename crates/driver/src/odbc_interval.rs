//! INTERVAL values as `SQL_INTERVAL_STRUCT`s (SQLGetData with the `SQL_C_INTERVAL_*` types).

use duckdb_neo::{logical_type::LogicalTypeID, types::IntervalValue, value::Value};
use odbc_defs::*;

use crate::common::{OdbcResult, create_type, temporal::interval::*};
use crate::diagnostic::SqlState;
use crate::handles::OdbcHandleStmt;

/// The interval of an INTERVAL value, or of a VARCHAR one that casts to INTERVAL; `None` otherwise, with a diagnostic
/// when the cast failed.
pub(crate) fn get_interval(
    value: &Value,
    hstmt: &mut OdbcHandleStmt,
) -> OdbcResult<Option<IntervalValue>> {
    match value.logical_type()?.id()? {
        LogicalTypeID::Interval => Ok(value.get::<IntervalValue>()?),
        LogicalTypeID::Varchar => {
            let conn = hstmt.dbc().connection();
            let cast = create_type(conn, LogicalTypeID::Interval)
                .and_then(|interval_type| Ok(value.cast(conn, &interval_type)?))
                .and_then(|interval| Ok(interval.get::<IntervalValue>()?));
            match cast {
                Ok(interval) => Ok(interval),
                Err(error) => {
                    hstmt.set_diag(
                        SQL_ERROR,
                        "OdbcInterval::GetInterval",
                        &error.raw_message(),
                        SqlState::ST_22007,
                    );
                    Ok(None)
                }
            }
        }
        _ => Ok(None),
    }
}

fn abs_micros(interval: &IntervalValue) -> i64 {
    interval.micros.wrapping_abs()
}

/// The sign of the most significant non-zero part (months, days, then microseconds).
pub(crate) fn set_signal(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    let negative = if interval.months != 0 {
        interval.months < 0
    } else if interval.days != 0 {
        interval.days < 0
    } else {
        interval.micros < 0
    };
    interval_struct.interval_sign = if negative { SQL_TRUE } else { SQL_FALSE };
}

pub(crate) fn set_year(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    interval_struct.interval_type = SQL_IS_YEAR;
    interval_struct.intval.year_month.year =
        (interval.months.wrapping_abs() / MONTHS_PER_YEAR) as SQLUINTEGER;
}

pub(crate) fn set_month(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    interval_struct.interval_type = SQL_IS_MONTH;
    interval_struct.intval.year_month.month = interval.months.wrapping_abs() as SQLUINTEGER;
}

pub(crate) fn set_day(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    interval_struct.interval_type = SQL_IS_DAY;
    // the absolute value of days
    interval_struct.intval.day_second.day = interval
        .days
        .wrapping_add(interval.months.wrapping_mul(DAYS_PER_MONTH))
        .wrapping_abs() as SQLUINTEGER;
}

fn day_second(interval_struct: &SQL_INTERVAL_STRUCT) -> SQL_DAY_SECOND_STRUCT {
    // SAFETY: SQL_DAY_SECOND_STRUCT has no invalid bit patterns.
    unsafe { interval_struct.intval.day_second }
}

pub(crate) fn set_hour(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    // firstly, set number of days
    set_day(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_HOUR;
    let day = i64::from(day_second(interval_struct).day);
    let hour = day * HOURS_PER_DAY + abs_micros(interval) / MICROS_PER_HOUR;
    interval_struct.intval.day_second.hour = hour as SQLUINTEGER;
    // remaining stores into the fraction
    interval_struct.intval.day_second.fraction =
        (abs_micros(interval) % MICROS_PER_HOUR) as SQLUINTEGER;
}

pub(crate) fn set_minute(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    // firstly, set number of hours
    set_hour(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_MINUTE;
    let parts = day_second(interval_struct);
    let minute =
        i64::from(parts.hour) * MINS_PER_HOUR + i64::from(parts.fraction) / MICROS_PER_MINUTE;
    interval_struct.intval.day_second.minute = minute as SQLUINTEGER;
    interval_struct.intval.day_second.fraction =
        (i64::from(parts.fraction) % MICROS_PER_MINUTE) as SQLUINTEGER;
}

pub(crate) fn set_second(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    // firstly, set number of minutes
    set_minute(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_SECOND;
    let parts = day_second(interval_struct);
    interval_struct.intval.day_second.second =
        (i64::from(parts.minute) * SECS_PER_MINUTE) as SQLUINTEGER;
    // only the minutes count towards the seconds: the whole seconds of the microseconds are dropped
    interval_struct.intval.day_second.fraction =
        (abs_micros(interval) % MICROS_PER_SEC) as SQLUINTEGER;
}

pub(crate) fn set_day_to_hour(interval: &IntervalValue, interval_struct: &mut SQL_INTERVAL_STRUCT) {
    set_day(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_DAY_TO_HOUR;
    interval_struct.intval.day_second.hour =
        (abs_micros(interval) / MICROS_PER_HOUR) as SQLUINTEGER;
    interval_struct.intval.day_second.fraction =
        (abs_micros(interval) % MICROS_PER_HOUR) as SQLUINTEGER;
}

// Moves the minutes out of the fraction.
fn split_minutes(interval_struct: &mut SQL_INTERVAL_STRUCT) {
    let fraction = i64::from(day_second(interval_struct).fraction);
    interval_struct.intval.day_second.minute = (fraction / MICROS_PER_MINUTE) as SQLUINTEGER;
    interval_struct.intval.day_second.fraction = (fraction % MICROS_PER_MINUTE) as SQLUINTEGER;
}

// Moves the seconds out of the fraction.
fn split_seconds(interval_struct: &mut SQL_INTERVAL_STRUCT) {
    let fraction = i64::from(day_second(interval_struct).fraction);
    interval_struct.intval.day_second.second = (fraction / MICROS_PER_SEC) as SQLUINTEGER;
    interval_struct.intval.day_second.fraction = (fraction % MICROS_PER_SEC) as SQLUINTEGER;
}

pub(crate) fn set_day_to_minute(
    interval: &IntervalValue,
    interval_struct: &mut SQL_INTERVAL_STRUCT,
) {
    set_day_to_hour(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_DAY_TO_MINUTE;
    split_minutes(interval_struct);
}

pub(crate) fn set_day_to_second(
    interval: &IntervalValue,
    interval_struct: &mut SQL_INTERVAL_STRUCT,
) {
    set_day_to_minute(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_DAY_TO_SECOND;
    split_seconds(interval_struct);
}

pub(crate) fn set_hour_to_minute(
    interval: &IntervalValue,
    interval_struct: &mut SQL_INTERVAL_STRUCT,
) {
    set_hour(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_HOUR_TO_MINUTE;
    split_minutes(interval_struct);
}

pub(crate) fn set_hour_to_second(
    interval: &IntervalValue,
    interval_struct: &mut SQL_INTERVAL_STRUCT,
) {
    set_hour_to_minute(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_HOUR_TO_SECOND;
    split_seconds(interval_struct);
}

pub(crate) fn set_minute_to_second(
    interval: &IntervalValue,
    interval_struct: &mut SQL_INTERVAL_STRUCT,
) {
    set_minute(interval, interval_struct);
    interval_struct.interval_type = SQL_IS_MINUTE_TO_SECOND;
    split_seconds(interval_struct);
}

pub(crate) fn is_interval_type(value_type: SQLSMALLINT) -> bool {
    get_interval_code(value_type) != SQL_ERROR
}

pub(crate) fn get_interval_code(value_type: SQLSMALLINT) -> SQLSMALLINT {
    match value_type {
        SQL_C_INTERVAL_YEAR => SQL_CODE_YEAR,
        SQL_C_INTERVAL_MONTH => SQL_CODE_MONTH,
        SQL_C_INTERVAL_DAY => SQL_CODE_DAY,
        SQL_C_INTERVAL_HOUR => SQL_CODE_HOUR,
        SQL_C_INTERVAL_MINUTE => SQL_CODE_MINUTE,
        SQL_C_INTERVAL_SECOND => SQL_CODE_SECOND,
        SQL_C_INTERVAL_YEAR_TO_MONTH => SQL_CODE_YEAR_TO_MONTH,
        SQL_C_INTERVAL_DAY_TO_HOUR => SQL_CODE_DAY_TO_HOUR,
        SQL_C_INTERVAL_DAY_TO_MINUTE => SQL_CODE_DAY_TO_MINUTE,
        SQL_C_INTERVAL_DAY_TO_SECOND => SQL_CODE_DAY_TO_SECOND,
        SQL_C_INTERVAL_HOUR_TO_MINUTE => SQL_CODE_HOUR_TO_MINUTE,
        SQL_C_INTERVAL_HOUR_TO_SECOND => SQL_CODE_HOUR_TO_SECOND,
        SQL_C_INTERVAL_MINUTE_TO_SECOND => SQL_CODE_MINUTE_TO_SECOND,
        _ => SQL_ERROR,
    }
}
