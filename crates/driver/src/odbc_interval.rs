//! INTERVAL values as `SQL_INTERVAL_STRUCT`s (SQLGetData with the `SQL_C_INTERVAL_*` types).

use duckdb_neo::{logical_type::LogicalTypeID, types::IntervalValue, value::Value};
use odbc_defs::*;

use crate::common::{OdbcResult, cast_to, temporal::interval::*};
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
            let cast = cast_to(conn, value, LogicalTypeID::Interval)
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

/// Sets the fields of an `SQL_INTERVAL_STRUCT` from an INTERVAL; the setters build on each other (an hour on the
/// days, minutes on the hours, and so on).
pub(crate) trait IntervalFields {
    /// Sets the fields of the SQL_C_INTERVAL_* type `target_type` (any other one is MINUTE TO SECOND) and the sign.
    fn set_interval(&mut self, interval: &IntervalValue, target_type: SQLSMALLINT);
    /// The sign of the most significant non-zero part (months, days, then microseconds).
    fn set_signal(&mut self, interval: &IntervalValue);
    fn set_year(&mut self, interval: &IntervalValue);
    fn set_month(&mut self, interval: &IntervalValue);
    fn set_day(&mut self, interval: &IntervalValue);
    fn day_second(&self) -> SQL_DAY_SECOND_STRUCT;
    fn set_hour(&mut self, interval: &IntervalValue);
    fn set_minute(&mut self, interval: &IntervalValue);
    fn set_second(&mut self, interval: &IntervalValue);
    fn set_year_to_month(&mut self, interval: &IntervalValue);
    fn set_day_to_hour(&mut self, interval: &IntervalValue);
    /// Moves the minutes out of the fraction.
    fn split_minutes(&mut self);
    /// Moves the seconds out of the fraction.
    fn split_seconds(&mut self);
    fn set_day_to_minute(&mut self, interval: &IntervalValue);
    fn set_day_to_second(&mut self, interval: &IntervalValue);
    fn set_hour_to_minute(&mut self, interval: &IntervalValue);
    fn set_hour_to_second(&mut self, interval: &IntervalValue);
    fn set_minute_to_second(&mut self, interval: &IntervalValue);
}

impl IntervalFields for SQL_INTERVAL_STRUCT {
    fn set_interval(&mut self, interval: &IntervalValue, target_type: SQLSMALLINT) {
        match target_type {
            SQL_C_INTERVAL_YEAR => self.set_year(interval),
            SQL_C_INTERVAL_MONTH => self.set_month(interval),
            SQL_C_INTERVAL_DAY => self.set_day(interval),
            SQL_C_INTERVAL_HOUR => self.set_hour(interval),
            SQL_C_INTERVAL_MINUTE => self.set_minute(interval),
            SQL_C_INTERVAL_SECOND => self.set_second(interval),
            SQL_C_INTERVAL_YEAR_TO_MONTH => self.set_year_to_month(interval),
            SQL_C_INTERVAL_DAY_TO_HOUR => self.set_day_to_hour(interval),
            SQL_C_INTERVAL_DAY_TO_MINUTE => self.set_day_to_minute(interval),
            SQL_C_INTERVAL_DAY_TO_SECOND => self.set_day_to_second(interval),
            SQL_C_INTERVAL_HOUR_TO_MINUTE => self.set_hour_to_minute(interval),
            SQL_C_INTERVAL_HOUR_TO_SECOND => self.set_hour_to_second(interval),
            _ => self.set_minute_to_second(interval),
        }
        self.set_signal(interval);
    }

    fn set_signal(&mut self, interval: &IntervalValue) {
        let negative = if interval.months != 0 {
            interval.months < 0
        } else if interval.days != 0 {
            interval.days < 0
        } else {
            interval.micros < 0
        };
        self.interval_sign = if negative { SQL_TRUE } else { SQL_FALSE };
    }

    fn set_year(&mut self, interval: &IntervalValue) {
        self.interval_type = SQL_IS_YEAR;
        self.intval.year_month.year =
            (interval.months.wrapping_abs() / MONTHS_PER_YEAR) as SQLUINTEGER;
    }

    fn set_month(&mut self, interval: &IntervalValue) {
        self.interval_type = SQL_IS_MONTH;
        self.intval.year_month.month = interval.months.wrapping_abs() as SQLUINTEGER;
    }

    fn set_day(&mut self, interval: &IntervalValue) {
        self.interval_type = SQL_IS_DAY;
        // the absolute value of days
        self.intval.day_second.day = interval
            .days
            .wrapping_add(interval.months.wrapping_mul(DAYS_PER_MONTH))
            .wrapping_abs() as SQLUINTEGER;
    }

    fn day_second(&self) -> SQL_DAY_SECOND_STRUCT {
        // SAFETY: SQL_DAY_SECOND_STRUCT has no invalid bit patterns.
        unsafe { self.intval.day_second }
    }

    fn set_hour(&mut self, interval: &IntervalValue) {
        // firstly, set number of days
        self.set_day(interval);
        self.interval_type = SQL_IS_HOUR;
        let day = i64::from(self.day_second().day);
        let hour = day * HOURS_PER_DAY + abs_micros(interval) / MICROS_PER_HOUR;
        self.intval.day_second.hour = hour as SQLUINTEGER;
        // remaining stores into the fraction
        self.intval.day_second.fraction = (abs_micros(interval) % MICROS_PER_HOUR) as SQLUINTEGER;
    }

    fn set_minute(&mut self, interval: &IntervalValue) {
        // firstly, set number of hours
        self.set_hour(interval);
        self.interval_type = SQL_IS_MINUTE;
        let parts = self.day_second();
        let minute =
            i64::from(parts.hour) * MINS_PER_HOUR + i64::from(parts.fraction) / MICROS_PER_MINUTE;
        self.intval.day_second.minute = minute as SQLUINTEGER;
        self.intval.day_second.fraction =
            (i64::from(parts.fraction) % MICROS_PER_MINUTE) as SQLUINTEGER;
    }

    fn set_second(&mut self, interval: &IntervalValue) {
        // firstly, set number of minutes
        self.set_minute(interval);
        self.interval_type = SQL_IS_SECOND;
        let parts = self.day_second();
        self.intval.day_second.second = (i64::from(parts.minute) * SECS_PER_MINUTE) as SQLUINTEGER;
        // only the minutes count towards the seconds: the whole seconds of the microseconds are dropped
        self.intval.day_second.fraction = (abs_micros(interval) % MICROS_PER_SEC) as SQLUINTEGER;
    }

    fn set_year_to_month(&mut self, interval: &IntervalValue) {
        self.set_year(interval);
        // fraction of years stored as months
        self.intval.year_month.month =
            (interval.months.wrapping_abs() % MONTHS_PER_YEAR) as SQLUINTEGER;
        self.interval_type = SQL_IS_YEAR_TO_MONTH;
    }

    fn set_day_to_hour(&mut self, interval: &IntervalValue) {
        self.set_day(interval);
        self.interval_type = SQL_IS_DAY_TO_HOUR;
        self.intval.day_second.hour = (abs_micros(interval) / MICROS_PER_HOUR) as SQLUINTEGER;
        self.intval.day_second.fraction = (abs_micros(interval) % MICROS_PER_HOUR) as SQLUINTEGER;
    }

    fn split_minutes(&mut self) {
        let fraction = i64::from(self.day_second().fraction);
        self.intval.day_second.minute = (fraction / MICROS_PER_MINUTE) as SQLUINTEGER;
        self.intval.day_second.fraction = (fraction % MICROS_PER_MINUTE) as SQLUINTEGER;
    }

    fn split_seconds(&mut self) {
        let fraction = i64::from(self.day_second().fraction);
        self.intval.day_second.second = (fraction / MICROS_PER_SEC) as SQLUINTEGER;
        self.intval.day_second.fraction = (fraction % MICROS_PER_SEC) as SQLUINTEGER;
    }

    fn set_day_to_minute(&mut self, interval: &IntervalValue) {
        self.set_day_to_hour(interval);
        self.interval_type = SQL_IS_DAY_TO_MINUTE;
        self.split_minutes();
    }

    fn set_day_to_second(&mut self, interval: &IntervalValue) {
        self.set_day_to_minute(interval);
        self.interval_type = SQL_IS_DAY_TO_SECOND;
        self.split_seconds();
    }

    fn set_hour_to_minute(&mut self, interval: &IntervalValue) {
        self.set_hour(interval);
        self.interval_type = SQL_IS_HOUR_TO_MINUTE;
        self.split_minutes();
    }

    fn set_hour_to_second(&mut self, interval: &IntervalValue) {
        self.set_hour_to_minute(interval);
        self.interval_type = SQL_IS_HOUR_TO_SECOND;
        self.split_seconds();
    }

    fn set_minute_to_second(&mut self, interval: &IntervalValue) {
        self.set_minute(interval);
        self.interval_type = SQL_IS_MINUTE_TO_SECOND;
        self.split_seconds();
    }
}

/// The datetime interval code of an interval type, `None` for any other type.
pub(crate) fn interval_code(value_type: SQLSMALLINT) -> Option<SQLSMALLINT> {
    Some(match value_type {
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
        _ => return None,
    })
}
