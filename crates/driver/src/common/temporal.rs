//! Conversions between DuckDB's temporal storage values, days since 1970-01-01 (`DATE`), microseconds of the day
//! (`TIME`) and microseconds since 1970-01-01 (`TIMESTAMP`), and their parts, with DuckDB's ranges, infinities and
//! error messages. jiff does the calendar; times of day stay plain arithmetic, as DuckDB's `TIME` includes 24:00:00,
//! which jiff's `civil::Time` does not.

use odbc_defs::{SQL_DATE_STRUCT, SQL_TIME_STRUCT, SQLSMALLINT, SQLUSMALLINT};

pub(crate) mod interval {
    pub(crate) const MONTHS_PER_YEAR: i32 = 12;
    pub(crate) const DAYS_PER_MONTH: i32 = 30;
    pub(crate) const HOURS_PER_DAY: i64 = 24;
    pub(crate) const MINS_PER_HOUR: i64 = 60;
    pub(crate) const SECS_PER_MINUTE: i64 = 60;
    pub(crate) const MICROS_PER_MSEC: i64 = 1000;
    pub(crate) const MICROS_PER_SEC: i64 = 1_000_000;
    pub(crate) const MICROS_PER_MINUTE: i64 = MICROS_PER_SEC * SECS_PER_MINUTE;
    pub(crate) const MICROS_PER_HOUR: i64 = MICROS_PER_MINUTE * MINS_PER_HOUR;
    pub(crate) const MICROS_PER_DAY: i64 = MICROS_PER_HOUR * HOURS_PER_DAY;
    pub(crate) const NANOS_PER_MICRO: i64 = 1000;
}

/// The parts of a date: year, month (1-12) and day (1-31).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DateParts {
    pub(crate) year: i32,
    pub(crate) month: i32,
    pub(crate) day: i32,
}

/// The parts of a time of day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimeParts {
    pub(crate) hour: i32,
    pub(crate) minute: i32,
    pub(crate) second: i32,
    pub(crate) micros: i32,
}

/// The parts as an ODBC struct, each truncated to the field's width.
impl From<DateParts> for SQL_DATE_STRUCT {
    fn from(parts: DateParts) -> Self {
        SQL_DATE_STRUCT {
            year: parts.year as SQLSMALLINT,
            month: parts.month as SQLUSMALLINT,
            day: parts.day as SQLUSMALLINT,
        }
    }
}

/// The parts as an ODBC struct, each truncated to the field's width; the struct has no fraction of a second.
impl From<TimeParts> for SQL_TIME_STRUCT {
    fn from(parts: TimeParts) -> Self {
        SQL_TIME_STRUCT {
            hour: parts.hour as SQLUSMALLINT,
            minute: parts.minute as SQLUSMALLINT,
            second: parts.second as SQLUSMALLINT,
        }
    }
}

pub(crate) mod date {
    use duckdb_neo::types::DateValue;
    use jiff::civil;

    use super::DateParts;

    pub(crate) const INFINITY_DAYS: i32 = i32::MAX;
    pub(crate) const NINFINITY_DAYS: i32 = -i32::MAX;

    /// The Gregorian calendar, and with it the weekdays, repeats every 400 years.
    pub(crate) const DAYS_PER_400_YEARS: i64 = 146_097;

    const DATE_MIN_YEAR: i32 = -5877641;
    const DATE_MIN_MONTH: i32 = 6;
    const DATE_MIN_DAY: i32 = 25;
    const DATE_MAX_YEAR: i32 = 5881580;
    const DATE_MAX_MONTH: i32 = 7;
    const DATE_MAX_DAY: i32 = 10;

    // The years of `civil::Date::MIN` and `MAX`. DuckDB's dates reach millions of years further: those go through the
    // 400-year cycle that jiff covers.
    const JIFF_YEARS: std::ops::RangeInclusive<i32> = -9999..=9999;

    // As DuckDB's Date::IsValid except for the length of each month, which jiff checks: the range of DATE ends a few
    // days short of the 32-bit day numbers.
    fn is_valid(year: i32, month: i32, day: i32) -> bool {
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return false;
        }
        if !(DATE_MIN_YEAR..=DATE_MAX_YEAR).contains(&year) {
            return false;
        }
        if year == DATE_MIN_YEAR
            && (month < DATE_MIN_MONTH || (month == DATE_MIN_MONTH && day < DATE_MIN_DAY))
        {
            return month == DATE_MIN_MONTH && day == DATE_MIN_DAY - 2;
        }
        if year == DATE_MAX_YEAR
            && (month > DATE_MAX_MONTH || (month == DATE_MAX_MONTH && day > DATE_MAX_DAY))
        {
            return false;
        }
        true
    }

    pub(crate) fn try_from_date(year: i32, month: i32, day: i32) -> Option<i32> {
        if !is_valid(year, month, day) {
            return None;
        }

        let cycles = if JIFF_YEARS.contains(&year) {
            0
        } else {
            year.div_euclid(400)
        };
        let date = civil::Date::new((year - cycles * 400) as i16, month as i8, day as i8).ok()?;
        Some((i64::from(DateValue::from(date).0) + i64::from(cycles) * DAYS_PER_400_YEARS) as i32)
    }

    pub(crate) fn from_date(year: i32, month: i32, day: i32) -> Result<i32, String> {
        try_from_date(year, month, day)
            .ok_or_else(|| format!("Date out of range: {year}-{month}-{day}"))
    }

    pub(crate) fn convert(days: i32) -> DateParts {
        let (date, cycles) = match Option::<civil::Date>::from(DateValue(days)) {
            Some(date) => (date, 0),
            None => {
                let cycles = i64::from(days).div_euclid(DAYS_PER_400_YEARS);
                let days_in_cycle = (i64::from(days) - cycles * DAYS_PER_400_YEARS) as i32;
                let date = Option::<civil::Date>::from(DateValue(days_in_cycle))
                    .expect("the 400 years after 1970 are within jiff's range");
                (date, cycles as i32)
            }
        };
        DateParts {
            year: i32::from(date.year()) + cycles * 400,
            month: i32::from(date.month()),
            day: i32::from(date.day()),
        }
    }

    pub(crate) fn is_finite(days: i32) -> bool {
        days != INFINITY_DAYS && days != NINFINITY_DAYS
    }
}

pub(crate) mod time {
    use super::TimeParts;
    use super::interval::*;

    pub(crate) fn from_time(
        hour: i32,
        minute: i32,
        second: i32,
        micros: i32,
    ) -> Result<i64, String> {
        // DuckDB's TIME includes the end of the day
        let is_end_of_day = (hour, minute, second, micros) == (24, 0, 0, 0);
        let is_within_day = (0..=23).contains(&hour)
            && (0..=59).contains(&minute)
            && (0..=59).contains(&second)
            && (0..MICROS_PER_SEC).contains(&i64::from(micros));
        if !is_within_day && !is_end_of_day {
            return Err(format!(
                "Time out of range: {hour}:{minute}:{second}.{micros}"
            ));
        }
        Ok(from_parts(TimeParts {
            hour,
            minute,
            second,
            micros,
        }))
    }

    pub(crate) fn from_parts(parts: TimeParts) -> i64 {
        ((i64::from(parts.hour) * MINS_PER_HOUR + i64::from(parts.minute)) * SECS_PER_MINUTE
            + i64::from(parts.second))
            * MICROS_PER_SEC
            + i64::from(parts.micros)
    }

    pub(crate) fn convert(micros: i64) -> TimeParts {
        let mut time = micros;
        let hour = (time / MICROS_PER_HOUR) as i32;
        time -= i64::from(hour) * MICROS_PER_HOUR;
        let minute = (time / MICROS_PER_MINUTE) as i32;
        time -= i64::from(minute) * MICROS_PER_MINUTE;
        let second = (time / MICROS_PER_SEC) as i32;
        time -= i64::from(second) * MICROS_PER_SEC;
        TimeParts {
            hour,
            minute,
            second,
            micros: time as i32,
        }
    }
}

pub(crate) mod timestamp {
    use super::interval::*;
    use super::{DateParts, TimeParts, date, time};

    pub(crate) const INFINITY_VALUE: i64 = i64::MAX;
    pub(crate) const NINFINITY_VALUE: i64 = -i64::MAX;

    pub(crate) fn is_finite(micros: i64) -> bool {
        micros != INFINITY_VALUE && micros != NINFINITY_VALUE
    }

    fn try_from_datetime(days: i32, time_micros: i64) -> Option<i64> {
        let result = i64::from(days)
            .checked_mul(MICROS_PER_DAY)?
            .checked_add(time_micros)?;
        is_finite(result).then_some(result)
    }

    fn get_date_unchecked(micros: i64) -> i32 {
        ((micros + i64::from(micros < 0)) / MICROS_PER_DAY - i64::from(micros < 0)) as i32
    }

    fn get_time_unchecked(micros: i64) -> i64 {
        micros.rem_euclid(MICROS_PER_DAY)
    }

    // The parts of a timestamp; an infinite one gets the parts of the infinite date and midnight.
    fn to_parts(micros: i64) -> (DateParts, TimeParts) {
        let days = get_date(micros);
        let time_micros = if is_finite(micros) {
            get_time_unchecked(micros)
        } else {
            0
        };
        (date::convert(days), time::convert(time_micros))
    }

    // A timestamp from its parts, `None` unless converting back gives the same parts.
    fn try_from_parts(date_parts: DateParts, time_parts: TimeParts) -> Option<i64> {
        let time_micros = time::from_parts(time_parts);
        let micros = date::try_from_date(date_parts.year, date_parts.month, date_parts.day)
            .and_then(|days| try_from_datetime(days, time_micros))
            .unwrap_or(0);
        (to_parts(micros) == (date_parts, time_parts)).then_some(micros)
    }

    pub(crate) fn from_datetime(days: i32, time_micros: i64) -> Result<i64, String> {
        if !date::is_finite(days) {
            return Err("Date and time not in timestamp range".to_owned());
        }
        try_from_datetime(days, time_micros)
            .ok_or_else(|| "Date and time not in timestamp range".to_owned())
    }

    pub(crate) fn try_from_date(days: i32) -> Option<i64> {
        if !date::is_finite(days) {
            return Some(if days > 0 {
                INFINITY_VALUE
            } else {
                NINFINITY_VALUE
            });
        }
        try_from_parts(date::convert(days), time::convert(0))
    }

    pub(crate) fn convert(micros: i64) -> Result<(DateParts, TimeParts), String> {
        if !is_finite(micros) {
            return Err("Can't get TIME of infinite TIMESTAMP".to_owned());
        }
        Ok(to_parts(micros))
    }

    pub(crate) fn get_date(micros: i64) -> i32 {
        if !is_finite(micros) {
            return if micros > 0 {
                date::INFINITY_DAYS
            } else {
                date::NINFINITY_DAYS
            };
        }
        get_date_unchecked(micros)
    }

    pub(crate) fn get_time(micros: i64) -> Result<i64, String> {
        if !is_finite(micros) {
            return Err("Can't get TIME of infinite TIMESTAMP".to_owned());
        }
        Ok(get_time_unchecked(micros))
    }

    pub(crate) fn from_epoch_seconds(seconds: i64) -> Result<i64, String> {
        seconds
            .checked_mul(MICROS_PER_SEC)
            .ok_or_else(|| "Could not convert Timestamp(S) to Timestamp(US)".to_owned())
    }

    pub(crate) fn from_epoch_ms(ms: i64) -> Result<i64, String> {
        ms.checked_mul(MICROS_PER_MSEC)
            .ok_or_else(|| "Could not convert Timestamp(MS) to Timestamp(US)".to_owned())
    }

    pub(crate) fn from_epoch_nano_seconds(ns: i64) -> i64 {
        ns / NANOS_PER_MICRO
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_round_trips() {
        assert_eq!(date::from_date(1970, 1, 1), Ok(0));
        assert_eq!(date::from_date(2024, 2, 29), Ok(19782));
        assert_eq!(date::from_date(1969, 12, 31), Ok(-1));
        assert_eq!(date::from_date(1, 1, 1), Ok(-719162));
        assert_eq!(date::from_date(-1, 3, 1), Ok(-719834));
        for days in [-1_000_000, -719162, -1, 0, 1, 19782, 2_932_896, 1_000_000] {
            let parts = date::convert(days);
            assert_eq!(
                date::try_from_date(parts.year, parts.month, parts.day),
                Some(days)
            );
        }
    }

    #[test]
    fn date_out_of_range() {
        assert_eq!(
            date::from_date(2023, 2, 29),
            Err("Date out of range: 2023-2-29".to_owned())
        );
        assert_eq!(
            date::from_date(2024, 13, 1),
            Err("Date out of range: 2024-13-1".to_owned())
        );
        assert_eq!(
            date::from_date(2024, 4, 31),
            Err("Date out of range: 2024-4-31".to_owned())
        );
        assert!(date::try_from_date(5881580, 7, 10).is_some());
        assert!(date::try_from_date(5881580, 7, 11).is_none());
        assert!(date::try_from_date(-5877641, 6, 25).is_some());
        assert!(date::try_from_date(-5877641, 6, 24).is_none());
    }

    #[test]
    fn date_beyond_jiff_range() {
        assert_eq!(
            (
                i32::from(jiff::civil::Date::MIN.year()),
                i32::from(jiff::civil::Date::MAX.year())
            ),
            (-9999, 9999)
        );
        // day numbers from DuckDB
        for (year, month, day, days) in [
            (9999, 12, 31, 2932896),
            (10000, 1, 1, 2932897),
            (10000, 2, 29, 2932956),
            (32767, 12, 31, 11248737),
            (294247, 1, 10, 106751991),
            (5881580, 7, 10, 2147483646),
            (-9998, 1, 1, -4371222),
            (-9999, 12, 31, -4371223),
            (-10000, 2, 29, -4371894),
            (-32768, 1, 1, -12687794),
            (-290308, 12, 22, -106751991),
            (-5877641, 6, 25, -2147483646),
        ] {
            assert_eq!(date::from_date(year, month, day), Ok(days));
            assert_eq!(date::convert(days), DateParts { year, month, day });
        }
        assert_eq!(
            date::from_date(10100, 2, 29),
            Err("Date out of range: 10100-2-29".to_owned())
        );
        assert_eq!(date::try_from_date(-10400, 2, 29), Some(-4517991));
        // the DuckDB range ends with the day before the 32-bit minimum, then that minimum
        assert_eq!(date::try_from_date(-5877641, 6, 23), Some(i32::MIN));
        assert!(date::try_from_date(-5877641, 6, 24).is_none());
        assert!(date::try_from_date(-5877641, 6, 22).is_none());
        assert_eq!(
            date::convert(i32::MIN),
            DateParts {
                year: -5877641,
                month: 6,
                day: 23
            }
        );
        for days in (i32::MIN..=i32::MAX).step_by(9_999_991) {
            let parts = date::convert(days);
            let shifted = date::convert(days.wrapping_add(date::DAYS_PER_400_YEARS as i32));
            if days < i32::MAX - date::DAYS_PER_400_YEARS as i32 {
                assert_eq!(
                    shifted,
                    DateParts {
                        year: parts.year + 400,
                        ..parts
                    }
                );
            }
            if date::is_finite(days) && days > i32::MIN + 2 {
                assert_eq!(
                    date::try_from_date(parts.year, parts.month, parts.day),
                    Some(days)
                );
            }
        }
    }

    #[test]
    fn date_infinities() {
        assert!(!date::is_finite(i32::MAX));
        assert!(!date::is_finite(-i32::MAX));
        assert!(date::is_finite(i32::MIN));
        // DuckDB's CivilFromDays of the infinite date
        assert_eq!(
            date::convert(i32::MAX),
            DateParts {
                year: 5881580,
                month: 7,
                day: 11
            }
        );
    }

    #[test]
    fn time_conversions() {
        assert_eq!(time::from_time(1, 2, 3, 4), Ok(3_723_000_004));
        assert_eq!(
            time::convert(3_723_000_004),
            TimeParts {
                hour: 1,
                minute: 2,
                second: 3,
                micros: 4
            }
        );
        assert_eq!(time::from_time(24, 0, 0, 0), Ok(86_400_000_000));
        assert_eq!(
            time::from_time(24, 0, 0, 1),
            Err("Time out of range: 24:0:0.1".to_owned())
        );
        assert_eq!(
            time::from_time(24, 0, 1, 0),
            Err("Time out of range: 24:0:1.0".to_owned())
        );
        assert_eq!(
            time::from_time(0, 0, 60, 0),
            Err("Time out of range: 0:0:60.0".to_owned())
        );
        assert_eq!(
            time::from_time(0, 0, 0, 1_000_000),
            Err("Time out of range: 0:0:0.1000000".to_owned())
        );
    }

    #[test]
    fn timestamp_conversions() {
        let days = date::from_date(2024, 1, 2).unwrap();
        let micros = time::from_time(3, 4, 5, 6).unwrap();
        let ts = timestamp::from_datetime(days, micros).unwrap();
        assert_eq!(ts, 1_704_164_645_000_006);
        let (d, t) = timestamp::convert(ts).unwrap();
        assert_eq!((d.year, d.month, d.day), (2024, 1, 2));
        assert_eq!((t.hour, t.minute, t.second, t.micros), (3, 4, 5, 6));
        assert_eq!(timestamp::get_date(ts), days);
        assert_eq!(timestamp::get_time(ts), Ok(micros));
        // the end of a day is the start of the next
        let end_of_day = time::from_time(24, 0, 0, 0).unwrap();
        assert_eq!(
            timestamp::from_datetime(days, end_of_day),
            timestamp::from_datetime(days + 1, 0)
        );
        // before the epoch
        assert_eq!(timestamp::get_date(-1), -1);
        assert_eq!(timestamp::get_time(-1), Ok(interval::MICROS_PER_DAY - 1));
    }

    #[test]
    fn timestamp_ranges() {
        assert_eq!(timestamp::get_date(i64::MAX), date::INFINITY_DAYS);
        assert_eq!(timestamp::get_date(-i64::MAX), date::NINFINITY_DAYS);
        assert_eq!(
            timestamp::get_time(i64::MAX),
            Err("Can't get TIME of infinite TIMESTAMP".to_owned())
        );
        assert!(timestamp::convert(-i64::MAX).is_err());
        assert_eq!(
            timestamp::from_datetime(date::INFINITY_DAYS, 0),
            Err("Date and time not in timestamp range".to_owned())
        );
        // the largest date: its timestamp would not fit 64 bits
        assert!(timestamp::from_datetime(date::from_date(5881580, 7, 10).unwrap(), 0).is_err());
        assert_eq!(
            timestamp::try_from_date(date::INFINITY_DAYS),
            Some(i64::MAX)
        );
        assert_eq!(
            timestamp::try_from_date(date::NINFINITY_DAYS),
            Some(-i64::MAX)
        );
        assert_eq!(timestamp::try_from_date(0), Some(0));
        assert_eq!(
            timestamp::try_from_date(date::from_date(300000, 1, 1).unwrap()),
            None
        );
        assert_eq!(timestamp::from_epoch_seconds(2), Ok(2_000_000));
        assert!(timestamp::from_epoch_seconds(i64::MAX / 10).is_err());
        assert_eq!(timestamp::from_epoch_ms(-3), Ok(-3000));
        assert_eq!(timestamp::from_epoch_nano_seconds(-1999), -1);
    }
}
