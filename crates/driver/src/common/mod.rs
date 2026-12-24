//! What the driver modules share: string helpers, the error type, the `OdbcType` of a result column or parameter,
//! and value/type helpers over duckdb-neo.

pub(crate) mod temporal;

use duckdb_neo::{
    Parameters, ToValue,
    connection::{Connection, HasFactory},
    error::{DuckDBError, Error},
    logical_type::{LogicalType, LogicalTypeID},
    value::Value,
};

/// The database path of an in-memory database.
pub(crate) const IN_MEMORY_PATH: &str = ":memory:";

//===--------------------------------------------------------------------===//
// Strings
//===--------------------------------------------------------------------===//

pub(crate) mod string_util {
    // Optimal string alignment distance, as DuckDB computes it for its own "did you mean" suggestions.
    fn levenshtein_distance(s1: &[u8], s2: &[u8]) -> usize {
        let (len1, len2) = (s1.len(), s2.len());
        if len1 == 0 {
            return len2;
        }
        if len2 == 0 {
            return len1;
        }

        let width = len2 + 1;
        let mut dist = vec![0usize; (len1 + 1) * width];
        for i in 0..=len1 {
            dist[i * width] = i;
        }
        for (j, cell) in dist.iter_mut().enumerate().take(len2 + 1) {
            *cell = j;
        }
        for i in 1..=len1 {
            for j in 1..=len2 {
                let cost = usize::from(s1[i - 1] != s2[j - 1]);
                let mut current = (dist[(i - 1) * width + j] + 1).min(dist[i * width + j - 1] + 1);
                current = current.min(dist[(i - 1) * width + j - 1] + cost);
                if i > 1 && j > 1 && s1[i - 1] == s2[j - 2] && s1[i - 2] == s2[j - 1] {
                    current = current.min(dist[(i - 2) * width + j - 2] + 1);
                }
                dist[i * width + j] = current;
            }
        }
        dist[len1 * width + len2]
    }

    /// "Did you mean" suggestions: the candidates closest to `input` by edit distance, after `message_prefix`.
    pub(crate) fn candidates_error_message(
        candidates: &[String],
        input: &str,
        message_prefix: &str,
    ) -> String {
        const THRESHOLD: usize = 5;
        const MAX_CANDIDATES: usize = 5;
        let input_bytes = input.as_bytes();
        let mut scores: Vec<(&String, usize)> = candidates
            .iter()
            .map(|candidate| {
                let candidate_bytes = candidate.as_bytes();
                let compared = &candidate_bytes[..input_bytes.len().min(candidate_bytes.len())];
                (candidate, levenshtein_distance(compared, input_bytes))
            })
            .collect();
        scores.sort_by(|a, b| {
            a.1.cmp(&b.1)
                .then_with(|| a.0.to_ascii_lowercase().cmp(&b.0.to_ascii_lowercase()))
        });
        if scores.is_empty() {
            return String::new();
        }
        // the closest candidate is always suggested, the others only when they are close enough
        let mut result = format!("\n{message_prefix}: ");
        for (i, (candidate, score)) in scores.iter().take(MAX_CANDIDATES).enumerate() {
            if i > 0 && *score > THRESHOLD {
                break;
            }
            if i > 0 {
                result += ", ";
            }
            result += "\"";
            result += candidate;
            result += "\"";
        }
        result
    }

    /// C's `isspace`, which also counts vertical tab (0x0b), unlike `u8::is_ascii_whitespace`.
    pub(crate) fn is_space(c: u8) -> bool {
        matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0c | 0x0b)
    }

    pub(crate) fn trim_string(s: &str) -> String {
        s.trim_matches(|c: char| c.is_ascii() && is_space(c as u8))
            .to_owned()
    }
}

//===--------------------------------------------------------------------===//
// Errors
//===--------------------------------------------------------------------===//

/// An error of the engine, or one the driver raises itself.
#[derive(Debug, Clone)]
pub(crate) enum OdbcError {
    Engine(Error),
    Driver(String),
}

// The error-type names DuckDB prefixes its messages with, as "<Type> Error: ".
const DUCKDB_ERROR_TYPES: &[&str] = &[
    "Invalid",
    "Out of Range",
    "Conversion",
    "Unknown Type",
    "Decimal",
    "Mismatch Type",
    "Divide by Zero",
    "Object Size",
    "Invalid type",
    "Serialization",
    "TransactionContext",
    "Not implemented",
    "Expression",
    "Catalog",
    "Parser",
    "Binder",
    "Planner",
    "Scheduler",
    "Executor",
    "Constraint",
    "Index",
    "Stat",
    "Connection",
    "Syntax",
    "Settings",
    "Optimizer",
    "NullPointer",
    "IO",
    "INTERRUPT",
    "FATAL",
    "INTERNAL",
    "Invalid Input",
    "Out of Memory",
    "Permission",
    "Parameter Not Resolved",
    "Parameter Not Allowed",
    "Dependency",
    "Missing Extension",
    "HTTP",
    "Extension Autoloading",
    "Sequence",
    "Invalid Configuration",
    "Data Corruption",
    "Resource In Use",
];

impl OdbcError {
    /// The full message, e.g. "Binder Error: ...".
    pub(crate) fn message(&self) -> &str {
        match self {
            OdbcError::Engine(error) => &error.message,
            OdbcError::Driver(message) => message,
        }
    }

    /// The message without DuckDB's error-type prefix: neo keeps only the prefixed text, so the prefix is stripped.
    pub(crate) fn raw_message(&self) -> String {
        match self {
            OdbcError::Engine(error) => strip_error_type(&error.message).to_owned(),
            OdbcError::Driver(message) => message.clone(),
        }
    }

    /// The error for a callback to report to the engine, which adds the error-type prefix again.
    pub(crate) fn into_callback_error(self) -> Error {
        match self {
            OdbcError::Engine(error) => Error {
                code: error.code,
                message: strip_error_type(&error.message).to_owned(),
            },
            OdbcError::Driver(message) => Error::api_error(message),
        }
    }

    pub(crate) fn code(&self) -> Option<DuckDBError> {
        match self {
            OdbcError::Engine(error) => Some(error.code),
            OdbcError::Driver(_) => None,
        }
    }
}

fn strip_error_type(message: &str) -> &str {
    for error_type in DUCKDB_ERROR_TYPES {
        if let Some(rest) = message.strip_prefix(error_type)
            && let Some(raw) = rest.strip_prefix(" Error: ")
        {
            return raw;
        }
    }
    message
}

impl From<Error> for OdbcError {
    fn from(error: Error) -> Self {
        OdbcError::Engine(error)
    }
}

impl From<String> for OdbcError {
    fn from(message: String) -> Self {
        OdbcError::Driver(message)
    }
}

impl From<&str> for OdbcError {
    fn from(message: &str) -> Self {
        OdbcError::Driver(message.to_owned())
    }
}

pub(crate) type OdbcResult<T> = Result<T, OdbcError>;

//===--------------------------------------------------------------------===//
// Types and values
//===--------------------------------------------------------------------===//

/// What the driver needs to know of a result column or parameter's type. Owned and cheap to clone, unlike
/// `LogicalType`, so that it can live in descriptor records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OdbcType {
    pub(crate) id: LogicalTypeID,
    /// Width and scale, for DECIMAL only. A DECIMAL wider than 38 digits is stored as a BIGNUM, and its width is
    /// bounded only by the u32 range.
    pub(crate) decimal_width: u32,
    pub(crate) decimal_scale: u32,
    /// The type as DuckDB renders it, e.g. "DECIMAL(18,3)" or "INTEGER[]".
    pub(crate) name: String,
    /// The name of the type's in-memory representation, e.g. "INT32" for INTEGER and DATE, which is what the driver
    /// reports as SQL_DESC_TYPE_NAME.
    pub(crate) physical_type_name: String,
}

impl Default for OdbcType {
    fn default() -> Self {
        OdbcType {
            id: LogicalTypeID::Invalid,
            decimal_width: 0,
            decimal_scale: 0,
            name: String::new(),
            physical_type_name: "INVALID".to_owned(),
        }
    }
}

// DecimalSignature of duckdb-neo keeps the width and scale as u8, a DECIMAL can be wider than that.
pub(crate) fn decimal_width_and_scale(logical_type: &LogicalType) -> OdbcResult<(u32, u32)> {
    let param = |index| -> OdbcResult<u32> {
        let value = logical_type.get_param(index)?.1.get::<u32>()?;
        Ok(value.ok_or_else(|| Error::api_error("DECIMAL logical type is missing a parameter"))?)
    };
    Ok((param(0)?, param(1)?))
}

impl TryFrom<&LogicalType> for OdbcType {
    type Error = OdbcError;

    fn try_from(logical_type: &LogicalType) -> OdbcResult<Self> {
        let id = logical_type.id()?;
        let (decimal_width, decimal_scale) = if id == LogicalTypeID::Decimal {
            decimal_width_and_scale(logical_type)?
        } else {
            (0, 0)
        };
        let physical_type_name = physical_type_name(logical_type, id, decimal_width)?.to_owned();
        Ok(OdbcType {
            id,
            decimal_width,
            decimal_scale,
            name: logical_type.to_text()?,
            physical_type_name,
        })
    }
}

impl OdbcType {
    pub(crate) fn is_unsigned(&self) -> bool {
        matches!(
            self.id,
            LogicalTypeID::UTinyInt
                | LogicalTypeID::USmallInt
                | LogicalTypeID::UInteger
                | LogicalTypeID::UBigInt
                | LogicalTypeID::UHugeInt
        )
    }
}

// The physical type DuckDB stores a type as, see LogicalType::GetInternalType.
fn physical_type_name(
    logical_type: &LogicalType,
    id: LogicalTypeID,
    decimal_width: u32,
) -> OdbcResult<&'static str> {
    use LogicalTypeID::*;
    Ok(match id {
        Boolean => "BOOL",
        TinyInt => "INT8",
        UTinyInt => "UINT8",
        SmallInt => "INT16",
        USmallInt => "UINT16",
        SqlNull | Date | Integer => "INT32",
        UInteger => "UINT32",
        BigInt | Time | TimeNs | Timestamp | TimestampSec | TimestampNs | TimestampMs | TimeTz
        | TimestampTz | TimestampTzNs => "INT64",
        UBigInt => "UINT64",
        UHugeInt => "UINT128",
        HugeInt | Uuid => "INT128",
        Float => "FLOAT",
        Double => "DOUBLE",
        BigNum | Varchar | Blob | Bit | Type | Geometry => "VARCHAR",
        Interval => "INTERVAL",
        Union | Struct => "STRUCT",
        List | Map => "LIST",
        Array => "ARRAY",
        Decimal => match decimal_width {
            0..=4 => "INT16",
            5..=9 => "INT32",
            10..=18 => "INT64",
            19..=38 => "INT128",
            // a wider DECIMAL stores its digits as a BIGNUM
            _ => "BIGNUM",
        },
        Enum => {
            let size = logical_type.param_count()?;
            if size <= usize::from(u8::MAX) {
                "UINT8"
            } else if size <= usize::from(u16::MAX) {
                "UINT16"
            } else {
                "UINT32"
            }
        }
        _ => "INVALID",
    })
}

/// The name DuckDB gives a type id, e.g. "TIMESTAMP_TZ".
pub(crate) fn type_id_to_string(id: LogicalTypeID) -> &'static str {
    use LogicalTypeID::*;
    match id {
        Invalid => "INVALID",
        SqlNull => "NULL",
        Unknown => "UNKNOWN",
        Any => "ANY",
        Type => "TYPE",
        Boolean => "BOOLEAN",
        TinyInt => "TINYINT",
        SmallInt => "SMALLINT",
        Integer => "INTEGER",
        BigInt => "BIGINT",
        Date => "DATE",
        Time => "TIME",
        TimestampSec => "TIMESTAMP_SEC",
        TimestampMs => "TIMESTAMP_MS",
        Timestamp => "TIMESTAMP",
        TimestampNs => "TIMESTAMP_NS",
        Decimal => "DECIMAL",
        Float => "FLOAT",
        Double => "DOUBLE",
        Varchar => "VARCHAR",
        Blob => "BLOB",
        Interval => "INTERVAL",
        UTinyInt => "UTINYINT",
        USmallInt => "USMALLINT",
        UInteger => "UINTEGER",
        UBigInt => "UBIGINT",
        TimestampTz => "TIMESTAMP_TZ",
        TimestampTzNs => "TIMESTAMP_TZ_NS",
        TimeTz => "TIME_TZ",
        TimeNs => "TIME_NS",
        Bit => "BIT",
        BigNum => "BIGNUM",
        UHugeInt => "UHUGEINT",
        HugeInt => "HUGEINT",
        Uuid => "UUID",
        Geometry => "GEOMETRY",
        Struct => "STRUCT",
        List => "LIST",
        Map => "MAP",
        Enum => "ENUM",
        Union => "UNION",
        Array => "ARRAY",
        _ => "UNKNOWN",
    }
}

/// The type with the given id.
pub(crate) fn create_type<C: HasFactory + ?Sized>(
    link: &C,
    id: LogicalTypeID,
) -> OdbcResult<LogicalType> {
    if id == LogicalTypeID::SqlNull {
        // the type of an untyped NULL is not built by id
        return Ok(LogicalType::from_text(link, "NULL")?);
    }
    Ok(LogicalType::create_from_id(link, id, Parameters::None)?)
}

/// `value` cast to the type with the given id.
pub(crate) fn cast_to<C: HasFactory + ?Sized>(
    link: &C,
    value: &Value,
    id: LogicalTypeID,
) -> OdbcResult<Value> {
    let target_type = create_type(link, id)?;
    Ok(value.cast(link, &target_type)?)
}

/// The value rendered as text: a VARCHAR as it is, any other value through `to_varchar`, its cast to VARCHAR.
pub(crate) fn value_to_string(
    value: &Value,
    to_varchar: impl FnOnce(&Value) -> OdbcResult<Value>,
) -> OdbcResult<String> {
    if value.logical_type()?.id()? == LogicalTypeID::Varchar {
        return Ok(value.get::<String>()?.unwrap_or_default());
    }
    Ok(to_varchar(value)?.get::<String>()?.unwrap_or_default())
}

/// `bytes` as text, with DuckDB's error when they are not UTF-8.
pub(crate) fn utf8_text(bytes: &[u8]) -> OdbcResult<&str> {
    duckdb_neo::validate_utf8(bytes)?;
    Ok(std::str::from_utf8(bytes)
        .map_err(|_| Error::invalid_input("Invalid Input Error: Input is not valid UTF-8"))?)
}

/// A VARCHAR value with the given text, which must be valid UTF-8.
pub(crate) fn create_varchar(conn: &Connection, bytes: &[u8]) -> OdbcResult<Value> {
    Ok(utf8_text(bytes)?.value(conn)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_message_strips_the_error_type() {
        let error = OdbcError::from(Error::invalid_input(
            "Invalid Input Error: Failed to cast value: x",
        ));
        assert_eq!(error.raw_message(), "Failed to cast value: x");
        assert_eq!(
            error.message(),
            "Invalid Input Error: Failed to cast value: x"
        );
        let error = OdbcError::from(Error::invalid_input("Conversion Error: Could not convert"));
        assert_eq!(error.raw_message(), "Could not convert");
        let error = OdbcError::from(Error::invalid_input("Something Error: kept"));
        assert_eq!(error.raw_message(), "Something Error: kept");
        let error = OdbcError::from("Date out of range: 1-2-3");
        assert_eq!(error.raw_message(), "Date out of range: 1-2-3");
    }

    #[test]
    fn into_callback_error_strips_the_error_type() {
        let error = OdbcError::from(Error {
            code: DuckDBError::DatabaseCatalog,
            message: "Catalog Error: Table with name nope does not exist!".to_owned(),
        })
        .into_callback_error();
        assert_eq!(error.code, DuckDBError::DatabaseCatalog);
        assert_eq!(error.message, "Table with name nope does not exist!");
        let error = OdbcError::from("no prefix").into_callback_error();
        assert_eq!(error.code, DuckDBError::Api);
        assert_eq!(error.message, "no prefix");
    }

    #[test]
    fn candidates_error_message_orders_by_distance() {
        let candidates: Vec<String> = ["threads", "thread_count", "memory_limit", "access_mode"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            string_util::candidates_error_message(&candidates, "thread", "Did you mean"),
            // "memory" is 6 edits from "thread", more than the threshold
            "\nDid you mean: \"thread_count\", \"threads\", \"access_mode\""
        );
        assert_eq!(
            string_util::candidates_error_message(&[], "x", "Did you mean"),
            ""
        );
    }

    #[test]
    fn trim_string_trims_ascii_whitespace() {
        assert_eq!(string_util::trim_string(" \t a b \r\n"), "a b");
        assert_eq!(string_util::trim_string("   "), "");
    }
}
