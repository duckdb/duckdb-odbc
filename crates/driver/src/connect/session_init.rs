//! The session init SQL file of a DSN (`session_init_sql_file`): SQL run once when a database is opened, and SQL run
//! on every connection, below a marker comment.

use duckdb_neo::{Parameters, instance::Instance};
use odbc_defs::*;

use crate::common::{OdbcResult, string_util, utf8_text};
use crate::diagnostic::SqlState;
use crate::driver;
use crate::file_io;
use crate::handle_functions::set_diagnostic_record;
use crate::handles::{OdbcHandleDbc, OdbcHandleStmt};
use crate::sha256;
use crate::statement_functions;

pub(crate) const SQL_FILE_OPTION: &str = "session_init_sql_file";
pub(crate) const SQL_FILE_SHA256_OPTION: &str = "session_init_sql_file_sha256";

const SQL_FILE_MAX_SIZE_BYTES: u64 = 1 << 20;
// As the regular expression the messages show.
const CONN_INIT_MARKER: &str = "/\\*\\s*DUCKDB_CONNECTION_INIT_BELOW_MARKER\\s*\\*/";
const CONN_INIT_MARKER_WORD: &str = "DUCKDB_CONNECTION_INIT_BELOW_MARKER";

#[derive(Debug, Default)]
pub(crate) struct SessionInitSqlFile {
    pub(crate) db_init_sql: String,
    pub(crate) conn_init_sql: String,
    pub(crate) orig_file_text: String,
}

impl SessionInitSqlFile {
    pub(crate) fn is_empty(&self) -> bool {
        self.db_init_sql.is_empty()
            && self.conn_init_sql.is_empty()
            && self.orig_file_text.is_empty()
    }
}

fn is_regex_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

// The length of the marker at the start of `text`, if it starts with one.
fn marker_len(text: &[u8]) -> Option<usize> {
    let mut pos = text.strip_prefix(b"/*").map(|_| 2)?;
    while pos < text.len() && is_regex_space(text[pos]) {
        pos += 1;
    }
    pos += text[pos..]
        .strip_prefix(CONN_INIT_MARKER_WORD.as_bytes())
        .map(|_| CONN_INIT_MARKER_WORD.len())?;
    while pos < text.len() && is_regex_space(text[pos]) {
        pos += 1;
    }
    text[pos..].strip_prefix(b"*/").map(|_| pos + 2)
}

// Splits at each marker; a trailing empty part is dropped.
fn split_by_marker(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut parts = Vec::new();
    let mut part_begin = 0;
    let mut pos = 0;
    while pos < bytes.len() {
        match marker_len(&bytes[pos..]) {
            Some(len) => {
                parts.push(&text[part_begin..pos]);
                pos += len;
                part_begin = pos;
            }
            None => pos += 1,
        }
    }
    if part_begin < text.len() || parts.is_empty() {
        parts.push(&text[part_begin..]);
    }
    parts
}

pub(crate) fn read_sql_file(
    session_init_sql_file: &str,
    session_init_sql_file_sha256: &str,
) -> OdbcResult<SessionInitSqlFile> {
    if session_init_sql_file.is_empty() {
        return Ok(SessionInitSqlFile::default());
    }
    if !file_io::file_exists(session_init_sql_file) {
        return Err(format!(
            "Specified session init SQL file not found, path: {session_init_sql_file}"
        )
        .into());
    }
    let file_size = file_io::file_size_bytes(session_init_sql_file)?;
    if file_size > SQL_FILE_MAX_SIZE_BYTES {
        return Err(format!(
            "Specified session init SQL file size: {file_size} exceeds max allowed size: {SQL_FILE_MAX_SIZE_BYTES}"
        )
        .into());
    }
    let file_bytes = file_io::file_read_to_string(session_init_sql_file, file_size)?;

    if !session_init_sql_file_sha256.is_empty() {
        let expected_sha256 = session_init_sql_file_sha256.to_ascii_lowercase();
        let actual_sha256 = sha256::sha256_hex(&file_bytes);
        // compared with the configured digest as written: an upper-case one never matches, while the message shows it
        // lower-cased
        if actual_sha256 != session_init_sql_file_sha256 {
            return Err(format!(
                "Session init SQL file SHA-256 mismatch, expected: {expected_sha256}, actual: {actual_sha256}"
            )
            .into());
        }
    }

    let orig_file_text = utf8_text(&file_bytes)?.to_owned();
    let parts = split_by_marker(&orig_file_text);
    if parts.len() > 2 {
        return Err(format!(
            "Connection init marker: '{CONN_INIT_MARKER}' can only be specified once"
        )
        .into());
    }
    let db_init_sql = string_util::trim_string(parts[0]);
    let conn_init_sql = parts
        .get(1)
        .map_or_else(String::new, |part| string_util::trim_string(part));
    Ok(SessionInitSqlFile {
        db_init_sql,
        conn_init_sql,
        orig_file_text,
    })
}

/// Runs the db init SQL on a new database.
pub(crate) fn run_db_init(instance: &Instance, db_init_sql: &str) -> OdbcResult<()> {
    let conn = instance.connect()?;
    for statement in conn.parse(db_init_sql)? {
        conn.execute(statement?, Parameters::None)?;
    }
    Ok(())
}

// Runs `query` on a new statement of the connection, as SQLAllocHandle + SQLExecDirect would.
fn run_query_with_stmt(dbc: &mut OdbcHandleDbc, query: &str) -> SQLRETURN {
    let dbc_ptr: *mut OdbcHandleDbc = dbc;
    // SAFETY: dbc is live; the statement is freed before returning.
    let hstmt = unsafe { &mut *OdbcHandleStmt::alloc(dbc_ptr) };
    // the length is cut to a SQLSMALLINT, wrapping around for a longer query
    let length = usize::try_from(query.len() as SQLSMALLINT).unwrap_or(0);
    hstmt.base.odbc_diagnostic.clean();
    let exec_ret = statement_functions::exec_direct_stmt(hstmt, &query.as_bytes()[..length]);
    if !SQL_SUCCEEDED(exec_ret) {
        let message = match hstmt.base.odbc_diagnostic.diag_records.first() {
            Some(record) => {
                // the message as it fits the 1024 bytes buffer of SQLGetDiagRec
                let text = record.sql_diag_message_text.as_bytes();
                let text = String::from_utf8_lossy(&text[..text.len().min(1023)]).into_owned();
                format!("{}: {}", record.sql_diag_sqlstate, text)
            }
            None => "N/A".to_owned(),
        };
        set_diagnostic_record(
            // SAFETY: dbc_ptr is dbc; it is used through the pointer while the statement refers to it.
            unsafe { &mut *dbc_ptr },
            exec_ret,
            "SQLDriverConnect",
            &format!("Connection init error:\n{message}\n{query}"),
            SqlState::ST_42000,
            "",
        );
    }
    statement_functions::close_stmt(hstmt);
    // SAFETY: the statement was allocated above and is not used after.
    unsafe { driver::free_handle(SQL_HANDLE_STMT, (hstmt as *mut OdbcHandleStmt).cast()) };
    exec_ret
}

/// Runs the connection init SQL on the connection of `dbc`.
pub(crate) fn run(dbc: &mut OdbcHandleDbc, sql_file: &SessionInitSqlFile) -> SQLRETURN {
    if !sql_file.conn_init_sql.is_empty() {
        let ret = run_query_with_stmt(dbc, &sql_file.conn_init_sql);
        if !SQL_SUCCEEDED(ret) {
            return ret;
        }
    }
    set_diagnostic_record(
        dbc,
        SQL_SUCCESS_WITH_INFO,
        "SQLDriverConnect",
        &format!("Session init SQL:\n{}", sql_file.orig_file_text),
        SqlState::ST_01000,
        "",
    )
}

#[cfg(test)]
mod tests {
    use super::split_by_marker;

    #[test]
    fn split_by_marker_splits_at_each_marker() {
        assert_eq!(
            split_by_marker("a /* DUCKDB_CONNECTION_INIT_BELOW_MARKER */ b"),
            vec!["a ", " b"]
        );
        assert_eq!(
            split_by_marker("a /*DUCKDB_CONNECTION_INIT_BELOW_MARKER*/"),
            vec!["a "]
        );
        assert_eq!(
            split_by_marker("/*\nDUCKDB_CONNECTION_INIT_BELOW_MARKER\t*/b"),
            vec!["", "b"]
        );
        assert_eq!(
            split_by_marker("a /* /* DUCKDB_CONNECTION_INIT_BELOW_MARKER */ b"),
            vec!["a /* ", " b"]
        );
        assert_eq!(
            split_by_marker("a /* DUCKDB_CONNECTION_INIT_BELOW */ b"),
            vec!["a /* DUCKDB_CONNECTION_INIT_BELOW */ b"]
        );
        let three = "a /* DUCKDB_CONNECTION_INIT_BELOW_MARKER */ b /* DUCKDB_CONNECTION_INIT_BELOW_MARKER */ c";
        assert_eq!(split_by_marker(three).len(), 3);
        assert_eq!(split_by_marker(""), vec![""]);
    }
}
