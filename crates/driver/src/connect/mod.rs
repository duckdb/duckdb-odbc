//! Connecting: parsing the connection string, reading the DSN's odbc.ini entries, sorting the
//! options by when DuckDB takes them (at startup, once the database runs, or on the connection), and opening the
//! shared database.

pub(crate) mod session_init;

use std::collections::BTreeMap;
#[cfg(not(windows))]
use std::ffi::c_char;
use std::ffi::{CStr, CString};
use std::sync::OnceLock;

use duckdb_neo::{
    Parameters,
    connection::{Connection, SettingScope},
    environment::{Environment, StorageLocation},
    instance::{Instance, InstanceBuilder},
    logical_type::LogicalTypeID,
};
use odbc_defs::*;

use crate::common::{
    IN_MEMORY_PATH, OdbcError, OdbcResult, cast_to, string_util, utf8_text, value_to_string,
};
use crate::diagnostic::SqlState;
use crate::handle_functions::set_diagnostic_record;
use crate::handles::OdbcHandleDbc;
use crate::widechar;

// The options of the driver itself, which are not DuckDB settings.
const ODBC_OPTIONS: [&str; 6] = [
    "database",
    "dsn",
    session_init::SQL_FILE_OPTION,
    session_init::SQL_FILE_SHA256_OPTION,
    ANSI_CODEPAGE_OPTION,
    STREAM_RESULTS_OPTION,
];

// The size of the buffer for a value of odbc.ini, in characters.
const MAX_INI_VALUE_LEN: usize = 256;

const ROW_DEL: char = ';';
const KEY_VAL_DEL: char = '=';

// Keys added automatically by Excel, PowerBI and other popular ODBC clients.
const IGNORE_KEYS: &[&str] = &[
    "driver",             // can be used by any client connecting without DSN
    "trusted_connection", // set by Power Query Connector by MotherDuck
    "uid",                // used by default for ODBC sources in Excel
    "pwd",                // likewise uid
];

// The encoding of the SQL_C_CHAR data: 'auto', 'utf8', 'system' or the number of a code page.
const ANSI_CODEPAGE_OPTION: &str = "ansi_codepage";

// Whether the query results are streamed: 'true' (default) or 'false'.
const STREAM_RESULTS_OPTION: &str = "odbc_stream_results";

/// The value of `key` in the section `dsn` of odbc.ini, `None` when it is missing or empty.
#[cfg(not(windows))]
fn read_ini_value(dsn: &CStr, key: &CStr) -> Result<Option<Vec<u8>>, ()> {
    let mut buf = [0 as c_char; MAX_INI_VALUE_LEN];
    // SAFETY: the strings are terminated, the buffer holds MAX_INI_VALUE_LEN bytes.
    let read_size = unsafe {
        odbc_defs::odbcinst::SQLGetPrivateProfileString(
            dsn.as_ptr(),
            key.as_ptr(),
            c"".as_ptr(),
            buf.as_mut_ptr(),
            MAX_INI_VALUE_LEN as i32,
            c"odbc.ini".as_ptr(),
        )
    };
    match read_size {
        0 => Ok(None),
        ..0 => Err(()),
        // SAFETY: the function terminates the value.
        _ => Ok(Some(
            unsafe { CStr::from_ptr(buf.as_ptr()) }.to_bytes().to_vec(),
        )),
    }
}

/// The value of `key` in the section `dsn` of odbc.ini, `None` when it is missing or empty. Windows keeps the entries
/// in the registry as UTF-16, and its ANSI function returns them in the system code page, not in UTF-8.
#[cfg(windows)]
fn read_ini_value(dsn: &CStr, key: &CStr) -> Result<Option<Vec<u8>>, ()> {
    let wide = |s: &CStr| widechar::utf8_to_utf16_lenient(s.to_bytes_with_nul()).0;
    let (dsn, key, file) = (wide(dsn), wide(key), wide(c"odbc.ini"));
    let mut buf = [0u16; MAX_INI_VALUE_LEN];
    // SAFETY: the strings are terminated, the buffer holds MAX_INI_VALUE_LEN characters.
    let read_size = unsafe {
        odbc_defs::odbcinst::SQLGetPrivateProfileStringW(
            dsn.as_ptr(),
            key.as_ptr(),
            [0].as_ptr(),
            buf.as_mut_ptr(),
            MAX_INI_VALUE_LEN as i32,
            file.as_ptr(),
        )
    };
    match read_size {
        0 => Ok(None),
        ..0 => Err(()),
        _ => {
            let len = buf.iter().position(|&unit| unit == 0).unwrap_or(buf.len());
            Ok(Some(widechar::utf16_to_utf8_lenient(&buf[..len]).0))
        }
    }
}

/// The environment of every instance the driver creates: database files are shared within an environment.
pub(crate) fn environment() -> OdbcResult<&'static Environment> {
    static ENVIRONMENT: OnceLock<Environment> = OnceLock::new();
    if let Some(environment) = ENVIRONMENT.get() {
        return Ok(environment);
    }

    let environment = Environment::new()?;
    Ok(ENVIRONMENT.get_or_init(|| environment))
}

struct OptionInfo {
    name: String,
    // session-only options are set on the connection
    global: bool,
}

// Keyed by the lower-case names and aliases. A failure is not cached: the next connection tries again.
fn get_duckdb_options() -> OdbcResult<&'static BTreeMap<String, OptionInfo>> {
    static OPTIONS: OnceLock<BTreeMap<String, OptionInfo>> = OnceLock::new();
    if let Some(options) = OPTIONS.get() {
        return Ok(options);
    }

    let mut options = BTreeMap::new();
    // an instance with nothing attached, just to describe the options
    let instance = Instance::new(environment()?)?;
    let config = instance.config()?;

    for option in config.options() {
        let option = option?;
        let name = option.canonical_name()?;
        let global = option.supports_scope(SettingScope::Global)?;
        let aliases = option.aliases()?;
        for key in std::iter::once(&name).chain(&aliases) {
            options
                .entry(key.to_ascii_lowercase())
                .or_insert(OptionInfo {
                    name: name.clone(),
                    global,
                });
        }
    }
    Ok(OPTIONS.get_or_init(|| options))
}

// Options that can only be written once the database is running.
const RUNTIME_OPTIONS: &[&str] = &[
    "allowed_directories",
    "allowed_paths",
    "disabled_filesystems",
    "enable_logging",
    "logging_level",
    "logging_mode",
    "logging_storage",
    "enabled_log_types",
    "disabled_log_types",
];

// Compares the settings as DuckDB stores them: e.g. "READ_WRITE" and "read_write", or a directory with and without a
// trailing separator, are the same setting.
fn has_settings(instance: &Instance, options: &[(String, String)]) -> bool {
    if options.is_empty() {
        return true;
    }

    let check = || -> OdbcResult<bool> {
        // an instance with nothing attached, to see the settings the options give
        let requested = Instance::new(environment()?)?;
        let requested_config = requested.config()?;
        let config = instance.config()?;

        for (name, value) in options {
            requested_config.set_text(name, value, SettingScope::Global)?;
            let (Some((wanted, _)), Some((current, _))) = (
                requested_config.try_get_value(name)?,
                config.try_get_value(name)?,
            ) else {
                return Ok(false);
            };
            if wanted.is_null()? || current.is_null()? {
                if wanted.is_null()? != current.is_null()? {
                    return Ok(false);
                }
                continue;
            }

            let wanted =
                value_to_string(&wanted, |v| cast_to(&requested, v, LogicalTypeID::Varchar))?;
            let current =
                value_to_string(&current, |v| cast_to(instance, v, LogicalTypeID::Varchar))?;
            if wanted != current {
                return Ok(false);
            }
        }
        Ok(true)
    };
    // an error is e.g. a value the option does not accept
    check().unwrap_or(false)
}

/// The parsing and execution of a connection request (SQLConnect, SQLDriverConnect).
pub(crate) struct Connect<'a> {
    dbc: &'a mut OdbcHandleDbc,
    duckdb_options: &'static BTreeMap<String, OptionInfo>,
    input_str: String,
    success_with_info: bool,
    // every option the connection can set, and whether it was set
    seen_config_options: BTreeMap<String, bool>,
    config_map: BTreeMap<String, String>,
}

impl<'a> Connect<'a> {
    /// A connection request on `dbc`; `Err` with the return code when the options DuckDB knows cannot be read.
    pub(crate) fn new(dbc: &'a mut OdbcHandleDbc, input_str: String) -> Result<Self, SQLRETURN> {
        let duckdb_options = match get_duckdb_options() {
            Ok(options) => options,
            Err(error) => {
                return Err(set_diagnostic_record(
                    dbc,
                    SQL_ERROR,
                    "SQLDriverConnect",
                    error.message(),
                    SqlState::ST_HY000,
                    "",
                ));
            }
        };
        // all the options, none set yet
        let mut seen_config_options: BTreeMap<String, bool> = duckdb_options
            .keys()
            .map(|name| (name.clone(), false))
            .collect();
        for name in ODBC_OPTIONS {
            seen_config_options.insert(name.to_owned(), false);
        }
        Ok(Connect {
            dbc,
            duckdb_options,
            input_str,
            success_with_info: false,
            seen_config_options,
            config_map: BTreeMap::new(),
        })
    }

    pub(crate) fn get_success_with_info(&self) -> bool {
        self.success_with_info
    }

    /// Whether `ret` succeeded, remembering an SQL_SUCCESS_WITH_INFO.
    pub(crate) fn set_success_with_info(&mut self, ret: SQLRETURN) -> bool {
        if !SQL_SUCCEEDED(ret) {
            return false;
        }
        if ret == SQL_SUCCESS_WITH_INFO {
            self.success_with_info = true;
        }
        true
    }

    fn set_diag(&mut self, ret: SQLRETURN, msg: &str, sqlstate: SqlState) -> SQLRETURN {
        set_diagnostic_record(self.dbc, ret, "SQLDriverConnect", msg, sqlstate, "")
    }

    // An unknown key is reported with SQL_SUCCESS_WITH_INFO and the closest names.
    fn find_matching_key(&mut self, input: &str) -> Option<String> {
        if self.seen_config_options.contains_key(input) {
            return Some(input.to_owned());
        }

        let candidates: Vec<String> = self.duckdb_options.keys().cloned().collect();
        let msg = string_util::candidates_error_message(&candidates, input, "Did you mean: ");
        self.set_diag(
            SQL_SUCCESS_WITH_INFO,
            &format!("Invalid keyword: '{input}'. {msg}"),
            SqlState::ST_01S09,
        );
        None
    }

    fn find_key_val_pair(&mut self, row: &str) -> SQLRETURN {
        let Some(val_pos) = row.find(KEY_VAL_DEL) else {
            // an equal '=' char must be present (syntax error)
            return self.set_diag(SQL_ERROR, "Invalid connection string", SqlState::ST_HY000);
        };
        let key_candidate = string_util::trim_string(&row[..val_pos].to_ascii_lowercase());
        // keys that can be ignored
        if IGNORE_KEYS.contains(&key_candidate.as_str()) {
            return SQL_SUCCESS;
        }

        let Some(key) = self.find_matching_key(&key_candidate) else {
            return SQL_SUCCESS_WITH_INFO;
        };
        if key == session_init::SQL_FILE_OPTION || key == session_init::SQL_FILE_SHA256_OPTION {
            return self.set_diag(
                SQL_ERROR,
                &format!(
                    "Options '{}' and '{}' can only be specified in DSN configuration in a file or registry.",
                    session_init::SQL_FILE_OPTION,
                    session_init::SQL_FILE_SHA256_OPTION
                ),
                SqlState::ST_01S09,
            );
        }

        let val = string_util::trim_string(&row[val_pos + 1..]);
        self.config_map.insert(key.clone(), val);
        self.seen_config_options.insert(key, true);
        SQL_SUCCESS
    }

    pub(crate) fn parse_input_str(&mut self) -> SQLRETURN {
        if self.input_str.is_empty() {
            return SQL_SUCCESS;
        }

        let input_str = std::mem::take(&mut self.input_str);
        let mut rest = input_str.as_str();
        while let Some(row_pos) = rest.find(ROW_DEL) {
            let ret = self.find_key_val_pair(&rest[..row_pos]);
            if !self.set_success_with_info(ret) {
                return ret;
            }
            rest = &rest[row_pos + 1..];
        }
        if !rest.is_empty() {
            let ret = self.find_key_val_pair(rest);
            if !self.set_success_with_info(ret) {
                return ret;
            }
        }
        // the DSN is needed to read from the odbc.ini file
        self.dbc
            .set_data_source_name(self.get_option_from_config_map("dsn", ""));
        if self.success_with_info {
            SQL_SUCCESS_WITH_INFO
        } else {
            SQL_SUCCESS
        }
    }

    // An unreadable entry is reported but does not fail the connection; a value that is not UTF-8 does.
    fn read_from_ini_file(&mut self) -> Result<(), SQLRETURN> {
        let dsn = self.dbc.get_data_source_name();
        if dsn.is_empty() {
            return Ok(());
        }
        let dsn_bytes = dsn.as_bytes();
        let dsn_bytes = &dsn_bytes[..dsn_bytes
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(dsn_bytes.len())];
        let dsn = CString::new(dsn_bytes).expect("cut at the first NUL");
        let unset: Vec<String> = self
            .seen_config_options
            .iter()
            .filter(|(_, seen)| !**seen)
            .map(|(key, _)| key.clone())
            .collect();
        for key in unset {
            let Ok(converted_key) = CString::new(key.as_str()) else {
                continue;
            };
            let value = match read_ini_value(&dsn, &converted_key) {
                Ok(Some(value)) => value,
                Ok(None) => continue,
                Err(()) => {
                    self.set_diag(
                        SQL_ERROR,
                        "Error reading from .odbc.ini",
                        SqlState::ST_01S09,
                    );
                    return Ok(());
                }
            };
            let value = match utf8_text(&value) {
                Ok(value) => value.to_owned(),
                Err(error) => {
                    return Err(self.set_diag(SQL_ERROR, error.message(), SqlState::ST_HY000));
                }
            };
            self.config_map.insert(key.clone(), value);
            self.seen_config_options.insert(key, true);
        }
        Ok(())
    }

    fn get_option_from_config_map(&self, option_name: &str, default_val: &str) -> String {
        if !self
            .seen_config_options
            .get(option_name)
            .copied()
            .unwrap_or(false)
        {
            return default_val.to_owned();
        }
        self.config_map
            .get(option_name)
            .cloned()
            .unwrap_or_default()
    }

    // Sets the encoding of the SQL_C_CHAR data from the 'ansi_codepage' option.
    fn set_ansi_codepage(&mut self) -> Result<(), SQLRETURN> {
        let option = self.get_option_from_config_map(ANSI_CODEPAGE_OPTION, "");
        let value = string_util::trim_string(&option).to_ascii_lowercase();
        let codepage = match value.as_str() {
            "" | "auto" => {
                self.dbc.set_ansi_codepage(None);
                return Ok(());
            }
            "utf8" | "utf-8" => Some(widechar::CODEPAGE_UTF8),
            "system" => Some(widechar::codepage_system()),
            // the digits are checked as parsing accepts a sign
            number if number.len() <= 5 && number.bytes().all(|b| b.is_ascii_digit()) => {
                number.parse().ok()
            }
            _ => None,
        };
        let Some(codepage) = codepage else {
            let msg = format!(
                "Invalid value '{option}' of the option '{ANSI_CODEPAGE_OPTION}', expected 'auto', 'utf8', \
                 'system' or the number of a code page"
            );
            return Err(self.set_diag(SQL_ERROR, &msg, SqlState::ST_HY024));
        };
        if !widechar::codepage_supported(codepage) {
            let reason = if cfg!(windows) {
                "it is not installed or does not leave ASCII characters as is"
            } else {
                "character data is converted to a code page on Windows only"
            };
            let msg = format!(
                "The code page {codepage} of the option '{ANSI_CODEPAGE_OPTION}' is not supported: {reason}"
            );
            return Err(self.set_diag(SQL_ERROR, &msg, SqlState::ST_HY024));
        }
        self.dbc.set_ansi_codepage(Some(codepage));
        Ok(())
    }

    // Enables or disables the streaming of the query results from the 'odbc_stream_results' option.
    fn set_stream_results(&mut self) -> Result<(), SQLRETURN> {
        let option = self.get_option_from_config_map(STREAM_RESULTS_OPTION, "");
        let value = string_util::trim_string(&option).to_ascii_lowercase();
        let stream_results = match value.as_str() {
            "" | "true" | "1" | "t" | "on" | "yes" | "y" => true,
            "false" | "0" | "f" | "off" | "no" | "n" => false,
            _ => {
                let msg = format!(
                    "Invalid value '{option}' of the option '{STREAM_RESULTS_OPTION}', expected 'true' or 'false'"
                );
                return Err(self.set_diag(SQL_ERROR, &msg, SqlState::ST_HY024));
            }
        };
        self.dbc.set_stream_results(stream_results);
        Ok(())
    }

    // Back slashes are not accepted in 'allowed_paths' or 'allowed_directories'.
    fn normalize_windows_path_separators(&mut self, option_name: &str) {
        if cfg!(windows) {
            let value = self.get_option_from_config_map(option_name, "");
            if !value.is_empty() {
                self.config_map
                    .insert(option_name.to_owned(), value.replace('\\', "/"));
            }
        }
    }

    /// Opens the database and the connection.
    pub(crate) fn set_connection(&mut self) -> SQLRETURN {
        if self.dbc.is_connected() {
            return self.set_diag(SQL_ERROR, "Connection name in use", SqlState::ST_08002);
        }
        if let Err(ret) = self.read_from_ini_file() {
            return ret;
        }
        if let Err(ret) = self.set_ansi_codepage() {
            return ret;
        }
        if let Err(ret) = self.set_stream_results() {
            return ret;
        }
        let database = self.get_option_from_config_map("database", IN_MEMORY_PATH);
        self.dbc.set_database_name(&database);

        // When 'enable_external_access' is false, 'allowed_paths' and 'allowed_directories' cannot be changed, so
        // 'enable_external_access' is set after all other options
        let enable_external_access = self.get_option_from_config_map("enable_external_access", "");

        self.normalize_windows_path_separators("allowed_paths");
        self.normalize_windows_path_separators("allowed_directories");

        let session_init_sql_file =
            self.get_option_from_config_map(session_init::SQL_FILE_OPTION, "");
        let session_init_sql_file_sha256 =
            self.get_option_from_config_map(session_init::SQL_FILE_SHA256_OPTION, "");

        // 'enable_external_access' is handled separately
        for name in ODBC_OPTIONS.into_iter().chain(["enable_external_access"]) {
            self.config_map.remove(name);
        }

        let session_init_content = match session_init::read_sql_file(
            &session_init_sql_file,
            &session_init_sql_file_sha256,
        ) {
            Ok(content) => content,
            Err(error) => {
                return self.set_diag(SQL_ERROR, error.message(), SqlState::ST_IM003);
            }
        };
        let options = self.sort_options(enable_external_access);
        let db = match open_instance(&database, &options, &session_init_content.db_init_sql) {
            Ok(db) => db,
            Err((error, db_init_error)) => {
                if !db_init_error.is_empty() {
                    let msg = format!(
                        "Connection init error:\n{db_init_error}\n{}",
                        session_init_content.db_init_sql
                    );
                    return self.set_diag(SQL_ERROR, &msg, SqlState::ST_42000);
                }
                return self.set_diag(SQL_ERROR, error.message(), SqlState::ST_IM003);
            }
        };

        let connected = connect_session(&db, &options.session, self.dbc.autocommit());
        if let Err(error) = connected.and_then(|conn| self.dbc.set_connection(conn, db)) {
            return self.set_diag(SQL_ERROR, error.message(), SqlState::ST_IM003);
        }

        let mut ret = SQL_SUCCESS;
        if !session_init_content.is_empty() {
            ret = session_init::run(self.dbc, &session_init_content);
            if !SQL_SUCCEEDED(ret) {
                self.dbc.close_connection();
            }
        }
        ret
    }

    // Sorts the options by when they can be set: at startup, once the database runs, or on the connection.
    fn sort_options(&self, enable_external_access: String) -> SortedOptions {
        let mut startup = vec![("duckdb_api".to_owned(), "odbc".to_owned())];
        let mut runtime: Vec<(String, String)> = Vec::new();
        let mut session: Vec<(String, String)> = Vec::new();
        for (key, value) in &self.config_map {
            let entry = self.duckdb_options.get(&key.to_ascii_lowercase());
            let name = entry.map_or_else(|| key.clone(), |entry| entry.name.clone());
            if entry.is_some_and(|entry| !entry.global) {
                session.push((name, value.clone()));
            } else if RUNTIME_OPTIONS.contains(&name.as_str()) {
                runtime.push((name, value.clone()));
            } else {
                startup.push((name, value.clone()));
            }
        }

        let mut disable_external_access = None;
        if !enable_external_access.is_empty() {
            let value = string_util::trim_string(&enable_external_access).to_ascii_lowercase();
            if matches!(value.as_str(), "false" | "0" | "f" | "off" | "no" | "n") {
                disable_external_access = Some(enable_external_access);
            } else {
                startup.push(("enable_external_access".to_owned(), enable_external_access));
            }
        }
        SortedOptions {
            startup,
            runtime,
            session,
            disable_external_access,
        }
    }
}

struct SortedOptions {
    startup: Vec<(String, String)>,
    runtime: Vec<(String, String)>,
    // set on the connection, as they cannot be set database-wide
    session: Vec<(String, String)>,
    // set last: it forbids changing 'allowed_paths' and 'allowed_directories'
    disable_external_access: Option<String>,
}

impl SortedOptions {
    // The options set once the database runs, which a shared database must run with too.
    fn instance_settings(&self) -> Vec<(String, String)> {
        let mut instance_settings = self.runtime.clone();
        if let Some(value) = &self.disable_external_access {
            instance_settings.push(("enable_external_access".to_owned(), value.clone()));
        }
        instance_settings
    }

    fn set_instance_settings(&self, instance: &Instance) -> OdbcResult<()> {
        let instance_config = instance.config()?;

        for (name, value) in &self.runtime {
            instance_config.set_text(name, value, SettingScope::Global)?;
        }
        if let Some(value) = &self.disable_external_access {
            instance_config.set_text("enable_external_access", value, SettingScope::Global)?;
        }
        Ok(())
    }
}

// Opens the database or shares the open one; the error comes with the error of the db init SQL, if that failed.
fn open_instance(
    database: &str,
    options: &SortedOptions,
    db_init_sql: &str,
) -> Result<Instance, (OdbcError, String)> {
    let mut db_created = false;
    let mut db_init_error = String::new();
    // runs before another connection can share the database: connections to the same file wait for it
    let mut init_database = |instance: &Instance| -> OdbcResult<()> {
        db_created = true;
        options.set_instance_settings(instance)?;
        if !db_init_sql.is_empty()
            && let Err(error) = session_init::run_db_init(instance, db_init_sql)
        {
            db_init_error = error.message().to_owned();
            return Err(error);
        }
        Ok(())
    };
    let init =
        |instance: &Instance| init_database(instance).map_err(OdbcError::into_callback_error);

    // a file is shared by the connections to it; every in-memory database is its own
    let location = if database == IN_MEMORY_PATH {
        StorageLocation::InMemory
    } else {
        StorageLocation::OnDisk(database.to_owned())
    };
    let opened = environment().and_then(|environment| {
        Ok(InstanceBuilder::new()
            .options(options.startup.clone())
            .open_shared_init(environment, location, init)?)
    });
    let instance = match opened {
        Ok(instance) => instance,
        Err(error) => return Err((error, db_init_error)),
    };
    if !db_created && !has_settings(&instance, &options.instance_settings()) {
        let error = OdbcError::Driver(
            "Can't open a connection to same database file with a different configuration than existing \
             connections"
                .to_owned(),
        );
        return Err((error, db_init_error));
    }
    Ok(instance)
}

fn connect_session(
    db: &Instance,
    session_options: &[(String, String)],
    autocommit: bool,
) -> OdbcResult<Connection> {
    let conn = db.connect()?;

    for (name, value) in session_options {
        conn.config()?
            .set_text(name, value, SettingScope::Session)?;
    }
    if !autocommit {
        // manual-commit mode: there is always an open transaction
        conn.execute("BEGIN TRANSACTION", Parameters::None)?;
    }
    Ok(conn)
}
