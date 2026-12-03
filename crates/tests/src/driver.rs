//! Loads the driver under test at run time and exposes its `SQL*` functions with their ODBC signatures.
//!
//! The library is `$DUCKDB_ODBC_DRIVER`, or else the debug `duckdb_odbc` cdylib of the workspace target directory
//! (`$CARGO_TARGET_DIR` when set). It is loaded once, on the first call of any `SQL*` function.

#![allow(non_snake_case)]

use std::env::consts::{DLL_PREFIX, DLL_SUFFIX};
use std::ffi::{CString, c_void};
use std::path::PathBuf;
use std::sync::OnceLock;

use odbc_defs::*;

/// The path of the driver the tests load: `$DUCKDB_ODBC_DRIVER`, or
/// `${CARGO_TARGET_DIR:-<workspace>/target}/debug/libduckdb_odbc.so` (`.dylib`, `duckdb_odbc.dll`).
pub fn driver_path() -> PathBuf {
    let non_empty = |name| std::env::var_os(name).filter(|value| !value.is_empty());
    if let Some(path) = non_empty("DUCKDB_ODBC_DRIVER") {
        return PathBuf::from(path);
    }
    let target_dir = non_empty("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| crate::common::workspace_dir().join("target"));
    let file_name = format!("{DLL_PREFIX}duckdb_odbc{DLL_SUFFIX}");
    target_dir.join("debug").join(file_name)
}

pub(crate) fn load_driver() {
    functions();
}

fn functions() -> &'static Functions {
    static FUNCTIONS: OnceLock<Functions> = OnceLock::new();
    FUNCTIONS.get_or_init(|| {
        crate::common::isolate_user_odbc_ini();
        let path = driver_path();
        if !path.is_file() {
            panic!(
                "ODBC driver not found at {}: build it with `cargo build -p duckdb_odbc` or set DUCKDB_ODBC_DRIVER",
                path.display()
            );
        }
        let library = library::open(&path);
        Functions::load(|name| {
            let symbol = library::symbol(library, name);
            if symbol.is_null() {
                panic!("{} does not export {}", path.display(), name.to_string_lossy());
            }
            symbol
        })
    })
}

#[cfg(unix)]
mod library {
    use std::ffi::{CStr, CString, c_char, c_int, c_void};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    #[cfg(target_os = "macos")]
    const RTLD_NOW: c_int = 0x2;
    #[cfg(target_os = "macos")]
    const RTLD_LOCAL: c_int = 0x4;
    #[cfg(not(target_os = "macos"))]
    const RTLD_NOW: c_int = 0x2;
    #[cfg(not(target_os = "macos"))]
    const RTLD_LOCAL: c_int = 0;

    unsafe extern "C" {
        fn dlopen(filename: *const c_char, flags: c_int) -> *mut c_void;
        fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
        fn dlerror() -> *mut c_char;
    }

    pub(super) fn open(path: &Path) -> *mut c_void {
        let c_path =
            CString::new(path.as_os_str().as_bytes()).expect("driver path has no NUL byte");
        let handle = unsafe { dlopen(c_path.as_ptr(), RTLD_NOW | RTLD_LOCAL) };
        if handle.is_null() {
            let error = unsafe { dlerror() };
            let error = if error.is_null() {
                "unknown error".into()
            } else {
                unsafe { CStr::from_ptr(error) }.to_string_lossy()
            };
            panic!("cannot load the ODBC driver {}: {error}", path.display());
        }
        handle
    }

    pub(super) fn symbol(library: *mut c_void, name: &CString) -> *mut c_void {
        unsafe { dlsym(library, name.as_ptr()) }
    }
}

#[cfg(windows)]
mod library {
    use std::ffi::{CString, c_char, c_void};
    use std::os::windows::ffi::OsStrExt;
    use std::path::Path;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn LoadLibraryW(file_name: *const u16) -> *mut c_void;
        fn GetProcAddress(module: *mut c_void, proc_name: *const c_char) -> *mut c_void;
        fn GetLastError() -> u32;
    }

    pub(super) fn open(path: &Path) -> *mut c_void {
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let handle = unsafe { LoadLibraryW(wide.as_ptr()) };
        if handle.is_null() {
            let error = unsafe { GetLastError() };
            panic!(
                "cannot load the ODBC driver {}: error {error}",
                path.display()
            );
        }
        handle
    }

    pub(super) fn symbol(library: *mut c_void, name: &CString) -> *mut c_void {
        unsafe { GetProcAddress(library, name.as_ptr()) }
    }
}

macro_rules! odbc_functions {
    ($(fn $name:ident($($arg:ident: $ty:ty),* $(,)?);)*) => {
        struct Functions {
            $($name: unsafe extern "system" fn($($ty),*) -> SQLRETURN,)*
        }

        impl Functions {
            fn load(mut symbol: impl FnMut(&CString) -> *mut c_void) -> Self {
                Self {
                    $($name: {
                        let name = CString::new(stringify!($name)).unwrap();
                        let address = symbol(&name);
                        // SAFETY: the driver exports the function with this ODBC signature.
                        unsafe {
                            std::mem::transmute::<*mut c_void, unsafe extern "system" fn($($ty),*) -> SQLRETURN>(
                                address,
                            )
                        }
                    },)*
                }
            }
        }

        $(
            /// Calls the driver's function of the same name.
            ///
            /// # Safety
            ///
            /// The ODBC contract of the function: valid handles, and buffers as large as the lengths passed.
            #[allow(clippy::too_many_arguments)]
            pub unsafe fn $name($($arg: $ty),*) -> SQLRETURN {
                unsafe { (functions().$name)($($arg),*) }
            }
        )*
    };
}

odbc_functions! {
    fn SQLAllocHandle(
        handle_type: SQLSMALLINT,
        input_handle: SQLHANDLE,
        output_handle_ptr: *mut SQLHANDLE,
    );
    fn SQLBindCol(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        target_type: SQLSMALLINT,
        target_value_ptr: SQLPOINTER,
        buffer_length: SQLLEN,
        str_len_or_ind_ptr: *mut SQLLEN,
    );
    fn SQLBindParameter(
        statement_handle: SQLHSTMT,
        parameter_number: SQLUSMALLINT,
        input_output_type: SQLSMALLINT,
        value_type: SQLSMALLINT,
        parameter_type: SQLSMALLINT,
        column_size: SQLULEN,
        decimal_digits: SQLSMALLINT,
        parameter_value_ptr: SQLPOINTER,
        buffer_length: SQLLEN,
        str_len_or_ind_ptr: *mut SQLLEN,
    );
    fn SQLBrowseConnect(
        connection_handle: SQLHDBC,
        in_connection_string: *mut SQLCHAR,
        string_length1: SQLSMALLINT,
        out_connection_string: *mut SQLCHAR,
        buffer_length: SQLSMALLINT,
        string_length2_ptr: *mut SQLSMALLINT,
    );
    fn SQLBrowseConnectW(
        connection_handle: SQLHDBC,
        in_connection_string: *mut SQLWCHAR,
        string_length1: SQLSMALLINT,
        out_connection_string: *mut SQLWCHAR,
        buffer_length: SQLSMALLINT,
        string_length2_ptr: *mut SQLSMALLINT,
    );
    fn SQLBulkOperations(statement_handle: SQLHSTMT, operation: SQLSMALLINT);
    fn SQLCancel(statement_handle: SQLHSTMT);
    fn SQLCloseCursor(statement_handle: SQLHSTMT);
    fn SQLColAttribute(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        field_identifier: SQLUSMALLINT,
        character_attribute_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
        numeric_attribute_ptr: *mut SQLLEN,
    );
    fn SQLColAttributeW(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        field_identifier: SQLUSMALLINT,
        character_attribute_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
        numeric_attribute_ptr: *mut SQLLEN,
    );
    fn SQLColAttributes(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        field_identifier: SQLUSMALLINT,
        character_attribute_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
        numeric_attribute_ptr: *mut SQLLEN,
    );
    fn SQLColumnPrivileges(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLColumnPrivilegesW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLWCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLColumns(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLColumnsW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLWCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLConnect(
        connection_handle: SQLHDBC,
        server_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        user_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        authentication: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLConnectW(
        connection_handle: SQLHDBC,
        server_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        user_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        authentication: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLCopyDesc(source_desc_handle: SQLHDESC, target_desc_handle: SQLHDESC);
    fn SQLDataSources(
        environment_handle: SQLHENV,
        direction: SQLUSMALLINT,
        server_name: *mut SQLCHAR,
        buffer_length1: SQLSMALLINT,
        name_length1_ptr: *mut SQLSMALLINT,
        description: *mut SQLCHAR,
        buffer_length2: SQLSMALLINT,
        name_length2_ptr: *mut SQLSMALLINT,
    );
    fn SQLDataSourcesW(
        environment_handle: SQLHENV,
        direction: SQLUSMALLINT,
        server_name: *mut SQLWCHAR,
        buffer_length1: SQLSMALLINT,
        name_length1_ptr: *mut SQLSMALLINT,
        description: *mut SQLWCHAR,
        buffer_length2: SQLSMALLINT,
        name_length2_ptr: *mut SQLSMALLINT,
    );
    fn SQLDescribeCol(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        column_name: *mut SQLCHAR,
        buffer_length: SQLSMALLINT,
        name_length_ptr: *mut SQLSMALLINT,
        data_type_ptr: *mut SQLSMALLINT,
        column_size_ptr: *mut SQLULEN,
        decimal_digits_ptr: *mut SQLSMALLINT,
        nullable_ptr: *mut SQLSMALLINT,
    );
    fn SQLDescribeColW(
        statement_handle: SQLHSTMT,
        column_number: SQLUSMALLINT,
        column_name: *mut SQLWCHAR,
        buffer_length: SQLSMALLINT,
        name_length_ptr: *mut SQLSMALLINT,
        data_type_ptr: *mut SQLSMALLINT,
        column_size_ptr: *mut SQLULEN,
        decimal_digits_ptr: *mut SQLSMALLINT,
        nullable_ptr: *mut SQLSMALLINT,
    );
    fn SQLDescribeParam(
        statement_handle: SQLHSTMT,
        parameter_number: SQLUSMALLINT,
        data_type_ptr: *mut SQLSMALLINT,
        parameter_size_ptr: *mut SQLULEN,
        decimal_digits_ptr: *mut SQLSMALLINT,
        nullable_ptr: *mut SQLSMALLINT,
    );
    fn SQLDisconnect(connection_handle: SQLHDBC);
    fn SQLDriverConnect(
        connection_handle: SQLHDBC,
        window_handle: SQLHWND,
        in_connection_string: *mut SQLCHAR,
        string_length1: SQLSMALLINT,
        out_connection_string: *mut SQLCHAR,
        buffer_length: SQLSMALLINT,
        string_length2_ptr: *mut SQLSMALLINT,
        driver_completion: SQLUSMALLINT,
    );
    fn SQLDriverConnectW(
        connection_handle: SQLHDBC,
        window_handle: SQLHWND,
        in_connection_string: *mut SQLWCHAR,
        string_length1: SQLSMALLINT,
        out_connection_string: *mut SQLWCHAR,
        buffer_length: SQLSMALLINT,
        string_length2_ptr: *mut SQLSMALLINT,
        driver_completion: SQLUSMALLINT,
    );
    fn SQLDrivers(
        environment_handle: SQLHENV,
        direction: SQLUSMALLINT,
        driver_description: *mut SQLCHAR,
        buffer_length1: SQLSMALLINT,
        description_length_ptr: *mut SQLSMALLINT,
        driver_attributes: *mut SQLCHAR,
        buffer_length2: SQLSMALLINT,
        attributes_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLEndTran(handle_type: SQLSMALLINT, handle: SQLHANDLE, completion_type: SQLSMALLINT);
    fn SQLExecDirect(
        statement_handle: SQLHSTMT,
        statement_text: *mut SQLCHAR,
        text_length: SQLINTEGER,
    );
    fn SQLExecDirectW(
        statement_handle: SQLHSTMT,
        statement_text: *mut SQLWCHAR,
        text_length: SQLINTEGER,
    );
    fn SQLExecute(statement_handle: SQLHSTMT);
    fn SQLFetch(statement_handle: SQLHSTMT);
    fn SQLFetchScroll(
        statement_handle: SQLHSTMT,
        fetch_orientation: SQLSMALLINT,
        fetch_offset: SQLLEN,
    );
    fn SQLForeignKeys(
        statement_handle: SQLHSTMT,
        pk_catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        pk_schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        pk_table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        fk_catalog_name: *mut SQLCHAR,
        name_length4: SQLSMALLINT,
        fk_schema_name: *mut SQLCHAR,
        name_length5: SQLSMALLINT,
        fk_table_name: *mut SQLCHAR,
        name_length6: SQLSMALLINT,
    );
    fn SQLForeignKeysW(
        statement_handle: SQLHSTMT,
        pk_catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        pk_schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        pk_table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        fk_catalog_name: *mut SQLWCHAR,
        name_length4: SQLSMALLINT,
        fk_schema_name: *mut SQLWCHAR,
        name_length5: SQLSMALLINT,
        fk_table_name: *mut SQLWCHAR,
        name_length6: SQLSMALLINT,
    );
    fn SQLFreeHandle(handle_type: SQLSMALLINT, handle: SQLHANDLE);
    fn SQLFreeStmt(statement_handle: SQLHSTMT, option: SQLUSMALLINT);
    fn SQLGetConnectAttr(
        connection_handle: SQLHDBC,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetConnectAttrW(
        connection_handle: SQLHDBC,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetCursorName(
        statement_handle: SQLHSTMT,
        cursor_name: *mut SQLCHAR,
        name_length: SQLSMALLINT,
        length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetCursorNameW(
        statement_handle: SQLHSTMT,
        cursor_name: *mut SQLWCHAR,
        name_length: SQLSMALLINT,
        length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetData(
        statement_handle: SQLHSTMT,
        col_or_param_num: SQLUSMALLINT,
        target_type: SQLSMALLINT,
        target_value_ptr: SQLPOINTER,
        buffer_length: SQLLEN,
        str_len_or_ind_ptr: *mut SQLLEN,
    );
    fn SQLGetDescField(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetDescFieldW(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetDescRec(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        name: *mut SQLCHAR,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
        type_ptr: *mut SQLSMALLINT,
        sub_type_ptr: *mut SQLSMALLINT,
        length_ptr: *mut SQLLEN,
        precision_ptr: *mut SQLSMALLINT,
        scale_ptr: *mut SQLSMALLINT,
        nullable_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetDescRecW(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        name: *mut SQLWCHAR,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
        type_ptr: *mut SQLSMALLINT,
        sub_type_ptr: *mut SQLSMALLINT,
        length_ptr: *mut SQLLEN,
        precision_ptr: *mut SQLSMALLINT,
        scale_ptr: *mut SQLSMALLINT,
        nullable_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetDiagField(
        handle_type: SQLSMALLINT,
        handle: SQLHANDLE,
        rec_number: SQLSMALLINT,
        diag_identifier: SQLSMALLINT,
        diag_info_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetDiagFieldW(
        handle_type: SQLSMALLINT,
        handle: SQLHANDLE,
        rec_number: SQLSMALLINT,
        diag_identifier: SQLSMALLINT,
        diag_info_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetDiagRec(
        handle_type: SQLSMALLINT,
        handle: SQLHANDLE,
        rec_number: SQLSMALLINT,
        sql_state: *mut SQLCHAR,
        native_error_ptr: *mut SQLINTEGER,
        message_text: *mut SQLCHAR,
        buffer_length: SQLSMALLINT,
        text_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetDiagRecW(
        handle_type: SQLSMALLINT,
        handle: SQLHANDLE,
        rec_number: SQLSMALLINT,
        sql_state: *mut SQLWCHAR,
        native_error_ptr: *mut SQLINTEGER,
        message_text: *mut SQLWCHAR,
        buffer_length: SQLSMALLINT,
        text_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetEnvAttr(
        environment_handle: SQLHENV,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetFunctions(
        connection_handle: SQLHDBC,
        function_id: SQLUSMALLINT,
        supported_ptr: *mut SQLUSMALLINT,
    );
    fn SQLGetInfo(
        connection_handle: SQLHDBC,
        info_type: SQLUSMALLINT,
        info_value_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetInfoW(
        connection_handle: SQLHDBC,
        info_type: SQLUSMALLINT,
        info_value_ptr: SQLPOINTER,
        buffer_length: SQLSMALLINT,
        string_length_ptr: *mut SQLSMALLINT,
    );
    fn SQLGetStmtAttr(
        statement_handle: SQLHSTMT,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetStmtAttrW(
        statement_handle: SQLHSTMT,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
        string_length_ptr: *mut SQLINTEGER,
    );
    fn SQLGetTypeInfo(statement_handle: SQLHSTMT, data_type: SQLSMALLINT);
    fn SQLGetTypeInfoW(statement_handle: SQLHSTMT, data_type: SQLSMALLINT);
    fn SQLMoreResults(statement_handle: SQLHSTMT);
    fn SQLNativeSql(
        connection_handle: SQLHDBC,
        in_statement_text: *mut SQLCHAR,
        text_length1: SQLINTEGER,
        out_statement_text: *mut SQLCHAR,
        buffer_length: SQLINTEGER,
        text_length2_ptr: *mut SQLINTEGER,
    );
    fn SQLNativeSqlW(
        connection_handle: SQLHDBC,
        in_statement_text: *mut SQLWCHAR,
        text_length1: SQLINTEGER,
        out_statement_text: *mut SQLWCHAR,
        buffer_length: SQLINTEGER,
        text_length2_ptr: *mut SQLINTEGER,
    );
    fn SQLNumParams(statement_handle: SQLHSTMT, parameter_count_ptr: *mut SQLSMALLINT);
    fn SQLNumResultCols(statement_handle: SQLHSTMT, column_count_ptr: *mut SQLSMALLINT);
    fn SQLParamData(statement_handle: SQLHSTMT, value_ptr_ptr: *mut SQLPOINTER);
    fn SQLPrepare(
        statement_handle: SQLHSTMT,
        statement_text: *mut SQLCHAR,
        text_length: SQLINTEGER,
    );
    fn SQLPrepareW(
        statement_handle: SQLHSTMT,
        statement_text: *mut SQLWCHAR,
        text_length: SQLINTEGER,
    );
    fn SQLPrimaryKeys(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLPrimaryKeysW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLProcedureColumns(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        proc_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLProcedureColumnsW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        proc_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        column_name: *mut SQLWCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLProcedures(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        proc_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLProceduresW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        proc_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLPutData(statement_handle: SQLHSTMT, data_ptr: SQLPOINTER, str_len_or_ind_ptr: SQLLEN);
    fn SQLRowCount(statement_handle: SQLHSTMT, row_count_ptr: *mut SQLLEN);
    fn SQLSetConnectAttr(
        connection_handle: SQLHDBC,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        string_length: SQLINTEGER,
    );
    fn SQLSetConnectAttrW(
        connection_handle: SQLHDBC,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        string_length: SQLINTEGER,
    );
    fn SQLSetCursorName(
        statement_handle: SQLHSTMT,
        cursor_name: *mut SQLCHAR,
        name_length: SQLSMALLINT,
    );
    fn SQLSetCursorNameW(
        statement_handle: SQLHSTMT,
        cursor_name: *mut SQLWCHAR,
        name_length: SQLSMALLINT,
    );
    fn SQLSetDescField(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        field_identifier: SQLSMALLINT,
        value_ptr: SQLPOINTER,
        buffer_length: SQLINTEGER,
    );
    fn SQLSetDescRec(
        descriptor_handle: SQLHDESC,
        rec_number: SQLSMALLINT,
        type_: SQLSMALLINT,
        sub_type: SQLSMALLINT,
        length: SQLLEN,
        precision: SQLSMALLINT,
        scale: SQLSMALLINT,
        data_ptr: SQLPOINTER,
        string_length_ptr: *mut SQLLEN,
        indicator_ptr: *mut SQLLEN,
    );
    fn SQLSetEnvAttr(
        environment_handle: SQLHENV,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        string_length: SQLINTEGER,
    );
    fn SQLSetPos(
        statement_handle: SQLHSTMT,
        row_number: SQLSETPOSIROW,
        operation: SQLUSMALLINT,
        lock_type: SQLUSMALLINT,
    );
    fn SQLSetStmtAttr(
        statement_handle: SQLHSTMT,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        string_length: SQLINTEGER,
    );
    fn SQLSetStmtAttrW(
        statement_handle: SQLHSTMT,
        attribute: SQLINTEGER,
        value_ptr: SQLPOINTER,
        string_length: SQLINTEGER,
    );
    fn SQLSpecialColumns(
        statement_handle: SQLHSTMT,
        identifier_type: SQLUSMALLINT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        scope: SQLUSMALLINT,
        nullable: SQLUSMALLINT,
    );
    fn SQLSpecialColumnsW(
        statement_handle: SQLHSTMT,
        identifier_type: SQLUSMALLINT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        scope: SQLUSMALLINT,
        nullable: SQLUSMALLINT,
    );
    fn SQLStatistics(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        unique: SQLUSMALLINT,
        reserved: SQLUSMALLINT,
    );
    fn SQLStatisticsW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        unique: SQLUSMALLINT,
        reserved: SQLUSMALLINT,
    );
    fn SQLTablePrivileges(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLTablePrivilegesW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
    );
    fn SQLTables(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLCHAR,
        name_length3: SQLSMALLINT,
        table_type: *mut SQLCHAR,
        name_length4: SQLSMALLINT,
    );
    fn SQLTablesW(
        statement_handle: SQLHSTMT,
        catalog_name: *mut SQLWCHAR,
        name_length1: SQLSMALLINT,
        schema_name: *mut SQLWCHAR,
        name_length2: SQLSMALLINT,
        table_name: *mut SQLWCHAR,
        name_length3: SQLSMALLINT,
        table_type: *mut SQLWCHAR,
        name_length4: SQLSMALLINT,
    );
}
