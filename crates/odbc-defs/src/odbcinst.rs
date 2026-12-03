//! `odbcinst.h`: the installer / configuration API (odbcinst on unix, odbccp32 on Windows).
//!
//! The declarations carry no `#[link]` attribute: whoever calls them links the library (see the build scripts).

use crate::sqltypes::*;
use core::ffi::c_int;

pub const ODBC_BOTH_DSN: UWORD = 0;
pub const ODBC_USER_DSN: UWORD = 1;
pub const ODBC_SYSTEM_DSN: UWORD = 2;

unsafe extern "system" {
    pub fn SQLGetPrivateProfileString(
        lpszSection: LPCSTR,
        lpszEntry: LPCSTR,
        lpszDefault: LPCSTR,
        lpszRetBuffer: LPSTR,
        cbRetBuffer: c_int,
        lpszFilename: LPCSTR,
    ) -> c_int;
    pub fn SQLGetPrivateProfileStringW(
        lpszSection: LPCWSTR,
        lpszEntry: LPCWSTR,
        lpszDefault: LPCWSTR,
        lpszRetBuffer: LPWSTR,
        cbRetBuffer: c_int,
        lpszFilename: LPCWSTR,
    ) -> c_int;
    /// A null `lpszString` deletes the entry, a null `lpszEntry` the whole section.
    pub fn SQLWritePrivateProfileString(
        lpszSection: LPCSTR,
        lpszEntry: LPCSTR,
        lpszString: LPCSTR,
        lpszFilename: LPCSTR,
    ) -> BOOL;
    pub fn SQLWritePrivateProfileStringW(
        lpszSection: LPCWSTR,
        lpszEntry: LPCWSTR,
        lpszString: LPCWSTR,
        lpszFilename: LPCWSTR,
    ) -> BOOL;
    pub fn SQLGetConfigMode(pwConfigMode: *mut UWORD) -> BOOL;
    pub fn SQLSetConfigMode(wConfigMode: UWORD) -> BOOL;
    pub fn SQLInstallerError(
        iError: WORD,
        pfErrorCode: *mut DWORD,
        lpszErrorMsg: LPSTR,
        cbErrorMsgMax: WORD,
        pcbErrorMsg: *mut WORD,
    ) -> SQLRETURN;
}
