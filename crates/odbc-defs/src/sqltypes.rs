//! `sqltypes.h`: the ODBC scalar types, handles and the `#[repr(C)]` value structs.

use core::ffi::{c_char, c_int, c_void};

pub type SQLCHAR = u8;
pub type SQLSCHAR = i8;
/// UTF-16 code unit, as on unixODBC and Windows.
pub type SQLWCHAR = u16;
pub type SQLSMALLINT = i16;
pub type SQLUSMALLINT = u16;
pub type SQLINTEGER = i32;
pub type SQLUINTEGER = u32;
/// `SQLINTEGER` on 32-bit, `SQLBIGINT` on 64-bit targets (unixODBC and Windows).
pub type SQLLEN = isize;
/// `SQLUINTEGER` on 32-bit, `SQLUBIGINT` on 64-bit targets (unixODBC and Windows).
pub type SQLULEN = usize;
#[cfg(target_pointer_width = "64")]
pub type SQLSETPOSIROW = SQLULEN;
#[cfg(not(target_pointer_width = "64"))]
pub type SQLSETPOSIROW = SQLUSMALLINT;
pub type SQLBIGINT = i64;
pub type SQLUBIGINT = u64;
pub type SQLREAL = f32;
pub type SQLFLOAT = f64;
pub type SQLDOUBLE = f64;
pub type SQLDECIMAL = u8;
pub type SQLNUMERIC = u8;
pub type SQLDATE = u8;
pub type SQLTIME = u8;
pub type SQLTIMESTAMP = u8;
pub type SQLVARCHAR = u8;
pub type SQLPOINTER = *mut c_void;
pub type SQLRETURN = SQLSMALLINT;

pub type SQLHANDLE = *mut c_void;
pub type SQLHENV = SQLHANDLE;
pub type SQLHDBC = SQLHANDLE;
pub type SQLHSTMT = SQLHANDLE;
pub type SQLHDESC = SQLHANDLE;
pub type HENV = SQLHANDLE;
pub type HDBC = SQLHANDLE;
pub type HSTMT = SQLHANDLE;
pub type HDESC = SQLHANDLE;
pub type SQLHWND = *mut c_void;
pub type HWND = *mut c_void;
pub type RETCODE = i16;

pub type BOOL = c_int;
pub type BYTE = u8;
pub type WORD = u16;
pub type UWORD = u16;
pub type SWORD = i16;
pub type DWORD = u32;
pub type UDWORD = u32;
pub type SDWORD = i32;
pub type LPDWORD = *mut DWORD;
pub type LPCSTR = *const c_char;
pub type LPSTR = *mut c_char;
pub type LPCWSTR = *const SQLWCHAR;
pub type LPWSTR = *mut SQLWCHAR;

pub const SQL_MAX_NUMERIC_LEN: usize = 16;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DATE_STRUCT {
    pub year: SQLSMALLINT,
    pub month: SQLUSMALLINT,
    pub day: SQLUSMALLINT,
}
pub type SQL_DATE_STRUCT = DATE_STRUCT;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TIME_STRUCT {
    pub hour: SQLUSMALLINT,
    pub minute: SQLUSMALLINT,
    pub second: SQLUSMALLINT,
}
pub type SQL_TIME_STRUCT = TIME_STRUCT;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TIMESTAMP_STRUCT {
    pub year: SQLSMALLINT,
    pub month: SQLUSMALLINT,
    pub day: SQLUSMALLINT,
    pub hour: SQLUSMALLINT,
    pub minute: SQLUSMALLINT,
    pub second: SQLUSMALLINT,
    pub fraction: SQLUINTEGER,
}
pub type SQL_TIMESTAMP_STRUCT = TIMESTAMP_STRUCT;

/// `SQL_INTERVAL_STRUCT::interval_type`: a C enum, so `int` sized.
pub type SQLINTERVAL = c_int;
pub const SQL_IS_YEAR: SQLINTERVAL = 1;
pub const SQL_IS_MONTH: SQLINTERVAL = 2;
pub const SQL_IS_DAY: SQLINTERVAL = 3;
pub const SQL_IS_HOUR: SQLINTERVAL = 4;
pub const SQL_IS_MINUTE: SQLINTERVAL = 5;
pub const SQL_IS_SECOND: SQLINTERVAL = 6;
pub const SQL_IS_YEAR_TO_MONTH: SQLINTERVAL = 7;
pub const SQL_IS_DAY_TO_HOUR: SQLINTERVAL = 8;
pub const SQL_IS_DAY_TO_MINUTE: SQLINTERVAL = 9;
pub const SQL_IS_DAY_TO_SECOND: SQLINTERVAL = 10;
pub const SQL_IS_HOUR_TO_MINUTE: SQLINTERVAL = 11;
pub const SQL_IS_HOUR_TO_SECOND: SQLINTERVAL = 12;
pub const SQL_IS_MINUTE_TO_SECOND: SQLINTERVAL = 13;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SQL_YEAR_MONTH_STRUCT {
    pub year: SQLUINTEGER,
    pub month: SQLUINTEGER,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SQL_DAY_SECOND_STRUCT {
    pub day: SQLUINTEGER,
    pub hour: SQLUINTEGER,
    pub minute: SQLUINTEGER,
    pub second: SQLUINTEGER,
    pub fraction: SQLUINTEGER,
}

/// The anonymous `intval` union of `SQL_INTERVAL_STRUCT`.
#[repr(C)]
#[derive(Clone, Copy)]
pub union SQL_INTERVAL_UNION {
    pub year_month: SQL_YEAR_MONTH_STRUCT,
    pub day_second: SQL_DAY_SECOND_STRUCT,
}

impl Default for SQL_INTERVAL_UNION {
    fn default() -> Self {
        Self {
            day_second: SQL_DAY_SECOND_STRUCT::default(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct SQL_INTERVAL_STRUCT {
    pub interval_type: SQLINTERVAL,
    pub interval_sign: SQLSMALLINT,
    pub intval: SQL_INTERVAL_UNION,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SQL_NUMERIC_STRUCT {
    pub precision: SQLCHAR,
    pub scale: SQLSCHAR,
    /// 1 for positive, 0 for negative.
    pub sign: SQLCHAR,
    /// The unscaled value, little endian.
    pub val: [SQLCHAR; SQL_MAX_NUMERIC_LEN],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SQLGUID {
    pub Data1: DWORD,
    pub Data2: WORD,
    pub Data3: WORD,
    pub Data4: [BYTE; 8],
}

const _: () = {
    use core::mem::{offset_of, size_of};
    assert!(size_of::<DATE_STRUCT>() == 6);
    assert!(size_of::<TIME_STRUCT>() == 6);
    assert!(size_of::<TIMESTAMP_STRUCT>() == 16);
    assert!(offset_of!(TIMESTAMP_STRUCT, fraction) == 12);
    assert!(size_of::<SQL_NUMERIC_STRUCT>() == 19);
    assert!(offset_of!(SQL_NUMERIC_STRUCT, val) == 3);
    assert!(size_of::<SQLGUID>() == 16);
    assert!(size_of::<SQL_YEAR_MONTH_STRUCT>() == 8);
    assert!(size_of::<SQL_DAY_SECOND_STRUCT>() == 20);
    assert!(size_of::<SQL_INTERVAL_STRUCT>() == 28);
    assert!(offset_of!(SQL_INTERVAL_STRUCT, intval) == 8);
};
