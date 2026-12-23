//! UTF-8 ⇄ UTF-16 conversion for the wide (`*W`) entry points. Invalid input is replaced with U+FFFD rather than
//! rejected, and the position of the first invalid unit is reported. Also the conversion between UTF-8 and the Windows
//! code page of the narrow character data of an application.

use odbc_defs::{
    SQL_NTS, SQL_SUCCEEDED, SQLCHAR, SQLINTEGER, SQLLEN, SQLRETURN, SQLSMALLINT, SQLWCHAR,
};

const INVALID_CHAR_REPLACEMENT: u16 = 0xfffd;
const UTF8_BYTE_LEN_COEF: usize = 3;

fn is_lead_surrogate(unit: u16) -> bool {
    (0xd800..=0xdbff).contains(&unit)
}

fn is_trail_surrogate(unit: u16) -> bool {
    (0xdc00..=0xdfff).contains(&unit)
}

/// The index of the first unit of `units` that is not part of valid UTF-16, `units.len()` when there is none.
pub(crate) fn utf16_find_invalid(units: &[u16]) -> usize {
    let mut pos = 0;
    while pos < units.len() {
        let unit = units[pos];
        pos += 1;
        if is_lead_surrogate(unit) {
            if pos < units.len() {
                let trail = units[pos];
                pos += 1;
                if !is_trail_surrogate(trail) {
                    return pos - 1;
                }
            } else {
                return pos - 1;
            }
        } else if is_trail_surrogate(unit) {
            return pos;
        }
    }
    units.len()
}

/// Replaces each unpaired surrogate with `replacement`; the unit after an unpaired lead surrogate is kept as is.
pub(crate) fn utf16_replace_invalid(units: &[u16], replacement: u16) -> Vec<u16> {
    let mut out = Vec::with_capacity(units.len());
    let mut pos = 0;
    while pos < units.len() {
        let unit = units[pos];
        pos += 1;
        if is_lead_surrogate(unit) {
            if pos < units.len() {
                let next = units[pos];
                pos += 1;
                if is_trail_surrogate(next) {
                    out.push(unit);
                    out.push(next);
                } else {
                    out.push(replacement);
                    out.push(next);
                }
            } else {
                out.push(replacement);
            }
        } else if is_trail_surrogate(unit) {
            out.push(replacement);
        } else {
            out.push(unit);
        }
    }
    out
}

fn push_utf8(out: &mut Vec<u8>, units: &[u16]) {
    for c in char::decode_utf16(units.iter().copied()) {
        let c = c.unwrap_or(char::REPLACEMENT_CHARACTER);
        let mut buf = [0u8; 4];
        out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
    }
}

/// UTF-8 of `units`, with the index of the first invalid unit when there was one.
pub(crate) fn utf16_to_utf8_lenient(units: &[u16]) -> (Vec<u8>, Option<usize>) {
    let mut res = Vec::with_capacity(units.len() * 2);
    let first_invalid = utf16_find_invalid(units);
    if first_invalid == units.len() {
        push_utf8(&mut res, units);
        (res, None)
    } else {
        push_utf8(
            &mut res,
            &utf16_replace_invalid(units, INVALID_CHAR_REPLACEMENT),
        );
        (res, Some(first_invalid))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Utf8Error {
    NotEnoughRoom,
    InvalidLead,
    IncompleteSequence,
    OverlongSequence,
    InvalidCodePoint,
}

fn is_trail(byte: u8) -> bool {
    (byte >> 6) == 0x2
}

fn sequence_length(lead: u8) -> usize {
    if lead < 0x80 {
        1
    } else if (lead >> 5) == 0x6 {
        2
    } else if (lead >> 4) == 0xe {
        3
    } else if (lead >> 3) == 0x1e {
        4
    } else {
        0
    }
}

// Decodes the sequence at the start of `bytes`: the code point and its length. Overlong sequences, surrogates and code
// points above U+10FFFF are invalid.
fn validate_next(bytes: &[u8]) -> Result<(u32, usize), Utf8Error> {
    let length = sequence_length(bytes[0]);
    if length == 0 {
        return Err(Utf8Error::InvalidLead);
    }

    let mut cp = u32::from(bytes[0]);
    for i in 1..length {
        let Some(&byte) = bytes.get(i) else {
            return Err(Utf8Error::NotEnoughRoom);
        };
        if !is_trail(byte) {
            return Err(Utf8Error::IncompleteSequence);
        }
        cp = match (length, i) {
            (2, 1) => ((cp << 6) & 0x7ff) + u32::from(byte & 0x3f),
            (3, 1) => ((cp << 12) & 0xffff) + ((u32::from(byte) << 6) & 0xfff),
            (4, 1) => ((cp << 18) & 0x1fffff) + ((u32::from(byte) << 12) & 0x3ffff),
            (4, 2) => cp + ((u32::from(byte) << 6) & 0xfff),
            _ => cp + u32::from(byte & 0x3f),
        };
    }
    if cp > 0x10ffff || (0xd800..=0xdfff).contains(&cp) {
        return Err(Utf8Error::InvalidCodePoint);
    }

    let overlong = (cp < 0x80 && length != 1)
        || ((0x80..0x800).contains(&cp) && length != 2)
        || ((0x800..0x10000).contains(&cp) && length != 3);
    if overlong {
        return Err(Utf8Error::OverlongSequence);
    }
    Ok((cp, length))
}

fn push_utf16(out: &mut Vec<u16>, cp: u32) {
    let c = char::from_u32(cp).unwrap_or(char::REPLACEMENT_CHARACTER);
    let mut buf = [0u16; 2];
    out.extend_from_slice(c.encode_utf16(&mut buf));
}

/// UTF-16 of `bytes`, with the index of the first invalid byte when there was one. Each invalid sequence (a lead
/// byte and the trail bytes that follow it) becomes one U+FFFD.
pub(crate) fn utf8_to_utf16_lenient(bytes: &[u8]) -> (Vec<u16>, Option<usize>) {
    let mut res = Vec::with_capacity(bytes.len());
    let mut first_invalid = None;
    let mut pos = 0;
    while pos < bytes.len() {
        match validate_next(&bytes[pos..]) {
            Ok((cp, length)) => {
                push_utf16(&mut res, cp);
                pos += length;
            }
            Err(error) => {
                first_invalid.get_or_insert(pos);
                res.push(INVALID_CHAR_REPLACEMENT);
                match error {
                    Utf8Error::NotEnoughRoom => pos = bytes.len(),
                    Utf8Error::InvalidLead => pos += 1,
                    _ => {
                        // just one replacement mark for the sequence
                        pos += 1;
                        while pos < bytes.len() && is_trail(bytes[pos]) {
                            pos += 1;
                        }
                    }
                }
            }
        }
    }
    (res, first_invalid)
}

/// The number of units before the terminating 0; 0 for a null pointer.
///
/// # Safety
/// `buf` must be null or point to a 0-terminated UTF-16 string.
pub(crate) unsafe fn utf16_length(buf: *const SQLWCHAR) -> usize {
    if buf.is_null() {
        return 0;
    }

    let mut len = 0;
    // SAFETY: the caller guarantees a terminated string.
    while unsafe { *buf.add(len) } != 0 {
        len += 1;
    }
    len
}

/// A buffer for the UTF-8 output of a narrow implementation called by a wide entry point with a buffer of
/// `utf16_len` units: 3 bytes per unit, capped at what an SQLSMALLINT length can tell.
pub(crate) fn utf8_alloc_out_vec(utf16_len: SQLSMALLINT) -> Vec<SQLCHAR> {
    let utf8_len = (utf16_len as usize).wrapping_mul(UTF8_BYTE_LEN_COEF);
    vec![0; utf8_len.min(SQLSMALLINT::MAX as usize)]
}

/// Writes the 0-terminated UTF-8 string in `utf8_vec` as UTF-16 into a buffer of `buffer_len_chars` units, truncated
/// and terminated; returns the number of units written, the terminator excluded.
///
/// # Safety
/// `utf16_str_out` must be null or valid for writing `buffer_len_chars` units.
pub(crate) unsafe fn utf16_write_str(
    ret: SQLRETURN,
    utf8_vec: &[SQLCHAR],
    utf16_str_out: *mut SQLWCHAR,
    buffer_len_chars: SQLLEN,
) -> usize {
    if !SQL_SUCCEEDED(ret) {
        return 0;
    }
    if utf8_vec.is_empty() || buffer_len_chars <= 0 {
        return 0;
    }

    let len_utf8 = utf8_vec
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(utf8_vec.len());
    if len_utf8 == 0 || buffer_len_chars == 1 {
        if !utf16_str_out.is_null() {
            // SAFETY: the buffer holds at least one unit.
            unsafe { *utf16_str_out = 0 };
        }
        return 0;
    }

    let (utf16_vec, _) = utf8_to_utf16_lenient(&utf8_vec[..len_utf8]);
    let len_chars = utf16_vec.len().min((buffer_len_chars - 1) as usize);
    if !utf16_str_out.is_null() {
        // SAFETY: len_chars + 1 <= buffer_len_chars units fit the buffer.
        unsafe {
            std::ptr::copy_nonoverlapping(utf16_vec.as_ptr(), utf16_str_out, len_chars);
            *utf16_str_out.add(len_chars) = 0;
        }
    }
    len_chars
}

/// The UTF-8 code page: character data in it is exchanged with the application as is.
pub(crate) const CODEPAGE_UTF8: u32 = 65001;

#[cfg(windows)]
mod codepage {
    use std::ffi::{c_char, c_int};
    use std::ptr::{null, null_mut};

    const WC_NO_BEST_FIT_CHARS: u32 = 0x400;
    const ERROR_INVALID_FLAGS: u32 = 1004;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetACP() -> u32;
        fn GetLastError() -> u32;
        fn IsValidCodePage(code_page: u32) -> c_int;
        fn MultiByteToWideChar(
            code_page: u32,
            flags: u32,
            multi_byte_str: *const c_char,
            multi_byte_len: c_int,
            wide_char_str: *mut u16,
            wide_char_len: c_int,
        ) -> c_int;
        fn WideCharToMultiByte(
            code_page: u32,
            flags: u32,
            wide_char_str: *const u16,
            wide_char_len: c_int,
            multi_byte_str: *mut c_char,
            multi_byte_len: c_int,
            default_char: *const c_char,
            used_default_char: *mut c_int,
        ) -> c_int;
    }

    pub(super) fn system() -> u32 {
        // SAFETY: takes no arguments.
        unsafe { GetACP() }
    }

    pub(super) fn is_valid(codepage: u32) -> bool {
        // SAFETY: any number may be passed.
        unsafe { IsValidCodePage(codepage) != 0 }
    }

    // The length a conversion function returned: 0 is a failure, as the input is not empty.
    fn converted_len(len: c_int) -> Option<usize> {
        usize::try_from(len).ok().filter(|&len| len > 0)
    }

    pub(super) fn from_utf16(codepage: u32, units: &[u16]) -> Option<Vec<u8>> {
        if units.is_empty() {
            return Some(Vec::new());
        }
        // the conversion functions take the lengths as ints
        let units_len = c_int::try_from(units.len()).ok()?;
        let convert = |flags: u32, out: *mut u8, out_len: c_int| {
            // SAFETY: the lengths are those of the buffers; with a zero length the output is only measured.
            unsafe {
                WideCharToMultiByte(
                    codepage,
                    flags,
                    units.as_ptr(),
                    units_len,
                    out.cast(),
                    out_len,
                    null(),
                    null_mut(),
                )
            }
        };
        // Characters that the code page does not have are replaced with its default character, once for each UTF-16
        // code unit. They are not replaced with a similar character ("best fit"), which could turn data into
        // characters that mean something to the application, such as a fullwidth apostrophe into an apostrophe.
        let mut flags = WC_NO_BEST_FIT_CHARS;
        let mut out_len = convert(flags, null_mut(), 0);
        // SAFETY: takes no arguments.
        if out_len <= 0 && unsafe { GetLastError() } == ERROR_INVALID_FLAGS {
            // some code pages, such as GB18030 and the ISO-2022 ones, take no flags
            flags = 0;
            out_len = convert(flags, null_mut(), 0);
        }
        let mut out = vec![0u8; converted_len(out_len)?];
        let written = convert(flags, out.as_mut_ptr(), out_len);
        out.truncate(converted_len(written)?);
        Some(out)
    }

    pub(super) fn to_utf16(codepage: u32, bytes: &[u8]) -> Option<Vec<u16>> {
        if bytes.is_empty() {
            return Some(Vec::new());
        }
        let bytes_len = c_int::try_from(bytes.len()).ok()?;
        let convert = |out: *mut u16, out_len: c_int| {
            // SAFETY: as in from_utf16.
            unsafe {
                MultiByteToWideChar(codepage, 0, bytes.as_ptr().cast(), bytes_len, out, out_len)
            }
        };
        let out_len = convert(null_mut(), 0);
        let mut out = vec![0u16; converted_len(out_len)?];
        let written = convert(out.as_mut_ptr(), out_len);
        out.truncate(converted_len(written)?);
        Some(out)
    }
}

// Only Windows has code pages.
#[cfg(not(windows))]
mod codepage {
    pub(super) fn system() -> u32 {
        super::CODEPAGE_UTF8
    }

    pub(super) fn is_valid(_codepage: u32) -> bool {
        false
    }

    pub(super) fn from_utf16(_codepage: u32, _units: &[u16]) -> Option<Vec<u8>> {
        None
    }

    pub(super) fn to_utf16(_codepage: u32, _bytes: &[u8]) -> Option<Vec<u16>> {
        None
    }
}

/// The code page of the narrow character data of the process: the ANSI code page on Windows, UTF-8 elsewhere.
pub(crate) fn codepage_system() -> u32 {
    codepage::system()
}

/// Whether narrow character data can be converted to and from the code page. Besides UTF-8 these are the code pages of
/// Windows that leave ASCII as is, such as the ANSI ones.
pub(crate) fn codepage_supported(codepage: u32) -> bool {
    if codepage == CODEPAGE_UTF8 {
        return true;
    }
    if !codepage::is_valid(codepage) {
        return false;
    }
    // ASCII strings are not converted, so the code page must leave ASCII as is in both directions
    let ascii: Vec<u8> = (1..0x80).collect();
    let ascii_utf16: Vec<u16> = (1..0x80).collect();
    codepage::from_utf16(codepage, &ascii_utf16).as_ref() == Some(&ascii)
        && codepage::to_utf16(codepage, &ascii).as_ref() == Some(&ascii_utf16)
}

/// The UTF-8 text `bytes` in the code page, `None` if the conversion failed. Characters that the code page does not
/// have are replaced.
pub(crate) fn utf8_to_codepage(codepage: u32, bytes: Vec<u8>) -> Option<Vec<u8>> {
    if codepage == CODEPAGE_UTF8 || bytes.is_ascii() {
        return Some(bytes);
    }
    let (utf16, _) = utf8_to_utf16_lenient(&bytes);
    codepage::from_utf16(codepage, &utf16)
}

/// The text `bytes` in the code page as UTF-8, `None` if the conversion failed.
pub(crate) fn codepage_to_utf8(codepage: u32, bytes: Vec<u8>) -> Option<Vec<u8>> {
    if codepage == CODEPAGE_UTF8 || bytes.is_ascii() {
        return Some(bytes);
    }
    let utf16 = codepage::to_utf16(codepage, &bytes)?;
    let (utf8, _) = utf16_to_utf8_lenient(&utf16);
    Some(utf8)
}

/// The UTF-8 conversion of a wide input string argument.
pub(crate) struct Utf16Conv {
    #[cfg(test)]
    utf16_len: usize,
    // with a terminating 0; `None` for a null input pointer
    utf8_vec: Option<Vec<SQLCHAR>>,
}

impl Utf16Conv {
    /// # Safety
    /// `utf16_str` must be null, or valid for `utf16_str_len` units, or 0-terminated when that is `SQL_NTS`.
    pub(crate) unsafe fn new(utf16_str: *const SQLWCHAR, utf16_str_len: SQLLEN) -> Self {
        let utf16_len = if utf16_str_len == SQL_NTS as SQLLEN {
            // SAFETY: an SQL_NTS string is terminated.
            unsafe { utf16_length(utf16_str) }
        } else {
            // a negative length other than SQL_NTS is invalid: read nothing
            usize::try_from(utf16_str_len).unwrap_or(0)
        };
        if utf16_str.is_null() {
            return Utf16Conv {
                #[cfg(test)]
                utf16_len,
                utf8_vec: None,
            };
        }
        // SAFETY: the caller guarantees utf16_len readable units.
        let units = unsafe { std::slice::from_raw_parts(utf16_str, utf16_len) };
        let (mut utf8_vec, _) = utf16_to_utf8_lenient(units);
        utf8_vec.push(0);
        Utf16Conv {
            #[cfg(test)]
            utf16_len,
            utf8_vec: Some(utf8_vec),
        }
    }

    /// The 0-terminated UTF-8 text, null for a null input.
    pub(crate) fn utf8_str(&mut self) -> *mut SQLCHAR {
        self.utf8_vec
            .as_mut()
            .map_or(std::ptr::null_mut(), |vec| vec.as_mut_ptr())
    }

    pub(crate) fn utf8_len(&self) -> usize {
        self.utf8_vec.as_ref().map_or(0, |vec| vec.len() - 1)
    }

    pub(crate) fn utf8_len_smallint(&self) -> SQLSMALLINT {
        self.utf8_len().min(SQLSMALLINT::MAX as usize) as SQLSMALLINT
    }

    pub(crate) fn utf8_len_int(&self) -> SQLINTEGER {
        self.utf8_len().min(SQLINTEGER::MAX as usize) as SQLINTEGER
    }

    pub(crate) fn to_utf8_str(&self) -> String {
        let bytes = self
            .utf8_vec
            .as_ref()
            .map_or(&[][..], |vec| &vec[..vec.len() - 1]);
        String::from_utf8_lossy(bytes).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELLO_BG_UTF8: &[u8] = &[
        0xd0, 0x97, 0xd0, 0xb4, 0xd1, 0x80, 0xd0, 0xb0, 0xd0, 0xb2, 0xd0, 0xb5, 0xd0, 0xb9, 0xd1,
        0x82, 0xd0, 0xb5,
    ];
    const INVALID_UTF8_CONTINUATION: &[u8] = &[0x48, 0x80, 0x65];
    const INCOMPLETE_UTF8_SEQUENCE: &[u8] = &[0xe0, 0xa0];
    const INVALID_OVERLONG_UTF8: &[u8] = &[0xf4, 0x90, 0x80, 0x80];
    const HELLO_BG_UTF16: &[u16] = &[
        0x0417, 0x0434, 0x0440, 0x0430, 0x0432, 0x0435, 0x0439, 0x0442, 0x0435,
    ];
    const INVALID_UTF16_SURROGATE: &[u16] = &[0xdc00, 0xd800];
    const INCOMPLETE_UTF16_SURROGATE: &[u16] = &[0xd800];
    const VALID_UTF16_SURROGATE: &[u16] = &[0xd800, 0xdc00];

    fn hello_around<T: Copy>(hello: &[T], middle: &[T]) -> Vec<T> {
        [hello, middle, hello].concat()
    }

    fn is_valid_utf8(bytes: &[u8]) -> bool {
        std::str::from_utf8(bytes).is_ok()
    }

    #[test]
    fn test_utf16_find_invalid_invalid_utf16_surrogate() {
        assert_ne!(
            utf16_find_invalid(INVALID_UTF16_SURROGATE),
            INVALID_UTF16_SURROGATE.len()
        );
    }

    #[test]
    fn test_utf16_find_invalid_incomplete_utf16_surrogate() {
        assert_ne!(
            utf16_find_invalid(INCOMPLETE_UTF16_SURROGATE),
            INCOMPLETE_UTF16_SURROGATE.len()
        );
    }

    #[test]
    fn test_utf16_find_invalid_valid_utf16_surrogate() {
        assert_eq!(
            utf16_find_invalid(VALID_UTF16_SURROGATE),
            VALID_UTF16_SURROGATE.len()
        );
    }

    #[test]
    fn test_utf16_find_invalid_hello_invalid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INVALID_UTF16_SURROGATE);
        assert_eq!(utf16_find_invalid(&in_buf), HELLO_BG_UTF16.len() + 1);
    }

    #[test]
    fn test_utf16_find_invalid_hello_incomplete_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INCOMPLETE_UTF16_SURROGATE);
        assert_eq!(utf16_find_invalid(&in_buf), HELLO_BG_UTF16.len() + 1);
    }

    #[test]
    fn test_utf16_find_invalid_hello_valid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, VALID_UTF16_SURROGATE);
        assert_eq!(utf16_find_invalid(&in_buf), in_buf.len());
    }

    #[test]
    fn test_utf16_replace_invalid_invalid_utf16_surrogate() {
        assert_eq!(
            utf16_replace_invalid(INVALID_UTF16_SURROGATE, INVALID_CHAR_REPLACEMENT),
            vec![INVALID_CHAR_REPLACEMENT, INVALID_CHAR_REPLACEMENT]
        );
    }

    #[test]
    fn test_utf16_replace_invalid_incomplete_utf16_surrogate() {
        assert_eq!(
            utf16_replace_invalid(INCOMPLETE_UTF16_SURROGATE, INVALID_CHAR_REPLACEMENT),
            vec![INVALID_CHAR_REPLACEMENT]
        );
    }

    #[test]
    fn test_utf16_replace_invalid_valid_utf16_surrogate() {
        assert_eq!(
            utf16_replace_invalid(VALID_UTF16_SURROGATE, INVALID_CHAR_REPLACEMENT),
            VALID_UTF16_SURROGATE
        );
    }

    #[test]
    fn test_utf16_replace_invalid_hello_invalid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INVALID_UTF16_SURROGATE);
        let replaced = utf16_replace_invalid(&in_buf, INVALID_CHAR_REPLACEMENT);
        assert_eq!(&replaced[..9], HELLO_BG_UTF16);
        assert_eq!(&replaced[11..20], HELLO_BG_UTF16);
        assert_eq!(replaced[9], INVALID_CHAR_REPLACEMENT);
        assert_eq!(replaced[10], INVALID_CHAR_REPLACEMENT);
    }

    #[test]
    fn test_utf16_replace_invalid_hello_incomplete_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INCOMPLETE_UTF16_SURROGATE);
        let replaced = utf16_replace_invalid(&in_buf, INVALID_CHAR_REPLACEMENT);
        assert_eq!(&replaced[..9], HELLO_BG_UTF16);
        assert_eq!(&replaced[10..19], HELLO_BG_UTF16);
        assert_eq!(replaced[9], INVALID_CHAR_REPLACEMENT);
    }

    #[test]
    fn test_utf16_replace_invalid_hello_valid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, VALID_UTF16_SURROGATE);
        assert_eq!(
            utf16_replace_invalid(&in_buf, INVALID_CHAR_REPLACEMENT),
            in_buf
        );
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_hello_no_invalid() {
        assert_eq!(utf16_to_utf8_lenient(HELLO_BG_UTF16).0, HELLO_BG_UTF8);
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_hello() {
        let (res, first_invalid) = utf16_to_utf8_lenient(HELLO_BG_UTF16);
        assert!(is_valid_utf8(&res));
        assert_eq!(res, HELLO_BG_UTF8);
        assert_eq!(first_invalid, None);
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_invalid_utf16_surrogate() {
        let (res, first_invalid) = utf16_to_utf8_lenient(INVALID_UTF16_SURROGATE);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, Some(1));
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_incomplete_utf16_surrogate() {
        let (res, first_invalid) = utf16_to_utf8_lenient(INCOMPLETE_UTF16_SURROGATE);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, Some(0));
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_valid_utf16_surrogate() {
        let (res, first_invalid) = utf16_to_utf8_lenient(VALID_UTF16_SURROGATE);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, None);
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_hello_invalid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INVALID_UTF16_SURROGATE);
        let (res, first_invalid) = utf16_to_utf8_lenient(&in_buf);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, Some(10));
        let n = HELLO_BG_UTF8.len();
        assert_eq!(&res[..n], HELLO_BG_UTF8);
        assert_eq!(&res[24..24 + n], HELLO_BG_UTF8);
        assert_eq!(&res[n..n + 6], &[0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd]);
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_hello_incomplete_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, INCOMPLETE_UTF16_SURROGATE);
        let (res, first_invalid) = utf16_to_utf8_lenient(&in_buf);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, Some(10));
        let n = HELLO_BG_UTF8.len();
        assert_eq!(&res[..n], HELLO_BG_UTF8);
        assert_eq!(&res[21..21 + n], HELLO_BG_UTF8);
        assert_eq!(&res[n..n + 3], &[0xef, 0xbf, 0xbd]);
    }

    #[test]
    fn test_utf16_to_utf8_lenient_function_hello_valid_utf16_surrogate() {
        let in_buf = hello_around(HELLO_BG_UTF16, VALID_UTF16_SURROGATE);
        let (res, first_invalid) = utf16_to_utf8_lenient(&in_buf);
        assert!(is_valid_utf8(&res));
        assert_eq!(first_invalid, None);
        let n = HELLO_BG_UTF8.len();
        assert_eq!(&res[..n], HELLO_BG_UTF8);
        assert_eq!(&res[22..22 + n], HELLO_BG_UTF8);
        assert_eq!(&res[n..n + 4], &[0xf0, 0x90, 0x80, 0x80]);
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_hello_no_invalid() {
        assert_eq!(utf8_to_utf16_lenient(HELLO_BG_UTF8).0, HELLO_BG_UTF16);
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_hello() {
        let (res, first_invalid) = utf8_to_utf16_lenient(HELLO_BG_UTF8);
        assert_eq!(res, HELLO_BG_UTF16);
        assert_eq!(first_invalid, None);
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_invalid_utf8_continuation() {
        assert_eq!(utf8_to_utf16_lenient(INVALID_UTF8_CONTINUATION).1, Some(1));
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_incomplete_utf8_sequence() {
        assert_eq!(utf8_to_utf16_lenient(INCOMPLETE_UTF8_SEQUENCE).1, Some(0));
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_invalid_overlong_utf8() {
        assert_eq!(utf8_to_utf16_lenient(INVALID_OVERLONG_UTF8).1, Some(0));
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_hello_invalid_utf8_continuation() {
        let in_buf = hello_around(HELLO_BG_UTF8, INVALID_UTF8_CONTINUATION);
        let (res, first_invalid) = utf8_to_utf16_lenient(&in_buf);
        assert_eq!(first_invalid, Some(19));
        let n = HELLO_BG_UTF16.len();
        assert_eq!(&res[..n], HELLO_BG_UTF16);
        assert_eq!(&res[12..12 + n], HELLO_BG_UTF16);
        assert_eq!(&res[n..n + 3], &[0x48, INVALID_CHAR_REPLACEMENT, 0x65]);
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_hello_incomplete_utf8_sequence() {
        let in_buf = hello_around(HELLO_BG_UTF8, INCOMPLETE_UTF8_SEQUENCE);
        let (res, first_invalid) = utf8_to_utf16_lenient(&in_buf);
        assert_eq!(first_invalid, Some(18));
        let n = HELLO_BG_UTF16.len();
        assert_eq!(&res[..n], HELLO_BG_UTF16);
        assert_eq!(&res[10..10 + n], HELLO_BG_UTF16);
        assert_eq!(res[n], INVALID_CHAR_REPLACEMENT);
    }

    #[test]
    fn test_utf8_to_utf16_lenient_function_hello_invalid_overlong_utf8() {
        let in_buf = hello_around(HELLO_BG_UTF8, INVALID_OVERLONG_UTF8);
        let (res, first_invalid) = utf8_to_utf16_lenient(&in_buf);
        assert_eq!(first_invalid, Some(18));
        let n = HELLO_BG_UTF16.len();
        assert_eq!(&res[..n], HELLO_BG_UTF16);
        assert_eq!(&res[10..10 + n], HELLO_BG_UTF16);
        assert_eq!(res[n], INVALID_CHAR_REPLACEMENT);
    }

    #[test]
    fn test_utf16_length_function() {
        assert_eq!(unsafe { utf16_length(std::ptr::null()) }, 0);
        let empty = [0u16];
        assert_eq!(unsafe { utf16_length(empty.as_ptr()) }, 0);
        let mut vec = HELLO_BG_UTF16.to_vec();
        vec.push(0);
        assert_eq!(unsafe { utf16_length(vec.as_ptr()) }, HELLO_BG_UTF16.len());
    }

    #[test]
    fn test_utf8_alloc_out_vec_function() {
        assert_eq!(utf8_alloc_out_vec(0).len(), 0);
        assert_eq!(utf8_alloc_out_vec(100).len(), 300);
        assert_eq!(utf8_alloc_out_vec(30000).len(), SQLSMALLINT::MAX as usize);
    }

    fn utf16_write_str_vec() -> Vec<SQLCHAR> {
        let mut vec = utf8_alloc_out_vec(100);
        vec[..HELLO_BG_UTF8.len()].copy_from_slice(HELLO_BG_UTF8);
        vec[HELLO_BG_UTF8.len()] = 0;
        vec
    }

    #[test]
    fn test_utf16_write_str_function_check_with_non_empty_string() {
        let vec = utf16_write_str_vec();
        let mut out = vec![0u16; 100];
        let len = unsafe {
            utf16_write_str(
                odbc_defs::SQL_SUCCESS,
                &vec,
                out.as_mut_ptr(),
                out.len() as SQLLEN,
            )
        };
        assert_eq!(len, HELLO_BG_UTF16.len());
        assert_eq!(out[len], 0);
        assert_eq!(&out[..len], HELLO_BG_UTF16);
    }

    #[test]
    fn test_utf16_write_str_function_check_with_non_empty_string_and_shorter_buffer_len() {
        let vec = utf16_write_str_vec();
        let mut out = vec![0u16; 100];
        let buf_len = HELLO_BG_UTF16.len() - 1;
        let len = unsafe {
            utf16_write_str(
                odbc_defs::SQL_SUCCESS,
                &vec,
                out.as_mut_ptr(),
                buf_len as SQLLEN,
            )
        };
        assert_eq!(len, buf_len - 1);
        assert_eq!(out[len], 0);
        assert_eq!(&out[..len], &HELLO_BG_UTF16[..HELLO_BG_UTF16.len() - 2]);
    }

    #[test]
    fn test_utf16_write_str_function_check_with_empty_string() {
        let empty = vec![0u8];
        let mut out_empty = vec![42u16];
        let len =
            unsafe { utf16_write_str(odbc_defs::SQL_SUCCESS, &empty, out_empty.as_mut_ptr(), 1) };
        assert_eq!(out_empty[0], 0);
        assert_eq!(len, 0);
    }

    #[test]
    fn test_utf16_write_str_function_check_with_no_data() {
        let nodata: Vec<u8> = Vec::new();
        let mut out_untouched = vec![42u16];
        let len = unsafe {
            utf16_write_str(
                odbc_defs::SQL_SUCCESS,
                &nodata,
                out_untouched.as_mut_ptr(),
                0,
            )
        };
        assert_eq!(out_untouched[0], 42);
        assert_eq!(len, 0);
    }

    #[test]
    fn test_utf16_conv_utility() {
        let mut in_buf = HELLO_BG_UTF16.to_vec();
        in_buf.push(0);
        let mut conv = unsafe { Utf16Conv::new(in_buf.as_ptr(), SQL_NTS as SQLLEN) };
        assert_eq!(conv.utf16_len, HELLO_BG_UTF16.len());
        assert_eq!(conv.utf8_len(), HELLO_BG_UTF8.len());
        let utf8 = unsafe { std::slice::from_raw_parts(conv.utf8_str(), conv.utf8_len()) };
        assert_eq!(utf8, HELLO_BG_UTF8);
    }
}
