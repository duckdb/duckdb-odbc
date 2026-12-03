use std::ptr::null_mut;

use duckdb_odbc_tests::*;

// "Здравейте"
const HELLO_BG_UTF8: [SQLCHAR; 18] = [
    0xd0, 0x97, 0xd0, 0xb4, 0xd1, 0x80, 0xd0, 0xb0, 0xd0, 0xb2, 0xd0, 0xb5, 0xd0, 0xb9, 0xd1, 0x82,
    0xd0, 0xb5,
];

struct Fixture {
    env: SQLHANDLE,
    dbc: SQLHANDLE,
    hstmt: SQLHSTMT,
}

fn set_up() -> Fixture {
    let hello_bg_utf8_str = std::str::from_utf8(&HELLO_BG_UTF8).unwrap();
    let mut hstmt: SQLHSTMT = null_mut();
    let (env, dbc) = connect_to_database();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            dbc,
            &mut hstmt
        );
        execute_and_check!(
            "SQLExecuteDirectW",
            hstmt,
            SQLPrepareW,
            hstmt,
            convert_to_sqlwchar_nts(&format!(
                "SELECT 42::INT AS col1, 43::INT AS \"{hello_bg_utf8_str}\""
            ))
            .as_mut_ptr(),
            SQL_NTS
        );
    }
    Fixture { env, dbc, hstmt }
}

// The step shared by every test, after the connection attribute checks and before the descriptor checks.
fn get_ird(fixture: &Fixture) -> SQLHDESC {
    let mut hird: SQLHDESC = null_mut();
    unsafe {
        execute_and_check!(
            "SQLGetStmtAttr",
            fixture.hstmt,
            SQLGetStmtAttr,
            fixture.hstmt,
            SQL_ATTR_IMP_ROW_DESC,
            (&raw mut hird).cast(),
            0,
            null_mut()
        );
    }
    hird
}

fn tear_down(fixture: Fixture) {
    let hstmt = fixture.hstmt;
    unsafe {
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt
        );
    }
    disconnect_from_database(fixture.env, fixture.dbc);
}

// Runs `test` before the shared `get_ird` step.
fn run_before_ird(test: impl FnOnce(&Fixture)) {
    let fixture = set_up();
    test(&fixture);
    get_ird(&fixture);
    tear_down(fixture);
}

// Runs `test` after the shared `get_ird` step.
fn run_after_ird(test: impl FnOnce(&Fixture, SQLHDESC)) {
    let fixture = set_up();
    let hird = get_ird(&fixture);
    test(&fixture, hird);
    tear_down(fixture);
}

#[track_caller]
fn check_diag_code(h: SQLHANDLE, htype: SQLSMALLINT) {
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, h, htype);
    assert_eq!(state, "01004");
}

fn utf16_to_utf8_lenient(units: &[SQLWCHAR]) -> Vec<u8> {
    String::from_utf16_lossy(units).into_bytes()
}

#[track_caller]
fn fail_get_stmt_attr(hstmt: SQLHSTMT) {
    let ret_err = unsafe {
        SQLGetStmtAttr(
            hstmt,
            SQL_ATTR_CURSOR_SENSITIVITY,
            null_mut(),
            0,
            null_mut(),
        )
    };
    assert_eq!(ret_err, SQL_ERROR);
}

// Test truncation: NULL buffer behavior

#[test]
fn test_truncation_null_buffer_behavior_sqlcolattribute() {
    run_before_ird(|f| {
        let mut len: SQLSMALLINT = -1;
        unsafe {
            execute_and_check!(
                "SQLColAttribute",
                f.hstmt,
                SQLColAttribute,
                f.hstmt,
                1,
                SQL_COLUMN_NAME,
                null_mut(),
                0,
                &mut len,
                null_mut()
            );
        }
        assert_eq!(len, 4); // "col1"
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlcolattributew() {
    run_before_ird(|f| {
        let mut len: SQLSMALLINT = -1;
        unsafe {
            execute_and_check!(
                "SQLColAttributeW",
                f.hstmt,
                SQLColAttributeW,
                f.hstmt,
                1,
                SQL_COLUMN_NAME,
                null_mut(),
                0,
                &mut len,
                null_mut()
            );
            assert_eq!(len, 8); // "col1" bytes
            execute_and_check!(
                "SQLColAttributeW",
                f.hstmt,
                SQLColAttributeW,
                f.hstmt,
                2,
                SQL_COLUMN_NAME,
                null_mut(),
                0,
                &mut len,
                null_mut()
            );
        }
        assert_eq!(len, 18); // "Здравейте" bytes
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqldescribecol() {
    run_before_ird(|f| {
        let mut len: SQLSMALLINT = -1;
        unsafe {
            execute_and_check!(
                "SQLDescribeCol",
                f.hstmt,
                SQLDescribeCol,
                f.hstmt,
                1,
                null_mut(),
                0,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut()
            );
        }
        assert_eq!(len, 4); // "col1"
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqldescribecolw() {
    run_before_ird(|f| {
        let mut len: SQLSMALLINT = -1;
        unsafe {
            execute_and_check!(
                "SQLDescribeColW",
                f.hstmt,
                SQLDescribeColW,
                f.hstmt,
                1,
                null_mut(),
                0,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut()
            );
            assert_eq!(len, 4); // "col1" chars
            execute_and_check!(
                "SQLDescribeColW",
                f.hstmt,
                SQLDescribeColW,
                f.hstmt,
                2,
                null_mut(),
                0,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut()
            );
        }
        assert_eq!(len, 9); // "Здравейте" chars
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetconnectattr() {
    run_before_ird(|f| {
        let mut len: SQLINTEGER = -1;
        unsafe {
            execute_and_check!(
                "SQLGetConnectAttr",
                f.hstmt,
                SQLGetConnectAttr,
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                null_mut(),
                0,
                &mut len
            );
        }
        assert_eq!(len, 8); // ":memory:"
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetconnectattrw() {
    run_before_ird(|f| {
        let mut len: SQLINTEGER = -1;
        unsafe {
            execute_and_check!(
                "SQLGetConnectAttrW",
                f.hstmt,
                SQLGetConnectAttrW,
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                null_mut(),
                0,
                &mut len
            );
        }
        assert_eq!(len, 16); // ":memory:" bytes
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetdescfield() {
    run_after_ird(|_, hird| {
        let mut len: SQLINTEGER = -1;
        let ret =
            unsafe { SQLGetDescField(hird, 1, SQL_DESC_BASE_COLUMN_NAME, null_mut(), 0, &mut len) };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 4); // "col1"
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetdescfieldw() {
    run_after_ird(|_, hird| {
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetDescFieldW(hird, 1, SQL_DESC_BASE_COLUMN_NAME, null_mut(), 0, &mut len)
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 8); // "col1" bytes
        let ret = unsafe {
            SQLGetDescFieldW(hird, 2, SQL_DESC_BASE_COLUMN_NAME, null_mut(), 0, &mut len)
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 18); // "Здравейте" bytes
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetdiagfield() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagField(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                null_mut(),
                0,
                &mut len,
            )
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 65);
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetdiagfieldw() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagFieldW(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                null_mut(),
                0,
                &mut len,
            )
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 130);
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetinfo() {
    run_after_ird(|f, _| {
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe { SQLGetInfo(f.dbc, SQL_DBMS_NAME, null_mut(), 0, &mut len) };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 6); // "DuckDB"
    });
}

#[test]
fn test_truncation_null_buffer_behavior_sqlgetinfow() {
    run_after_ird(|f, _| {
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe { SQLGetInfoW(f.dbc, SQL_DBMS_NAME, null_mut(), 0, &mut len) };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 12); // "DuckDB" bytes
    });
}

// Test truncation: buffer too small behavior

#[test]
fn test_truncation_buffer_too_small_behavior_sqlcolattribute() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLColAttribute(
                f.hstmt,
                1,
                SQL_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.hstmt, SQL_HANDLE_STMT);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), "co");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlcolattributew() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLColAttributeW(
                f.hstmt,
                2,
                SQL_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.hstmt, SQL_HANDLE_STMT);
        assert_eq!(len, 18); // "Здравейте" bytes
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, [0xd0, 0x97, 0xd0, 0xb4]);
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqldescribecol() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLDescribeCol(
                f.hstmt,
                1,
                buf.as_mut_ptr(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.hstmt, SQL_HANDLE_STMT);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), "co");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqldescribecolw() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLDescribeColW(
                f.hstmt,
                2,
                buf.as_mut_ptr(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.hstmt, SQL_HANDLE_STMT);
        assert_eq!(len, 9); // "Здравейте" chars
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, [0xd0, 0x97, 0xd0, 0xb4]);
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetconnectattr() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetConnectAttr(
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.dbc, SQL_HANDLE_DBC);
        assert_eq!(len, 8); // ":memory:"
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), ":m");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetconnectattrw() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetConnectAttrW(
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.dbc, SQL_HANDLE_DBC);
        assert_eq!(len, 16); // ":memory:" bytes
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, b":m");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetdescfield() {
    run_after_ird(|_, hird| {
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetDescField(
                hird,
                1,
                SQL_DESC_BASE_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(hird, SQL_HANDLE_DESC);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), "co");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetdescfieldw() {
    run_after_ird(|_, hird| {
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetDescFieldW(
                hird,
                2,
                SQL_DESC_BASE_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(hird, SQL_HANDLE_DESC);
        assert_eq!(len, 18); // "Здравейте" bytes
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, [0xd0, 0x97, 0xd0, 0xb4]);
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetdiagfield() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagField(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
            )
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 65); // "ODBC ..."
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), "OD");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetdiagfieldw() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagFieldW(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
            )
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(len, 130);
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, b"OD");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetinfo() {
    run_after_ird(|f, _| {
        let mut buf = vec![0 as SQLCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetInfo(
                f.dbc,
                SQL_DBMS_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.dbc, SQL_HANDLE_DBC);
        assert_eq!(len, 6); // "DuckDB"
        assert_eq!(buf[2], 0);
        assert_eq!(convert_to_string(&buf), "Du");
    });
}

#[test]
fn test_truncation_buffer_too_small_behavior_sqlgetinfow() {
    run_after_ird(|f, _| {
        let mut buf = vec![0 as SQLWCHAR; 3];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetInfoW(
                f.dbc,
                SQL_DBMS_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS_WITH_INFO);
        check_diag_code(f.dbc, SQL_HANDLE_DBC);
        assert_eq!(len, 12); // "DuckDB" bytes
        assert_eq!(buf[2], 0);
        let utf8_buf = utf16_to_utf8_lenient(&buf[..buf.len() - 1]);
        assert_eq!(utf8_buf, b"Du");
    });
}

// Test truncation: buffer exact size behavior

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlcolattribute() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 5];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLColAttribute(
                f.hstmt,
                1,
                SQL_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[4], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlcolattributew() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 10];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLColAttributeW(
                f.hstmt,
                2,
                SQL_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 18); // "Здравейте" bytes
        assert_eq!(buf[9], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqldescribecol() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 5];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLDescribeCol(
                f.hstmt,
                1,
                buf.as_mut_ptr(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[4], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqldescribecolw() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 10];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLDescribeColW(
                f.hstmt,
                2,
                buf.as_mut_ptr(),
                buf.len() as SQLSMALLINT,
                &mut len,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 9); // "Здравейте" chars
        assert_eq!(buf[9], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetconnectattr() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLCHAR; 9];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetConnectAttr(
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 8); // ":memory:"
        assert_eq!(buf[8], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetconnectattrw() {
    run_before_ird(|f| {
        let mut buf = vec![0 as SQLWCHAR; 9];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetConnectAttrW(
                f.dbc,
                SQL_ATTR_CURRENT_CATALOG,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 16); // ":memory:" bytes
        assert_eq!(buf[8], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetdescfield() {
    run_after_ird(|_, hird| {
        let mut buf = vec![0 as SQLCHAR; 5];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetDescField(
                hird,
                1,
                SQL_DESC_BASE_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 4); // "col1"
        assert_eq!(buf[4], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetdescfieldw() {
    run_after_ird(|_, hird| {
        let mut buf = vec![0 as SQLWCHAR; 10];
        let mut len: SQLINTEGER = -1;
        let ret = unsafe {
            SQLGetDescFieldW(
                hird,
                2,
                SQL_DESC_BASE_COLUMN_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLINTEGER,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 18); // "Здравейте" bytes
        assert_eq!(buf[9], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetdiagfield() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut buf = vec![0 as SQLCHAR; 66];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagField(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 65); // "ODBC ..."
        assert_eq!(buf[65], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetdiagfieldw() {
    run_after_ird(|f, _| {
        fail_get_stmt_attr(f.hstmt);
        let mut buf = vec![0 as SQLWCHAR; 66];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetDiagFieldW(
                SQL_HANDLE_STMT,
                f.hstmt,
                1,
                SQL_DIAG_MESSAGE_TEXT,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 130);
        assert_eq!(buf[65], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetinfo() {
    run_after_ird(|f, _| {
        let mut buf = vec![0 as SQLCHAR; 7];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetInfo(
                f.dbc,
                SQL_DBMS_NAME,
                buf.as_mut_ptr().cast(),
                buf.len() as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 6); // "DuckDB"
        assert_eq!(buf[6], 0);
    });
}

#[test]
fn test_truncation_buffer_exact_size_behavior_sqlgetinfow() {
    run_after_ird(|f, _| {
        let mut buf = vec![0 as SQLWCHAR; 7];
        let mut len: SQLSMALLINT = -1;
        let ret = unsafe {
            SQLGetInfoW(
                f.dbc,
                SQL_DBMS_NAME,
                buf.as_mut_ptr().cast(),
                (buf.len() * size_of::<SQLWCHAR>()) as SQLSMALLINT,
                &mut len,
            )
        };
        assert_eq!(ret, SQL_SUCCESS);
        assert_eq!(len, 12); // "DuckDB" bytes
        assert_eq!(buf[6], 0);
    });
}
