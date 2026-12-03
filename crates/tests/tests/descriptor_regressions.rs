//! Descriptor behaviour of SQLSetDescField, SQLSetDescRec, SQLGetDescField, SQLGetDescRec and SQLCopyDesc as the
//! ODBC spec gives it: SQLSetDescField takes the value of an integer field in its pointer argument itself, the pointer
//! fields hold the application's pointers, SQL_DESC_DATA_PTR is readable, SQLGetDescRec reports the whole octet
//! length, and SQLCopyDesc copies the header and records of one descriptor onto another. Every test fails against a
//! driver without this behaviour; one that reads the value of an integer field through the pointer argument of
//! SQLSetDescField crashes the test process in the tests that set one.

use std::ptr::null_mut;

use duckdb_odbc_tests::*;

struct Fixture {
    env: SQLHANDLE,
    dbc: SQLHANDLE,
    hstmt: SQLHSTMT,
}

fn set_up() -> Fixture {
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
    }
    Fixture { env, dbc, hstmt }
}

fn tear_down(fixture: Fixture) {
    let hstmt = fixture.hstmt;
    unsafe {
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

#[track_caller]
fn get_desc_handle(hstmt: SQLHSTMT, attribute: SQLINTEGER) -> SQLHDESC {
    let mut desc: SQLHDESC = null_mut();
    unsafe {
        execute_and_check!(
            "SQLGetStmtAttr",
            hstmt,
            SQLGetStmtAttr,
            hstmt,
            attribute,
            (&raw mut desc).cast(),
            0,
            null_mut()
        );
    }
    desc
}

// An integer field: the value is passed in the pointer argument itself.
#[track_caller]
fn set_desc_field_value(
    desc: SQLHDESC,
    rec_number: SQLSMALLINT,
    field: SQLSMALLINT,
    value: SQLLEN,
) {
    unsafe {
        execute_and_check!(
            "SQLSetDescField",
            desc,
            SQLSetDescField,
            desc,
            rec_number,
            field,
            value as SQLPOINTER,
            0
        );
    }
}

#[track_caller]
fn get_desc_field<T: Default>(desc: SQLHDESC, rec_number: SQLSMALLINT, field: SQLSMALLINT) -> T {
    let mut value = T::default();
    unsafe {
        execute_and_check!(
            "SQLGetDescField",
            desc,
            SQLGetDescField,
            desc,
            rec_number,
            field,
            (&raw mut value).cast(),
            0,
            null_mut()
        );
    }
    value
}

#[track_caller]
fn get_desc_pointer(desc: SQLHDESC, rec_number: SQLSMALLINT, field: SQLSMALLINT) -> SQLPOINTER {
    get_desc_field::<usize>(desc, rec_number, field) as SQLPOINTER
}

#[test]
fn sqlsetdescrec_stores_the_application_pointers() {
    let f = set_up();
    let apd = get_desc_handle(f.hstmt, SQL_ATTR_APP_PARAM_DESC);

    let mut value: SQLINTEGER = 0;
    let mut octet_length: SQLLEN = 0;
    let mut indicator: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLSetDescRec",
            apd,
            SQLSetDescRec,
            apd,
            1,
            SQL_C_LONG,
            0,
            size_of::<SQLINTEGER>() as SQLLEN,
            0,
            0,
            (&raw mut value).cast(),
            &mut octet_length,
            &mut indicator
        );
    }
    assert_eq!(
        get_desc_pointer(apd, 1, SQL_DESC_DATA_PTR),
        (&raw mut value).cast()
    );
    assert_eq!(
        get_desc_pointer(apd, 1, SQL_DESC_OCTET_LENGTH_PTR),
        (&raw mut octet_length).cast()
    );
    assert_eq!(
        get_desc_pointer(apd, 1, SQL_DESC_INDICATOR_PTR),
        (&raw mut indicator).cast()
    );

    tear_down(f);
}

#[test]
fn sqlsetdescrec_rebinds_a_parameter() {
    let f = set_up();
    let hstmt = f.hstmt;
    let mut bound: SQLINTEGER = 1;
    let mut bound_ind: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLPrepare",
            hstmt,
            SQLPrepare,
            hstmt,
            convert_to_sqlchar("SELECT ?::INTEGER").as_mut_ptr(),
            SQL_NTS
        );
        execute_and_check!(
            "SQLBindParameter",
            hstmt,
            SQLBindParameter,
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_LONG,
            SQL_INTEGER,
            0,
            0,
            (&raw mut bound).cast(),
            0,
            &mut bound_ind
        );
    }

    // the parameter's buffers are replaced by those of the descriptor record
    let apd = get_desc_handle(hstmt, SQL_ATTR_APP_PARAM_DESC);
    let mut value: SQLINTEGER = 42;
    let mut indicator: SQLLEN = 0;
    unsafe {
        execute_and_check!(
            "SQLSetDescRec",
            apd,
            SQLSetDescRec,
            apd,
            1,
            SQL_C_LONG,
            0,
            size_of::<SQLINTEGER>() as SQLLEN,
            0,
            0,
            (&raw mut value).cast(),
            &mut indicator,
            &mut indicator
        );
        execute_and_check!("SQLExecute", hstmt, SQLExecute, hstmt);
        execute_and_check!("SQLFetch", hstmt, SQLFetch, hstmt);
    }
    data_check(hstmt, 1, "42");

    unsafe {
        execute_and_check!("SQLFreeStmt (HSTMT)", hstmt, SQLFreeStmt, hstmt, SQL_CLOSE);
    }
    tear_down(f);
}

#[test]
fn sqlsetdescfield_takes_integer_values_in_the_value_pointer() {
    let f = set_up();
    let hstmt = f.hstmt;
    let ard = get_desc_handle(hstmt, SQL_ATTR_APP_ROW_DESC);

    set_desc_field_value(ard, 0, SQL_DESC_ARRAY_SIZE, 3);
    let mut row_array_size: SQLULEN = 0;
    unsafe {
        execute_and_check!(
            "SQLGetStmtAttr",
            hstmt,
            SQLGetStmtAttr,
            hstmt,
            SQL_ATTR_ROW_ARRAY_SIZE,
            (&raw mut row_array_size).cast(),
            0,
            null_mut()
        );
    }
    assert_eq!(row_array_size, 3);
    set_desc_field_value(ard, 0, SQL_DESC_BIND_TYPE, 24);
    assert_eq!(get_desc_field::<SQLINTEGER>(ard, 0, SQL_DESC_BIND_TYPE), 24);
    set_desc_field_value(ard, 0, SQL_DESC_COUNT, 2);
    assert_eq!(get_desc_field::<SQLSMALLINT>(ard, 0, SQL_DESC_COUNT), 2);

    set_desc_field_value(ard, 1, SQL_DESC_TYPE, SQL_BIGINT.into());
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(ard, 1, SQL_DESC_TYPE),
        SQL_BIGINT
    );
    set_desc_field_value(ard, 1, SQL_DESC_CONCISE_TYPE, SQL_C_TINYINT.into());
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(ard, 1, SQL_DESC_CONCISE_TYPE),
        SQL_C_TINYINT
    );
    set_desc_field_value(ard, 1, SQL_DESC_LENGTH, 70_000);
    assert_eq!(get_desc_field::<SQLULEN>(ard, 1, SQL_DESC_LENGTH), 70_000);
    set_desc_field_value(ard, 1, SQL_DESC_OCTET_LENGTH, 100_000);
    assert_eq!(
        get_desc_field::<SQLLEN>(ard, 1, SQL_DESC_OCTET_LENGTH),
        100_000
    );
    set_desc_field_value(ard, 1, SQL_DESC_PRECISION, 12);
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(ard, 1, SQL_DESC_PRECISION),
        12
    );
    set_desc_field_value(ard, 1, SQL_DESC_SCALE, -2);
    assert_eq!(get_desc_field::<SQLSMALLINT>(ard, 1, SQL_DESC_SCALE), -2);
    set_desc_field_value(ard, 1, SQL_DESC_NUM_PREC_RADIX, 10);
    assert_eq!(
        get_desc_field::<SQLINTEGER>(ard, 1, SQL_DESC_NUM_PREC_RADIX),
        10
    );
    set_desc_field_value(ard, 1, SQL_DESC_DATETIME_INTERVAL_PRECISION, 6);
    assert_eq!(
        get_desc_field::<SQLINTEGER>(ard, 1, SQL_DESC_DATETIME_INTERVAL_PRECISION),
        6
    );

    tear_down(f);
}

#[test]
fn sqlgetdescfield_returns_the_data_pointer() {
    let f = set_up();
    let ard = get_desc_handle(f.hstmt, SQL_ATTR_APP_ROW_DESC);

    let mut buffer = [0u8; 16];
    let buffer_ptr: SQLPOINTER = buffer.as_mut_ptr().cast();
    unsafe {
        execute_and_check!(
            "SQLSetDescField",
            ard,
            SQLSetDescField,
            ard,
            1,
            SQL_DESC_DATA_PTR,
            buffer_ptr,
            0
        );
    }
    assert_eq!(get_desc_pointer(ard, 1, SQL_DESC_DATA_PTR), buffer_ptr);

    tear_down(f);
}

#[test]
fn sqlgetdescrec_returns_the_whole_octet_length() {
    let f = set_up();
    let ard = get_desc_handle(f.hstmt, SQL_ATTR_APP_ROW_DESC);

    for octet_length in [100_000 as SQLLEN, 12] {
        set_desc_field_value(ard, 1, SQL_DESC_OCTET_LENGTH, octet_length);
        // every byte of the application's value is overwritten
        let mut length: SQLLEN = -1;
        let ret = unsafe {
            SQLGetDescRec(
                ard,
                1,
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut length,
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        assert!(SQL_SUCCEEDED(ret));
        assert_eq!(length, octet_length);
    }

    tear_down(f);
}

// Two records, distinguishable by their type and octet length.
#[track_caller]
fn fill_two_records(desc: SQLHDESC) {
    set_desc_field_value(desc, 1, SQL_DESC_TYPE, SQL_INTEGER.into());
    set_desc_field_value(desc, 1, SQL_DESC_OCTET_LENGTH, 4);
    set_desc_field_value(desc, 2, SQL_DESC_TYPE, SQL_VARCHAR.into());
    set_desc_field_value(desc, 2, SQL_DESC_OCTET_LENGTH, 300);
}

#[track_caller]
fn check_two_records(desc: SQLHDESC) {
    assert_eq!(get_desc_field::<SQLSMALLINT>(desc, 0, SQL_DESC_COUNT), 2);
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(desc, 1, SQL_DESC_TYPE),
        SQL_INTEGER
    );
    assert_eq!(get_desc_field::<SQLLEN>(desc, 1, SQL_DESC_OCTET_LENGTH), 4);
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(desc, 2, SQL_DESC_TYPE),
        SQL_VARCHAR
    );
    assert_eq!(
        get_desc_field::<SQLLEN>(desc, 2, SQL_DESC_OCTET_LENGTH),
        300
    );
}

#[test]
fn sqlcopydesc_copies_between_descriptors_of_a_connection() {
    let f = set_up();
    let mut hstmt2: SQLHSTMT = null_mut();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt2,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            f.dbc,
            &mut hstmt2
        );
    }
    let source = get_desc_handle(f.hstmt, SQL_ATTR_APP_ROW_DESC);
    let target = get_desc_handle(hstmt2, SQL_ATTR_APP_ROW_DESC);
    fill_two_records(source);
    set_desc_field_value(source, 0, SQL_DESC_ARRAY_SIZE, 5);
    // records of the target that the source does not have are replaced too
    for rec_number in 1..=3 {
        set_desc_field_value(target, rec_number, SQL_DESC_OCTET_LENGTH, 1);
    }

    unsafe {
        execute_and_check!("SQLCopyDesc", target, SQLCopyDesc, source, target);
    }
    check_two_records(target);
    assert_eq!(get_desc_field::<SQLULEN>(target, 0, SQL_DESC_ARRAY_SIZE), 5);

    unsafe {
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt2,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt2
        );
    }
    tear_down(f);
}

#[test]
fn sqlcopydesc_keeps_the_allocation_type_of_the_target() {
    let f = set_up();
    let mut hstmt2: SQLHSTMT = null_mut();
    let mut explicit_desc: SQLHDESC = null_mut();
    unsafe {
        execute_and_check!(
            "SQLAllocHandle (HSTMT)",
            hstmt2,
            SQLAllocHandle,
            SQL_HANDLE_STMT,
            f.dbc,
            &mut hstmt2
        );
        execute_and_check!(
            "SQLAllocHandle (DESC)",
            f.dbc,
            SQLAllocHandle,
            SQL_HANDLE_DESC,
            f.dbc,
            &mut explicit_desc
        );
        execute_and_check!(
            "SQLSetStmtAttr (SQL_ATTR_APP_ROW_DESC)",
            f.hstmt,
            SQLSetStmtAttr,
            f.hstmt,
            SQL_ATTR_APP_ROW_DESC,
            explicit_desc,
            0
        );
    }
    let source = get_desc_handle(hstmt2, SQL_ATTR_APP_ROW_DESC);
    fill_two_records(source);

    unsafe {
        execute_and_check!(
            "SQLCopyDesc",
            explicit_desc,
            SQLCopyDesc,
            source,
            explicit_desc
        );
    }
    check_two_records(explicit_desc);
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(explicit_desc, 0, SQL_DESC_ALLOC_TYPE),
        SQL_DESC_ALLOC_USER
    );
    assert_eq!(
        get_desc_field::<SQLSMALLINT>(source, 0, SQL_DESC_ALLOC_TYPE),
        SQL_DESC_ALLOC_AUTO
    );

    unsafe {
        execute_and_check!(
            "SQLFreeHandle (DESC)",
            explicit_desc,
            SQLFreeHandle,
            SQL_HANDLE_DESC,
            explicit_desc
        );
        execute_and_check!(
            "SQLFreeHandle (HSTMT)",
            hstmt2,
            SQLFreeHandle,
            SQL_HANDLE_STMT,
            hstmt2
        );
    }
    tear_down(f);
}

#[test]
fn sqlcopydesc_copies_between_environments() {
    let f = set_up();
    let other = set_up();
    let source = get_desc_handle(f.hstmt, SQL_ATTR_APP_ROW_DESC);
    let target = get_desc_handle(other.hstmt, SQL_ATTR_APP_ROW_DESC);
    fill_two_records(source);

    unsafe {
        execute_and_check!("SQLCopyDesc", target, SQLCopyDesc, source, target);
    }
    check_two_records(target);

    tear_down(other);
    tear_down(f);
}

#[test]
fn sqlcopydesc_rejects_an_implementation_row_descriptor_as_target() {
    let f = set_up();
    let ard = get_desc_handle(f.hstmt, SQL_ATTR_APP_ROW_DESC);
    let ird = get_desc_handle(f.hstmt, SQL_ATTR_IMP_ROW_DESC);
    fill_two_records(ard);

    let ret = unsafe { SQLCopyDesc(ard, ird) };
    assert_eq!(ret, SQL_ERROR);
    let mut state = String::new();
    let mut message = String::new();
    access_diagnostic(&mut state, &mut message, ird, SQL_HANDLE_DESC);
    assert_eq!(state, "HY016");

    tear_down(f);
}
