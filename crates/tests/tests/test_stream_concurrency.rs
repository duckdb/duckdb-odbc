//! The statements of a connection can be used from different threads, a statement by one thread at a time (but for
//! SQLCancel). The results are streamed from the connection, that runs one statement and keeps one result open at a
//! time: these tests run the statements of a connection concurrently, so that they take the connection from one another
//! in the middle of their results.
//!
//! The threads return their failures instead of panicking, so that the other threads end before the test fails.

use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::thread;
use std::time::Duration;

use duckdb_odbc_tests::*;

const STREAM: &str = "DSN=duckdbmemory;odbc_stream_results=true;";

/// A handle that is used from several threads.
#[derive(Clone, Copy)]
struct Handle(SQLHANDLE);

unsafe impl Send for Handle {}
unsafe impl Sync for Handle {}

impl Handle {
    fn get(self) -> SQLHANDLE {
        self.0
    }
}

type TestResult<T> = Result<T, String>;

/// The first diagnostic record: its SQLSTATE and message.
fn first_diagnostic(handle_type: SQLSMALLINT, handle: SQLHANDLE) -> (String, String) {
    let mut state = [0 as SQLCHAR; 6];
    let mut text = [0 as SQLCHAR; 1024];
    let mut native: SQLINTEGER = 0;
    let mut length: SQLSMALLINT = 0;
    unsafe {
        SQLGetDiagRec(
            handle_type,
            handle,
            1,
            state.as_mut_ptr(),
            &mut native,
            text.as_mut_ptr(),
            text.len() as SQLSMALLINT,
            &mut length,
        );
    }
    (convert_to_string(&state), convert_to_string(&text))
}

fn check(
    ret: SQLRETURN,
    what: &str,
    handle_type: SQLSMALLINT,
    handle: SQLHANDLE,
) -> TestResult<()> {
    if SQL_SUCCEEDED(ret) {
        return Ok(());
    }
    let (state, text) = first_diagnostic(handle_type, handle);
    Err(format!("{what} returned {ret}: {state} {text}"))
}

fn check_stmt(ret: SQLRETURN, what: &str, hstmt: SQLHSTMT) -> TestResult<()> {
    check(ret, what, SQL_HANDLE_STMT, hstmt)
}

fn ensure(condition: bool, message: impl FnOnce() -> String) -> TestResult<()> {
    if condition { Ok(()) } else { Err(message()) }
}

fn alloc_stmt(dbc: Handle) -> TestResult<SQLHSTMT> {
    let mut hstmt: SQLHSTMT = SQL_NULL_HSTMT;
    let ret = unsafe { SQLAllocHandle(SQL_HANDLE_STMT, dbc.get(), &mut hstmt) };
    ensure(SQL_SUCCEEDED(ret), || {
        "SQLAllocHandle (HSTMT) failed".to_owned()
    })?;
    Ok(hstmt)
}

fn free_stmt(hstmt: SQLHSTMT) -> TestResult<()> {
    let ret = unsafe { SQLFreeHandle(SQL_HANDLE_STMT, hstmt) };
    ensure(SQL_SUCCEEDED(ret), || {
        "SQLFreeHandle (HSTMT) failed".to_owned()
    })
}

fn close_cursor(hstmt: SQLHSTMT) -> TestResult<()> {
    check_stmt(
        unsafe { SQLFreeStmt(hstmt, SQL_CLOSE) },
        "SQLFreeStmt (SQL_CLOSE)",
        hstmt,
    )
}

fn exec_ret(hstmt: SQLHSTMT, query: &str) -> SQLRETURN {
    unsafe { SQLExecDirect(hstmt, convert_to_sqlchar(query).as_mut_ptr(), SQL_NTS) }
}

fn exec(hstmt: SQLHSTMT, query: &str) -> TestResult<()> {
    check_stmt(
        exec_ret(hstmt, query),
        &format!("SQLExecDirect ({query})"),
        hstmt,
    )
}

fn get_bigint(hstmt: SQLHSTMT) -> TestResult<i64> {
    let mut value: SQLBIGINT = -1;
    let mut indicator: SQLLEN = 0;
    let ret = unsafe {
        SQLGetData(
            hstmt,
            1,
            SQL_C_SBIGINT,
            (&raw mut value).cast(),
            size_of_val(&value) as SQLLEN,
            &mut indicator,
        )
    };
    check_stmt(ret, "SQLGetData", hstmt)?;
    Ok(value)
}

fn get_text(hstmt: SQLHSTMT, column: SQLUSMALLINT) -> TestResult<String> {
    let mut text = [0 as SQLCHAR; 64];
    let mut indicator: SQLLEN = 0;
    let ret = unsafe {
        SQLGetData(
            hstmt,
            column,
            SQL_C_CHAR,
            text.as_mut_ptr().cast(),
            size_of_val(&text) as SQLLEN,
            &mut indicator,
        )
    };
    check_stmt(ret, "SQLGetData", hstmt)?;
    Ok(convert_to_string(&text))
}

/// Fetches the rows of a result of the numbers `from * factor`, `(from + 1) * factor`, ... up to `to`, or to the end
/// of the result without it. Returns the number after the last one fetched.
fn fetch_numbers(hstmt: SQLHSTMT, from: i64, to: Option<i64>, factor: i64) -> TestResult<i64> {
    let mut expected = from;
    while to.is_none_or(|to| expected < to) {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_NO_DATA {
            ensure(to.is_none(), || {
                format!("The result ended at the row {expected}")
            })?;
            break;
        }
        check_stmt(ret, &format!("SQLFetch at the row {expected}"), hstmt)?;
        let value = get_bigint(hstmt)?;
        ensure(value == expected * factor, || {
            format!(
                "The row {expected} has the value {value} instead of {}",
                expected * factor
            )
        })?;
        expected += 1;
    }
    Ok(expected)
}

fn set_stmt_attr(hstmt: SQLHSTMT, attribute: SQLINTEGER, value: SQLPOINTER) -> TestResult<()> {
    check_stmt(
        unsafe { SQLSetStmtAttr(hstmt, attribute, value, 0) },
        "SQLSetStmtAttr",
        hstmt,
    )
}

/// As [`fetch_numbers`] to the end of the result, with rowsets of `array_size` rows bound to buffers.
fn fetch_numbers_in_blocks(hstmt: SQLHSTMT, array_size: usize, factor: i64) -> TestResult<i64> {
    let mut values = vec![0 as SQLBIGINT; array_size];
    let mut indicators = vec![0 as SQLLEN; array_size];
    let mut rows_fetched: SQLULEN = 0;
    let values_ptr = values.as_mut_ptr();
    let rows_fetched_ptr = &raw mut rows_fetched;
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(array_size as SQLULEN),
    )?;
    set_stmt_attr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, rows_fetched_ptr.cast())?;
    let ret = unsafe {
        SQLBindCol(
            hstmt,
            1,
            SQL_C_SBIGINT,
            values_ptr.cast(),
            0,
            indicators.as_mut_ptr(),
        )
    };
    check_stmt(ret, "SQLBindCol", hstmt)?;

    let mut expected = 0;
    loop {
        let ret = unsafe { SQLFetch(hstmt) };
        if ret == SQL_NO_DATA {
            break;
        }
        check_stmt(
            ret,
            &format!("SQLFetch of the rowset at the row {expected}"),
            hstmt,
        )?;
        let rows = unsafe { *rows_fetched_ptr };
        for i in 0..rows {
            let value = unsafe { *values_ptr.add(i) };
            ensure(value == (expected + i as i64) * factor, || {
                format!("The rowset at the row {expected} does not match")
            })?;
        }
        expected += rows as i64;
    }

    unsafe { SQLFreeStmt(hstmt, SQL_UNBIND) };
    set_stmt_attr(
        hstmt,
        SQL_ATTR_ROW_ARRAY_SIZE,
        convert_to_sqlpointer(1 as SQLULEN),
    )?;
    set_stmt_attr(hstmt, SQL_ATTR_ROWS_FETCHED_PTR, null_mut())?;
    Ok(expected)
}

fn fetch_single(hstmt: SQLHSTMT, query: &str) -> TestResult<i64> {
    exec(hstmt, query)?;
    check_stmt(
        unsafe { SQLFetch(hstmt) },
        &format!("SQLFetch ({query})"),
        hstmt,
    )?;
    let value = get_bigint(hstmt)?;
    close_cursor(hstmt)?;
    Ok(value)
}

fn set_autocommit(dbc: SQLHANDLE, autocommit: SQLUINTEGER) -> SQLRETURN {
    unsafe {
        SQLSetConnectAttr(
            dbc,
            SQL_ATTR_AUTOCOMMIT,
            convert_to_sqlpointer(autocommit),
            SQL_IS_UINTEGER,
        )
    }
}

/// Sets the flag when the thread ends, also with a failure or a panic: the other threads run until then.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// Joins the threads and fails with the failures they returned.
#[track_caller]
fn join_all<'scope>(
    threads: impl IntoIterator<Item = thread::ScopedJoinHandle<'scope, TestResult<()>>>,
) {
    let failures: Vec<String> = threads
        .into_iter()
        .filter_map(|thread| match thread.join() {
            Ok(result) => result.err(),
            Err(_) => Some("A thread panicked".to_owned()),
        })
        .collect();
    assert!(failures.is_empty(), "{failures:#?}");
}

#[track_caller]
fn connect(conn_str: &str) -> (SQLHANDLE, Handle) {
    let (env, dbc) = driver_connect_to_database(conn_str);
    (env, Handle(dbc))
}

#[test]
fn test_streaming_the_statements_of_a_connection_on_several_threads() {
    const THREAD_COUNT: usize = 6;
    const ITERATIONS: usize = 12;
    const ROW_COUNT: i64 = 30000;
    let (env, dbc) = connect(STREAM);

    let rows_fetched = AtomicI64::new(0);
    thread::scope(|scope| {
        join_all(
            (0..THREAD_COUNT)
                .map(|t| {
                    let rows_fetched = &rows_fetched;
                    scope.spawn(move || {
                        let hstmt = alloc_stmt(dbc)?;
                        let factor = t as i64 + 1;
                        let query = format!("SELECT i * {factor} FROM range({ROW_COUNT}) t(i)");
                        for iteration in 0..ITERATIONS {
                            exec(hstmt, &query)?;
                            let (fetched, expected) = match (iteration + t) % 3 {
                                // the result is fetched to its end, row by row
                                0 => (fetch_numbers(hstmt, 0, None, factor)?, ROW_COUNT),
                                // in rowsets that span the chunks of the result
                                1 => (fetch_numbers_in_blocks(hstmt, 777, factor)?, ROW_COUNT),
                                // the cursor is closed in the middle of the result
                                _ => (
                                    fetch_numbers(hstmt, 0, Some(ROW_COUNT / 3), factor)?,
                                    ROW_COUNT / 3,
                                ),
                            };
                            ensure(fetched == expected, || format!("Fetched {fetched} rows"))?;
                            rows_fetched.fetch_add(fetched, SeqCst);
                            close_cursor(hstmt)?;
                        }
                        free_stmt(hstmt)
                    })
                })
                .collect::<Vec<_>>(),
        );
    });
    assert!(rows_fetched.load(SeqCst) > 0);

    disconnect_from_database(env, dbc.get());
}

fn fetch_converted_values(dbc: Handle, t: i64, iterations: i64, row_count: i64) -> TestResult<()> {
    let hstmt = alloc_stmt(dbc)?;
    let query = format!(
        "SELECT i, (i * ?::BIGINT)::BIGINT, (i::DECIMAL(18,3) / 8)::DECIMAL(18,3), \
         'row ' || ?::VARCHAR || ' ' || i FROM range({row_count}) t(i)"
    );
    let ret = unsafe { SQLPrepare(hstmt, convert_to_sqlchar(&query).as_mut_ptr(), SQL_NTS) };
    check_stmt(ret, "SQLPrepare", hstmt)?;

    let mut factor: SQLBIGINT = 0;
    let factor_ptr = &raw mut factor;
    let mut factor_ind = size_of::<SQLBIGINT>() as SQLLEN;
    let mut label = [0 as SQLCHAR; 32];
    let label_ptr = &raw mut label;
    let mut label_ind = 0 as SQLLEN;
    let label_ind_ptr = &raw mut label_ind;
    unsafe {
        let ret = SQLBindParameter(
            hstmt,
            1,
            SQL_PARAM_INPUT,
            SQL_C_SBIGINT,
            SQL_BIGINT,
            0,
            0,
            factor_ptr.cast(),
            size_of::<SQLBIGINT>() as SQLLEN,
            &mut factor_ind,
        );
        check_stmt(ret, "SQLBindParameter", hstmt)?;
        let ret = SQLBindParameter(
            hstmt,
            2,
            SQL_PARAM_INPUT,
            SQL_C_CHAR,
            SQL_VARCHAR,
            size_of::<[SQLCHAR; 32]>() as SQLULEN,
            0,
            label_ptr.cast(),
            size_of::<[SQLCHAR; 32]>() as SQLLEN,
            label_ind_ptr,
        );
        check_stmt(ret, "SQLBindParameter", hstmt)?;
    }
    for iteration in 0..iterations {
        let factor = t * 100 + iteration + 1;
        let label = format!("t{t}i{iteration}");
        unsafe {
            *factor_ptr = factor;
            let mut bytes = [0 as SQLCHAR; 32];
            bytes[..label.len()].copy_from_slice(label.as_bytes());
            *label_ptr = bytes;
            *label_ind_ptr = SQL_NTS as SQLLEN;
            check_stmt(SQLExecute(hstmt), "SQLExecute", hstmt)?;
        }
        let mut row = 0;
        loop {
            let ret = unsafe { SQLFetch(hstmt) };
            if ret == SQL_NO_DATA {
                break;
            }
            check_stmt(ret, &format!("SQLFetch at the row {row}"), hstmt)?;
            let values = (
                get_bigint(hstmt)?,
                get_text(hstmt, 2)?,
                get_text(hstmt, 3)?,
                get_text(hstmt, 4)?,
            );
            let expected = (
                row,
                (row * factor).to_string(),
                format!("{}.{:03}", row / 8, (row % 8) * 125),
                format!("row {label} {row}"),
            );
            ensure(values == expected, || {
                format!("Unexpected values at the row {row}: {values:?}")
            })?;
            row += 1;
        }
        ensure(row == row_count, || {
            format!("The result ended after {row} rows")
        })?;
        close_cursor(hstmt)?;
    }
    free_stmt(hstmt)
}

// The parameters are converted to DuckDB values, and the values of the result to the types they are fetched as, through
// the connection that the other threads run their statements on.
#[test]
fn test_parameters_and_converted_values_on_several_threads() {
    let (env, dbc) = connect(STREAM);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..4)
            .map(|t| scope.spawn(move || fetch_converted_values(dbc, t, 6, 12000)))
            .collect();
        join_all(threads);
    });
    disconnect_from_database(env, dbc.get());
}

#[test]
fn test_streaming_a_table_that_other_threads_write_to_through_the_connection() {
    const ROW_COUNT: i64 = 200_000;
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc).unwrap();
    exec_sql(
        hstmt,
        &format!("CREATE TABLE streamed AS SELECT i FROM range({ROW_COUNT}) t(i)"),
    );
    exec_sql(hstmt, "CREATE TABLE written (i BIGINT)");

    let done = AtomicBool::new(false);
    let rows_written = AtomicI64::new(0);
    thread::scope(|scope| {
        let (done, rows_written) = (&done, &rows_written);
        // the reader streams the table over and over, the rows that the writers add are appended after the ones it
        // reads in order: every result is the table as it was when its query was executed
        let mut threads = vec![scope.spawn(move || {
            let _done = SetOnDrop(done);
            let reader = alloc_stmt(dbc)?;
            for _ in 0..4 {
                exec(
                    reader,
                    &format!("SELECT i FROM streamed WHERE i < {ROW_COUNT} ORDER BY i"),
                )?;
                let fetched = fetch_numbers(reader, 0, None, 1)?;
                ensure(fetched == ROW_COUNT, || {
                    format!("The reader fetched {fetched} rows")
                })?;
                close_cursor(reader)?;
            }
            free_stmt(reader)
        })];
        for w in 0..2 {
            threads.push(scope.spawn(move || {
                let writer = alloc_stmt(dbc)?;
                let mut next = ROW_COUNT + w;
                while !done.load(SeqCst) {
                    exec(writer, &format!("INSERT INTO streamed VALUES ({next})"))?;
                    exec(writer, &format!("INSERT INTO written VALUES ({next})"))?;
                    exec(
                        writer,
                        &format!("UPDATE streamed SET i = i + 2 WHERE i = {next}"),
                    )?;
                    next += 4;
                    rows_written.fetch_add(1, SeqCst);
                }
                free_stmt(writer)
            }));
        }
        join_all(threads);
    });
    let rows_written = rows_written.load(SeqCst);
    assert!(rows_written > 0);

    // every statement of the writers was committed
    assert_eq!(
        fetch_single(hstmt, "SELECT count(*) FROM written"),
        Ok(rows_written)
    );
    assert_eq!(
        fetch_single(hstmt, "SELECT count(*) FROM streamed"),
        Ok(ROW_COUNT + rows_written)
    );

    free_stmt(hstmt).unwrap();
    disconnect_from_database(env, dbc.get());
}

#[test]
fn test_streaming_while_another_thread_ends_the_transactions_of_the_connection() {
    const ROW_COUNT: i64 = 60000;
    let (env, dbc) = connect(STREAM);
    let hstmt = alloc_stmt(dbc).unwrap();
    exec_sql(
        hstmt,
        &format!("CREATE TABLE streamed AS SELECT i FROM range({ROW_COUNT}) t(i)"),
    );
    assert_eq!(set_autocommit(dbc.get(), SQL_AUTOCOMMIT_OFF), SQL_SUCCESS);

    let done = AtomicBool::new(false);
    let transactions = AtomicI64::new(0);
    thread::scope(|scope| {
        let transaction_thread = scope.spawn(|| {
            while !done.load(SeqCst) {
                let action = transactions.fetch_add(1, SeqCst) % 4;
                let dbc = dbc.get();
                let ret = match action {
                    0 => unsafe { SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_COMMIT) },
                    1 => unsafe { SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_ROLLBACK) },
                    2 => set_autocommit(dbc, SQL_AUTOCOMMIT_ON),
                    _ => set_autocommit(dbc, SQL_AUTOCOMMIT_OFF),
                };
                check(
                    ret,
                    &format!("Transaction call {action}"),
                    SQL_HANDLE_DBC,
                    dbc,
                )?;
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        });
        let _done = SetOnDrop(&done);
        // the cursors are preserved over the end of a transaction, and over a change of the commit mode
        let readers: Vec<_> = (0..2)
            .map(|_| {
                scope.spawn(move || {
                    let reader = alloc_stmt(dbc)?;
                    for _ in 0..10 {
                        exec(reader, "SELECT i FROM streamed ORDER BY i")?;
                        let fetched = fetch_numbers(reader, 0, None, 1)?;
                        ensure(fetched == ROW_COUNT, || {
                            format!("The reader fetched {fetched} rows")
                        })?;
                        close_cursor(reader)?;
                    }
                    free_stmt(reader)
                })
            })
            .collect();
        join_all(readers);
        done.store(true, SeqCst);
        join_all([transaction_thread]);
    });
    assert!(transactions.load(SeqCst) > 0);

    free_stmt(hstmt).unwrap();
    disconnect_from_database(env, dbc.get());
}

#[test]
fn test_allocating_and_freeing_statements_while_another_thread_streams() {
    const ROW_COUNT: i64 = 100_000;
    let (env, dbc) = connect(STREAM);

    let done = AtomicBool::new(false);
    let statements = AtomicI64::new(0);
    thread::scope(|scope| {
        let (done, statements) = (&done, &statements);
        let mut threads: Vec<_> = (0..3)
            .map(|t| {
                scope.spawn(move || {
                    while !done.load(SeqCst) {
                        let hstmt = alloc_stmt(dbc)?;
                        match statements.fetch_add(1, SeqCst) % 3 {
                            0 => {
                                // freed in the middle of its own streamed result
                                exec(hstmt, "SELECT i FROM range(50000) t(i)")?;
                                fetch_numbers(hstmt, 0, Some(100), 1)?;
                            }
                            1 => {
                                let value = fetch_single(hstmt, &format!("SELECT {t} + 40"))?;
                                ensure(value == t + 40, || format!("Fetched {value}"))?;
                            }
                            _ => {}
                        }
                        free_stmt(hstmt)?;
                    }
                    Ok(())
                })
            })
            .collect();
        threads.push(scope.spawn(move || {
            let _done = SetOnDrop(done);
            let hstmt = alloc_stmt(dbc)?;
            for _ in 0..3 {
                exec(hstmt, &format!("SELECT i FROM range({ROW_COUNT}) t(i)"))?;
                let fetched = fetch_numbers(hstmt, 0, None, 1)?;
                ensure(fetched == ROW_COUNT, || format!("Fetched {fetched} rows"))?;
                close_cursor(hstmt)?;
            }
            free_stmt(hstmt)
        }));
        join_all(threads);
    });
    assert!(statements.load(SeqCst) > 0);

    disconnect_from_database(env, dbc.get());
}

const LONG_ROW_COUNT: i64 = 400_000_000;
// large enough not to end before it is canceled, and bounded should the cancel not work
const LONG_QUERY: &str = "SELECT i FROM range(400000000) t(i)";

/// Runs `test` with two statements of a connection, which must be usable after.
fn with_two_statements(test: impl FnOnce(Handle, Handle)) {
    let (env, dbc) = connect(STREAM);
    let hstmt1 = alloc_stmt(dbc).unwrap();
    let hstmt2 = alloc_stmt(dbc).unwrap();
    test(Handle(hstmt1), Handle(hstmt2));

    close_cursor(hstmt1).unwrap();
    close_cursor(hstmt2).unwrap();
    assert_eq!(fetch_single(hstmt1, "SELECT 43"), Ok(43));
    assert_eq!(fetch_single(hstmt2, "SELECT 44"), Ok(44));
    exec(hstmt1, "SELECT i FROM range(10000) t(i)").unwrap();
    assert_eq!(fetch_numbers(hstmt1, 0, None, 1), Ok(10000));

    free_stmt(hstmt1).unwrap();
    free_stmt(hstmt2).unwrap();
    disconnect_from_database(env, dbc.get());
}

#[track_caller]
fn cancel(hstmt: Handle) {
    assert_eq!(unsafe { SQLCancel(hstmt.get()) }, SQL_SUCCESS);
}

#[test]
fn test_a_statement_is_canceled_while_it_fetches() {
    with_two_statements(|hstmt, _| {
        let fetching = AtomicBool::new(false);
        let (last_ret, rows_fetched) = thread::scope(|scope| {
            let fetch_thread = scope.spawn(|| {
                let executed = exec(hstmt.get(), LONG_QUERY);
                fetching.store(true, SeqCst);
                executed?;
                let mut rows_fetched = 0;
                loop {
                    let ret = unsafe { SQLFetch(hstmt.get()) };
                    if ret != SQL_SUCCESS {
                        return TestResult::Ok((ret, rows_fetched));
                    }
                    rows_fetched += 1;
                }
            });
            while !fetching.load(SeqCst) {
                thread::yield_now();
            }
            // the query is interrupted when the statement is reading a chunk of the stream, and ends with the next
            // chunk it reads otherwise
            thread::sleep(Duration::from_millis(20));
            cancel(hstmt);
            fetch_thread.join().unwrap().unwrap()
        });
        assert_eq!(last_ret, SQL_ERROR);
        assert!(rows_fetched < LONG_ROW_COUNT, "{rows_fetched}");
        assert_eq!(first_diagnostic(SQL_HANDLE_STMT, hstmt.get()).0, "HY008");
        // the error is reported again
        assert_eq!(unsafe { SQLFetch(hstmt.get()) }, SQL_ERROR);
    });
}

// Every result ends with the cancel or with its last row, whenever the cancel comes.
#[test]
fn test_a_statement_is_canceled_over_and_over_while_it_executes_and_fetches() {
    with_two_statements(|hstmt, _| {
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            let fetch_thread = scope.spawn(|| {
                let _done = SetOnDrop(&done);
                let hstmt = hstmt.get();
                for _ in 0..200 {
                    let mut ret = exec_ret(hstmt, "SELECT i FROM range(20000) t(i)");
                    let mut rows = 0;
                    if SQL_SUCCEEDED(ret) {
                        loop {
                            ret = unsafe { SQLFetch(hstmt) };
                            if ret != SQL_SUCCESS {
                                break;
                            }
                            let value = get_bigint(hstmt)?;
                            ensure(value == rows, || {
                                "The rows of a canceled result are out of order".to_owned()
                            })?;
                            rows += 1;
                        }
                    }
                    if ret == SQL_ERROR {
                        let (state, text) = first_diagnostic(SQL_HANDLE_STMT, hstmt);
                        ensure(state == "HY008" || text.contains("nterrupt"), || {
                            format!("Unexpected error of a canceled result: {state} {text}")
                        })?;
                    } else {
                        ensure(ret == SQL_NO_DATA && rows == 20000, || {
                            format!("A result ended after {rows} rows with {ret}")
                        })?;
                    }
                    close_cursor(hstmt)?;
                }
                Ok(())
            });
            while !done.load(SeqCst) {
                cancel(hstmt);
                thread::sleep(Duration::from_micros(200));
            }
            join_all([fetch_thread]);
        });
    });
}

#[test]
fn test_a_statement_is_canceled_while_it_reads_the_result_of_another_one_into_memory() {
    with_two_statements(|hstmt1, hstmt2| {
        exec(hstmt1.get(), LONG_QUERY).unwrap();
        fetch_numbers(hstmt1.get(), 0, Some(10), 1).unwrap();

        let done = AtomicBool::new(false);
        let ret = thread::scope(|scope| {
            let exec_thread = scope.spawn(|| {
                let _done = SetOnDrop(&done);
                // needs the connection: the rest of the streamed result is read into memory first
                exec_ret(hstmt2.get(), "SELECT 42")
            });
            // a cancel that comes before the statement is executed is not for it: repeated until it ends
            while !done.load(SeqCst) {
                cancel(hstmt2);
                thread::sleep(Duration::from_millis(1));
            }
            exec_thread.join().unwrap()
        });
        assert_eq!(ret, SQL_ERROR);
        assert_eq!(first_diagnostic(SQL_HANDLE_STMT, hstmt2.get()).0, "HY008");

        // the result that was read is the one of another statement: it is not ended by the cancel, its rows are fetched
        // in order, the ones that were read into memory and then the ones still streamed
        assert_eq!(
            fetch_numbers(hstmt1.get(), 10, Some(3_000_000), 1),
            Ok(3_000_000)
        );
    });
}

#[test]
fn test_the_statement_that_streams_is_canceled_while_another_one_reads_its_result_into_memory() {
    with_two_statements(|hstmt1, hstmt2| {
        exec(hstmt1.get(), LONG_QUERY).unwrap();
        fetch_numbers(hstmt1.get(), 0, Some(10), 1).unwrap();

        // the connection is free for the other statement once the result is abandoned
        let value = thread::scope(|scope| {
            let exec_thread = scope.spawn(|| fetch_single(hstmt2.get(), "SELECT 42"));
            thread::sleep(Duration::from_millis(20));
            cancel(hstmt1);
            exec_thread.join().unwrap()
        });
        assert_eq!(value, Ok(42));

        // the rows that were read before the cancel are fetched, the result ends with the error after them
        let mut expected = 10;
        let ret = loop {
            let ret = unsafe { SQLFetch(hstmt1.get()) };
            if ret != SQL_SUCCESS {
                break ret;
            }
            assert_eq!(get_bigint(hstmt1.get()), Ok(expected));
            expected += 1;
        };
        assert_eq!(ret, SQL_ERROR);
        assert!(expected < LONG_ROW_COUNT, "{expected}");
        assert_eq!(first_diagnostic(SQL_HANDLE_STMT, hstmt1.get()).0, "HY008");
    });
}

fn read_on_own_connection(conn_str: &str, manual_commit: bool, row_count: i64) -> TestResult<()> {
    let mut env: SQLHANDLE = null_mut();
    let mut dbc: SQLHANDLE = null_mut();
    unsafe {
        SQLAllocHandle(SQL_HANDLE_ENV, null_mut(), &mut env);
        SQLSetEnvAttr(
            env,
            SQL_ATTR_ODBC_VERSION,
            convert_to_sqlpointer(SQL_OV_ODBC3),
            0,
        );
        SQLAllocHandle(SQL_HANDLE_DBC, env, &mut dbc);
        let ret = SQLDriverConnect(
            dbc,
            null_mut(),
            convert_to_sqlchar(conn_str).as_mut_ptr(),
            SQL_NTS as SQLSMALLINT,
            null_mut(),
            0,
            null_mut(),
            SQL_DRIVER_COMPLETE,
        );
        check(ret, "SQLDriverConnect", SQL_HANDLE_DBC, dbc)?;
    }
    if manual_commit {
        check(
            set_autocommit(dbc, SQL_AUTOCOMMIT_OFF),
            "SQLSetConnectAttr",
            SQL_HANDLE_DBC,
            dbc,
        )?;
    }
    let reader = alloc_stmt(Handle(dbc))?;
    for iteration in 0..6 {
        exec(
            reader,
            &format!("SELECT i FROM streamed WHERE i < {row_count} ORDER BY i"),
        )?;
        let fetched = if iteration % 2 == 0 {
            fetch_numbers(reader, 0, None, 1)?
        } else {
            fetch_numbers_in_blocks(reader, 1000, 1)?
        };
        ensure(fetched == row_count, || {
            format!("The reader fetched {fetched} rows")
        })?;
        close_cursor(reader)?;
        if manual_commit {
            let ret = unsafe { SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_COMMIT) };
            check(ret, "SQLEndTran", SQL_HANDLE_DBC, dbc)?;
        }
    }
    free_stmt(reader)?;
    unsafe {
        check(SQLDisconnect(dbc), "SQLDisconnect", SQL_HANDLE_DBC, dbc)?;
        SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        SQLFreeHandle(SQL_HANDLE_ENV, env);
    }
    Ok(())
}

#[test]
fn test_streaming_on_connections_that_share_a_database() {
    const ROW_COUNT: i64 = 50000;
    let tmpdir = TempDirectory::new();
    let conn_str = format!(
        "Database={}/stream_shared.db;odbc_stream_results=true;",
        tmpdir.path
    );
    let (env, dbc) = connect(&conn_str);
    let hstmt = Handle(alloc_stmt(dbc).unwrap());
    exec_sql(
        hstmt.get(),
        &format!("CREATE TABLE streamed AS SELECT i FROM range({ROW_COUNT}) t(i)"),
    );

    let done = AtomicBool::new(false);
    let rows_written = AtomicI64::new(0);
    thread::scope(|scope| {
        let writer_thread = scope.spawn(|| {
            let mut next = ROW_COUNT;
            while !done.load(SeqCst) {
                exec(
                    hstmt.get(),
                    &format!("INSERT INTO streamed VALUES ({next})"),
                )?;
                next += 1;
                rows_written.fetch_add(1, SeqCst);
            }
            Ok(())
        });
        let _done = SetOnDrop(&done);
        let conn_str = &conn_str;
        let readers: Vec<_> = (0..4)
            .map(|r| scope.spawn(move || read_on_own_connection(conn_str, r % 2 == 1, ROW_COUNT)))
            .collect();
        join_all(readers);
        done.store(true, SeqCst);
        join_all([writer_thread]);
    });
    assert_eq!(
        fetch_single(hstmt.get(), "SELECT count(*) FROM streamed"),
        Ok(ROW_COUNT + rows_written.load(SeqCst))
    );

    free_stmt(hstmt.get()).unwrap();
    disconnect_from_database(env, dbc.get());
}
