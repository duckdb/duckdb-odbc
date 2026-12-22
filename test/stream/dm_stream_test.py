#!/usr/bin/env python3
"""Streaming and concurrency tests of the driver through the unixODBC Driver Manager.

The driver is used the way applications use it, through the Driver Manager, by two clients:

  scanner  DuckDB's ODBC extension (https://github.com/duckdb/odbc-scanner) loaded into the DuckDB Python package: its
           odbc_query() scans the result of a query with SQLFetch and SQLGetData for every row, on the threads of the
           DuckDB that runs it. One ODBC connection serves one scan at a time, the concurrency is between connections.
  ctypes   the ODBC API called from Python threads (see odbc_ctypes.py), for what the extension does not do: several
           statements of one connection used concurrently, and SQLCancel from another thread.

Example:

  python3 test/stream/dm_stream_test.py \\
      --driver build/release/libduckdb_odbc.dylib \\
      --extension ../odbc-scanner/build/release/odbc_scanner.duckdb_extension

The Python must have the 'duckdb' package of the version that the extension was built for. Without --extension, only
the ctypes tests run. The Driver Manager is configured in a temporary directory (ODBCSYSINI), the ODBC configuration
of the user and of the system is not changed. The driver is registered there once for every threading level of
unixODBC ('Threading' in odbcinst.ini: 0 serializes nothing, 1 the calls of a statement, 2 of a connection, 3 of an
environment), --threading selects the levels to test.
"""

import argparse
import faulthandler
import os
import shutil
import sys
import tempfile
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import odbc_ctypes  # noqa: E402

DRIVER_NAME = "DuckDB Stream Test T{level}"
# never ends when it is not streamed
ENDLESS_QUERY = "SELECT i FROM range(1000000000000) t(i)"


class TestFailure(Exception):
    pass


def check(condition, message):
    if not condition:
        raise TestFailure(message)


class Config:
    def __init__(self, args, workdir):
        self.scale = args.scale
        self.workdir = workdir
        self.database = os.path.join(workdir, "stream_test.duckdb")
        self.table_rows = int(2_000_000 * args.scale)

    def connection_string(self, level, stream, database=None):
        driver = DRIVER_NAME.format(level=level)
        stream_option = "true" if stream else "false"
        return f"Driver={{{driver}}};Database={database or self.database};odbc_stream_results={stream_option};"


def setup_driver_manager(driver_path, workdir):
    """Registers the driver in an odbcinst.ini of its own, once for every threading level."""
    with open(os.path.join(workdir, "odbcinst.ini"), "w") as ini:
        for level in range(4):
            ini.write(f"[{DRIVER_NAME.format(level=level)}]\n")
            ini.write(f"Driver = {driver_path}\n")
            ini.write(f"Threading = {level}\n\n")
    with open(os.path.join(workdir, "odbc.ini"), "w") as ini:
        ini.write("")
    os.environ["ODBCSYSINI"] = workdir
    os.environ["ODBCINSTINI"] = "odbcinst.ini"
    os.environ["ODBCINI"] = os.path.join(workdir, "odbc.ini")


def run_threads(functions):
    """Runs the functions on threads of their own, raises the first of their exceptions."""
    errors = []

    def wrap(function):
        def run():
            try:
                function()
            except BaseException as error:  # noqa: B902
                errors.append((error, traceback.format_exc()))

        return run

    threads = [threading.Thread(target=wrap(function)) for function in functions]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise TestFailure(f"{len(errors)} thread(s) failed, the first one:\n{errors[0][1]}")


# ----------------------------------------------------------------------------------------------------------------------
# Tests through DuckDB's ODBC extension
# ----------------------------------------------------------------------------------------------------------------------


class Scanner:
    """A DuckDB with the ODBC extension loaded, that connects to the driver through the Driver Manager."""

    def __init__(self, extension_path):
        import duckdb

        self.duckdb = duckdb
        self.db = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        self.db.execute(f"LOAD '{extension_path}'")

    def cursor(self):
        return self.db.cursor()

    def connect(self, connection_string):
        return self.db.execute("SELECT odbc_connect(?)", [connection_string]).fetchone()[0]

    def close(self, handle):
        self.db.execute(f"SELECT odbc_close({handle})")

    @staticmethod
    def remote(handle, sql, arguments=""):
        """The odbc_query() table function call that runs the SQL through the ODBC connection."""
        escaped = sql.replace("'", "''")
        return f"odbc_query({handle}, '{escaped}'{arguments})"

    def run(self, handle, sql, cursor=None):
        """Runs a statement through the ODBC connection, returns the rows of its result."""
        return (cursor or self.db).execute(f"SELECT * FROM {self.remote(handle, sql)}").fetchall()


def scanner_create_table(scanner, config):
    handle = scanner.connect(config.connection_string(0, True))
    try:
        scanner.run(handle, "DROP TABLE IF EXISTS generated")
        scanner.run(
            handle,
            "CREATE TABLE generated AS SELECT i AS id, (i * 2654435761) % 1000000007 AS a, 'row_' || i AS s "
            f"FROM range({config.table_rows}) r(i)",
        )
    finally:
        scanner.close(handle)


def expected_table_aggregates(config):
    rows = config.table_rows
    return rows, rows * (rows - 1) // 2, sum(len(f"row_{i}") for i in (0, rows - 1))


def scan_table_aggregates(scanner, handle, config, cursor=None):
    """Scans the generated table through ODBC, returns what identifies its rows."""
    remote = scanner.remote(handle, f"SELECT id, a, s FROM generated WHERE id < {config.table_rows} ORDER BY id")
    count, id_sum, first, last, ordered = (
        (cursor or scanner.db)
        .execute(
            "SELECT count(*), sum(id)::BIGINT, first(s), last(s), "
            "count(*) FILTER (WHERE id = row_number - 1) "
            f"FROM (SELECT *, row_number() OVER () AS row_number FROM {remote})"
        )
        .fetchone()
    )
    return count, id_sum, len(first) + len(last), ordered


def scanner_test_full_scan(scanner, config, level, stream):
    """A table is scanned to its end, its rows arrive complete and in order."""
    handle = scanner.connect(config.connection_string(level, stream))
    try:
        count, id_sum, lengths, ordered = scan_table_aggregates(scanner, handle, config)
        check((count, id_sum, lengths) == expected_table_aggregates(config), f"Unexpected rows: {count} {id_sum}")
        check(ordered == count, f"Only {ordered} of {count} rows are in order")
    finally:
        scanner.close(handle)


def scanner_test_head_of_endless_result(scanner, config, level, stream):
    """The scan of a result that never ends is abandoned after its first rows: only streaming can do it."""
    if not stream:
        return "skipped: needs streaming"
    handle = scanner.connect(config.connection_string(level, stream))
    try:
        for _ in range(3):
            start = time.monotonic()
            rows = scanner.db.execute(f"SELECT i FROM {scanner.remote(handle, ENDLESS_QUERY)} LIMIT 5000").fetchall()
            elapsed = time.monotonic() - start
            check([row[0] for row in rows] == list(range(5000)), "Unexpected head of the result")
            check(elapsed < 20, f"The head of the result took {elapsed:.1f} s")
            # the cursor was closed in the middle of the result: the connection runs the next statement
            check(scanner.run(handle, "SELECT 42") == [(42,)], "The connection is not usable after")
    finally:
        scanner.close(handle)


def scanner_test_error_in_the_tail(scanner, config, level, stream):
    """An error far into the result is reported by the scan, the connection is usable after."""
    handle = scanner.connect(config.connection_string(level, stream))
    try:
        query = "SELECT CASE WHEN i < 10000000 THEN i ELSE error('end of stream') END FROM range(20000000) t(i)"
        try:
            scanner.db.execute(f"SELECT count(*) FROM {scanner.remote(handle, query)}").fetchall()
            raise TestFailure("The error of the query was not reported")
        except scanner.duckdb.Error as error:
            check("end of stream" in str(error), f"Unexpected error: {error}")
        check(scanner.run(handle, "SELECT 42") == [(42,)], "The connection is not usable after")
    finally:
        scanner.close(handle)


def scanner_test_prepared_parameters(scanner, config, level, stream):
    """A statement with parameters (SQLPrepare, SQLBindParameter, SQLExecute) is streamed as well."""
    handle = scanner.connect(config.connection_string(level, stream))
    try:
        rows = int(300_000 * config.scale)
        for factor in (2, 3):
            # the columns of the result must be known when the statement is prepared: not a parameter of range()
            remote = scanner.remote(
                handle,
                f"SELECT (i * ?::BIGINT)::BIGINT AS v FROM range({rows * 2}) t(i) WHERE i < ?::BIGINT",
                f", params=row({factor}, {rows})",
            )
            count, total = scanner.db.execute(f"SELECT count(*), sum(v)::BIGINT FROM {remote}").fetchone()
            check(count == rows and total == factor * rows * (rows - 1) // 2, f"Unexpected rows: {count} {total}")
    finally:
        scanner.close(handle)


def scanner_test_transactions(scanner, config, level, stream):
    """Results are scanned in manual-commit mode, in the transaction of what the connection wrote before."""
    handle = scanner.connect(config.connection_string(level, stream))
    other = scanner.connect(config.connection_string(level, stream))
    rows = int(200_000 * config.scale)
    try:
        scanner.run(handle, "DROP TABLE IF EXISTS in_transaction")
        scanner.run(handle, "CREATE TABLE in_transaction (i BIGINT)")
        scanner.db.execute(f"SELECT odbc_begin_transaction({handle})")
        scanner.run(handle, f"INSERT INTO in_transaction SELECT i FROM range({rows}) t(i)")
        count_query = "SELECT count(*) FROM {}"
        remote = scanner.remote(handle, "SELECT i FROM in_transaction")
        check(scanner.db.execute(count_query.format(remote)).fetchone()[0] == rows, "The rows are not read back")
        # abandoned in the middle of the result, the transaction goes on
        scanner.db.execute(f"SELECT i FROM {remote} LIMIT 10").fetchall()
        check(scanner.run(other, "SELECT count(*) FROM in_transaction") == [(0,)], "The rows are seen uncommitted")
        scanner.db.execute(f"SELECT odbc_rollback({handle})")
        check(scanner.db.execute(count_query.format(remote)).fetchone()[0] == 0, "The rows were not rolled back")
        scanner.run(handle, f"INSERT INTO in_transaction SELECT i FROM range({rows}) t(i)")
        scanner.db.execute(f"SELECT i FROM {remote} LIMIT 10").fetchall()
        scanner.db.execute(f"SELECT odbc_commit({handle})")
        check(scanner.run(other, "SELECT count(*) FROM in_transaction") == [(rows,)], "The rows were not committed")
    finally:
        scanner.close(handle)
        scanner.close(other)


def scanner_test_two_connections_in_one_query(scanner, config, level, stream):
    """Two ODBC connections are scanned by one query of the DuckDB that runs the extension."""
    first = scanner.connect(config.connection_string(level, stream))
    second = scanner.connect(config.connection_string(level, stream))
    try:
        rows = int(500_000 * config.scale)
        query = f"SELECT i FROM range({rows}) t(i)"
        count, total = scanner.db.execute(
            "SELECT count(*), sum(i)::BIGINT FROM ("
            f"SELECT i FROM {scanner.remote(first, query)} UNION ALL SELECT i FROM {scanner.remote(second, query)})"
        ).fetchone()
        check(count == 2 * rows and total == rows * (rows - 1), f"Unexpected rows: {count} {total}")
    finally:
        scanner.close(first)
        scanner.close(second)


def scanner_test_concurrent_connections(scanner, config, level, stream):
    """Connections to one database file scan it concurrently, while another one writes to it."""
    reader_count = 4
    iterations = 3
    handles = [scanner.connect(config.connection_string(level, stream)) for _ in range(reader_count)]
    writer = scanner.connect(config.connection_string(level, stream))
    expected = expected_table_aggregates(config)
    done = threading.Event()
    written = [0]

    def reader(handle):
        cursor = scanner.cursor()
        for iteration in range(iterations):
            if iteration % 2 == 0:
                count, id_sum, lengths, ordered = scan_table_aggregates(scanner, handle, config, cursor)
                check((count, id_sum, lengths) == expected, f"Unexpected rows: {count} {id_sum}")
                check(ordered == count, f"Only {ordered} of {count} rows are in order")
            else:
                # abandoned in the middle of the result
                remote = scanner.remote(handle, "SELECT id FROM generated ORDER BY id")
                rows = cursor.execute(f"SELECT id FROM {remote} LIMIT 3000").fetchall()
                check([row[0] for row in rows] == list(range(3000)), "Unexpected head of the result")

    def write():
        cursor = scanner.cursor()
        next_id = config.table_rows
        while not done.is_set():
            scanner.run(writer, f"INSERT INTO generated VALUES ({next_id}, 0, 'written')", cursor)
            next_id += 1
            written[0] += 1

    writer_thread = threading.Thread(target=write)
    writer_thread.start()
    try:
        run_threads([lambda handle=handle: reader(handle) for handle in handles])
    finally:
        done.set()
        writer_thread.join()
    try:
        check(written[0] > 0, "Nothing was written")
        count = scanner.run(writer, "SELECT count(*) FROM generated")[0][0]
        check(count == config.table_rows + written[0], f"{count} rows after {written[0]} were written")
        scanner.run(writer, f"DELETE FROM generated WHERE id >= {config.table_rows}")
    finally:
        for handle in handles + [writer]:
            scanner.close(handle)


def is_cancel_error(text):
    """Whether the error is the one of a canceled statement.

    It is the driver's (SQLSTATE HY008, or DuckDB's interrupt) when the statement fetches from the driver after the
    cancel. unixODBC takes the cursor of a statement for closed once SQLCancel succeeded on it, the next fetch is its
    own 'Function sequence error' (HY010) then: the driver is not called, the query ends when the cursor is closed.
    """
    return "HY008" in text or "nterrupt" in text or "anceled" in text or "HY010" in text


def scanner_test_cancel(scanner, config, level, stream):
    """odbc_cancel_query() (SQLCancel from another thread) and an interrupt of the scanning query end the scan."""
    if not stream:
        return "skipped: the query never ends when it is not streamed"
    handle = scanner.connect(config.connection_string(level, stream))
    try:
        for how in ("odbc_cancel_query", "interrupt"):
            cursor = scanner.cursor()
            outcome = {}

            def scan(cursor=cursor, outcome=outcome):
                try:
                    cursor.execute(f"SELECT count(*) FROM {scanner.remote(handle, ENDLESS_QUERY)}").fetchall()
                    outcome["error"] = None
                except scanner.duckdb.Error as error:
                    outcome["error"] = str(error)

            thread = threading.Thread(target=scan)
            thread.start()
            time.sleep(0.5)
            deadline = time.monotonic() + 60
            while thread.is_alive() and time.monotonic() < deadline:
                if how == "odbc_cancel_query":
                    # false until the scan has started
                    scanner.db.execute(f"SELECT odbc_cancel_query({handle})").fetchall()
                else:
                    cursor.interrupt()
                thread.join(0.05)
            check(not thread.is_alive(), f"The scan did not end after {how}")
            check(outcome["error"] is not None, f"The scan ended without an error after {how}")
            check(is_cancel_error(outcome["error"]), f"Unexpected error after {how}: {outcome['error']}")
            # the connection runs the next statement
            check(scanner.run(handle, "SELECT 42") == [(42,)], f"The connection is not usable after {how}")
    finally:
        scanner.close(handle)


SCANNER_TESTS = [
    scanner_test_full_scan,
    scanner_test_head_of_endless_result,
    scanner_test_error_in_the_tail,
    scanner_test_prepared_parameters,
    scanner_test_transactions,
    scanner_test_two_connections_in_one_query,
    scanner_test_concurrent_connections,
    scanner_test_cancel,
]

# ----------------------------------------------------------------------------------------------------------------------
# Tests through the ODBC API of the Driver Manager
# ----------------------------------------------------------------------------------------------------------------------


def fetch_numbers(statement, first, last, factor=1):
    """Fetches the rows of the numbers first * factor ... up to last, or to the end of the result when it is None."""
    expected = first
    while last is None or expected < last:
        value = statement.fetch_row_bigint()
        if value is None:
            check(last is None, f"The result ended at the row {expected}")
            break
        check(value == expected * factor, f"The row {expected} has the value {value}")
        expected += 1
    return expected


def ctypes_test_statements_of_one_connection(odbc, config, level, stream):
    """The statements of one connection are executed and fetched on threads of their own."""
    connection = odbc.connect(config.connection_string(level, stream, ":memory:"))
    rows = int(20_000 * config.scale) + 3000
    iterations = 6

    def worker(index):
        statement = connection.statement()
        factor = index + 1
        for iteration in range(iterations):
            statement.execute(f"SELECT i * {factor} FROM range({rows}) t(i)")
            if (iteration + index) % 3 == 2:
                # the cursor is closed in the middle of the result
                fetch_numbers(statement, 0, rows // 3, factor)
            else:
                check(fetch_numbers(statement, 0, None, factor) == rows, "The result is incomplete")
            statement.close_cursor()
        statement.free()

    try:
        run_threads([lambda index=index: worker(index) for index in range(4)])
    finally:
        connection.close()


def ctypes_test_writers_and_transactions(odbc, config, level, stream):
    """A table is streamed while other threads write to it and end transactions through the same connection."""
    connection = odbc.connect(config.connection_string(level, stream, ":memory:"))
    rows = int(50_000 * config.scale) + 3000
    connection.execute(f"CREATE TABLE streamed AS SELECT i FROM range({rows}) t(i)")
    connection.set_autocommit(False)
    done = threading.Event()
    counters = {"written": 0, "transactions": 0}

    def reader():
        statement = connection.statement()
        try:
            for _ in range(4):
                statement.execute(f"SELECT i FROM streamed WHERE i < {rows} ORDER BY i")
                check(fetch_numbers(statement, 0, None) == rows, "The result is incomplete")
                statement.close_cursor()
        finally:
            statement.free()
            done.set()

    def writer():
        statement = connection.statement()
        next_value = rows
        while not done.is_set():
            statement.execute(f"INSERT INTO streamed VALUES ({next_value})")
            next_value += 1
            counters["written"] += 1
            # At the threading levels 2 and 3 the Driver Manager serializes the calls of the connection with a mutex
            # that is not fair: without a pause, the reader that takes it for every row hardly ever gets it
            time.sleep(0.0005)
        statement.free()

    def transactions():
        while not done.is_set():
            connection.end_transaction(commit=True)
            counters["transactions"] += 1
            time.sleep(0.001)

    try:
        run_threads([reader, writer, transactions])
        connection.end_transaction(commit=True)
        check(counters["written"] > 0 and counters["transactions"] > 0, "The writers did not run")
        count = connection.query_value("SELECT count(*) FROM streamed")
        check(count == rows + counters["written"], f"{count} rows after {counters['written']} were written")
    finally:
        connection.close()


def ctypes_test_cancel(odbc, config, level, stream):
    """SQLCancel from another thread ends the fetch of a streamed result, and nothing else."""
    if not stream:
        return "skipped: needs streaming"
    connection = odbc.connect(config.connection_string(level, stream, ":memory:"))
    try:
        streaming = connection.statement()
        other = connection.statement()
        outcome = {}

        def fetch():
            try:
                streaming.execute(ENDLESS_QUERY)
                outcome["started"] = True
                while streaming.fetch():
                    pass
                outcome["error"] = None
            except odbc_ctypes.OdbcError as error:
                outcome["error"] = error

        thread = threading.Thread(target=fetch)
        thread.start()
        deadline = time.monotonic() + 60
        while "started" not in outcome and thread.is_alive():
            time.sleep(0.001)
        # the cancel of a statement that is not running does nothing
        for _ in range(100):
            other.cancel()
        time.sleep(0.05)
        check(thread.is_alive(), "The fetch ended after the cancel of another statement")
        while thread.is_alive() and time.monotonic() < deadline:
            streaming.cancel()
            thread.join(0.001)
        check(not thread.is_alive(), "The fetch did not end after SQLCancel")
        check(outcome["error"] is not None, "The result ended without an error")
        check(is_cancel_error(str(outcome["error"])), f"Unexpected error: {outcome['error']}")
        # The canceled result is not read into memory for the next statement of the connection, also when the Driver
        # Manager did not let the statement fetch, or close its cursor, after the cancel
        start = time.monotonic()
        check(connection.query_value("SELECT 42") == 42, "The connection is not usable after")
        check(time.monotonic() - start < 20, "The canceled result was read into memory")
        # both statements are usable after
        streaming.execute("SELECT i FROM range(5000) t(i)")
        check(fetch_numbers(streaming, 0, None) == 5000, "The statement is not usable after")
        other.execute("SELECT i FROM range(5000) t(i)")
        check(fetch_numbers(other, 0, None) == 5000, "The other statement is not usable after")
    finally:
        connection.close()


def ctypes_test_connections_of_one_database(odbc, config, level, stream):
    """Connections to one database file, each on a thread of its own, stream concurrently."""
    database = os.path.join(config.workdir, f"ctypes_shared_{level}_{int(stream)}.duckdb")
    rows = int(40_000 * config.scale) + 3000
    setup = odbc.connect(config.connection_string(level, stream, database))
    setup.execute(f"CREATE OR REPLACE TABLE streamed AS SELECT i FROM range({rows}) t(i)")

    def worker(index):
        connection = odbc.connect(config.connection_string(level, stream, database))
        try:
            if index % 2:
                connection.set_autocommit(False)
            statement = connection.statement()
            for _ in range(4):
                statement.execute("SELECT i FROM streamed ORDER BY i")
                check(fetch_numbers(statement, 0, None) == rows, "The result is incomplete")
                statement.close_cursor()
                if index % 2:
                    connection.end_transaction(commit=True)
            statement.free()
        finally:
            connection.close()

    try:
        run_threads([lambda index=index: worker(index) for index in range(4)])
    finally:
        setup.close()


CTYPES_TESTS = [
    ctypes_test_statements_of_one_connection,
    ctypes_test_writers_and_transactions,
    ctypes_test_cancel,
    ctypes_test_connections_of_one_database,
]

# ----------------------------------------------------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--driver", required=True, help="path of the driver library (libduckdb_odbc)")
    parser.add_argument(
        "--extension",
        default=os.environ.get("ODBC_SCANNER_EXTENSION"),
        help="path of odbc_scanner.duckdb_extension (default: $ODBC_SCANNER_EXTENSION)",
    )
    parser.add_argument("--driver-manager", help="path of the unixODBC library, for the ctypes tests")
    parser.add_argument("--threading", default="0,1,2,3", help="unixODBC threading levels to test (default: all)")
    parser.add_argument(
        "--stream-results",
        choices=["both", "true", "false"],
        default="both",
        help="values of the 'odbc_stream_results' option to test",
    )
    parser.add_argument("--scale", type=float, default=1.0, help="factor of the number of rows")
    parser.add_argument("--filter", help="run only the tests whose name contains this")
    parser.add_argument("--timeout", type=int, default=1800, help="seconds after which the run is aborted")
    args = parser.parse_args()

    driver_path = os.path.abspath(args.driver)
    if not os.path.exists(driver_path):
        parser.error(f"the driver library '{driver_path}' does not exist")
    levels = [int(level) for level in args.threading.split(",")]
    stream_modes = {"both": [True, False], "true": [True], "false": [False]}[args.stream_results]

    # a hang, e.g. a deadlock between the threads, fails the run with the stacks of the threads
    faulthandler.dump_traceback_later(args.timeout, exit=True)

    workdir = tempfile.mkdtemp(prefix="odbc_stream_dm_")
    failed = []
    passed = 0
    try:
        # before the Driver Manager is loaded
        setup_driver_manager(driver_path, workdir)
        config = Config(args, workdir)

        suites = []
        if args.extension:
            scanner = Scanner(os.path.abspath(args.extension))
            print(f"DuckDB {scanner.duckdb.__version__} with {args.extension}", flush=True)
            scanner_create_table(scanner, config)
            suites.append(("scanner", scanner, SCANNER_TESTS))
        else:
            print("No ODBC extension given (--extension): the scanner tests are skipped", flush=True)
        odbc = odbc_ctypes.Odbc(args.driver_manager or odbc_ctypes.find_driver_manager())
        print(f"Driver Manager {odbc.library_path}, driver {driver_path}", flush=True)
        suites.append(("ctypes", odbc, CTYPES_TESTS))

        for suite, client, tests in suites:
            for test in tests:
                name = test.__name__.split("_test_", 1)[1]
                if args.filter and args.filter not in f"{suite}_{name}":
                    continue
                for level in levels:
                    for stream in stream_modes:
                        label = f"{suite}: {name} [threading={level}, stream={'true' if stream else 'false'}]"
                        start = time.monotonic()
                        try:
                            note = test(client, config, level, stream)
                            elapsed = time.monotonic() - start
                            print(f"PASS {label} ({note or f'{elapsed:.1f} s'})", flush=True)
                            passed += 1
                        except Exception:  # noqa: B902
                            print(f"FAIL {label}\n{traceback.format_exc()}", flush=True)
                            failed.append(label)
    finally:
        faulthandler.cancel_dump_traceback_later()
        shutil.rmtree(workdir, ignore_errors=True)

    print(f"\n{passed} passed, {len(failed)} failed")
    for label in failed:
        print(f"  FAILED {label}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
