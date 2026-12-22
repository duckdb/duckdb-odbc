#!/usr/bin/env python3
"""Compares the time and the memory that fetching query results takes with and without results streaming.

Every scenario runs in a process of its own, that loads the driver library directly (no Driver Manager), so that the
peak memory of the process is the one of the scenario. The variants are:

  baseline  the library given by --baseline, e.g. a build of the branch without the streaming change
  stream    the library given by --driver, with 'odbc_stream_results=true'
  nostream  the library given by --driver, with 'odbc_stream_results=false'

Example:

  python3 test/stream/bench_stream.py \\
      --baseline build/baseline/libduckdb_odbc.dylib --driver build/release/libduckdb_odbc.dylib

The data is generated: by the queries themselves with range(), and as a table in a database file that is created in
a temporary directory (see --workdir). --scale changes the number of rows of every scenario.
"""

import argparse
import ctypes
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import odbc_ctypes  # noqa: E402
from odbc_ctypes import SQLLEN, SQLULEN  # noqa: E402

ARRAY_SIZE = 1000
TABLE_ROWS = 20_000_000


def fetch_blocks(statement, columns, max_rows=None, ordered_from=None):
    """Fetches the result in rowsets bound to buffers, returns the number of rows.

    columns: 'bigint', or the size of a character buffer. With ordered_from, the first column is checked to be the
    sequence of numbers that starts there.
    """
    rows_fetched = SQLULEN()
    statement.set_row_array_size(ARRAY_SIZE, rows_fetched)
    buffers = []
    for index, column in enumerate(columns, 1):
        indicators = (SQLLEN * ARRAY_SIZE)()
        if column == "bigint":
            values = (ctypes.c_int64 * ARRAY_SIZE)()
            statement.bind_bigint(index, values, indicators)
        else:
            values = ctypes.create_string_buffer(column * ARRAY_SIZE)
            statement.bind_char(index, values, column, indicators)
        buffers.append((values, indicators))
    first_column = buffers[0][0]
    total = 0
    while statement.fetch():
        count = rows_fetched.value
        if ordered_from is not None:
            expected = ordered_from + total
            if first_column[0] != expected or first_column[count - 1] != expected + count - 1:
                raise RuntimeError(f"Unexpected rows at {total}: {first_column[0]}..{first_column[count - 1]}")
        total += count
        if max_rows is not None and total >= max_rows:
            break
    return total


def scenario_ints_full(connection, scale):
    rows = int(50_000_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute(f"SELECT i, i * 2 AS j, i % 1000 AS k FROM range({rows}) t(i)")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", "bigint"], ordered_from=0)
    assert fetched == rows, fetched
    return executed - start, fetched


def scenario_strings_full(connection, scale):
    rows = int(10_000_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute(f"SELECT i, 'value_' || i AS s, repeat('x', 40) AS p FROM range({rows}) t(i)")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", 32, 64], ordered_from=0)
    assert fetched == rows, fetched
    return executed - start, fetched


def scenario_head_only(connection, scale):
    rows = int(50_000_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute(f"SELECT i, i * 2 AS j, i % 1000 AS k FROM range({rows}) t(i)")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", "bigint"], max_rows=10_000, ordered_from=0)
    statement.close_cursor()
    return executed - start, fetched


def scenario_table_scan(connection, scale):
    rows = int(TABLE_ROWS * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute("SELECT id, a, s, p FROM generated")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", 32, 32], ordered_from=0)
    assert fetched == rows, fetched
    return executed - start, fetched


def scenario_table_sorted(connection, scale):
    rows = int(TABLE_ROWS * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute("SELECT id, a, s FROM generated ORDER BY a, id")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", 32])
    assert fetched == rows, fetched
    return executed - start, fetched


def scenario_table_aggregate(connection, scale):
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute("SELECT a % 2000000 AS g, count(*)::BIGINT AS c, max(id) AS m FROM generated GROUP BY g")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", "bigint"])
    assert fetched > 0
    return executed - start, fetched


def scenario_interleaved(connection, scale):
    # another statement runs on the connection in the middle of the result: with streaming, the rest of the result is
    # read into memory then
    rows = int(20_000_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute(f"SELECT i, i * 2 AS j, i % 1000 AS k FROM range({rows}) t(i)")
    executed = time.perf_counter()
    fetched = fetch_blocks(statement, ["bigint", "bigint", "bigint"], max_rows=10_000, ordered_from=0)
    assert connection.query_value("SELECT 42") == 42
    fetched += fetch_blocks(statement, ["bigint", "bigint", "bigint"], ordered_from=fetched)
    assert fetched == rows, fetched
    return executed - start, fetched


def scenario_small_queries(connection, scale):
    # results of a single row: read in full when executed, with and without streaming
    count = int(50_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    for i in range(count):
        statement.execute(f"SELECT {i} + 1")
        assert statement.fetch_row_bigint() == i + 1
        statement.close_cursor()
    return 0.0, count


def scenario_medium_queries(connection, scale):
    # results of a few chunks, each streamed and fetched to its end
    count = int(2_000 * scale)
    statement = connection.statement()
    total = 0
    for _ in range(count):
        statement.execute("SELECT i FROM range(10000) t(i)")
        total += fetch_blocks(statement, ["bigint"], ordered_from=0)
        statement.close_cursor()
    assert total == count * 10000, total
    return 0.0, total


def scenario_row_by_row(connection, scale):
    # SQLFetch and SQLGetData for every row, as many applications do
    rows = int(2_000_000 * scale)
    statement = connection.statement()
    start = time.perf_counter()
    statement.execute(f"SELECT i FROM range({rows}) t(i)")
    executed = time.perf_counter()
    fetched = 0
    while True:
        value = statement.fetch_row_bigint()
        if value is None:
            break
        assert value == fetched
        fetched += 1
    assert fetched == rows, fetched
    return executed - start, fetched


SCENARIOS = {
    "ints_full": (scenario_ints_full, False, "50M rows x 3 BIGINT from range(), fetched to the end"),
    "strings_full": (scenario_strings_full, False, "10M rows x (BIGINT, 2 VARCHAR) from range(), fetched to the end"),
    "head_only": (scenario_head_only, False, "first 10K rows of 50M, then the cursor is closed"),
    "table_scan": (scenario_table_scan, True, "20M rows x 4 columns of a table in a file, fetched to the end"),
    "table_sorted": (scenario_table_sorted, True, "the same table, ORDER BY (blocking operator)"),
    "table_aggregate": (scenario_table_aggregate, True, "GROUP BY over the table, 2M groups"),
    "interleaved": (scenario_interleaved, False, "20M rows, another statement runs in the middle of the result"),
    "small_queries": (scenario_small_queries, False, "50K single-row queries"),
    "medium_queries": (scenario_medium_queries, False, "2K queries of 10K rows each"),
    "row_by_row": (scenario_row_by_row, False, "2M rows with SQLFetch + SQLGetData per row"),
}


def create_table(connection, scale):
    rows = int(TABLE_ROWS * scale)
    connection.execute(
        "CREATE TABLE generated AS SELECT i AS id, (i * 2654435761) % 1000000007 AS a, 'row_' || i AS s, "
        f"repeat(chr(97 + (i % 26)::INTEGER), 20) AS p FROM range({rows}) r(i)"
    )
    connection.execute("CHECKPOINT")


def run_worker(args):
    odbc = odbc_ctypes.Odbc(args.library)
    database = args.database if args.database else ":memory:"
    connection = odbc.connect(f"Database={database};{args.options}")
    result = {}
    if args.scenario == "create_table":
        create_table(connection, args.scale)
    else:
        function = SCENARIOS[args.scenario][0]
        rss_before = odbc_ctypes.peak_rss_bytes()
        start = time.perf_counter()
        execute_seconds, rows = function(connection, args.scale)
        total_seconds = time.perf_counter() - start
        rss_after = odbc_ctypes.peak_rss_bytes()
        result = {
            "execute_seconds": execute_seconds,
            "total_seconds": total_seconds,
            "rows": rows,
            "peak_rss": rss_after,
            "rss_before": rss_before,
        }
    connection.close()
    print(json.dumps(result))


def spawn_worker(library, options, scenario, scale, database):
    command = [
        sys.executable,
        os.path.abspath(__file__),
        "--worker",
        "--library",
        library,
        "--options",
        options,
        "--scenario",
        scenario,
        "--scale",
        str(scale),
    ]
    if database:
        command += ["--database", database]
    completed = subprocess.run(command, capture_output=True, text=True)
    if completed.returncode != 0:
        raise RuntimeError(f"{scenario} failed with {library} ({options}):\n{completed.stdout}\n{completed.stderr}")
    return json.loads(completed.stdout.strip().splitlines()[-1])


def format_bytes(count):
    return f"{count / (1024 * 1024):,.0f} MB"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--driver", help="driver library with the streaming change")
    parser.add_argument("--baseline", help="driver library without the streaming change")
    parser.add_argument("--scale", type=float, default=1.0, help="factor of the number of rows (default 1.0)")
    parser.add_argument("--repeat", type=int, default=3, help="runs of every scenario, the median is reported")
    parser.add_argument("--scenarios", help="comma-separated names (default: all): " + ", ".join(SCENARIOS))
    parser.add_argument("--workdir", help="directory of the generated database file (default: a temporary one)")
    parser.add_argument("--json", help="file to write the measurements to")
    # a single scenario, in a process of its own
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--library", help=argparse.SUPPRESS)
    parser.add_argument("--options", default="", help=argparse.SUPPRESS)
    parser.add_argument("--scenario", help=argparse.SUPPRESS)
    parser.add_argument("--database", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.worker:
        run_worker(args)
        return 0
    if not args.driver:
        parser.error("--driver is required")

    variants = []
    if args.baseline:
        variants.append(("baseline", os.path.abspath(args.baseline), ""))
    variants.append(("stream", os.path.abspath(args.driver), "odbc_stream_results=true;"))
    variants.append(("nostream", os.path.abspath(args.driver), "odbc_stream_results=false;"))

    names = args.scenarios.split(",") if args.scenarios else list(SCENARIOS)
    for name in names:
        if name not in SCENARIOS:
            parser.error(f"unknown scenario '{name}'")

    workdir = args.workdir or tempfile.mkdtemp(prefix="odbc_stream_bench_")
    os.makedirs(workdir, exist_ok=True)
    database = os.path.join(workdir, "bench.duckdb")
    measurements = []
    try:
        if any(SCENARIOS[name][1] for name in names) and not os.path.exists(database):
            print(f"Generating {int(TABLE_ROWS * args.scale):,} rows into {database} ...", flush=True)
            spawn_worker(os.path.abspath(args.driver), "", "create_table", args.scale, database)

        for name in names:
            _, needs_table, description = SCENARIOS[name]
            print(f"\n{name}: {description}", flush=True)
            for variant, library, options in variants:
                runs = [
                    spawn_worker(library, options, name, args.scale, database if needs_table else None)
                    for _ in range(args.repeat)
                ]
                measurement = {
                    "scenario": name,
                    "variant": variant,
                    "rows": runs[0]["rows"],
                    "execute_seconds": statistics.median(run["execute_seconds"] for run in runs),
                    "total_seconds": statistics.median(run["total_seconds"] for run in runs),
                    "peak_rss": statistics.median(run["peak_rss"] for run in runs),
                    "result_rss": statistics.median(run["peak_rss"] - run["rss_before"] for run in runs),
                }
                measurements.append(measurement)
                print(
                    f"  {variant:9s} execute {measurement['execute_seconds']:8.3f} s   "
                    f"total {measurement['total_seconds']:8.3f} s   "
                    f"peak RSS {format_bytes(measurement['peak_rss']):>10s}   "
                    f"(+{format_bytes(measurement['result_rss'])} while fetching)",
                    flush=True,
                )
    finally:
        if not args.workdir:
            shutil.rmtree(workdir, ignore_errors=True)

    print("\n| scenario | rows | variant | execute, s | total, s | peak RSS | RSS growth |")
    print("|---|---:|---|---:|---:|---:|---:|")
    for measurement in measurements:
        print(
            f"| {measurement['scenario']} | {measurement['rows']:,} | {measurement['variant']} | "
            f"{measurement['execute_seconds']:.3f} | {measurement['total_seconds']:.3f} | "
            f"{format_bytes(measurement['peak_rss'])} | {format_bytes(measurement['result_rss'])} |"
        )
    if args.json:
        with open(args.json, "w") as output:
            json.dump(measurements, output, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
