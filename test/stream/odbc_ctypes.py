"""Minimal ctypes binding of the ODBC API, used by the streaming benchmark and by the Driver Manager tests.

It loads either the driver library itself (no Driver Manager) or the Driver Manager library (libodbc), both export the
same functions. ctypes releases the GIL for the duration of every call, so the threads of a test run inside the driver
concurrently.
"""

import ctypes
import ctypes.util
import os
import sys

SQL_SUCCESS = 0
SQL_SUCCESS_WITH_INFO = 1
SQL_ERROR = -1
SQL_INVALID_HANDLE = -2
SQL_NO_DATA = 100

SQL_HANDLE_ENV = 1
SQL_HANDLE_DBC = 2
SQL_HANDLE_STMT = 3

SQL_ATTR_ODBC_VERSION = 200
SQL_OV_ODBC3 = 3
SQL_NTS = -3
SQL_DRIVER_NOPROMPT = 0

SQL_C_CHAR = 1
SQL_C_SBIGINT = -25
SQL_NULL_DATA = -1

SQL_ATTR_ROW_ARRAY_SIZE = 27
SQL_ATTR_ROWS_FETCHED_PTR = 26
SQL_ATTR_CURSOR_TYPE = 6
SQL_CURSOR_STATIC = 3

SQL_CLOSE = 0
SQL_UNBIND = 2

SQL_ATTR_AUTOCOMMIT = 102
SQL_AUTOCOMMIT_OFF = 0
SQL_AUTOCOMMIT_ON = 1
SQL_COMMIT = 0
SQL_ROLLBACK = 1

SQLLEN = ctypes.c_ssize_t
SQLULEN = ctypes.c_size_t
SQLHANDLE = ctypes.c_void_p
SQLSMALLINT = ctypes.c_short
SQLUSMALLINT = ctypes.c_ushort
SQLINTEGER = ctypes.c_int
SQLRETURN = ctypes.c_short


class OdbcError(Exception):
    def __init__(self, function, ret, state="", message=""):
        super().__init__(f"{function} returned {ret}: [{state}] {message}")
        self.function = function
        self.ret = ret
        self.state = state
        self.message = message


def find_driver_manager():
    """The path of the unixODBC Driver Manager library."""
    candidates = [
        os.environ.get("ODBC_DRIVER_MANAGER"),
        "/opt/homebrew/lib/libodbc.2.dylib",
        "/usr/local/lib/libodbc.2.dylib",
        ctypes.util.find_library("odbc"),
        "libodbc.so.2",
    ]
    for candidate in candidates:
        if not candidate:
            continue
        if os.path.isabs(candidate) and not os.path.exists(candidate):
            continue
        return candidate
    raise RuntimeError("The unixODBC Driver Manager library was not found, set ODBC_DRIVER_MANAGER to its path")


class Odbc:
    """The ODBC functions of a driver library or of a Driver Manager library."""

    def __init__(self, library_path):
        self.lib = ctypes.CDLL(library_path)
        self.library_path = library_path
        self._declare("SQLAllocHandle", [SQLSMALLINT, SQLHANDLE, ctypes.POINTER(SQLHANDLE)])
        self._declare("SQLFreeHandle", [SQLSMALLINT, SQLHANDLE])
        self._declare("SQLSetEnvAttr", [SQLHANDLE, SQLINTEGER, ctypes.c_void_p, SQLINTEGER])
        self._declare(
            "SQLDriverConnect",
            [
                SQLHANDLE,
                ctypes.c_void_p,
                ctypes.c_char_p,
                SQLSMALLINT,
                ctypes.c_char_p,
                SQLSMALLINT,
                ctypes.POINTER(SQLSMALLINT),
                SQLUSMALLINT,
            ],
        )
        self._declare("SQLDisconnect", [SQLHANDLE])
        self._declare("SQLSetConnectAttr", [SQLHANDLE, SQLINTEGER, ctypes.c_void_p, SQLINTEGER])
        self._declare("SQLEndTran", [SQLSMALLINT, SQLHANDLE, SQLSMALLINT])
        self._declare("SQLExecDirect", [SQLHANDLE, ctypes.c_char_p, SQLINTEGER])
        self._declare("SQLPrepare", [SQLHANDLE, ctypes.c_char_p, SQLINTEGER])
        self._declare("SQLExecute", [SQLHANDLE])
        self._declare("SQLFetch", [SQLHANDLE])
        self._declare("SQLFetchScroll", [SQLHANDLE, SQLSMALLINT, SQLLEN])
        self._declare(
            "SQLGetData", [SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, ctypes.c_void_p, SQLLEN, ctypes.POINTER(SQLLEN)]
        )
        self._declare("SQLBindCol", [SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, ctypes.c_void_p, SQLLEN, ctypes.c_void_p])
        self._declare("SQLSetStmtAttr", [SQLHANDLE, SQLINTEGER, ctypes.c_void_p, SQLINTEGER])
        self._declare("SQLFreeStmt", [SQLHANDLE, SQLUSMALLINT])
        self._declare("SQLCancel", [SQLHANDLE])
        self._declare("SQLNumResultCols", [SQLHANDLE, ctypes.POINTER(SQLSMALLINT)])
        self._declare(
            "SQLGetDiagRec",
            [
                SQLSMALLINT,
                SQLHANDLE,
                SQLSMALLINT,
                ctypes.c_char_p,
                ctypes.POINTER(SQLINTEGER),
                ctypes.c_char_p,
                SQLSMALLINT,
                ctypes.POINTER(SQLSMALLINT),
            ],
        )

    def _declare(self, name, argtypes):
        function = getattr(self.lib, name)
        function.argtypes = argtypes
        function.restype = SQLRETURN
        setattr(self, name, function)

    def diagnostic(self, handle_type, handle):
        state = ctypes.create_string_buffer(6)
        message = ctypes.create_string_buffer(2048)
        native = SQLINTEGER()
        length = SQLSMALLINT()
        ret = self.SQLGetDiagRec(
            handle_type, handle, 1, state, ctypes.byref(native), message, len(message), ctypes.byref(length)
        )
        if ret not in (SQL_SUCCESS, SQL_SUCCESS_WITH_INFO):
            return "", ""
        return state.value.decode("utf-8", "replace"), message.value.decode("utf-8", "replace")

    def check(self, ret, function, handle_type, handle):
        if ret in (SQL_SUCCESS, SQL_SUCCESS_WITH_INFO):
            return ret
        state, message = self.diagnostic(handle_type, handle) if handle else ("", "")
        raise OdbcError(function, ret, state, message)

    def connect(self, connection_string):
        return Connection(self, connection_string)


class Connection:
    def __init__(self, odbc, connection_string):
        self.odbc = odbc
        self.env = SQLHANDLE()
        self.dbc = SQLHANDLE()
        odbc.check(odbc.SQLAllocHandle(SQL_HANDLE_ENV, None, ctypes.byref(self.env)), "SQLAllocHandle", 0, None)
        odbc.check(
            odbc.SQLSetEnvAttr(self.env, SQL_ATTR_ODBC_VERSION, ctypes.c_void_p(SQL_OV_ODBC3), 0),
            "SQLSetEnvAttr",
            SQL_HANDLE_ENV,
            self.env,
        )
        odbc.check(
            odbc.SQLAllocHandle(SQL_HANDLE_DBC, self.env, ctypes.byref(self.dbc)),
            "SQLAllocHandle",
            SQL_HANDLE_ENV,
            self.env,
        )
        out = ctypes.create_string_buffer(1024)
        out_length = SQLSMALLINT()
        ret = odbc.SQLDriverConnect(
            self.dbc,
            None,
            connection_string.encode("utf-8"),
            SQL_NTS,
            out,
            len(out),
            ctypes.byref(out_length),
            SQL_DRIVER_NOPROMPT,
        )
        try:
            odbc.check(ret, "SQLDriverConnect", SQL_HANDLE_DBC, self.dbc)
        except OdbcError:
            odbc.SQLFreeHandle(SQL_HANDLE_DBC, self.dbc)
            odbc.SQLFreeHandle(SQL_HANDLE_ENV, self.env)
            self.dbc = None
            raise

    def statement(self):
        return Statement(self)

    def execute(self, sql):
        """Runs a statement, discarding its result."""
        statement = self.statement()
        try:
            statement.execute(sql)
        finally:
            statement.free()

    def query_value(self, sql):
        """The first column of the first row of a query, as an integer."""
        statement = self.statement()
        try:
            statement.execute(sql)
            row = statement.fetch_row_bigint()
            return row
        finally:
            statement.free()

    def set_autocommit(self, enabled):
        value = SQL_AUTOCOMMIT_ON if enabled else SQL_AUTOCOMMIT_OFF
        self.odbc.check(
            self.odbc.SQLSetConnectAttr(self.dbc, SQL_ATTR_AUTOCOMMIT, ctypes.c_void_p(value), 0),
            "SQLSetConnectAttr",
            SQL_HANDLE_DBC,
            self.dbc,
        )

    def end_transaction(self, commit=True):
        self.odbc.check(
            self.odbc.SQLEndTran(SQL_HANDLE_DBC, self.dbc, SQL_COMMIT if commit else SQL_ROLLBACK),
            "SQLEndTran",
            SQL_HANDLE_DBC,
            self.dbc,
        )

    def close(self):
        if self.dbc:
            self.odbc.SQLDisconnect(self.dbc)
            self.odbc.SQLFreeHandle(SQL_HANDLE_DBC, self.dbc)
            self.odbc.SQLFreeHandle(SQL_HANDLE_ENV, self.env)
            self.dbc = None


class Statement:
    def __init__(self, connection):
        self.odbc = connection.odbc
        self.hstmt = SQLHANDLE()
        self.odbc.check(
            self.odbc.SQLAllocHandle(SQL_HANDLE_STMT, connection.dbc, ctypes.byref(self.hstmt)),
            "SQLAllocHandle",
            SQL_HANDLE_DBC,
            connection.dbc,
        )
        self._value = ctypes.c_int64()
        self._indicator = SQLLEN()

    def check(self, ret, function):
        return self.odbc.check(ret, function, SQL_HANDLE_STMT, self.hstmt)

    def execute(self, sql):
        self.check(self.odbc.SQLExecDirect(self.hstmt, sql.encode("utf-8"), SQL_NTS), "SQLExecDirect")

    def try_execute(self, sql):
        """Runs a statement, returning the return code instead of raising."""
        return self.odbc.SQLExecDirect(self.hstmt, sql.encode("utf-8"), SQL_NTS)

    def fetch(self):
        """Fetches the next row or rowset, False at the end of the result."""
        ret = self.odbc.SQLFetch(self.hstmt)
        if ret == SQL_NO_DATA:
            return False
        self.check(ret, "SQLFetch")
        return True

    def get_bigint(self, column):
        self.check(
            self.odbc.SQLGetData(
                self.hstmt,
                column,
                SQL_C_SBIGINT,
                ctypes.byref(self._value),
                ctypes.sizeof(self._value),
                ctypes.byref(self._indicator),
            ),
            "SQLGetData",
        )
        if self._indicator.value == SQL_NULL_DATA:
            return None
        return self._value.value

    def fetch_row_bigint(self):
        """The first column of the next row as an integer, None at the end of the result."""
        if not self.fetch():
            return None
        return self.get_bigint(1)

    def set_row_array_size(self, size, rows_fetched):
        self.check(
            self.odbc.SQLSetStmtAttr(self.hstmt, SQL_ATTR_ROW_ARRAY_SIZE, ctypes.c_void_p(size), 0), "SQLSetStmtAttr"
        )
        self.check(
            self.odbc.SQLSetStmtAttr(
                self.hstmt, SQL_ATTR_ROWS_FETCHED_PTR, ctypes.cast(ctypes.byref(rows_fetched), ctypes.c_void_p), 0
            ),
            "SQLSetStmtAttr",
        )

    def bind_bigint(self, column, values, indicators):
        self.check(self.odbc.SQLBindCol(self.hstmt, column, SQL_C_SBIGINT, values, 0, indicators), "SQLBindCol")

    def bind_char(self, column, buffer, element_size, indicators):
        self.check(self.odbc.SQLBindCol(self.hstmt, column, SQL_C_CHAR, buffer, element_size, indicators), "SQLBindCol")

    def cancel(self):
        return self.odbc.SQLCancel(self.hstmt)

    def close_cursor(self):
        self.check(self.odbc.SQLFreeStmt(self.hstmt, SQL_CLOSE), "SQLFreeStmt")

    def free(self):
        if self.hstmt:
            self.odbc.SQLFreeHandle(SQL_HANDLE_STMT, self.hstmt)
            self.hstmt = None


def peak_rss_bytes():
    """The peak resident set size of this process."""
    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # in bytes on macOS, in kilobytes on Linux
    return peak if sys.platform == "darwin" else peak * 1024
