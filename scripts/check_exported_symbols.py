#!/usr/bin/env python3
"""Lists the symbols a driver library exports and checks that they are exactly the ones in exported_symbols.txt.

Usage: check_exported_symbols.py <libduckdb_odbc.so | libduckdb_odbc.dylib | duckdb_odbc.dll>

Needs nm on Linux and macOS, and dumpbin (a Visual Studio command prompt) on Windows.
"""

import re
import subprocess
import sys
from pathlib import Path

EXPECTED_SYMBOLS_FILE = Path(__file__).resolve().parent.parent / 'exported_symbols.txt'

# "ordinal hint RVA name", without the RVA for a forwarded symbol
DUMPBIN_EXPORT = re.compile(r'^\s+\d+\s+[0-9A-F]+\s+(?:[0-9A-F]{8}\s+)?(\S+)')
DUMPBIN_NAME_COUNT = re.compile(r'^\s+(\d+) number of names', re.MULTILINE)


def run(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout


def nm_symbols(*command):
    # "address type name"
    return [line.split()[-1] for line in run('nm', *command).splitlines() if len(line.split()) == 3]


def exported_symbols(library):
    if library.suffix == '.so':
        # the dynamic symbols: the others are stripped, and not visible to applications
        return nm_symbols('--dynamic', '--defined-only', '--extern-only', str(library))
    if library.suffix == '.dylib':
        # C names have a leading underscore
        return [name[1:] if name.startswith('_') else name for name in nm_symbols('-gU', str(library))]
    if library.suffix == '.dll':
        output = run('dumpbin', '/nologo', '/exports', str(library))
        symbols = [match.group(1) for match in map(DUMPBIN_EXPORT.match, output.splitlines()) if match]
        count = DUMPBIN_NAME_COUNT.search(output)
        if count is None or int(count.group(1)) != len(symbols):
            sys.exit(f'Cannot parse the output of dumpbin, found {len(symbols)} symbols in:\n{output}')
        return symbols
    sys.exit(f'Not a shared library: {library}')


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    library = Path(sys.argv[1])
    expected = set(EXPECTED_SYMBOLS_FILE.read_text().split())
    exported = set(exported_symbols(library))

    print(f'{library} exports {len(exported)} symbols:')
    for name in sorted(exported):
        print(f'  {name}')

    missing = sorted(expected - exported)
    unexpected = sorted(exported - expected)
    for title, names in (('Missing', missing), ('Unexpected', unexpected)):
        if names:
            print(f'\n{title} symbols ({len(names)}):')
            for name in names:
                print(f'  {name}')
    if missing or unexpected:
        sys.exit(f'\nERROR: the exported symbols differ from {EXPECTED_SYMBOLS_FILE.name}')
    print(f'\nThe exported symbols match {EXPECTED_SYMBOLS_FILE.name}')


if __name__ == '__main__':
    main()
