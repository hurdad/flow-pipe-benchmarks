"""Run one DuckDB SQL script as its own process (so it can be measured).

    python -m runners.duckdb_exec --sql pipelines/duckdb/tpch_q6.sql \
        --threads 8 --var lineitem=... --var output=...

${name} placeholders in the script are replaced by --var values; a
placeholder without a value is an error.
"""

from __future__ import annotations

import argparse
import string
import sys
from pathlib import Path


def render(sql: str, variables: dict) -> str:
    return string.Template(sql).substitute(variables)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sql", required=True, help="SQL script")
    parser.add_argument("--threads", type=int, help="DuckDB worker threads")
    parser.add_argument("--memory-limit", help="DuckDB memory_limit, e.g. 24GB")
    parser.add_argument("--temp-directory", help="Where DuckDB spills when over its memory limit")
    parser.add_argument("--var", action="append", default=[], metavar="NAME=VALUE")
    args = parser.parse_args(argv)

    variables = {}
    for item in args.var:
        name, sep, value = item.partition("=")
        if not sep:
            parser.error(f"--var needs NAME=VALUE, got {item!r}")
        variables[name] = value

    import duckdb  # imported here so --help works without it

    sql = render(Path(args.sql).read_text(encoding="utf-8"), variables)
    con = duckdb.connect()
    if args.threads:
        con.execute(f"SET threads = {int(args.threads)}")
    if args.memory_limit:
        con.execute("SET memory_limit = ?", [args.memory_limit])
    if args.temp_directory:
        Path(args.temp_directory).mkdir(parents=True, exist_ok=True)
        con.execute("SET temp_directory = ?", [args.temp_directory])
    con.execute(sql)
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
