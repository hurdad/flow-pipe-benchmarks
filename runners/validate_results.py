"""Check that every engine produced the same answer.

    python -m runners.validate_results --scale 1                 # everything found
    python -m runners.validate_results --scale 1 --pipeline tpch_q1

Queries: each engine's result must have the same columns, the same rows
(matched on the query's key columns) and numeric values equal within a
relative tolerance (engines sum doubles in different orders).

csv_to_parquet: each engine's Parquet must hold every table with the TPC-H
column names, the expected types (dates as date32, ints, doubles,
strings) and the same row count as the input CSV.
"""

from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.dataset as ds

from runners import engines
from runners.tpch import TABLES, Layout, schema

KEY_COLUMNS: dict[str, list[str]] = {
    "tpch_q1": ["l_returnflag", "l_linestatus"],
    "tpch_q6": [],
    "tpch_q14": [],
}

_ARROW_TYPES = {
    "int32": pa.int32(),
    "int64": pa.int64(),
    "double": pa.float64(),
    "string": pa.string(),
    "date": pa.date32(),
}


def read_result(path: Path) -> pa.Table:
    """A query result: one CSV file with a header, or (Spark) a directory of
    part-*.csv files each with a header."""
    files = sorted(path.glob("part-*.csv")) if path.is_dir() else [path]
    tables = [pcsv.read_csv(f) for f in files]
    tables = [t for t in tables if t.num_columns]
    if not tables:
        raise ValueError(f"no CSV result in {path}")
    return pa.concat_tables([_normalize(t) for t in tables])


def _normalize(table: pa.Table) -> pa.Table:
    # Engines differ in string vs large_string, decimal vs double for
    # constants: compare on plain types.
    fields = []
    for f in table.schema:
        t = f.type
        if pa.types.is_large_string(t) or pa.types.is_string_view(t):
            t = pa.string()
        elif pa.types.is_decimal(t) or pa.types.is_floating(t):
            t = pa.float64()
        elif pa.types.is_integer(t):
            t = pa.int64()
        fields.append(pa.field(f.name, t))
    return table.cast(pa.schema(fields))


def compare_tables(a: pa.Table, b: pa.Table, keys: list[str], rel_tol: float) -> list[str]:
    """Differences between two query results (empty list = equal)."""
    problems: list[str] = []
    a, b = _normalize(a), _normalize(b)
    if set(a.column_names) != set(b.column_names):
        return [f"columns differ: {sorted(a.column_names)} vs {sorted(b.column_names)}"]
    if a.num_rows != b.num_rows:
        return [f"row counts differ: {a.num_rows} vs {b.num_rows}"]
    if keys:
        a = a.sort_by([(k, "ascending") for k in keys])
        b = b.sort_by([(k, "ascending") for k in keys])
    b = b.select(a.column_names)
    for name in a.column_names:
        av, bv = a[name].to_pylist(), b[name].to_pylist()
        for i, (x, y) in enumerate(zip(av, bv, strict=True)):
            if x is None or y is None:
                if x is not y:
                    problems.append(f"{name}[{i}]: {x!r} vs {y!r}")
            elif isinstance(x, float) or isinstance(y, float):
                if not math.isclose(float(x), float(y), rel_tol=rel_tol, abs_tol=1e-9):
                    problems.append(f"{name}[{i}]: {x!r} vs {y!r}")
            elif x != y:
                problems.append(f"{name}[{i}]: {x!r} vs {y!r}")
    return problems


def count_csv_rows(path: Path) -> int:
    """Data rows: newlines, plus a final line without one. dbgen writes no
    blank lines, so blank lines are not skipped (counting blocks, not
    lines, keeps this fast on SF100's 100+ GB)."""
    rows = 0
    last = b"\n"
    with path.open("rb") as handle:
        while block := handle.read(64 << 20):
            rows += block.count(b"\n")
            last = block[-1:]
    return rows + (0 if last == b"\n" else 1)


def check_csv_to_parquet(layout: Layout, engine: str, csv_rows: dict[str, int]) -> list[str]:
    problems = []
    out_dir = engines.output_path(layout, engine, "csv_to_parquet")
    for table in TABLES:
        # flow-pipe and DuckDB write <table>.parquet, Spark a <table>/ directory.
        candidates = [out_dir / f"{table}.parquet", out_dir / table]
        path = next((c for c in candidates if c.exists()), None)
        if path is None:
            problems.append(f"{table}: no output in {out_dir}")
            continue
        # Schema and row count from the Parquet metadata: reading the tables
        # would need tens of GB at SF100.
        try:
            dataset = ds.dataset(path, format="parquet")
            file_schema = dataset.schema
            num_rows = dataset.count_rows()
        except (OSError, pa.ArrowException) as exc:
            problems.append(f"{table}: unreadable output {path}: {exc}")
            continue
        expected = schema()[table]
        names = [c for c, _ in expected]
        if file_schema.names != names:
            problems.append(f"{table}: columns {file_schema.names} != {names}")
            continue
        for (col, typ), field in zip(expected, file_schema, strict=True):
            want = _ARROW_TYPES[typ]
            got = field.type
            if pa.types.is_large_string(got):
                got = pa.string()
            if got != want:
                problems.append(f"{table}.{col}: type {field.type} != {want}")
        if num_rows != csv_rows[table]:
            problems.append(f"{table}: {num_rows} rows, CSV has {csv_rows[table]}")
    return problems


def validate(layout: Layout, pipelines: list[str], engine_list: list[str], rel_tol: float) -> bool:
    """True if every comparison passed and at least one was made."""
    ok = True
    checked = 0
    for pipeline in pipelines:
        present = [e for e in engine_list if engines.output_path(layout, e, pipeline).exists()]
        if len(present) < (1 if pipeline == "csv_to_parquet" else 2):
            print(f"{pipeline}: skipped (outputs found for: {', '.join(present) or 'none'})")
            continue
        if pipeline == "csv_to_parquet":
            csv_rows = {t: count_csv_rows(layout.csv(t)) for t in TABLES}
            for e in present:
                problems = check_csv_to_parquet(layout, e, csv_rows)
                status = "OK" if not problems else "FAIL"
                print(f"{pipeline} [{e}]: {status}")
                checked += 1
                for p in problems[:20]:
                    print(f"  {p}")
                ok &= not problems
            continue
        reference_engine = present[0]
        reference = read_result(engines.output_path(layout, reference_engine, pipeline))
        for e in present[1:]:
            other = read_result(engines.output_path(layout, e, pipeline))
            problems = compare_tables(reference, other, KEY_COLUMNS[pipeline], rel_tol)
            status = "OK" if not problems else "FAIL"
            print(f"{pipeline} [{reference_engine} vs {e}]: {status} ({reference.num_rows} rows)")
            checked += 1
            for p in problems[:20]:
                print(f"  {p}")
            ok &= not problems
    if not checked:
        print("nothing to validate: no engine outputs found")
    return ok and checked > 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate that engines agree")
    parser.add_argument("--scale", default="1")
    parser.add_argument("--data-dir", default="data/tpch")
    parser.add_argument("--pipeline", action="append", choices=engines.PIPELINES)
    parser.add_argument("--engine", action="append", choices=engines.ENGINES)
    parser.add_argument("--rel-tol", type=float, default=1e-9)
    args = parser.parse_args(argv)
    layout = Layout(Path(args.data_dir).resolve(), str(args.scale))
    ok = validate(layout, args.pipeline or list(engines.PIPELINES), args.engine or list(engines.ENGINES), args.rel_tol)
    print("Validation " + ("passed" if ok else "FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
