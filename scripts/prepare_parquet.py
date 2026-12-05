"""Write the canonical Parquet copy of the TPC-H CSV that every query reads.

    python scripts/prepare_parquet.py --scale 1

Reads <data>/sf<N>/<table>.csv (pipe-delimited, from convert_tbl_to_csv.sh)
with the schema in schemas/tpch.yaml and writes
<data>/sf<N>-parquet/<table>.parquet (Snappy, 1M-row row groups),
streaming, so memory stays flat at any scale. All engines run their
queries on these same files.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from runners.tpch import TABLES, Layout, schema  # noqa: E402

TYPES = {"int32": pa.int32(), "int64": pa.int64(), "double": pa.float64(), "string": pa.string(), "date": pa.date32()}


def convert(csv_path: Path, parquet_path: Path, table: str) -> int:
    columns = schema()[table]
    arrow_schema = pa.schema([(c, TYPES[t]) for c, t in columns])
    reader = pcsv.open_csv(
        csv_path,
        read_options=pcsv.ReadOptions(column_names=[c for c, _ in columns], block_size=64 << 20),
        parse_options=pcsv.ParseOptions(delimiter="|", quote_char=False),
        convert_options=pcsv.ConvertOptions(column_types=arrow_schema, strings_can_be_null=False),
    )
    tmp = parquet_path.with_suffix(".parquet.tmp")
    rows = 0
    with pq.ParquetWriter(tmp, arrow_schema, compression="snappy") as writer:
        batches = []
        pending = 0
        for batch in reader:
            batches.append(batch)
            pending += batch.num_rows
            if pending >= 1_000_000:
                writer.write_table(pa.Table.from_batches(batches, arrow_schema), row_group_size=1_000_000)
                rows += pending
                batches, pending = [], 0
        if batches:
            writer.write_table(pa.Table.from_batches(batches, arrow_schema), row_group_size=1_000_000)
            rows += pending
    tmp.replace(parquet_path)
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", default="1")
    parser.add_argument("--data-dir", default="data/tpch")
    parser.add_argument("--tables", default=",".join(TABLES))
    args = parser.parse_args()
    layout = Layout(Path(args.data_dir).resolve(), str(args.scale))
    layout.parquet_dir.mkdir(parents=True, exist_ok=True)
    for table in [t.strip() for t in args.tables.split(",") if t.strip()]:
        src = layout.csv(table)
        if not src.exists():
            print(f"missing {src}: run scripts/generate_tpch.sh and convert_tbl_to_csv.sh first", file=sys.stderr)
            return 1
        rows = convert(src, layout.parquet(table), table)
        print(f"{table}: {rows} rows -> {layout.parquet(table)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
