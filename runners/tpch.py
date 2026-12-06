"""TPC-H schema and on-disk layout shared by every engine."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_PATH = REPO_ROOT / "schemas" / "tpch.yaml"

TABLES = ["lineitem", "orders", "part", "partsupp", "customer", "supplier", "nation", "region"]


@cache
def schema() -> dict[str, list[tuple[str, str]]]:
    """Table name -> [(column, type)] with types int32/int64/double/string/date."""
    with SCHEMA_PATH.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    return {table: [(c["name"], c["type"]) for c in spec["columns"]] for table, spec in data["tables"].items()}


@dataclass(frozen=True)
class Layout:
    """Where a scale factor's data lives.

    <data_dir>/sf<N>/<table>.csv              pipe-delimited CSV (convert_tbl_to_csv.sh)
    <data_dir>/sf<N>-parquet/<table>.parquet  canonical Parquet every query reads
                                              (scripts/prepare_parquet.py)
    <data_dir>/sf<N>-out/<engine>/<pipeline>  each engine's output
    """

    data_dir: Path
    scale: str

    @property
    def csv_dir(self) -> Path:
        return self.data_dir / f"sf{self.scale}"

    @property
    def parquet_dir(self) -> Path:
        return self.data_dir / f"sf{self.scale}-parquet"

    @property
    def tmp_dir(self) -> Path:
        """Scratch / spill space for the engines, on the data disk."""
        return self.data_dir / "tmp"

    def csv(self, table: str) -> Path:
        return self.csv_dir / f"{table}.csv"

    def parquet(self, table: str) -> Path:
        return self.parquet_dir / f"{table}.parquet"

    def out(self, engine: str, pipeline: str) -> Path:
        return self.data_dir / f"sf{self.scale}-out" / engine / pipeline
