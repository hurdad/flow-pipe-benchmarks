"""Build the command that runs one pipeline on one engine.

Every engine reads the same inputs (see runners.tpch.Layout) and writes to
its own output directory, so results can be compared afterwards
(runners.validate_results).
"""

from __future__ import annotations

import os
import shlex
import string
import sys
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from runners.tpch import REPO_ROOT, TABLES, Layout, schema

ENGINES = ("flowpipe", "duckdb", "spark")
QUERY_PIPELINES = ("tpch_q1", "tpch_q6", "tpch_q14")
PIPELINES = ("csv_to_parquet",) + QUERY_PIPELINES

# Tables each pipeline reads (also used for the input-bytes metric).
PIPELINE_INPUTS: dict[str, list[str]] = {
    "csv_to_parquet": TABLES,
    "tpch_q1": ["lineitem"],
    "tpch_q6": ["lineitem"],
    "tpch_q14": ["lineitem", "part"],
}

# TPC-H type -> flow-pipe csv_arrow_source column type.
_FLOWPIPE_TYPES = {
    "int32": "DATA_TYPE_INT32",
    "int64": "DATA_TYPE_INT64",
    "double": "DATA_TYPE_FLOAT64",
    "string": "DATA_TYPE_STRING",
    "date": "DATA_TYPE_DATE32",
}
_DUCKDB_TYPES = {
    "int32": "INTEGER",
    "int64": "BIGINT",
    "double": "DOUBLE",
    "string": "VARCHAR",
    "date": "DATE",
}


@dataclass
class EngineCommand:
    command: list[str]
    env: dict[str, str] = field(default_factory=dict)
    # Files or directories the run writes; removed before every run.
    outputs: list[Path] = field(default_factory=list)
    # Files the run reads (for the input-bytes metric).
    inputs: list[Path] = field(default_factory=list)
    # Generated files (flows, SQL) written by the builder.
    generated: list[Path] = field(default_factory=list)
    # Output directories the engine expects to exist (created after the
    # outputs are removed). Spark creates its own and must not get one.
    output_dirs: list[Path] = field(default_factory=list)


@dataclass
class Settings:
    layout: Layout
    threads: int
    work_dir: Path  # where generated flows / SQL go
    flowpipe_bin: str = "/opt/flow-pipe/bin/flow_runtime"
    spark_submit: str = "spark-submit"
    spark_driver_memory: str = "16g"
    duckdb_memory_limit: str = ""


def input_paths(layout: Layout, pipeline: str) -> list[Path]:
    tables = PIPELINE_INPUTS[pipeline]
    if pipeline == "csv_to_parquet":
        return [layout.csv(t) for t in tables]
    return [layout.parquet(t) for t in tables]


def _query_outputs(layout: Layout, engine: str, pipeline: str) -> Path:
    # Query results are CSV (with a header) for every engine: a directory
    # for Spark (it writes part files), a single file for the others.
    base = layout.out(engine, pipeline)
    return base if engine == "spark" else base / "result.csv"


def output_path(layout: Layout, engine: str, pipeline: str) -> Path:
    if pipeline == "csv_to_parquet":
        return layout.out(engine, pipeline)
    return _query_outputs(layout, engine, pipeline)


# ---------------------------------------------------------------- flow-pipe


def flowpipe_csv_to_parquet_flow(layout: Layout, out_dir: Path) -> dict:
    """One source -> sink chain per table, all in one job flow."""
    queues, stages = [], []
    for table in TABLES:
        columns = schema()[table]
        q = f"q_{table}"
        queues.append({"name": q, "capacity": 8})
        stages.append(
            {
                "name": f"read_{table}",
                "type": "csv_arrow_source",
                "threads": 1,
                "output_queue": q,
                "config": {
                    "path": str(layout.csv(table)),
                    "output_type": "OUTPUT_TYPE_RECORD_BATCH",
                    "read_options": {
                        "column_names": [c for c, _ in columns],
                        "autogenerate_column_names": False,
                        # Bigger blocks -> bigger batches -> fewer row groups.
                        "block_size": 64 << 20,
                    },
                    "parse_options": {"delimiter": "|"},
                    "convert_options": {
                        "column_types": {c: {"type": _FLOWPIPE_TYPES[t]} for c, t in columns},
                    },
                    "common": {"filesystem": "FILE_SYSTEM_LOCAL", "compression": "COMPRESSION_UNCOMPRESSED"},
                },
            }
        )
        stages.append(
            {
                "name": f"write_{table}",
                "type": "parquet_arrow_sink",
                "threads": 1,
                "input_queue": q,
                "config": {
                    "path": str(out_dir / f"{table}.parquet"),
                    "common": {"filesystem": "FILE_SYSTEM_LOCAL", "compression": "COMPRESSION_SNAPPY"},
                },
            }
        )
    return {
        "name": "tpch-csv-to-parquet",
        "execution": {"mode": "EXECUTION_MODE_JOB"},
        "queues": queues,
        "stages": stages,
    }


def _render_template(path: Path, variables: dict[str, str]) -> str:
    return string.Template(path.read_text(encoding="utf-8")).substitute(variables)


def flowpipe_command(s: Settings, pipeline: str) -> EngineCommand:
    layout = s.layout
    flow_path = s.work_dir / f"flowpipe-{pipeline}.yaml"
    flow_path.parent.mkdir(parents=True, exist_ok=True)
    if pipeline == "csv_to_parquet":
        out = layout.out("flowpipe", pipeline)
        flow_path.write_text(yaml.safe_dump(flowpipe_csv_to_parquet_flow(layout, out), sort_keys=False))
        outputs = [out]
        output_dirs = [out]
    else:
        out = _query_outputs(layout, "flowpipe", pipeline)
        flow_path.write_text(
            _render_template(
                REPO_ROOT / "pipelines" / "flowpipe" / f"{pipeline}.yaml",
                {
                    "lineitem": str(layout.parquet("lineitem")),
                    "part": str(layout.parquet("part")),
                    "output": str(out),
                },
            )
        )
        outputs = [out]
        output_dirs = []
    # Arrow's CPU pool (CSV parsing, Acero) follows OMP_NUM_THREADS.
    env = {"OMP_NUM_THREADS": str(s.threads)}
    return EngineCommand(
        command=shlex.split(s.flowpipe_bin) + [str(flow_path)],
        env=env,
        outputs=outputs,
        inputs=input_paths(layout, pipeline),
        generated=[flow_path],
        output_dirs=output_dirs,
    )


# ------------------------------------------------------------------- DuckDB


def duckdb_csv_to_parquet_sql(layout: Layout, out_dir: Path) -> str:
    statements = []
    for table in TABLES:
        cols = ", ".join(f"'{c}': '{_DUCKDB_TYPES[t]}'" for c, t in schema()[table])
        statements.append(
            f"COPY (SELECT * FROM read_csv('{layout.csv(table)}', delim = '|', header = false, "
            f"quote = '', escape = '', columns = {{{cols}}})) "
            f"TO '{out_dir / (table + '.parquet')}' (FORMAT parquet, COMPRESSION snappy);"
        )
    return "\n".join(statements) + "\n"


def duckdb_command(s: Settings, pipeline: str) -> EngineCommand:
    layout = s.layout
    if pipeline == "csv_to_parquet":
        out = layout.out("duckdb", pipeline)
        sql_path = s.work_dir / "duckdb-csv_to_parquet.sql"
        sql_path.parent.mkdir(parents=True, exist_ok=True)
        sql_path.write_text(duckdb_csv_to_parquet_sql(layout, out))
        variables: list[str] = []
        generated = [sql_path]
        output_dirs = [out]
    else:
        out = _query_outputs(layout, "duckdb", pipeline)
        sql_path = REPO_ROOT / "pipelines" / "duckdb" / f"{pipeline}.sql"
        variables = [
            f"lineitem={layout.parquet('lineitem')}",
            f"part={layout.parquet('part')}",
            f"output={out}",
        ]
        generated = []
        output_dirs = []
    command = [
        sys.executable,
        "-m",
        "runners.duckdb_exec",
        "--sql",
        str(sql_path),
        "--threads",
        str(s.threads),
        "--temp-directory",
        str(layout.tmp_dir / "duckdb"),
    ]
    if s.duckdb_memory_limit:
        command += ["--memory-limit", s.duckdb_memory_limit]
    for v in variables:
        command += ["--var", v]
    return EngineCommand(
        command=command,
        env={"PYTHONPATH": str(REPO_ROOT)},
        outputs=[out],
        inputs=input_paths(layout, pipeline),
        generated=generated,
        output_dirs=output_dirs,
    )


# -------------------------------------------------------------------- Spark


def spark_command(s: Settings, pipeline: str) -> EngineCommand:
    layout = s.layout
    script = REPO_ROOT / "pipelines" / "pyspark" / f"{pipeline}.py"
    command = shlex.split(s.spark_submit) + [
        "--master",
        f"local[{s.threads}]",
        "--driver-memory",
        s.spark_driver_memory,
        "--conf",
        f"spark.sql.shuffle.partitions={s.threads}",
        "--conf",
        "spark.ui.enabled=false",
        # Shuffle/spill files on the data disk, not the container's /tmp.
        "--conf",
        f"spark.local.dir={layout.tmp_dir / 'spark'}",
        "--conf",
        f"spark.driver.extraJavaOptions=-Djava.io.tmpdir={layout.tmp_dir / 'spark'}",
        str(script),
    ]
    if pipeline == "csv_to_parquet":
        out = layout.out("spark", pipeline)
        command += [
            "--input-base",
            str(layout.csv_dir),
            "--output-base",
            str(out),
            "--input-ext",
            "csv",
            "--delimiter",
            "|",
            "--tables",
            ",".join(TABLES),
        ]
    else:
        out = _query_outputs(layout, "spark", pipeline)
        if pipeline == "tpch_q14":
            command += ["--lineitem", str(layout.parquet("lineitem")), "--part", str(layout.parquet("part"))]
        else:
            command += ["--input", str(layout.parquet("lineitem"))]
        command += ["--format", "parquet", "--output", str(out), "--output-format", "csv"]
    return EngineCommand(
        command=command,
        env={},
        outputs=[out],
        inputs=input_paths(layout, pipeline),
    )


BUILDERS = {"flowpipe": flowpipe_command, "duckdb": duckdb_command, "spark": spark_command}


def build(engine: str, pipeline: str, s: Settings) -> EngineCommand:
    if engine not in BUILDERS:
        raise ValueError(f"unknown engine {engine!r}; choose from {', '.join(ENGINES)}")
    if pipeline not in PIPELINES:
        raise ValueError(f"unknown pipeline {pipeline!r}; choose from {', '.join(PIPELINES)}")
    return BUILDERS[engine](s, pipeline)


def default_threads() -> int:
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:  # pragma: no cover - non-Linux
        return os.cpu_count() or 1
