# Flow-Pipe Benchmarks

[![CI](https://github.com/hurdad/flow-pipe-benchmarks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hurdad/flow-pipe-benchmarks/actions/workflows/ci.yml)

TPC-H workloads run on three engines with the same data, threads and
container limits, and the results checked against each other:

| Engine | How the workload runs |
|---|---|
| **flow-pipe** | `flow_runtime` with the [stage plugins](https://github.com/hurdad/flow-pipe-stage-plugins): `parquet_arrow_source` → `arrow_acero_transform` (Arrow Acero) → `csv_arrow_sink` |
| **DuckDB** | the TPC-H SQL in `pipelines/duckdb/` |
| **PySpark** | the scripts in `pipelines/pyspark/`, `local[N]` |

## Benchmarks

| Benchmark | Pipeline | What it measures |
|---|---|---|
| `batch-etl-csv-to-parquet` | `csv_to_parquet` | **Write**: all 8 tables from dbgen CSV (pipe-delimited) to Snappy Parquet with the TPC-H schema |
| `tpch-q1` | `tpch_q1` | Scan + filter + group-by aggregate over lineitem |
| `tpch-q6` | `tpch_q6` | Selective filter + one aggregate over lineitem |
| `tpch-q14` | `tpch_q14` | Filter lineitem, join part, aggregate |

The queries read the same canonical Parquet files and write their result
as CSV. Every engine's output is checked afterwards
(`runners/validate_results.py`): query results must match across engines,
and each engine's Parquet must have every table with the right types and
row counts.

## Latest results

- [docs/results/sf100.md](docs/results/sf100.md): TPC-H SF100 (106 GB of
  CSV), warm and cold page cache, all three engines, with findings.
- [docs/results/sf1.md](docs/results/sf1.md): TPC-H SF1, warm and cold page
  cache, all three engines.

Warm-cache medians, seconds (8 threads each):

| Benchmark | SF | DuckDB | flow-pipe | Spark |
|---|---:|---:|---:|---:|
| CSV -> Parquet, 8 tables | 1 | 1.55 | 2.57 | 9.88 |
| | 100 | 125.4 | 326.8 | 320.7 |
| Q1 | 1 | 0.13 | 0.54 | 5.80 |
| | 100 | 2.36 | 110.3 | 17.0 |
| Q6 | 1 | 0.11 | 0.28 | 5.27 |
| | 100 | 1.22 | 17.4 | 9.93 |
| Q14 | 1 | 0.13 | 0.32 | 5.81 |
| | 100 | 2.34 | 22.5 | 13.97 |

## Quick start (Docker, SF1)

Everything runs in one image (`docker/runner.Dockerfile`): flow-pipe and
its plugins, DuckDB, PySpark on OpenJDK 21, and dbgen's build tools.

```bash
export UID GID=$(id -g)
export DATA_DIR=/data/flow-pipe-benchmarks/data   # a big, fast disk; default ./data
export CPUS=8 MEMORY=32g                          # container limits
dc="docker compose -f docker/docker-compose.yaml"

$dc build

# 1. Data: dbgen -> pipe-delimited CSV -> canonical Parquet
$dc run --rm runner bash -c '
  scripts/generate_tpch.sh --scale 1 &&
  scripts/convert_tbl_to_csv.sh --input data/tpch/sf1 --output data/tpch/sf1 &&
  rm -f data/tpch/sf1/*.tbl &&
  python scripts/prepare_parquet.py --scale 1'

# 2. Benchmarks: every benchmark on every engine, warm and cold page cache
#    (1 warmup + 5 measured runs each)
$dc run --rm runner python -m runners.run_benchmark --benchmark all --engine all --scale 1 --threads 8

# 3. Check the engines agree, then summarize
$dc run --rm runner python -m runners.validate_results --scale 1
$dc run --rm runner python -m runners.report --scale 1 > results/sf1/REPORT.md
```

Use `--scale 10` for SF10. `--engine` and `--benchmark` are repeatable;
`--warmup` / `--measured` override the run counts in `benchmarks/*.yaml`;
`--cache warm` or `--cache cold` runs one cache mode only. Cold runs evict
the input files from the page cache before every run.

## Layout

```
benchmarks/          benchmark definitions (pipeline, warmup/measured runs)
pipelines/flowpipe/  flow-pipe query flows (templates; csv_to_parquet is generated from schemas/tpch.yaml)
pipelines/duckdb/    DuckDB SQL
pipelines/pyspark/   PySpark scripts
runners/             run_benchmark, engines (command builders), validate_results, report
schemas/tpch.yaml    TPC-H schema used by every engine
scripts/             generate_tpch.sh, convert_tbl_to_csv.sh, prepare_parquet.py
docker/              runner image and compose file
docs/                methodology, fairness policy, reproduction, hardware
```

Data: `data/tpch/sf<N>/` (CSV), `data/tpch/sf<N>-parquet/` (canonical
Parquet), `data/tpch/sf<N>-out/<engine>/<pipeline>/` (outputs). Results:
`results/sf<N>/<benchmark>-<engine>-<warm|cold>.json` and engine logs in
`results/sf<N>/logs/`.

## What to keep in mind when reading results

See [docs/fairness-policy.md](docs/fairness-policy.md). In short: same
inputs, same thread count, same container limits, warm and cold page
cache reported separately, process start-up included (Spark's JVM start is part of its time). The
flow-pipe query flows hold each input table in memory as one Arrow table
(a flow-pipe transform has no end-of-input signal, so the aggregation
runs once over the whole table), while DuckDB and Spark stream; peak
memory reflects that.

## Development

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest -q
```

CI runs the same checks plus an SF0.01 run of every benchmark on every
engine, validated, in the runner image.
