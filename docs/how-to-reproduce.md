# How to Reproduce

The supported way is the runner image (`docker/runner.Dockerfile`), which
has all three engines; the README's quick start is the full sequence.
This page explains each step.

## 1) Generate data

```bash
scripts/generate_tpch.sh --scale 1                                   # dbgen (pinned commit) -> data/tpch/sf1/*.tbl
scripts/convert_tbl_to_csv.sh --input data/tpch/sf1 --output data/tpch/sf1   # -> <table>.csv, '|'-delimited
python scripts/prepare_parquet.py --scale 1                         # -> data/tpch/sf1-parquet/<table>.parquet
```

SF1 needs about 1 GB of CSV and 0.4 GB of Parquet; SF10 ten times that.
The `.tbl` files can be deleted after conversion.

## 2) Run benchmarks

```bash
python -m runners.run_benchmark --benchmark all --engine all --scale 1 --threads 8
python -m runners.run_benchmark --benchmark tpch-q6 --engine flowpipe --engine duckdb --scale 1
```

Engine options: `--flowpipe-bin` (default `/opt/flow-pipe/bin/flow_runtime`),
`--spark-submit`, `--spark-driver-memory`, `--duckdb-memory-limit`.

## 3) Validate and report

```bash
python -m runners.validate_results --scale 1
python -m runners.report --scale 1
```

## Outside Docker

Possible with flow-pipe and the stage plugins installed
(`/opt/flow-pipe`), Java 17+, and `pip install -r requirements.txt`; pass
`--flowpipe-bin` if `flow_runtime` lives elsewhere.
