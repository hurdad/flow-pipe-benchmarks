# Results: TPC-H SF1 (2026-12-05)

Host: bequite (20 cores, 125 GB RAM, NVMe/XFS data disk). Each engine ran
in the runner container limited to 8 CPUs and 32 GB, with 8 threads.
1 warmup + 5 measured runs per benchmark, engine, and cache mode; medians
below. Every engine's output passed `runners/validate_results.py`.
Images: flow-pipe-stage-plugins at 13b41b7 (with arrow_acero_transform)
on flow-pipe `main-ubuntu26.04`.

Times include process start-up: Spark's JVM takes about 5 s, Python plus
DuckDB about 0.1 s, flow-pipe a few milliseconds. The flow-pipe query flows
read lineitem as one in-memory Arrow table (see docs/fairness-policy.md),
which shows in their peak RSS.

## Warm cache

| Benchmark | Engine | Time (s) | vs fastest | CPU (s) | Peak RSS (MB) | Input MB/s | Output (MB) |
|---|---|---:|---:|---:|---:|---:|---:|
| batch-etl-csv-to-parquet | duckdb | 1.55 | 1.00× | 7.4 | 1753 | 672 | 312.6 |
| batch-etl-csv-to-parquet | flowpipe | 2.57 | 1.66× | 9.3 | 3023 | 405 | 312.1 |
| batch-etl-csv-to-parquet | spark | 9.88 | 6.38× | 50.9 | 3281 | 105 | 318.1 |
| tpch-q1 | duckdb | 0.13 | 1.00× | 0.3 | 163 | 1531 | 0.0 |
| tpch-q1 | flowpipe | 0.54 | 4.07× | 0.7 | 1564 | 377 | 0.0 |
| tpch-q1 | spark | 5.80 | 43.71× | 17.4 | 1289 | 35 | 0.0 |
| tpch-q14 | duckdb | 0.13 | 1.00× | 0.3 | 204 | 1626 | 0.0 |
| tpch-q14 | flowpipe | 0.32 | 2.51× | 0.4 | 846 | 648 | 0.0 |
| tpch-q14 | spark | 5.81 | 45.05× | 15.2 | 991 | 36 | 0.0 |
| tpch-q6 | duckdb | 0.11 | 1.00× | 0.2 | 77 | 1805 | 0.0 |
| tpch-q6 | flowpipe | 0.28 | 2.45× | 0.3 | 895 | 738 | 0.0 |
| tpch-q6 | spark | 5.27 | 46.80× | 13.5 | 748 | 39 | 0.0 |

## Cold cache

| Benchmark | Engine | Time (s) | vs fastest | CPU (s) | Peak RSS (MB) | Input MB/s | Output (MB) |
|---|---|---:|---:|---:|---:|---:|---:|
| batch-etl-csv-to-parquet | duckdb | 1.71 | 1.00× | 7.5 | 1720 | 608 | 312.6 |
| batch-etl-csv-to-parquet | flowpipe | 2.63 | 1.54× | 9.4 | 3034 | 396 | 312.1 |
| batch-etl-csv-to-parquet | spark | 9.89 | 5.77× | 51.1 | 3186 | 105 | 318.1 |
| tpch-q1 | duckdb | 0.14 | 1.00× | 0.3 | 162 | 1488 | 0.0 |
| tpch-q1 | flowpipe | 0.56 | 4.11× | 0.7 | 1723 | 362 | 0.0 |
| tpch-q1 | spark | 5.79 | 42.42× | 17.8 | 1234 | 35 | 0.0 |
| tpch-q14 | duckdb | 0.14 | 1.00× | 0.3 | 183 | 1499 | 0.0 |
| tpch-q14 | flowpipe | 0.35 | 2.53× | 0.4 | 949 | 592 | 0.0 |
| tpch-q14 | spark | 5.79 | 41.42× | 14.8 | 991 | 36 | 0.0 |
| tpch-q6 | duckdb | 0.12 | 1.00× | 0.2 | 149 | 1674 | 0.0 |
| tpch-q6 | flowpipe | 0.30 | 2.47× | 0.3 | 811 | 677 | 0.0 |
| tpch-q6 | spark | 5.27 | 43.41× | 13.6 | 755 | 39 | 0.0 |

Engines: duckdb: duckdb 2.0.1; flowpipe: flow-pipe (/opt/flow-pipe/bin/flow_runtime); spark: pyspark 4.3.0
