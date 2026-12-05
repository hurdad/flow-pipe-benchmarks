# Methodology

## Workloads

`benchmarks/*.yaml` names the pipeline and the warmup / measured run
counts. Scale factor, data location and threads come from the command
line, so the same definitions run at SF0.01 in CI and SF1/SF10 on real
hardware.

## Execution

For each benchmark and engine, `runners/run_benchmark.py`:

1. builds the engine command (`runners/engines.py`): renders the flow-pipe
   flow or DuckDB SQL, or the spark-submit arguments;
2. checks the inputs exist;
3. for each cache mode (`--cache warm|cold|both`, default both), runs the
   warmup runs, then the measured runs, deleting the outputs before each
   one; in cold mode it evicts the inputs from the page cache before each
   measured run and checks they are gone (`runners/page_cache.py`); a
   non-zero exit stops the benchmark and prints the log;
4. writes `results/sf<N>/<benchmark>-<engine>-<cache>.json` with every run
   (including how much of the input was cached when it started), the
   medians, the command, environment, versions and output size.

## Metrics

From `runners/collect_metrics.py`:

- `duration_s` – wall time of the process.
- `cpu_s` – user + system CPU time of the process tree (getrusage).
- `peak_rss_mb` – largest sum of RSS over the process tree, sampled every
  100 ms.
- `input_bytes`, `throughput_mb_s` – size of the files the pipeline reads,
  and that size divided by the duration.

`runners/report.py` turns the JSON into a Markdown table of medians.

## Validation

`runners/validate_results.py` compares every engine's query result with
the first engine's (same columns, same rows by key, numbers within a
relative tolerance) and checks each engine's Parquet from the write
benchmark against the schema and the CSV row counts.
