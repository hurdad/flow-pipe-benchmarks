# Fairness Policy

The suite compares engines on the same work. What is held equal, and what
is not, is listed here so results can be read correctly.

## Held equal

- **Inputs.** Every engine reads the same files: the pipe-delimited CSV
  from dbgen (write benchmark) and one canonical Parquet copy of each
  table (`scripts/prepare_parquet.py`, Snappy, 1M-row row groups) for the
  queries. Column types come from `schemas/tpch.yaml` for every engine;
  nothing is type-inferred.
- **Work.** The same query logic per engine (Q1, Q6, Q14 as in the TPC-H
  specification). Query results are written as CSV with a header by every
  engine; the write benchmark writes Snappy Parquet.
- **Resources.** One container with fixed `--cpus` and `--memory`, and
  the same thread count for every engine (`--threads`): Spark
  `local[N]` with `spark.sql.shuffle.partitions=N`, DuckDB
  `SET threads = N`, flow-pipe `OMP_NUM_THREADS=N` (Arrow's CPU pool,
  used by the CSV reader and Acero).
- **Measurement.** Wall time of the whole process, CPU time of the
  process tree, peak RSS of the process tree. Outputs are deleted before
  each run.
- **Cache state.** Every benchmark is measured twice, as separate
  results:
  - *warm*: a warmup run reads the inputs first, so they come from the
    page cache;
  - *cold*: the input files are evicted from the page cache
    (`posix_fadvise(DONTNEED)`) before every measured run, and the run
    fails if more than 1% of them is still cached. Only the data is
    evicted: engine binaries, jars and libraries stay cached, so this
    measures reading data from disk, not starting the engine from disk.
  On a fast NVMe disk the two are close; on network or spinning storage
  they are not.
- **Correctness.** A run only counts if `runners/validate_results.py`
  passes: engines must agree on every query result (relative tolerance
  1e-9; engines add doubles in different orders) and every engine's
  Parquet must have the TPC-H types and row counts.

## Known differences

- **Start-up.** Times include process start-up: about a second or more
  for Spark's JVM and a fraction of a second for Python + DuckDB. At SF1
  this is a visible share of short queries; at SF10 much less so.
- **flow-pipe materializes the input table.** A flow-pipe transform turns
  one payload into one payload and has no end-of-input hook, so the query
  flows pass the whole (column-pruned) table to the Acero stage as one
  payload. DuckDB and Spark stream. flow-pipe's peak RSS is therefore
  higher, and grows with the scale factor.
- **Output layout.** Spark writes a directory of part files (one for the
  tiny query results; several for the write benchmark), DuckDB and
  flow-pipe one file per table. Output sizes are reported, not normalized.
- **Spark CSV reading.** Spark's CSV reader runs in `FAILFAST` mode, so a
  malformed row fails the run instead of being dropped silently.

## Practical guidance

- Run on an otherwise idle host. Record the machine (`configs/hardware/`).
- Do not tune one engine without recording it in the repo.
- Keep the result JSON: it records versions, threads, commands and every
  run, not only the median.
