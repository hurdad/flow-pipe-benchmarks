"""Run a benchmark on one or more engines and record the results.

    python -m runners.run_benchmark --benchmark tpch-q6 --engine all --scale 1

For every engine and cache mode: build the command (runners.engines), do
the warmup runs, then the measured runs, each with its outputs removed
first. A run that exits non-zero stops the benchmark. Results go to
results/sf<N>/<benchmark>-<engine>-<cache>.json; engine logs next to them.

Cache modes (--cache, default both):
  warm  the inputs are in the page cache (the warmup runs read them);
  cold  the inputs are evicted from the page cache before every measured
        run (runners.page_cache). Engine binaries and libraries stay
        cached: this measures reading the data from disk, not process
        start-up from disk.
"""

from __future__ import annotations

import argparse
import json
import platform
import shutil
import statistics
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

import yaml

from runners import engines, page_cache
from runners.collect_metrics import run_command_with_metrics
from runners.tpch import REPO_ROOT, Layout


def resolve_benchmark_path(benchmark: str) -> Path:
    candidate = Path(benchmark)
    if candidate.exists():
        return candidate
    return REPO_ROOT / "benchmarks" / f"{benchmark}.yaml"


def load_benchmark(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def _remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def _version(command: list[str]) -> str:
    try:
        out = subprocess.run(command, capture_output=True, text=True, timeout=120)
        text = (out.stdout or out.stderr).strip().splitlines()
        return text[0] if text else ""
    except (OSError, subprocess.SubprocessError):
        return ""


def engine_version(engine: str, settings: engines.Settings) -> str:
    if engine == "duckdb":
        return _version([sys.executable, "-c", "import duckdb; print('duckdb', duckdb.__version__)"])
    if engine == "spark":
        return _version([sys.executable, "-c", "import pyspark; print('pyspark', pyspark.__version__)"])
    image = Path("/opt/flow-pipe/VERSION")
    return image.read_text().strip() if image.exists() else "flow-pipe (" + settings.flowpipe_bin + ")"


def summarize(results: list[dict]) -> dict:
    def med(key):
        values = [r[key] for r in results if r.get(key) is not None]
        return statistics.median(values) if values else None

    return {k: med(k) for k in ("duration_s", "cpu_s", "peak_rss_mb", "throughput_mb_s")}


CACHE_MODES = ("warm", "cold")


def run_engine(
    benchmark: dict,
    name: str,
    engine: str,
    settings: engines.Settings,
    out_dir: Path,
    timeout_s: float,
    cache: str = "warm",
) -> dict:
    if cache not in CACHE_MODES:
        raise ValueError(f"unknown cache mode {cache!r}")
    pipeline = benchmark["pipeline"]
    cmd = engines.build(engine, pipeline, settings)
    missing = [str(p) for p in cmd.inputs if not p.exists()]
    if missing:
        raise FileNotFoundError(f"{engine}/{pipeline}: input missing: {', '.join(missing)}")

    runs = benchmark.get("runs", {})
    warmup, measured = int(runs.get("warmup", 0)), int(runs.get("measured", 1))
    log_dir = out_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    results = []
    for i in range(warmup + measured):
        kind = "warmup" if i < warmup else "run"
        for out in cmd.outputs:
            _remove(out)
            out.parent.mkdir(parents=True, exist_ok=True)
        for d in cmd.output_dirs:
            d.mkdir(parents=True, exist_ok=True)
        settings.layout.tmp_dir.mkdir(parents=True, exist_ok=True)
        if kind == "run" and cache == "cold":
            page_cache.evict(cmd.inputs)
        resident = page_cache.resident_fraction(cmd.inputs)
        if kind == "run" and cache == "cold" and resident > 0.01:
            raise RuntimeError(f"{engine} {name}: inputs still {resident:.0%} cached after eviction")
        log = log_dir / f"{name}-{engine}-{cache}-{kind}{i - warmup if i >= warmup else i}.log"
        print(f"[{engine}] {name} {cache} {kind} {i + 1}/{warmup + measured} ...", flush=True)
        m = run_command_with_metrics(cmd.command, cmd.inputs, env=cmd.env, timeout_s=timeout_s, log_path=log)
        print(
            f"[{engine}]   exit {m.return_code}  {m.duration_s:.2f} s  cpu {m.cpu_s:.1f} s  "
            f"peak {m.peak_rss_mb:.0f} MB  inputs cached before: {resident:.0%}",
            flush=True,
        )
        if m.return_code != 0:
            tail = log.read_text(errors="replace").splitlines()[-30:]
            # -9: SIGKILL, which is what the kernel's OOM killer sends when
            # the container reaches its memory limit.
            why = " (killed: out of memory?)" if m.return_code == -9 else ""
            raise RuntimeError(
                f"{engine} {name} exited {m.return_code}{why} after {m.duration_s:.1f} s, peak "
                f"{m.peak_rss_mb:.0f} MB; log {log}:\n" + "\n".join(tail)
            )
        if kind == "run":
            results.append({**asdict(m), "inputs_cached_before": round(resident, 4)})

    output_bytes = sum(
        f.stat().st_size for out in cmd.outputs for f in ([out] if out.is_file() else out.rglob("*")) if f.is_file()
    )
    return {
        "benchmark": name,
        "engine": engine,
        "engine_version": engine_version(engine, settings),
        "pipeline": pipeline,
        "cache": cache,
        "scale": settings.layout.scale,
        "threads": settings.threads,
        "command": cmd.command,
        "env": cmd.env,
        "outputs": [str(o) for o in cmd.outputs],
        "output_bytes": output_bytes,
        "host": {"machine": platform.machine(), "python": platform.python_version()},
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "results": results,
        "median": summarize(results),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run a benchmark")
    parser.add_argument(
        "--benchmark", required=True, action="append", help="Benchmark name or path (repeatable), or 'all'"
    )
    parser.add_argument(
        "--engine", required=True, action="append", help="flowpipe, duckdb, spark (repeatable), or 'all'"
    )
    parser.add_argument("--scale", default="1", help="TPC-H scale factor (default 1)")
    parser.add_argument("--data-dir", default="data/tpch", help="Root of the TPC-H data (default data/tpch)")
    parser.add_argument("--results-dir", default="results", help="Where result JSON goes (default results)")
    parser.add_argument(
        "--threads",
        type=int,
        default=engines.default_threads(),
        help="Threads for every engine (default: CPUs available)",
    )
    parser.add_argument("--warmup", type=int, help="Override warmup runs")
    parser.add_argument("--measured", type=int, help="Override measured runs")
    parser.add_argument(
        "--cache",
        choices=("warm", "cold", "both"),
        default="both",
        help="Page-cache state of the inputs for measured runs (default both)",
    )
    parser.add_argument("--timeout", type=float, default=3600, help="Per-run timeout in seconds")
    parser.add_argument("--flowpipe-bin", default="/opt/flow-pipe/bin/flow_runtime")
    parser.add_argument("--spark-submit", default="spark-submit")
    parser.add_argument("--spark-driver-memory", default="16g")
    parser.add_argument("--duckdb-memory-limit", default="")
    args = parser.parse_args(argv)

    names = args.benchmark
    if "all" in names:
        names = sorted(p.stem for p in (REPO_ROOT / "benchmarks").glob("*.yaml"))
    engine_list = list(engines.ENGINES) if "all" in args.engine else args.engine
    for e in engine_list:
        if e not in engines.ENGINES:
            parser.error(f"unknown engine {e!r}")

    layout = Layout(Path(args.data_dir).resolve(), str(args.scale))
    out_dir = Path(args.results_dir).resolve() / f"sf{args.scale}"
    settings = engines.Settings(
        layout=layout,
        threads=args.threads,
        work_dir=out_dir / "generated",
        flowpipe_bin=args.flowpipe_bin,
        spark_submit=args.spark_submit,
        spark_driver_memory=args.spark_driver_memory,
        duckdb_memory_limit=args.duckdb_memory_limit,
    )

    failures: list[str] = []
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in names:
        path = resolve_benchmark_path(name)
        if not path.exists():
            parser.error(f"benchmark not found: {path}")
        benchmark = load_benchmark(path)
        if args.warmup is not None or args.measured is not None:
            runs = dict(benchmark.get("runs", {}))
            if args.warmup is not None:
                runs["warmup"] = args.warmup
            if args.measured is not None:
                runs["measured"] = args.measured
            benchmark["runs"] = runs
        bench_name = benchmark.get("name", path.stem)
        caches = CACHE_MODES if args.cache == "both" else (args.cache,)
        for engine in engine_list:
            for cache in caches:
                target = out_dir / f"{bench_name}-{engine}-{cache}.json"
                try:
                    payload = run_engine(benchmark, bench_name, engine, settings, out_dir, args.timeout, cache)
                except (RuntimeError, TimeoutError) as exc:
                    # Record the failure and go on with the other engines and
                    # benchmarks; the report shows it and the exit code is 1.
                    failures.append(f"{bench_name} {engine} {cache}")
                    print(f"[{engine}] {bench_name} {cache}: FAILED: {exc}", file=sys.stderr, flush=True)
                    payload = {
                        "benchmark": bench_name,
                        "engine": engine,
                        "cache": cache,
                        "scale": settings.layout.scale,
                        "threads": settings.threads,
                        "engine_version": engine_version(engine, settings),
                        "error": str(exc).splitlines()[0],
                        "error_detail": str(exc),
                        "results": [],
                        "median": None,
                    }
                    target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
                    continue
                target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
                print(
                    f"[{engine}] {bench_name} {cache}: median {payload['median']['duration_s']:.2f} s -> {target}",
                    flush=True,
                )
    if failures:
        print("FAILED: " + "; ".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
