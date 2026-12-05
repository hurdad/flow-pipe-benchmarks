"""Run a command and measure it: wall time, CPU time and peak memory.

Peak RSS is the largest sum of RSS over the process and all its
descendants, sampled every `sample_interval_s` (Spark runs a JVM under
spark-submit; DuckDB runs in a Python child). CPU time is user + system of
the whole process tree, from getrusage(RUSAGE_CHILDREN).
"""

from __future__ import annotations

import json
import os
import resource
import threading
import time
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from pathlib import Path

import psutil


@dataclass
class MetricsResult:
    return_code: int
    duration_s: float
    cpu_s: float
    peak_rss_mb: float
    input_bytes: int
    throughput_mb_s: float | None


def sum_input_bytes(paths: Iterable[os.PathLike]) -> int:
    total = 0
    for path in paths:
        p = Path(path)
        if p.is_dir():
            total += sum(f.stat().st_size for f in p.rglob("*") if f.is_file())
        elif p.exists():
            total += p.stat().st_size
    return total


def _tree_rss(process: psutil.Process) -> int:
    rss = 0
    try:
        procs = [process] + process.children(recursive=True)
    except psutil.Error:
        return 0
    for p in procs:
        try:
            rss += p.memory_info().rss
        except psutil.Error:
            pass
    return rss


def run_command_with_metrics(
    command: list[str],
    input_paths: Iterable[os.PathLike] | None = None,
    env: dict[str, str] | None = None,
    sample_interval_s: float = 0.1,
    timeout_s: float | None = None,
    log_path: Path | None = None,
) -> MetricsResult:
    input_bytes = sum_input_bytes(input_paths or [])
    full_env = dict(os.environ)
    full_env.update(env or {})

    log = open(log_path, "wb") if log_path else None
    try:
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        start = time.perf_counter()
        process = psutil.Popen(command, env=full_env, stdout=log, stderr=log)
        # A thread blocks in waitpid() and stamps the exit time at once, so
        # the wall time is exact rather than rounded up to the sampling
        # interval. The loop below only samples memory.
        exited = threading.Event()
        end = [0.0]

        def _wait() -> None:
            process.wait()
            end[0] = time.perf_counter()
            exited.set()

        waiter = threading.Thread(target=_wait, daemon=True)
        waiter.start()
        peak_rss = 0
        while not exited.is_set():
            peak_rss = max(peak_rss, _tree_rss(process))
            if timeout_s is not None and time.perf_counter() - start > timeout_s:
                for p in process.children(recursive=True) + [process]:
                    try:
                        p.kill()
                    except psutil.Error:
                        pass
                waiter.join()
                raise TimeoutError(f"{command[0]} did not finish in {timeout_s:.0f} s")
            exited.wait(sample_interval_s)
        waiter.join()
        return_code = process.returncode
        duration = max(end[0] - start, 1e-6)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
    finally:
        if log:
            log.close()

    cpu_s = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
    throughput = (input_bytes / (1024 * 1024)) / duration if input_bytes else None
    return MetricsResult(
        return_code=return_code,
        duration_s=duration,
        cpu_s=cpu_s,
        peak_rss_mb=peak_rss / (1024 * 1024),
        input_bytes=input_bytes,
        throughput_mb_s=throughput,
    )


def write_metrics(path: str, payload: dict) -> None:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def main() -> None:
    import argparse
    import shlex

    parser = argparse.ArgumentParser(description="Run a command and collect metrics.")
    parser.add_argument("--command", required=True, help="Command to execute")
    parser.add_argument("--output", required=True, help="Path to JSON output")
    parser.add_argument("--input-path", action="append", default=[], help="Input paths for throughput")
    args = parser.parse_args()
    result = run_command_with_metrics(shlex.split(args.command), args.input_path)
    write_metrics(args.output, {"metrics": asdict(result)})


if __name__ == "__main__":
    main()
