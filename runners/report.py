"""Summarize results/sf<N>/*.json as a Markdown table.

python -m runners.report --scale 1 > results/sf1/REPORT.md
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def _fmt(value, spec: str) -> str:
    return "—" if value is None else format(value, spec)


def render(results: list[dict]) -> str:
    """One table per cache mode (warm first), engines fastest-first per benchmark."""
    lines = []
    ok = [r for r in results if r.get("median")]
    first = ok[0] if ok else results[0]
    lines.append(
        f"TPC-H SF{first['scale']}, {first['threads']} threads per engine, "
        f"median of {len(first['results'])} measured runs.\n"
    )
    caches = sorted({r.get("cache", "warm") for r in results}, key=lambda c: (c != "warm", c))
    for cache in caches:
        subset = [r for r in results if r.get("cache", "warm") == cache]
        lines.append(f"### {cache.capitalize()} cache\n")
        lines.append(
            "| Benchmark | Engine | Time (s) | vs fastest | CPU (s) | Peak RSS (MB) | Input MB/s | Output (MB) |"
        )
        lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
        for b in sorted({r["benchmark"] for r in subset}):
            rows = sorted(
                (r for r in subset if r["benchmark"] == b),
                key=lambda r: (r.get("median") is None, r["median"]["duration_s"] if r.get("median") else 0),
            )
            fastest = rows[0]["median"]["duration_s"] if rows[0].get("median") else None
            for r in rows:
                m = r.get("median")
                if not m:
                    lines.append(f"| {b} | {r['engine']} | failed: {r.get('error', '?')} | | | | | |")
                    continue
                lines.append(
                    f"| {b} | {r['engine']} | {_fmt(m['duration_s'], '.2f')} | "
                    f"{m['duration_s'] / fastest:.2f}× | {_fmt(m['cpu_s'], '.1f')} | "
                    f"{_fmt(m['peak_rss_mb'], '.0f')} | {_fmt(m['throughput_mb_s'], '.0f')} | "
                    f"{r.get('output_bytes', 0) / 2**20:.1f} |"
                )
        lines.append("")
    lines.append("Engines: " + "; ".join(sorted({f"{r['engine']}: {r['engine_version']}" for r in results})))
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", default="1")
    parser.add_argument("--results-dir", default="results")
    args = parser.parse_args(argv)
    files = sorted((Path(args.results_dir) / f"sf{args.scale}").glob("*.json"))
    results = [json.loads(f.read_text()) for f in files]
    if not results:
        print(f"no results in {Path(args.results_dir) / f'sf{args.scale}'}", file=sys.stderr)
        return 1
    sys.stdout.write(render(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
