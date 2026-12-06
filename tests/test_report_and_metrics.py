import json
import sys

from runners import collect_metrics, report


def _result(engine, seconds, cache="warm"):
    return {
        "cache": cache,
        "benchmark": "tpch-q6",
        "engine": engine,
        "engine_version": f"{engine} 1",
        "scale": "1",
        "threads": 8,
        "output_bytes": 2**20,
        "results": [{}, {}],
        "median": {"duration_s": seconds, "cpu_s": 3.0, "peak_rss_mb": 100.0, "throughput_mb_s": None},
    }


def test_report_orders_by_time_and_shows_ratio():
    text = report.render([_result("spark", 4.0), _result("duckdb", 1.0)])
    lines = [line for line in text.splitlines() if line.startswith("| tpch-q6")]
    assert "duckdb" in lines[0] and "1.00×" in lines[0]
    assert "spark" in lines[1] and "4.00×" in lines[1]
    assert "—" in lines[0]  # no throughput


def test_report_main(tmp_path, capsys):
    d = tmp_path / "sf1"
    d.mkdir()
    (d / "a.json").write_text(json.dumps(_result("duckdb", 1.0)))
    assert report.main(["--scale", "1", "--results-dir", str(tmp_path)]) == 0
    assert "duckdb" in capsys.readouterr().out
    assert report.main(["--scale", "9", "--results-dir", str(tmp_path)]) == 1


def test_metrics_measures_a_process(tmp_path):
    inp = tmp_path / "in"
    inp.write_bytes(b"x" * 2048)
    log = tmp_path / "log"
    m = collect_metrics.run_command_with_metrics(
        [
            sys.executable,
            "-c",
            "import sys, time; b = bytearray(64 << 20); s = sum(range(2_000_000)); "
            "time.sleep(0.5); print('done'); sys.exit(3)",
        ],
        [inp],
        env={"X": "1"},
        log_path=log,
    )
    assert m.return_code == 3
    assert m.duration_s > 0 and m.cpu_s > 0
    assert m.peak_rss_mb > 32  # the 64 MB buffer, sampled while it lives
    assert m.input_bytes == 2048 and m.throughput_mb_s > 0
    assert "done" in log.read_text()


def test_metrics_timeout(tmp_path):
    import pytest

    with pytest.raises(TimeoutError):
        collect_metrics.run_command_with_metrics([sys.executable, "-c", "import time; time.sleep(30)"], timeout_s=0.5)


def test_sum_input_bytes_directory(tmp_path):
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "a").write_bytes(b"12345")
    assert collect_metrics.sum_input_bytes([tmp_path / "d", tmp_path / "missing"]) == 5


def test_report_has_a_table_per_cache_mode():
    text = report.render([_result("duckdb", 2.0, "cold"), _result("duckdb", 1.0), _result("spark", 3.0, "cold")])
    warm, cold = text.index("### Warm cache"), text.index("### Cold cache")
    assert warm < cold
    cold_rows = [line for line in text[cold:].splitlines() if line.startswith("| tpch-q6")]
    assert "duckdb" in cold_rows[0] and "1.00×" in cold_rows[0] and "1.50×" in cold_rows[1]


def test_metrics_wall_time_is_not_rounded_to_the_sample_interval():
    m = collect_metrics.run_command_with_metrics(
        [sys.executable, "-c", "import time; time.sleep(0.23)"], sample_interval_s=0.2
    )
    assert 0.23 <= m.duration_s < 0.37  # was rounded up to 0.4 before


def test_report_shows_failed_runs_last():
    failed = {
        **_result("flowpipe", 0, "warm"),
        "median": None,
        "results": [],
        "error": "exited -9 (killed: out of memory?)",
    }
    text = report.render([failed, _result("duckdb", 1.0)])
    rows = [line for line in text.splitlines() if line.startswith("| tpch-q6")]
    assert "duckdb" in rows[0] and "1.00×" in rows[0]
    assert "flowpipe" in rows[1] and "failed: exited -9" in rows[1]
