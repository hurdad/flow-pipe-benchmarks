from pathlib import Path

import pytest
import yaml

from runners import engines
from runners.tpch import TABLES, Layout, schema


@pytest.fixture
def settings(tmp_path):
    return engines.Settings(layout=Layout(tmp_path / "data", "1"), threads=4, work_dir=tmp_path / "gen")


def test_schema_has_every_table():
    assert sorted(schema()) == sorted(TABLES)
    assert schema()["lineitem"][10] == ("l_shipdate", "date")


def test_layout_paths(tmp_path):
    layout = Layout(tmp_path, "10")
    assert layout.csv("part") == tmp_path / "sf10" / "part.csv"
    assert layout.parquet("part") == tmp_path / "sf10-parquet" / "part.parquet"
    assert layout.out("duckdb", "tpch_q1") == tmp_path / "sf10-out" / "duckdb" / "tpch_q1"


@pytest.mark.parametrize("engine", engines.ENGINES)
@pytest.mark.parametrize("pipeline", engines.PIPELINES)
def test_every_engine_builds_every_pipeline(settings, engine, pipeline):
    cmd = engines.build(engine, pipeline, settings)
    assert cmd.command
    assert cmd.outputs and all(isinstance(o, Path) for o in cmd.outputs)
    expected_inputs = engines.input_paths(settings.layout, pipeline)
    assert cmd.inputs == expected_inputs
    # Every engine writes somewhere of its own.
    assert all(f"/{engine}/" in str(o) for o in cmd.outputs)


def test_output_dirs(settings):
    for engine in ("flowpipe", "duckdb"):
        cmd = engines.build(engine, "csv_to_parquet", settings)
        assert cmd.output_dirs == [settings.layout.out(engine, "csv_to_parquet")]
        assert engines.build(engine, "tpch_q6", settings).output_dirs == []
    assert engines.build("spark", "csv_to_parquet", settings).output_dirs == []


def test_unknown_engine_and_pipeline(settings):
    with pytest.raises(ValueError):
        engines.build("presto", "tpch_q1", settings)
    with pytest.raises(ValueError):
        engines.build("duckdb", "tpch_q99", settings)


def test_query_outputs_are_csv(settings):
    for engine in ("flowpipe", "duckdb"):
        assert engines.output_path(settings.layout, engine, "tpch_q6").name == "result.csv"
    spark = engines.build("spark", "tpch_q6", settings)
    assert spark.command[-2:] == ["--output-format", "csv"]


def test_flowpipe_csv_to_parquet_flow(settings):
    flow = engines.flowpipe_csv_to_parquet_flow(settings.layout, Path("/out"))
    assert flow["name"] == "tpch-csv-to-parquet"
    assert flow["execution"]["mode"] == "EXECUTION_MODE_JOB"
    assert len(flow["stages"]) == 2 * len(TABLES)
    src = flow["stages"][0]
    assert src["type"] == "csv_arrow_source"
    assert src["config"]["parse_options"]["delimiter"] == "|"
    assert src["config"]["read_options"]["column_names"][0] == "l_orderkey"
    assert src["config"]["convert_options"]["column_types"]["l_shipdate"] == {"type": "DATA_TYPE_DATE32"}
    sink = flow["stages"][1]
    assert sink["type"] == "parquet_arrow_sink"
    assert sink["config"]["path"] == "/out/lineitem.parquet"
    # Every queue has exactly one producer and one consumer.
    for q in flow["queues"]:
        assert sum(s.get("output_queue") == q["name"] for s in flow["stages"]) == 1
        assert sum(s.get("input_queue") == q["name"] for s in flow["stages"]) == 1


def test_flowpipe_command_writes_flow_and_sets_threads(settings):
    cmd = engines.build("flowpipe", "csv_to_parquet", settings)
    assert cmd.command[0] == "/opt/flow-pipe/bin/flow_runtime"
    flow_path = Path(cmd.command[1])
    assert yaml.safe_load(flow_path.read_text())["name"] == "tpch-csv-to-parquet"
    assert cmd.env["OMP_NUM_THREADS"] == "4"


@pytest.mark.parametrize("pipeline", engines.QUERY_PIPELINES)
def test_flowpipe_query_templates_render(settings, pipeline):
    cmd = engines.build("flowpipe", pipeline, settings)
    text = Path(cmd.command[1]).read_text()
    assert "${" not in text
    flow = yaml.safe_load(text)
    assert flow["execution"]["mode"] == "EXECUTION_MODE_JOB"
    assert flow["name"]
    assert str(settings.layout.parquet("lineitem")) in text
    assert str(engines.output_path(settings.layout, "flowpipe", pipeline)) in text


def test_duckdb_csv_to_parquet_sql(settings):
    sql = engines.duckdb_csv_to_parquet_sql(settings.layout, Path("/out"))
    assert sql.count("COPY") == len(TABLES)
    assert "delim = '|'" in sql
    assert "'l_shipdate': 'DATE'" in sql
    assert "TO '/out/region.parquet' (FORMAT parquet, COMPRESSION snappy)" in sql


def test_duckdb_query_vars(settings):
    cmd = engines.build("duckdb", "tpch_q14", settings)
    joined = " ".join(cmd.command)
    assert "--threads 4" in joined
    assert f"part={settings.layout.parquet('part')}" in joined


def test_spark_command(settings):
    cmd = engines.build("spark", "csv_to_parquet", settings)
    assert "local[4]" in cmd.command
    assert "spark.sql.shuffle.partitions=4" in cmd.command
    assert cmd.command[cmd.command.index("--delimiter") + 1] == "|"


def test_every_benchmark_definition_loads():
    from runners.run_benchmark import load_benchmark
    from runners.tpch import REPO_ROOT

    files = sorted((REPO_ROOT / "benchmarks").glob("*.yaml"))
    assert len(files) == 4
    for f in files:
        b = load_benchmark(f)
        assert b["pipeline"] in engines.PIPELINES, f
        assert b["name"] and b["description"]
        assert b["runs"]["measured"] >= 1


def test_spill_dirs_are_on_the_data_disk(settings):
    tmp = settings.layout.tmp_dir
    assert tmp == settings.layout.data_dir / "tmp"
    spark = engines.build("spark", "tpch_q1", settings).command
    assert f"spark.local.dir={tmp / 'spark'}" in spark
    duck = engines.build("duckdb", "tpch_q1", settings).command
    assert duck[duck.index("--temp-directory") + 1] == str(tmp / "duckdb")


def test_run_benchmark_records_failures_and_continues(tmp_path, monkeypatch, capsys):
    from runners import run_benchmark

    calls = []

    def fake_run_engine(benchmark, name, engine, settings, out_dir, timeout_s, cache):
        calls.append((engine, cache))
        if engine == "flowpipe":
            raise RuntimeError("flowpipe x exited -9 (killed: out of memory?)\nlog tail")
        return {"median": {"duration_s": 1.0}}

    monkeypatch.setattr(run_benchmark, "run_engine", fake_run_engine)
    monkeypatch.setattr(run_benchmark, "engine_version", lambda engine, settings: engine)
    rc = run_benchmark.main(
        ["--benchmark", "tpch-q6", "--engine", "flowpipe", "--engine", "duckdb", "--results-dir", str(tmp_path)]
    )
    assert rc == 1
    assert calls == [("flowpipe", "warm"), ("flowpipe", "cold"), ("duckdb", "warm"), ("duckdb", "cold")]
    import json

    failed = json.loads((tmp_path / "sf1" / "tpch-q6-flowpipe-warm.json").read_text())
    assert failed["median"] is None and "out of memory" in failed["error"]
    assert "FAILED" in capsys.readouterr().err
