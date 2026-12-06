import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from runners import validate_results as v
from runners.tpch import TABLES, Layout, schema


def t(**cols):
    return pa.table(cols)


def test_equal_within_tolerance_and_order_independent():
    a = t(k=["A", "B"], x=[1.0, 2.0])
    b = t(k=["B", "A"], x=[2.0 * (1 + 1e-12), 1.0])
    assert v.compare_tables(a, b, ["k"], 1e-9) == []


def test_value_difference_reported():
    assert v.compare_tables(t(x=[1.0]), t(x=[1.1]), [], 1e-9)


def test_column_and_row_mismatch():
    assert "columns differ" in v.compare_tables(t(x=[1.0]), t(y=[1.0]), [], 1e-9)[0]
    assert "row counts differ" in v.compare_tables(t(x=[1.0]), t(x=[1.0, 2.0]), [], 1e-9)[0]


def test_int_vs_float_and_string_types_normalized():
    a = t(n=pa.array([3], pa.int32()), s=pa.array(["x"], pa.large_string()))
    b = t(n=pa.array([3], pa.int64()), s=pa.array(["x"], pa.string()))
    assert v.compare_tables(a, b, [], 1e-9) == []


def test_nulls():
    assert v.compare_tables(t(x=[None]), t(x=[None]), [], 1e-9) == []
    assert v.compare_tables(t(x=[None, 1.0]), t(x=[1.0, 1.0]), [], 1e-9)


def test_read_result_file_and_spark_dir(tmp_path):
    (tmp_path / "r.csv").write_text("a,b\n1,x\n")
    assert v.read_result(tmp_path / "r.csv").num_rows == 1
    d = tmp_path / "spark"
    d.mkdir()
    (d / "part-00000-x.csv").write_text("a,b\n1,x\n")
    (d / "part-00001-x.csv").write_text("a,b\n2,y\n")
    (d / "_SUCCESS").write_text("")
    assert v.read_result(d).num_rows == 2


def _write_engine_output(layout, engine, rows=1, break_type=False):
    out = layout.out(engine, "csv_to_parquet")
    out.mkdir(parents=True, exist_ok=True)
    for table in TABLES:
        arrays, names = [], []
        for col, typ in schema()[table]:
            names.append(col)
            if typ == "date":
                arrays.append(pa.array([datetime.date(1995, 1, 1)] * rows, pa.date32()))
            elif typ == "int32":
                arrays.append(pa.array([1] * rows, pa.int64() if break_type else pa.int32()))
            elif typ == "int64":
                arrays.append(pa.array([1] * rows, pa.int64()))
            elif typ == "double":
                arrays.append(pa.array([1.0] * rows, pa.float64()))
            else:
                arrays.append(pa.array(["s"] * rows, pa.string()))
        pq.write_table(pa.table(arrays, names=names), out / f"{table}.parquet")


def test_check_csv_to_parquet(tmp_path):
    layout = Layout(tmp_path, "1")
    rows = {table: 1 for table in TABLES}
    _write_engine_output(layout, "duckdb")
    assert v.check_csv_to_parquet(layout, "duckdb", rows) == []
    rows["nation"] = 25
    assert any("nation: 1 rows" in p for p in v.check_csv_to_parquet(layout, "duckdb", rows))
    _write_engine_output(layout, "flowpipe", break_type=True)
    problems = v.check_csv_to_parquet(layout, "flowpipe", {table: 1 for table in TABLES})
    assert any("l_linenumber: type int64" in p for p in problems)
    spark_problems = v.check_csv_to_parquet(layout, "spark", rows)
    assert spark_problems and "no output" in spark_problems[0]


def test_validate_queries_end_to_end(tmp_path, capsys):
    layout = Layout(tmp_path, "1")
    for engine, value in (("flowpipe", "16.38"), ("duckdb", "16.38"), ("spark", "16.39")):
        out = v.engines.output_path(layout, engine, "tpch_q14")
        if engine == "spark":
            out.mkdir(parents=True)
            (out / "part-0.csv").write_text(f"promo_revenue\n{value}\n")
        else:
            out.parent.mkdir(parents=True)
            out.write_text(f"promo_revenue\n{value}\n")
    assert v.validate(layout, ["tpch_q14"], ["flowpipe", "duckdb"], 1e-9)
    assert not v.validate(layout, ["tpch_q14"], ["flowpipe", "spark"], 1e-9)
    assert "FAIL" in capsys.readouterr().out


def test_validate_fails_when_nothing_found(tmp_path, capsys):
    assert not v.validate(Layout(tmp_path, "1"), ["tpch_q6"], ["duckdb", "spark"], 1e-9)
    out = capsys.readouterr().out
    assert "skipped" in out and "nothing to validate" in out


def test_count_csv_rows(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("a|b\nc|d\n")
    assert v.count_csv_rows(p) == 2
    p.write_text("a|b\nc|d")  # no final newline
    assert v.count_csv_rows(p) == 2
    p.write_text("")
    assert v.count_csv_rows(p) == 0


def test_unreadable_parquet_is_a_problem_not_a_crash(tmp_path):
    layout = Layout(tmp_path, "1")
    _write_engine_output(layout, "flowpipe")
    out = v.engines.output_path(layout, "flowpipe", "csv_to_parquet")
    (out / "lineitem.parquet").write_bytes(b"PAR1 truncated by an OOM kill")
    problems = v.check_csv_to_parquet(layout, "flowpipe", {table: 1 for table in TABLES})
    assert any("lineitem: unreadable output" in p for p in problems)
    assert len(problems) == 1


@pytest.mark.parametrize("bad", [pa.int64()])
def test_normalize_keeps_names(bad):
    tbl = v._normalize(pa.table({"a": pa.array([1], bad)}))
    assert tbl.column_names == ["a"]
