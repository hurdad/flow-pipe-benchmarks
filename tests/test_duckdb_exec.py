import pytest

from runners import duckdb_exec


def test_render_substitutes():
    assert duckdb_exec.render("SELECT '${a}'", {"a": "x"}) == "SELECT 'x'"


def test_render_missing_variable_fails():
    with pytest.raises(KeyError):
        duckdb_exec.render("SELECT '${a}'", {})


def test_bad_var_argument():
    with pytest.raises(SystemExit):
        duckdb_exec.main(["--sql", "x.sql", "--var", "novalue"])


def test_runs_sql(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    out = tmp_path / "o.csv"
    sql = tmp_path / "q.sql"
    sql.write_text("COPY (SELECT 42 AS answer) TO '${output}' (FORMAT csv, HEADER true);")
    assert duckdb_exec.main(["--sql", str(sql), "--threads", "1", "--var", f"output={out}"]) == 0
    assert out.read_text().splitlines() == ["answer", "42"]
    assert duckdb.__version__
