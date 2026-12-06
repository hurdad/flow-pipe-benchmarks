import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_convert_strips_trailing_delimiter_keeps_pipes(tmp_path):
    (tmp_path / "t.tbl").write_text("1|a, b|1996-01-02|\n2|c|1997-03-04|\n")
    subprocess.run(
        ["bash", str(ROOT / "scripts" / "convert_tbl_to_csv.sh"), "--input", str(tmp_path), "--output", str(tmp_path)],
        check=True,
        capture_output=True,
    )
    assert (tmp_path / "t.csv").read_text() == "1|a, b|1996-01-02\n2|c|1997-03-04\n"


def test_prepare_parquet_types(tmp_path):
    import pyarrow.parquet as pq

    from runners.tpch import Layout

    layout = Layout(tmp_path, "1")
    layout.csv_dir.mkdir(parents=True)
    layout.csv("region").write_text("0|AFRICA|lar deposits, blithely\n1|AMERICA|hs use ironic\n")
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "prepare_parquet.py"),
            "--data-dir",
            str(tmp_path),
            "--scale",
            "1",
            "--tables",
            "region",
        ],
        check=True,
        capture_output=True,
    )
    t = pq.read_table(layout.parquet("region"))
    assert t.num_rows == 2
    assert str(t.schema.field("r_regionkey").type) == "int64"
    assert t["r_comment"][0].as_py() == "lar deposits, blithely"


def test_convert_joins_chunks_in_order(tmp_path):
    for i, rows in ((1, "1|a|\n2|b|\n"), (2, "3|c|\n"), (10, "4|d|\n")):
        (tmp_path / f"t.tbl.{i}").write_text(rows)
    (tmp_path / "n.tbl").write_text("0|x|\n")
    subprocess.run(
        [
            "bash",
            str(ROOT / "scripts" / "convert_tbl_to_csv.sh"),
            "--input",
            str(tmp_path),
            "--output",
            str(tmp_path),
            "--jobs",
            "2",
        ],
        check=True,
        capture_output=True,
    )
    assert (tmp_path / "t.csv").read_text() == "1|a\n2|b\n3|c\n4|d\n"
    assert (tmp_path / "n.csv").read_text() == "0|x\n"
    assert not list(tmp_path.glob("*.csvpart*"))
