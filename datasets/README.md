# Datasets

TPC-H, generated locally with tpch-dbgen at a chosen scale factor (default
1). Metadata is in `datasets/manifest.yaml`, the schema in
`schemas/tpch.yaml`.

```bash
scripts/generate_tpch.sh --scale 1
scripts/convert_tbl_to_csv.sh --input data/tpch/sf1 --output data/tpch/sf1
python scripts/prepare_parquet.py --scale 1
```

`convert_tbl_to_csv.sh` removes dbgen's trailing `|` and keeps the data
pipe-delimited (TPC-H comments contain commas). `prepare_parquet.py`
writes the canonical Parquet copy every query reads.

| Path | Contents |
|---|---|
| `data/tpch/sf<N>/<table>.csv` | CSV, input of the write benchmark |
| `data/tpch/sf<N>-parquet/<table>.parquet` | canonical Parquet, input of the queries |
| `data/tpch/sf<N>-out/<engine>/<pipeline>/` | each engine's output |

`--data-dir` (and `DATA_DIR` for docker compose) moves all of it, e.g.
to a larger disk. `--chunks` on `generate_tpch.sh` generates very large
scales in parallel pieces; the benchmarks read the unchunked layout.
