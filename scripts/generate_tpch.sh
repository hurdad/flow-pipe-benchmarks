#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: generate_tpch.sh [--scale <factor>] [--chunks <count>] [--jobs <n>] [--output <dir>] [--dbgen-dir <dir>]

Generates TPC-H .tbl files using tpch-dbgen and writes them to an output directory.

Options:
  --scale      Scale factor for data generation. Defaults to 1.
  --chunks     Number of chunks to split the data into. Defaults to 1. Chunked
               tables are written as <table>.tbl.<n>; convert_tbl_to_csv.sh
               joins them into one <table>.csv.
  --jobs       Chunks generated at the same time. Defaults to the number of
               CPUs (nproc).
  --output     Output directory for .tbl files. Defaults to data/tpch/sf<scale>.
  --dbgen-dir  Directory containing the tpch-dbgen source/build. Defaults to third_party/tpch-dbgen.
  -h, --help   Show this help message.
USAGE
}

scale_factor="1"
# tpch-dbgen pinned to a known commit (github.com/electrum/tpch-dbgen).
dbgen_repo="https://github.com/electrum/tpch-dbgen.git"
dbgen_commit="32f1c1b92d1664dba542e927d23d86ffa57aa253"
chunks="1"
jobs=""
output_dir=""
dbgen_dir=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --scale)
      scale_factor="$2"
      shift 2
      ;;
    --output)
      output_dir="$2"
      shift 2
      ;;
    --chunks)
      chunks="$2"
      shift 2
      ;;
    --jobs)
      jobs="$2"
      shift 2
      ;;
    --dbgen-dir)
      dbgen_dir="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage
      exit 1
      ;;
  esac
 done

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd "$script_dir/.." && pwd)

if [[ -z "$output_dir" ]]; then
  output_dir="$repo_root/data/tpch/sf${scale_factor}"
fi

if [[ -z "$dbgen_dir" ]]; then
  dbgen_dir="$repo_root/third_party/tpch-dbgen"
fi

jobs=${jobs:-$(nproc)}
if ! [[ "$jobs" =~ ^[0-9]+$ ]] || [[ "$jobs" -lt 1 ]]; then
  echo "Jobs must be a positive integer (got: $jobs)" >&2
  exit 1
fi
if ! [[ "$chunks" =~ ^[0-9]+$ ]] || [[ "$chunks" -lt 1 ]]; then
  echo "Chunks must be a positive integer (got: $chunks)" >&2
  exit 1
fi

mkdir -p "$output_dir"

if [[ ! -x "$dbgen_dir/dbgen" ]]; then
  if [[ ! -d "$dbgen_dir" ]]; then
    echo "Cloning tpch-dbgen into $dbgen_dir"
    git clone "$dbgen_repo" "$dbgen_dir"
    git -C "$dbgen_dir" checkout --quiet "$dbgen_commit"
  fi

  echo "Building tpch-dbgen"
  # dbgen is pre-C99 code (K&R prototypes); GCC 15+ defaults to C23,
  # where f() means "no arguments", and rejects it. _DEFAULT_SOURCE
  # declares strdup() despite its _POSIX_SOURCE.
  (cd "$dbgen_dir" && make -j"$(nproc)" CC="gcc -std=gnu17 -D_DEFAULT_SOURCE")
fi

if [[ ! -x "$dbgen_dir/dbgen" ]]; then
  echo "dbgen not found after build: $dbgen_dir/dbgen" >&2
  exit 1
fi

mkdir -p "$output_dir"
# Scratch space on the output's filesystem: the chunks are as big as the
# data set, and moving them into place is then a rename, not a copy.
tmp_dir=$(mktemp -d "$output_dir/.dbgen.XXXXXX")
cleanup() {
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

# Each chunk runs in its own work directory, in parallel (dbgen is
# single-threaded). Chunked tables come out as <table>.tbl.<n>; nation and
# region are not chunked and are kept from chunk 1.
generate_chunk() {
  local chunk_index="$1"
  local work="$tmp_dir/chunk-$chunk_index"
  mkdir -p "$work"
  cp "$dbgen_dir/dists.dss" "$work/"
  if [[ "$chunks" -gt 1 ]]; then
    (cd "$work" && "$dbgen_dir/dbgen" -s "$scale_factor" -f -C "$chunks" -S "$chunk_index") >"$work/dbgen.log" 2>&1
  else
    (cd "$work" && "$dbgen_dir/dbgen" -s "$scale_factor" -f) >"$work/dbgen.log" 2>&1
  fi
}

pids=()
for ((chunk_index=1; chunk_index<=chunks; chunk_index++)); do
  while [[ $(jobs -rp | wc -l) -ge $jobs ]]; do
    wait -n
  done
  generate_chunk "$chunk_index" &
  pids+=($!)
done
failed=0
for pid in "${pids[@]}"; do
  wait "$pid" || failed=1
done
if [[ "$failed" -ne 0 ]]; then
  cat "$tmp_dir"/chunk-*/dbgen.log >&2
  echo "dbgen failed" >&2
  exit 1
fi

shopt -s nullglob
for ((chunk_index=1; chunk_index<=chunks; chunk_index++)); do
  work="$tmp_dir/chunk-$chunk_index"
  for f in "$work"/*.tbl "$work"/*.tbl.*; do
    name=$(basename "$f")
    if [[ "$chunk_index" -gt 1 && "$name" == *.tbl ]]; then
      continue  # nation/region: identical in every chunk
    fi
    chmod 644 "$f"
    mv "$f" "$output_dir/"
  done
done

count=$(find "$output_dir" -maxdepth 1 -name '*.tbl*' | wc -l)
if [[ "$count" -eq 0 ]]; then
  echo "No .tbl files generated." >&2
  exit 1
fi
cat <<EOF
TPC-H SF$scale_factor generated at: $output_dir ($count files, $chunks chunk(s))
To convert to CSV:
  $script_dir/convert_tbl_to_csv.sh --input "$output_dir" --output "$output_dir"
EOF
