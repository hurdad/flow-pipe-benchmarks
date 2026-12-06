#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: convert_tbl_to_csv.sh --input <tbl_dir> --output <csv_dir> [--input-delim <char>] [--output-delim <char>] [--jobs <n>]

Converts TPC-H .tbl files (pipe-delimited with a trailing delimiter) into
<table>.csv files without the trailing delimiter. The output stays
pipe-delimited by default: TPC-H comments can contain commas, and every
benchmark engine reads '|'.

Options:
  --input         Directory containing .tbl files.
  --output        Directory where converted files will be written.
  --input-delim   Input delimiter character. Defaults to '|'.
  --output-delim  Output delimiter character. Defaults to '|'.
  --jobs          Files converted at the same time. Defaults to nproc.
  -h, --help      Show this help message.
USAGE
}

input_dir=""
output_dir=""
input_delim="|"
output_delim="|"
jobs=$(nproc)

while [[ $# -gt 0 ]]; do
  case "$1" in
    --input)
      input_dir="$2"
      shift 2
      ;;
    --output)
      output_dir="$2"
      shift 2
      ;;
    --input-delim)
      input_delim="$2"
      shift 2
      ;;
    --output-delim)
      output_delim="$2"
      shift 2
      ;;
    --jobs)
      jobs="$2"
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

if [[ -z "$input_dir" || -z "$output_dir" ]]; then
  echo "--input and --output are required." >&2
  usage
  exit 1
fi

if [[ ! -d "$input_dir" ]]; then
  echo "Input directory not found: $input_dir" >&2
  exit 1
fi

if [[ ${#input_delim} -ne 1 || ${#output_delim} -ne 1 ]]; then
  echo "Input/output delimiters must be single characters." >&2
  exit 1
fi

mkdir -p "$output_dir"

shopt -s nullglob

# One awk per input file, run in parallel (--jobs), then the pieces of a
# chunked table (<table>.tbl.<n>) are joined in chunk order.
convert_one() {
  local src="$1" dst="$2"
  if [[ "$input_delim" == "$output_delim" ]]; then
    # Same delimiter: only drop the trailing one (much faster than
    # rebuilding every record).
    sed "s/[$input_delim]\$//" "$src" > "$dst"
  else
    awk -v input_delim="$input_delim" -v output_delim="$output_delim" '
      BEGIN {
        escaped = input_delim
        gsub(/[][\\.^$*+?()|{}]/, "\\\\&", escaped)
        FS = escaped
        OFS = output_delim
      }
      {
        # Drop the trailing delimiter dbgen writes after the last column.
        if (substr($0, length($0), 1) == input_delim) {
          $0 = substr($0, 1, length($0) - 1)
        }
        $1 = $1
        print
      }
    ' "$src" > "$dst"
  fi
}

files=("$input_dir"/*.tbl "$input_dir"/*.tbl.*)
if [[ ${#files[@]} -eq 0 ]]; then
  echo "No .tbl files found in $input_dir" >&2
  exit 1
fi

pids=()
for tbl_file in "${files[@]}"; do
  name=$(basename "$tbl_file")
  while [[ $(jobs -rp | wc -l) -ge $jobs ]]; do
    wait -n
  done
  convert_one "$tbl_file" "$output_dir/${name/.tbl/.csvpart}" &
  pids+=($!)
done
failed=0
for pid in "${pids[@]}"; do
  wait "$pid" || failed=1
done
[[ "$failed" -eq 0 ]] || { echo "conversion failed" >&2; exit 1; }

tables=$(for f in "${files[@]}"; do b=$(basename "$f"); echo "${b%%.tbl*}"; done | sort -u)
for table in $tables; do
  out="$output_dir/$table.csv"
  if [[ -f "$output_dir/$table.csvpart" ]]; then
    mv "$output_dir/$table.csvpart" "$out"
  else
    # Chunk order: <table>.csvpart.1, .2, ... .10 (numeric sort).
    mapfile -t parts < <(ls "$output_dir/$table.csvpart."* | sort -t. -k3,3n)
    cat "${parts[@]}" > "$out"
    rm -f "${parts[@]}"
  fi
  echo "Converted $table -> $out ($(wc -l < "$out") rows)"
done
