#!/usr/bin/env bash
set -euo pipefail
fq=$(realpath "$1")
work=$2
fixture=$(realpath "$(dirname "$(realpath "$0")")")
mkdir -- "$work"
work=$(realpath "$work")
query=(--group region,bucket --agg rows=count --agg valid=count:amount --agg total=sum:amount --agg mean=avg:amount
  --agg positive=count:amount'>'0 --agg gain=sum:amount'>'0 --agg gain_mean=avg:amount'>'0
  --agg missing=count:amount'<='0)
"$fq" pack --input "$fixture/fixture.tsv" --output "$work/rows.fqbatch" --batch-rows 3
"$fq" unpack --input "$work/rows.fqbatch" > "$work/rows.tsv"
cmp "$fixture/fixture.tsv" "$work/rows.tsv"
"$fq" run --input "$work/rows.fqbatch" --work "$work/memory" --budget 1048576 --partitions 5 --fan-in 3 "${query[@]}" | tee "$work/memory.status"
"$fq" run --input "$work/rows.fqbatch" --work "$work/external" --budget 512 --partitions 5 --fan-in 3 "${query[@]}" | tee "$work/external.status"
"$fq" export --work "$work/memory" > "$work/memory.tsv"
"$fq" export --work "$work/external" > "$work/external.tsv"
cmp "$fixture/expected.tsv" "$work/memory.tsv"
cmp "$work/memory.tsv" "$work/external.tsv"
cmp "$work/memory/final.fqresult" "$work/external/final.fqresult"
"$fq" verify --work "$work/external"
"$fq" reconcile --work "$work/external"
run=$(find "$work/external" -maxdepth 1 -name 'src-*.fqspill' -print | sort | head -1)
test -n "$run"
"$fq" read-run --input "$run" > "$work/first-run.tsv"
"$fq" export --input "$work/external/final.fqresult" > "$work/final.tsv"
cmp "$work/final.tsv" "$work/external.tsv"
printf 'input=%s\nspill=%s\nresult=%s\n' "$work/rows.fqbatch" "$run" "$work/external/final.fqresult"
