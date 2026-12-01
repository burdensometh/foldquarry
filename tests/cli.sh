#!/usr/bin/env bash
set -euo pipefail
fq=$1
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
printf 'k:text\tv:int\nb\t5\na\t10\na\t\\N\nb\t7\n\\N\t0\nc\t\\N\n' > input.tsv
"$fq" pack --input input.tsv --output input.fqbatch --batch-rows 2
"$fq" unpack --input input.fqbatch > unpacked.tsv
cmp input.tsv unpacked.tsv
query=(--group k --agg n=count --agg present=count:v --agg s=sum:v --agg a=avg:v)
"$fq" run --work mem --input input.fqbatch --budget 8192 --partitions 3 --fan-in 2 "${query[@]}" > mem.status
"$fq" run --work disk --input input.fqbatch --budget 210 --partitions 3 --fan-in 2 "${query[@]}" > disk.status
grep -Fx 'flushes=0' mem.status
grep -Eq '^flushes=[1-9]' disk.status
"$fq" export --work mem > mem.tsv
"$fq" export --work disk > disk.tsv
"$fq" export --input disk/final.fqresult > file.tsv
cmp mem.tsv disk.tsv
cmp disk.tsv file.tsv
cmp mem/final.fqresult disk/final.fqresult
printf 'k\tn\tpresent\ts\ta\n\\N\t1\t1\t0\t0/1\na\t2\t1\t10\t10/1\nb\t2\t2\t12\t6/1\nc\t1\t0\t\\N\t\\N\n' > expected
cmp expected disk.tsv
"$fq" read-run --input "$(find disk -name 'src-1-*.fqspill')" > partial.tsv
"$fq" verify --work disk | grep 'registered_rows=6'
"$fq" reconcile --work disk | grep 'rows=6 batches=3 groups=4'
if "$fq" reconcile --work disk --max-rows 3; then
    echo 'reconciliation exceeded configured row limit' >&2
    exit 1
fi
"$fq" export --work disk --from-cell b --limit 1 > bounded.tsv
sed -n '1p;4p' expected > bounded.expected
cmp bounded.expected bounded.tsv

set +e
"$fq" run --work interrupted-init --input input.fqbatch "${query[@]}" --fault after-input-snapshot:1:exit
rc=$?
set -e
test "$rc" -eq 86
test -f interrupted-init/input.fqbatch
test ! -e interrupted-init/manifest.fqstate
printf 'k:text\tv:int\nx\t99\n' > other.tsv
"$fq" pack --input other.tsv --output other.fqbatch
if "$fq" run --work interrupted-init --input other.fqbatch "${query[@]}"; then
    echo 'initialization reused a snapshot for a different input' >&2
    exit 1
fi
"$fq" run --work interrupted-init --input input.fqbatch "${query[@]}"
cmp mem/final.fqresult interrupted-init/final.fqresult

for event in after-source-record:1 after-source-write:2 after-ingest-commit:1 after-merge-write:1 after-result-write:1 after-result-commit:1; do
    set +e
    "$fq" run --work "$event" --input input.fqbatch --budget 210 --partitions 3 --fan-in 2 \
        "${query[@]}" --fault "$event:exit"
    rc=$?
    set -e
    test "$rc" -eq 86
    "$fq" inspect --work "$event" > inspect
    if [[ $event = after-result-commit:1 ]]; then
        grep -Fx 'phase=complete' inspect
        "$fq" export --work "$event" > after.tsv
        cmp after.tsv expected
    else
        if "$fq" export --work "$event" > unexpected.tsv; then
            echo "uncommitted output exposed after $event" >&2
            exit 1
        fi
        if [[ $event = after-result-write:1 ]]; then
            "$fq" verify --work "$event" | grep '^unregistered=final.fqresult$'
        fi
    fi
    "$fq" resume --work "$event" > resumed
    "$fq" resume --work "$event" > resumed-again
    cmp resumed resumed-again
    "$fq" export --work "$event" > after.tsv
    cmp after.tsv expected
done

cp -a disk corrupted
truncate -s -1 corrupted/final.fqresult
if "$fq" verify --work corrupted; then
    echo 'corrupt trailer accepted' >&2
    exit 1
fi

# ROLLUP: hierarchy levels, NULL vs omitted distinction, memory/external equivalence.
"$fq" run --work roll-mem --input input.fqbatch --budget 8192 --partitions 3 --fan-in 2 \
  --group k --agg n=count --agg s=sum:v --rollup > /dev/null
"$fq" run --work roll-disk --input input.fqbatch --budget 210 --partitions 3 --fan-in 2 \
  --group k --agg n=count --agg s=sum:v --rollup > /dev/null
cmp roll-mem/final.fqresult roll-disk/final.fqresult
"$fq" export --work roll-disk > rollup.tsv
printf 'k\t__level\tn\ts\n*\t0\t6\t22\n\\N\t1\t1\t0\na\t1\t2\t10\nb\t1\t2\t12\nc\t1\t1\t\\N\n' > rollup.expected
cmp rollup.expected rollup.tsv
"$fq" reconcile --work roll-disk | grep -q 'groups=5'
if "$fq" run --work roll-global --input input.fqbatch --group - --agg n=count --rollup; then
    echo 'rollup accepted a global (keyless) query' >&2
    exit 1
fi
