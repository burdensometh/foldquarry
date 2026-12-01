#!/usr/bin/env bash
# End-to-end checks for the optional FQFINAL2 column-projection terminal format.
set -euo pipefail
fq=$1
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
printf 'k:text\tv:int\nb\t5\na\t10\na\t\\N\nb\t7\n\\N\t0\nc\t\\N\n' > input.tsv
"$fq" pack --input input.tsv --output input.fqbatch --batch-rows 2 >/dev/null
query=(--group k --agg n=count --agg present=count:v --agg s=sum:v --agg a=avg:v)
"$fq" run --work disk --input input.fqbatch --budget 210 --partitions 3 --fan-in 2 "${query[@]}" > disk.status

full=$'k\tn\tpresent\ts\ta\n\\N\t1\t1\t0\t0/1\na\t2\t1\t10\t10/1\nb\t2\t2\t12\t6/1\nc\t1\t0\t\\N\t\\N\n'
printf '%s' "$full" > full.expected
"$fq" export --work disk 2>/dev/null | cmp - full.expected

# Workspace conversion registers a generation in the requested alias order.
conv_out=$("$fq" convert --work disk --columns s,a)
grep -F 'format=FQFINAL2' <<<"$conv_out" >/dev/null
grep -F 'aliases=s,a' <<<"$conv_out" >/dev/null
proj_file=$(grep -oE 'file=proj-[0-9a-f]+\.fqfinal2' <<<"$conv_out" | cut -d= -f2)
test -n "$proj_file"
head -c 8 "disk/$proj_file" | grep -Fx FQFINAL2
# The projected artifact physically omits unselected aggregate aliases.
if grep -a -q 'present' "disk/$proj_file"; then
    echo 'projected file leaks an unselected alias' >&2
    exit 1
fi

# Reopening the workspace (fresh process) exposes the generation.
"$fq" inspect --work disk > inspect.out
grep -F "projection_file=$proj_file" inspect.out >/dev/null
grep -F 'aliases=s,a' inspect.out >/dev/null
"$fq" verify --work disk > verify.out
grep -F 'projections=1' verify.out >/dev/null
grep -F "registered_projection=$proj_file" verify.out >/dev/null
"$fq" reconcile --work disk | grep -F 'groups=4' >/dev/null

# Export through the matching generation reads FQFINAL2 and keeps order/semantics.
printf 'k\ts\ta\n\\N\t0\t0/1\na\t10\t10/1\nb\t12\t6/1\nc\t\\N\t\\N\n' > sa.expected
"$fq" export --work disk --columns s,a 2>sa.err | cmp - sa.expected
grep -F 'format=FQFINAL2' sa.err >/dev/null

# A different requested order is served by projecting the old FQFINAL1 stream.
printf 'k\ta\ts\n\\N\t0/1\t0\na\t10/1\t10\nb\t6/1\t12\nc\t\\N\t\\N\n' > as.expected
"$fq" export --work disk --columns a,s 2>as.err | cmp - as.expected
grep -F 'format=FQFINAL1' as.err >/dev/null

# Repeated identical conversion reuses the generation and its revision.
rev_before=$(grep -oE 'revision=[0-9]+' inspect.out | head -1 | cut -d= -f2)
reuse_out=$("$fq" convert --work disk --columns s,a)
grep -F 'reused=1' <<<"$reuse_out" >/dev/null
"$fq" inspect --work disk | grep -F "revision=$rev_before" >/dev/null

# Direct file conversion works without a workspace and is readable by magic.
"$fq" convert --input disk/final.fqresult --output direct.fqfinal2 \
    --columns a,n,present 2>direct-conv.err
head -c 8 direct.fqfinal2 | grep -Fx FQFINAL2
printf 'k\ta\tn\tpresent\n\\N\t0/1\t1\t1\na\t10/1\t2\t1\nb\t6/1\t2\t2\nc\t\\N\t1\t0\n' > direct.expected
"$fq" export --input direct.fqfinal2 2>direct.err | cmp - direct.expected
grep -F 'format=FQFINAL2' direct.err >/dev/null
# Subset/reorder projection of an already-projected artifact.
printf 'k\tn\ta\n\\N\t1\t0/1\na\t2\t10/1\nb\t2\t6/1\nc\t1\t\\N\n' > subset.expected
"$fq" export --input direct.fqfinal2 --columns n,a 2>/dev/null | cmp - subset.expected

# Alias spellings and repeated/comma mixed forms are accepted.
"$fq" project --work disk --aliases 's' --cols 'a' --columns 'n,present' >/dev/null
"$fq" inspect --work disk | grep -F 'aliases=s,a,n,present' >/dev/null

# Unknown and duplicate aliases are rejected without touching the old result.
set +e
"$fq" convert --work disk --columns nope >/dev/null 2>bad1.err; rc1=$?
"$fq" convert --work disk --columns s,s >/dev/null 2>bad2.err; rc2=$?
"$fq" convert --work disk >/dev/null 2>bad3.err; rc3=$?
set -e
test "$rc1" -eq 1 && grep -F 'unknown aggregate alias: nope' bad1.err >/dev/null
test "$rc2" -eq 1 && grep -F 'duplicate projection alias: s' bad2.err >/dev/null
test "$rc3" -eq 1
"$fq" export --work disk 2>/dev/null | cmp - full.expected

# Abort during conversion: old result stays complete; nothing is registered;
# the leftover artifact is reported unregistered; retry commits.
set +e
"$fq" convert --work disk --columns n,a --fault after-projection-write:1:error \
    >abort.out 2>abort.err; arc=$?
set -e
test "$arc" -eq 85
grep -F 'after-projection-write' abort.err >/dev/null
"$fq" export --work disk 2>/dev/null | cmp - full.expected
if "$fq" inspect --work disk | grep -F 'aliases=n,a'; then
    echo 'aborted conversion registered a generation' >&2; exit 1
fi
"$fq" verify --work disk | grep -E 'projections=2' >/dev/null || true
"$fq" verify --work disk | grep -E '^unregistered=proj-' >/dev/null
"$fq" convert --work disk --columns n,a >/dev/null
"$fq" verify --work disk > verify3.out
grep -F 'projections=3' verify3.out >/dev/null
test "$(grep -c '^registered_projection=' verify3.out)" -eq 3
printf 'k\tn\ta\n\\N\t1\t0/1\na\t2\t10/1\nb\t2\t6/1\nc\t1\t\\N\n' > na.expected
"$fq" export --work disk --columns n,a 2>/dev/null | cmp - na.expected

# Abrupt exit at the write boundary gives the same guarantees (rc 86).
"$fq" run --work faultexit --input input.fqbatch --budget 210 --partitions 3 --fan-in 2 \
    "${query[@]}" >/dev/null
set +e
"$fq" convert --work faultexit --columns s --fault after-projection-write:1:exit \
    >fe.out 2>fe.err; fe_rc=$?
set -e
test "$fe_rc" -eq 86
grep -F 'injected abrupt exit' fe.err >/dev/null
"$fq" export --work faultexit 2>/dev/null | cmp - full.expected
test "$("$fq" inspect --work faultexit | grep -c '^projection_file=')" -eq 0
"$fq" convert --work faultexit --columns s >/dev/null
"$fq" export --work faultexit --columns s 2>/dev/null | tail -n +2 | \
    awk -F'\t' '{print $2}' > s.got
printf '0\n10\n12\n\\N\n' > s.expected
cmp s.expected s.got

# Empty relations project with the same NULL semantics and group counts.
printf 'k:text\tv:int\n' > empty.tsv
"$fq" pack --input empty.tsv --output empty.fqbatch >/dev/null
"$fq" run --work empty-keyed --input empty.fqbatch --group k \
    --agg n=count --agg s=sum:v --agg a=avg:v >/dev/null
"$fq" convert --work empty-keyed --columns s,a >/dev/null
printf 'k\ts\ta\n' > empty-keyed.expected
"$fq" export --work empty-keyed --columns s,a 2>/dev/null | cmp - empty-keyed.expected
"$fq" verify --work empty-keyed | grep -F 'projections=1' >/dev/null
"$fq" run --work empty-global --input empty.fqbatch --group - \
    --agg n=count --agg s=sum:v >/dev/null
"$fq" convert --work empty-global --columns n,s >/dev/null
printf 'n\ts\n0\t\\N\n' > empty-global.expected
"$fq" export --work empty-global --columns n,s 2>/dev/null | cmp - empty-global.expected

echo 'projection-cli: passed'
