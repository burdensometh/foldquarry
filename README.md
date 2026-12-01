# FoldQuarry

FoldQuarry is a Linux C++20 group-by engine with typed column batches, an open-addressed group table, and bounded fan-in external reduction. It groups nullable integer and byte-string keys, with composite keys and a global aggregate supported. The operator implements COUNT(*), COUNT(field), SUM(int) and AVG(int). Shared source measures use one partial state per field.

## Build and run

The supported toolchain is Linux with GCC or Clang supporting signed 128-bit integers and CMake 3.20 or newer. The build uses the C++ standard library and POSIX file APIs.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 4
ctest --test-dir build --output-on-failure
bash demo/replay.sh "$PWD/build/fq" /tmp/fq-demo
./build/fq-benchmark /tmp/fq-bench 12000
```

Choose unused demo and benchmark directories. Release and sanitizer builds are isolated by using separate build directories and setting CMake's FOLDQUARRY_SANITIZE option for the latter.

```sh
./build/fq pack --input demo/fixture.tsv --output /tmp/input.fqbatch --batch-rows 3
./build/fq run --input /tmp/input.fqbatch --work /tmp/query --group region,bucket \
  --agg rows=count --agg valid=count:amount --agg total=sum:amount --agg mean=avg:amount \
  --budget 512 --partitions 5 --fan-in 3 --group-limit 1024
./build/fq inspect --work /tmp/query
./build/fq export --work /tmp/query
./build/fq verify --work /tmp/query
./build/fq reconcile --work /tmp/query
```

TSV starts with tab-separated name:int or name:text declarations. An unescaped \N represents NULL. Text has escapes for backslash, tab, newline, carriage return and NUL. Empty text and NULL are distinct. The group flag uses comma-separated field names or - for global aggregation. Output follows canonical ascending key order with NULL first, signed numeric order and unsigned byte order for text. SUM and AVG ignore NULL. Their output is NULL if the group has no non-NULL numeric inputs. AVG is a reduced fraction, including the denominator /1 when integral. An empty grouped relation has no groups. An empty global aggregate has one row.

The direct library entry points are fq::start, fq::resume and fq::audit in schedule/engine.hpp. fq::BatchReader/Writer, fq::RunReader/Writer and fq::ResultReader/Writer provide the native v1 file entry points. Run readers verify the plan, ordering, domain and integrity. fq::reconcile uses a bounded independent scalar sort and aggregation over the sealed input, then compares typed values group by group against the published result.

## Workspace and budget

Each workspace owns its immutable v1 batch snapshot, an atomic manifest, registered source runs, merge runs and the optional published final file. Ingestion checkpoints include the exact batch frame offset and the committed row count within that batch. Resume checks the immutable file identity, seeks to the recorded frame and skips the committed rows. When reduction is interrupted, it rebuilds merge work from registered source runs. A fully published workspace can be reopened with resume without changing its revision. Inspect displays the last committed manifest. Export through the workspace selects only a published final file. Direct file export is for examining explicitly selected v1 artifacts. The verify command checks the sealed input frontier, registered runs and the v1 result. It lists unregistered files, including intermediate data.

The budget covers the group table and its sorting handover. It accounts for key capacity, partial storage, slot growth and the temporary sorted array used to drain. A single oversized group is admitted for forward progress and is counted. The reader's input batch and projected vectors are separate from the group-table budget. Merge fan-in is capped by both the plan and a headroom estimate based on each input's largest encoded record. Two streams are used for progress when that estimate exceeds budget, and the status counts these tasks. These measurements describe operator resources. RSS also includes framing buffers, input and scratch storage, catalogue metadata, allocator overhead and runtime libraries. Intermediate disk files are retained for inspection.

A fixed root partition can collect far more groups than its share when the key distribution is skewed. When `--group-limit N` is positive, external reduction subdivides any reduced domain whose distinct-group count exceeds N. A split first tries salted hash levels, re-salting while all groups collide into one child, then falls back to a deterministic split of the strictly sorted group sequence into contiguous key ranges, so subdivision always terminates even for a single super-wide key. Each tree edge is recorded in the spill header (see [the v1 layout](FORMAT.md)); a leaf run only accepts keys that satisfy its whole root-to-leaf path. Leaf domains are therefore complete and pairwise disjoint, all partial states of one logical group stay in one subtree, and every leaf except a single-group leaf holds at most N groups. The final budget-bounded merge over the disjoint leaves emits the same globally ordered result as a flat reduction. A zero group limit (the default) keeps the flat single-level partition behavior.

Workspace writers hold an exclusive lock. Each committed artifact is written to a same-directory candidate, synchronized, renamed and followed by directory synchronization. The manifest commits both a source-run set and its input frontier together, and later registers the final result. Local fixtures can exercise the process boundaries with run/resume --fault EVENT:N:error|exit. The event names are after-input-snapshot, after-source-record, after-source-write, after-ingest-commit, after-merge-write, after-result-write and after-result-commit. The two actions yield 85 for a returned error and 86 for abrupt process exit. The verify and inspect commands can be used from a separate process after an interruption. If the first input snapshot was synchronized before interruption, retry its initial run with the same input. Once the manifest exists, use resume.

See [the v1 layout](FORMAT.md) for the binary contracts.
