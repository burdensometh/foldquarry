# v1 binary contracts

All files start with an eight-byte ASCII kind, little-endian u32 version (1), a u32 header length, header bytes and a u64 FNV-1a-64 check of the header. Each record is a nonzero u32 length, payload and a u64 FNV-1a-64 check of the payload. A zero length introduces the u64 record count and u64 rolling check over the header and each nonzero length/payload pair. The trailer must end the file. Length-prefixed fields have u32 byte counts. Fixed-width counters and 128-bit two's complement sums are little-endian. These checks detect accidental file damage.

| Kind | Header | Records |
| --- | --- | --- |
| FQBATCH1 | Typed schema | Row count, then all values in field order, each with a presence byte and a typed payload if present |
| FQSPILL1 | Domain descriptor, key layout fingerprint, full plan | Canonical key, group row count and (non-NULL count, signed 128-bit sum) for each bound measure |
| FQFINAL1 | Full plan | Canonical key and selected final values in declared output order |
| FQSTATE1 | Full plan, settings, sealed input identity, phase, revision, counters and optional ingest/result registrations | Source run name, partition domain, frame identity, input row total and largest record |

The FQSPILL1 domain descriptor starts with a one-byte kind. Kind 0 is a flat root domain followed by two u32 values, partition and partition count; partition UINT32_MAX denotes the merged global order. Kind 1 is a partition-tree domain: it carries the same root pair, a u32 depth, then one level per tree edge. Each level stores u32 partition, u32 fanout, u32 salt, a one-byte level kind and, only for range levels, two length-prefixed key bounds. Level kind 1 is a salted hash level (no bounds); level kind 2 is a contiguous key-range level with an inclusive lower bound followed by an exclusive upper bound, either bound empty on the unbounded side. A run owns exactly the keys that satisfy the root partition and every level in its path, so sibling leaf domains are complete and mutually exclusive.

Schema fields are stored in order as (name, type), where type 1 is signed int64 and type 2 is byte text. The query plan stores schema, group fields as zero-based ordinals, and output expressions as (name, operation, optional input ordinal). Operation codes 1–4 are COUNT(*), COUNT(field), SUM and AVG. Absent ordinals use UINT32_MAX. A key tuple concatenates a marker (0 for NULL, 1 for present) and the payload if present. Integer key bytes are big-endian with the sign bit flipped. Text key bytes escape NUL as 00 ff and end with 00 00. This remains order-preserving in multicolumn tuples. The key fingerprint covers the typed ordered layout. Run partition UINT32_MAX denotes merged global order.

Result counts are unsigned u64. SUM and AVG have a presence byte, followed by a signed 128-bit value when present. AVG also stores the positive u64 denominator and is reduced to lowest terms. Groups are strictly increasing and unique in spill and final files. File records are limited to 64 MiB, text cells to 1 MiB and keys to 32 MiB. The archive limit is 65,536 rows per batch. Empty batches are valid.

When several selected values describe the same source measure, the result reader checks their agreement. The selected non-NULL count cannot exceed a selected group count and determines validity of a selected SUM or AVG. When all three source-measure values are present, the selected AVG must equal the reduced fraction formed by the selected SUM and non-NULL count.

Manifest ingest registration consists of frame byte offset, number of preceding batch records, rolling prefix check, preceding rows and rows already committed within the indexed batch. A completed ingest points to the trailer boundary. Initial state may omit the registration. Final result registration contains record count, rolling digest and file size.
