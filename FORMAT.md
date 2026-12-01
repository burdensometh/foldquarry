# v1 binary contracts

All files start with an eight-byte ASCII kind, little-endian u32 version (1), a u32 header length, header bytes and a u64 FNV-1a-64 check of the header. Each record is a nonzero u32 length, payload and a u64 FNV-1a-64 check of the payload. A zero length introduces the u64 record count and u64 rolling check over the header and each nonzero length/payload pair. The trailer must end the file. Length-prefixed fields have u32 byte counts. Fixed-width counters, 128-bit two's complement sums and 256-bit unsigned accumulators are little-endian. These checks detect accidental file damage.

| Kind | Header | Records |
| --- | --- | --- |
| FQBATCH1 | Typed schema | Row count, then all values in field order, each with a presence byte and a typed payload if present |
| FQSPILL1 | Partition and partition count, key layout fingerprint, full plan | Canonical key, group row count and (non-NULL count, signed 128-bit sum, unsigned 256-bit sum of squares) for each bound measure |
| FQFINAL1 | Full plan | Canonical key and selected final values in declared output order |
| FQSTATE1 | Full plan, settings, sealed input identity, phase, revision, counters and optional ingest/result registrations | Source run name, partition domain, frame identity, input row total and largest record |

Schema fields are stored in order as (name, type), where type 1 is signed int64 and type 2 is byte text. The query plan stores schema, group fields as zero-based ordinals, and output expressions as (name, operation, optional input ordinal). Operation codes 1–5 are COUNT(*), COUNT(field), SUM, AVG and population variance VARPOP. Absent ordinals use UINT32_MAX. A key tuple concatenates a marker (0 for NULL, 1 for present) and the payload if present. Integer key bytes are big-endian with the sign bit flipped. Text key bytes escape NUL as 00 ff and end with 00 00. This remains order-preserving in multicolumn tuples. The key fingerprint covers the typed ordered layout. Run partition UINT32_MAX denotes merged global order.

Result counts are unsigned u64. SUM and AVG have a presence byte, followed by a signed 128-bit value when present. AVG also stores the positive u64 denominator and is reduced to lowest terms. VARPOP has a presence byte followed, when present, by an unsigned 256-bit reduced numerator and a positive u64 denominator of the exact fraction (n*sum(x^2) - (sum x)^2)/n^2; a single non-NULL sample yields 0/1 and an all-NULL group is absent. Groups are strictly increasing and unique in spill and final files. File records are limited to 64 MiB, text cells to 1 MiB and keys to 32 MiB. The archive limit is 65,536 rows per batch. Empty batches are valid.

When several selected values describe the same source measure, the result reader checks their agreement. The selected non-NULL count cannot exceed a selected group count and determines validity of a selected SUM or AVG. When all three source-measure values are present, the selected AVG must equal the reduced fraction formed by the selected SUM and non-NULL count.

Manifest ingest registration consists of frame byte offset, number of preceding batch records, rolling prefix check, preceding rows and rows already committed within the indexed batch. A completed ingest points to the trailer boundary. Initial state may omit the registration. Final result registration contains record count, rolling digest and file size.
