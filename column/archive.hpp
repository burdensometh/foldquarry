#pragma once

#include "aggregate/plan.hpp"
#include "column/batch.hpp"
#include "spill/framing.hpp"

#include <iosfwd>
#include <memory>
#include <span>

namespace fq {
constexpr std::string_view batch_magic = "FQBATCH1";
// New-version archive: one stable logical column layout in the header and a
// sequence of evolved segments, each carrying its own physical schema plus a
// mapping from physical columns to stable column numbers.
constexpr std::string_view mixed_batch_magic = "FQBATCH2";
// Convenience aliases for the new archive kind.
constexpr std::string_view evolved_batch_magic = mixed_batch_magic;
constexpr std::string_view batch_v2_magic = mixed_batch_magic;

// Flag bits stored per stable logical column in a FQBATCH2 header.
constexpr std::uint8_t logical_optional_flag = 0x01;
constexpr std::uint8_t logical_flag_mask = logical_optional_flag;

enum class BatchKind : std::uint8_t { fqb1, fqb2, unknown };

// Shared reader surface for the native name-bound FQBATCH1 stream and the
// ordinal-bound FQBATCH2 mixed segment stream.
class BatchStream {
public:
    virtual ~BatchStream() = default;
    [[nodiscard]] virtual const Schema& schema() const noexcept = 0;
    [[nodiscard]] virtual std::optional<Batch> next() = 0;
    [[nodiscard]] virtual FrameSummary summary() const = 0;
    [[nodiscard]] virtual FramePosition cursor() const = 0;
    [[nodiscard]] virtual FileIdentity fingerprint() const = 0;
    virtual void seek_verified(FramePosition position) = 0;
};

class BatchWriter {
public:
    BatchWriter(const fs::path& path, Schema schema);
    void append(const Batch& batch);
    [[nodiscard]] FrameSummary finish();
private:
    Schema schema_;
    FrameWriter writer_;
};

class BatchReader final : public BatchStream {
public:
    explicit BatchReader(const fs::path& path);
    [[nodiscard]] const Schema& schema() const noexcept override;
    [[nodiscard]] std::optional<Batch> next() override;
    [[nodiscard]] FrameSummary summary() const override;
    [[nodiscard]] FramePosition cursor() const override;
    [[nodiscard]] FileIdentity fingerprint() const override;
    void seek_verified(FramePosition position) override;
private:
    FrameReader reader_;
    Schema schema_;
};

// Policy for projecting FQBATCH2 segments onto the stable logical layout.
struct MixedBinding {
    // Stable ordinals that every segment must provide (group columns).
    std::vector<std::size_t> groups;
    // All stable ordinals bound as measures by the job.
    std::vector<std::size_t> measures;
    // Stable ordinals of measure columns that may be absent in a segment;
    // an absent column contributes an all-NULL column of its logical type.
    std::vector<std::size_t> optional_measures;
};

// Decoded FQBATCH2 header: the stable logical schema plus one flag byte per
// logical column (bit 0 marks the column archive-declared optional).
struct MixedLogicalHeader {
    Schema schema;
    std::vector<std::uint8_t> flags;
};

// A single evolved segment: a batch stored with its own physical schema and a
// mapping physical-column index -> stable logical column number.
struct MixedSegment {
    Batch batch;
    std::vector<std::uint32_t> ordinals;
};

class MixedBatchWriter {
public:
    // `logical` defines the stable layout; field index is the stable column
    // number. `logical_flags` has one byte per logical column (bit 0 marks the
    // column optional in the archive declaration).
    MixedBatchWriter(const fs::path& path, Schema logical,
                     std::span<const std::uint8_t> logical_flags = {});
    // Append a segment using an explicit physical schema and ordinal map.
    void append_segment(const Schema& physical, std::span<const std::uint32_t> ordinals,
                        const Batch& batch);
    // Append a segment whose batch already uses the logical schema (identity map).
    void append(const Batch& logical_batch);
    // Append a MixedSegment.
    void append(const MixedSegment& segment);
    [[nodiscard]] FrameSummary finish();
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] const std::vector<std::uint8_t>& logical_flags() const noexcept;
private:
    Schema logical_;
    std::vector<std::uint8_t> flags_;
    FrameWriter writer_;
};

class MixedBatchReader final : public BatchStream {
public:
    // Lenient reader: decodes the logical header and projects every segment to
    // the logical layout, padding any unmapped column with all-NULL values.
    explicit MixedBatchReader(const fs::path& path);
    // Strict job reader: group ordinals are required in every segment and
    // bound measure ordinals are optional only when declared by the plan or by
    // the archive header flags.
    MixedBatchReader(const fs::path& path, const Plan& plan);
    MixedBatchReader(const fs::path& path, MixedBinding binding);

    [[nodiscard]] const Schema& schema() const noexcept override;
    // Effective optional stable ordinals (archive flags union binding/plan).
    [[nodiscard]] const std::vector<std::size_t>& optional_ordinals() const noexcept;
    [[nodiscard]] std::optional<Batch> next() override;
    [[nodiscard]] FrameSummary summary() const override;
    [[nodiscard]] FramePosition cursor() const override;
    [[nodiscard]] FileIdentity fingerprint() const override;
    void seek_verified(FramePosition position) override;
private:
    MixedBatchReader(const fs::path& path, MixedLogicalHeader header, MixedBinding binding);
    FrameReader reader_;
    Schema logical_;
    std::vector<std::uint8_t> flags_;
    MixedBinding binding_;
    std::vector<std::size_t> optional_effective_;
    std::uint64_t segment_index_ = 0;

    void recompute_optional();
    [[nodiscard]] Batch project_record(std::string_view payload);
};

// Reads the eight-byte archive kind without validating the whole frame.
[[nodiscard]] BatchKind detect_batch_kind(const fs::path& path);
// Canonical schema of either batch archive kind (FQBATCH1's typed schema or
// FQBATCH2's stable logical schema).
[[nodiscard]] Schema read_batch_schema(const fs::path& path);
// Opens the matching stream for the file's magic. A non-null plan enables the
// strict FQBATCH2 binding policy.
[[nodiscard]] std::unique_ptr<BatchStream> open_batch_stream(const fs::path& path,
                                                             const Plan* plan = nullptr);

// Naming aliases for the new-version mixed/evolved segment archive.
using EvolutionBatchWriter = MixedBatchWriter;
using EvolutionBatchReader = MixedBatchReader;
using MixedArchiveWriter = MixedBatchWriter;
using MixedArchiveReader = MixedBatchReader;
using SegmentBatchWriter = MixedBatchWriter;
using SegmentBatchReader = MixedBatchReader;
using BatchV2Writer = MixedBatchWriter;
using BatchV2Reader = MixedBatchReader;

struct InputStats {
    std::uint64_t batches = 0;
    std::uint64_t rows = 0;
    FrameSummary frame;
};

[[nodiscard]] InputStats pack_tsv(std::istream& input, const fs::path& output, std::size_t batch_rows);
[[nodiscard]] InputStats unpack_tsv(const fs::path& input, std::ostream& output);

// Specification for packing one or more evolved TSV segment sources into a
// single FQBATCH2 archive. Each source TSV has its own typed header (physical
// names/order); `mapping` gives the stable ordinal of each physical column.
struct MixedTsvSource {
    std::string path;
    std::vector<std::uint32_t> mapping;
};

struct MixedPackSpec {
    std::string logical_header;  // "name:type,name:type,..."
    std::vector<std::size_t> optional_ordinals;
    std::vector<MixedTsvSource> sources;
    std::size_t batch_rows = 1024;
};

[[nodiscard]] InputStats pack_mixed_tsv(const MixedPackSpec& spec, const fs::path& output);
}
