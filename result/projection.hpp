#pragma once

#include "result/output.hpp"

#include <string>
#include <vector>

namespace fq {
// A resolved alias projection against a published FQFINAL1 plan.
// `plan` is the projected plan: identical schema and key layout, with exactly
// the selected aggregate expressions in the requested alias order.
struct Projection {
    std::vector<std::string> aliases;
    std::vector<std::size_t> indices;
    Plan plan;
};

// Resolve ordered aggregate aliases against a full result plan. Rejects an
// empty, over-wide, unknown or repeated alias list.
[[nodiscard]] Projection build_projection(const Plan& full, std::span<const std::string> aliases);

// Writes a FQFINAL2 terminal frame. Every record is the canonical key followed
// by exactly the projected values, encoded with the same NULL and fraction
// wire semantics as FQFINAL1.
class ProjectedResultWriter {
public:
    ProjectedResultWriter(const fs::path& output, const Plan& projected);
    void append(const Key& key, std::span<const Value> values);
    [[nodiscard]] FrameSummary finish();
private:
    const Plan& plan_;
    FrameWriter frame_;
    std::optional<Key> previous_;
};

// Reads a FQFINAL2 artifact. The exposed plan is the projected plan carried
// by the header, so its outputs are exactly the selected aliases in order.
class ProjectedResultReader {
public:
    explicit ProjectedResultReader(const fs::path& input);
    [[nodiscard]] const Plan& plan() const noexcept;
    [[nodiscard]] std::optional<ResultRow> next();
    [[nodiscard]] FrameSummary summary() const;
private:
    ResultReader reader_;
};

struct ConversionStats {
    std::uint64_t scanned = 0;
    std::uint64_t emitted = 0;
    FrameSummary frame;
};

// Stream-convert a complete FQFINAL1 artifact into a FQFINAL2 projection.
// The destination is staged atomically by the frame writer.
[[nodiscard]] ConversionStats convert_result_file(const fs::path& input, const fs::path& output,
                                                   std::span<const std::string> aliases);

// Read the eight-byte ASCII kind of a terminal artifact (FQFINAL1/FQFINAL2).
[[nodiscard]] std::string result_file_magic(const fs::path& path);
}
