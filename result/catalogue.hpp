#pragma once

#include "result/output.hpp"
#include "spill/merge.hpp"

namespace fq {
constexpr std::string_view catalogue_magic = "FQSTATE1";
constexpr std::string_view input_name = "input.fqbatch";
constexpr std::string_view result_name = "final.fqresult";
constexpr std::string_view catalogue_name = "manifest.fqstate";

enum class Phase : std::uint8_t { ingest = 1, reduce = 2, complete = 3 };

struct Settings {
    std::uint64_t budget = 8 * 1024 * 1024;
    std::uint32_t partitions = 8;
    std::uint32_t fan_in = 8;
    std::uint32_t vector_rows = 64;
    // Maximum distinct groups any leaf partition domain may hold. Zero disables
    // partition-tree subdivision and keeps flat external reduction.
    std::uint32_t group_limit = 0;
    void validate() const;
};

struct Metrics {
    std::uint64_t input_rows = 0;
    std::uint64_t input_batches = 0;
    std::uint64_t table_peak = 0;
    std::uint64_t table_probes = 0;
    std::uint64_t projection_peak = 0;
    std::uint64_t projection_windows = 0;
    std::uint64_t large_groups = 0;
    std::uint64_t flushes = 0;
    std::uint64_t source_bytes = 0;
    std::uint64_t largest_source_groups = 0;
    std::uint64_t routing_peak = 0;
    std::uint64_t rewrite_bytes = 0;
    std::uint64_t merge_tasks = 0;
    std::uint64_t passes = 0;
    std::uint64_t merge_peak_estimate = 0;
    std::uint64_t wide_merge_tasks = 0;
    std::uint64_t split_tasks = 0;
    std::uint64_t split_bytes = 0;
    std::uint64_t tree_depth = 0;
    std::uint64_t leaf_domains = 0;
    MergeWork merge;
};

struct IngestPoint {
    FramePosition frame;
    std::uint64_t rows_before;
    std::uint32_t rows_in_batch;
    friend bool operator==(const IngestPoint&, const IngestPoint&) = default;
};

struct Catalogue {
    Catalogue(Plan bound, Settings settings, FileIdentity input);
    Plan plan;
    Settings settings;
    FileIdentity input;
    Phase phase = Phase::ingest;
    std::uint64_t revision = 1;
    Metrics metrics;
    std::optional<IngestPoint> ingest_point;
    std::vector<RunRef> runs;
    std::optional<FrameSummary> final;
    void validate() const;
};

[[nodiscard]] std::string_view phase_name(Phase phase);
[[nodiscard]] std::string source_run_name(std::uint64_t flush, std::uint32_t partition);
void write_catalogue(const fs::path& workspace, const Catalogue& catalogue);
[[nodiscard]] Catalogue read_catalogue(const fs::path& workspace);
[[nodiscard]] bool has_catalogue(const fs::path& workspace);
}
