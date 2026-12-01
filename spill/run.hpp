#pragma once

#include "aggregate/state.hpp"
#include "spill/framing.hpp"

#include <limits>

namespace fq {
constexpr std::string_view run_magic = "FQSPILL1";
constexpr std::uint32_t no_partition = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint32_t max_partitions = 256;
constexpr std::uint8_t domain_flat = 0;
constexpr std::uint8_t domain_tree = 1;
constexpr std::uint8_t level_hash = 1;
constexpr std::uint8_t level_range = 2;
constexpr std::uint32_t max_tree_depth = 48;
constexpr std::uint32_t max_split_attempts = 16;

struct TreeLevel {
    std::uint32_t partition = 0;
    std::uint32_t fanout = 0;
    std::uint32_t salt = 0;
    std::uint8_t kind = level_hash;
    // Range pieces carry an inclusive lower and an exclusive upper key bound;
    // either may be empty on the unbounded side. Hash levels leave both empty.
    std::string lower_bound;
    std::string upper_bound;
    friend bool operator==(const TreeLevel&, const TreeLevel&) = default;
};

struct RunDomain {
    // Root ingest domains: tree is empty and partitions is the configured fanout.
    // The terminal global merge keeps partition == no_partition.
    std::uint32_t partition = 0;
    std::uint32_t partitions = 0;
    std::vector<TreeLevel> tree;

    [[nodiscard]] bool tree_domain() const noexcept
    {
        return !tree.empty();
    }

    friend bool operator==(const RunDomain&, const RunDomain&) = default;
};

struct RunInfo {
    RunDomain domain;
    FrameSummary frames;
    std::uint64_t rows;
    std::uint64_t largest_record;
    friend bool operator==(const RunInfo&, const RunInfo&) = default;
};

struct RunRef {
    std::string file;
    RunInfo info;
    friend bool operator==(const RunRef&, const RunRef&) = default;
};

class RunWriter {
public:
    RunWriter(const fs::path& path, const Plan& plan, RunDomain domain);
    void append(const PartialRow& row);
    [[nodiscard]] RunInfo finish();
private:
    const Plan& plan_;
    RunDomain domain_;
    FrameWriter frame_;
    std::optional<Key> previous_;
    std::uint64_t rows_ = 0;
    std::uint64_t largest_record_ = 0;
};

class RunReader {
public:
    explicit RunReader(const fs::path& path, const Plan* expected_plan = nullptr,
                       std::optional<RunInfo> expected = std::nullopt);
    [[nodiscard]] const Plan& plan() const noexcept;
    [[nodiscard]] RunDomain domain() const noexcept;
    [[nodiscard]] std::optional<PartialRow> next();
    [[nodiscard]] RunInfo summary() const;
private:
    FrameReader frame_;
    RunDomain domain_;
    Plan plan_;
    std::optional<RunInfo> expected_;
    std::optional<Key> previous_;
    std::uint64_t rows_ = 0;
    std::uint64_t largest_record_ = 0;
};

void validate_domain(RunDomain domain);
[[nodiscard]] bool domain_contains(const RunDomain& domain, const Key& key);
[[nodiscard]] RunDomain child_domain(const RunDomain& parent, const TreeLevel& level);
[[nodiscard]] bool artifact_name(std::string_view filename) noexcept;
}
