#pragma once

#include "aggregate/state.hpp"
#include "spill/framing.hpp"

#include <limits>

namespace fq {
constexpr std::string_view run_magic = "FQSPILL1";
constexpr std::uint32_t no_partition = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint32_t max_partitions = 256;

struct RunDomain {
    std::uint32_t partition;
    std::uint32_t partitions;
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
    RunWriter(const fs::path& path, const Plan& plan, RunDomain domain,
              KeyEncoding key_encoding = KeyEncoding::v1);
    void append(const PartialRow& row);
    [[nodiscard]] RunInfo finish();
private:
    const Plan& plan_;
    RunDomain domain_;
    KeyEncoding key_encoding_;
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
    [[nodiscard]] KeyEncoding key_encoding() const noexcept;
    [[nodiscard]] std::optional<PartialRow> next();
    [[nodiscard]] RunInfo summary() const;
private:
    FrameReader frame_;
    RunDomain domain_;
    KeyEncoding key_encoding_;
    Plan plan_;
    std::optional<RunInfo> expected_;
    std::optional<Key> previous_;
    std::uint64_t rows_ = 0;
    std::uint64_t largest_record_ = 0;
};

void validate_domain(RunDomain domain);
[[nodiscard]] bool artifact_name(std::string_view filename) noexcept;
}
