#pragma once

#include "aggregate/state.hpp"
#include "spill/framing.hpp"

#include <limits>

namespace fq {
constexpr std::string_view run_magic = "FQSPILL1";
constexpr std::string_view run_magic_v2 = "FQSPILL2";
constexpr std::uint32_t run_frame_version_v1 = 1;
constexpr std::uint32_t run_frame_version_v2 = 2;
constexpr std::uint32_t no_partition = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint32_t max_partitions = 256;

// Wire generation of a spill run. v1 stores every sum as a fixed signed 128
// bit value; v2 uses the tiered none/narrow/wide partial encoding.
enum class RunEncoding : std::uint8_t {
    v1 = 1,
    v2 = 2
};

[[nodiscard]] constexpr std::string_view run_magic_for(RunEncoding encoding) noexcept
{
    return encoding == RunEncoding::v2 ? run_magic_v2 : run_magic;
}

[[nodiscard]] constexpr std::uint32_t run_version_for(RunEncoding encoding) noexcept
{
    return encoding == RunEncoding::v2 ? run_frame_version_v2 : run_frame_version_v1;
}

// Read the eight-byte kind of a spill file without parsing its records.
[[nodiscard]] RunEncoding sniff_run_encoding(const fs::path& path);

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
    // New runs default to the compact tiered FQSPILL2 encoding; pass
    // RunEncoding::v1 to emit the legacy full-width FQSPILL1 layout.
    RunWriter(const fs::path& path, const Plan& plan, RunDomain domain,
              RunEncoding encoding = RunEncoding::v2);
    void append(const PartialRow& row);
    [[nodiscard]] RunInfo finish();
    [[nodiscard]] RunEncoding encoding() const noexcept;
private:
    const Plan& plan_;
    RunDomain domain_;
    RunEncoding encoding_;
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
    [[nodiscard]] RunEncoding encoding() const noexcept;
    [[nodiscard]] std::optional<PartialRow> next();
    [[nodiscard]] RunInfo summary() const;
private:
    FrameReader frame_;
    RunDomain domain_;
    Plan plan_;
    RunEncoding encoding_ = RunEncoding::v1;
    std::optional<RunInfo> expected_;
    std::optional<Key> previous_;
    std::uint64_t rows_ = 0;
    std::uint64_t largest_record_ = 0;
};

void validate_domain(RunDomain domain);
[[nodiscard]] bool artifact_name(std::string_view filename) noexcept;
}
