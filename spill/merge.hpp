#pragma once

#include "spill/run.hpp"

#include <functional>

namespace fq {
struct MergeWork {
    std::uint64_t read_groups = 0;
    std::uint64_t written_groups = 0;
    std::uint64_t combined_groups = 0;
    std::uint64_t input_bytes = 0;
    std::uint64_t max_open_runs = 0;
    // Detail groups re-read while building rollup subtotal levels. These are hierarchy
    // bookkeeping, never extra input rows, and stay outside the read/write invariant.
    std::uint64_t rollup_rereads = 0;
};

using PartialConsumer = std::function<void(const PartialRow&)>;
[[nodiscard]] MergeWork merge_runs(const fs::path& directory, const Plan& plan,
                                  std::span<const RunRef> sources,
                                  const PartialConsumer& consume);
void accumulate_merge(MergeWork& destination, const MergeWork& work);
}
