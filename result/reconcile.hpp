#pragma once

#include "result/catalogue.hpp"

namespace fq {
struct ReconcileLimits {
    std::uint64_t rows = 25000;
    std::uint64_t projected_bytes = 128U * 1024U * 1024U;
    void validate() const;
};

struct Reconciliation {
    std::uint64_t rows;
    std::uint64_t batches;
    std::uint64_t groups;
    std::uint64_t projected_bytes;
    FrameSummary result;
};

[[nodiscard]] Reconciliation reconcile(const fs::path& workspace,
                                       const ReconcileLimits& limits = {});
}
