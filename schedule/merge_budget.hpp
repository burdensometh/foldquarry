#pragma once

#include "result/catalogue.hpp"

namespace fq::internal {
struct MergeBatch {
    std::span<const RunRef> runs;
    std::uint64_t estimated_bytes;
};

class MergeBudget {
public:
    MergeBudget(const Settings& settings, const Plan& plan);
    [[nodiscard]] MergeBatch take(std::span<const RunRef> remaining) const;
    void charge(Metrics& metrics, const MergeBatch& batch) const;
private:
    std::uint64_t budget_;
    std::uint32_t fan_in_;
    std::uint64_t stream_base_;
};
}
