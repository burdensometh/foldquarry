#include "schedule/merge_budget.hpp"

#include <algorithm>
#include <stdexcept>

namespace fq::internal {
namespace {
constexpr std::uint64_t stream_bookkeeping = 256;

class Headroom {
public:
    explicit Headroom(std::uint64_t base) : base_(base)
    {
    }

    [[nodiscard]] std::uint64_t if_added(const RunRef& run) const
    {
        const auto record = width(run);
        const auto merged = std::max(record, largest_);
        const auto heads = add_count(heads_, add_count(base_, record * 2));
        return add_count(heads, merged * 3);
    }

    void add(const RunRef& run)
    {
        const auto record = width(run);
        heads_ = add_count(heads_, add_count(base_, record * 2));
        largest_ = std::max(largest_, record);
    }

private:
    std::uint64_t base_;
    std::uint64_t heads_ = 0;
    std::uint64_t largest_ = 0;

    static std::uint64_t width(const RunRef& run)
    {
        const auto size = run.info.largest_record;
        if (size == 0 || size > max_record_bytes) {
            throw std::invalid_argument("invalid registered merge record width");
        }
        return size;
    }
};
}

MergeBudget::MergeBudget(const Settings& settings, const Plan& plan)
    : budget_(settings.budget), fan_in_(settings.fan_in),
      stream_base_(add_count(plan.descriptor().size(), stream_bookkeeping))
{
    settings.validate();
}

MergeBatch MergeBudget::take(std::span<const RunRef> remaining) const
{
    if (remaining.empty()) {
        return {{}, 0};
    }
    const auto count = std::min<std::size_t>(fan_in_, remaining.size());
    Headroom room(stream_base_);
    std::uint64_t bytes = 0;
    std::size_t accepted = 0;
    for (; accepted < count; ++accepted) {
        const auto projected = room.if_added(remaining[accepted]);
        // Two inputs are the minimum progress case for an external merge.
        if (accepted >= 2 && projected > budget_) {
            break;
        }
        room.add(remaining[accepted]);
        bytes = projected;
    }
    return {remaining.first(accepted), bytes};
}

void MergeBudget::charge(Metrics& metrics, const MergeBatch& batch) const
{
    metrics.merge_peak_estimate = std::max(metrics.merge_peak_estimate, batch.estimated_bytes);
    if (batch.estimated_bytes > budget_) {
        metrics.wide_merge_tasks = add_count(metrics.wide_merge_tasks, 1);
    }
}
}
