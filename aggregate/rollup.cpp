#include "aggregate/rollup.hpp"

#include <stdexcept>
#include <utility>

namespace fq {
RollupEmitter::RollupEmitter(const Plan& plan)
    : plan_(plan), width_(plan.keys().fields().size())
{
    if (!plan.rollup() || width_ == 0) {
        throw std::invalid_argument("rollup emitter requires a rollup plan with key fields");
    }
}

Key RollupEmitter::prefix_of(const Key& full, std::size_t level) const
{
    if (level == width_) {
        return full;
    }
    return Key{full.bytes.substr(0, plan_.keys().prefix_length(full, level))};
}

void RollupEmitter::add(const PartialRow& detail)
{
    if (detail.partial.rows == 0) {
        throw std::invalid_argument("rollup detail group must contain rows");
    }
    plan_.keys().validate(detail.key);
    if (!details_.empty() && !(details_.back().key < detail.key)) {
        throw std::logic_error("rollup detail groups are not sorted by key");
    }
    details_.push_back(PartialRow{detail.key, detail.partial});
}

void RollupEmitter::finish(const std::function<void(std::size_t, const PartialRow&)>& consume)
{
    if (details_.empty()) {
        // An empty relation still publishes one level-zero grand total with empty partials.
        consume(0, PartialRow{Key{}, Partial(plan_)});
        return;
    }
    // Coarse to fine. The detail groups are canonical, so prefixes encountered at a given
    // level advance in strictly increasing order and equal prefixes are contiguous.
    for (std::size_t level = 0; level <= width_; ++level) {
        std::optional<Key> current;
        Partial total(plan_);
        for (const auto& detail : details_) {
            auto prefix = prefix_of(detail.key, level);
            if (!current) {
                current = std::move(prefix);
                total = Partial(plan_);
            } else if (*current != prefix) {
                consume(level, PartialRow{*current, total});
                current = std::move(prefix);
                total = Partial(plan_);
            }
            // Each detail partial feeds this level once; subtotals never absorb subtotals.
            merge_partial(total, detail.partial, plan_);
        }
        consume(level, PartialRow{*current, total});
    }
}
}
