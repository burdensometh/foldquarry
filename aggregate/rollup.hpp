#pragma once

#include "aggregate/state.hpp"
#include "keys/key.hpp"

#include <functional>
#include <vector>

namespace fq {
// Produces the ROLLUP hierarchy from strictly increasing full-width detail groups.
// Every level is an independent grouping over its key prefix, computed by folding the
// original detail partials exactly once. Subtotals therefore never include other subtotals
// and cannot double count, regardless of how the detail groups were merged or how often
// the workspace was resumed.
class RollupEmitter {
public:
    explicit RollupEmitter(const Plan& plan);

    // Feeds one detail group; groups must arrive in canonical key order.
    void add(const PartialRow& detail);

    // Emits every hierarchy row in (level ascending, canonical key ascending) order,
    // including the level-zero grand total even when no detail groups were fed.
    void finish(const std::function<void(std::size_t level, const PartialRow& row)>& consume);

private:
    const Plan& plan_;
    const std::size_t width_;
    std::vector<PartialRow> details_;

    [[nodiscard]] Key prefix_of(const Key& full, std::size_t level) const;
};
}
