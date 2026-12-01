#pragma once

#include "aggregate/state.hpp"

namespace fq {
enum class Admission { added, oversize, full };

struct TableUsage {
    std::uint64_t peak = 0;
    std::uint64_t probes = 0;
    std::uint64_t oversize = 0;
};

class GroupTable {
public:
    GroupTable(const Plan& plan, std::uint64_t budget);
    [[nodiscard]] Admission add(Key& key, const BatchMeasures& measures, std::size_t row,
                                Origin origin);
    [[nodiscard]] std::vector<PartialRow> drain_sorted();
    [[nodiscard]] bool empty() const noexcept;
    [[nodiscard]] TableUsage usage() const noexcept;

private:
    struct Slot {
        std::size_t hash{};
        std::optional<PartialRow> row;
    };
    const Plan& plan_;
    std::uint64_t budget_;
    std::vector<Slot> slots_;
    std::size_t entries_ = 0;
    std::uint64_t payload_bytes_ = 0;
    TableUsage usage_;

    [[nodiscard]] std::size_t locate(const Key& key, std::size_t hash) const;
    void rehash(std::size_t slots);
    [[nodiscard]] std::uint64_t bytes_for(const Key& key) const;
};
}
