#pragma once

#include "aggregate/state.hpp"

namespace fq {
enum class Admission { added, oversize, full };

struct TableUsage {
    std::uint64_t peak = 0;
    // Rows that actually entered the open-addressed lookup path (hot-cache misses).
    // A repeated key served from the hot cache performs no hash-table probe.
    std::uint64_t probes = 0;
    std::uint64_t oversize = 0;
    // Rows merged straight into the cached live group without a table probe.
    std::uint64_t hot_hits = 0;
};

class GroupTable {
public:
    GroupTable(const Plan& plan, std::uint64_t budget);
    [[nodiscard]] Admission add(Key& key, const BatchMeasures& measures, std::size_t row);
    [[nodiscard]] std::vector<PartialRow> drain_sorted();
    [[nodiscard]] bool empty() const noexcept;
    [[nodiscard]] TableUsage usage() const noexcept;

private:
    struct Slot {
        std::size_t hash{};
        std::optional<PartialRow> row;
    };
    // One-entry hot-repeat cache: the slot of the key most recently resolved
    // through the table. Slot indices are stable for a fixed table generation
    // (insertions never move existing slots), and the cache is invalidated on
    // rehash and drain. The cached slot is additionally re-validated against
    // its key on every fast path, so a stale entry can never merge into the
    // wrong group.
    struct HotSlot {
        std::size_t index = 0;
        bool live = false;
    };

    const Plan& plan_;
    std::uint64_t budget_;
    std::vector<Slot> slots_;
    std::size_t entries_ = 0;
    std::uint64_t payload_bytes_ = 0;
    TableUsage usage_;
    HotSlot hot_;

    [[nodiscard]] std::size_t locate(const Key& key, std::size_t hash) const;
    void rehash(std::size_t slots);
    void clear_hot() noexcept;
    [[nodiscard]] std::uint64_t bytes_for(const Key& key) const;
};
}
