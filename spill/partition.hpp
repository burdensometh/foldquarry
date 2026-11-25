#pragma once

#include "spill/run.hpp"

namespace fq {
class PartitionedRows {
public:
    PartitionedRows(std::span<const PartialRow> sorted_rows, std::uint32_t partitions);
    [[nodiscard]] std::span<const PartialRow* const> rows(std::uint32_t partition) const;
    [[nodiscard]] std::uint32_t nonempty() const noexcept;
    [[nodiscard]] std::uint64_t largest_partition() const noexcept;
    [[nodiscard]] std::uint64_t scratch_bytes() const noexcept;

private:
    std::vector<std::size_t> bounds_;
    std::vector<const PartialRow*> entries_;
    std::uint32_t nonempty_ = 0;
    std::uint64_t largest_partition_ = 0;
    std::uint64_t scratch_bytes_ = 0;
};
}
