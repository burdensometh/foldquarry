#pragma once

#include "spill/run.hpp"

namespace fq {
// Piece index for a strictly ordered group when range-splitting `groups`
// groups into `pieces` contiguous key ranges. Every piece receives at least
// one group when pieces <= groups; piece 0 starts at the empty (unbounded)
// lower bound and every later piece's bound is its first key.
[[nodiscard]] std::uint32_t range_piece(std::uint64_t index, std::uint64_t groups,
                                        std::uint32_t pieces);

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
