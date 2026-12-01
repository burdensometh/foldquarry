#include "spill/partition.hpp"

#include <algorithm>
#include <stdexcept>

namespace fq {
namespace {
std::size_t bound_count(std::uint32_t partitions)
{
    validate_domain(RunDomain{no_partition, partitions, {}});
    return static_cast<std::size_t>(partitions) + 1;
}

std::uint64_t pointer_charge(std::size_t count)
{
    return count * sizeof(const PartialRow*);
}
}

std::uint32_t range_piece(std::uint64_t index, std::uint64_t groups, std::uint32_t pieces)
{
    if (pieces == 0 || pieces > groups || index >= groups) {
        throw std::invalid_argument("invalid range split request");
    }
    return static_cast<std::uint32_t>(std::min<std::uint64_t>(pieces - 1, (index * pieces) / groups));
}

PartitionedRows::PartitionedRows(std::span<const PartialRow> sorted, std::uint32_t partitions)
    : bounds_(bound_count(partitions), 0), entries_(sorted.size())
{
    std::vector<std::uint16_t> destinations;
    destinations.reserve(sorted.size());
    const auto ordered = [](const PartialRow& left, const PartialRow& right) {
        return left.key < right.key;
    };
    for (std::size_t index = 0; index < sorted.size(); ++index) {
        if (index > 0 && !ordered(sorted[index - 1], sorted[index])) {
            throw std::invalid_argument("partition input keys must be strictly increasing");
        }
        const auto partition = partition_of(sorted[index].key, partitions);
        destinations.push_back(static_cast<std::uint16_t>(partition));
        ++bounds_[partition + 1];
    }

    for (std::uint32_t partition = 0; partition < partitions; ++partition) {
        const auto count = bounds_[partition + 1];
        if (count) {
            ++nonempty_;
            largest_partition_ = std::max<std::uint64_t>(largest_partition_, count);
        }
        bounds_[partition + 1] = count + bounds_[partition];
    }

    auto next = bounds_;
    for (std::size_t index = 0; index < sorted.size(); ++index) {
        const auto partition = destinations[index];
        entries_[next[partition]++] = &sorted[index];
    }
    scratch_bytes_ = pointer_charge(entries_.capacity()) +
        (bounds_.capacity() + next.capacity()) * sizeof(std::size_t) +
        destinations.capacity() * sizeof(std::uint16_t);
}

std::span<const PartialRow* const> PartitionedRows::rows(std::uint32_t partition) const
{
    if (partition >= bounds_.size() - 1) {
        throw std::out_of_range("partition index exceeds routed domains");
    }
    return std::span<const PartialRow* const>(entries_).subspan(
        bounds_[partition], bounds_[partition + 1] - bounds_[partition]);
}

std::uint32_t PartitionedRows::nonempty() const noexcept
{
    return nonempty_;
}

std::uint64_t PartitionedRows::largest_partition() const noexcept
{
    return largest_partition_;
}

std::uint64_t PartitionedRows::scratch_bytes() const noexcept
{
    return scratch_bytes_;
}
}
