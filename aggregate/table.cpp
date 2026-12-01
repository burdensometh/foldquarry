#include "aggregate/table.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
constexpr std::size_t max_slots = 1U << 26;

std::size_t next_index(std::size_t index, std::size_t count)
{
    return (index + 1) & (count - 1);
}
}

GroupTable::GroupTable(const Plan& plan, std::uint64_t budget) : plan_(plan), budget_(budget)
{
    if (budget_ == 0) {
        throw std::invalid_argument("group table requires positive byte budget");
    }
}

std::size_t GroupTable::locate(const Key& key, std::size_t hash) const
{
    auto index = hash & (slots_.size() - 1);
    while (slots_[index].row) {
        if (slots_[index].hash == hash && slots_[index].row->key == key) {
            break;
        }
        index = next_index(index, slots_.size());
    }
    return index;
}

void GroupTable::rehash(std::size_t count)
{
    // Slot positions change during rehash; the cached index must not survive it.
    clear_hot();
    std::vector<Slot> next(count);
    for (auto& slot : slots_) {
        if (!slot.row) {
            continue;
        }
        auto index = slot.hash & (count - 1);
        while (next[index].row) {
            index = next_index(index, count);
        }
        next[index] = std::move(slot);
    }
    slots_.swap(next);
}

void GroupTable::clear_hot() noexcept
{
    hot_ = HotSlot{};
}

std::uint64_t GroupTable::bytes_for(const Key& key) const
{
    // Charge the entire string capacity, including small-string storage.
    return key.bytes.capacity() + 1 + plan_.measures().size() * sizeof(Measure);
}

Admission GroupTable::add(Key& key, const BatchMeasures& measures, std::size_t row)
{
    // Hot-repeat fast path. A stream dominated by one key (the common skew
    // case) otherwise pays a full open-addressed probe for every row. The cache
    // only serves a key whose group is already resident at the cached slot;
    // sparse new keys and any cache mismatch fall through to the real lookup,
    // including the full capacity and spill budget check below.
    if (hot_.live && hot_.index < slots_.size()) {
        Slot& cached = slots_[hot_.index];
        if (cached.row && cached.row->key == key) {
            measures.add(cached.row->partial, row);
            usage_.hot_hits = add_count(usage_.hot_hits, 1);
            return Admission::added;
        }
    }

    usage_.probes = add_count(usage_.probes, 1);
    const auto hash = KeyHash{}(key);
    if (!slots_.empty()) {
        const auto index = locate(key, hash);
        if (slots_[index].row) {
            measures.add(slots_[index].row->partial, row);
            hot_ = {index, true};
            return Admission::added;
        }
    }
    const auto before = slots_.size();
    auto target = before ? before : 2;
    if (entries_ >= target / 2) {
        if (target == max_slots) {
            return Admission::full;
        }
        target *= 2;
    }
    const auto payload = add_count(payload_bytes_, bytes_for(key));
    // During rehash both slot arrays exist at once.
    const auto capacity = target + (target != before ? before : 0);
    const auto rehash_peak = add_count(payload, capacity * sizeof(Slot));
    const auto drain_peak = add_count(payload, target * sizeof(Slot) +
        (entries_ + 1) * sizeof(PartialRow));
    const auto peak = std::max(rehash_peak, drain_peak);
    if (peak > budget_ && entries_ != 0) {
        return Admission::full;
    }
    if (before != target) {
        rehash(target);
    }
    Partial partial(plan_);
    measures.add(partial, row);
    const auto position = locate(key, hash);
    slots_[position] = {hash, PartialRow{std::move(key), std::move(partial)}};
    ++entries_;
    payload_bytes_ = payload;
    hot_ = {position, true};
    usage_.peak = std::max(usage_.peak, peak);
    if (peak > budget_) {
        usage_.oversize = add_count(usage_.oversize, 1);
        return Admission::oversize;
    }
    return Admission::added;
}

std::vector<PartialRow> GroupTable::drain_sorted()
{
    std::vector<PartialRow> result;
    result.reserve(entries_);
    usage_.peak = std::max(usage_.peak, add_count(payload_bytes_,
        slots_.capacity() * sizeof(Slot) + result.capacity() * sizeof(PartialRow)));
    for (auto& slot : slots_) {
        if (slot.row) {
            result.push_back(std::move(*slot.row));
        }
    }
    std::vector<Slot>().swap(slots_);
    entries_ = 0;
    payload_bytes_ = 0;
    // The table generation is gone: the hot slot references freed storage and
    // must not be reused by rows processed after this clear (same batch flush
    // continuation or a later drain cycle).
    clear_hot();
    std::ranges::sort(result, {}, &PartialRow::key);
    return result;
}

bool GroupTable::empty() const noexcept
{
    return entries_ == 0;
}

TableUsage GroupTable::usage() const noexcept
{
    return usage_;
}
}
