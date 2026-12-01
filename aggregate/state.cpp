#include "aggregate/state.hpp"

#include <algorithm>
#include <bit>
#include <limits>
#include <numeric>
#include <stdexcept>

namespace fq {
namespace {
Wide add_wide(Wide a, Wide b)
{
    Wide sum{};
    if (__builtin_add_overflow(a, b, &sum)) {
        throw std::overflow_error("128-bit sum overflow");
    }
    return sum;
}

UWide magnitude(Wide value) noexcept
{
    const auto bits = static_cast<UWide>(value);
    return value < 0 ? UWide{0} - bits : bits;
}

bool possible_sum(const Measure& measure)
{
    const auto count = static_cast<Wide>(measure.count);
    return measure.sum >= count * std::numeric_limits<std::int64_t>::min() &&
           measure.sum <= count * std::numeric_limits<std::int64_t>::max();
}

constexpr std::uint8_t tier_none = static_cast<std::uint8_t>(SumTier::none);
constexpr std::uint8_t tier_narrow = static_cast<std::uint8_t>(SumTier::narrow);
constexpr std::uint8_t tier_wide = static_cast<std::uint8_t>(SumTier::wide);
}

bool fits_int64(Wide value) noexcept
{
    return value >= static_cast<Wide>(std::numeric_limits<std::int64_t>::min()) &&
           value <= static_cast<Wide>(std::numeric_limits<std::int64_t>::max());
}

SumTier tier_for_measure(const Measure& measure) noexcept
{
    // A zero non-NULL count means every input was NULL: the "no valid value"
    // tier. It is deliberately separate from count > 0 with an exact zero sum.
    if (measure.count == 0) {
        return SumTier::none;
    }
    return fits_int64(measure.sum) ? SumTier::narrow : SumTier::wide;
}

Partial::Partial(const Plan& plan) : measures(plan.measures().size())
{
}

BatchMeasures::BatchMeasures(const Plan& plan, const Batch& batch) : rows_(batch.size())
{
    if (plan.schema() != batch.schema()) {
        throw std::invalid_argument("aggregate batch schema differs from plan");
    }
    lanes_.reserve(plan.measures().size());
    for (const auto& measure : plan.measures()) {
        const auto& column = batch.column(measure.field);
        lanes_.push_back({column.validity(), measure.sums ? column.integers()
                                                        : std::span<const std::int64_t>{}});
    }
}

void BatchMeasures::add(Partial& partial, std::size_t row) const
{
    if (row >= rows_ || partial.measures.size() != lanes_.size()) {
        throw std::out_of_range("measure projection row or slot");
    }
    const auto total = add_count(partial.rows, 1);
    for (std::size_t index = 0; index < lanes_.size(); ++index) {
        const auto& lane = lanes_[index];
        if (!lane.valid[row]) {
            continue;
        }
        auto& measure = partial.measures[index];
        measure.count = add_count(measure.count, 1);
        if (!lane.integers.empty()) {
            measure.sum = add_wide(measure.sum, lane.integers[row]);
        }
    }
    partial.rows = total;
}

void validate_partial(const Partial& partial, const Plan& plan)
{
    if (partial.measures.size() != plan.measures().size()) {
        throw std::runtime_error("partial count differs from aggregate layout");
    }
    for (std::size_t index = 0; index < partial.measures.size(); ++index) {
        const auto& measure = partial.measures[index];
        if (measure.count > partial.rows) {
            throw std::runtime_error("partial count exceeds group row count");
        }
        if (plan.measures()[index].sums ? !possible_sum(measure) : measure.sum != 0) {
            throw std::runtime_error("partial sum inconsistent with measure width or count");
        }
    }
}

void merge_partial(Partial& destination, const Partial& source, const Plan& plan)
{
    validate_partial(destination, plan);
    validate_partial(source, plan);
    const auto total = add_count(destination.rows, source.rows);
    for (std::size_t index = 0; index < source.measures.size(); ++index) {
        auto& left = destination.measures[index];
        const auto& right = source.measures[index];
        left.count = add_count(left.count, right.count);
        left.sum = add_wide(left.sum, right.sum);
    }
    destination.rows = total;
}

void put_partial(Encoder& output, const Partial& partial)
{
    output.u64(partial.rows);
    for (const auto& measure : partial.measures) {
        output.u64(measure.count);
        output.wide(measure.sum);
    }
}

Partial get_partial(Decoder& input, const Plan& plan)
{
    Partial partial(plan);
    partial.rows = input.u64();
    for (auto& measure : partial.measures) {
        measure.count = input.u64();
        measure.sum = input.wide();
    }
    validate_partial(partial, plan);
    return partial;
}

void put_measure_tiered(Encoder& output, const Measure& measure)
{
    output.u64(measure.count);
    const auto tier = tier_for_measure(measure);
    output.u8(static_cast<std::uint8_t>(tier));
    switch (tier) {
    case SumTier::none:
        // No sum payload: count == 0 is the all-NULL state.
        break;
    case SumTier::narrow: {
        // Store the int64 two's-complement bit pattern as a little-endian u64.
        const auto bits = std::bit_cast<std::uint64_t>(static_cast<std::int64_t>(measure.sum));
        output.u64(bits);
        break;
    }
    case SumTier::wide:
        output.wide(measure.sum);
        break;
    }
}

Measure get_measure_tiered(Decoder& input)
{
    Measure measure;
    measure.count = input.u64();
    const auto tag = input.u8();
    if (tag == tier_none) {
        if (measure.count != 0) {
            throw std::runtime_error("tiered partial none tier with nonzero count");
        }
        measure.sum = 0;
    } else if (tag == tier_narrow) {
        const auto bits = input.u64();
        measure.sum = static_cast<Wide>(std::bit_cast<std::int64_t>(bits));
    } else if (tag == tier_wide) {
        measure.sum = input.wide();
    } else {
        throw std::runtime_error("unknown tiered partial sum tag");
    }
    return measure;
}

void put_partial_tiered(Encoder& output, const Partial& partial)
{
    output.u64(partial.rows);
    for (const auto& measure : partial.measures) {
        put_measure_tiered(output, measure);
    }
}

Partial get_partial_tiered(Decoder& input, const Plan& plan)
{
    Partial partial(plan);
    partial.rows = input.u64();
    for (auto& measure : partial.measures) {
        measure = get_measure_tiered(input);
    }
    validate_partial(partial, plan);
    return partial;
}

Fraction fraction(Wide sum, std::uint64_t count)
{
    if (count == 0) {
        throw std::invalid_argument("fraction denominator cannot be zero");
    }
    const auto residual = static_cast<std::uint64_t>(magnitude(sum) % count);
    const auto divisor = std::gcd(residual, count);
    return {sum / static_cast<Wide>(divisor), count / divisor};
}

std::vector<Value> finalize(const Plan& plan, const Partial& partial)
{
    validate_partial(partial, plan);
    std::vector<Value> values;
    values.reserve(plan.outputs().size());
    for (const auto& output : plan.outputs()) {
        if (output.operation == Operation::count_all) {
            values.emplace_back(partial.rows);
            continue;
        }
        const auto& measure = partial.measures[output.measure];
        if (output.operation == Operation::count) {
            values.emplace_back(measure.count);
        } else if (measure.count == 0) {
            values.emplace_back(std::monostate{});
        } else if (output.operation == Operation::sum) {
            values.emplace_back(measure.sum);
        } else {
            values.emplace_back(fraction(measure.sum, measure.count));
        }
    }
    return values;
}

std::string wide_text(Wide value)
{
    std::string result;
    auto absolute = magnitude(value);
    do {
        const auto digit = static_cast<unsigned>(absolute % 10);
        result.push_back(static_cast<char>('0' + digit));
        absolute /= 10;
    } while (absolute != 0);
    if (value < 0) {
        result.push_back('-');
    }
    std::ranges::reverse(result);
    return result;
}

std::string value_text(const Value& value)
{
    if (const auto* count = std::get_if<std::uint64_t>(&value)) {
        return std::to_string(*count);
    }
    if (const auto* sum = std::get_if<Wide>(&value)) {
        return wide_text(*sum);
    }
    if (const auto* ratio = std::get_if<Fraction>(&value)) {
        return wide_text(ratio->numerator) + "/" + std::to_string(ratio->denominator);
    }
    return "\\N";
}
}
