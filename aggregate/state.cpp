#include "aggregate/state.hpp"

#include <algorithm>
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
}

void observe(Representative& representative, Origin origin)
{
    if (!representative.found || origin < representative.origin) {
        representative.origin = origin;
        representative.found = true;
    }
}

void merge_representative(Representative& destination, const Representative& source)
{
    if (!source.found) {
        return;
    }
    observe(destination, source.origin);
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

void BatchMeasures::add(Partial& partial, std::size_t row, Origin origin) const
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
    observe(partial.representative, origin);
    partial.rows = total;
}

void validate_partial(const Partial& partial, const Plan& plan)
{
    if (partial.measures.size() != plan.measures().size()) {
        throw std::runtime_error("partial count differs from aggregate layout");
    }
    if (partial.representative.found != (partial.rows != 0)) {
        throw std::runtime_error("partial representative disagrees with group row count");
    }
    if (partial.representative.found && partial.representative.origin.row >= max_batch_rows) {
        throw std::runtime_error("partial representative lies outside a source batch");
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
    merge_representative(destination.representative, source.representative);
    destination.rows = total;
}

void put_partial(Encoder& output, const Partial& partial)
{
    output.u64(partial.rows);
    output.u64(partial.representative.origin.batch);
    output.u64(partial.representative.origin.row);
    for (const auto& measure : partial.measures) {
        output.u64(measure.count);
        output.wide(measure.sum);
    }
}

Partial get_partial(Decoder& input, const Plan& plan)
{
    Partial partial(plan);
    partial.rows = input.u64();
    partial.representative.origin = {input.u64(), input.u64()};
    partial.representative.found = partial.rows != 0;
    for (auto& measure : partial.measures) {
        measure.count = input.u64();
        measure.sum = input.wide();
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
