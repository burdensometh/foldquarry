#include "result/output.hpp"

#include <stdexcept>
#include <utility>

namespace fq {
namespace {
void put_values(Encoder& out, const std::vector<Value>& values)
{
    for (const auto& value : values) {
        if (const auto* count = std::get_if<std::uint64_t>(&value)) {
            out.u64(*count);
        } else if (const auto* sum = std::get_if<Wide>(&value)) {
            out.u8(1);
            out.wide(*sum);
        } else if (const auto* ratio = std::get_if<Fraction>(&value)) {
            out.u8(1);
            out.wide(ratio->numerator);
            out.u64(ratio->denominator);
        } else if (const auto* big = std::get_if<BigFraction>(&value)) {
            out.u8(1);
            out.u256(big->numerator);
            out.u64(big->denominator);
        } else {
            out.u8(0);
        }
    }
}

std::vector<Value> get_values(Decoder& in, const Plan& plan)
{
    std::vector<Value> values;
    values.reserve(plan.outputs().size());
    for (const auto& binding : plan.outputs()) {
        if (binding.operation == Operation::count_all || binding.operation == Operation::count) {
            values.emplace_back(in.u64());
            continue;
        }
        const auto valid = in.u8();
        if (valid == 0) {
            values.emplace_back(std::monostate{});
            continue;
        }
        if (valid != 1) {
            throw std::runtime_error("invalid result validity marker");
        }
        if (binding.operation == Operation::sum) {
            values.emplace_back(in.wide());
        } else if (binding.operation == Operation::variance) {
            const auto numerator = in.u256();
            const auto denominator = in.u64();
            if (denominator == 0 ||
                gcd_u256(numerator, denominator) != 1) {
                throw std::runtime_error("noncanonical result fraction");
            }
            values.emplace_back(BigFraction{numerator, denominator});
        } else {
            const auto numerator = in.wide();
            const auto denominator = in.u64();
            if (denominator == 0 || fraction(numerator, denominator).denominator != denominator) {
                throw std::runtime_error("noncanonical result fraction");
            }
            values.emplace_back(Fraction{numerator, denominator});
        }
    }
    return values;
}

void check_order(const Plan& plan, const std::optional<Key>& previous, const Key& key)
{
    if (previous && !(previous.value() < key)) {
        throw std::runtime_error("result keys must be unique and strictly increasing");
    }
    plan.keys().validate(key);
}

struct ObservedMeasure {
    const Value* count = nullptr;
    const Value* sum = nullptr;
    const Value* average = nullptr;
    const Value* variance = nullptr;
};

void observe(const Value*& prior, const Value& value)
{
    if (prior && *prior != value) {
        throw std::runtime_error("inconsistent outputs for repeated aggregate");
    }
    prior = &value;
}

void validate_result_values(const Plan& plan, std::span<const Value> values)
{
    std::vector<ObservedMeasure> fields(plan.measures().size());
    const Value* all = nullptr;
    for (std::size_t index = 0; index < values.size(); ++index) {
        const auto& binding = plan.outputs()[index];
        const auto& value = values[index];
        if (binding.operation == Operation::count_all) {
            observe(all, value);
            continue;
        }
        auto& field = fields[binding.measure];
        switch (binding.operation) {
        case Operation::count: observe(field.count, value); break;
        case Operation::sum: observe(field.sum, value); break;
        case Operation::average: observe(field.average, value); break;
        case Operation::variance: observe(field.variance, value); break;
        case Operation::count_all: break;
        }
    }

    for (const auto& field : fields) {
        if (!field.count) {
            continue;
        }
        const auto count = std::get<std::uint64_t>(*field.count);
        if (all && count > std::get<std::uint64_t>(*all)) {
            throw std::runtime_error("result field count exceeds group count");
        }
        for (const auto* value : {field.sum, field.average, field.variance}) {
            if (value && (count == 0) != std::holds_alternative<std::monostate>(*value)) {
                throw std::runtime_error("result validity disagrees with field count");
            }
        }
        if (count != 0 && field.sum && field.average &&
            fraction(std::get<Wide>(*field.sum), count) != std::get<Fraction>(*field.average)) {
            throw std::runtime_error("result average disagrees with sum and field count");
        }
        if (count == 1 && field.variance &&
            *field.variance != Value{BigFraction{U256{}, 1}}) {
            throw std::runtime_error("result variance of one sample must be zero");
        }
    }
}
}

ResultWriter::ResultWriter(const fs::path& output, const Plan& plan)
    : plan_(plan), frame_(output, result_magic, plan.descriptor())
{
}

void ResultWriter::append(const PartialRow& row)
{
    check_order(plan_, previous_, row.key);
    if (row.partial.rows == 0 && !plan_.keys().fields().empty()) {
        throw std::runtime_error("cannot publish empty keyed group");
    }
    const auto values = finalize(plan_, row.partial);
    Encoder out;
    out.text(row.key.bytes);
    put_values(out, values);
    frame_.append(out.bytes());
    previous_ = row.key;
}

FrameSummary ResultWriter::finish()
{
    return frame_.publish();
}

ResultReader::ResultReader(const fs::path& input)
    : frame_(input, result_magic), plan_(Plan::decode(frame_.header()))
{
}

const Plan& ResultReader::plan() const noexcept
{
    return plan_;
}

std::optional<ResultRow> ResultReader::next()
{
    const auto bytes = frame_.next();
    if (!bytes) {
        return std::nullopt;
    }
    Decoder in(*bytes);
    Key key{std::string(in.text(max_record_bytes / 2))};
    check_order(plan_, previous_, key);
    auto values = get_values(in, plan_);
    in.end();
    validate_result_values(plan_, values);
    previous_ = key;
    return ResultRow{std::move(key), std::move(values)};
}

FrameSummary ResultReader::summary() const
{
    return frame_.summary();
}
}
