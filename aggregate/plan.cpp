#include "aggregate/plan.hpp"

#include <algorithm>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fq {
namespace {
constexpr auto no_field = UINT32_MAX;

bool needs_integer(Operation op)
{
    return op == Operation::sum || op == Operation::average;
}

Expression parse_expression(const Schema& schema, std::string_view spec)
{
    const auto equals = spec.find('=');
    if (equals == std::string_view::npos) {
        throw std::invalid_argument("expected aggregate alias=operation[:column]");
    }
    const auto alias = std::string(spec.substr(0, equals));
    spec.remove_prefix(equals + 1);
    if (spec == "count") {
        return {alias, Operation::count_all, std::nullopt};
    }
    const auto colon = spec.find(':');
    if (colon == std::string_view::npos) {
        throw std::invalid_argument("aggregate operation requires an input column");
    }
    const auto op = spec.substr(0, colon);
    const auto field = schema.find(spec.substr(colon + 1));
    if (op == "count") {
        return {alias, Operation::count, field};
    }
    if (op == "sum") {
        return {alias, Operation::sum, field};
    }
    if (op == "avg") {
        return {alias, Operation::average, field};
    }
    throw std::invalid_argument("unknown aggregate operation: " + std::string(op));
}

std::string describe(const Schema& schema, const KeyLayout& keys, std::span<const Expression> expressions,
                     bool rollup)
{
    Encoder out;
    put_schema(out, schema);
    out.u32(static_cast<std::uint32_t>(keys.fields().size()));
    for (const auto field : keys.fields()) {
        out.u32(static_cast<std::uint32_t>(field));
    }
    out.u32(static_cast<std::uint32_t>(expressions.size()));
    for (const auto& expression : expressions) {
        out.text(expression.name);
        out.u8(static_cast<std::uint8_t>(expression.operation));
        out.u32(expression.field ? static_cast<std::uint32_t>(*expression.field) : no_field);
    }
    // Trailing rollup marker; older descriptors simply end here and decode as non-rollup.
    out.u8(rollup ? 1U : 0U);
    return out.bytes();
}
}

std::string_view operation_name(Operation op)
{
    switch (op) {
    case Operation::count_all: return "count";
    case Operation::count: return "count";
    case Operation::sum: return "sum";
    case Operation::average: return "avg";
    }
    throw std::invalid_argument("unknown aggregate operation");
}

Plan::Plan(Schema schema, std::vector<std::size_t> groups, std::vector<Expression> expressions, bool rollup)
    : schema_(std::move(schema)), keys_(schema_, std::move(groups)),
      expressions_(std::move(expressions)), rollup_(rollup)
{
    if (expressions_.empty() || expressions_.size() > max_expressions) {
        throw std::invalid_argument("query must have between 1 and 128 aggregate expressions");
    }
    if (rollup_ && keys_.fields().empty()) {
        throw std::invalid_argument("rollup requires at least one group field");
    }
    std::unordered_set<std::string> names;
    for (const auto field : keys_.fields()) {
        names.insert(schema_.at(field).name);
    }
    for (const auto& expression : expressions_) {
        static_cast<void>(operation_name(expression.operation));
        if (!valid_name(expression.name) || !names.insert(expression.name).second) {
            throw std::invalid_argument("invalid or duplicate output name: " + expression.name);
        }
        if (expression.operation == Operation::count_all) {
            if (expression.field) {
                throw std::invalid_argument("COUNT(*) cannot bind an input field");
            }
            outputs_.push_back({expression.name, expression.operation, 0});
            continue;
        }
        if (!expression.field) {
            throw std::invalid_argument("aggregate requires an input field");
        }
        const auto field = *expression.field;
        const auto sums = needs_integer(expression.operation);
        const auto& source = schema_.at(field);
        if (sums && source.type != Type::integer) {
            throw std::invalid_argument("numeric aggregate needs int column: " + source.name);
        }
        const auto found = std::ranges::find(measures_, field, &MeasureLayout::field);
        const auto slot = static_cast<std::size_t>(found - measures_.begin());
        if (found == measures_.end()) {
            measures_.push_back({field, sums});
        } else {
            found->sums |= sums;
        }
        outputs_.push_back({expression.name, expression.operation, slot});
    }
    descriptor_ = describe(schema_, keys_, expressions_, rollup_);
}

Plan Plan::bind(Schema schema, std::span<const std::string> groups,
                std::span<const std::string> expressions, bool rollup)
{
    std::vector<std::size_t> columns;
    columns.reserve(groups.size());
    for (const auto& name : groups) {
        columns.push_back(schema.find(name));
    }
    std::vector<Expression> bound;
    bound.reserve(expressions.size());
    for (const auto& expression : expressions) {
        bound.push_back(parse_expression(schema, expression));
    }
    return Plan(std::move(schema), std::move(columns), std::move(bound), rollup);
}

Plan Plan::decode(std::string_view bytes)
{
    Decoder in(bytes);
    auto schema = get_schema(in);
    const auto groups = in.u32();
    if (groups > schema.size()) {
        throw std::runtime_error("malformed plan key width");
    }
    std::vector<std::size_t> columns;
    columns.reserve(groups);
    for (std::uint32_t index = 0; index < groups; ++index) {
        columns.push_back(in.u32());
    }
    const auto count = in.u32();
    if (count == 0 || count > max_expressions) {
        throw std::runtime_error("malformed plan aggregate count");
    }
    std::vector<Expression> expressions;
    expressions.reserve(count);
    for (std::uint32_t index = 0; index < count; ++index) {
        const auto name = in.text(64);
        const auto operation = static_cast<Operation>(in.u8());
        const auto field = in.u32();
        std::optional<std::size_t> binding;
        if (field != no_field) {
            binding = field;
        }
        expressions.push_back({std::string(name), operation, binding});
    }
    bool rollup = false;
    if (!in.eof()) {
        const auto marker = in.u8();
        if (marker > 1) {
            throw std::runtime_error("malformed rollup marker");
        }
        rollup = marker == 1;
    }
    in.end();
    return Plan(std::move(schema), std::move(columns), std::move(expressions), rollup);
}

const Schema& Plan::schema() const noexcept
{
    return schema_;
}

const KeyLayout& Plan::keys() const noexcept
{
    return keys_;
}

const std::vector<OutputBinding>& Plan::outputs() const noexcept
{
    return outputs_;
}

const std::vector<MeasureLayout>& Plan::measures() const noexcept
{
    return measures_;
}

const std::vector<Expression>& Plan::expressions() const noexcept
{
    return expressions_;
}

bool Plan::rollup() const noexcept
{
    return rollup_;
}

const std::string& Plan::descriptor() const noexcept
{
    return descriptor_;
}

std::uint64_t Plan::fingerprint() const noexcept
{
    return digest(descriptor_);
}
}
