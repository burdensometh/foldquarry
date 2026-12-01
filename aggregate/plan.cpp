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

bool is_decimal_ordinal(std::string_view token) noexcept
{
    return !token.empty() &&
        std::ranges::all_of(token, [](char character) {
            return character >= '0' && character <= '9';
        });
}

// Resolves a field reference that may be a display name or a decimal stable
// column number. A single trailing (or leading) '?' marks the column optional.
std::size_t resolve_field_reference(const Schema& schema, std::string_view reference,
                                    bool& optional)
{
    optional = false;
    if (!reference.empty() && reference.back() == '?') {
        optional = true;
        reference.remove_suffix(1);
    } else if (!reference.empty() && reference.front() == '?') {
        optional = true;
        reference.remove_prefix(1);
    }
    if (reference.empty()) {
        throw std::invalid_argument("aggregate field reference is empty");
    }
    if (is_decimal_ordinal(reference)) {
        const auto ordinal = checked_size(parse_unsigned(reference));
        if (ordinal >= schema.size()) {
            throw std::invalid_argument("stable column number out of range: " +
                std::string(reference));
        }
        return ordinal;
    }
    return schema.find(reference);
}

Expression parse_expression(const Schema& schema, std::string_view spec, bool stable)
{
    const auto equals = spec.find('=');
    if (equals == std::string_view::npos) {
        throw std::invalid_argument("expected aggregate alias=operation[:column]");
    }
    const auto alias = std::string(spec.substr(0, equals));
    spec.remove_prefix(equals + 1);
    if (spec == "count") {
        return {alias, Operation::count_all, std::nullopt, false};
    }
    const auto colon = spec.find(':');
    if (colon == std::string_view::npos) {
        throw std::invalid_argument("aggregate operation requires an input column");
    }
    const auto op = spec.substr(0, colon);
    const auto reference = spec.substr(colon + 1);
    bool optional = false;
    std::size_t field;
    if (stable) {
        field = resolve_field_reference(schema, reference, optional);
    } else {
        if (reference.find('?') != std::string_view::npos) {
            throw std::invalid_argument("optional column marker requires stable column binding");
        }
        field = schema.find(reference);
    }
    if (op == "count") {
        return {alias, Operation::count, field, optional};
    }
    if (op == "sum") {
        return {alias, Operation::sum, field, optional};
    }
    if (op == "avg") {
        return {alias, Operation::average, field, optional};
    }
    throw std::invalid_argument("unknown aggregate operation: " + std::string(op));
}

std::string describe(const Schema& schema, const KeyLayout& keys, std::span<const Expression> expressions)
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
        out.u8(static_cast<std::uint8_t>(expression.optional ? 1 : 0));
    }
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

Plan::Plan(Schema schema, std::vector<std::size_t> groups, std::vector<Expression> expressions)
    : schema_(std::move(schema)), keys_(schema_, std::move(groups)),
      expressions_(std::move(expressions))
{
    if (expressions_.empty() || expressions_.size() > max_expressions) {
        throw std::invalid_argument("query must have between 1 and 128 aggregate expressions");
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
        if (expression.optional &&
            std::ranges::find(optional_fields_, field) == optional_fields_.end()) {
            optional_fields_.push_back(field);
        }
        outputs_.push_back({expression.name, expression.operation, slot});
    }
    descriptor_ = describe(schema_, keys_, expressions_);
}

Plan Plan::bind(Schema schema, std::span<const std::string> groups, std::span<const std::string> expressions)
{
    std::vector<std::size_t> columns;
    columns.reserve(groups.size());
    for (const auto& name : groups) {
        columns.push_back(schema.find(name));
    }
    std::vector<Expression> bound;
    bound.reserve(expressions.size());
    for (const auto& expression : expressions) {
        bound.push_back(parse_expression(schema, expression, false));
    }
    return Plan(std::move(schema), std::move(columns), std::move(bound));
}

Plan Plan::bind_stable(Schema schema, std::span<const std::string> groups,
                       std::span<const std::string> expressions)
{
    std::vector<std::size_t> columns;
    columns.reserve(groups.size());
    for (const auto& token : groups) {
        bool optional = false;
        const auto ordinal = resolve_field_reference(schema, token, optional);
        if (optional) {
            throw std::invalid_argument("group columns cannot be declared optional: " + token);
        }
        columns.push_back(ordinal);
    }
    std::vector<Expression> bound;
    bound.reserve(expressions.size());
    for (const auto& expression : expressions) {
        bound.push_back(parse_expression(schema, expression, true));
    }
    return Plan(std::move(schema), std::move(columns), std::move(bound));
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
        const auto optional_flag = in.u8();
        if (optional_flag > 1) {
            throw std::runtime_error("malformed plan optional flag");
        }
        std::optional<std::size_t> binding;
        if (field != no_field) {
            binding = field;
        }
        expressions.push_back({std::string(name), operation, binding, optional_flag != 0});
    }
    in.end();
    return Plan(std::move(schema), std::move(columns), std::move(expressions));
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

const std::vector<std::size_t>& Plan::optional_fields() const noexcept
{
    return optional_fields_;
}

bool Plan::is_optional_field(std::size_t field) const noexcept
{
    return std::ranges::find(optional_fields_, field) != optional_fields_.end();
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
