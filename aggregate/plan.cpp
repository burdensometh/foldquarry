#include "aggregate/plan.hpp"

#include <algorithm>
#include <bit>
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

bool has_operator(std::string_view text) noexcept
{
    return text.find_first_of("=!<>") != std::string_view::npos;
}

Condition parse_condition(const Schema& schema, std::string_view spec)
{
    const auto position = spec.find_first_of("=!<>");
    if (position == std::string_view::npos) {
        throw std::invalid_argument("condition requires an integer comparison: " + std::string(spec));
    }
    const auto name = spec.substr(0, position);
    const auto field = schema.find(name);
    if (schema.at(field).type != Type::integer) {
        throw std::invalid_argument("condition column must be an integer field: " + std::string(name));
    }
    auto rest = spec.substr(position);
    Compare compare = Compare::equal;
    std::size_t width = 0;
    switch (rest.front()) {
    case '=':
        compare = Compare::equal;
        width = 1;
        break;
    case '!':
        compare = Compare::not_equal;
        width = 2;
        break;
    case '<':
        compare = rest.size() > 1 && rest[1] == '=' ? Compare::less_equal : Compare::less;
        width = compare == Compare::less_equal ? 2 : 1;
        break;
    case '>':
        compare = rest.size() > 1 && rest[1] == '=' ? Compare::greater_equal : Compare::greater;
        width = compare == Compare::greater_equal ? 2 : 1;
        break;
    default:
        throw std::invalid_argument("unknown comparison in condition: " + std::string(spec));
    }
    if (compare == Compare::not_equal && (rest.size() < 2 || rest[1] != '=')) {
        throw std::invalid_argument("unknown comparison in condition: " + std::string(spec));
    }
    const auto literal = rest.substr(width);
    if (literal.empty() || has_operator(literal.substr(1))) {
        throw std::invalid_argument("condition requires one integer literal: " + std::string(spec));
    }
    return {field, compare, parse_integer(literal)};
}

std::vector<std::string_view> split_parts(std::string_view spec)
{
    std::vector<std::string_view> parts;
    for (;;) {
        const auto colon = spec.find(':');
        parts.push_back(spec.substr(0, colon));
        if (colon == std::string_view::npos) {
            return parts;
        }
        spec.remove_prefix(colon + 1);
    }
}

Expression parse_expression(const Schema& schema, std::string_view spec)
{
    const auto equals = spec.find('=');
    if (equals == std::string_view::npos) {
        throw std::invalid_argument("expected aggregate alias=operation[:column]");
    }
    const auto alias = std::string(spec.substr(0, equals));
    const auto parts = split_parts(spec.substr(equals + 1));
    if (parts.size() > 3) {
        throw std::invalid_argument("aggregate has too many ':' components: " + std::string(spec));
    }
    const auto op = parts.front();
    if (op == "count" && parts.size() == 1) {
        return {alias, Operation::count_all, std::nullopt, std::nullopt};
    }
    if (op != "count" && op != "sum" && op != "avg") {
        throw std::invalid_argument("unknown aggregate operation: " + std::string(op));
    }
    const auto operation = op == "count" ? Operation::count : op == "sum" ? Operation::sum
                                                                          : Operation::average;
    if (parts.size() == 2 && has_operator(parts[1]) && op != "count") {
        // Alias=sum:column OP literal aggregates the comparison column itself.
        auto condition = parse_condition(schema, parts[1]);
        return {alias, operation, condition.field, condition};
    }
    if (parts.size() == 2 && has_operator(parts[1])) {
        return {alias, Operation::count_all, std::nullopt, parse_condition(schema, parts[1])};
    }
    if (parts.size() == 2 && op == "count" && parts[1] == "*") {
        return {alias, Operation::count_all, std::nullopt, std::nullopt};
    }
    if (parts.size() < 2) {
        throw std::invalid_argument("aggregate operation requires an input column");
    }
    const auto field = schema.find(parts[1]);
    std::optional<Condition> condition;
    if (parts.size() == 3) {
        condition = parse_condition(schema, parts[2]);
    }
    return {alias, operation, field, condition};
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
        out.u8(static_cast<std::uint8_t>(expression.condition.has_value()));
        if (expression.condition) {
            out.u32(static_cast<std::uint32_t>(expression.condition->field));
            out.u8(static_cast<std::uint8_t>(expression.condition->compare));
            out.u64(std::bit_cast<std::uint64_t>(expression.condition->value));
        }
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

std::string_view compare_symbol(Compare compare)
{
    switch (compare) {
    case Compare::equal: return "=";
    case Compare::not_equal: return "!=";
    case Compare::less: return "<";
    case Compare::less_equal: return "<=";
    case Compare::greater: return ">";
    case Compare::greater_equal: return ">=";
    }
    throw std::invalid_argument("unknown comparison operator");
}

bool compare_matches(Compare compare, std::int64_t left, std::int64_t right) noexcept
{
    switch (compare) {
    case Compare::equal: return left == right;
    case Compare::not_equal: return left != right;
    case Compare::less: return left < right;
    case Compare::less_equal: return left <= right;
    case Compare::greater: return left > right;
    case Compare::greater_equal: return left >= right;
    }
    return false;
}

std::string condition_text(const Schema& schema, const std::optional<Condition>& condition)
{
    if (!condition) {
        return {};
    }
    return schema.at(condition->field).name + std::string(compare_symbol(condition->compare)) +
        std::to_string(condition->value);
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
        if (expression.condition) {
            static_cast<void>(compare_symbol(expression.condition->compare));
            if (expression.condition->field >= schema_.size()) {
                throw std::invalid_argument("condition column ordinal out of range");
            }
            if (schema_.at(expression.condition->field).type != Type::integer) {
                throw std::invalid_argument("condition column must be an integer field");
            }
        }
        if (expression.operation == Operation::count_all) {
            if (expression.field) {
                throw std::invalid_argument("COUNT(*) cannot bind an input field");
            }
            if (!expression.condition) {
                outputs_.push_back({expression.name, expression.operation, no_measure});
                continue;
            }
        } else {
            if (!expression.field) {
                throw std::invalid_argument("aggregate requires an input field");
            }
            if (*expression.field >= schema_.size()) {
                throw std::invalid_argument("aggregate input column ordinal out of range");
            }
            const auto sums = needs_integer(expression.operation);
            if (sums && schema_.at(*expression.field).type != Type::integer) {
                throw std::invalid_argument("numeric aggregate needs int column: " +
                                            schema_.at(*expression.field).name);
            }
        }
        const auto sums = needs_integer(expression.operation);
        const auto found = std::ranges::find_if(measures_, [&](const MeasureLayout& layout) {
            return layout.field == expression.field && layout.condition == expression.condition;
        });
        const auto slot = static_cast<std::size_t>(found - measures_.begin());
        if (found == measures_.end()) {
            measures_.push_back({expression.field, sums, expression.condition});
        } else {
            found->sums |= sums;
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
        bound.push_back(parse_expression(schema, expression));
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
        std::optional<std::size_t> binding;
        if (field != no_field) {
            binding = field;
        }
        std::optional<Condition> condition;
        const auto flagged = in.u8();
        if (flagged > 1) {
            throw std::runtime_error("malformed plan condition marker");
        }
        if (flagged == 1) {
            const auto condition_field = in.u32();
            const auto compare = static_cast<Compare>(in.u8());
            const auto value = std::bit_cast<std::int64_t>(in.u64());
            condition = Condition{condition_field, compare, value};
        }
        expressions.push_back({std::string(name), operation, binding, condition});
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

const std::string& Plan::descriptor() const noexcept
{
    return descriptor_;
}

std::uint64_t Plan::fingerprint() const noexcept
{
    return digest(descriptor_);
}
}
