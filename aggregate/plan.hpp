#pragma once

#include "keys/key.hpp"

#include <optional>

namespace fq {
enum class Operation : std::uint8_t { count_all = 1, count = 2, sum = 3, average = 4 };

enum class Compare : std::uint8_t {
    equal = 1,
    not_equal = 2,
    less = 3,
    less_equal = 4,
    greater = 5,
    greater_equal = 6,
};

struct Condition {
    std::size_t field;
    Compare compare;
    std::int64_t value;
    friend bool operator==(const Condition&, const Condition&) = default;
};

struct Expression {
    std::string name;
    Operation operation;
    std::optional<std::size_t> field;
    std::optional<Condition> condition;
    friend bool operator==(const Expression&, const Expression&) = default;
};

struct MeasureLayout {
    // A conditional COUNT(*) has no value field; it only accumulates a count.
    std::optional<std::size_t> field;
    bool sums;
    std::optional<Condition> condition;
    friend bool operator==(const MeasureLayout&, const MeasureLayout&) = default;
};

constexpr std::size_t no_measure = static_cast<std::size_t>(-1);

struct OutputBinding {
    std::string name;
    Operation operation;
    std::size_t measure;
};

class Plan {
public:
    Plan(Schema schema, std::vector<std::size_t> groups, std::vector<Expression> expressions);
    [[nodiscard]] static Plan bind(Schema schema, std::span<const std::string> groups,
                                   std::span<const std::string> expressions);
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] const KeyLayout& keys() const noexcept;
    [[nodiscard]] const std::vector<OutputBinding>& outputs() const noexcept;
    [[nodiscard]] const std::vector<MeasureLayout>& measures() const noexcept;
    [[nodiscard]] const std::vector<Expression>& expressions() const noexcept;
    [[nodiscard]] const std::string& descriptor() const noexcept;
    [[nodiscard]] std::uint64_t fingerprint() const noexcept;
    [[nodiscard]] static Plan decode(std::string_view bytes);
private:
    Schema schema_;
    KeyLayout keys_;
    std::vector<Expression> expressions_;
    std::vector<OutputBinding> outputs_;
    std::vector<MeasureLayout> measures_;
    std::string descriptor_;
};

constexpr std::size_t max_expressions = 128;
[[nodiscard]] std::string_view operation_name(Operation op);
[[nodiscard]] std::string_view compare_symbol(Compare compare);
[[nodiscard]] bool compare_matches(Compare compare, std::int64_t left, std::int64_t right) noexcept;
[[nodiscard]] std::string condition_text(const Schema& schema, const std::optional<Condition>& condition);
}
