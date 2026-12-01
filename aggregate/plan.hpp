#pragma once

#include "keys/key.hpp"

#include <optional>

namespace fq {
enum class Operation : std::uint8_t { count_all = 1, count = 2, sum = 3, average = 4 };

struct Expression {
    std::string name;
    Operation operation;
    std::optional<std::size_t> field;
    friend bool operator==(const Expression&, const Expression&) = default;
};

struct MeasureLayout {
    std::size_t field;
    bool sums;
};

struct OutputBinding {
    std::string name;
    Operation operation;
    std::size_t measure;
};

class Plan {
public:
    Plan(Schema schema, std::vector<std::size_t> groups, std::vector<Expression> expressions,
         bool rollup = false);
    [[nodiscard]] static Plan bind(Schema schema, std::span<const std::string> groups,
                                   std::span<const std::string> expressions, bool rollup = false);
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] const KeyLayout& keys() const noexcept;
    [[nodiscard]] const std::vector<OutputBinding>& outputs() const noexcept;
    [[nodiscard]] const std::vector<MeasureLayout>& measures() const noexcept;
    [[nodiscard]] const std::vector<Expression>& expressions() const noexcept;
    [[nodiscard]] bool rollup() const noexcept;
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
    bool rollup_;
};

constexpr std::size_t max_expressions = 128;
[[nodiscard]] std::string_view operation_name(Operation op);
}
