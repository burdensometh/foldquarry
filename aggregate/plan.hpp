#pragma once

#include "keys/key.hpp"

#include <optional>

namespace fq {
enum class Operation : std::uint8_t { count_all = 1, count = 2, sum = 3, average = 4 };

struct Expression {
    std::string name;
    Operation operation;
    std::optional<std::size_t> field;
    // Stable-ordinal bindings may mark a measure column as optional: a batch
    // segment that omits the logical column contributes all-NULL values.
    bool optional = false;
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
    Plan(Schema schema, std::vector<std::size_t> groups, std::vector<Expression> expressions);
    [[nodiscard]] static Plan bind(Schema schema, std::span<const std::string> groups,
                                   std::span<const std::string> expressions);
    // Stable-column-number binding for schema-evolved FQBATCH2 archives. Group
    // tokens and aggregate field references may be decimal stable ordinals
    // (a trailing '?' on a measure reference declares the logical column
    // optional); non-numeric tokens still resolve against the logical names.
    [[nodiscard]] static Plan bind_stable(Schema schema, std::span<const std::string> groups,
                                          std::span<const std::string> expressions);
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] const KeyLayout& keys() const noexcept;
    [[nodiscard]] const std::vector<OutputBinding>& outputs() const noexcept;
    [[nodiscard]] const std::vector<MeasureLayout>& measures() const noexcept;
    [[nodiscard]] const std::vector<Expression>& expressions() const noexcept;
    // Stable ordinals of measure columns declared optional by the binding.
    [[nodiscard]] const std::vector<std::size_t>& optional_fields() const noexcept;
    [[nodiscard]] bool is_optional_field(std::size_t field) const noexcept;
    [[nodiscard]] const std::string& descriptor() const noexcept;
    [[nodiscard]] std::uint64_t fingerprint() const noexcept;
    [[nodiscard]] static Plan decode(std::string_view bytes);
private:
    Schema schema_;
    KeyLayout keys_;
    std::vector<Expression> expressions_;
    std::vector<OutputBinding> outputs_;
    std::vector<MeasureLayout> measures_;
    std::vector<std::size_t> optional_fields_;
    std::string descriptor_;
};

constexpr std::size_t max_expressions = 128;
[[nodiscard]] std::string_view operation_name(Operation op);
}
