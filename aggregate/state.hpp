#pragma once

#include "aggregate/plan.hpp"

namespace fq {
struct Measure {
    std::uint64_t count{};
    Wide sum{};
    friend bool operator==(const Measure&, const Measure&) = default;
};

struct Partial {
    explicit Partial(const Plan& plan);
    std::uint64_t rows = 0;
    std::vector<Measure> measures;
    friend bool operator==(const Partial&, const Partial&) = default;
};

struct PartialRow {
    Key key;
    Partial partial;
};

struct Fraction {
    Wide numerator;
    std::uint64_t denominator;
    friend bool operator==(const Fraction&, const Fraction&) = default;
};

using Value = std::variant<std::monostate, std::uint64_t, Wide, Fraction>;

class BatchMeasures {
public:
    BatchMeasures(const Plan& plan, const Batch& batch);
    void add(Partial& partial, std::size_t row) const;
private:
    struct Lane {
        std::span<const std::uint8_t> valid;
        std::span<const std::int64_t> integers;
    };
    std::size_t rows_;
    std::vector<Lane> lanes_;
    std::vector<std::span<const std::uint8_t>> condition_valid_;
    std::vector<std::span<const std::int64_t>> condition_values_;
    std::vector<MeasureLayout> partial_layout_;
};

void merge_partial(Partial& destination, const Partial& source, const Plan& plan);
void validate_partial(const Partial& partial, const Plan& plan);
void put_partial(Encoder& output, const Partial& partial);
[[nodiscard]] Partial get_partial(Decoder& input, const Plan& plan);
[[nodiscard]] std::vector<Value> finalize(const Plan& plan, const Partial& partial);
[[nodiscard]] Fraction fraction(Wide sum, std::uint64_t count);
[[nodiscard]] std::string wide_text(Wide value);
[[nodiscard]] std::string value_text(const Value& value);
}
