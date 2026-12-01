#pragma once

#include "aggregate/plan.hpp"

#include <compare>

namespace fq {
struct Measure {
    std::uint64_t count{};
    Wide sum{};
    friend bool operator==(const Measure&, const Measure&) = default;
};

// Global row position of a source record: zero-based batch ordinal and
// zero-based row ordinal within that batch. Empty batches occupy an ordinal
// but never supply a representative, so they cannot shift later positions.
struct Origin {
    std::uint64_t batch = 0;
    std::uint64_t row = 0;
    friend bool operator==(const Origin&, const Origin&) = default;
    friend auto operator<=>(const Origin&, const Origin&) = default;
};

// Earliest source record observed for a group in the sealed input's global
// order. Aggregates never consult the group key or measure, so a NULL measure
// still lets its row become the representative.
struct Representative {
    Origin origin;
    bool found = false;
    friend bool operator==(const Representative&, const Representative&) = default;
};

void observe(Representative& representative, Origin origin);
void merge_representative(Representative& destination, const Representative& source);

struct Partial {
    explicit Partial(const Plan& plan);
    std::uint64_t rows = 0;
    std::vector<Measure> measures;
    Representative representative;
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
    void add(Partial& partial, std::size_t row, Origin origin) const;
private:
    struct Lane {
        std::span<const std::uint8_t> valid;
        std::span<const std::int64_t> integers;
    };
    std::size_t rows_;
    std::vector<Lane> lanes_;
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
