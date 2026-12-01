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

// Tiered partial-sum encoding used by the FQSPILL2 record layout.
//   none   : the measure has no non-NULL input (count == 0); no sum payload.
//   narrow : the exact sum fits in signed int64; an 8-byte two's complement payload.
//   wide   : the exact sum needs signed 128 bits; a 16-byte payload.
// All-NULL (count == 0) and a valid zero sum (count > 0, sum == 0) stay distinct:
// the count is always encoded and the zero case uses the narrow tier.
enum class SumTier : std::uint8_t {
    none = 0,
    narrow = 1,
    wide = 2
};

[[nodiscard]] SumTier tier_for_measure(const Measure& measure) noexcept;
[[nodiscard]] bool fits_int64(Wide value) noexcept;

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
};

void merge_partial(Partial& destination, const Partial& source, const Plan& plan);
void validate_partial(const Partial& partial, const Plan& plan);
// Legacy FQSPILL1 record codec: u64 rows, then per measure u64 count + i128 sum.
void put_partial(Encoder& output, const Partial& partial);
[[nodiscard]] Partial get_partial(Decoder& input, const Plan& plan);
// Compact FQSPILL2 record codec: u64 rows, then per measure u64 count + u8 tier
// and the tier-selected sum payload (none: 0 bytes, narrow: 8, wide: 16).
void put_partial_tiered(Encoder& output, const Partial& partial);
[[nodiscard]] Partial get_partial_tiered(Decoder& input, const Plan& plan);
// Encode a single measure with its tier tag; exposed for format tests and tools.
void put_measure_tiered(Encoder& output, const Measure& measure);
[[nodiscard]] Measure get_measure_tiered(Decoder& input);
[[nodiscard]] std::vector<Value> finalize(const Plan& plan, const Partial& partial);
[[nodiscard]] Fraction fraction(Wide sum, std::uint64_t count);
[[nodiscard]] std::string wide_text(Wide value);
[[nodiscard]] std::string value_text(const Value& value);
}
