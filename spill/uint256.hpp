#pragma once

#include "spill/bytes.hpp"

#include <cstdint>
#include <string>

namespace fq {
// Unsigned 256-bit integer stored as four little-endian 64-bit limbs.
// It holds every quantity needed for exact integer population variance:
// a group's sum of squares (at most count * 2^126 < 2^190) and the final
// numerator count * sum_of_squares - sum^2 (at most ~2^254).
struct U256 {
    std::uint64_t limb[4]{};

    U256() = default;
    [[nodiscard]] static U256 from_u128(UWide value) noexcept;
    [[nodiscard]] static U256 square_signed(Wide value) noexcept;
    [[nodiscard]] bool is_zero() const noexcept;
    [[nodiscard]] int compare(const U256& other) const noexcept;
    U256& add(const U256& other);
    [[nodiscard]] U256 subtract(const U256& other) const;
    [[nodiscard]] U256 multiply(std::uint64_t factor) const;
    [[nodiscard]] U256 divide(std::uint64_t divisor) const;
    [[nodiscard]] std::uint64_t modulo(std::uint64_t divisor) const;
    [[nodiscard]] std::string decimal() const;
    friend bool operator==(const U256&, const U256&) = default;
};

[[nodiscard]] std::uint64_t gcd_u256(const U256& value, std::uint64_t other);
}
