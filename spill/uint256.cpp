#include "spill/uint256.hpp"

#include <algorithm>
#include <stdexcept>

namespace fq {
U256 U256::from_u128(UWide value) noexcept
{
    U256 result;
    result.limb[0] = static_cast<std::uint64_t>(value);
    result.limb[1] = static_cast<std::uint64_t>(value >> 64);
    return result;
}

U256 U256::square_signed(Wide value) noexcept
{
    const auto bits = static_cast<UWide>(value);
    const UWide magnitude = value < 0 ? UWide{0} - bits : bits;
    const auto low = static_cast<std::uint64_t>(magnitude);
    const auto high = static_cast<std::uint64_t>(magnitude >> 64);
    const UWide p0 = static_cast<UWide>(low) * low;
    const UWide p1 = static_cast<UWide>(low) * high;
    const UWide p2 = static_cast<UWide>(high) * high;
    U256 result;
    result.limb[0] = static_cast<std::uint64_t>(p0);
    UWide accumulator = (p0 >> 64) + static_cast<std::uint64_t>(p1) +
                        static_cast<std::uint64_t>(p1);
    result.limb[1] = static_cast<std::uint64_t>(accumulator);
    accumulator = (accumulator >> 64) + (p1 >> 64) + (p1 >> 64) +
                  static_cast<std::uint64_t>(p2);
    result.limb[2] = static_cast<std::uint64_t>(accumulator);
    accumulator = (accumulator >> 64) + (p2 >> 64);
    result.limb[3] = static_cast<std::uint64_t>(accumulator);
    return result;
}

bool U256::is_zero() const noexcept
{
    return limb[0] == 0 && limb[1] == 0 && limb[2] == 0 && limb[3] == 0;
}

int U256::compare(const U256& other) const noexcept
{
    for (int index = 3; index >= 0; --index) {
        if (limb[index] != other.limb[index]) {
            return limb[index] < other.limb[index] ? -1 : 1;
        }
    }
    return 0;
}

U256& U256::add(const U256& other)
{
    UWide carry = 0;
    for (int index = 0; index < 4; ++index) {
        const UWide total = static_cast<UWide>(limb[index]) + other.limb[index] + carry;
        limb[index] = static_cast<std::uint64_t>(total);
        carry = total >> 64;
    }
    if (carry != 0) {
        throw std::overflow_error("256-bit accumulation overflow");
    }
    return *this;
}

U256 U256::subtract(const U256& other) const
{
    U256 result;
    std::uint64_t borrow = 0;
    for (int index = 0; index < 4; ++index) {
        const auto left = limb[index];
        const auto right = other.limb[index];
        result.limb[index] = left - right - borrow;
        borrow = left < right || (left == right && borrow != 0) ? 1U : 0U;
    }
    if (borrow != 0) {
        throw std::runtime_error("variance numerator cannot be negative");
    }
    return result;
}

U256 U256::multiply(std::uint64_t factor) const
{
    U256 result;
    UWide carry = 0;
    for (int index = 0; index < 4; ++index) {
        const UWide total = static_cast<UWide>(limb[index]) * factor + carry;
        result.limb[index] = static_cast<std::uint64_t>(total);
        carry = total >> 64;
    }
    if (carry != 0) {
        throw std::overflow_error("256-bit product overflow");
    }
    return result;
}

U256 U256::divide(std::uint64_t divisor) const
{
    if (divisor == 0) {
        throw std::invalid_argument("division by zero");
    }
    U256 result;
    UWide remainder = 0;
    for (int index = 3; index >= 0; --index) {
        const UWide current = (remainder << 64) | limb[index];
        result.limb[index] = static_cast<std::uint64_t>(current / divisor);
        remainder = current % divisor;
    }
    return result;
}

std::uint64_t U256::modulo(std::uint64_t divisor) const
{
    if (divisor == 0) {
        throw std::invalid_argument("modulo by zero");
    }
    UWide remainder = 0;
    for (int index = 3; index >= 0; --index) {
        remainder = (remainder << 64) | limb[index];
        remainder %= divisor;
    }
    return static_cast<std::uint64_t>(remainder);
}

std::string U256::decimal() const
{
    if (is_zero()) {
        return "0";
    }
    std::string result;
    U256 value = *this;
    while (!value.is_zero()) {
        result.push_back(static_cast<char>('0' + value.modulo(10)));
        value = value.divide(10);
    }
    std::ranges::reverse(result);
    return result;
}

std::uint64_t gcd_u256(const U256& value, std::uint64_t other)
{
    U256 reduced = value;
    std::uint64_t smaller = other;
    while (smaller != 0) {
        const auto remainder = reduced.modulo(smaller);
        reduced = U256::from_u128(smaller);
        smaller = remainder;
    }
    if (reduced.limb[1] != 0 || reduced.limb[2] != 0 || reduced.limb[3] != 0) {
        throw std::runtime_error("gcd exceeds 64-bit denominator width");
    }
    return reduced.limb[0];
}
}
