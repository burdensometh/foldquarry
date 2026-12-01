#include "spill/bytes.hpp"

#include "spill/uint256.hpp"

#include <array>
#include <limits>
#include <stdexcept>

namespace fq {
void Encoder::ensure(std::size_t size) const
{
    if (size > max_record_bytes || data_.size() > max_record_bytes - size) {
        throw std::length_error("encoded record exceeds v1 limit");
    }
}

void Encoder::u8(std::uint8_t value)
{
    ensure(1);
    data_.push_back(static_cast<char>(value));
}

void Encoder::u32(std::uint32_t value)
{
    ensure(4);
    for (unsigned shift = 0; shift != 32; shift += 8) {
        data_.push_back(static_cast<char>((value >> shift) & 0xffU));
    }
}

void Encoder::u64(std::uint64_t value)
{
    ensure(8);
    for (unsigned shift = 0; shift != 64; shift += 8) {
        data_.push_back(static_cast<char>((value >> shift) & 0xffU));
    }
}

void Encoder::wide(Wide value)
{
    const auto bits = std::bit_cast<UWide>(value);
    u64(static_cast<std::uint64_t>(bits));
    u64(static_cast<std::uint64_t>(bits >> 64));
}

void Encoder::u256(const U256& value)
{
    for (const auto limb : value.limb) {
        u64(limb);
    }
}

void Encoder::raw(std::string_view value)
{
    ensure(value.size());
    data_.append(value);
}

void Encoder::text(std::string_view value)
{
    ensure(4);
    if (value.size() > max_record_bytes - data_.size() - 4) {
        throw std::length_error("text field exceeds v1 record limit");
    }
    u32(static_cast<std::uint32_t>(value.size()));
    raw(value);
}

const std::string& Encoder::bytes() const noexcept
{
    return data_;
}

Decoder::Decoder(std::string_view bytes) : remaining_(bytes)
{
}

std::string_view Decoder::raw(std::size_t count)
{
    if (count > remaining_.size()) {
        throw std::runtime_error("truncated v1 field");
    }
    const auto value = remaining_.substr(0, count);
    remaining_.remove_prefix(count);
    return value;
}

std::uint8_t Decoder::u8()
{
    return static_cast<std::uint8_t>(raw(1).front());
}

std::uint32_t Decoder::u32()
{
    std::uint32_t number = 0;
    const auto bytes = raw(4);
    for (std::size_t index = 0; index < bytes.size(); ++index) {
        number |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(bytes[index])) << (index * 8);
    }
    return number;
}

std::uint64_t Decoder::u64()
{
    std::uint64_t number = 0;
    const auto bytes = raw(8);
    for (std::size_t index = 0; index < bytes.size(); ++index) {
        number |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(bytes[index])) << (index * 8);
    }
    return number;
}

Wide Decoder::wide()
{
    const auto low = u64();
    const auto high = u64();
    return std::bit_cast<Wide>((static_cast<UWide>(high) << 64) | low);
}

U256 Decoder::u256()
{
    U256 value;
    for (auto& limb : value.limb) {
        limb = u64();
    }
    return value;
}

std::string_view Decoder::text(std::size_t limit)
{
    const auto size = u32();
    if (size > limit) {
        throw std::runtime_error("encoded text length exceeds limit");
    }
    return raw(size);
}

void Decoder::end() const
{
    if (!remaining_.empty()) {
        throw std::runtime_error("unexpected bytes at end of v1 record");
    }
}

Digest::Digest(std::uint64_t state) noexcept : state_(state)
{
}

void Digest::add(std::string_view bytes) noexcept
{
    for (const auto byte : bytes) {
        state_ ^= static_cast<unsigned char>(byte);
        state_ *= 1099511628211ULL;
    }
}

std::uint64_t Digest::value() const noexcept
{
    return state_;
}

void put_schema(Encoder& out, const Schema& schema)
{
    out.u32(static_cast<std::uint32_t>(schema.size()));
    for (const auto& field : schema.fields()) {
        out.text(field.name);
        out.u8(static_cast<std::uint8_t>(field.type));
    }
}

Schema get_schema(Decoder& in)
{
    const auto width = in.u32();
    if (width == 0 || width > max_fields) {
        throw std::runtime_error("invalid v1 schema width");
    }
    std::vector<Field> fields;
    fields.reserve(width);
    for (std::uint32_t index = 0; index < width; ++index) {
        const auto field = in.text(64);
        const auto type = static_cast<Type>(in.u8());
        fields.push_back({std::string(field), type});
    }
    return Schema(std::move(fields));
}

std::uint64_t digest(std::string_view bytes) noexcept
{
    Digest result;
    result.add(bytes);
    return result.value();
}

std::string hex_digest(std::uint64_t value)
{
    constexpr std::string_view digits = "0123456789abcdef";
    std::string result(16, '0');
    for (auto it = result.rbegin(); it != result.rend(); ++it) {
        *it = digits[static_cast<std::size_t>(value & 0xfU)];
        value >>= 4;
    }
    return result;
}
}
