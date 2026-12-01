#pragma once

#include "column/schema.hpp"

#include <bit>
#include <span>

namespace fq {
using Wide = __int128_t;
using UWide = __uint128_t;

struct U256;

class Encoder {
public:
    void u8(std::uint8_t value);
    void u32(std::uint32_t value);
    void u64(std::uint64_t value);
    void wide(Wide value);
    void u256(const U256& value);
    void raw(std::string_view value);
    void text(std::string_view value);
    [[nodiscard]] const std::string& bytes() const noexcept;
private:
    std::string data_;
    void ensure(std::size_t size) const;
};

class Decoder {
public:
    explicit Decoder(std::string_view bytes);
    [[nodiscard]] std::uint8_t u8();
    [[nodiscard]] std::uint32_t u32();
    [[nodiscard]] std::uint64_t u64();
    [[nodiscard]] Wide wide();
    [[nodiscard]] U256 u256();
    [[nodiscard]] std::string_view raw(std::size_t count);
    [[nodiscard]] std::string_view text(std::size_t limit = max_record_bytes);
    void end() const;
private:
    std::string_view remaining_;
};

class Digest {
public:
    Digest() = default;
    explicit Digest(std::uint64_t state) noexcept;
    void add(std::string_view bytes) noexcept;
    [[nodiscard]] std::uint64_t value() const noexcept;
private:
    std::uint64_t state_ = 14695981039346656037ULL;
};

void put_schema(Encoder& out, const Schema& schema);
[[nodiscard]] Schema get_schema(Decoder& in);
[[nodiscard]] std::uint64_t digest(std::string_view bytes) noexcept;
[[nodiscard]] std::string hex_digest(std::uint64_t value);
}
