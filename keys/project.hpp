#pragma once

#include "keys/key.hpp"

namespace fq {
struct KeyWindow {
    std::vector<Key> keys;
    std::uint64_t capacity_bytes;
};

class KeyProjection {
public:
    KeyProjection(const KeyLayout& layout, const Batch& batch);
    [[nodiscard]] std::vector<Key> encode(std::size_t begin, std::size_t end) const;
    [[nodiscard]] KeyWindow bounded(std::size_t begin, std::size_t max_rows,
                                    std::uint64_t budget) const;
private:
    struct Lane {
        std::span<const std::uint8_t> validity;
        std::span<const std::int64_t> integers;
        std::span<const std::string> texts;
        std::span<const std::uint32_t> codes;
        // Encoded key bytes per dictionary entry, shared by every row with that code.
        std::vector<std::string> cell_bytes;
        Type type = Type::integer;
        bool dictionary = false;
    };
    std::vector<Lane> lanes_;
    std::size_t rows_;
    [[nodiscard]] std::uint64_t width_upper_bound(std::size_t row) const;
};
}
