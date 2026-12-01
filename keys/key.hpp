#pragma once

#include "column/batch.hpp"
#include "spill/bytes.hpp"

#include <compare>

namespace fq {
struct Key {
    std::string bytes;
    friend bool operator==(const Key&, const Key&) = default;
    [[nodiscard]] std::strong_ordering operator<=>(const Key& other) const noexcept;
};

struct KeyHash {
    [[nodiscard]] std::size_t operator()(const Key& key) const noexcept;
};

class KeyLayout {
public:
    KeyLayout(const Schema& schema, std::vector<std::size_t> fields);
    [[nodiscard]] const std::vector<std::size_t>& fields() const noexcept;
    [[nodiscard]] const std::vector<Type>& types() const noexcept;
    [[nodiscard]] std::vector<Cell> decode(const Key& key) const;
    [[nodiscard]] Key encode(std::span<const Cell> cells) const;
    void validate(const Key& key) const;
    [[nodiscard]] std::uint64_t fingerprint() const noexcept;
private:
    std::vector<std::size_t> fields_;
    std::vector<Type> types_;
    std::uint64_t fingerprint_;
};

[[nodiscard]] std::uint32_t partition_of(const Key& key, std::uint32_t partitions);
void append_null(Key& key);
void append_integer(Key& key, std::int64_t value);
void append_text(Key& key, std::string_view value);
// Encoded key bytes of one text cell, reusable across a dictionary-encoded lane.
[[nodiscard]] std::string text_cell_bytes(std::string_view value);
// Appends bytes produced by text_cell_bytes, enforcing the v1 key limit.
void append_cell_bytes(Key& key, std::string_view bytes);
}
