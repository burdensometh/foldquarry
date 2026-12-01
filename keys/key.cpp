#include "keys/key.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fq {
namespace {
constexpr auto sign_bit = 1ULL << 63;
constexpr auto null_marker = '\0';
constexpr auto value_marker = '\1';
constexpr std::size_t key_limit = max_record_bytes / 2;

void room(const Key& key, std::size_t added)
{
    if (key.bytes.size() > key_limit || added > key_limit - key.bytes.size()) {
        throw std::length_error("normalized key exceeds v1 key limit");
    }
}

class KeyCursor {
public:
    explicit KeyCursor(std::string_view bytes) : bytes_(bytes), original_(bytes)
    {
        if (bytes.size() > key_limit) {
            throw std::runtime_error("normalized key exceeds v1 key limit");
        }
    }

    [[nodiscard]] bool present()
    {
        switch (take()) {
        case null_marker:
            return false;
        case value_marker:
            return true;
        default:
            throw std::runtime_error("invalid key cell marker");
        }
    }

    [[nodiscard]] std::int64_t integer()
    {
        std::uint64_t value = 0;
        for (unsigned index = 0; index < 8; ++index) {
            value = (value << 8) | static_cast<unsigned char>(take());
        }
        value ^= sign_bit;
        return std::bit_cast<std::int64_t>(value);
    }

    void text(std::string* output)
    {
        std::size_t size = 0;
        for (;;) {
            auto byte = take();
            if (byte == '\0') {
                const auto marker = static_cast<unsigned char>(take());
                if (marker == 0) {
                    return;
                }
                if (marker != 255) {
                    throw std::runtime_error("invalid text in normalized key");
                }
            }
            if (++size > max_text_bytes) {
                throw std::runtime_error("normalized key text exceeds limit");
            }
            if (output) {
                output->push_back(byte);
            }
        }
    }

    void finish() const
    {
        if (!bytes_.empty()) {
            throw std::runtime_error("trailing bytes in normalized key");
        }
    }

    // Reads exactly `level` leading key cells. When level < types, trailing bytes are left
    // unconsumed so the caller can locate the next column boundary.
    std::vector<Cell> read_cells(std::span<const Type> types, std::size_t level)
    {
        if (level > types.size()) {
            throw std::runtime_error("rollup level exceeds key width");
        }
        std::vector<Cell> cells;
        cells.reserve(level);
        for (std::size_t index = 0; index < level; ++index) {
            if (!present()) {
                cells.emplace_back();
            } else if (types[index] == Type::integer) {
                cells.emplace_back(integer());
            } else {
                std::string text;
                this->text(&text);
                cells.emplace_back(std::move(text));
            }
        }
        return cells;
    }

    void skip_cells(std::span<const Type> types, std::size_t level)
    {
        static_cast<void>(read_cells(types, level));
    }

    [[nodiscard]] std::size_t consumed() const noexcept
    {
        return static_cast<std::size_t>(original_.size() - bytes_.size());
    }

private:
    std::string_view bytes_;
    std::string_view original_;

    char take()
    {
        if (bytes_.empty()) {
            throw std::runtime_error("truncated normalized key");
        }
        const auto byte = bytes_.front();
        bytes_.remove_prefix(1);
        return byte;
    }
};
}

std::strong_ordering Key::operator<=>(const Key& other) const noexcept
{
    const auto count = std::min(bytes.size(), other.bytes.size());
    const int comparison = std::memcmp(bytes.data(), other.bytes.data(), count);
    if (comparison != 0) {
        return comparison <=> 0;
    }
    return bytes.size() <=> other.bytes.size();
}

std::size_t KeyHash::operator()(const Key& key) const noexcept
{
    return static_cast<std::size_t>(digest(key.bytes));
}

void append_null(Key& key)
{
    room(key, 1);
    key.bytes += null_marker;
}

void append_integer(Key& key, std::int64_t value)
{
    room(key, 9);
    key.bytes += value_marker;
    const auto biased = std::bit_cast<std::uint64_t>(value) ^ sign_bit;
    for (int shift = 56; shift >= 0; shift -= 8) {
        key.bytes += static_cast<char>((biased >> shift) & 0xffU);
    }
}

void append_text(Key& key, std::string_view value)
{
    if (value.size() > max_text_bytes) {
        throw std::length_error("text key field exceeds v1 limit");
    }
    const auto zeroes = static_cast<std::size_t>(std::ranges::count(value, '\0'));
    room(key, 3 + value.size() + zeroes);
    key.bytes += value_marker;
    for (const auto byte : value) {
        key.bytes += byte;
        if (byte == '\0') {
            key.bytes += static_cast<char>(255);
        }
    }
    key.bytes.append(2, '\0');
}

KeyLayout::KeyLayout(const Schema& schema, std::vector<std::size_t> fields)
    : fields_(std::move(fields))
{
    Encoder descriptor;
    descriptor.raw("fq-key-layout-v1");
    std::unordered_set<std::size_t> selected;
    for (const auto index : fields_) {
        const auto& field = schema.at(index);
        if (!selected.insert(index).second) {
            throw std::invalid_argument("duplicate group field: " + field.name);
        }
        types_.push_back(field.type);
        descriptor.u32(static_cast<std::uint32_t>(index));
        descriptor.u8(static_cast<std::uint8_t>(field.type));
        descriptor.text(field.name);
    }
    fingerprint_ = digest(descriptor.bytes());
}

const std::vector<std::size_t>& KeyLayout::fields() const noexcept
{
    return fields_;
}

const std::vector<Type>& KeyLayout::types() const noexcept
{
    return types_;
}

std::vector<Cell> KeyLayout::decode(const Key& key) const
{
    return decode_level(key, types_.size());
}

std::vector<Cell> KeyLayout::decode_level(const Key& key, std::size_t level) const
{
    KeyCursor cursor(key.bytes);
    auto cells = cursor.read_cells(types_, level);
    if (level == types_.size()) {
        cursor.finish();
    }
    return cells;
}

Key KeyLayout::encode(std::span<const Cell> cells) const
{
    if (cells.size() != types_.size()) {
        throw std::invalid_argument("key cell count differs from layout");
    }
    Key key;
    for (std::size_t index = 0; index < cells.size(); ++index) {
        const auto& cell = cells[index];
        if (std::holds_alternative<std::monostate>(cell)) {
            append_null(key);
        } else if (types_[index] == Type::integer) {
            append_integer(key, std::get<std::int64_t>(cell));
        } else {
            append_text(key, std::get<std::string>(cell));
        }
    }
    return key;
}

void KeyLayout::validate(const Key& key) const
{
    validate_level(key, types_.size());
}

void KeyLayout::validate_level(const Key& key, std::size_t level) const
{
    if (level > types_.size()) {
        throw std::runtime_error("rollup level exceeds key width");
    }
    KeyCursor cursor(key.bytes);
    cursor.skip_cells(types_, level);
    if (level == types_.size()) {
        cursor.finish();
    }
}

std::size_t KeyLayout::prefix_length(const Key& key, std::size_t level) const
{
    if (level > types_.size()) {
        throw std::runtime_error("rollup level exceeds key width");
    }
    KeyCursor cursor(key.bytes);
    cursor.skip_cells(types_, level);
    return cursor.consumed();
}

std::uint64_t KeyLayout::fingerprint() const noexcept
{
    return fingerprint_;
}

std::uint32_t partition_of(const Key& key, std::uint32_t partitions)
{
    if (partitions == 0) {
        throw std::invalid_argument("partition count must be positive");
    }
    auto hash = digest(key.bytes);
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    return static_cast<std::uint32_t>(hash % partitions);
}
}
