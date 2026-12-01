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
constexpr auto compact_text_marker = '\2';
constexpr unsigned char compact_run = 254;
constexpr std::size_t key_limit = max_record_bytes / 2;

void room(const Key& key, std::size_t added)
{
    if (key.bytes.size() > key_limit || added > key_limit - key.bytes.size()) {
        throw std::length_error("normalized key exceeds v1 key limit");
    }
}

class KeyCursor {
public:
    explicit KeyCursor(std::string_view bytes) : bytes_(bytes)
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

protected:
    std::string_view bytes_;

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

// Compact text keeps the v1 NUL escape (00 ff) and terminator (00 00), but
// encodes a run of NUL bytes as fe <count>, with fe itself escaped as 00 fe.
class CompactCursor {
public:
    explicit CompactCursor(std::string_view bytes) : bytes_(bytes)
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
        case compact_text_marker:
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
            const auto byte = static_cast<unsigned char>(take());
            if (byte == compact_run) {
                const auto count = static_cast<unsigned char>(take());
                if (count == 0) {
                    throw std::runtime_error("invalid compact NUL run in key");
                }
                if (size > max_text_bytes || count > max_text_bytes - size) {
                    throw std::runtime_error("normalized key text exceeds limit");
                }
                size += count;
                if (output) {
                    output->append(count, '\0');
                }
                continue;
            }
            if (byte == 0) {
                const auto marker = static_cast<unsigned char>(take());
                if (marker == 0) {
                    return;
                }
                if (marker == compact_run) {
                    emit(static_cast<char>(compact_run), output, size);
                    continue;
                }
                if (marker != 255) {
                    throw std::runtime_error("invalid text in compact key");
                }
                emit('\0', output, size);
                continue;
            }
            emit(static_cast<char>(byte), output, size);
        }
    }

    void finish() const
    {
        if (!bytes_.empty()) {
            throw std::runtime_error("trailing bytes in compact key");
        }
    }

private:
    std::string_view bytes_;

    char take()
    {
        if (bytes_.empty()) {
            throw std::runtime_error("truncated compact key");
        }
        const auto byte = bytes_.front();
        bytes_.remove_prefix(1);
        return byte;
    }

    static void emit(char byte, std::string* output, std::size_t& size)
    {
        if (++size > max_text_bytes) {
            throw std::runtime_error("normalized key text exceeds limit");
        }
        if (output) {
            output->push_back(byte);
        }
    }
};

void append_compact_text(Key& key, std::string_view value)
{
    if (value.size() > max_text_bytes) {
        throw std::length_error("text key field exceeds v1 limit");
    }
    std::size_t runs = 0;
    std::size_t zeroes = 0;
    for (const auto byte : value) {
        if (byte == '\0') {
            ++zeroes;
        } else if (static_cast<unsigned char>(byte) == compact_run) {
            ++runs;
        }
    }
    // marker, payload (two bytes per NUL run plus one per fe), terminator.
    const auto payload = value.size() + zeroes + runs + 2;
    room(key, 1 + payload);
    key.bytes += compact_text_marker;
    std::size_t index = 0;
    while (index < value.size()) {
        const auto byte = static_cast<unsigned char>(value[index]);
        if (byte == 0) {
            std::size_t run = 0;
            while (index + run < value.size() && value[index + run] == '\0') {
                ++run;
            }
            for (auto remaining = run; remaining > 0;) {
                const auto chunk = static_cast<unsigned char>(std::min<std::size_t>(remaining, 255));
                key.bytes += static_cast<char>(compact_run);
                key.bytes += static_cast<char>(chunk);
                remaining -= chunk;
            }
            index += run;
            continue;
        }
        if (byte == compact_run) {
            key.bytes += '\0';
            key.bytes += static_cast<char>(compact_run);
        } else {
            key.bytes += static_cast<char>(byte);
        }
        ++index;
    }
    key.bytes.append(2, '\0');
}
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
    KeyCursor cursor(key.bytes);
    std::vector<Cell> cells;
    cells.reserve(types_.size());
    for (const auto type : types_) {
        if (!cursor.present()) {
            cells.emplace_back();
        } else if (type == Type::integer) {
            cells.emplace_back(cursor.integer());
        } else {
            std::string text;
            cursor.text(&text);
            cells.emplace_back(std::move(text));
        }
    }
    cursor.finish();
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
    KeyCursor cursor(key.bytes);
    for (const auto type : types_) {
        if (cursor.present()) {
            if (type == Type::integer) {
                static_cast<void>(cursor.integer());
            } else {
                cursor.text(nullptr);
            }
        }
    }
    cursor.finish();
}

Key KeyLayout::encode_file(KeyEncoding encoding, const Key& canonical) const
{
    if (encoding == KeyEncoding::v1) {
        return canonical;
    }
    if (encoding != KeyEncoding::compact) {
        throw std::invalid_argument("unknown key encoding");
    }
    const auto cells = decode(canonical);
    Key stored;
    for (std::size_t index = 0; index < cells.size(); ++index) {
        const auto& cell = cells[index];
        if (std::holds_alternative<std::monostate>(cell)) {
            append_null(stored);
        } else if (types_[index] == Type::integer) {
            append_integer(stored, std::get<std::int64_t>(cell));
        } else {
            append_compact_text(stored, std::get<std::string>(cell));
        }
    }
    return stored;
}

Key KeyLayout::decode_file(KeyEncoding encoding, const Key& stored) const
{
    if (encoding == KeyEncoding::v1) {
        return stored;
    }
    if (encoding != KeyEncoding::compact) {
        throw std::runtime_error("unknown spill key encoding");
    }
    CompactCursor cursor(stored.bytes);
    std::vector<Cell> cells;
    cells.reserve(types_.size());
    for (const auto type : types_) {
        if (!cursor.present()) {
            cells.emplace_back();
        } else if (type == Type::integer) {
            cells.emplace_back(cursor.integer());
        } else {
            std::string text;
            cursor.text(&text);
            cells.emplace_back(std::move(text));
        }
    }
    cursor.finish();
    return encode(cells);
}

void KeyLayout::validate_file(KeyEncoding encoding, const Key& stored) const
{
    if (encoding == KeyEncoding::v1) {
        validate(stored);
        return;
    }
    if (encoding != KeyEncoding::compact) {
        throw std::runtime_error("unknown spill key encoding");
    }
    CompactCursor cursor(stored.bytes);
    for (const auto type : types_) {
        if (cursor.present()) {
            if (type == Type::integer) {
                static_cast<void>(cursor.integer());
            } else {
                cursor.text(nullptr);
            }
        }
    }
    cursor.finish();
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
