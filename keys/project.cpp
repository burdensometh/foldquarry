#include "keys/project.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fq {
KeyProjection::KeyProjection(const KeyLayout& layout, const Batch& batch) : rows_(batch.size())
{
    const auto& fields = layout.fields();
    lanes_.reserve(fields.size());
    for (std::size_t index = 0; index < fields.size(); ++index) {
        const auto& column = batch.column(fields[index]);
        if (column.type() != layout.types()[index]) {
            throw std::invalid_argument("batch key field type differs from query");
        }
        Lane lane;
        lane.validity = column.validity();
        lane.type = column.type();
        if (column.type() == Type::integer) {
            lane.integers = column.integers();
        } else if (column.dictionary_encoded()) {
            lane.dictionary = true;
            lane.codes = column.codes();
            const auto entries = column.dictionary();
            lane.cell_bytes.reserve(entries.size());
            for (const auto& entry : entries) {
                lane.cell_bytes.push_back(text_cell_bytes(entry));
            }
        } else {
            lane.texts = column.texts();
        }
        lanes_.push_back(std::move(lane));
    }
}

std::vector<Key> KeyProjection::encode(std::size_t begin, std::size_t end) const
{
    if (begin > end || end > rows_) {
        throw std::out_of_range("key projection batch range");
    }
    std::vector<Key> keys(end - begin);
    for (const auto& lane : lanes_) {
        if (lane.type == Type::integer) {
            for (auto row = begin; row < end; ++row) {
                auto& key = keys[row - begin];
                if (lane.validity[row]) {
                    append_integer(key, lane.integers[row]);
                } else {
                    append_null(key);
                }
            }
        } else if (lane.dictionary) {
            for (auto row = begin; row < end; ++row) {
                auto& key = keys[row - begin];
                if (lane.validity[row]) {
                    append_cell_bytes(key, lane.cell_bytes[lane.codes[row]]);
                } else {
                    append_null(key);
                }
            }
        } else {
            for (auto row = begin; row < end; ++row) {
                auto& key = keys[row - begin];
                if (lane.validity[row]) {
                    append_text(key, lane.texts[row]);
                } else {
                    append_null(key);
                }
            }
        }
    }
    return keys;
}

std::uint64_t KeyProjection::width_upper_bound(std::size_t row) const
{
    std::uint64_t bytes = 0;
    for (const auto& lane : lanes_) {
        if (!lane.validity[row]) {
            bytes = add_count(bytes, 1);
        } else if (lane.type == Type::integer) {
            bytes = add_count(bytes, 9);
        } else if (lane.dictionary) {
            bytes = add_count(bytes, lane.cell_bytes[lane.codes[row]].size());
        } else {
            const auto text = lane.texts[row].size();
            bytes = add_count(bytes, 3 + text * 2);
        }
    }
    // Doubling growth leaves room for string capacity beyond the encoded length.
    return add_count(sizeof(Key) * 2, bytes * 2 + 1);
}

KeyWindow KeyProjection::bounded(std::size_t begin, std::size_t max_rows, std::uint64_t budget) const
{
    if (begin >= rows_ || max_rows == 0 || budget == 0) {
        throw std::invalid_argument("invalid bounded key projection");
    }
    const auto limit = std::min(max_rows, rows_ - begin);
    std::uint64_t bound = 0;
    std::size_t count = 0;
    do {
        const auto next = add_count(bound, width_upper_bound(begin + count));
        if (count > 0 && next > budget) {
            break;
        }
        bound = next;
        ++count;
    } while (count < limit);

    auto keys = encode(begin, begin + count);
    std::uint64_t actual = keys.capacity() * sizeof(Key);
    for (const auto& key : keys) {
        actual = add_count(actual, key.bytes.capacity() + 1);
    }
    return {std::move(keys), actual};
}
}
