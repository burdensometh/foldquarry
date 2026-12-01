#include "column/batch.hpp"

#include <algorithm>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace fq {
namespace {
void validate_vector(std::size_t values, std::span<const std::uint8_t> validity)
{
    if (values != validity.size() || values > max_batch_rows) {
        throw std::invalid_argument("column vector and validity length mismatch");
    }
    if (std::ranges::any_of(validity, [](auto bit) { return bit > 1; })) {
        throw std::invalid_argument("invalid v1 cell validity");
    }
}
}

Column::Column(Type type) : type_(type)
{
    if (type_ == Type::text) {
        data_.emplace<std::vector<std::string>>();
    } else {
        static_cast<void>(type_name(type_));
    }
}

Column Column::from_integers(std::vector<std::int64_t> values, std::vector<std::uint8_t> validity)
{
    validate_vector(values.size(), validity);
    for (std::size_t index = 0; index < values.size(); ++index) {
        if (!validity[index]) {
            values[index] = 0;
        }
    }
    Column column(Type::integer);
    column.data_ = std::move(values);
    column.valid_ = std::move(validity);
    return column;
}

Column Column::from_texts(std::vector<std::string> values, std::vector<std::uint8_t> validity)
{
    validate_vector(values.size(), validity);
    for (std::size_t index = 0; index < values.size(); ++index) {
        if (!validity[index]) {
            std::string().swap(values[index]);
        } else if (values[index].size() > max_text_bytes) {
            throw std::length_error("text value exceeds v1 limit");
        }
    }
    Column column(Type::text);
    column.data_ = std::move(values);
    column.valid_ = std::move(validity);
    return column;
}

Column Column::from_dictionary(std::vector<std::string> dictionary,
                               std::vector<std::uint32_t> codes,
                               std::vector<std::uint8_t> validity)
{
    validate_vector(codes.size(), validity);
    if (dictionary.size() > max_batch_rows) {
        throw std::invalid_argument("dictionary exceeds v1 batch limit");
    }
    for (const auto& entry : dictionary) {
        if (entry.size() > max_text_bytes) {
            throw std::length_error("text value exceeds v1 limit");
        }
    }
    for (std::size_t index = 0; index < codes.size(); ++index) {
        if (!validity[index]) {
            codes[index] = 0;
        } else if (codes[index] >= dictionary.size()) {
            throw std::invalid_argument("dictionary code out of range");
        }
    }
    Column column(Type::text);
    column.data_ = Dictionary{std::move(dictionary), std::move(codes)};
    column.valid_ = std::move(validity);
    return column;
}

Column dictionary_encode(const Column& column)
{
    if (column.type() != Type::text) {
        throw std::invalid_argument("dictionary encoding applies to text columns");
    }
    if (column.dictionary_encoded()) {
        return column;
    }
    std::vector<std::string> dictionary;
    std::unordered_map<std::string, std::uint32_t> slots;
    std::vector<std::uint32_t> codes;
    codes.reserve(column.size());
    const auto values = column.texts();
    const auto validity = column.validity();
    for (std::size_t row = 0; row < values.size(); ++row) {
        if (!validity[row]) {
            codes.push_back(0);
            continue;
        }
        const auto [slot, inserted] = slots.try_emplace(values[row],
            static_cast<std::uint32_t>(dictionary.size()));
        if (inserted) {
            dictionary.push_back(values[row]);
        }
        codes.push_back(slot->second);
    }
    return Column::from_dictionary(std::move(dictionary), std::move(codes),
                                   std::vector<std::uint8_t>(validity.begin(), validity.end()));
}

bool Column::accepts(const Cell& value) const noexcept
{
    if (std::holds_alternative<std::monostate>(value)) {
        return true;
    }
    if (type_ == Type::integer) {
        return std::holds_alternative<std::int64_t>(value);
    }
    const auto* text = std::get_if<std::string>(&value);
    return text && text->size() <= max_text_bytes;
}

void Column::append(const Cell& value)
{
    if (!accepts(value)) {
        throw std::invalid_argument("column value exceeds limit or has wrong type");
    }
    if (size() == max_batch_rows) {
        throw std::length_error("column exceeds batch row limit");
    }
    const bool valid = !std::holds_alternative<std::monostate>(value);
    valid_.push_back(static_cast<std::uint8_t>(valid));
    try {
        if (type_ == Type::integer) {
            auto& values = std::get<std::vector<std::int64_t>>(data_);
            values.push_back(valid ? std::get<std::int64_t>(value) : 0);
        } else if (auto* dictionary = std::get_if<Dictionary>(&data_)) {
            std::uint32_t code = 0;
            if (valid) {
                const auto& text = std::get<std::string>(value);
                const auto found = std::ranges::find(dictionary->values, text);
                if (found == dictionary->values.end()) {
                    if (dictionary->values.size() == max_batch_rows) {
                        throw std::length_error("dictionary exceeds v1 batch limit");
                    }
                    dictionary->values.push_back(text);
                    code = static_cast<std::uint32_t>(dictionary->values.size() - 1);
                } else {
                    code = static_cast<std::uint32_t>(found - dictionary->values.begin());
                }
            }
            dictionary->codes.push_back(code);
        } else {
            auto& values = std::get<std::vector<std::string>>(data_);
            if (valid) {
                values.push_back(std::get<std::string>(value));
            } else {
                values.emplace_back();
            }
        }
    } catch (...) {
        valid_.pop_back();
        throw;
    }
}

void Column::pop() noexcept
{
    std::visit([](auto& values) {
        if constexpr (requires { values.pop_back(); }) {
            values.pop_back();
        } else {
            values.codes.pop_back();
        }
    }, data_);
    valid_.pop_back();
}

void Column::reserve(std::size_t count)
{
    if (count > max_batch_rows) {
        throw std::length_error("column reservation exceeds batch row limit");
    }
    valid_.reserve(count);
    std::visit([count](auto& values) {
        if constexpr (requires { values.reserve(count); }) {
            values.reserve(count);
        } else {
            values.codes.reserve(count);
        }
    }, data_);
}

Type Column::type() const noexcept
{
    return type_;
}

std::size_t Column::size() const noexcept
{
    return valid_.size();
}

std::span<const std::uint8_t> Column::validity() const noexcept
{
    return valid_;
}

std::span<const std::int64_t> Column::integers() const
{
    return std::get<std::vector<std::int64_t>>(data_);
}

std::span<const std::string> Column::texts() const
{
    return std::get<std::vector<std::string>>(data_);
}

bool Column::dictionary_encoded() const noexcept
{
    return std::holds_alternative<Dictionary>(data_);
}

std::span<const std::string> Column::dictionary() const
{
    return std::get<Dictionary>(data_).values;
}

std::span<const std::uint32_t> Column::codes() const
{
    return std::get<Dictionary>(data_).codes;
}

Cell Column::at(std::size_t row) const
{
    if (!valid_.at(row)) {
        return {};
    }
    if (type_ == Type::integer) {
        return integers()[row];
    }
    if (const auto* dictionary = std::get_if<Dictionary>(&data_)) {
        return dictionary->values[dictionary->codes[row]];
    }
    return texts()[row];
}

Batch::Batch(Schema schema) : schema_(std::move(schema))
{
    columns_.reserve(schema_.size());
    for (const auto& field : schema_.fields()) {
        columns_.emplace_back(field.type);
    }
}

void Batch::reserve(std::size_t count)
{
    for (auto& column : columns_) {
        column.reserve(count);
    }
}

void Batch::append(std::span<const Cell> row)
{
    if (row.size() != columns_.size()) {
        throw std::invalid_argument("row width differs from schema");
    }
    std::size_t next = 0;
    try {
        for (; next < columns_.size(); ++next) {
            columns_[next].append(row[next]);
        }
    } catch (...) {
        while (next != 0) {
            columns_[--next].pop();
        }
        throw;
    }
}

Batch Batch::from_columns(Schema schema, std::vector<Column> columns)
{
    if (columns.size() != schema.size()) {
        throw std::invalid_argument("column count differs from schema");
    }
    for (std::size_t index = 0; index < columns.size(); ++index) {
        if (columns[index].type() != schema.at(index).type ||
            columns[index].size() != columns.front().size()) {
            throw std::invalid_argument("batch column type or length mismatch");
        }
    }
    Batch result(std::move(schema));
    result.columns_ = std::move(columns);
    return result;
}

const Schema& Batch::schema() const noexcept
{
    return schema_;
}

std::size_t Batch::size() const noexcept
{
    return columns_.front().size();
}

const Column& Batch::column(std::size_t index) const
{
    return columns_.at(index);
}
}
