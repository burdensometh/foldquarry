#pragma once

#include "column/schema.hpp"

#include <span>
#include <variant>

namespace fq {
using Cell = std::variant<std::monostate, std::int64_t, std::string>;

class Column {
public:
    explicit Column(Type type);
    [[nodiscard]] static Column from_integers(std::vector<std::int64_t> values,
                                             std::vector<std::uint8_t> validity);
    [[nodiscard]] static Column from_texts(std::vector<std::string> values,
                                          std::vector<std::uint8_t> validity);
    void append(const Cell& value);
    void reserve(std::size_t count);
    [[nodiscard]] Type type() const noexcept;
    [[nodiscard]] std::size_t size() const noexcept;
    [[nodiscard]] std::span<const std::uint8_t> validity() const noexcept;
    [[nodiscard]] std::span<const std::int64_t> integers() const;
    [[nodiscard]] std::span<const std::string> texts() const;
    [[nodiscard]] Cell at(std::size_t row) const;

private:
    Type type_;
    std::vector<std::uint8_t> valid_;
    std::variant<std::vector<std::int64_t>, std::vector<std::string>> data_;
    friend class Batch;
    [[nodiscard]] bool accepts(const Cell& value) const noexcept;
    void pop() noexcept;
};

class Batch {
public:
    explicit Batch(Schema schema);
    void reserve(std::size_t count);
    void append(std::span<const Cell> row);
    // Append a fully built column set in one operation, including zero-row batches.
    [[nodiscard]] static Batch from_columns(Schema schema, std::vector<Column> columns);
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] std::size_t size() const noexcept;
    [[nodiscard]] const Column& column(std::size_t index) const;

private:
    Schema schema_;
    std::vector<Column> columns_;
};
}
