#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace fq {
enum class Type : std::uint8_t { integer = 1, text = 2 };

struct Field {
    std::string name;
    Type type;
    friend bool operator==(const Field&, const Field&) = default;
};

class Schema {
public:
    explicit Schema(std::vector<Field> fields);
    [[nodiscard]] const std::vector<Field>& fields() const noexcept;
    [[nodiscard]] const Field& at(std::size_t index) const;
    [[nodiscard]] std::size_t find(std::string_view name) const;
    [[nodiscard]] std::size_t size() const noexcept;
    friend bool operator==(const Schema&, const Schema&) = default;
private:
    std::vector<Field> fields_;
};

constexpr std::size_t max_fields = 256;
constexpr std::size_t max_batch_rows = 65536;
constexpr std::size_t max_text_bytes = 1U << 20;
constexpr std::size_t max_record_bytes = 64U << 20;
[[nodiscard]] std::string_view type_name(Type type);
[[nodiscard]] Type parse_type(std::string_view text);
[[nodiscard]] bool valid_name(std::string_view text) noexcept;
[[nodiscard]] std::uint64_t parse_unsigned(std::string_view text);
[[nodiscard]] std::int64_t parse_integer(std::string_view text);
[[nodiscard]] std::size_t checked_size(std::uint64_t n);
[[nodiscard]] std::uint64_t add_count(std::uint64_t a, std::uint64_t b);
}
