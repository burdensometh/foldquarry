#include "column/schema.hpp"

#include <charconv>
#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fq {
namespace {
bool alpha(char value) noexcept
{
    return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z');
}

template<class Integer>
Integer parse_number(std::string_view text)
{
    if (text.empty()) {
        throw std::invalid_argument("empty integer");
    }
    Integer result{};
    const auto end = text.data() + text.size();
    const auto [position, error] = std::from_chars(text.data(), end, result);
    if (error != std::errc{} || position != end) {
        throw std::invalid_argument("invalid integer: " + std::string(text.substr(0, 80)));
    }
    return result;
}
}

bool valid_name(std::string_view text) noexcept
{
    if (text.empty() || text.size() > 64 || (!alpha(text.front()) && text.front() != '_')) {
        return false;
    }
    for (const auto character : text) {
        if (!alpha(character) && character != '_' && !(character >= '0' && character <= '9')) {
            return false;
        }
    }
    return true;
}

Schema::Schema(std::vector<Field> fields) : fields_(std::move(fields))
{
    if (fields_.empty() || fields_.size() > max_fields) {
        throw std::invalid_argument("schema width out of range");
    }
    std::unordered_set<std::string> seen;
    for (const auto& field : fields_) {
        if (!valid_name(field.name) || !seen.insert(field.name).second) {
            throw std::invalid_argument("invalid or duplicate field: " + field.name);
        }
        static_cast<void>(type_name(field.type));
    }
}

const std::vector<Field>& Schema::fields() const noexcept
{
    return fields_;
}

const Field& Schema::at(std::size_t index) const
{
    return fields_.at(index);
}

std::size_t Schema::find(std::string_view name) const
{
    for (std::size_t index = 0; index < fields_.size(); ++index) {
        if (fields_[index].name == name) {
            return index;
        }
    }
    throw std::invalid_argument("field not found: " + std::string(name));
}

std::size_t Schema::size() const noexcept
{
    return fields_.size();
}

std::string_view type_name(Type type)
{
    switch (type) {
    case Type::integer:
        return "int";
    case Type::text:
        return "text";
    }
    throw std::invalid_argument("unknown field type");
}

Type parse_type(std::string_view text)
{
    if (text == "int") {
        return Type::integer;
    }
    if (text == "text") {
        return Type::text;
    }
    throw std::invalid_argument("invalid field type: " + std::string(text));
}

std::uint64_t parse_unsigned(std::string_view text)
{
    return parse_number<std::uint64_t>(text);
}

std::int64_t parse_integer(std::string_view text)
{
    return parse_number<std::int64_t>(text);
}

std::size_t checked_size(std::uint64_t n)
{
    if (n > std::numeric_limits<std::size_t>::max()) {
        throw std::overflow_error("value exceeds size_t");
    }
    return static_cast<std::size_t>(n);
}

std::uint64_t add_count(std::uint64_t a, std::uint64_t b)
{
    if (a > std::numeric_limits<std::uint64_t>::max() - b) {
        throw std::overflow_error("64-bit counter overflow");
    }
    return a + b;
}
}
