#pragma once

#include "column/batch.hpp"

#include <iosfwd>

namespace fq {
[[nodiscard]] std::vector<std::string_view> split_tabs(std::string_view line);
[[nodiscard]] std::string escape_text(std::string_view input);
[[nodiscard]] std::string unescape_text(std::string_view input);
[[nodiscard]] std::string cell_text(const Cell& cell);
[[nodiscard]] Cell parse_cell(Type type, std::string_view token);
[[nodiscard]] Schema parse_header(std::string_view line);
[[nodiscard]] std::string format_header(const Schema& schema);
// Reads a bounded line without allocating the entire line on malformed input.
[[nodiscard]] bool read_text_line(std::istream& input, std::string& buffer);
}
