#include "column/text.hpp"

#include <istream>
#include <stdexcept>

namespace fq {
std::vector<std::string_view> split_tabs(std::string_view line)
{
    std::vector<std::string_view> fields;
    for (;;) {
        const auto delimiter = line.find('\t');
        fields.push_back(line.substr(0, delimiter));
        if (delimiter == std::string_view::npos) {
            break;
        }
        if (fields.size() > max_fields * 2) {
            throw std::invalid_argument("too many fields in text row");
        }
        line.remove_prefix(delimiter + 1);
    }
    return fields;
}

std::string escape_text(std::string_view input)
{
    std::string output;
    output.reserve(input.size());
    for (const auto byte : input) {
        switch (byte) {
        case '\\':
            output += "\\\\";
            break;
        case '\t':
            output += "\\t";
            break;
        case '\r':
            output += "\\r";
            break;
        case '\n':
            output += "\\n";
            break;
        case '\0':
            output += "\\0";
            break;
        default:
            output += byte;
        }
    }
    return output;
}

std::string unescape_text(std::string_view input)
{
    std::string output;
    output.reserve(input.size() > max_text_bytes ? max_text_bytes : input.size());
    for (std::size_t position = 0; position < input.size(); ++position) {
        if (output.size() == max_text_bytes) {
            throw std::length_error("text value exceeds v1 limit");
        }
        auto byte = input[position];
        if (byte == '\\') {
            if (++position == input.size()) {
                throw std::invalid_argument("unfinished TSV escape");
            }
            switch (input[position]) {
            case '\\': byte = '\\'; break;
            case 't': byte = '\t'; break;
            case 'r': byte = '\r'; break;
            case 'n': byte = '\n'; break;
            case '0': byte = '\0'; break;
            default: throw std::invalid_argument("unknown TSV escape");
            }
        }
        output.push_back(byte);
    }
    return output;
}

std::string cell_text(const Cell& cell)
{
    if (const auto* value = std::get_if<std::int64_t>(&cell)) {
        return std::to_string(*value);
    }
    if (const auto* value = std::get_if<std::string>(&cell)) {
        return escape_text(*value);
    }
    return "\\N";
}

Cell parse_cell(Type type, std::string_view token)
{
    if (token == "\\N") {
        return {};
    }
    if (type == Type::integer) {
        return parse_integer(token);
    }
    return unescape_text(token);
}

Schema parse_header(std::string_view line)
{
    std::vector<Field> fields;
    for (const auto spec : split_tabs(line)) {
        const auto separator = spec.find(':');
        if (separator == std::string_view::npos) {
            throw std::invalid_argument("expected name:type in TSV header");
        }
        fields.push_back({std::string(spec.substr(0, separator)),
                          parse_type(spec.substr(separator + 1))});
    }
    return Schema(std::move(fields));
}

std::string format_header(const Schema& schema)
{
    std::string header;
    for (const auto& field : schema.fields()) {
        if (!header.empty()) {
            header += '\t';
        }
        header += field.name;
        header += ':';
        header += type_name(field.type);
    }
    return header;
}

bool read_text_line(std::istream& input, std::string& buffer)
{
    buffer.clear();
    const auto strip_cr = [&buffer]() {
        if (!buffer.empty() && buffer.back() == '\r') {
            buffer.pop_back();
        }
    };
    for (char byte; input.get(byte);) {
        if (byte == '\n') {
            strip_cr();
            return true;
        }
        if (buffer.size() == max_record_bytes) {
            throw std::length_error("TSV line exceeds v1 record limit");
        }
        buffer.push_back(byte);
    }
    if (!input.eof() || input.bad()) {
        throw std::runtime_error("TSV input read error");
    }
    strip_cr();
    return !buffer.empty();
}
}
