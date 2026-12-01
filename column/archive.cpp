#include "column/archive.hpp"
#include "column/text.hpp"

#include <istream>
#include <ostream>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
constexpr std::size_t soft_batch_bytes = 8U * 1024U * 1024U;

std::string schema_bytes(const Schema& schema)
{
    Encoder writer;
    put_schema(writer, schema);
    return writer.bytes();
}

Schema schema_from(std::string_view header)
{
    Decoder cursor(header);
    auto schema = get_schema(cursor);
    cursor.end();
    return schema;
}

void encode_integer_column(Encoder& out, const Column& column)
{
    const auto data = column.integers();
    const auto validity = column.validity();
    for (std::size_t row = 0; row < data.size(); ++row) {
        out.u8(validity[row]);
        if (validity[row]) {
            out.u64(std::bit_cast<std::uint64_t>(data[row]));
        }
    }
}

void encode_text_column(Encoder& out, const Column& column)
{
    const auto validity = column.validity();
    if (column.dictionary_encoded()) {
        out.u8(static_cast<std::uint8_t>(TextEncoding::dictionary));
        const auto entries = column.dictionary();
        const auto codes = column.codes();
        out.u32(static_cast<std::uint32_t>(entries.size()));
        for (const auto& entry : entries) {
            out.text(entry);
        }
        for (std::size_t row = 0; row < codes.size(); ++row) {
            out.u8(validity[row]);
            if (validity[row]) {
                out.u32(codes[row]);
            }
        }
        return;
    }
    out.u8(static_cast<std::uint8_t>(TextEncoding::plain));
    const auto data = column.texts();
    for (std::size_t row = 0; row < data.size(); ++row) {
        out.u8(validity[row]);
        if (validity[row]) {
            out.text(data[row]);
        }
    }
}

std::uint8_t read_validity(Decoder& input)
{
    const auto validity = input.u8();
    if (validity > 1) {
        throw std::runtime_error("invalid v1 cell validity");
    }
    return validity;
}

Column decode_integers(Decoder& input, std::size_t rows)
{
    std::vector<std::uint8_t> validity;
    std::vector<std::int64_t> values;
    validity.reserve(rows);
    values.reserve(rows);
    for (std::size_t row = 0; row < rows; ++row) {
        const auto valid = read_validity(input);
        validity.push_back(valid);
        values.push_back(valid ? std::bit_cast<std::int64_t>(input.u64()) : 0);
    }
    return Column::from_integers(std::move(values), std::move(validity));
}

Column decode_plain_texts(Decoder& input, std::size_t rows)
{
    std::vector<std::uint8_t> validity;
    std::vector<std::string> values;
    validity.reserve(rows);
    values.reserve(rows);
    for (std::size_t row = 0; row < rows; ++row) {
        const auto valid = read_validity(input);
        validity.push_back(valid);
        if (valid) {
            values.emplace_back(input.text(max_text_bytes));
        } else {
            values.emplace_back();
        }
    }
    return Column::from_texts(std::move(values), std::move(validity));
}

Column decode_dictionary_texts(Decoder& input, std::size_t rows)
{
    const auto entries = input.u32();
    if (entries > max_batch_rows) {
        throw std::runtime_error("invalid v1 dictionary size");
    }
    std::vector<std::string> dictionary;
    dictionary.reserve(entries);
    for (std::uint32_t index = 0; index < entries; ++index) {
        dictionary.emplace_back(input.text(max_text_bytes));
    }
    std::vector<std::uint8_t> validity;
    std::vector<std::uint32_t> codes;
    validity.reserve(rows);
    codes.reserve(rows);
    for (std::size_t row = 0; row < rows; ++row) {
        const auto valid = read_validity(input);
        validity.push_back(valid);
        std::uint32_t code = 0;
        if (valid) {
            code = input.u32();
            if (code >= dictionary.size()) {
                throw std::runtime_error("invalid v1 dictionary code");
            }
        }
        codes.push_back(code);
    }
    return Column::from_dictionary(std::move(dictionary), std::move(codes), std::move(validity));
}

Column decode_texts(Decoder& input, std::size_t rows)
{
    const auto encoding = input.u8();
    if (encoding == static_cast<std::uint8_t>(TextEncoding::plain)) {
        return decode_plain_texts(input, rows);
    }
    if (encoding == static_cast<std::uint8_t>(TextEncoding::dictionary)) {
        return decode_dictionary_texts(input, rows);
    }
    throw std::runtime_error("invalid v1 text encoding");
}
}

BatchWriter::BatchWriter(const fs::path& path, Schema schema)
    : schema_(std::move(schema)), writer_(path, batch_magic, schema_bytes(schema_))
{
}

void BatchWriter::append(const Batch& batch)
{
    if (batch.schema() != schema_) {
        throw std::invalid_argument("batch uses a different schema");
    }
    Encoder out;
    out.u32(static_cast<std::uint32_t>(batch.size()));
    if (batch.size() > (max_record_bytes - 4) / schema_.size()) {
        throw std::length_error("batch validity exceeds v1 record limit");
    }
    for (std::size_t index = 0; index < schema_.size(); ++index) {
        const auto& column = batch.column(index);
        if (column.type() == Type::integer) {
            encode_integer_column(out, column);
        } else {
            encode_text_column(out, column);
        }
    }
    writer_.append(out.bytes());
}

FrameSummary BatchWriter::finish()
{
    return writer_.publish();
}

BatchReader::BatchReader(const fs::path& path)
    : reader_(path, batch_magic), schema_(schema_from(reader_.header()))
{
}

const Schema& BatchReader::schema() const noexcept
{
    return schema_;
}

std::optional<Batch> BatchReader::next()
{
    const auto payload = reader_.next();
    if (!payload) {
        return std::nullopt;
    }
    Decoder in(*payload);
    const std::size_t rows = in.u32();
    if (rows > max_batch_rows || rows > (payload->size() - 4) / schema_.size()) {
        throw std::runtime_error("invalid v1 batch row count");
    }
    std::vector<Column> columns;
    columns.reserve(schema_.size());
    for (const auto& field : schema_.fields()) {
        columns.push_back(field.type == Type::integer ? decode_integers(in, rows)
                                                      : decode_texts(in, rows));
    }
    in.end();
    return Batch::from_columns(schema_, std::move(columns));
}

FrameSummary BatchReader::summary() const
{
    return reader_.summary();
}

FramePosition BatchReader::cursor() const
{
    return reader_.cursor();
}

FileIdentity BatchReader::fingerprint() const
{
    return reader_.fingerprint();
}

void BatchReader::seek_verified(FramePosition position)
{
    reader_.seek_verified(position);
}

InputStats pack_tsv(std::istream& input, const fs::path& output, std::size_t batch_rows,
                    TextEncoding encoding)
{
    if (batch_rows == 0 || batch_rows > max_batch_rows) {
        throw std::invalid_argument("batch rows must be between 1 and 65536");
    }
    std::string line;
    if (!read_text_line(input, line)) {
        throw std::invalid_argument("input TSV requires a typed header");
    }
    const auto schema = parse_header(line);
    BatchWriter writer(output, schema);
    Batch batch(schema);
    InputStats stats;
    std::size_t batch_bytes = 4;
    const auto flush = [&]() {
        if (encoding == TextEncoding::dictionary) {
            std::vector<Column> columns;
            columns.reserve(schema.size());
            for (std::size_t index = 0; index < schema.size(); ++index) {
                const auto& column = batch.column(index);
                columns.push_back(column.type() == Type::text ? dictionary_encode(column) : column);
            }
            writer.append(Batch::from_columns(schema, std::move(columns)));
        } else {
            writer.append(batch);
        }
        stats.batches = add_count(stats.batches, 1);
        batch = Batch(schema);
        batch_bytes = 4;
    };
    std::uint64_t line_number = 1;
    while (read_text_line(input, line)) {
        line_number = add_count(line_number, 1);
        try {
            const auto tokens = split_tabs(line);
            if (tokens.size() != schema.size()) {
                throw std::invalid_argument("row width differs from header");
            }
            std::vector<Cell> values;
            values.reserve(tokens.size());
            std::size_t row_bytes = tokens.size();
            for (std::size_t index = 0; index < tokens.size(); ++index) {
                auto cell = parse_cell(schema.at(index).type, tokens[index]);
                if (const auto* text = std::get_if<std::string>(&cell)) {
                    row_bytes += text->size() + 4;
                } else if (std::holds_alternative<std::int64_t>(cell)) {
                    row_bytes += 8;
                }
                values.push_back(std::move(cell));
            }
            if (row_bytes > max_record_bytes - 4) {
                throw std::length_error("single row exceeds batch format limit");
            }
            if (batch.size() && (batch.size() == batch_rows || batch_bytes + row_bytes > soft_batch_bytes)) {
                flush();
            }
            batch.append(values);
            batch_bytes += row_bytes;
            stats.rows = add_count(stats.rows, 1);
        } catch (const std::exception& exception) {
            throw std::runtime_error("TSV line " + std::to_string(line_number) + ": " + exception.what());
        }
    }
    if (batch.size() || stats.batches == 0) {
        flush();
    }
    stats.frame = writer.finish();
    return stats;
}

InputStats unpack_tsv(const fs::path& input, std::ostream& output)
{
    BatchReader reader(input);
    output << format_header(reader.schema()) << '\n';
    InputStats stats;
    while (const auto batch = reader.next()) {
        stats.batches = add_count(stats.batches, 1);
        stats.rows = add_count(stats.rows, batch->size());
        for (std::size_t row = 0; row < batch->size(); ++row) {
            for (std::size_t index = 0; index < batch->schema().size(); ++index) {
                if (index != 0) {
                    output << '\t';
                }
                output << cell_text(batch->column(index).at(row));
            }
            output << '\n';
        }
    }
    if (!output) {
        throw std::runtime_error("failed to write unpacked TSV");
    }
    stats.frame = reader.summary();
    return stats;
}
}
