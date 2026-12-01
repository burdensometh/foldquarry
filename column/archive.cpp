#include "column/archive.hpp"
#include "column/text.hpp"

#include <algorithm>
#include <cctype>
#include <numeric>
#include <fstream>
#include <iostream>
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
    const auto data = column.texts();
    const auto validity = column.validity();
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

Column decode_texts(Decoder& input, std::size_t rows)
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

InputStats pack_tsv(std::istream& input, const fs::path& output, std::size_t batch_rows)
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
        writer.append(batch);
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
    // FQBATCH1 streams are read in their declared order; FQBATCH2 archives are
    // projected onto the stable logical layout (missing columns read as NULL).
    auto reader = open_batch_stream(input);
    output << format_header(reader->schema()) << '\n';
    InputStats stats;
    while (const auto batch = reader->next()) {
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
    stats.frame = reader->summary();
    return stats;
}

namespace {
MixedLogicalHeader read_mixed_header(std::string_view header_bytes)
{
    Decoder in(header_bytes);
    auto schema = get_schema(in);
    const auto width = schema.size();
    std::vector<std::uint8_t> flags(width, 0);
    const auto trailing = in.remaining();
    if (trailing == width) {
        for (auto& flag : flags) {
            flag = static_cast<std::uint8_t>(in.u8() & logical_flag_mask);
        }
    } else if (trailing != 0) {
        throw std::runtime_error("invalid FQBATCH2 logical header flags");
    }
    in.end();
    return {std::move(schema), std::move(flags)};
}

MixedLogicalHeader load_mixed_header(const fs::path& path)
{
    FrameReader probe(path, mixed_batch_magic);
    return read_mixed_header(probe.header());
}

bool contains_ordinal(std::span<const std::size_t> ordinals, std::size_t ordinal) noexcept
{
    return std::ranges::find(ordinals, ordinal) != ordinals.end();
}

Column all_null_column(Type type, std::size_t rows)
{
    const std::vector<std::uint8_t> validity(rows, 0);
    if (type == Type::integer) {
        return Column::from_integers(std::vector<std::int64_t>(rows, 0), validity);
    }
    return Column::from_texts(std::vector<std::string>(rows), validity);
}

std::string ordinal_label(std::uint64_t segment, std::size_t ordinal, const Schema& logical)
{
    std::string label = "FQBATCH2 segment " + std::to_string(segment) + " stable column " +
        std::to_string(ordinal);
    if (ordinal < logical.size()) {
        label += " ('" + logical.at(ordinal).name + "')";
    }
    return label;
}
}  // namespace

std::string mixed_header_bytes(const Schema& logical, std::span<const std::uint8_t> flags)
{
    Encoder out;
    put_schema(out, logical);
    for (std::size_t index = 0; index < logical.size(); ++index) {
        const auto flag = index < flags.size() ? static_cast<std::uint8_t>(flags[index]) : 0;
        out.u8(static_cast<std::uint8_t>(flag & logical_flag_mask));
    }
    return out.bytes();
}

MixedBatchWriter::MixedBatchWriter(const fs::path& path, Schema logical,
                                   std::span<const std::uint8_t> logical_flags)
    : logical_(std::move(logical)), writer_(path, mixed_batch_magic,
                                             mixed_header_bytes(logical_, logical_flags))
{
    if (logical_flags.size() > logical_.size()) {
        throw std::invalid_argument("logical flag width exceeds stable schema");
    }
    flags_.assign(logical_.size(), 0);
    for (std::size_t index = 0; index < logical_flags.size(); ++index) {
        flags_[index] = static_cast<std::uint8_t>(logical_flags[index] & logical_flag_mask);
    }
}

void MixedBatchWriter::append_segment(const Schema& physical,
                                     std::span<const std::uint32_t> ordinals,
                                     const Batch& batch)
{
    if (batch.schema() != physical) {
        throw std::invalid_argument("segment batch schema differs from its physical schema");
    }
    if (ordinals.size() != physical.size()) {
        throw std::invalid_argument("stable ordinal map width differs from physical schema");
    }
    std::vector<std::uint8_t> seen(logical_.size(), 0);
    for (std::size_t index = 0; index < ordinals.size(); ++index) {
        const auto ordinal = static_cast<std::size_t>(ordinals[index]);
        if (ordinal >= logical_.size()) {
            throw std::invalid_argument("stable column number out of logical layout: " +
                std::to_string(ordinals[index]));
        }
        if (seen[ordinal] != 0) {
            throw std::invalid_argument("duplicate column number: stable ordinal " +
                std::to_string(ordinal) + " is mapped by two physical columns");
        }
        seen[ordinal] = 1;
        if (physical.at(index).type != logical_.at(ordinal).type) {
            throw std::invalid_argument("type conflict for stable column " +
                std::to_string(ordinal) + ": physical column '" + physical.at(index).name +
                "' is " + std::string(type_name(physical.at(index).type)) + " but logical column is " +
                std::string(type_name(logical_.at(ordinal).type)));
        }
    }
    Encoder out;
    out.u32(static_cast<std::uint32_t>(batch.size()));
    out.u32(static_cast<std::uint32_t>(physical.size()));
    for (std::size_t index = 0; index < physical.size(); ++index) {
        out.text(physical.at(index).name);
        out.u8(static_cast<std::uint8_t>(physical.at(index).type));
        out.u32(ordinals[index]);
    }
    for (std::size_t index = 0; index < physical.size(); ++index) {
        const auto& column = batch.column(index);
        if (column.type() == Type::integer) {
            encode_integer_column(out, column);
        } else {
            encode_text_column(out, column);
        }
    }
    writer_.append(out.bytes());
}

void MixedBatchWriter::append(const Batch& logical_batch)
{
    if (logical_batch.schema() != logical_) {
        throw std::invalid_argument("logical batch schema differs from archive logical schema");
    }
    std::vector<std::uint32_t> identity(logical_.size());
    std::iota(identity.begin(), identity.end(), std::uint32_t{0});
    append_segment(logical_, identity, logical_batch);
}

void MixedBatchWriter::append(const MixedSegment& segment)
{
    append_segment(segment.batch.schema(), segment.ordinals, segment.batch);
}

FrameSummary MixedBatchWriter::finish()
{
    return writer_.publish();
}

const Schema& MixedBatchWriter::schema() const noexcept
{
    return logical_;
}

const std::vector<std::uint8_t>& MixedBatchWriter::logical_flags() const noexcept
{
    return flags_;
}

MixedBatchReader::MixedBatchReader(const fs::path& path)
    : MixedBatchReader(path, load_mixed_header(path), MixedBinding{})
{
}

MixedBatchReader::MixedBatchReader(const fs::path& path, const Plan& plan)
    : MixedBatchReader(path, load_mixed_header(path),
                       MixedBinding{plan.keys().fields(),
                                    [&] {
                                        std::vector<std::size_t> measures;
                                        measures.reserve(plan.measures().size());
                                        for (const auto& measure : plan.measures()) {
                                            measures.push_back(measure.field);
                                        }
                                        return measures;
                                    }(),
                                    plan.optional_fields()})
{
}

MixedBatchReader::MixedBatchReader(const fs::path& path, MixedBinding binding)
    : MixedBatchReader(path, load_mixed_header(path), std::move(binding))
{
}

MixedBatchReader::MixedBatchReader(const fs::path& path, MixedLogicalHeader header,
                                   MixedBinding binding)
    : reader_(path, mixed_batch_magic), logical_(std::move(header.schema)),
      flags_(std::move(header.flags)), binding_(std::move(binding))
{
    if (flags_.size() != logical_.size()) {
        throw std::runtime_error("FQBATCH2 header flag width disagrees with logical schema");
    }
    const auto check_ordinal = [&](std::size_t ordinal, std::string_view role) {
        if (ordinal >= logical_.size()) {
            throw std::invalid_argument("FQBATCH2 " + std::string(role) +
                " ordinal outside stable layout: " + std::to_string(ordinal));
        }
    };
    for (const auto ordinal : binding_.groups) {
        check_ordinal(ordinal, "group binding");
    }
    for (const auto ordinal : binding_.measures) {
        check_ordinal(ordinal, "measure binding");
    }
    for (const auto ordinal : binding_.optional_measures) {
        check_ordinal(ordinal, "optional measure binding");
    }
    recompute_optional();
}

void MixedBatchReader::recompute_optional()
{
    optional_effective_.clear();
    auto add = [&](std::size_t ordinal) {
        if (ordinal >= logical_.size() || contains_ordinal(binding_.groups, ordinal) ||
            contains_ordinal(optional_effective_, ordinal)) {
            return;
        }
        optional_effective_.push_back(ordinal);
    };
    for (std::size_t index = 0; index < flags_.size(); ++index) {
        if ((flags_[index] & logical_optional_flag) != 0) {
            add(index);
        }
    }
    for (const auto ordinal : binding_.optional_measures) {
        add(ordinal);
    }
    std::ranges::sort(optional_effective_);
    optional_effective_.erase(std::ranges::unique(optional_effective_).begin(),
                              optional_effective_.end());
}

const Schema& MixedBatchReader::schema() const noexcept
{
    return logical_;
}

const std::vector<std::size_t>& MixedBatchReader::optional_ordinals() const noexcept
{
    return optional_effective_;
}

std::optional<Batch> MixedBatchReader::next()
{
    const auto payload = reader_.next();
    if (!payload) {
        return std::nullopt;
    }
    ++segment_index_;
    return project_record(*payload);
}

Batch MixedBatchReader::project_record(std::string_view payload)
{
    Decoder in(payload);
    const auto rows = in.u32();
    if (rows > max_batch_rows) {
        throw std::runtime_error("invalid FQBATCH2 segment row count");
    }
    const auto physical_width = in.u32();
    if (physical_width == 0 || physical_width > max_fields) {
        throw std::runtime_error("invalid FQBATCH2 segment column count");
    }
    struct PhysicalColumn {
        std::string name;
        Type type;
        std::uint32_t ordinal;
    };
    std::vector<PhysicalColumn> physical;
    physical.reserve(physical_width);
    std::vector<int> mapped(logical_.size(), -1);
    std::vector<std::uint8_t> ordinal_seen(logical_.size(), 0);
    const auto segment = segment_index_;
    for (std::uint32_t index = 0; index < physical_width; ++index) {
        const auto name = std::string(in.text(64));
        const auto type = static_cast<Type>(in.u8());
        static_cast<void>(type_name(type));  // rejects unknown type codes
        const auto ordinal = in.u32();
        if (ordinal >= logical_.size()) {
            throw std::runtime_error(ordinal_label(segment, ordinal, logical_) +
                " is outside the archive logical layout");
        }
        if (ordinal_seen[ordinal] != 0) {
            throw std::runtime_error(ordinal_label(segment, ordinal, logical_) +
                ": duplicate column number; the same stable ordinal is mapped by "
                "more than one physical column in this segment");
        }
        ordinal_seen[ordinal] = 1;
        const auto logical_type = logical_.at(static_cast<std::size_t>(ordinal)).type;
        if (type != logical_type) {
            throw std::runtime_error(ordinal_label(segment, ordinal, logical_) +
                " has a type conflict: segment display column '" + name + "' is " +
                std::string(type_name(type)) + ", logical column is " +
                std::string(type_name(logical_type)));
        }
        mapped[ordinal] = static_cast<int>(physical.size());
        physical.push_back({std::move(name), type, ordinal});
    }
    std::vector<Column> physical_columns;
    physical_columns.reserve(physical.size());
    for (const auto& column : physical) {
        if (column.type == Type::integer) {
            physical_columns.push_back(decode_integers(in, rows));
        } else {
            physical_columns.push_back(decode_texts(in, rows));
        }
    }
    in.end();

    std::vector<Column> logical_columns;
    logical_columns.reserve(logical_.size());
    for (std::size_t ordinal = 0; ordinal < logical_.size(); ++ordinal) {
        if (mapped[ordinal] >= 0) {
            logical_columns.push_back(std::move(physical_columns[static_cast<std::size_t>(mapped[ordinal])]));
            continue;
        }
        const bool is_group = contains_ordinal(binding_.groups, ordinal);
        const bool is_measure = contains_ordinal(binding_.measures, ordinal);
        const bool is_optional = contains_ordinal(optional_effective_, ordinal);
        if (is_group) {
            throw std::runtime_error(ordinal_label(segment, ordinal, logical_) +
                ": missing group column in this segment; group columns are required "
                "in every batch segment before the segment contributes");
        }
        if (is_measure && !is_optional) {
            throw std::runtime_error(ordinal_label(segment, ordinal, logical_) +
                ": missing required measure column in this segment; declare the measure "
                "column optional to contribute NULL");
        }
        // Unbound logical columns, or optional measure columns absent from the
        // segment, contribute an all-NULL column of the declared logical type.
        logical_columns.push_back(all_null_column(logical_.at(ordinal).type, rows));
    }
    return Batch::from_columns(logical_, std::move(logical_columns));
}

FrameSummary MixedBatchReader::summary() const
{
    return reader_.summary();
}

FramePosition MixedBatchReader::cursor() const
{
    return reader_.cursor();
}

FileIdentity MixedBatchReader::fingerprint() const
{
    return reader_.fingerprint();
}

void MixedBatchReader::seek_verified(FramePosition position)
{
    reader_.seek_verified(position);
}

BatchKind detect_batch_kind(const fs::path& path)
{
    FileReader file(path);
    const auto magic = file.exact(8);
    if (magic == batch_magic) {
        return BatchKind::fqb1;
    }
    if (magic == mixed_batch_magic) {
        return BatchKind::fqb2;
    }
    return BatchKind::unknown;
}

Schema read_batch_schema(const fs::path& path)
{
    switch (detect_batch_kind(path)) {
    case BatchKind::fqb1:
        return BatchReader(path).schema();
    case BatchKind::fqb2:
        return MixedBatchReader(path).schema();
    case BatchKind::unknown:
        break;
    }
    throw std::runtime_error("unrecognized batch archive magic: " + path.string());
}

std::unique_ptr<BatchStream> open_batch_stream(const fs::path& path, const Plan* plan)
{
    switch (detect_batch_kind(path)) {
    case BatchKind::fqb1:
        return std::make_unique<BatchReader>(path);
    case BatchKind::fqb2:
        if (plan != nullptr) {
            return std::make_unique<MixedBatchReader>(path, *plan);
        }
        return std::make_unique<MixedBatchReader>(path);
    case BatchKind::unknown:
        break;
    }
    throw std::runtime_error("unrecognized batch archive magic: " + path.string());
}

namespace {
Schema parse_comma_logical_header(std::string_view text)
{
    std::vector<Field> fields;
    std::size_t start = 0;
    for (;;) {
        const auto comma = text.find(',', start);
        const auto token = text.substr(start, comma == std::string_view::npos ? std::string_view::npos
                                                                               : comma - start);
        const auto colon = token.find(':');
        if (colon == std::string_view::npos) {
            throw std::invalid_argument("logical column declaration must be name:type: " +
                std::string(token));
        }
        const auto name = token.substr(0, colon);
        const auto type = parse_type(token.substr(colon + 1));
        fields.push_back({std::string(name), type});
        if (comma == std::string_view::npos) {
            break;
        }
        start = comma + 1;
    }
    return Schema(std::move(fields));
}
}  // namespace

InputStats pack_mixed_tsv(const MixedPackSpec& spec, const fs::path& output)
{
    if (spec.batch_rows == 0 || spec.batch_rows > max_batch_rows) {
        throw std::invalid_argument("batch rows must be between 1 and 65536");
    }
    if (spec.sources.empty()) {
        throw std::invalid_argument("mixed archive requires at least one segment source");
    }
    const Schema logical = parse_comma_logical_header(spec.logical_header);
    std::vector<std::uint8_t> flags(logical.size(), 0);
    for (const auto ordinal : spec.optional_ordinals) {
        if (ordinal >= logical.size()) {
            throw std::invalid_argument("optional stable column number out of range: " +
                std::to_string(ordinal));
        }
        flags[ordinal] = logical_optional_flag;
    }
    MixedBatchWriter writer(output, logical, flags);
    InputStats stats;
    for (const auto& source : spec.sources) {
        std::ifstream file;
        std::istream* input = &std::cin;
        if (source.path != "-") {
            file.open(fs::path(source.path), std::ios::binary);
            if (!file) {
                throw std::runtime_error("cannot open segment TSV: " + source.path);
            }
            input = &file;
        }
        std::string line;
        if (!read_text_line(*input, line)) {
            throw std::invalid_argument("segment TSV requires a typed header: " + source.path);
        }
        const Schema physical = parse_header(line);
        if (source.mapping.size() != physical.size()) {
            throw std::invalid_argument("ordinal map width for " + source.path +
                " differs from its TSV header");
        }
        std::vector<std::uint32_t> mapping;
        mapping.reserve(source.mapping.size());
        for (const auto ordinal : source.mapping) {
            if (ordinal >= logical.size()) {
                throw std::invalid_argument("segment mapping stable column out of range: " +
                    std::to_string(ordinal));
            }
            if (physical.at(mapping.size()).type != logical.at(ordinal).type) {
                throw std::invalid_argument("segment " + source.path +
                    " type conflicts with stable column " + std::to_string(ordinal));
            }
            mapping.push_back(ordinal);
        }
        Batch batch(physical);
        std::uint64_t line_number = 1;
        std::uint64_t source_segments = 0;
        const auto emit = [&]() {
            writer.append_segment(physical, mapping, batch);
            stats.batches = add_count(stats.batches, 1);
            source_segments = add_count(source_segments, 1);
            batch = Batch(physical);
        };
        while (read_text_line(*input, line)) {
            line_number = add_count(line_number, 1);
            try {
                const auto tokens = split_tabs(line);
                if (tokens.size() != physical.size()) {
                    throw std::invalid_argument("row width differs from header");
                }
                std::vector<Cell> values;
                values.reserve(tokens.size());
                for (std::size_t index = 0; index < tokens.size(); ++index) {
                    values.push_back(parse_cell(physical.at(index).type, tokens[index]));
                }
                if (batch.size() >= spec.batch_rows) {
                    emit();
                }
                batch.append(values);
                stats.rows = add_count(stats.rows, 1);
            } catch (const std::exception& exception) {
                throw std::runtime_error("segment " + source.path + " line " +
                    std::to_string(line_number) + ": " + exception.what());
            }
        }
        if (batch.size() != 0 || source_segments == 0) {
            emit();
        }
    }
    stats.frame = writer.finish();
    return stats;
}
}
