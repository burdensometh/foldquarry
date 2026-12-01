#include "result/projection.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
std::size_t output_index(const Plan& plan, std::string_view alias)
{
    const auto& outputs = plan.outputs();
    for (std::size_t index = 0; index < outputs.size(); ++index) {
        if (outputs[index].name == alias) {
            return index;
        }
    }
    throw std::invalid_argument("unknown aggregate alias: " + std::string(alias));
}
}

Projection build_projection(const Plan& full, std::span<const std::string> aliases)
{
    if (aliases.empty()) {
        throw std::invalid_argument("projection requires at least one aggregate alias");
    }
    if (aliases.size() > max_expressions) {
        throw std::invalid_argument("projection selects more than 128 aggregate aliases");
    }
    std::vector<std::string> selected_aliases;
    std::vector<std::size_t> indices;
    std::vector<Expression> expressions;
    selected_aliases.reserve(aliases.size());
    indices.reserve(aliases.size());
    expressions.reserve(aliases.size());
    std::vector<std::string> seen;
    seen.reserve(aliases.size());
    for (const auto& requested : aliases) {
        if (!valid_name(requested)) {
            throw std::invalid_argument("invalid aggregate alias: " + requested);
        }
        if (std::ranges::find(seen, requested) != seen.end()) {
            throw std::invalid_argument("duplicate projection alias: " + requested);
        }
        const auto index = output_index(full, requested);
        selected_aliases.push_back(requested);
        indices.push_back(index);
        expressions.push_back(full.expressions()[index]);
        seen.push_back(requested);
    }
    Plan projected(full.schema(), full.keys().fields(), std::move(expressions));
    return Projection{std::move(selected_aliases), std::move(indices), std::move(projected)};
}

ProjectedResultWriter::ProjectedResultWriter(const fs::path& output, const Plan& projected)
    : plan_(projected), frame_(output, projected_result_magic, projected.descriptor())
{
}

void ProjectedResultWriter::append(const Key& key, std::span<const Value> values)
{
    if (values.size() != plan_.outputs().size()) {
        throw std::invalid_argument("projected value count does not match projection layout");
    }
    check_result_key_order(plan_, previous_, key);
    Encoder record;
    record.text(key.bytes);
    put_result_values(record, values);
    frame_.append(record.bytes());
    previous_ = key;
}

FrameSummary ProjectedResultWriter::finish()
{
    return frame_.publish();
}

ProjectedResultReader::ProjectedResultReader(const fs::path& input)
    : reader_(input, projected_result_magic)
{
}

const Plan& ProjectedResultReader::plan() const noexcept
{
    return reader_.plan();
}

std::optional<ResultRow> ProjectedResultReader::next()
{
    return reader_.next();
}

FrameSummary ProjectedResultReader::summary() const
{
    return reader_.summary();
}

ConversionStats convert_result_file(const fs::path& input, const fs::path& output,
                                    std::span<const std::string> aliases)
{
    ResultReader source(input);
    Projection projection = build_projection(source.plan(), aliases);
    ProjectedResultWriter writer(output, projection.plan);
    ConversionStats stats;
    while (const auto row = source.next()) {
        stats.scanned = add_count(stats.scanned, 1);
        std::vector<Value> selected;
        selected.reserve(projection.indices.size());
        for (const auto index : projection.indices) {
            selected.push_back(row->values.at(index));
        }
        writer.append(row->key, selected);
        stats.emitted = add_count(stats.emitted, 1);
    }
    stats.frame = writer.finish();
    // Reaching here means the source trailer was verified by the reader.
    static_cast<void>(source.summary());
    return stats;
}

std::string result_file_magic(const fs::path& path)
{
    FileReader file(path);
    return file.exact(8);
}
}
