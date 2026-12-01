#include "result/export.hpp"
#include "column/text.hpp"

#include <ostream>
#include <stdexcept>

namespace fq {
namespace {
constexpr std::string_view level_column = "__level";
constexpr std::string_view omitted_cell = "*";

void print_key_header(const Plan& plan, std::ostream& out, bool& first)
{
    for (const auto field : plan.keys().fields()) {
        if (!first) {
            out << '\t';
        }
        first = false;
        out << plan.schema().at(field).name;
    }
    if (plan.rollup()) {
        if (!first) {
            out << '\t';
        }
        first = false;
        out << level_column;
    }
}

void print_key_cells(const Plan& plan, const ResultRow& row, std::ostream& out)
{
    if (plan.rollup()) {
        // Truncated subtotal keys decode to exactly `level` cells; remaining columns
        // were omitted by the hierarchy rather than observed as NULL.
        const auto cells = plan.keys().decode_level(row.key, row.level);
        for (const auto& cell : cells) {
            out << cell_text(cell) << '\t';
        }
        for (std::size_t index = row.level; index < plan.keys().fields().size(); ++index) {
            out << omitted_cell << '\t';
        }
        out << row.level << '\t';
        return;
    }
    for (const auto& cell : plan.keys().decode(row.key)) {
        out << cell_text(cell) << '\t';
    }
}

std::optional<Key> lower_bound(const Plan& plan, const ResultRange& range)
{
    if (!range.at_least) {
        return std::nullopt;
    }
    if (range.at_least->size() != plan.keys().types().size()) {
        throw std::invalid_argument("range bound key width differs from result layout");
    }
    std::vector<Cell> cells;
    for (std::size_t field = 0; field < range.at_least->size(); ++field) {
        cells.push_back(parse_cell(plan.keys().types()[field], (*range.at_least)[field]));
    }
    return plan.keys().encode(cells);
}
}

ExportStats export_result(const fs::path& file, std::ostream& out, const ResultRange& range,
                          const Catalogue* catalogue)
{
    ResultReader reader(file);
    const auto& plan = reader.plan();
    if (catalogue && (!catalogue->final || catalogue->plan.descriptor() != plan.descriptor())) {
        throw std::runtime_error("result plan does not match published catalogue");
    }
    const auto lower = lower_bound(plan, range);
    if (lower && plan.rollup()) {
        throw std::invalid_argument("range bounds are not supported for rollup results");
    }
    bool first = true;
    print_key_header(plan, out, first);
    for (const auto& output : plan.outputs()) {
        if (!first) {
            out << '\t';
        }
        first = false;
        out << output.name;
    }
    out << '\n';
    ExportStats stats;
    while (const auto row = reader.next()) {
        stats.scanned = add_count(stats.scanned, 1);
        if (stats.emitted == range.limit || (lower && row->key < *lower)) {
            continue;
        }
        print_key_cells(plan, *row, out);
        for (std::size_t index = 0; index < row->values.size(); ++index) {
            if (index != 0) {
                out << '\t';
            }
            out << value_text(row->values[index]);
        }
        out << '\n';
        stats.emitted = add_count(stats.emitted, 1);
    }
    stats.frame = reader.summary();
    if (catalogue && stats.frame != *catalogue->final) {
        throw std::runtime_error("result does not match published catalogue");
    }
    if (!out) {
        throw std::runtime_error("failed to write result export");
    }
    return stats;
}

ExportStats export_workspace(const fs::path& workspace, std::ostream& out, const ResultRange& range)
{
    const auto catalogue = read_catalogue(workspace);
    if (catalogue.phase != Phase::complete) {
        throw std::runtime_error("workspace has no published result");
    }
    return export_result(workspace / result_name, out, range, &catalogue);
}

RunInfo export_run(const fs::path& file, std::ostream& out)
{
    RunReader reader(file);
    const auto& plan = reader.plan();
    bool first = true;
    print_key_header(plan, out, first);
    if (!first) {
        out << '\t';
    }
    out << "__rows";
    for (const auto& measure : plan.measures()) {
        const auto& name = plan.schema().at(measure.field).name;
        out << '\t' << name << ":count";
        if (measure.sums) {
            out << '\t' << name << ":sum";
        }
    }
    out << '\n';
    while (const auto row = reader.next()) {
        for (const auto& cell : plan.keys().decode(row->key)) {
            out << cell_text(cell) << '\t';
        }
        out << row->partial.rows;
        for (std::size_t index = 0; index < row->partial.measures.size(); ++index) {
            const auto& measure = row->partial.measures[index];
            out << '\t' << measure.count;
            if (plan.measures()[index].sums) {
                out << '\t' << wide_text(measure.sum);
            }
        }
        out << '\n';
    }
    if (!out) {
        throw std::runtime_error("failed to write run export");
    }
    return reader.summary();
}

void print_status(const Catalogue& cat, std::ostream& out)
{
    const auto& metrics = cat.metrics;
    out << "phase=" << phase_name(cat.phase) << '\n'
        << "revision=" << cat.revision << '\n'
        << "plan_digest=" << hex_digest(cat.plan.fingerprint()) << '\n'
        << "input_digest=" << hex_digest(cat.input.digest) << '\n'
        << "budget_bytes=" << cat.settings.budget << '\n'
        << "partitions=" << cat.settings.partitions << '\n'
        << "fan_in=" << cat.settings.fan_in << '\n'
        << "input_rows=" << metrics.input_rows << '\n'
        << "input_batches=" << metrics.input_batches << '\n'
        << "table_peak_bytes=" << metrics.table_peak << '\n'
        << "table_probes=" << metrics.table_probes << '\n'
        << "projection_peak_bytes=" << metrics.projection_peak << '\n'
        << "projection_windows=" << metrics.projection_windows << '\n'
        << "oversize_groups=" << metrics.large_groups << '\n'
        << "flushes=" << metrics.flushes << '\n'
        << "source_runs=" << cat.runs.size() << '\n'
        << "source_bytes=" << metrics.source_bytes << '\n'
        << "largest_source_groups=" << metrics.largest_source_groups << '\n'
        << "routing_peak_bytes=" << metrics.routing_peak << '\n'
        << "rewrite_bytes=" << metrics.rewrite_bytes << '\n'
        << "merge_tasks=" << metrics.merge_tasks << '\n'
        << "merge_passes=" << metrics.passes << '\n'
        << "merge_peak_estimate_bytes=" << metrics.merge_peak_estimate << '\n'
        << "merge_oversize_tasks=" << metrics.wide_merge_tasks << '\n'
        << "merge_read_groups=" << metrics.merge.read_groups << '\n'
        << "merge_written_groups=" << metrics.merge.written_groups << '\n'
        << "merge_combined_groups=" << metrics.merge.combined_groups << '\n'
        << "merge_rollup_rereads=" << metrics.merge.rollup_rereads << '\n'
        << "merge_input_bytes=" << metrics.merge.input_bytes << '\n'
        << "merge_max_open_runs=" << metrics.merge.max_open_runs << '\n';
    if (cat.final) {
        out << "result_digest=" << hex_digest(cat.final->digest) << '\n'
            << "result_groups=" << cat.final->records << '\n';
    }
    if (cat.ingest_point) {
        out << "ingest_frame_offset=" << cat.ingest_point->frame.offset << '\n'
            << "ingest_rows_in_batch=" << cat.ingest_point->rows_in_batch << '\n';
    }
}
}
