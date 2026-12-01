#include "result/catalogue.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fq {
namespace {
void put_summary(Encoder& out, const FrameSummary& summary)
{
    out.u64(summary.records);
    out.u64(summary.digest);
    out.u64(summary.bytes);
}

FrameSummary get_summary(Decoder& in)
{
    return {in.u64(), in.u64(), in.u64()};
}

void put_metrics(Encoder& out, const Metrics& metrics)
{
    out.u64(metrics.input_rows);
    out.u64(metrics.input_batches);
    out.u64(metrics.table_peak);
    out.u64(metrics.table_probes);
    out.u64(metrics.projection_peak);
    out.u64(metrics.projection_windows);
    out.u64(metrics.large_groups);
    out.u64(metrics.flushes);
    out.u64(metrics.source_bytes);
    out.u64(metrics.largest_source_groups);
    out.u64(metrics.routing_peak);
    out.u64(metrics.rewrite_bytes);
    out.u64(metrics.merge_tasks);
    out.u64(metrics.passes);
    out.u64(metrics.merge_peak_estimate);
    out.u64(metrics.wide_merge_tasks);
    out.u64(metrics.merge.read_groups);
    out.u64(metrics.merge.written_groups);
    out.u64(metrics.merge.combined_groups);
    out.u64(metrics.merge.input_bytes);
    out.u64(metrics.merge.max_open_runs);
}

Metrics get_metrics(Decoder& in)
{
    Metrics metrics;
    metrics.input_rows = in.u64();
    metrics.input_batches = in.u64();
    metrics.table_peak = in.u64();
    metrics.table_probes = in.u64();
    metrics.projection_peak = in.u64();
    metrics.projection_windows = in.u64();
    metrics.large_groups = in.u64();
    metrics.flushes = in.u64();
    metrics.source_bytes = in.u64();
    metrics.largest_source_groups = in.u64();
    metrics.routing_peak = in.u64();
    metrics.rewrite_bytes = in.u64();
    metrics.merge_tasks = in.u64();
    metrics.passes = in.u64();
    metrics.merge_peak_estimate = in.u64();
    metrics.wide_merge_tasks = in.u64();
    metrics.merge.read_groups = in.u64();
    metrics.merge.written_groups = in.u64();
    metrics.merge.combined_groups = in.u64();
    metrics.merge.input_bytes = in.u64();
    metrics.merge.max_open_runs = in.u64();
    return metrics;
}

void put_frontier(Encoder& out, const std::optional<IngestPoint>& point)
{
    out.u8(static_cast<std::uint8_t>(point.has_value()));
    if (!point) {
        return;
    }
    out.u64(point->frame.offset);
    out.u64(point->frame.records);
    out.u64(point->frame.prefix);
    out.u64(point->rows_before);
    out.u32(point->rows_in_batch);
}

std::optional<IngestPoint> get_frontier(Decoder& in)
{
    const auto flag = in.u8();
    if (flag == 0) {
        return std::nullopt;
    }
    if (flag != 1) {
        throw std::runtime_error("invalid ingest point marker");
    }
    const FramePosition position{in.u64(), in.u64(), in.u64()};
    return IngestPoint{position, in.u64(), in.u32()};
}

std::string catalogue_header(const Catalogue& cat)
{
    Encoder out;
    out.text(cat.plan.descriptor());
    out.u64(cat.settings.budget);
    out.u32(cat.settings.partitions);
    out.u32(cat.settings.fan_in);
    out.u32(cat.settings.vector_rows);
    out.u64(cat.input.bytes);
    out.u64(cat.input.digest);
    out.u8(static_cast<std::uint8_t>(cat.phase));
    out.u64(cat.revision);
    put_metrics(out, cat.metrics);
    put_frontier(out, cat.ingest_point);
    out.u8(static_cast<std::uint8_t>(cat.final.has_value()));
    if (cat.final) {
        put_summary(out, *cat.final);
    }
    out.u32(static_cast<std::uint32_t>(cat.generations.size()));
    for (const auto& generation : cat.generations) {
        out.text(generation.file);
        out.u32(static_cast<std::uint32_t>(generation.aliases.size()));
        for (const auto& alias : generation.aliases) {
            out.text(alias);
        }
        put_summary(out, generation.frame);
    }
    return out.bytes();
}

Catalogue catalogue_from(std::string_view bytes)
{
    Decoder in(bytes);
    auto plan = Plan::decode(in.text());
    const Settings settings{in.u64(), in.u32(), in.u32(), in.u32()};
    const FileIdentity input{in.u64(), in.u64()};
    Catalogue cat(std::move(plan), settings, input);
    cat.phase = static_cast<Phase>(in.u8());
    cat.revision = in.u64();
    cat.metrics = get_metrics(in);
    cat.ingest_point = get_frontier(in);
    const auto valid = in.u8();
    if (valid > 1) {
        throw std::runtime_error("invalid result registration marker");
    }
    if (valid) {
        cat.final = get_summary(in);
    }
    const auto generation_count = in.u32();
    if (generation_count > 1024) {
        throw std::runtime_error("too many registered result generations");
    }
    for (std::uint32_t index = 0; index < generation_count; ++index) {
        ResultGeneration generation;
        generation.file = std::string(in.text(120));
        const auto alias_count = in.u32();
        if (alias_count == 0 || alias_count > max_expressions) {
            throw std::runtime_error("invalid projection alias count");
        }
        generation.aliases.reserve(alias_count);
        for (std::uint32_t alias = 0; alias < alias_count; ++alias) {
            generation.aliases.emplace_back(in.text(64));
        }
        generation.frame = get_summary(in);
        cat.generations.push_back(std::move(generation));
    }
    in.end();
    return cat;
}

std::string run_record(const RunRef& run)
{
    Encoder out;
    out.text(run.file);
    out.u32(run.info.domain.partition);
    out.u32(run.info.domain.partitions);
    put_summary(out, run.info.frames);
    out.u64(run.info.rows);
    out.u64(run.info.largest_record);
    return out.bytes();
}

RunRef run_from(std::string_view bytes)
{
    Decoder in(bytes);
    std::string name(in.text(120));
    const RunDomain domain{in.u32(), in.u32()};
    const auto summary = get_summary(in);
    const auto rows = in.u64();
    const auto largest = in.u64();
    in.end();
    return {std::move(name), {domain, summary, rows, largest}};
}

void validate_runs(const Catalogue& cat)
{
    std::unordered_set<std::string_view> registered;
    std::uint64_t rows = 0;
    std::uint64_t bytes = 0;
    std::uint64_t largest = 0;
    std::uint64_t flush = 1;
    std::optional<std::uint32_t> previous;
    for (const auto& ref : cat.runs) {
        const auto& info = ref.info;
        validate_domain(info.domain);
        if (!artifact_name(ref.file) || !registered.insert(ref.file).second ||
            info.domain.partition == no_partition || info.domain.partitions != cat.settings.partitions ||
            info.rows == 0 || info.frames.records == 0 || info.frames.records > info.rows ||
            info.frames.bytes == 0 || info.largest_record == 0 ||
            info.largest_record > max_record_bytes || info.largest_record >= info.frames.bytes) {
            throw std::runtime_error("invalid registered launch run: " + ref.file);
        }
        const auto partition = info.domain.partition;
        if (previous && (partition <= *previous || ref.file != source_run_name(flush, partition))) {
            flush = add_count(flush, 1);
            previous.reset();
        }
        if (ref.file != source_run_name(flush, partition)) {
            throw std::runtime_error("registered run order does not match source flushes");
        }
        previous = partition;
        rows = add_count(rows, info.rows);
        bytes = add_count(bytes, info.frames.bytes);
        largest = std::max(largest, info.frames.records);
    }
    if (bytes != cat.metrics.source_bytes || largest != cat.metrics.largest_source_groups ||
        (cat.runs.empty() != (cat.metrics.routing_peak == 0)) ||
        (!cat.runs.empty() && (rows != cat.metrics.input_rows || flush != cat.metrics.flushes)) ||
        (cat.runs.empty() && cat.metrics.flushes != 0)) {
        throw std::runtime_error("registered spill totals do not match ingest frontier");
    }
}

void validate_execution_metrics(const Catalogue& catalogue)
{
    const auto& metrics = catalogue.metrics;
    const auto& merge = metrics.merge;
    if (metrics.input_rows == 0 && metrics.table_peak != 0) {
        throw std::runtime_error("empty committed input has live aggregate allocation");
    }
    if (metrics.projection_windows != 0 && metrics.projection_peak == 0) {
        throw std::runtime_error("recorded projection windows have no capacity");
    }
    if (merge.read_groups != add_count(merge.written_groups, merge.combined_groups)) {
        throw std::runtime_error("merge read/write accounting is inconsistent");
    }
    if (metrics.passes > metrics.merge_tasks || metrics.wide_merge_tasks > metrics.merge_tasks) {
        throw std::runtime_error("merge passes and resource exceptions exceed total tasks");
    }
    if ((metrics.merge_tasks > 0) != (merge.max_open_runs > 0) ||
        (merge.max_open_runs > 0) != (metrics.merge_peak_estimate > 0)) {
        throw std::runtime_error("merge tasks and open-run accounting disagree");
    }
    const bool completed_external = catalogue.final && !catalogue.runs.empty();
    if (completed_external != (metrics.merge_tasks > 0) ||
        (!completed_external && (metrics.rewrite_bytes != 0 || merge.input_bytes != 0))) {
        throw std::runtime_error("unexpected merge work for current publication phase");
    }
    if (catalogue.final) {
        const auto records = catalogue.final->records;
        const bool group_required = metrics.input_rows > 0 || catalogue.plan.keys().fields().empty();
        if ((records > 0) != group_required ||
            (catalogue.plan.keys().fields().empty() && records != 1)) {
            throw std::runtime_error("published group count inconsistent with input and query");
        }
        if (completed_external && (merge.written_groups < records || merge.input_bytes < metrics.source_bytes)) {
            throw std::runtime_error("terminal result exceeds recorded external work");
        }
    }
}

void validate_generations(const Catalogue& catalogue)
{
    if (catalogue.generations.empty()) {
        return;
    }
    if (!catalogue.final || catalogue.phase != Phase::complete) {
        throw std::runtime_error("projected generations require a completed published result");
    }
    std::unordered_set<std::string> known_files{
        std::string(input_name), std::string(catalogue_name), ".lock", std::string(result_name)};
    for (const auto& run : catalogue.runs) {
        known_files.insert(run.file);
    }
    std::unordered_set<std::string> generation_files;
    for (const auto& generation : catalogue.generations) {
        if (!artifact_name(generation.file) || !generation_files.insert(generation.file).second ||
            known_files.contains(generation.file)) {
            throw std::runtime_error("invalid registered projection artifact: " + generation.file);
        }
        if (generation.aliases.empty() || generation.aliases.size() > max_expressions) {
            throw std::runtime_error("invalid projection alias list for " + generation.file);
        }
        std::unordered_set<std::string> alias_names;
        for (const auto& alias : generation.aliases) {
            if (!valid_name(alias) || !alias_names.insert(alias).second) {
                throw std::runtime_error("invalid or duplicate projection alias: " + alias);
            }
            const auto& outputs = catalogue.plan.outputs();
            if (std::ranges::none_of(outputs, [&](const OutputBinding& binding) {
                    return binding.name == alias;
                })) {
                throw std::runtime_error("projection alias absent from published plan: " + alias);
            }
        }
        if (generation.frame.bytes == 0 || generation.frame.records != catalogue.final->records) {
            throw std::runtime_error("projection frame does not cover every published group: " +
                                     generation.file);
        }
    }
}
}

void Settings::validate() const
{
    constexpr auto max_budget = std::uint64_t{1} << 40;
    if (budget == 0 || budget > max_budget) {
        throw std::invalid_argument("budget must be between one byte and one TiB");
    }
    validate_domain({no_partition, partitions});
    if (fan_in < 2 || fan_in > 64) {
        throw std::invalid_argument("fan-in must be between 2 and 64");
    }
    if (vector_rows == 0 || vector_rows > 1024) {
        throw std::invalid_argument("vector rows must be between 1 and 1024");
    }
}

std::string_view phase_name(Phase phase)
{
    switch (phase) {
    case Phase::ingest: return "ingest";
    case Phase::reduce: return "reduce";
    case Phase::complete: return "complete";
    }
    throw std::invalid_argument("unknown workspace phase");
}

std::string source_run_name(std::uint64_t flush, std::uint32_t partition)
{
    return "src-" + std::to_string(flush) + "-p" + std::to_string(partition) + ".fqspill";
}

Catalogue::Catalogue(Plan bound, Settings config, FileIdentity source)
    : plan(std::move(bound)), settings(config), input(source)
{
    settings.validate();
}

void Catalogue::validate() const
{
    static_cast<void>(phase_name(phase));
    if (revision == 0 || input.bytes == 0 || (phase == Phase::complete) != final.has_value() ||
        (phase != Phase::complete && metrics.input_rows > 0 && runs.empty()) ||
        (phase == Phase::reduce && runs.empty()) ||
        (final && (final->bytes == 0 || (final->records > metrics.input_rows &&
            !(metrics.input_rows == 0 && final->records == 1 && plan.keys().fields().empty())))) ||
        metrics.merge.max_open_runs > settings.fan_in || metrics.wide_merge_tasks > metrics.merge_tasks) {
        throw std::runtime_error("invalid workspace phase or registered frontier");
    }
    settings.validate();
    if (!ingest_point && (metrics.input_rows != 0 || metrics.input_batches != 0 || phase != Phase::ingest)) {
        throw std::runtime_error("missing committed input position");
    }
    if (ingest_point) {
        const auto& p = *ingest_point;
        if (p.frame.records != metrics.input_batches || p.frame.offset == 0 ||
            p.frame.offset >= input.bytes || p.rows_in_batch > max_batch_rows ||
            (phase != Phase::ingest && p.rows_in_batch != 0) ||
            add_count(p.rows_before, p.rows_in_batch) != metrics.input_rows) {
            throw std::runtime_error("invalid committed input position");
        }
    }
    validate_runs(*this);
    validate_execution_metrics(*this);
    validate_generations(*this);
}

const ResultGeneration* Catalogue::find_generation(std::span<const std::string> aliases) const
{
    for (const auto& generation : generations) {
        if (generation.aliases.size() == aliases.size() &&
            std::ranges::equal(generation.aliases, aliases)) {
            return &generation;
        }
    }
    return nullptr;
}

void write_catalogue(const fs::path& workspace, const Catalogue& catalogue)
{
    catalogue.validate();
    FrameWriter writer(workspace / catalogue_name, catalogue_magic, catalogue_header(catalogue));
    for (const auto& run : catalogue.runs) {
        writer.append(run_record(run));
    }
    static_cast<void>(writer.publish());
}

Catalogue read_catalogue(const fs::path& workspace)
{
    FrameReader reader(workspace / catalogue_name, catalogue_magic);
    auto value = catalogue_from(reader.header());
    while (const auto bytes = reader.next()) {
        value.runs.push_back(run_from(*bytes));
    }
    value.validate();
    return value;
}

bool has_catalogue(const fs::path& workspace)
{
    return fs::exists(workspace / catalogue_name);
}
}
