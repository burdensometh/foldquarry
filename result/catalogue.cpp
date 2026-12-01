#include "result/catalogue.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fq {
namespace {
std::uint32_t checked_u32(std::size_t value)
{
    if (value > std::numeric_limits<std::uint32_t>::max()) {
        throw std::runtime_error("registered count exceeds u32 range");
    }
    return static_cast<std::uint32_t>(value);
}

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
    out.u32(checked_u32(cat.merge_nodes.size()));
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
    cat.pending_merge_nodes = in.u32();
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

void put_work(Encoder& out, const MergeWork& work)
{
    out.u64(work.read_groups);
    out.u64(work.written_groups);
    out.u64(work.combined_groups);
    out.u64(work.input_bytes);
    out.u64(work.max_open_runs);
}

MergeWork get_work(Decoder& in)
{
    MergeWork work;
    work.read_groups = in.u64();
    work.written_groups = in.u64();
    work.combined_groups = in.u64();
    work.input_bytes = in.u64();
    work.max_open_runs = in.u64();
    return work;
}

std::string node_record(const MergeNode& node)
{
    Encoder out;
    out.text(node.output.file);
    out.u32(node.output.info.domain.partition);
    out.u32(node.output.info.domain.partitions);
    put_summary(out, node.output.info.frames);
    out.u64(node.output.info.rows);
    out.u64(node.output.info.largest_record);
    out.u32(checked_u32(node.parents.size()));
    for (const auto& parent : node.parents) {
        out.text(parent.file);
        out.u32(parent.info.domain.partition);
        out.u32(parent.info.domain.partitions);
        put_summary(out, parent.info.frames);
        out.u64(parent.info.rows);
        out.u64(parent.info.largest_record);
    }
    put_work(out, node.work);
    out.u64(node.estimated_bytes);
    return out.bytes();
}

MergeNode node_from(std::string_view bytes)
{
    Decoder in(bytes);
    std::string output(in.text(120));
    const RunDomain output_domain{in.u32(), in.u32()};
    const RunInfo output_info{output_domain, get_summary(in), in.u64(), in.u64()};
    const auto parent_count = in.u32();
    if (parent_count < 2 || parent_count > 64) {
        throw std::runtime_error("merge node fan-in is outside the supported range");
    }
    std::vector<RunRef> parents;
    parents.reserve(parent_count);
    for (std::uint32_t index = 0; index < parent_count; ++index) {
        std::string name(in.text(120));
        const RunDomain domain{in.u32(), in.u32()};
        const RunInfo info{domain, get_summary(in), in.u64(), in.u64()};
        parents.push_back({std::move(name), info});
    }
    auto work = get_work(in);
    const auto estimated = in.u64();
    in.end();
    return {{std::move(output), output_info}, std::move(parents), work, estimated};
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

struct MergeTotals {
    std::uint64_t tasks = 0;
    std::uint64_t rewrite_bytes = 0;
    std::uint64_t peak_estimate = 0;
    std::uint64_t wide_tasks = 0;
    std::uint64_t max_open_runs = 0;
    MergeWork work;
};

void validate_merge_nodes(const Catalogue& catalogue, MergeTotals& totals)
{
    std::unordered_map<std::string_view, const RunRef*> available;
    available.reserve(catalogue.runs.size() + catalogue.merge_nodes.size());
    for (const auto& run : catalogue.runs) {
        if (!available.emplace(run.file, &run).second) {
            throw std::runtime_error("duplicate registered run name: " + run.file);
        }
    }

    std::unordered_set<std::string_view> node_names;
    for (const auto& node : catalogue.merge_nodes) {
        const auto& output = node.output;
        if (!artifact_name(output.file) || !node_names.insert(output.file).second ||
            available.contains(output.file)) {
            throw std::runtime_error("invalid or duplicate merge node output: " + output.file);
        }
        if (node.parents.size() < 2 || node.parents.size() > 64 ||
            output.info.domain.partitions != catalogue.settings.partitions ||
            output.info.rows == 0 || output.info.frames.records == 0 ||
            output.info.frames.records > output.info.rows ||
            output.info.frames.bytes == 0 || output.info.largest_record == 0 ||
            output.info.largest_record > max_record_bytes ||
            output.info.largest_record >= output.info.frames.bytes ||
            node.work.max_open_runs != node.parents.size() ||
            node.work.max_open_runs > catalogue.settings.fan_in ||
            node.work.read_groups != add_count(node.work.written_groups, node.work.combined_groups)) {
            throw std::runtime_error("invalid registered merge node: " + output.file);
        }
        std::uint64_t parent_bytes = 0;
        const bool global = output.info.domain.partition == no_partition;
        for (const auto& parent : node.parents) {
            const auto found = available.find(parent.file);
            if (found == available.end() || *found->second != parent) {
                throw std::runtime_error("merge node parent is not a registered run: " + parent.file);
            }
            if (parent.info.domain != output.info.domain &&
                !(global && parent.info.domain.partitions == output.info.domain.partitions)) {
                throw std::runtime_error("merge node spans incompatible partition domains: " + output.file);
            }
            parent_bytes = add_count(parent_bytes, parent.info.frames.bytes);
        }
        if (node.work.input_bytes != parent_bytes) {
            throw std::runtime_error("merge node input accounting disagrees with its parents: " + output.file);
        }
        available.emplace(output.file, &output);
        totals.tasks = add_count(totals.tasks, 1);
        totals.rewrite_bytes = add_count(totals.rewrite_bytes, output.info.frames.bytes);
        totals.peak_estimate = std::max(totals.peak_estimate, node.estimated_bytes);
        if (node.estimated_bytes > catalogue.settings.budget) {
            totals.wide_tasks = add_count(totals.wide_tasks, 1);
        }
        totals.max_open_runs = std::max(totals.max_open_runs, node.work.max_open_runs);
        accumulate_merge(totals.work, node.work);
    }
}

void validate_execution_metrics(const Catalogue& catalogue, const MergeTotals& committed)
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
    // Only spill-producing merges are registered nodes. The terminal merge that
    // publishes the final result is one additional task whose work is counted in
    // the metrics but has no spill artifact. Before publication no such extra
    // work may exist, so the metrics must equal the committed node totals.
    const bool terminal_done = catalogue.final.has_value() && !catalogue.runs.empty();
    if (metrics.merge_tasks != add_count(committed.tasks, terminal_done ? 1 : 0) ||
        metrics.rewrite_bytes != committed.rewrite_bytes ||
        metrics.merge_peak_estimate < committed.peak_estimate ||
        metrics.wide_merge_tasks < committed.wide_tasks ||
        metrics.merge.max_open_runs != committed.max_open_runs ||
        merge.input_bytes < committed.work.input_bytes ||
        merge.read_groups < committed.work.read_groups ||
        merge.written_groups < committed.work.written_groups ||
        merge.combined_groups < committed.work.combined_groups) {
        throw std::runtime_error("merge metrics do not match registered merge nodes");
    }
    // The terminal merge is the one unregistered task; its budget charge and work
    // can only add to the committed-node totals captured before publication.
    if (terminal_done &&
        (metrics.merge_peak_estimate < committed.peak_estimate ||
         metrics.wide_merge_tasks > add_count(committed.wide_tasks, 1))) {
        throw std::runtime_error("terminal merge budget accounting is inconsistent");
    }
    if (!terminal_done &&
        (metrics.merge_peak_estimate != committed.peak_estimate ||
         metrics.wide_merge_tasks != committed.wide_tasks ||
         merge.input_bytes != committed.work.input_bytes ||
         merge.read_groups != committed.work.read_groups ||
         merge.written_groups != committed.work.written_groups ||
         merge.combined_groups != committed.work.combined_groups)) {
        throw std::runtime_error("uncommitted merge work exceeds registered merge nodes");
    }
    if (metrics.passes > metrics.merge_tasks || metrics.wide_merge_tasks > metrics.merge_tasks) {
        throw std::runtime_error("merge passes and resource exceptions exceed total tasks");
    }
    if ((committed.tasks > 0) != (committed.max_open_runs > 0) ||
        (committed.max_open_runs > 0) != (committed.peak_estimate > 0)) {
        throw std::runtime_error("merge tasks and open-run accounting disagree");
    }
    if (catalogue.final) {
        const auto records = catalogue.final->records;
        const bool group_required = metrics.input_rows > 0 || catalogue.plan.keys().fields().empty();
        if ((records > 0) != group_required ||
            (catalogue.plan.keys().fields().empty() && records != 1)) {
            throw std::runtime_error("published group count inconsistent with input and query");
        }
        if (!catalogue.runs.empty() &&
            (merge.written_groups < records || merge.input_bytes < metrics.source_bytes)) {
            throw std::runtime_error("terminal result exceeds recorded external work");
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
        (phase == Phase::ingest && !merge_nodes.empty()) ||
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
    MergeTotals totals;
    validate_merge_nodes(*this, totals);
    validate_execution_metrics(*this, totals);
}

void write_catalogue(const fs::path& workspace, const Catalogue& catalogue)
{
    catalogue.validate();
    FrameWriter writer(workspace / catalogue_name, catalogue_magic, catalogue_header(catalogue));
    for (const auto& run : catalogue.runs) {
        writer.append(run_record(run));
    }
    for (const auto& node : catalogue.merge_nodes) {
        writer.append(node_record(node));
    }
    static_cast<void>(writer.publish());
}

Catalogue read_catalogue(const fs::path& workspace)
{
    FrameReader reader(workspace / catalogue_name, catalogue_magic);
    auto value = catalogue_from(reader.header());
    const auto node_count = value.pending_merge_nodes;
    value.pending_merge_nodes = 0;
    std::vector<std::string> records;
    while (const auto bytes = reader.next()) {
        records.push_back(*bytes);
    }
    if (records.size() < node_count) {
        throw std::runtime_error("manifest is missing registered merge node records");
    }
    const auto run_count = records.size() - node_count;
    value.runs.reserve(run_count);
    for (std::size_t index = 0; index < run_count; ++index) {
        value.runs.push_back(run_from(records[index]));
    }
    value.merge_nodes.reserve(node_count);
    for (std::uint32_t index = 0; index < node_count; ++index) {
        value.merge_nodes.push_back(node_from(records[run_count + index]));
    }
    value.validate();
    return value;
}

bool has_catalogue(const fs::path& workspace)
{
    return fs::exists(workspace / catalogue_name);
}
}
