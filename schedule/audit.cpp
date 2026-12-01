#include "schedule/engine.hpp"
#include "column/archive.hpp"
#include "result/projection.hpp"

#include <algorithm>
#include <stdexcept>
#include <unordered_set>

namespace fq {
namespace {
class FrontierCheck {
public:
    explicit FrontierCheck(std::optional<IngestPoint> expected)
        : expected_(expected)
    {
    }

    void at_frame(const FramePosition& frame, std::uint64_t rows, const std::optional<Batch>& batch)
    {
        if (!expected_ || expected_->frame.records != frame.records) {
            return;
        }
        const auto skip = expected_->rows_in_batch;
        if (expected_->frame != frame || expected_->rows_before != rows ||
            (skip != 0 && (!batch || skip >= batch->size()))) {
            throw std::runtime_error("committed input point does not match batch stream boundary");
        }
        if (!batch) {
            at_end_ = true;
        }
        matched_ = true;
    }

    void finish(Phase phase) const
    {
        if (expected_ && (!matched_ || (phase != Phase::ingest && !at_end_))) {
            throw std::runtime_error("committed input point is missing or does not cover sealed input");
        }
    }

private:
    std::optional<IngestPoint> expected_;
    bool matched_ = false;
    bool at_end_ = false;
};

void verify_inputs(const fs::path& workspace, const Catalogue& catalogue, Audit& report)
{
    const auto path = workspace / input_name;
    BatchReader input(path);
    if (input.fingerprint() != catalogue.input) {
        throw std::runtime_error("workspace input file identity does not match catalogue");
    }
    if (input.schema() != catalogue.plan.schema()) {
        throw std::runtime_error("sealed batch layout does not match catalogue plan");
    }
    FrontierCheck frontier(catalogue.ingest_point);
    for (;;) {
        const auto frame = input.cursor();
        const auto batch = input.next();
        frontier.at_frame(frame, report.input_rows, batch);
        if (!batch) {
            break;
        }
        report.input_rows = add_count(report.input_rows, batch->size());
        report.input_batches = add_count(report.input_batches, 1);
    }
    frontier.finish(catalogue.phase);
    const auto rows = catalogue.metrics.input_rows;
    const auto batches = catalogue.metrics.input_batches;
    if (report.input_rows < rows || report.input_batches < batches ||
        (catalogue.phase != Phase::ingest &&
         (report.input_rows != rows || report.input_batches != batches))) {
        throw std::runtime_error("catalogue input counters do not match sealed batch stream");
    }
}

void verify_result(const fs::path& workspace, const Catalogue& catalogue, Audit& report)
{
    if (!catalogue.final) {
        return;
    }
    ResultReader reader(workspace / result_name);
    if (reader.plan().descriptor() != catalogue.plan.descriptor()) {
        throw std::runtime_error("published result layout does not match catalogue plan");
    }
    while (reader.next()) {
        report.result_groups = add_count(report.result_groups, 1);
    }
    if (reader.summary() != *catalogue.final) {
        throw std::runtime_error("published result does not match catalogue identity");
    }
}

void verify_generations(const fs::path& workspace, const Catalogue& catalogue, Audit& report)
{
    for (const auto& generation : catalogue.generations) {
        const Projection projection = build_projection(catalogue.plan, generation.aliases);
        ResultReader reader(workspace / generation.file, projected_result_magic);
        if (reader.plan().descriptor() != projection.plan.descriptor()) {
            throw std::runtime_error("projected result layout does not match registration: " +
                                     generation.file);
        }
        std::uint64_t groups = 0;
        while (reader.next()) {
            groups = add_count(groups, 1);
        }
        if (reader.summary() != generation.frame || groups != generation.frame.records) {
            throw std::runtime_error("projected result does not match catalogue identity: " +
                                     generation.file);
        }
        report.projections = add_count(report.projections, 1);
        report.projection_details.push_back(
            {generation.file, generation.aliases, groups, generation.frame});
    }
}
}

Audit audit(const fs::path& workspace)
{
    const auto catalogue = read_catalogue(workspace);
    Audit report{};
    report.phase = catalogue.phase;
    report.revision = catalogue.revision;
    verify_inputs(workspace, catalogue, report);
    std::unordered_set<std::string> known{
        std::string(input_name), std::string(catalogue_name), ".lock"
    };
    for (const auto& run : catalogue.runs) {
        RunReader reader(workspace / run.file, &catalogue.plan, run.info);
        while (reader.next()) {
        }
        report.registered_rows = add_count(report.registered_rows, reader.summary().rows);
        report.registered_bytes = add_count(report.registered_bytes, reader.summary().frames.bytes);
        report.registered_runs = add_count(report.registered_runs, 1);
        known.insert(run.file);
    }
    if (catalogue.final) {
        known.insert(std::string(result_name));
    }
    for (const auto& generation : catalogue.generations) {
        known.insert(generation.file);
    }
    verify_result(workspace, catalogue, report);
    verify_generations(workspace, catalogue, report);
    for (const auto& entry : fs::directory_iterator(workspace)) {
        const auto name = entry.path().filename().string();
        if (!known.contains(name)) {
            report.unregistered.push_back(name);
        }
    }
    std::ranges::sort(report.unregistered);
    return report;
}
}
