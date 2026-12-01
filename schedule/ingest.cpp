#include "schedule/internal.hpp"
#include "aggregate/table.hpp"
#include "column/archive.hpp"
#include "keys/project.hpp"
#include "spill/partition.hpp"

#include <algorithm>
#include <stdexcept>

namespace fq::internal {
namespace {
constexpr std::uint64_t projection_budget_ceiling = 1024 * 1024;
void snapshot_usage(Metrics& metrics, TableUsage usage, Metrics committed)
{
    metrics.table_peak = std::max(usage.peak, committed.table_peak);
    metrics.table_probes = add_count(usage.probes, committed.table_probes);
    metrics.large_groups = add_count(usage.oversize, committed.large_groups);
}

void set_ingest_point(Catalogue& catalogue, IngestPoint point)
{
    catalogue.ingest_point = point;
    catalogue.metrics.input_rows = add_count(point.rows_before, point.rows_in_batch);
    catalogue.metrics.input_batches = point.frame.records;
}

void flush(Execution& execution, std::span<const PartialRow> rows, IngestPoint point)
{
    auto& cat = execution.catalogue;
    const auto flush_number = add_count(cat.metrics.flushes, 1);
    const PartitionedRows partitions(rows, cat.settings.partitions);
    const auto expected_runs = cat.runs.size() + partitions.nonempty();

    for (std::uint32_t partition = 0; partition < cat.settings.partitions; ++partition) {
        const auto routed = partitions.rows(partition);
        if (routed.empty()) {
            continue;
        }
        auto name = source_run_name(flush_number, partition);
        RunWriter writer(execution.workspace / name, cat.plan, {partition, cat.settings.partitions});
        for (const auto* row : routed) {
            writer.append(*row);
            execution.event(Event::after_source_record, name);
        }
        const auto info = writer.finish();
        execution.event(Event::after_source_write, name);
        cat.metrics.source_bytes = add_count(cat.metrics.source_bytes, info.frames.bytes);
        cat.runs.push_back({std::move(name), info});
    }
    if (cat.runs.size() != expected_runs) {
        throw std::logic_error("partition publication count disagrees with routing plan");
    }

    cat.metrics.flushes = flush_number;
    cat.metrics.largest_source_groups = std::max(cat.metrics.largest_source_groups,
                                                  partitions.largest_partition());
    cat.metrics.routing_peak = std::max(cat.metrics.routing_peak, partitions.scratch_bytes());
    set_ingest_point(cat, point);
    execution.checkpoint();
    execution.event(Event::after_ingest_commit, catalogue_name);
}
}

void ingest(Execution& execution)
{
    auto& cat = execution.catalogue;
    const auto source = execution.workspace / input_name;
    BatchReader reader(source);
    if (reader.fingerprint() != cat.input) {
        throw std::runtime_error("workspace input identity changed");
    }
    if (reader.schema() != cat.plan.schema()) {
        throw std::runtime_error("workspace input schema changed");
    }

    const auto previous = cat.metrics;
    const auto vector_budget = std::min(cat.settings.budget, projection_budget_ceiling);
    GroupTable table(cat.plan, cat.settings.budget);
    std::uint64_t frontier = previous.input_rows;
    std::size_t skip = 0;
    if (cat.ingest_point) {
        skip = cat.ingest_point->rows_in_batch;
        reader.seek_verified(cat.ingest_point->frame);
    }

    const auto flush_table = [&](IngestPoint point) {
        auto rows = table.drain_sorted();
        snapshot_usage(cat.metrics, table.usage(), previous);
        flush(execution, rows, point);
    };

    auto frame = reader.cursor();
    // Batch locators count non-empty batches only. Empty batches occupy a frame
    // ordinal but never become a source row, so they must not shift later
    // representatives. A resume continues from the committed locator, which is
    // the batch holding the checkpoint row (or the count so far at a boundary).
    std::uint64_t batch_locator = cat.ingest_point ? cat.ingest_point->batch_locator : 0;
    while (const auto batch = reader.next()) {
        if (skip != 0 && skip >= batch->size()) {
            throw std::runtime_error("checkpoint skip lies outside input batch");
        }
        const KeyProjection keys(cat.plan.keys(), *batch);
        const BatchMeasures values(cat.plan, *batch);
        const auto rows_before = frontier - skip;
        // The current batch occupies this locator; advance only after it is
        // consumed so a resumed partial batch keeps its committed position.
        const auto locator = batch_locator;
        if (batch->size() != 0) {
            batch_locator = add_count(batch_locator, 1);
        }

        for (auto offset = skip; offset < batch->size();) {
            auto vector = keys.bounded(offset, cat.settings.vector_rows, vector_budget);
            cat.metrics.projection_peak = std::max(cat.metrics.projection_peak, vector.capacity_bytes);
            cat.metrics.projection_windows = add_count(cat.metrics.projection_windows, 1);
            for (std::size_t index = 0; index < vector.keys.size(); ++index) {
                auto& key = vector.keys[index];
                const Origin origin{locator, offset + index};
                if (table.add(key, values, offset + index, origin) == Admission::full) {
                    flush_table({frame, rows_before, static_cast<std::uint32_t>(offset + index), locator});
                    if (table.add(key, values, offset + index, origin) == Admission::full) {
                        throw std::logic_error("empty group table failed to admit one row");
                    }
                }
                frontier = add_count(frontier, 1);
            }
            offset += vector.keys.size();
        }
        frame = reader.cursor();
        skip = 0;
    }

    if (skip != 0) {
        throw std::runtime_error("checkpoint skip lies after final batch");
    }
    const IngestPoint end{frame, frontier, 0, batch_locator};

    if (cat.runs.empty()) {
        auto rows = table.drain_sorted();
        snapshot_usage(cat.metrics, table.usage(), previous);
        set_ingest_point(cat, end);
        direct_result(execution, rows);
        return;
    }

    if (!table.empty()) {
        flush_table(end);
    }
    set_ingest_point(cat, end);
    cat.phase = Phase::reduce;
    execution.checkpoint();
}
}
