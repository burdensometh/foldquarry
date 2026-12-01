#include "schedule/internal.hpp"
#include "aggregate/rollup.hpp"
#include "schedule/merge_budget.hpp"

#include <algorithm>
#include <stdexcept>

namespace fq::internal {
namespace {
class Reducer {
public:
    explicit Reducer(Execution& execution)
        : execution_(execution), budget_(execution.catalogue.settings, execution.catalogue.plan)
    {
    }

    std::vector<RunRef> reduction_round(std::vector<RunRef> current, std::uint32_t partition)
    {
        auto& cat = execution_.catalogue;
        const auto round = add_count(rounds_, 1);
        rounds_ = round;
        std::vector<RunRef> next;
        for (std::size_t offset = 0; offset < current.size();) {
            const auto input = budget_.take(std::span<const RunRef>(current).subspan(offset));
            if (input.runs.size() == 1) {
                next.push_back(current[offset]);
            } else {
                auto name = "merge-r" + std::to_string(round) + "-n" +
                    std::to_string(next.size()) + ".fqspill";
                RunWriter writer(execution_.workspace / name, cat.plan, {partition, cat.settings.partitions});
                const auto work = merge_runs(execution_.workspace, cat.plan, input.runs,
                    [&writer](const PartialRow& row) { writer.append(row); });
                const auto info = writer.finish();
                execution_.event(Event::after_merge_write, name);
                cat.metrics.rewrite_bytes = add_count(cat.metrics.rewrite_bytes, info.frames.bytes);
                cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
                budget_.charge(cat.metrics, input);
                accumulate_merge(cat.metrics.merge, work);
                next.push_back({std::move(name), info});
            }
            offset += input.runs.size();
        }
        return next;
    }

    std::vector<RunRef> collapse_partitions()
    {
        auto& cat = execution_.catalogue;
        std::vector<std::vector<RunRef>> domains(cat.settings.partitions);
        for (const auto& run : cat.runs) {
            domains[run.info.domain.partition].push_back(run);
        }
        std::vector<RunRef> terminal;
        std::uint64_t deepest = 0;
        for (std::uint32_t partition = 0; partition < cat.settings.partitions; ++partition) {
            auto& domain = domains[partition];
            std::uint64_t depth = 0;
            while (domain.size() > 1) {
                domain = reduction_round(std::move(domain), partition);
                depth = add_count(depth, 1);
            }
            deepest = std::max(deepest, depth);
            if (!domain.empty()) {
                terminal.push_back(std::move(domain.front()));
            }
        }
        cat.metrics.passes = deepest;
        while (budget_.take(terminal).runs.size() < terminal.size()) {
            terminal = reduction_round(std::move(terminal), no_partition);
            cat.metrics.passes = add_count(cat.metrics.passes, 1);
        }
        return terminal;
    }

    void charge_terminal(std::span<const RunRef> roots)
    {
        budget_.charge(execution_.catalogue.metrics, budget_.take(roots));
    }

private:
    Execution& execution_;
    MergeBudget budget_;
    std::uint64_t rounds_ = 0;
};
}

void direct_result(Execution& execution, std::span<const PartialRow> rows)
{
    auto& cat = execution.catalogue;
    ResultWriter writer(execution.workspace / result_name, cat.plan);
    std::uint64_t total = 0;
    if (cat.plan.rollup()) {
        RollupEmitter emitter(cat.plan);
        for (const auto& row : rows) {
            emitter.add(row);
        }
        std::uint64_t grand_total = 0;
        emitter.finish([&](std::size_t level, const PartialRow& row) {
            if (level == 0) {
                grand_total = row.partial.rows;
            }
            writer.append(level, row);
        });
        if (grand_total != cat.metrics.input_rows) {
            throw std::logic_error("rollup grand total differs from input");
        }
        execution.publish(writer.finish());
        return;
    }
    for (const auto& row : rows) {
        total = add_count(total, row.partial.rows);
        writer.append(row);
    }
    if (rows.empty() && cat.plan.keys().fields().empty()) {
        writer.append(PartialRow{Key{}, Partial(cat.plan)});
    }
    if (total != cat.metrics.input_rows) {
        throw std::logic_error("in-memory result row total differs from input");
    }
    execution.publish(writer.finish());
}

void reduce(Execution& execution)
{
    auto& cat = execution.catalogue;
    Reducer reducer(execution);
    const auto roots = reducer.collapse_partitions();
    ResultWriter writer(execution.workspace / result_name, cat.plan);

    if (!cat.plan.rollup()) {
        std::uint64_t total = 0;
        const auto work = merge_runs(execution.workspace, cat.plan, roots, [&](const PartialRow& row) {
            writer.append(row);
            total = add_count(total, row.partial.rows);
        });
        if (total != cat.metrics.input_rows) {
            throw std::runtime_error("merged row total differs from committed ingest frontier");
        }
        cat.metrics.passes = add_count(cat.metrics.passes, 1);
        cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
        reducer.charge_terminal(roots);
        accumulate_merge(cat.metrics.merge, work);
        execution.publish(writer.finish());
        return;
    }

    const auto width = cat.plan.keys().fields().size();
    std::uint64_t grand_total = 0;
    for (std::size_t level = 0; level <= width; ++level) {
        std::optional<Partial> accumulator;
        std::optional<Key> current_prefix;
        const auto work = merge_runs(execution.workspace, cat.plan, roots, [&](const PartialRow& row) {
            auto prefix = level == width ? row.key
                : Key{row.key.bytes.substr(0, cat.plan.keys().prefix_length(row.key, level))};
            if (!current_prefix) {
                current_prefix = std::move(prefix);
                accumulator = Partial(cat.plan);
            } else if (*current_prefix != prefix) {
                writer.append(level, PartialRow{std::move(*current_prefix),
                                                std::move(*accumulator)});
                current_prefix = std::move(prefix);
                accumulator = Partial(cat.plan);
            }
            merge_partial(*accumulator, row.partial, cat.plan);
        });
        if (current_prefix) {
            const PartialRow emitted{std::move(*current_prefix), std::move(*accumulator)};
            if (level == 0) {
                grand_total = emitted.partial.rows;
            }
            writer.append(level, emitted);
        } else if (level == 0) {
            // Empty input: the only row is the level-zero grand total.
            Partial empty(cat.plan);
            writer.append(0, PartialRow{Key{}, std::move(empty)});
        }
        // Detail (full-width) level behaves like a normal terminal merge. Coarser levels
        // re-read the same sealed detail groups; book those as hierarchy rereads so the
        // primary read/write/combined invariant keeps describing physical input reduction.
        if (level == width) {
            cat.metrics.passes = add_count(cat.metrics.passes, 1);
            cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
            reducer.charge_terminal(roots);
            accumulate_merge(cat.metrics.merge, work);
        } else {
            cat.metrics.merge.rollup_rereads =
                add_count(cat.metrics.merge.rollup_rereads, work.read_groups);
        }
    }
    if (grand_total != cat.metrics.input_rows) {
        throw std::runtime_error("rollup grand total differs from committed ingest frontier");
    }
    execution.publish(writer.finish());
}
}
