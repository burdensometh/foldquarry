#include "schedule/internal.hpp"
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
                const auto encoding = cat.settings.compact_keys ? KeyEncoding::compact : KeyEncoding::v1;
                RunWriter writer(execution_.workspace / name, cat.plan,
                                 {partition, cat.settings.partitions}, encoding);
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
}
}
