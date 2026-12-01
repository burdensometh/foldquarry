#include "schedule/internal.hpp"
#include "schedule/merge_budget.hpp"

#include <algorithm>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>

namespace fq::internal {
namespace {
class Reducer {
public:
    explicit Reducer(Execution& execution)
        : execution_(execution), budget_(execution.catalogue.settings, execution.catalogue.plan)
    {
        index_committed_nodes();
    }

    std::vector<RunRef> reduction_round(std::vector<RunRef> current, std::uint32_t partition)
    {
        auto& cat = execution_.catalogue;
        const auto round = add_count(rounds_, 1);
        rounds_ = round;
        bool new_round = false;
        std::vector<RunRef> next;
        for (std::size_t offset = 0; offset < current.size();) {
            const auto input = budget_.take(std::span<const RunRef>(current).subspan(offset));
            if (input.runs.size() == 1) {
                next.push_back(current[offset]);
            } else {
                const auto before = cat.merge_nodes.size();
                next.push_back(merge_node(input.runs, partition, round, next.size()));
                // A pass is counted once per distinct merge round that runs for
                // the first time. Reused or rebuilt nodes belong to rounds whose
                // passes are already in the persisted value.
                if (cat.merge_nodes.size() > before) {
                    new_round = true;
                }
            }
            offset += input.runs.size();
        }
        if (new_round) {
            cat.metrics.passes = add_count(cat.metrics.passes, 1);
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
        for (std::uint32_t partition = 0; partition < cat.settings.partitions; ++partition) {
            auto& domain = domains[partition];
            while (domain.size() > 1) {
                domain = reduction_round(std::move(domain), partition);
            }
            if (!domain.empty()) {
                terminal.push_back(std::move(domain.front()));
            }
        }
        while (budget_.take(terminal).runs.size() < terminal.size()) {
            terminal = reduction_round(std::move(terminal), no_partition);
        }
        return terminal;
    }

    void charge_terminal(std::span<const RunRef> roots)
    {
        budget_.charge(execution_.catalogue.metrics, budget_.take(roots));
    }

private:
    static std::string parent_key(std::span<const RunRef> parents)
    {
        std::string key;
        for (const auto& parent : parents) {
            key.append(parent.file);
            key.push_back('\x1f');
        }
        return key;
    }

    void index_committed_nodes()
    {
        auto& nodes = execution_.catalogue.merge_nodes;
        for (std::size_t index = 0; index < nodes.size(); ++index) {
            by_parents_.emplace(parent_key(nodes[index].parents), index);
            by_output_.emplace(nodes[index].output.file, index);
        }
    }

    bool file_verifies(const MergeNode& node)
    {
        try {
            RunReader reader(execution_.workspace / node.output.file,
                             &execution_.catalogue.plan, node.output.info);
            while (reader.next()) {
            }
            return reader.summary() == node.output.info;
        } catch (const std::exception&) {
            return false;
        }
    }

    // Every parent must be either an immutable source run or a merge output that
    // this resume has already accepted with the exact same RunRef identity.
    bool parents_valid(std::span<const RunRef> parents)
    {
        auto& cat = execution_.catalogue;
        for (const auto& parent : parents) {
            if (const auto source = std::ranges::find(cat.runs, parent.file, &RunRef::file);
                source != cat.runs.end()) {
                if (*source != parent) {
                    return false;
                }
                continue;
            }
            const auto found = by_output_.find(parent.file);
            if (found == by_output_.end()) {
                return false;
            }
            const auto& registered = cat.merge_nodes[found->second].output;
            if (registered != parent || !valid_outputs_.contains(parent.file)) {
                return false;
            }
        }
        return true;
    }

    static MergeWork subtract_counts(MergeWork total, const MergeWork& removed)
    {
        total.read_groups -= removed.read_groups;
        total.written_groups -= removed.written_groups;
        total.combined_groups -= removed.combined_groups;
        total.input_bytes -= removed.input_bytes;
        total.max_open_runs = 0;
        return total;
    }

    // Retract metrics and rewrite bytes counted for a node that is being
    // replaced. Maximum-style counters are recomputed from the nodes that stay.
    void retract_node(const MergeNode& stale)
    {
        auto& cat = execution_.catalogue;
        auto& metrics = cat.metrics;
        metrics.rewrite_bytes -= stale.output.info.frames.bytes;
        metrics.merge_tasks -= 1;
        if (stale.estimated_bytes > cat.settings.budget) {
            metrics.wide_merge_tasks -= 1;
        }
        metrics.merge = subtract_counts(metrics.merge, stale.work);
        metrics.merge_peak_estimate = 0;
        for (const auto& node : cat.merge_nodes) {
            if (&node == &stale) {
                continue;
            }
            metrics.merge_peak_estimate = std::max(metrics.merge_peak_estimate,
                                                   node.estimated_bytes);
            metrics.merge.max_open_runs = std::max(metrics.merge.max_open_runs,
                                                   node.work.max_open_runs);
        }
    }

    RunRef rebuild(std::span<const RunRef> parents, const std::string& name,
                   std::uint32_t partition)
    {
        auto& cat = execution_.catalogue;
        RunWriter writer(execution_.workspace / name, cat.plan, {partition, cat.settings.partitions});
        const auto work = merge_runs(execution_.workspace, cat.plan, parents,
            [&writer](const PartialRow& row) { writer.append(row); });
        const auto info = writer.finish();
        execution_.event(Event::after_merge_write, name);

        std::optional<std::size_t> replace;
        if (const auto stale = by_output_.find(name); stale != by_output_.end()) {
            retract_node(cat.merge_nodes[stale->second]);
            replace = stale->second;
        }

        cat.metrics.rewrite_bytes = add_count(cat.metrics.rewrite_bytes, info.frames.bytes);
        cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
        const MergeBatch batch{parents, budget_.take(parents).estimated_bytes};
        budget_.charge(cat.metrics, batch);
        accumulate_merge(cat.metrics.merge, work);

        std::vector<RunRef> parent_refs(parents.begin(), parents.end());
        MergeNode node{{name, info}, std::move(parent_refs), work, batch.estimated_bytes};
        if (replace) {
            cat.merge_nodes[*replace] = std::move(node);
        } else {
            const auto index = cat.merge_nodes.size();
            cat.merge_nodes.push_back(std::move(node));
            replace = index;
        }
        execution_.checkpoint();

        // Refresh both lookup keys and mark the freshly verified output valid so
        // downstream nodes can build on its new identity.
        by_output_[name] = *replace;
        by_parents_[parent_key(cat.merge_nodes[*replace].parents)] = *replace;
        valid_outputs_.insert(name);
        return {name, info};
    }

    RunRef merge_node(std::span<const RunRef> parents, std::uint32_t partition,
                      std::uint64_t round, std::size_t index)
    {
        auto& cat = execution_.catalogue;
        auto name = "merge-r" + std::to_string(round) + "-n" +
            std::to_string(index) + ".fqspill";

        // Reuse only when the committed node has the exact current parents, the
        // same output name, and a file that re-verifies. Any mismatch (changed
        // parent identity, damaged file, missing node) invalidates this node and
        // forces a rebuild; downstream nodes then fail parents_valid in turn.
        if (const auto found = by_parents_.find(parent_key(parents));
            found != by_parents_.end() && parents_valid(parents)) {
            const auto& node = cat.merge_nodes[found->second];
            if (node.output.file == name && file_verifies(node)) {
                valid_outputs_.insert(name);
                return node.output;
            }
        }
        return rebuild(parents, name, partition);
    }

    Execution& execution_;
    MergeBudget budget_;
    std::uint64_t rounds_ = 0;
    std::unordered_map<std::string, std::size_t> by_parents_;
    std::unordered_map<std::string, std::size_t> by_output_;
    std::unordered_set<std::string> valid_outputs_;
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
