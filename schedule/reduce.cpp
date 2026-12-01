#include "schedule/internal.hpp"
#include "schedule/merge_budget.hpp"
#include "keys/key.hpp"
#include "spill/partition.hpp"

#include <algorithm>
#include <array>
#include <memory>
#include <stdexcept>

namespace fq::internal {
namespace {
class Reducer {
public:
    explicit Reducer(Execution& execution)
        : execution_(execution), budget_(execution.catalogue.settings, execution.catalogue.plan),
          partitions_(execution.catalogue.settings.partitions)
    {
    }

    std::vector<RunRef> collapse()
    {
        auto& cat = execution_.catalogue;
        std::vector<std::vector<RunRef>> domains(cat.settings.partitions);
        for (const auto& run : cat.runs) {
            domains[run.info.domain.partition].push_back(run);
        }
        std::vector<RunRef> leaves;
        for (std::uint32_t partition = 0; partition < cat.settings.partitions; ++partition) {
            if (domains[partition].empty()) {
                continue;
            }
            const RunDomain root{partition, cat.settings.partitions, {}};
            auto leaf = reduce_domain(root, std::move(domains[partition]), 0);
            leaves.insert(leaves.end(), std::make_move_iterator(leaf.begin()),
                          std::make_move_iterator(leaf.end()));
        }
        return leaves;
    }

    // Budget-bounded global merge rounds over the terminal leaf runs.
    std::vector<RunRef> remerge(std::vector<RunRef> current)
    {
        return reduction_round(std::move(current), RunDomain{no_partition, partitions_, {}});
    }

    [[nodiscard]] bool fits_budget(std::span<const RunRef> runs) const
    {
        return budget_.take(runs).runs.size() == runs.size();
    }

    void charge_terminal(std::span<const RunRef> roots)
    {
        budget_.charge(execution_.catalogue.metrics, budget_.take(roots));
    }

private:
    // Merge the runs of one domain until a single run remains. Merge rounds stay
    // inside the domain, so every combined group keeps its assigned subtree.
    std::vector<RunRef> reduction_round(std::vector<RunRef> current, const RunDomain& domain)
    {
        auto& cat = execution_.catalogue;
        const auto round = add_count(rounds_, 1);
        rounds_ = round;
        std::vector<RunRef> next;
        bool merged = false;
        for (std::size_t offset = 0; offset < current.size();) {
            const auto input = budget_.take(std::span<const RunRef>(current).subspan(offset));
            if (input.runs.size() == 1) {
                next.push_back(current[offset]);
            } else {
                auto name = "merge-r" + std::to_string(round) + "-n" +
                    std::to_string(seq_++) + ".fqspill";
                RunWriter writer(execution_.workspace / name, cat.plan, domain);
                const auto work = merge_runs(execution_.workspace, cat.plan, input.runs,
                    [&writer](const PartialRow& row) { writer.append(row); });
                const auto info = writer.finish();
                execution_.event(Event::after_merge_write, name);
                cat.metrics.rewrite_bytes = add_count(cat.metrics.rewrite_bytes, info.frames.bytes);
                cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
                budget_.charge(cat.metrics, input);
                accumulate_merge(cat.metrics.merge, work);
                next.push_back({std::move(name), info});
                merged = true;
            }
            offset += input.runs.size();
        }
        if (merged) {
            cat.metrics.passes = add_count(cat.metrics.passes, 1);
        }
        return next;
    }

    // First planning pass of a split: count how many groups each candidate child
    // receives without retaining any row payloads.
    [[nodiscard]] std::array<std::uint64_t, max_partitions>
    hash_buckets(const RunRef& parent, std::uint32_t fanout, std::uint32_t salt) const
    {
        auto& cat = execution_.catalogue;
        RunReader reader(execution_.workspace / parent.file, &cat.plan, parent.info);
        std::array<std::uint64_t, max_partitions> buckets{};
        while (const auto row = reader.next()) {
            const auto child = subpartition_of(row->key, fanout, salt);
            buckets[child] = add_count(buckets[child], 1);
        }
        return buckets;
    }

    struct ChildRun {
        TreeLevel level;
        RunRef run;
    };

    std::vector<ChildRun> hash_split(const RunRef& parent, const RunDomain& domain,
                                     std::uint32_t depth, std::uint32_t fanout, std::uint32_t salt)
    {
        auto& cat = execution_.catalogue;
        std::vector<std::unique_ptr<RunWriter>> writers(fanout);
        std::vector<std::string> names(fanout);
        std::vector<RunInfo> infos(fanout);
        RunReader reader(execution_.workspace / parent.file, &cat.plan, parent.info);
        while (const auto row = reader.next()) {
            const auto child = subpartition_of(row->key, fanout, salt);
            if (!writers[child]) {
                TreeLevel level{child, fanout, salt, level_hash, {}, {}};
                names[child] = "split-d" + std::to_string(depth) + "-n" +
                    std::to_string(seq_++) + ".fqspill";
                writers[child] = std::make_unique<RunWriter>(
                    execution_.workspace / names[child], cat.plan, child_domain(domain, level));
            }
            writers[child]->append(*row);
        }
        std::vector<ChildRun> children;
        for (std::uint32_t child = 0; child < fanout; ++child) {
            if (!writers[child]) {
                continue;
            }
            TreeLevel level{child, fanout, salt, level_hash, {}, {}};
            infos[child] = writers[child]->finish();
            execution_.event(Event::after_merge_write, names[child]);
            cat.metrics.split_bytes = add_count(cat.metrics.split_bytes, infos[child].frames.bytes);
            children.push_back({level, {std::move(names[child]), infos[child]}});
        }
        return children;
    }

    // Deterministic fallback when every salted hash routes all groups to one
    // child: divide the strictly sorted group sequence into contiguous key
    // ranges. Distinct groups always separate, so subdivision terminates even
    // when the key distribution cannot be hashed apart.
    std::vector<ChildRun> range_split(const RunRef& parent, const RunDomain& domain,
                                      std::uint32_t depth, std::uint32_t fanout)
    {
        auto& cat = execution_.catalogue;
        const auto groups = parent.info.frames.records;
        const auto pieces = std::min<std::uint32_t>(fanout, static_cast<std::uint32_t>(groups));
        if (pieces < 2) {
            throw std::logic_error("range split cannot subdivide a single-group domain");
        }
        // Materialize the strictly sorted keys once so every piece can carry
        // both an inclusive lower and an exclusive upper bound.
        std::vector<std::string> keys;
        keys.reserve(static_cast<std::size_t>(groups));
        {
            RunReader reader(execution_.workspace / parent.file, &cat.plan, parent.info);
            while (const auto row = reader.next()) {
                keys.push_back(row->key.bytes);
            }
        }
        std::vector<std::string> lower(pieces);
        std::vector<std::string> upper(pieces);
        for (std::uint32_t piece = 0; piece < pieces; ++piece) {
            const auto first = (static_cast<std::uint64_t>(piece) * groups) / pieces;
            lower[piece] = keys[static_cast<std::size_t>(first)];
            if (piece + 1 < pieces) {
                const auto after = (static_cast<std::uint64_t>(piece + 1) * groups) / pieces;
                upper[piece] = keys[static_cast<std::size_t>(after)];
            }
        }
        std::vector<std::unique_ptr<RunWriter>> writers(pieces);
        std::vector<std::string> names(pieces);
        std::vector<RunInfo> infos(pieces);
        RunReader reader(execution_.workspace / parent.file, &cat.plan, parent.info);
        std::uint64_t index = 0;
        while (const auto row = reader.next()) {
            const auto child = range_piece(index, groups, pieces);
            if (!writers[child]) {
                TreeLevel level{child, pieces, 0, level_range, lower[child], upper[child]};
                names[child] = "split-d" + std::to_string(depth) + "-n" +
                    std::to_string(seq_++) + ".fqspill";
                writers[child] = std::make_unique<RunWriter>(
                    execution_.workspace / names[child], cat.plan, child_domain(domain, level));
            }
            writers[child]->append(*row);
            index = add_count(index, 1);
        }
        std::vector<ChildRun> children;
        for (std::uint32_t child = 0; child < pieces; ++child) {
            if (!writers[child]) {
                continue;
            }
            TreeLevel level{child, pieces, 0, level_range, lower[child], upper[child]};
            infos[child] = writers[child]->finish();
            execution_.event(Event::after_merge_write, names[child]);
            cat.metrics.split_bytes = add_count(cat.metrics.split_bytes, infos[child].frames.bytes);
            children.push_back({level, {std::move(names[child]), infos[child]}});
        }
        return children;
    }

    // Split one domain's sole run into child sub-domains, each complete and
    // mutually exclusive with its siblings.
    std::vector<ChildRun> split(const RunRef& parent, const RunDomain& domain, std::uint32_t depth)
    {
        auto& cat = execution_.catalogue;
        const auto fanout = cat.settings.partitions;
        if (depth >= max_tree_depth) {
            throw std::runtime_error("partition tree depth exhausted while splitting wide domain");
        }
        std::uint32_t salt = 0;
        bool dispersed = false;
        for (std::uint32_t attempt = 0; attempt < max_split_attempts; ++attempt) {
            const auto buckets = hash_buckets(parent, fanout, attempt);
            std::uint32_t nonempty = 0;
            for (std::uint32_t child = 0; child < fanout; ++child) {
                if (buckets[child] != 0) {
                    nonempty = static_cast<std::uint32_t>(add_count(nonempty, 1));
                }
            }
            if (nonempty >= 2) {
                salt = attempt;
                dispersed = true;
                break;
            }
        }
        cat.metrics.split_tasks = add_count(cat.metrics.split_tasks, 1);
        if (dispersed) {
            return hash_split(parent, domain, depth, fanout, salt);
        }
        return range_split(parent, domain, depth, fanout);
    }

    // Reduce a domain to its leaf runs: merge within the domain, then subdivide
    // while the distinct-group count exceeds the configured limit.
    std::vector<RunRef> reduce_domain(const RunDomain& domain, std::vector<RunRef> runs,
                                      std::uint32_t depth)
    {
        auto& cat = execution_.catalogue;
        while (runs.size() > 1) {
            runs = reduction_round(std::move(runs), domain);
        }
        const RunRef sole = runs.front();
        const auto groups = sole.info.frames.records;
        const auto limit = cat.settings.group_limit;
        // A lone group cannot be separated further; it is the documented leaf
        // exception to the group-cap invariant.
        if (limit == 0 || groups <= limit || groups == 1) {
            cat.metrics.leaf_domains = add_count(cat.metrics.leaf_domains, 1);
            return runs;
        }
        auto children = split(sole, domain, depth);
        cat.metrics.tree_depth = std::max(cat.metrics.tree_depth,
                                          static_cast<std::uint64_t>(depth + 1));
        std::vector<RunRef> leaves;
        for (auto& child : children) {
            const auto child_domain = child.run.info.domain;
            auto leaf = reduce_domain(child_domain, {std::move(child.run)}, depth + 1);
            leaves.insert(leaves.end(), std::make_move_iterator(leaf.begin()),
                          std::make_move_iterator(leaf.end()));
        }
        return leaves;
    }

    Execution& execution_;
    MergeBudget budget_;
    std::uint32_t partitions_;
    std::uint64_t rounds_ = 0;
    std::uint64_t seq_ = 0;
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
    auto terminal = reducer.collapse();
    // Leaf domains remain pairwise disjoint; budget-bounded global merge rounds
    // combine them without mixing groups from different sub-domains.
    while (!reducer.fits_budget(terminal)) {
        terminal = reducer.remerge(std::move(terminal));
    }
    ResultWriter writer(execution.workspace / result_name, cat.plan);
    std::uint64_t total = 0;
    const auto work = merge_runs(execution.workspace, cat.plan, terminal, [&](const PartialRow& row) {
        writer.append(row);
        total = add_count(total, row.partial.rows);
    });
    if (total != cat.metrics.input_rows) {
        throw std::runtime_error("merged row total differs from committed ingest frontier");
    }
    cat.metrics.passes = add_count(cat.metrics.passes, 1);
    cat.metrics.merge_tasks = add_count(cat.metrics.merge_tasks, 1);
    reducer.charge_terminal(terminal);
    accumulate_merge(cat.metrics.merge, work);
    execution.publish(writer.finish());
}
}
