#include "spill/merge.hpp"

#include <algorithm>
#include <memory>
#include <queue>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
struct Stream {
    std::unique_ptr<RunReader> reader;
    std::optional<PartialRow> head;
};
}

MergeWork merge_runs(const fs::path& directory, const Plan& plan, std::span<const RunRef> sources,
                     const PartialConsumer& consume)
{
    if (sources.size() > 64) {
        throw std::invalid_argument("too many runs for one merge");
    }
    MergeWork work;
    work.max_open_runs = sources.size();
    std::vector<Stream> streams;
    streams.reserve(sources.size());
    const auto advance = [&work, &streams](std::size_t index) {
        auto& stream = streams[index];
        stream.head = stream.reader->next();
        if (stream.head) {
            work.read_groups = add_count(work.read_groups, 1);
        }
        return stream.head.has_value();
    };
    const auto later = [&streams](std::size_t left, std::size_t right) {
        const auto& a = streams[left].head->key;
        const auto& b = streams[right].head->key;
        if (a == b) {
            return left > right;
        }
        return b < a;
    };
    std::priority_queue<std::size_t, std::vector<std::size_t>, decltype(later)> queue(later);
    // Open every part before consuming any of them: an incompatible key layout
    // or unsupported encoding must reject the whole merge up front.
    for (const auto& source : sources) {
        if (!artifact_name(source.file)) {
            throw std::invalid_argument("unsafe run filename");
        }
        auto reader = std::make_unique<RunReader>(directory / source.file, &plan, source.info);
        work.input_bytes = add_count(work.input_bytes, source.info.frames.bytes);
        streams.push_back({std::move(reader), std::nullopt});
    }
    for (std::size_t index = 0; index < streams.size(); ++index) {
        if (advance(index)) {
            queue.push(index);
        }
    }
    const auto pop = [&]() {
        const auto index = queue.top();
        queue.pop();
        auto row = std::move(*streams[index].head);
        if (advance(index)) {
            queue.push(index);
        }
        return row;
    };
    while (!queue.empty()) {
        auto group = pop();
        while (!queue.empty() && streams[queue.top()].head->key == group.key) {
            const auto carry = pop();
            merge_partial(group.partial, carry.partial, plan);
            work.combined_groups = add_count(work.combined_groups, 1);
        }
        consume(group);
        work.written_groups = add_count(work.written_groups, 1);
    }
    return work;
}

void accumulate_merge(MergeWork& destination, const MergeWork& work)
{
    destination.read_groups = add_count(destination.read_groups, work.read_groups);
    destination.written_groups = add_count(destination.written_groups, work.written_groups);
    destination.combined_groups = add_count(destination.combined_groups, work.combined_groups);
    destination.input_bytes = add_count(destination.input_bytes, work.input_bytes);
    destination.max_open_runs = std::max(destination.max_open_runs, work.max_open_runs);
}
}
