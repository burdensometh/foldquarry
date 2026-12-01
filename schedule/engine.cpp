#include "schedule/internal.hpp"
#include "column/archive.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
constexpr std::array events{
    Event::after_input_snapshot,
    Event::after_source_record,
    Event::after_source_write,
    Event::after_ingest_commit,
    Event::after_merge_write,
    Event::after_result_write,
    Event::after_result_commit,
    Event::after_convert_record,
    Event::after_convert_write,
    Event::after_convert_commit,
};

// Accepted spellings for the conversion fault events. The canonical names
// mirror the source/result event vocabulary; the "conversion" aliases are
// accepted for tooling that phrases the operation as conversion.
struct EventAlias {
    std::string_view name;
    Event event;
};
constexpr std::array event_aliases{
    EventAlias{"after-conversion-record", Event::after_convert_record},
    EventAlias{"after-conversion-write", Event::after_convert_write},
    EventAlias{"after-conversion-commit", Event::after_convert_commit},
    EventAlias{"after-upgrade-record", Event::after_convert_record},
    EventAlias{"after-upgrade-write", Event::after_convert_write},
    EventAlias{"after-upgrade-commit", Event::after_convert_commit},
};

void init_directory(const fs::path& workspace)
{
    if (workspace.empty()) {
        throw std::invalid_argument("workspace path is empty");
    }
    auto cursor = fs::absolute(workspace);
    std::vector<fs::path> missing;
    while (!fs::exists(cursor)) {
        missing.push_back(cursor);
        const auto parent = cursor.parent_path();
        if (parent.empty() || parent == cursor) {
            throw std::runtime_error("workspace has no existing ancestor");
        }
        cursor = parent;
    }
    if (!missing.empty()) {
        fs::create_directories(workspace);
        for (const auto& created : missing) {
            sync_directory(created);
        }
        sync_directory(cursor);
    }
    if (!fs::is_directory(workspace)) {
        throw std::invalid_argument("workspace is not a directory");
    }
}

bool pending_name(std::string_view name, std::string_view target)
{
    constexpr std::string_view infix = ".pending.";
    constexpr std::size_t suffix_length = 6;
    if (name.size() != target.size() + infix.size() + suffix_length ||
        !name.starts_with(target) || name.substr(target.size(), infix.size()) != infix) {
        return false;
    }
    return std::ranges::all_of(name.substr(target.size() + infix.size()), [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    });
}

bool inspect_uninitialized(const fs::path& workspace)
{
    if (has_catalogue(workspace)) {
        throw std::invalid_argument("workspace already exists; use resume");
    }
    bool has_snapshot = false;
    for (const auto& entry : fs::directory_iterator(workspace)) {
        const auto name = entry.path().filename().string();
        if (entry.symlink_status().type() != fs::file_type::regular) {
            throw std::invalid_argument("unexpected non-file in uninitialized workspace: " + name);
        }
        if (name == input_name) {
            has_snapshot = true;
            continue;
        }
        if (name == ".lock" || pending_name(name, input_name) || pending_name(name, catalogue_name)) {
            continue;
        }
        throw std::invalid_argument("unexpected file in uninitialized workspace: " + name);
    }
    return has_snapshot;
}

FileIdentity stage_input(const Request& request, const BatchReader& input)
{
    const auto target = request.workspace / input_name;
    if (!inspect_uninitialized(request.workspace)) {
        return copy_sealed(request.input, target);
    }
    // An interrupted first publication may have left a durable snapshot without a manifest.
    // Only the same input can adopt it.
    const auto existing = file_identity(target);
    if (input.fingerprint() != existing) {
        throw std::invalid_argument("unregistered input snapshot differs from the requested source");
    }
    return existing;
}

void validate_staged_input(const Request& request)
{
    const BatchReader copy(request.workspace / input_name);
    if (copy.schema() != request.plan.schema()) {
        throw std::runtime_error("staged input schema differs from requested plan");
    }
}

Catalogue execute(const fs::path& workspace, Catalogue catalogue, FaultHook hook)
{
    internal::Execution execution(workspace, std::move(catalogue), std::move(hook));
    switch (execution.catalogue.phase) {
    case Phase::ingest:
        internal::ingest(execution);
        if (execution.catalogue.phase == Phase::reduce) {
            internal::reduce(execution);
        }
        break;
    case Phase::reduce:
        internal::reduce(execution);
        break;
    case Phase::complete:
        break;
    }
    return std::move(execution.catalogue);
}
}

std::string_view event_name(Event event)
{
    switch (event) {
    case Event::after_input_snapshot: return "after-input-snapshot";
    case Event::after_source_record: return "after-source-record";
    case Event::after_source_write: return "after-source-write";
    case Event::after_ingest_commit: return "after-ingest-commit";
    case Event::after_merge_write: return "after-merge-write";
    case Event::after_result_write: return "after-result-write";
    case Event::after_result_commit: return "after-result-commit";
    case Event::after_convert_record: return "after-convert-record";
    case Event::after_convert_write: return "after-convert-write";
    case Event::after_convert_commit: return "after-convert-commit";
    }
    throw std::invalid_argument("unknown execution event");
}

Event parse_event(std::string_view name)
{
    const auto item = std::ranges::find_if(events, [name](Event event) { return event_name(event) == name; });
    if (item != events.end()) {
        return *item;
    }
    const auto alias = std::ranges::find_if(event_aliases,
                                            [name](const EventAlias& entry) { return entry.name == name; });
    if (alias != event_aliases.end()) {
        return alias->event;
    }
    throw std::invalid_argument("unknown fault event: " + std::string(name));
}

Catalogue start(const Request& request, FaultHook hook)
{
    request.settings.validate();
    BatchReader source(request.input);
    if (source.schema() != request.plan.schema()) {
        throw std::invalid_argument("input schema differs from plan");
    }
    init_directory(request.workspace);
    WorkspaceLock lock(request.workspace);
    const auto input = stage_input(request, source);
    validate_staged_input(request);
    if (hook) {
        hook({Event::after_input_snapshot, 1, input_name});
    }
    Catalogue catalogue(request.plan, request.settings, input);
    write_catalogue(request.workspace, catalogue);
    return execute(request.workspace, std::move(catalogue), std::move(hook));
}

Catalogue resume(const fs::path& workspace, FaultHook hook)
{
    if (!fs::is_directory(workspace)) {
        throw std::invalid_argument("workspace directory not found");
    }
    WorkspaceLock lock(workspace);
    return execute(workspace, read_catalogue(workspace), std::move(hook));
}

namespace internal {
Execution::Execution(fs::path root, Catalogue cat, FaultHook hook)
    : workspace(std::move(root)), catalogue(std::move(cat)), hook_(std::move(hook))
{
}

void Execution::event(Event stage, std::string_view artifact)
{
    if (!hook_) {
        return;
    }
    auto& count = counts_.at(static_cast<std::size_t>(stage));
    count = add_count(count, 1);
    hook_({stage, count, artifact});
}

void Execution::checkpoint()
{
    catalogue.revision = add_count(catalogue.revision, 1);
    write_catalogue(workspace, catalogue);
}

void Execution::publish(FrameSummary summary)
{
    event(Event::after_result_write, result_name);
    catalogue.final = summary;
    catalogue.phase = Phase::complete;
    checkpoint();
    event(Event::after_result_commit, catalogue_name);
}
}
}
