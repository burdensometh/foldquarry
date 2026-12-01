#pragma once

#include "result/export.hpp"

#include <functional>

namespace fq {
enum class Event {
    after_input_snapshot,
    after_source_record,
    after_source_write,
    after_ingest_commit,
    after_merge_write,
    after_result_write,
    after_result_commit,
    after_projection_write,
    after_projection_commit
};

struct FaultContext {
    Event event;
    std::uint64_t occurrence;
    std::string_view artifact;
};

using FaultHook = std::function<void(const FaultContext&)>;

[[nodiscard]] std::string_view event_name(Event event);
[[nodiscard]] Event parse_event(std::string_view name);

struct Request {
    fs::path workspace;
    fs::path input;
    Plan plan;
    Settings settings;
};

[[nodiscard]] Catalogue start(const Request& request, FaultHook fault = {});
[[nodiscard]] Catalogue resume(const fs::path& workspace, FaultHook fault = {});

struct ProjectionReport {
    std::string file;
    std::vector<std::string> aliases;
    FrameSummary frame;
    bool reused = false;
    std::uint64_t revision = 0;
};

// Convert the workspace's published FQFINAL1 result into a registered
// FQFINAL2 generation projected onto `aliases` in request order. The new
// artifact is staged and renamed before the manifest revision commits; an
// aborted conversion leaves the FQFINAL1 result and the previous manifest
// fully usable. A committed generation becomes visible to fresh catalogue
// reads (reopening the workspace).
[[nodiscard]] ProjectionReport convert_projection(const fs::path& workspace,
                                                   std::vector<std::string> aliases,
                                                   FaultHook fault = {});

struct ProjectionAudit {
    std::string file;
    std::vector<std::string> aliases;
    std::uint64_t groups = 0;
    FrameSummary frame;
};

struct Audit {
    Phase phase;
    std::uint64_t revision = 0;
    std::uint64_t input_rows = 0;
    std::uint64_t input_batches = 0;
    std::uint64_t registered_runs = 0;
    std::uint64_t registered_rows = 0;
    std::uint64_t registered_bytes = 0;
    std::uint64_t result_groups = 0;
    std::uint64_t projections = 0;
    std::vector<ProjectionAudit> projection_details;
    std::vector<std::string> unregistered;
};

[[nodiscard]] Audit audit(const fs::path& workspace);
}
