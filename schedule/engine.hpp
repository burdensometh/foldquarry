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
    after_convert_record,
    after_convert_write,
    after_convert_commit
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

struct ConvertReport {
    // Registered source components inspected.
    std::uint64_t runs_seen = 0;
    // Legacy FQSPILL1 components rewritten to tiered FQSPILL2 artifacts.
    std::uint64_t runs_converted = 0;
    // Registered components already in the tiered format (idempotent replay).
    std::uint64_t runs_already_v2 = 0;
    std::uint64_t bytes_before = 0;
    std::uint64_t bytes_after = 0;
    // Catalogue revision after the atomic registration swap (unchanged when
    // nothing needed conversion).
    std::uint64_t revision = 0;
    bool committed = false;
};

// Migrate every registered source run of a workspace from the legacy FQSPILL1
// full-width partial encoding to the compact tiered FQSPILL2 encoding.
//
// Converted artifacts are staged under deterministic "conv-" names and are
// only registered by a single atomic catalogue commit after every run is
// converted and verified. An abort before that commit leaves the original
// registered components untouched, so resume/convert reopen the original
// registration; staging and half-written artifacts are never registered and
// therefore can never be merged as valid input.
[[nodiscard]] ConvertReport convert_workspace(const fs::path& workspace, FaultHook fault = {});
// Aliases for callers that prefer the migration/upgrade vocabulary.
[[nodiscard]] ConvertReport migrate_workspace(const fs::path& workspace, FaultHook fault = {});
[[nodiscard]] ConvertReport upgrade_workspace(const fs::path& workspace, FaultHook fault = {});

struct Audit {
    Phase phase;
    std::uint64_t revision = 0;
    std::uint64_t input_rows = 0;
    std::uint64_t input_batches = 0;
    std::uint64_t registered_runs = 0;
    std::uint64_t registered_rows = 0;
    std::uint64_t registered_bytes = 0;
    std::uint64_t result_groups = 0;
    std::vector<std::string> unregistered;
};

[[nodiscard]] Audit audit(const fs::path& workspace);
}
