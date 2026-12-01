#include "schedule/internal.hpp"

#include "spill/run.hpp"

#include <algorithm>
#include <stdexcept>
#include <string>
#include <utility>

namespace fq {
namespace {
constexpr std::string_view conversion_prefix = "conv-";

std::string converted_run_name(std::string_view registered_name)
{
    return std::string(conversion_prefix) + std::string(registered_name);
}

// Discard half-written conversion candidates left by an abrupt process exit.
// Only conversion staging names (conv-*.pending.*) are touched; registered
// components and unrelated intermediate artifacts are never removed here.
void remove_conversion_staging(const fs::path& workspace)
{
    std::error_code error;
    for (const auto& entry : fs::directory_iterator(workspace, error)) {
        if (error) {
            throw std::runtime_error("cannot enumerate workspace for conversion");
        }
        const auto name = entry.path().filename().string();
        if (name.starts_with(conversion_prefix) && name.find(".pending.") != std::string::npos) {
            std::error_code remove_error;
            fs::remove(entry.path(), remove_error);
        }
    }
}
}

ConvertReport convert_workspace(const fs::path& workspace, FaultHook fault)
{
    if (!fs::is_directory(workspace)) {
        throw std::invalid_argument("workspace directory not found");
    }
    WorkspaceLock lock(workspace);
    Catalogue catalogue = read_catalogue(workspace);
    remove_conversion_staging(workspace);

    internal::Execution execution(workspace, std::move(catalogue), std::move(fault));
    ConvertReport report;
    std::vector<RunRef> next_runs;
    next_runs.reserve(execution.catalogue.runs.size());

    for (const auto& ref : execution.catalogue.runs) {
        report.runs_seen = add_count(report.runs_seen, 1);
        const auto source_path = workspace / ref.file;
        const auto encoding = sniff_run_encoding(source_path);
        if (encoding == RunEncoding::v2) {
            // Already migrated (or freshly written by a tiered writer): keep the
            // registration and its verified identity untouched.
            report.runs_already_v2 = add_count(report.runs_already_v2, 1);
            next_runs.push_back(ref);
            continue;
        }

        report.runs_converted = add_count(report.runs_converted, 1);
        report.bytes_before = add_count(report.bytes_before, ref.info.frames.bytes);
        const auto target_name = converted_run_name(ref.file);
        const auto target_path = workspace / target_name;

        {
            // The registered identity is verified against the original v1
            // component while every group is decoded and re-encoded.
            RunReader reader(source_path, &execution.catalogue.plan, ref.info);
            RunWriter writer(target_path, execution.catalogue.plan, ref.info.domain,
                             RunEncoding::v2);
            while (auto row = reader.next()) {
                writer.append(*row);
                execution.event(Event::after_convert_record, target_name);
            }
            const auto info = writer.finish();
            execution.event(Event::after_convert_write, target_name);
            report.bytes_after = add_count(report.bytes_after, info.frames.bytes);
            next_runs.push_back(RunRef{target_name, info});
        }
    }

    if (report.runs_converted != 0) {
        // Single atomic registration swap: the catalogue rewrite is staged and
        // renamed into place by write_catalogue. Until it commits, the manifest
        // still names the original registered components, which were never
        // modified.
        execution.catalogue.runs = std::move(next_runs);
        execution.catalogue.metrics.source_bytes = report.bytes_after;
        execution.checkpoint();
        report.committed = true;
        execution.event(Event::after_convert_commit, catalogue_name);
    }
    report.revision = execution.catalogue.revision;
    return report;
}

ConvertReport migrate_workspace(const fs::path& workspace, FaultHook fault)
{
    return convert_workspace(workspace, std::move(fault));
}

ConvertReport upgrade_workspace(const fs::path& workspace, FaultHook fault)
{
    return convert_workspace(workspace, std::move(fault));
}
}
