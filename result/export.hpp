#pragma once

#include "result/catalogue.hpp"

#include <iosfwd>
#include <span>
#include <string_view>

namespace fq {
struct ResultRange {
    std::optional<std::vector<std::string>> at_least;
    std::uint64_t limit = UINT64_MAX;
};

struct ExportStats {
    std::uint64_t scanned = 0;
    std::uint64_t emitted = 0;
    FrameSummary frame;
    std::string format{std::string{result_magic}};
};

[[nodiscard]] ExportStats export_result(const fs::path& file, std::ostream& out,
    const ResultRange& range = {}, const Catalogue* catalogue = nullptr,
    std::string_view magic = result_magic);
[[nodiscard]] ExportStats export_workspace(const fs::path& workspace, std::ostream& out,
                                          const ResultRange& range = {});
// Export a terminal artifact (FQFINAL1 or FQFINAL2). When `columns` is non
// empty, only those aliases are emitted, in the requested order; names are
// resolved against the artifact's own plan.
[[nodiscard]] ExportStats export_result_columns(const fs::path& file, std::ostream& out,
    const ResultRange& range, std::span<const std::string> columns,
    std::string_view magic = result_magic);
// Export a workspace result with alias projection. A committed FQFINAL2
// generation with the exact requested alias order is read directly; otherwise
// the published FQFINAL1 result is projected while streaming.
[[nodiscard]] ExportStats export_workspace_columns(const fs::path& workspace, std::ostream& out,
                                                  std::span<const std::string> columns,
                                                  const ResultRange& range = {});
[[nodiscard]] RunInfo export_run(const fs::path& file, std::ostream& out);
void print_status(const Catalogue& catalogue, std::ostream& out);
}
