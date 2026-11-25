#pragma once

#include "result/catalogue.hpp"

#include <iosfwd>

namespace fq {
struct ResultRange {
    std::optional<std::vector<std::string>> at_least;
    std::uint64_t limit = UINT64_MAX;
};

struct ExportStats {
    std::uint64_t scanned = 0;
    std::uint64_t emitted = 0;
    FrameSummary frame;
};

[[nodiscard]] ExportStats export_result(const fs::path& file, std::ostream& out,
    const ResultRange& range = {}, const Catalogue* catalogue = nullptr);
[[nodiscard]] ExportStats export_workspace(const fs::path& workspace, std::ostream& out,
                                          const ResultRange& range = {});
[[nodiscard]] RunInfo export_run(const fs::path& file, std::ostream& out);
void print_status(const Catalogue& catalogue, std::ostream& out);
}
