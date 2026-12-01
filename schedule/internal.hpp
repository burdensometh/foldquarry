#pragma once

#include "schedule/engine.hpp"

#include <array>

namespace fq::internal {
class Execution {
public:
    Execution(fs::path workspace, Catalogue catalogue, FaultHook hook);
    void event(Event stage, std::string_view artifact = {});
    void checkpoint();
    void publish(FrameSummary summary);
    fs::path workspace;
    Catalogue catalogue;
private:
    FaultHook hook_;
    std::array<std::uint64_t, static_cast<std::size_t>(Event::after_convert_commit) + 1> counts_{};
};

void ingest(Execution& execution);
void reduce(Execution& execution);
void direct_result(Execution& execution, std::span<const PartialRow> rows);
}
