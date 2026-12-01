#pragma once

#include "aggregate/state.hpp"
#include "spill/framing.hpp"

namespace fq {
constexpr std::string_view result_magic = "FQFINAL1";

struct ResultRow {
    Key key;
    Representative representative;
    std::vector<Value> values;
};

class ResultWriter {
public:
    ResultWriter(const fs::path& output, const Plan& plan);
    void append(const PartialRow& row);
    [[nodiscard]] FrameSummary finish();
private:
    const Plan& plan_;
    FrameWriter frame_;
    std::optional<Key> previous_;
};

class ResultReader {
public:
    explicit ResultReader(const fs::path& input);
    [[nodiscard]] const Plan& plan() const noexcept;
    [[nodiscard]] std::optional<ResultRow> next();
    [[nodiscard]] FrameSummary summary() const;
private:
    FrameReader frame_;
    Plan plan_;
    std::optional<Key> previous_;
};
}
