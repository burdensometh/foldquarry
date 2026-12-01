#pragma once

#include "aggregate/state.hpp"
#include "spill/framing.hpp"

#include <span>

namespace fq {
constexpr std::string_view result_magic = "FQFINAL1";
// Projected terminal format: same framing and value encodings as FQFINAL1,
// but the header is the projected plan (keys plus the selected aggregate
// aliases in requested order) and each record carries only those values.
constexpr std::string_view projected_result_magic = "FQFINAL2";

struct ResultRow {
    Key key;
    std::vector<Value> values;
};

void put_result_values(Encoder& out, std::span<const Value> values);
[[nodiscard]] std::vector<Value> read_result_values(Decoder& in, const Plan& plan);
void check_result_key_order(const Plan& plan, const std::optional<Key>& previous, const Key& key);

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
    explicit ResultReader(const fs::path& input, std::string_view magic = result_magic);
    [[nodiscard]] const Plan& plan() const noexcept;
    [[nodiscard]] std::optional<ResultRow> next();
    [[nodiscard]] FrameSummary summary() const;
private:
    FrameReader frame_;
    Plan plan_;
    std::optional<Key> previous_;
};
}
