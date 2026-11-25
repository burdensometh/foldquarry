#include "spill/run.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
std::string make_header(const Plan& plan, RunDomain domain)
{
    validate_domain(domain);
    Encoder out;
    out.u32(domain.partition);
    out.u32(domain.partitions);
    out.u64(plan.keys().fingerprint());
    out.text(plan.descriptor());
    return out.bytes();
}

RunDomain read_domain(std::string_view header)
{
    Decoder decoder(header);
    RunDomain result{decoder.u32(), decoder.u32()};
    validate_domain(result);
    return result;
}

Plan read_plan(std::string_view header)
{
    Decoder decoder(header);
    static_cast<void>(decoder.raw(8));
    const auto fingerprint = decoder.u64();
    auto result = Plan::decode(decoder.text());
    decoder.end();
    if (result.keys().fingerprint() != fingerprint) {
        throw std::runtime_error("run layout fingerprint mismatch");
    }
    return result;
}

void check_key(const Key& key, const Plan& plan, RunDomain domain, const std::optional<Key>& previous)
{
    if (previous && !(previous.value() < key)) {
        throw std::runtime_error("run keys must be unique and strictly increasing");
    }
    plan.keys().validate(key);
    if (domain.partition != no_partition && partition_of(key, domain.partitions) != domain.partition) {
        throw std::runtime_error("run contains key in wrong partition " + std::to_string(domain.partition));
    }
}
}

void validate_domain(RunDomain domain)
{
    if (domain.partitions == 0 || domain.partitions > max_partitions ||
        (domain.partition != no_partition && domain.partition >= domain.partitions)) {
        throw std::invalid_argument("invalid spill partition domain");
    }
}

bool artifact_name(std::string_view filename) noexcept
{
    if (filename.empty() || filename.size() > 120 ||
        filename.front() < 'a' || filename.front() > 'z') {
        return false;
    }
    for (const auto ch : filename) {
        if (!(ch >= 'a' && ch <= 'z') && !(ch >= '0' && ch <= '9') &&
            ch != '-' && ch != '.') {
            return false;
        }
    }
    return true;
}

RunWriter::RunWriter(const fs::path& path, const Plan& plan, RunDomain domain)
    : plan_(plan), domain_(domain), frame_(path, run_magic, make_header(plan, domain))
{
}

void RunWriter::append(const PartialRow& row)
{
    check_key(row.key, plan_, domain_, previous_);
    validate_partial(row.partial, plan_);
    if (row.partial.rows == 0) {
        throw std::runtime_error("run cannot contain an empty group");
    }
    const auto total = add_count(rows_, row.partial.rows);
    Encoder out;
    out.text(row.key.bytes);
    put_partial(out, row.partial);
    frame_.append(out.bytes());
    previous_ = row.key;
    rows_ = total;
    largest_record_ = std::max<std::uint64_t>(largest_record_, out.bytes().size());
}

RunInfo RunWriter::finish()
{
    return {domain_, frame_.publish(), rows_, largest_record_};
}

RunReader::RunReader(const fs::path& path, const Plan* expected_plan, std::optional<RunInfo> expected)
    : frame_(path, run_magic), domain_(read_domain(frame_.header())),
      plan_(read_plan(frame_.header())), expected_(expected)
{
    if (expected_plan && expected_plan->descriptor() != plan_.descriptor()) {
        throw std::runtime_error("run query layout mismatch: " + path.string());
    }
    if (expected_ && domain_ != expected_->domain) {
        throw std::runtime_error("run partition descriptor mismatch: " + path.string());
    }
}

const Plan& RunReader::plan() const noexcept
{
    return plan_;
}

RunDomain RunReader::domain() const noexcept
{
    return domain_;
}

std::optional<PartialRow> RunReader::next()
{
    const auto bytes = frame_.next();
    if (!bytes) {
        if (expected_ && summary() != *expected_) {
            throw std::runtime_error("registered run does not match file: " + frame_.path().string());
        }
        return std::nullopt;
    }
    Decoder in(*bytes);
    largest_record_ = std::max<std::uint64_t>(largest_record_, bytes->size());
    Key key{std::string(in.text(max_record_bytes / 2))};
    check_key(key, plan_, domain_, previous_);
    auto state = get_partial(in, plan_);
    in.end();
    if (state.rows == 0) {
        throw std::runtime_error("decoded run contained an empty group");
    }
    rows_ = add_count(rows_, state.rows);
    previous_ = key;
    return PartialRow{std::move(key), std::move(state)};
}

RunInfo RunReader::summary() const
{
    return {domain_, frame_.summary(), rows_, largest_record_};
}
}
