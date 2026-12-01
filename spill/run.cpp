#include "spill/run.hpp"

#include <algorithm>
#include <array>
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

std::span<const std::string_view> run_magic_span()
{
    static constexpr std::array<std::string_view, 2> magics{run_magic, run_magic_v2};
    return std::span<const std::string_view>(magics);
}

RunEncoding encoding_from_magic(std::string_view magic, std::uint32_t version,
                               const fs::path& path)
{
    if (magic == run_magic) {
        if (version != run_frame_version_v1) {
            throw std::runtime_error("unsupported v1 spill frame version: " + path.string());
        }
        return RunEncoding::v1;
    }
    if (magic == run_magic_v2) {
        if (version != run_frame_version_v2) {
            throw std::runtime_error("unsupported v2 spill frame version: " + path.string());
        }
        return RunEncoding::v2;
    }
    throw std::runtime_error("unexpected spill magic: " + path.string());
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

RunEncoding sniff_run_encoding(const fs::path& path)
{
    FileReader file(path);
    const auto magic = file.exact(8);
    if (magic == run_magic) {
        return RunEncoding::v1;
    }
    if (magic == run_magic_v2) {
        return RunEncoding::v2;
    }
    throw std::runtime_error("unrecognized spill run kind: " + path.string());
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

RunWriter::RunWriter(const fs::path& path, const Plan& plan, RunDomain domain,
                     RunEncoding encoding)
    : plan_(plan), domain_(domain), encoding_(encoding),
      frame_(path, run_magic_for(encoding), make_header(plan, domain),
             run_version_for(encoding))
{
}

RunEncoding RunWriter::encoding() const noexcept
{
    return encoding_;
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
    if (encoding_ == RunEncoding::v1) {
        put_partial(out, row.partial);
    } else {
        put_partial_tiered(out, row.partial);
    }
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
    : frame_(path, run_magic_span()), domain_(read_domain(frame_.header())),
      plan_(read_plan(frame_.header())),
      encoding_(encoding_from_magic(frame_.magic(), frame_.version(), path)),
      expected_(expected)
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

RunEncoding RunReader::encoding() const noexcept
{
    return encoding_;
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
    auto state = encoding_ == RunEncoding::v1 ? get_partial(in, plan_)
                                             : get_partial_tiered(in, plan_);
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
