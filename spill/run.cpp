#include "spill/run.hpp"

#include "keys/key.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
void put_level(Encoder& out, const TreeLevel& level)
{
    out.u32(level.partition);
    out.u32(level.fanout);
    out.u32(level.salt);
    out.u8(level.kind);
    if (level.kind == level_range) {
        out.text(level.lower_bound);
        out.text(level.upper_bound);
    }
}

TreeLevel get_level(Decoder& in)
{
    TreeLevel level;
    level.partition = in.u32();
    level.fanout = in.u32();
    level.salt = in.u32();
    level.kind = in.u8();
    if (level.kind == level_range) {
        level.lower_bound = std::string(in.text(max_record_bytes / 2));
        level.upper_bound = std::string(in.text(max_record_bytes / 2));
    } else if (level.kind != level_hash) {
        throw std::runtime_error("unknown tree partition level kind");
    }
    return level;
}

std::string make_header(const Plan& plan, RunDomain domain)
{
    validate_domain(domain);
    Encoder out;
    if (domain.tree_domain()) {
        out.u8(domain_tree);
        out.u32(domain.partition);
        out.u32(domain.partitions);
        out.u32(static_cast<std::uint32_t>(domain.tree.size()));
        for (const auto& level : domain.tree) {
            put_level(out, level);
        }
    } else {
        out.u8(domain_flat);
        out.u32(domain.partition);
        out.u32(domain.partitions);
    }
    out.u64(plan.keys().fingerprint());
    out.text(plan.descriptor());
    return out.bytes();
}

RunDomain read_domain(std::string_view header)
{
    Decoder decoder(header);
    RunDomain result;
    const auto kind = decoder.u8();
    result.partition = decoder.u32();
    result.partitions = decoder.u32();
    if (kind == domain_tree) {
        const auto depth = decoder.u32();
        if (depth == 0 || depth > max_tree_depth) {
            throw std::runtime_error("invalid tree partition depth");
        }
        result.tree.reserve(depth);
        for (std::uint32_t index = 0; index < depth; ++index) {
            result.tree.push_back(get_level(decoder));
        }
    } else if (kind != domain_flat) {
        throw std::runtime_error("unknown run domain descriptor kind");
    }
    validate_domain(result);
    return result;
}

Plan read_plan(std::string_view header)
{
    Decoder decoder(header);
    // Skip the variable-length domain descriptor to reach the plan fields.
    const auto kind = decoder.u8();
    static_cast<void>(decoder.raw(8));
    if (kind == domain_tree) {
        const auto depth = decoder.u32();
        for (std::uint32_t index = 0; index < depth; ++index) {
            static_cast<void>(decoder.raw(12));
            if (decoder.u8() == level_range) {
                static_cast<void>(decoder.text(max_record_bytes / 2));
                static_cast<void>(decoder.text(max_record_bytes / 2));
            }
        }
    }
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
    if (domain.partition != no_partition && !domain_contains(domain, key)) {
        throw std::runtime_error("run contains key outside its partition domain " +
                                 std::to_string(domain.partition));
    }
}
}

void validate_domain(RunDomain domain)
{
    if (domain.partitions == 0 || domain.partitions > max_partitions) {
        throw std::invalid_argument("invalid spill partition domain");
    }
    if (domain.partition == no_partition) {
        if (!domain.tree.empty()) {
            throw std::invalid_argument("global merge domain cannot carry a partition tree");
        }
        return;
    }
    if (domain.partition >= domain.partitions) {
        throw std::invalid_argument("invalid spill partition domain");
    }
    if (domain.tree.empty()) {
        return;
    }
    if (domain.tree.size() > max_tree_depth) {
        throw std::invalid_argument("partition tree exceeds the depth limit");
    }
    for (const auto& level : domain.tree) {
        if (level.kind != level_hash && level.kind != level_range) {
            throw std::invalid_argument("unknown tree partition level kind");
        }
        if (level.fanout < 2 || level.fanout > max_partitions || level.partition >= level.fanout) {
            throw std::invalid_argument("invalid tree partition level");
        }
        if (level.lower_bound.size() > max_record_bytes / 2 ||
            level.upper_bound.size() > max_record_bytes / 2) {
            throw std::invalid_argument("tree range bound exceeds key limit");
        }
        if (level.kind == level_hash &&
            (!level.lower_bound.empty() || !level.upper_bound.empty())) {
            throw std::invalid_argument("hash level cannot carry range bounds");
        }
        if (level.kind == level_range &&
            !level.upper_bound.empty() && !level.lower_bound.empty() &&
            !(level.lower_bound < level.upper_bound)) {
            throw std::invalid_argument("tree range bounds are not ordered");
        }
    }
}

bool domain_contains(const RunDomain& domain, const Key& key)
{
    if (domain.partition == no_partition) {
        return true;
    }
    if (partition_of(key, domain.partitions) != domain.partition) {
        return false;
    }
    for (const auto& level : domain.tree) {
        if (level.kind == level_range) {
            if ((!level.lower_bound.empty() && key.bytes < level.lower_bound) ||
                (!level.upper_bound.empty() && key.bytes >= level.upper_bound)) {
                return false;
            }
            continue;
        }
        if (level.kind != level_hash) {
            throw std::runtime_error("unknown tree partition level kind");
        }
        if (subpartition_of(key, level.fanout, level.salt) != level.partition) {
            return false;
        }
    }
    return true;
}

RunDomain child_domain(const RunDomain& parent, const TreeLevel& level)
{
    if (parent.partition == no_partition || parent.partitions == 0) {
        throw std::invalid_argument("cannot subdivide a global merge domain");
    }
    RunDomain child = parent;
    child.tree.push_back(level);
    validate_domain(child);
    return child;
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
