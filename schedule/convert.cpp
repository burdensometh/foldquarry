#include "schedule/engine.hpp"

#include "result/projection.hpp"

#include <array>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
std::string generation_file_name(std::span<const std::string> aliases)
{
    Digest checksum;
    for (const auto& alias : aliases) {
        Encoder length_prefixed;
        length_prefixed.text(alias);
        checksum.add(length_prefixed.bytes());
    }
    return "proj-" + hex_digest(checksum.value()) + ".fqfinal2";
}

struct ProjectionFaults {
    FaultHook hook;
    std::uint64_t write_occurrence = 0;
    std::uint64_t commit_occurrence = 0;

    void fire(Event event, std::string_view artifact, std::uint64_t& occurrence)
    {
        if (!hook) {
            return;
        }
        occurrence = add_count(occurrence, 1);
        hook({event, occurrence, artifact});
    }
};
}

ProjectionReport convert_projection(const fs::path& workspace,
                                    std::vector<std::string> aliases, FaultHook fault)
{
    if (!fs::is_directory(workspace)) {
        throw std::invalid_argument("workspace directory not found");
    }
    WorkspaceLock lock(workspace);
    Catalogue catalogue = read_catalogue(workspace);
    if (catalogue.phase != Phase::complete || !catalogue.final) {
        throw std::runtime_error("workspace has no published FQFINAL1 result to project");
    }

    const Projection projection = build_projection(catalogue.plan, aliases);
    if (const auto* existing = catalogue.find_generation(projection.aliases)) {
        ResultReader reader(workspace / existing->file, projected_result_magic);
        if (reader.plan().descriptor() != projection.plan.descriptor()) {
            throw std::runtime_error("registered projection layout does not match its aliases");
        }
        while (reader.next()) {
        }
        if (reader.summary() != existing->frame) {
            throw std::runtime_error("registered projection does not match its artifact");
        }
        return {existing->file, existing->aliases, existing->frame, true, catalogue.revision};
    }

    const auto file = generation_file_name(projection.aliases);
    ProjectionFaults faults{std::move(fault), 0, 0};

    {
        ResultReader source(workspace / result_name);
        if (source.plan().descriptor() != catalogue.plan.descriptor()) {
            throw std::runtime_error("published result layout does not match catalogue plan");
        }
        ProjectedResultWriter writer(workspace / file, projection.plan);
        while (const auto row = source.next()) {
            std::vector<Value> selected;
            selected.reserve(projection.indices.size());
            for (const auto index : projection.indices) {
                selected.push_back(row->values.at(index));
            }
            writer.append(row->key, selected);
        }
        const FrameSummary frame = writer.finish();
        if (source.summary() != *catalogue.final) {
            throw std::runtime_error("published result identity changed during projection conversion");
        }
        if (frame.records != catalogue.final->records) {
            throw std::runtime_error("projection group count differs from published result");
        }
        faults.fire(Event::after_projection_write, file, faults.write_occurrence);

        catalogue.generations.push_back(ResultGeneration{file, projection.aliases, frame});
        catalogue.revision = add_count(catalogue.revision, 1);
        write_catalogue(workspace, catalogue);
        faults.fire(Event::after_projection_commit, catalogue_name, faults.commit_occurrence);
        return {file, projection.aliases, frame, false, catalogue.revision};
    }
}
}
