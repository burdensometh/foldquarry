#include "schedule/command.hpp"

#include "column/archive.hpp"
#include "result/projection.hpp"
#include "result/reconcile.hpp"
#include "schedule/engine.hpp"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

namespace fq {
namespace {
using Arguments = std::span<const std::string_view>;

class Options {
public:
    Options(Arguments arguments, std::initializer_list<std::string_view> single,
            std::initializer_list<std::string_view> multiple)
    {
        while (!arguments.empty()) {
            const auto name = arguments.front();
            const bool accepts_one = std::ranges::find(single, name) != single.end();
            if (!accepts_one && std::ranges::find(multiple, name) == multiple.end()) {
                throw std::invalid_argument("unknown option: " + std::string(name));
            }
            if (arguments.size() < 2) {
                throw std::invalid_argument("missing value for: " + std::string(name));
            }
            auto& values = options_[name];
            if (accepts_one && !values.empty()) {
                throw std::invalid_argument("repeated option: " + std::string(name));
            }
            values.emplace_back(arguments[1]);
            arguments = arguments.subspan(2);
        }
    }

    [[nodiscard]] std::optional<std::string_view> optional(std::string_view name) const
    {
        const auto it = options_.find(name);
        if (it == options_.end()) {
            return std::nullopt;
        }
        return it->second.front();
    }

    [[nodiscard]] std::string_view require(std::string_view name) const
    {
        const auto value = optional(name);
        if (!value) {
            throw std::invalid_argument("required option: " + std::string(name));
        }
        return *value;
    }

    [[nodiscard]] bool has(std::string_view name) const
    {
        return options_.contains(name);
    }

    [[nodiscard]] std::vector<std::string> all(std::string_view name) const
    {
        const auto it = options_.find(name);
        return it == options_.end() ? std::vector<std::string>{} : it->second;
    }

    [[nodiscard]] std::uint64_t number(std::string_view name, std::uint64_t default_value) const
    {
        const auto value = optional(name);
        return value ? parse_unsigned(*value) : default_value;
    }

    [[nodiscard]] std::uint32_t number32(std::string_view name, std::uint32_t default_value) const
    {
        const auto value = number(name, default_value);
        if (value > UINT32_MAX) {
            throw std::invalid_argument("option out of range: " + std::string(name));
        }
        return static_cast<std::uint32_t>(value);
    }

private:
    std::map<std::string_view, std::vector<std::string>> options_;
};

class InjectedFailure : public std::runtime_error {
public:
    explicit InjectedFailure(const std::string& text) : std::runtime_error(text)
    {
    }
};

std::vector<std::string> split_groups(std::string_view spec)
{
    std::vector<std::string> groups;
    if (spec == "-") {
        return groups;
    }
    for (;;) {
        const auto comma = spec.find(',');
        const auto name = spec.substr(0, comma);
        if (!valid_name(name)) {
            throw std::invalid_argument("invalid group field: " + std::string(name));
        }
        groups.emplace_back(name);
        if (comma == std::string_view::npos) {
            return groups;
        }
        spec.remove_prefix(comma + 1);
    }
}

void print_frame(const FrameSummary& stats, std::ostream& out, std::string_view format = "v1")
{
    out << "format=" << format << " records=" << stats.records << " digest=" << hex_digest(stats.digest)
        << " bytes=" << stats.bytes;
}

// Collects alias lists supplied as comma-separated values and/or repeated
// options under the supported projection spellings, preserving the order in
// which the options appear on the command line (the requested output order).
std::vector<std::string> requested_columns(Arguments args)
{
    static constexpr std::array<std::string_view, 7> options{
        "--columns", "--aliases", "--alias", "--cols", "--project", "--projection", "--agg"};
    std::vector<std::string> columns;
    while (!args.empty()) {
        const auto name = args.front();
        const bool is_alias_option = std::ranges::find(options, name) != options.end();
        if (is_alias_option && args.size() >= 2) {
            std::string_view spec = args[1];
            for (;;) {
                const auto comma = spec.find(',');
                const auto alias = spec.substr(0, comma);
                if (!alias.empty()) {
                    columns.emplace_back(alias);
                }
                if (comma == std::string_view::npos) {
                    break;
                }
                spec.remove_prefix(comma + 1);
            }
            args = args.subspan(2);
        } else {
            args = args.subspan(1);
        }
    }
    return columns;
}

void print_alias_list(const std::vector<std::string>& aliases, std::ostream& out)
{
    for (std::size_t index = 0; index < aliases.size(); ++index) {
        if (index != 0) {
            out << ',';
        }
        out << aliases[index];
    }
}

FaultHook parse_fault(const Options& options, std::ostream& errors)
{
    const auto choice = options.optional("--fault");
    if (!choice) {
        return {};
    }
    const auto first = choice->find(':');
    const auto second = choice->find(':', first == std::string_view::npos ? first : first + 1);
    if (first == std::string_view::npos || second == std::string_view::npos) {
        throw std::invalid_argument("fault format is event:occurrence:error|exit");
    }
    const auto event = parse_event(choice->substr(0, first));
    const auto occurrence = parse_unsigned(choice->substr(first + 1, second - first - 1));
    const auto action = choice->substr(second + 1);
    if (occurrence == 0 || (action != "error" && action != "exit")) {
        throw std::invalid_argument("invalid fault occurrence or action");
    }
    return [event, occurrence, abrupt = action == "exit", &errors](const FaultContext& context) {
        if (context.event != event || context.occurrence != occurrence) {
            return;
        }
        const auto message = std::string(event_name(event)) + " occurrence=" +
            std::to_string(occurrence) + " artifact=" + std::string(context.artifact);
        if (abrupt) {
            errors << "injected abrupt exit: " << message << '\n' << std::flush;
            std::_Exit(86);
        }
        throw InjectedFailure(message);
    };
}

void pack(Arguments args, std::ostream& output)
{
    const Options opts(args, {"--input", "--output", "--batch-rows"}, {});
    const auto in = opts.require("--input");
    const auto dest = fs::path(opts.require("--output"));
    const auto rows = checked_size(opts.number("--batch-rows", 1024));
    std::ifstream file;
    std::istream* input = &std::cin;
    if (in != "-") {
        file.open(fs::path(in), std::ios::binary);
        if (!file) {
            throw std::runtime_error("cannot open text input: " + std::string(in));
        }
        input = &file;
    }
    const auto result = pack_tsv(*input, dest, rows);
    print_frame(result.frame, output);
    output << " batches=" << result.batches << " rows=" << result.rows << '\n';
}

void unpack(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--input"}, {});
    const auto stats = unpack_tsv(fs::path(opts.require("--input")), output);
    print_frame(stats.frame, errors);
    errors << " batches=" << stats.batches << " rows=" << stats.rows << '\n';
}

void run(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--input", "--work", "--group", "--budget", "--partitions",
                             "--fan-in", "--vector-rows", "--fault"}, {"--agg"});
    const auto input = fs::path(opts.require("--input"));
    const auto workspace = fs::path(opts.require("--work"));
    const auto groups = split_groups(opts.require("--group"));
    const auto expressions = opts.all("--agg");
    const BatchReader reader(input);
    auto plan = Plan::bind(reader.schema(), groups, expressions);
    Settings settings;
    settings.budget = opts.number("--budget", settings.budget);
    settings.partitions = opts.number32("--partitions", settings.partitions);
    settings.fan_in = opts.number32("--fan-in", settings.fan_in);
    settings.vector_rows = opts.number32("--vector-rows", settings.vector_rows);
    const auto catalogue = start({workspace, input, std::move(plan), settings}, parse_fault(opts, errors));
    print_status(catalogue, output);
}

void resume_command(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--work", "--fault"}, {});
    const auto catalogue = resume(fs::path(opts.require("--work")), parse_fault(opts, errors));
    print_status(catalogue, output);
}

void export_command(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--work", "--input", "--limit"},
                       {"--from-cell", "--columns", "--aliases", "--alias", "--cols",
                        "--project", "--projection"});
    if (opts.has("--work") == opts.has("--input")) {
        throw std::invalid_argument("use exactly one of --work or --input");
    }
    ResultRange range;
    if (opts.has("--from-cell")) {
        range.at_least = opts.all("--from-cell");
    }
    range.limit = opts.number("--limit", range.limit);
    const auto columns = requested_columns(args);
    ExportStats stats;
    if (opts.has("--work")) {
        const auto workspace = fs::path(opts.require("--work"));
        if (columns.empty()) {
            stats = export_workspace(workspace, output, range);
        } else {
            stats = export_workspace_columns(workspace, output, columns, range);
        }
    } else {
        const auto input = fs::path(opts.require("--input"));
        const auto magic = result_file_magic(input);
        if (magic != projected_result_magic && magic != result_magic) {
            throw std::runtime_error("unexpected result magic: " + magic);
        }
        if (columns.empty()) {
            stats = export_result(input, output, range, nullptr, magic);
        } else {
            stats = export_result_columns(input, output, range, columns, magic);
        }
    }
    print_frame(stats.frame, errors, stats.format);
    errors << " scanned=" << stats.scanned << " emitted=" << stats.emitted << '\n';
}

void convert_command(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--work", "--input", "--output", "--fault"},
                       {"--columns", "--aliases", "--alias", "--cols", "--project",
                        "--projection", "--agg"});
    if (opts.has("--work") == opts.has("--input")) {
        throw std::invalid_argument("use exactly one of --work or --input");
    }
    auto columns = requested_columns(args);
    if (columns.empty()) {
        throw std::invalid_argument("conversion requires --columns alias1,alias2");
    }
    const auto hook = parse_fault(opts, errors);
    if (opts.has("--work")) {
        const auto report = convert_projection(fs::path(opts.require("--work")),
                                              std::move(columns), hook);
        output << "converted format=" << projected_result_magic << " file=" << report.file
               << " aliases=";
        print_alias_list(report.aliases, output);
        output << " records=" << report.frame.records << " digest=" << hex_digest(report.frame.digest)
               << " bytes=" << report.frame.bytes << " revision=" << report.revision
               << " reused=" << (report.reused ? 1 : 0) << '\n';
        print_frame(report.frame, errors, projected_result_magic);
        errors << '\n';
    } else {
        if (!opts.has("--output")) {
            throw std::invalid_argument("direct conversion requires --output FILE");
        }
        const auto input = fs::path(opts.require("--input"));
        const auto destination = fs::path(opts.require("--output"));
        const auto stats = convert_result_file(input, destination, columns);
        output << "converted format=" << projected_result_magic << " output=" << opts.require("--output")
               << " aliases=";
        print_alias_list(columns, output);
        output << " records=" << stats.frame.records << " digest=" << hex_digest(stats.frame.digest)
               << " bytes=" << stats.frame.bytes << '\n';
        print_frame(stats.frame, errors, projected_result_magic);
        errors << " scanned=" << stats.scanned << " emitted=" << stats.emitted << '\n';
    }
}

void read_run(Arguments args, std::ostream& output, std::ostream& errors)
{
    const Options opts(args, {"--input"}, {});
    const auto info = export_run(fs::path(opts.require("--input")), output);
    print_frame(info.frames, errors);
    errors << " partition=";
    if (info.domain.partition == no_partition) {
        errors << "global";
    } else {
        errors << info.domain.partition;
    }
    errors << " partitions=" << info.domain.partitions << " rows=" << info.rows
        << " largest_record=" << info.largest_record << '\n';
}

void inspect(Arguments args, std::ostream& output)
{
    const Options opts(args, {"--work"}, {});
    const auto catalogue = read_catalogue(fs::path(opts.require("--work")));
    print_status(catalogue, output);
    for (const auto& run : catalogue.runs) {
        output << "registered_run=" << run.file << " partition=" << run.info.domain.partition
            << " groups=" << run.info.frames.records << " rows=" << run.info.rows
            << " digest=" << hex_digest(run.info.frames.digest) << '\n';
    }
}

void verify(Arguments args, std::ostream& output)
{
    const Options opts(args, {"--work"}, {});
    const auto detail = audit(fs::path(opts.require("--work")));
    output << "phase=" << phase_name(detail.phase) << " revision=" << detail.revision
        << " input_rows=" << detail.input_rows << " input_batches=" << detail.input_batches
        << " registered_runs=" << detail.registered_runs << " registered_rows=" << detail.registered_rows
        << " registered_bytes=" << detail.registered_bytes << " result_groups=" << detail.result_groups
        << " projections=" << detail.projections << '\n';
    for (const auto& projection : detail.projection_details) {
        output << "registered_projection=" << projection.file << " format="
               << projected_result_magic << " aliases=";
        print_alias_list(projection.aliases, output);
        output << " projection_groups=" << projection.groups
               << " projection_digest=" << hex_digest(projection.frame.digest) << '\n';
    }
    for (const auto& name : detail.unregistered) {
        output << "unregistered=" << name << '\n';
    }
}

void print_help(std::ostream& out)
{
    out << "FoldQuarry 1.0.0 — vectorized hash aggregation and external reduction\n\n"
        "  fq pack --input FILE|- --output FILE [--batch-rows N]\n"
        "  fq unpack --input FILE\n"
        "  fq run --input FILE --work DIR --group FIELD[,FIELD]|- --agg ALIAS=OP[:FIELD] ...\n"
        "         [--budget BYTES] [--partitions N] [--fan-in N] [--vector-rows N]\n"
        "  fq resume --work DIR\n"
        "  fq inspect --work DIR\n"
        "  fq verify --work DIR\n"
        "  fq reconcile --work DIR [--max-rows N] [--max-projection-bytes N]\n"
        "  fq read-run --input FILE\n"
        "  fq export (--work DIR|--input FILE) [--columns ALIAS[,ALIAS] ...] [--from-cell TOKEN ...] [--limit N]\n"
        "  fq convert (--work DIR|--input FILE) --columns ALIAS[,ALIAS] ... [--output FILE]\n"
        "         [--fault EVENT:N:error|exit]  (alias: fq project|projection)\n\n"
        "Operations: count (all rows), count:FIELD, sum:FIELD, avg:FIELD.\n"
        "convert writes a FQFINAL2 column projection in the requested alias order;\n"
        "with --work it registers a new result generation in the manifest, visible\n"
        "to a fresh inspect/export after the commit. run/resume/convert accept\n"
        "--fault EVENT:N:error|exit for local deterministic checks.\n"
        "Conversion fault events: after-projection-write, after-projection-commit.\n";
}

void reconcile_command(Arguments args, std::ostream& output)
{
    const Options opts(args, {"--work", "--max-rows", "--max-projection-bytes"}, {});
    ReconcileLimits limits;
    limits.rows = opts.number("--max-rows", limits.rows);
    limits.projected_bytes = opts.number("--max-projection-bytes", limits.projected_bytes);
    const auto report = reconcile(fs::path(opts.require("--work")), limits);
    output << "rows=" << report.rows << " batches=" << report.batches
        << " groups=" << report.groups << " projection_bytes=" << report.projected_bytes << ' ';
    print_frame(report.result, output);
    output << '\n';
}
}

int command(Arguments argv, std::ostream& output, std::ostream& errors)
{
    try {
        if (argv.empty() || (argv.size() == 1 && (argv.front() == "--help" || argv.front() == "help"))) {
            print_help(output);
            return 0;
        }
        const auto action = argv.front();
        const auto args = argv.subspan(1);
        if (action == "pack") {
            pack(args, output);
        } else if (action == "unpack") {
            unpack(args, output, errors);
        } else if (action == "run") {
            run(args, output, errors);
        } else if (action == "resume") {
            resume_command(args, output, errors);
        } else if (action == "export") {
            export_command(args, output, errors);
        } else if (action == "convert" || action == "project" || action == "projection") {
            convert_command(args, output, errors);
        } else if (action == "read-run") {
            read_run(args, output, errors);
        } else if (action == "inspect") {
            inspect(args, output);
        } else if (action == "verify") {
            verify(args, output);
        } else if (action == "reconcile") {
            reconcile_command(args, output);
        } else {
            throw std::invalid_argument("unknown command: " + std::string(action));
        }
        if (!output) {
            throw std::runtime_error("failed to write command output");
        }
        return 0;
    } catch (const InjectedFailure& exception) {
        errors << "injected error: " << exception.what() << '\n';
        return 85;
    } catch (const std::exception& exception) {
        errors << "fq: " << exception.what() << '\n';
        return 1;
    }
}
}
