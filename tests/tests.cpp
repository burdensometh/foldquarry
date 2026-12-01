#include "aggregate/table.hpp"
#include "column/archive.hpp"
#include "column/text.hpp"
#include "keys/project.hpp"
#include "schedule/engine.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace {
using namespace fq;

constexpr auto hi = std::numeric_limits<std::int64_t>::max();
constexpr auto lo = std::numeric_limits<std::int64_t>::min();

void require(bool condition, const char* message)
{
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template<class Function>
void rejects(Function function, std::string_view contains)
{
    bool rejected = false;
    try {
        function();
    } catch (const std::exception& error) {
        if (std::string_view(error.what()).find(contains) == std::string_view::npos) {
            throw;
        }
        rejected = true;
    }
    if (!rejected) {
        throw std::runtime_error("expected rejection containing: " + std::string(contains));
    }
}

// Run a query that aborts at the given after-merge-write occurrence via a
// returned injected error, leaving a durable but uncommitted interruption.
void reject_at_merge_write(const fs::path& workspace, const fs::path& data, const Plan& query,
                           const Settings& settings, std::uint64_t occurrence)
{
    rejects([&] {
        static_cast<void>(start({workspace, data, query, settings},
            [occurrence](const FaultContext& context) {
                if (context.event == Event::after_merge_write &&
                    context.occurrence == occurrence) {
                    throw std::runtime_error("injected merge interruption");
                }
            }));
    }, "injected merge interruption");
}

struct TempDir {
    fs::path path;
    TempDir()
    {
        auto name = (fs::temp_directory_path() / "fq-test-XXXXXX").string();
        if (::mkdtemp(name.data()) == nullptr) {
            throw std::runtime_error("mkdtemp failed");
        }
        path = name;
    }
    ~TempDir()
    {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }
};

Schema fixture_schema()
{
    return Schema({{"k", Type::text}, {"bucket", Type::integer}, {"v", Type::integer}});
}

Plan fixture_plan(const Schema& schema)
{
    const std::array groups{std::string("k"), std::string("bucket")};
    const std::array expressions{std::string("rows=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    return Plan::bind(schema, groups, expressions);
}

std::string exported(const fs::path& dir)
{
    std::ostringstream output;
    static_cast<void>(export_workspace(dir, output));
    return output.str();
}

void column_suite()
{
    TempDir temp;
    const auto binary = temp.path / "first.fqbatch";
    const std::string body = "k:text\tbucket:int\tv:int\n"
        "\t-9223372036854775808\t9223372036854775807\n"
        "\\N\t0\t\\N\n"
        "nul\\0tab\\tbackslash\\\\\t-1\t7\n";
    std::istringstream source(body);
    const auto pack = pack_tsv(source, binary, 2);
    require(pack.batches == 2 && pack.rows == 3, "batch counters");
    std::ostringstream decoded;
    require(unpack_tsv(binary, decoded).frame == pack.frame && decoded.str() == body, "text roundtrip");
    Batch batch(fixture_schema());
    const std::array<Cell, 3> wrong{std::string("x"), std::int64_t(3), std::string("y")};
    rejects([&] { batch.append(wrong); }, "wrong type");
    require(batch.size() == 0 && batch.column(1).size() == 0, "rollback row append");
    const auto empty = temp.path / "empty.fqbatch";
    BatchWriter writer(empty, batch.schema());
    writer.append(batch);
    writer.append(batch);
    require(writer.finish().records == 2, "two empty batches written");
    BatchReader reader(empty);
    require(reader.next()->size() == 0 && reader.next()->size() == 0 && !reader.next(), "empty batches");
    rejects([&] { static_cast<void>(unescape_text("oops\\z")); }, "unknown TSV escape");
    rejects([&] { static_cast<void>(parse_header("v:int\tv:text")); }, "duplicate field");
    std::istringstream malformed("col:int\nbad\n");
    rejects([&] { static_cast<void>(pack_tsv(malformed, binary, 3)); }, "TSV line 2");
    std::ostringstream still_valid;
    static_cast<void>(unpack_tsv(binary, still_valid));
    require(still_valid.str() == body, "failed pack must preserve existing destination");
}

void keys_suite()
{
    const auto schema = fixture_schema();
    const KeyLayout layout(schema, {0, 1});
    Batch batch(schema);
    const std::vector<std::array<Cell, 3>> rows{
        {std::monostate{}, std::monostate{}, lo},
        {std::string(""), hi, lo},
        {std::string("a"), lo, lo},
        {std::string("a"), std::int64_t(0), lo},
        {std::string("a\0", 2), lo, lo},
        {std::string("a\0Z", 3), lo, lo},
        {std::string("b"), lo, lo},
        {std::string(1, static_cast<char>(255)), lo, lo}
    };
    for (const auto& row : rows) {
        batch.append(row);
    }
    const auto keys = KeyProjection(layout, batch).encode(0, rows.size());
    require(std::is_sorted(keys.begin(), keys.end()), "keys sort as typed cells");
    for (std::size_t index = 0; index < keys.size(); ++index) {
        layout.validate(keys[index]);
        const auto cells = layout.decode(keys[index]);
        require(cells[0] == rows[index][0] && cells[1] == rows[index][1], "key roundtrip");
        require(layout.encode(cells) == keys[index], "same scalar/vector encoding");
        require(partition_of(keys[index], 13) < 13, "legal routing");
    }
    rejects([&] { layout.validate(Key{"bad"}); }, "invalid key");
    rejects([&] { layout.validate(Key{std::string(2, '\1')}); }, "truncated");
    rejects([&] { static_cast<void>(KeyLayout(schema, {1, 1})); }, "duplicate group");
}

void aggregate_suite()
{
    const auto schema = fixture_schema();
    const auto plan = fixture_plan(schema);
    require(plan.measures().size() == 1, "shared numeric measure");
    require(Plan::decode(plan.descriptor()).descriptor() == plan.descriptor(), "plan roundtrip");

    Batch batch(schema);
    for (const Cell& value : std::vector<Cell>{hi, hi, std::monostate{}, lo, std::int64_t(0)}) {
        batch.append(std::array<Cell, 3>{std::string("x"), std::int64_t(8), value});
    }
    const BatchMeasures values(plan, batch);
    Partial a(plan);
    Partial b(plan);
    for (std::size_t row = 0; row < batch.size(); ++row) {
        values.add(row < 2 ? a : b, row);
    }
    require(wide_text(a.measures[0].sum) == "18446744073709551614", "wide partial");
    merge_partial(a, b, plan);
    const auto result = finalize(plan, a);
    require(value_text(result[0]) == "5" && value_text(result[1]) == "4", "counts");
    require(value_text(result[2]) == "9223372036854775806", "sum");
    require(value_text(result[3]) == "4611686018427387903/2", "exact average");
    Partial bad(plan);
    bad.measures.front().count = 1;
    rejects([&] { merge_partial(a, bad, plan); }, "exceeds group row count");
    require(value_text(finalize(plan, Partial(plan))[2]) == "\\N", "empty sum");
    require(value_text(finalize(plan, Partial(plan))[3]) == "\\N", "empty avg");

    GroupTable table(plan, 1);
    auto keys = KeyProjection(plan.keys(), batch).encode(0, batch.size());
    require(table.add(keys[0], values, 0) == Admission::oversize, "one group progress");
    require(table.add(keys[1], values, 1) == Admission::added, "repeat needs no reservation");
    require(table.drain_sorted().front().partial.rows == 2 && table.empty(), "drain");
}

void spill_suite()
{
    TempDir temp;
    const auto schema = fixture_schema();
    const auto plan = fixture_plan(schema);
    const auto key = plan.keys().encode(std::array<Cell, 2>{std::string("abc"), std::int64_t(-1)});
    const auto path1 = temp.path / "left.fqspill";
    const auto path2 = temp.path / "right.fqspill";
    const auto domain = RunDomain{partition_of(key, 4), 4};
    RunWriter left(path1, plan, domain);
    RunWriter right(path2, plan, domain);
    Partial stats(plan);
    stats.rows = 2;
    stats.measures.front() = {2, 2 * static_cast<Wide>(hi)};
    left.append({key, stats});
    rejects([&] { left.append({key, stats}); }, "strictly increasing");
    right.append({key, stats});
    const std::array refs{RunRef{"left.fqspill", left.finish()}, RunRef{"right.fqspill", right.finish()}};
    std::vector<PartialRow> rows;
    const auto work = merge_runs(temp.path, plan, refs, [&](const PartialRow& row) { rows.push_back(row); });
    require(work.read_groups == 2 && work.combined_groups == 1 && work.written_groups == 1, "merge work");
    require(rows.size() == 1 && rows[0].partial.rows == 4 &&
        wide_text(rows[0].partial.measures.front().sum) == "36893488147419103228", "merge result");

    // Seal a normal v1 frame using a different partition header without a production RunWriter.
    const auto swapped = temp.path / "swapped.fqspill";
    Encoder header;
    header.u32((domain.partition + 1) % domain.partitions);
    header.u32(domain.partitions);
    header.u64(plan.keys().fingerprint());
    header.text(plan.descriptor());
    Encoder row;
    row.text(key.bytes);
    put_partial(row, stats);
    FrameWriter wrong_domain(swapped, run_magic, header.bytes());
    wrong_domain.append(row.bytes());
    static_cast<void>(wrong_domain.publish());
    rejects([&] {
        RunReader reader(swapped);
        static_cast<void>(reader.next());
    }, "wrong partition");

    fs::resize_file(path2, fs::file_size(path2) - 7);
    rejects([&] {
        static_cast<void>(merge_runs(temp.path, plan, refs, [](const PartialRow&) {}));
    }, "unexpected EOF");

    const auto wrong_result = temp.path / "wrong.fqresult";
    FrameWriter final(wrong_result, result_magic, plan.descriptor());
    Encoder values;
    values.text(key.bytes);
    values.u64(10);
    values.u64(1);
    values.u8(1);
    values.wide(3);
    values.u8(1);
    values.wide(4);
    values.u64(1);
    final.append(values.bytes());
    static_cast<void>(final.publish());
    rejects([&] {
        ResultReader reader(wrong_result);
        static_cast<void>(reader.next());
    }, "result average disagrees");
}

void same_merge_work(const MergeWork& left, const MergeWork& right)
{
    require(left.read_groups == right.read_groups &&
            left.written_groups == right.written_groups &&
            left.combined_groups == right.combined_groups &&
            left.input_bytes == right.input_bytes &&
            left.max_open_runs == right.max_open_runs, "merge work matches clean run");
}

// Multi-round external merge interrupted at different points must resume by
// reusing committed merge nodes and redoing only unfinished work, reproducing
// the exact clean-run result and metrics.
void merge_resume_suite()
{
    TempDir temp;
    const auto data = temp.path / "seed.fqbatch";
    std::istringstream input("k:text\tbucket:int\tv:int\n"
        "a\t30\t9223372036854775807\n"
        "b\t-1\t\\N\n"
        "a\t30\t9223372036854775807\n"
        "\\N\t0\t\\N\n"
        "c\t4\t0\n"
        "a\t30\t\\N\n"
        "b\t-1\t5\n"
        "c\t4\t-9\n"
        "a\t31\t2\n");
    static_cast<void>(pack_tsv(input, data, 2));
    const auto query = fixture_plan(fixture_schema());
    const Settings settings{220, 4, 2, 2};

    const auto clean = start({temp.path / "clean", data, query, settings});
    require(clean.metrics.merge_tasks >= 3 && clean.metrics.passes >= 2,
            "fixture forces several multi-round merge nodes");
    const auto clean_export = exported(temp.path / "clean");
    const auto clean_manifest = read_catalogue(temp.path / "clean");
    require(clean_manifest.merge_nodes.size() + 1 == clean.metrics.merge_tasks,
            "all spill merges are registered; terminal result merge is not");

    // A merge file fully written but never committed must not count as done.
    const auto uncommitted = temp.path / "uncommitted";
    reject_at_merge_write(uncommitted, data, query, settings, 1);
    {
        const auto cat = read_catalogue(uncommitted);
        require(cat.phase == Phase::reduce && cat.merge_nodes.empty(),
                "written but uncommitted merge node is not registered");
        require(resume(uncommitted).final == clean.final &&
                exported(uncommitted) == clean_export,
                "resume after first merge write reproduces clean result");
        require(resume(uncommitted).final == clean.final, "repeated resume stays identical");
    }

    // After several commits, resume reuses the committed nodes byte-for-byte and
    // rebuilds only work that had not been committed.
    const auto partial = temp.path / "partial-merge";
    reject_at_merge_write(partial, data, query, settings, 3);
    {
        const auto before = read_catalogue(partial);
        require(before.merge_nodes.size() == 2, "two merge nodes committed before the fault");
        std::map<std::string, FileIdentity> identities;
        for (const auto& node : before.merge_nodes) {
            identities.emplace(node.output.file, file_identity(partial / node.output.file));
        }
        const auto resumed = resume(partial);
        require(resumed.final == clean.final && exported(partial) == clean_export,
                "partial merge resume reproduces clean result");
        const auto after = read_catalogue(partial);
        require(after.metrics.merge_tasks == clean.metrics.merge_tasks &&
                after.metrics.passes == clean.metrics.passes &&
                after.metrics.rewrite_bytes == clean.metrics.rewrite_bytes,
                "resumed merge counters match a clean run");
        same_merge_work(after.metrics.merge, clean.metrics.merge);
        require(after.merge_nodes.size() == clean_manifest.merge_nodes.size(),
                "resume completes the full registered merge set");
        for (const auto& node : after.merge_nodes) {
            const auto found = identities.find(node.output.file);
            if (found != identities.end()) {
                require(file_identity(partial / node.output.file) == found->second,
                        "reused merge node keeps its original bytes");
            }
        }
        const auto evidence = audit(partial);
        require(evidence.registered_merge_nodes == after.merge_nodes.size() &&
                evidence.unregistered.empty(), "committed merge nodes verify with no stray files");
    }

    // A damaged committed node fails verification and is rebuilt, never silently
    // reused, while the final result still matches the clean run.
    const auto damaged = temp.path / "damaged-merge";
    reject_at_merge_write(damaged, data, query, settings, 3);
    {
        const auto before = read_catalogue(damaged);
        const auto victim = damaged / before.merge_nodes.front().output.file;
        const auto original = file_identity(victim);
        std::FILE* extra = std::fopen(victim.string().c_str(), "ab");
        require(extra != nullptr, "open merge node for tampering");
        static_cast<void>(std::fputc('X', extra));
        std::fclose(extra);
        require(file_identity(victim) != original, "tamper changed the node bytes");
        rejects([&] { static_cast<void>(audit(damaged)); }, "v1 trailer");
        require(resume(damaged).final == clean.final &&
                exported(damaged) == clean_export,
                "damaged node is rebuilt and the result stays correct");
        const auto fixed = read_catalogue(damaged);
        require(fixed.metrics.merge_tasks == clean.metrics.merge_tasks &&
                fixed.metrics.passes == clean.metrics.passes,
                "redo of a damaged node restores clean-run counters");
        same_merge_work(fixed.metrics.merge, clean.metrics.merge);
        static_cast<void>(audit(damaged));
    }

    // Two interruptions in one reduction can rebuild a node whose own parents
    // were rebuilt. Downstream nodes registered against the old parent identity
    // must be invalidated and redone rather than silently reused.
    const auto chained = temp.path / "chained-merge";
    reject_at_merge_write(chained, data, query, settings, 1);
    {
        // The first resume rebuilds the earliest node, then faults again before
        // the rest of the reduction is committed.
        rejects([&] {
            static_cast<void>(resume(chained, [](const FaultContext& context) {
                if (context.event == Event::after_merge_write &&
                    context.occurrence == 2) {
                    throw std::runtime_error("injected merge interruption");
                }
            }));
        }, "injected merge interruption");
        require(resume(chained).final == clean.final &&
                exported(chained) == clean_export,
                "chained rebuilds across two interruptions reproduce the result");
        const auto done = read_catalogue(chained);
        require(done.metrics.merge_tasks == clean.metrics.merge_tasks &&
                done.metrics.passes == clean.metrics.passes,
                "chained resume restores clean-run counters");
        same_merge_work(done.metrics.merge, clean.metrics.merge);
        static_cast<void>(audit(chained));
    }
}

void lifecycle_suite()
{
    TempDir temp;
    const auto data = temp.path / "seed.fqbatch";
    std::istringstream input("k:text\tbucket:int\tv:int\n"
        "a\t30\t9223372036854775807\n"
        "b\t-1\t\\N\n"
        "a\t30\t9223372036854775807\n"
        "\\N\t0\t\\N\n"
        "c\t4\t0\n"
        "a\t30\t\\N\n");
    static_cast<void>(pack_tsv(input, data, 3));
    const auto query = fixture_plan(fixture_schema());
    const auto high = start({temp.path / "high", data, query, {8192, 4, 2, 3}});
    require(high.metrics.flushes == 0 && high.final->records == 4, "in-memory path");
    const auto slow = temp.path / "slow";
    const auto low = start({slow, data, query, {250, 4, 2, 3}});
    require(low.metrics.flushes > 2 && low.metrics.passes > 1 && low.metrics.merge.max_open_runs <= 2,
            "actual external path");
    require(high.final == low.final && exported(temp.path / "high") == exported(slow), "identical results");
    const auto evidence = audit(slow);
    require(evidence.registered_rows == 6 && evidence.result_groups == 4, "external path audit");
    std::ostringstream ranged;
    const auto page = export_workspace(slow, ranged, {std::vector<std::string>{"b", "-1"}, 1});
    require(page.scanned == 4 && page.emitted == 1 &&
        ranged.str() == "k\tbucket\trows\tvalid\ts\ta\nb\t-1\t1\t0\t\\N\t\\N\n", "inclusive range");

    const auto partial = temp.path / "partial";
    rejects([&] {
        static_cast<void>(start({partial, data, query, {250, 4, 2, 1}},
            [](const FaultContext& context) {
                if (context.event == Event::after_source_record && context.occurrence == 2) {
                    throw std::runtime_error("cancelled source write");
                }
            }));
    }, "cancelled source write");
    const auto committed = read_catalogue(partial);
    require(committed.metrics.input_rows == 1 && committed.runs.size() == 1, "committed source prefix");
    const auto first_run = partial / committed.runs.front().file;
    const auto identity_before = file_identity(first_run);
    require(resume(partial).final == low.final && file_identity(first_run) == identity_before,
            "resume keeps published run bytes and exact result");

    const auto empty_source = temp.path / "empty.fqbatch";
    std::istringstream header_only("k:text\tbucket:int\tv:int\n");
    static_cast<void>(pack_tsv(header_only, empty_source, 2));
    const std::array global_expr{std::string("n=count"), std::string("s=sum:v")};
    const auto global_plan = Plan::bind(fixture_schema(), {}, global_expr);
    const auto empty_global = temp.path / "empty-global";
    const auto empty_keyed = temp.path / "empty-keyed";
    static_cast<void>(start({empty_global, empty_source, global_plan, {1, 1, 2, 2}}));
    static_cast<void>(start({empty_keyed, empty_source, query, {1, 1, 2, 2}}));
    require(exported(empty_global) == "n\ts\n0\t\\N\n" &&
            exported(empty_keyed) == "k\tbucket\trows\tvalid\ts\ta\n", "empty relation semantics");

    WorkspaceLock lock(slow);
    rejects([&] { static_cast<void>(resume(slow)); }, "acquire workspace lock");
}

std::string decimal(Wide value)
{
    if (value == 0) {
        return "0";
    }
    std::string digits;
    const bool negative = value < 0;
    if (negative) {
        value = -value;
    }
    while (value) {
        digits.insert(digits.begin(), static_cast<char>('0' + value % 10));
        value /= 10;
    }
    return negative ? "-" + digits : digits;
}

void oracle_suite()
{
    TempDir temp;
    const auto path = temp.path / "oracle.fqbatch";
    const Schema schema({{"category", Type::integer}, {"amount", Type::integer}});
    const std::array group_cols{std::string("category")};
    const std::array expressions{std::string("n=count"), std::string("non_null=count:amount"),
        std::string("s=sum:amount"), std::string("average=avg:amount")};
    const auto plan = Plan::bind(schema, group_cols, expressions);
    struct Reference {
        std::uint64_t rows = 0;
        std::uint64_t valid = 0;
        Wide sum = 0;
    };
    std::map<std::optional<std::int64_t>, Reference> sorted;
    BatchWriter writer(path, schema);
    for (int b = 0; b < 11; ++b) {
        Batch data(schema);
        for (int i = 0; i < 31; ++i) {
            const auto counter = 31 * b + i;
            const auto key = counter % 17 == 0 ? std::optional<std::int64_t>{} :
                std::optional<std::int64_t>{counter % 4 == 0 ? (counter * 7) % 49 - 15 : 3};
            const auto value = counter % 9 == 0 ? std::optional<std::int64_t>{} :
                std::optional<std::int64_t>{counter % 7 == 0 ? hi : counter - 70};
            auto& ref = sorted[key];
            ++ref.rows;
            if (value) {
                ++ref.valid;
                ref.sum += *value;
            }
            data.append(std::array<Cell, 2>{key ? Cell(*key) : Cell{}, value ? Cell(*value) : Cell{}});
        }
        writer.append(data);
        if (b == 3) {
            writer.append(Batch(schema));
        }
    }
    static_cast<void>(writer.finish());
    std::ostringstream expected;
    expected << "category\tn\tnon_null\ts\taverage\n";
    for (const auto& [key, row] : sorted) {
        expected << (key ? std::to_string(*key) : "\\N") << '\t' << row.rows << '\t' << row.valid << '\t';
        if (row.valid) {
            const auto modulus = row.sum % static_cast<Wide>(row.valid);
            const auto divisor = std::gcd(static_cast<std::uint64_t>(modulus < 0 ? -modulus : modulus),
                                          row.valid);
            expected << decimal(row.sum) << '\t' << decimal(row.sum / divisor) << '/' << row.valid / divisor;
        } else {
            expected << "\\N\t\\N";
        }
        expected << '\n';
    }
    constexpr std::array settings{
        Settings{262144, 1, 16, 15}, Settings{660, 7, 2, 31},
        Settings{900, 31, 3, 64}, Settings{230, 2, 4, 1}
    };
    for (std::size_t index = 0; index < settings.size(); ++index) {
        const auto workspace = temp.path / ("ref" + std::to_string(index));
        const auto result = start({workspace, path, plan, settings[index]});
        require(result.metrics.input_rows == 341 && result.metrics.input_batches == 12, "oracle input counters");
        require(expected.str() == exported(workspace), "independent ordered oracle");
    }
}
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite},
            {"merge_resume", merge_resume_suite}, {"oracle", oracle_suite}};
        if (argc != 2 || !suites.contains(argv[1])) {
            throw std::invalid_argument("select a test suite");
        }
        suites.at(argv[1])();
        std::cout << argv[1] << ": passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
