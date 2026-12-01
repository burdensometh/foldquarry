#include "aggregate/table.hpp"
#include "aggregate/rollup.hpp"
#include "column/archive.hpp"
#include "column/text.hpp"
#include "keys/project.hpp"
#include "result/reconcile.hpp"
#include "schedule/engine.hpp"

#include <algorithm>
#include <array>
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

Plan rollup_plan(const Schema& schema)
{
    const std::array groups{std::string("k"), std::string("bucket")};
    const std::array expressions{std::string("rows=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    return Plan::bind(schema, groups, expressions, true);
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

void rollup_lifecycle_suite()
{
    TempDir temp;
    const auto data = temp.path / "rollup.fqbatch";
    std::istringstream input("k:text\tbucket:int\tv:int\n"
        "a\t30\t9223372036854775807\n"
        "b\t-1\t\\N\n"
        "a\t30\t9223372036854775807\n"
        "\\N\t0\t\\N\n"
        "c\t4\t0\n"
        "a\t30\t\\N\n"
        "b\t-1\t3\n");
    static_cast<void>(pack_tsv(input, data, 3));
    const auto plan = rollup_plan(fixture_schema());

    const auto memory = start({temp.path / "memory", data, plan, {8192, 4, 2, 3}});
    const auto external = start({temp.path / "external", data, plan, {250, 4, 2, 3}});
    require(memory.final == external.final, "rollup memory and external results identical");
    require(memory.final->records == 9, "1 total + 4 k prefixes + 4 detail groups");

    const auto text = exported(temp.path / "external");
    std::istringstream in(text);
    std::string line;
    std::getline(in, line);
    require(line == "k\tbucket\t__level\trows\tvalid\ts\ta", "rollup TSV header carries level column");
    std::getline(in, line);
    require(line.starts_with("*\t*\t0\t7\t"), "grand total row marks omitted keys distinctly");
    require(text.find("\\N\t*\t1\t") != std::string::npos, "NULL first key differs from omitted second key");
    require(text.find("\\N\t0\t2\t") != std::string::npos, "detail NULL key preserved at full level");

    // Reconcile independently recomputes every hierarchy level from the sealed input.
    const auto report = reconcile(temp.path / "external");
    require(report.groups == memory.final->records, "reconcile covers all rollup rows");

    // Empty input returns only the level-zero grand total, on both execution paths.
    const auto empty_source = temp.path / "empty.fqbatch";
    std::istringstream header_only("k:text\tbucket:int\tv:int\n");
    static_cast<void>(pack_tsv(header_only, empty_source, 2));
    const auto empty_mem = temp.path / "empty-mem";
    const auto empty_ext = temp.path / "empty-ext";
    static_cast<void>(start({empty_mem, empty_source, plan, {1, 1, 2, 2}}));
    static_cast<void>(start({empty_ext, empty_source, plan, {1, 1, 2, 2}}));
    const std::string expected_empty = "k\tbucket\t__level\trows\tvalid\ts\ta\n*\t*\t0\t0\t0\t\\N\t\\N\n";
    require(exported(empty_mem) == expected_empty && exported(empty_ext) == expected_empty,
            "empty rollup relation returns only the grand total");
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

void rollup_suite()
{
    // Plan descriptor round trips the rollup flag; a default plan stays non-rollup.
    const auto schema = fixture_schema();
    const auto plain = fixture_plan(schema);
    const auto rolled = rollup_plan(schema);
    require(!plain.rollup() && rolled.rollup(), "rollup flag binding");
    require(Plan::decode(rolled.descriptor()).rollup(), "rollup flag survives descriptor");
    require(!Plan::decode(plain.descriptor()).rollup(), "plain descriptor decodes non-rollup");
    rejects([&] {
        const std::array expr{std::string("n=count")};
        static_cast<void>(Plan::bind(schema, {}, expr, true));
    }, "rollup requires at least one group field");

    // Build ordered full-width detail groups, then derive the hierarchy with the emitter.
    Batch batch(schema);
    const std::vector<std::array<Cell, 3>> rows{
        {std::monostate{}, std::int64_t(1), std::int64_t(2)},
        {std::string("a"), std::int64_t(0), std::int64_t(4)},
        {std::string("a"), std::int64_t(0), std::int64_t(8)},
        {std::string("a"), std::int64_t(9), std::int64_t(1)},
        {std::string("b"), std::int64_t(3), std::monostate{}}
    };
    for (const auto& row : rows) {
        batch.append(row);
    }
    const BatchMeasures measures(rolled, batch);
    const auto encoded = KeyProjection(rolled.keys(), batch).encode(0, batch.size());
    std::map<std::string, PartialRow> detail;
    for (std::size_t row = 0; row < encoded.size(); ++row) {
        auto [it, inserted] = detail.emplace(encoded[row].bytes, PartialRow{encoded[row], Partial(rolled)});
        measures.add(it->second.partial, row);
        static_cast<void>(inserted);
    }
    std::vector<PartialRow> ordered;
    for (auto& [bytes, group] : detail) {
        static_cast<void>(bytes);
        ordered.push_back(std::move(group));
    }

    struct Got {
        std::size_t level;
        std::vector<Cell> key;
        std::uint64_t rows;
        Wide sum;
    };
    std::vector<Got> got;
    RollupEmitter emitter(rolled);
    for (const auto& group : ordered) {
        emitter.add(group);
    }
    emitter.finish([&](std::size_t level, const PartialRow& row) {
        const auto values = finalize(rolled, row.partial);
        got.push_back({level, rolled.keys().decode_level(row.key, level),
                       row.partial.rows,
                       std::holds_alternative<Wide>(values[2]) ? std::get<Wide>(values[2]) : Wide{0}});
    });

    // Level order must be non-decreasing and keys canonical within each level.
    require(got.front().level == 0 && got.front().rows == 5, "grand total counts every detail row once");
    require(got.front().sum == 15, "grand total sum");
    std::size_t expected_rows = 1 /* total */ + 3 /* k prefixes: NULL,a,b */ + 4 /* detail */;
    require(got.size() == expected_rows, "hierarchy row count");
    for (std::size_t index = 1; index < got.size(); ++index) {
        require(got[index - 1].level <= got[index].level, "levels emitted coarse to fine");
    }
    // NULL detail cell survives at level 2 while omitted subtotal columns stay truncated.
    const auto null_detail = std::ranges::find_if(got, [](const Got& g) {
        return g.level == 2 && g.key[0] == Cell{};
    });
    require(null_detail != got.end() && std::holds_alternative<std::monostate>(null_detail->key[0]),
            "input NULL key is preserved and distinct from an omitted subtotal column");
    const auto subtotal = std::ranges::find_if(got, [](const Got& g) {
        return g.level == 1 && g.key.size() == 1 && std::holds_alternative<std::string>(g.key[0]) &&
               std::get<std::string>(g.key[0]) == "a";
    });
    require(subtotal != got.end() && subtotal->rows == 3 && subtotal->sum == 13,
            "prefix subtotal aggregates original detail rows only");

    // Empty detail set still yields exactly one level-zero grand total with zero partials.
    RollupEmitter empty(rolled);
    std::size_t empty_rows = 0;
    empty.finish([&](std::size_t level, const PartialRow&) {
        require(level == 0, "empty relation only publishes the grand total");
        ++empty_rows;
    });
    require(empty_rows == 1, "empty rollup has one grand total row");
}
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"rollup", rollup_suite}, {"rollup_lifecycle", rollup_lifecycle_suite}};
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
