#include "aggregate/table.hpp"
#include "column/archive.hpp"
#include "column/text.hpp"
#include "keys/project.hpp"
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

struct HotFixture {
    Schema schema;
    Plan plan;
    std::vector<std::array<Cell, 3>> rows;
    std::vector<std::string> key_bytes;
    std::string expected_tsv;
    std::uint64_t expected_probes = 0;
    std::uint64_t row_count = 0;

    HotFixture(Schema schema_value, Plan plan_value)
        : schema(std::move(schema_value)), plan(std::move(plan_value))
    {
    }
};

std::string hot_format_tsv(const Plan& plan, std::span<const PartialRow> rows)
{
    std::ostringstream out;
    bool first = true;
    for (const auto field : plan.keys().fields()) {
        if (!first) {
            out << '\t';
        }
        first = false;
        out << plan.schema().at(field).name;
    }
    for (const auto& output : plan.outputs()) {
        out << '\t' << output.name;
    }
    out << '\n';
    for (const auto& row : rows) {
        for (const auto& cell : plan.keys().decode(row.key)) {
            out << cell_text(cell) << '\t';
        }
        const auto values = finalize(plan, row.partial);
        for (std::size_t index = 0; index < values.size(); ++index) {
            if (index != 0) {
                out << '\t';
            }
            out << value_text(values[index]);
        }
        out << '\n';
    }
    return out.str();
}

// Deterministic skew workload: a dominant repeated hot composite key, sparse
// brand-new keys interleaved with it, NULL key cells, and sums wide enough to
// exceed int64. The oracle is an independent ordered map over encoded keys.
HotFixture make_hot_fixture(std::size_t count)
{
    Schema schema({{"k", Type::text}, {"bucket", Type::integer}, {"v", Type::integer}});
    const std::array groups{std::string("k"), std::string("bucket")};
    const std::array expressions{std::string("rows=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    Plan plan = Plan::bind(schema, groups, expressions);
    HotFixture fixture(std::move(schema), std::move(plan));
    const KeyLayout& layout = fixture.plan.keys();

    struct Reference {
        std::uint64_t rows = 0;
        std::uint64_t valid = 0;
        Wide sum = 0;
    };
    std::map<std::string, Reference> oracle;
    std::optional<std::string> previous_key;

    fixture.rows.reserve(count);
    fixture.key_bytes.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        Cell key = std::string("hot");
        Cell bucket = std::int64_t(7);
        if (i % 23 == 0) {
            // Sparse, distinct new key every occurrence: must pay the full
            // lookup and the real capacity/budget admission check.
            key = std::string("new-") + std::to_string(i);
            bucket = std::int64_t(static_cast<int>(i % 5) - 2);
        } else if (i % 29 == 0) {
            key = std::monostate{};
            bucket = std::int64_t(1);
        } else if (i % 31 == 0) {
            key = std::string("null-bucket");
            bucket = std::monostate{};
        } else if (i % 47 == 0) {
            key = std::string("wide-") + std::string(512, 'z') + std::to_string(i % 5);
            bucket = std::int64_t(9);
        } else if (i % 7 == 0) {
            key = std::string("cold-") + std::to_string(i % 13);
            bucket = std::int64_t(static_cast<int>(i % 3));
        }
        Cell value;
        if (i % 11 == 0) {
            value = std::monostate{};
        } else if (i % 3 == 0) {
            value = hi;
        } else if (i % 5 == 0) {
            value = lo;
        } else {
            value = std::int64_t(static_cast<int>(i % 97) - 48);
        }
        const std::array<Cell, 3> row{key, bucket, value};
        fixture.rows.push_back(row);

        const Key encoded = layout.encode(std::array<Cell, 2>{key, bucket});
        fixture.key_bytes.push_back(encoded.bytes);

        Reference& reference = oracle[encoded.bytes];
        ++reference.rows;
        if (const auto* integer = std::get_if<std::int64_t>(&value)) {
            ++reference.valid;
            reference.sum += static_cast<Wide>(*integer);
        }

        // The one-entry hot cache probes exactly on each adjacent key run.
        if (!previous_key || *previous_key != encoded.bytes) {
            ++fixture.expected_probes;
            previous_key = encoded.bytes;
        }
    }
    fixture.row_count = count;
    bool has_wide_sum = false;
    bool has_null_only_group = false;
    for (const auto& entry : oracle) {
        const Reference& reference = entry.second;
        if (reference.sum > static_cast<Wide>(std::numeric_limits<std::int64_t>::max()) ||
            reference.sum < static_cast<Wide>(std::numeric_limits<std::int64_t>::min())) {
            has_wide_sum = true;
        }
        if (reference.rows > 0 && reference.valid == 0) {
            has_null_only_group = true;
        }
    }
    require(has_wide_sum, "fixture must contain a wide 128-bit sum");
    require(has_null_only_group, "fixture must contain a NULL-only measure group");

    std::vector<PartialRow> oracle_rows;
    oracle_rows.reserve(oracle.size());
    for (auto& [bytes, reference] : oracle) {
        Partial partial(fixture.plan);
        partial.rows = reference.rows;
        partial.measures.front() = Measure{reference.valid, reference.sum};
        oracle_rows.push_back(PartialRow{Key{bytes}, std::move(partial)});
    }
    fixture.expected_tsv = hot_format_tsv(fixture.plan, oracle_rows);
    return fixture;
}

void hotkey_suite()
{
    const HotFixture fixture = make_hot_fixture(360);

    // 1) Direct table: exact probe count against the adjacent-run model and
    //    exact NULL/wide aggregation against the independent oracle.
    Batch batch(fixture.schema);
    for (const auto& row : fixture.rows) {
        batch.append(row);
    }
    const BatchMeasures measures(fixture.plan, batch);
    auto keys = KeyProjection(fixture.plan.keys(), batch).encode(0, batch.size());
    require(keys.size() == fixture.key_bytes.size(), "hot fixture projection row count");
    for (std::size_t i = 0; i < keys.size(); ++i) {
        require(keys[i].bytes == fixture.key_bytes[i], "projection matches oracle encoding");
    }

    GroupTable table(fixture.plan, 256ULL << 20);
    for (std::size_t i = 0; i < keys.size(); ++i) {
        require(table.add(keys[i], measures, i) == Admission::added, "generous-budget admission");
    }
    const TableUsage usage = table.usage();
    require(usage.probes == fixture.expected_probes,
        ("hot probes=" + std::to_string(usage.probes) + " expected=" +
         std::to_string(fixture.expected_probes)).c_str());
    require(usage.hot_hits == fixture.row_count - fixture.expected_probes, "hot hit accounting");
    require(usage.probes + usage.hot_hits == fixture.row_count, "every add is probe or hot hit");
    require(usage.oversize == 0, "no oversize under generous budget");
    require(usage.probes < fixture.row_count, "hot cache removes every adjacent repeat probe");
    require(usage.hot_hits > fixture.row_count / 3, "hot majority yields many cache hits");
    const std::vector<PartialRow> rows = table.drain_sorted();
    require(table.empty(), "drain empties the table");
    require(hot_format_tsv(fixture.plan, rows) == fixture.expected_tsv,
        "exact NULL and wide-sum aggregation through hot fast path");

    // 2) Table cleared mid-batch, then the same batch continues on the same
    //    GroupTable instance: the hot cache must be invalidated and group state
    //    must not carry from the drained table generation.
    {
        const Schema schema({{"k", Type::text}, {"v", Type::integer}});
        const std::array groups{std::string("k")};
        const std::array expressions{std::string("n=count"), std::string("valid=count:v"),
            std::string("s=sum:v")};
        const Plan plan = Plan::bind(schema, groups, expressions);
        Batch small(schema);
        const std::array sequence{
            std::string("h"), std::string("h"), std::string("h"),
            std::string("h"), std::string("h"), std::string("n"),
            std::string("h"), std::string("h"), std::string("n"), std::string("n")};
        for (const auto& key : sequence) {
            small.append(std::array<Cell, 2>{Cell{key}, std::int64_t(1)});
        }
        const BatchMeasures small_measures(plan, small);
        auto small_keys = KeyProjection(plan.keys(), small).encode(0, small.size());
        const Key h_key = plan.keys().encode(std::array<Cell, 1>{std::string("h")});
        const Key n_key = plan.keys().encode(std::array<Cell, 1>{std::string("n")});
        GroupTable cleared(plan, 1ULL << 20);

        for (std::size_t i = 0; i < 3; ++i) {
            require(cleared.add(small_keys[i], small_measures, i) == Admission::added,
                "pre-clear hot rows");
        }
        std::vector<PartialRow> first = cleared.drain_sorted();
        require(first.size() == 1 && first[0].key.bytes == h_key.bytes,
            "first generation holds only the hot group");
        require(first[0].partial.rows == 3 && first[0].partial.measures[0].count == 3 &&
            wide_text(first[0].partial.measures[0].sum) == "3", "pre-clear hot aggregate");
        const TableUsage before_clear = cleared.usage();
        require(before_clear.probes == 1 && before_clear.hot_hits == 2, "pre-clear probe counts");

        const std::array post{std::size_t{3}, std::size_t{4}, std::size_t{5}, std::size_t{6},
            std::size_t{7}, std::size_t{8}, std::size_t{9}};
        for (const auto index : post) {
            require(cleared.add(small_keys[index], small_measures, index) != Admission::full,
                "post-clear admission");
        }
        const TableUsage after_continue = cleared.usage();
        // Row 3 is the first hot row after the clear: the reset cache forces a
        // real probe; the rest follow the adjacent-run model.
        require(after_continue.probes == 5 && after_continue.hot_hits == 5,
            "clear invalidates hot cache and keeps cumulative accounting");
        require(after_continue.probes + after_continue.hot_hits == sequence.size(),
            "clear-continue add accounting");

        std::vector<PartialRow> second = cleared.drain_sorted();
        require(second.size() == 2, "post-clear generation has hot and new groups");
        require(second[0].key.bytes == h_key.bytes && second[0].partial.rows == 4 &&
            second[0].partial.measures[0].count == 4 &&
            wide_text(second[0].partial.measures[0].sum) == "4", "post-clear hot restarts clean");
        require(second[1].key.bytes == n_key.bytes && second[1].partial.rows == 3 &&
            second[1].partial.measures[0].count == 3 &&
            wide_text(second[1].partial.measures[0].sum) == "3", "sparse new group intact");

        Partial hot_total(plan);
        merge_partial(hot_total, first[0].partial, plan);
        merge_partial(hot_total, second[0].partial, plan);
        require(hot_total.rows == 7 && hot_total.measures[0].count == 7 &&
            wide_text(hot_total.measures[0].sum) == "7", "hot group merges across the clear");
        Partial new_total(plan);
        merge_partial(new_total, second[1].partial, plan);
        require(new_total.rows == 3 && wide_text(new_total.measures[0].sum) == "3",
            "new group total exact after clear");
    }

    // 3) Tiny budget with repeated real spills inside one run: every Full drains
    //    the table and retries the row on the fresh table, exactly like ingest.
    //    Merging all spilled generations must reproduce the oracle exactly and
    //    the probe/hit accounting must stay consistent.
    {
        GroupTable spill_table(fixture.plan, 4096);
        auto spill_keys = KeyProjection(fixture.plan.keys(), batch).encode(0, batch.size());
        std::map<std::string, Partial> merged;
        std::uint64_t calls = 0;
        std::uint64_t spills = 0;
        for (std::size_t i = 0; i < spill_keys.size(); ++i) {
            ++calls;
            Admission admission = spill_table.add(spill_keys[i], measures, i);
            if (admission == Admission::full) {
                std::vector<PartialRow> drained = spill_table.drain_sorted();
                for (auto& row : drained) {
                    auto slot = merged.try_emplace(row.key.bytes, Partial(fixture.plan));
                    merge_partial(slot.first->second, row.partial, fixture.plan);
                }
                ++spills;
                admission = spill_table.add(spill_keys[i], measures, i);
                ++calls;
                require(admission != Admission::full, "retried row admitted on empty table");
            }
        }
        for (auto& row : spill_table.drain_sorted()) {
            auto slot = merged.try_emplace(row.key.bytes, Partial(fixture.plan));
            merge_partial(slot.first->second, row.partial, fixture.plan);
        }
        const TableUsage spill_usage = spill_table.usage();
        require(spills > 0, "tiny budget must force real capacity-driven spills");
        require(spill_usage.probes + spill_usage.hot_hits == calls, "spill drive probe accounting");
        require(spill_usage.hot_hits > 0 && spill_usage.probes < calls,
            "hot cache still removes probes while spilling");
        std::vector<PartialRow> merged_rows;
        merged_rows.reserve(merged.size());
        for (auto& [bytes, partial] : merged) {
            merged_rows.push_back(PartialRow{Key{bytes}, std::move(partial)});
        }
        require(hot_format_tsv(fixture.plan, merged_rows) == fixture.expected_tsv,
            "repeated clear-and-continue keeps exact NULL/wide aggregation");
    }

    // 4) End to end on disk: generous budget (in-memory path) pins the exact
    //    probe count; tiny budget exercises repeated clears; an injected fault
    //    at the first in-batch ingest commit followed by resume must publish the
    //    identical oracle result and digest, with no state from the old table.
    {
        TempDir temp;
        const fs::path data = temp.path / "hot.fqbatch";
        {
            BatchWriter writer(data, fixture.schema);
            constexpr std::size_t chunk_rows = 13;
            for (std::size_t begin = 0; begin < fixture.rows.size(); begin += chunk_rows) {
                Batch chunk(fixture.schema);
                const std::size_t end = std::min(fixture.rows.size(), begin + chunk_rows);
                for (std::size_t i = begin; i < end; ++i) {
                    chunk.append(fixture.rows[i]);
                }
                writer.append(chunk);
            }
            static_cast<void>(writer.finish());
        }

        const Settings memory_settings{1 << 20, 4, 2, 64};
        const Catalogue memory = start({temp.path / "memory", data, fixture.plan, memory_settings});
        require(memory.runs.empty() && memory.final.has_value(), "generous budget uses memory path");
        std::ostringstream memory_output;
        static_cast<void>(export_workspace(temp.path / "memory", memory_output));
        require(memory_output.str() == fixture.expected_tsv, "on-disk memory matches oracle TSV");
        require(memory.metrics.table_probes == fixture.expected_probes,
            ("end-to-end table_probes=" + std::to_string(memory.metrics.table_probes) +
             " expected=" + std::to_string(fixture.expected_probes)).c_str());

        const Settings external_settings{4096, 4, 2, 8};
        const Catalogue external =
            start({temp.path / "external", data, fixture.plan, external_settings});
        std::ostringstream external_output;
        static_cast<void>(export_workspace(temp.path / "external", external_output));
        require(external_output.str() == fixture.expected_tsv,
            "on-disk external repeated-clear matches oracle TSV");
        require(external.final->digest == memory.final->digest,
            "result digest is independent of table budget");
        require(external.metrics.flushes > 1, "external run performs multiple ingest flushes");

        const fs::path fault_workspace = temp.path / "fault";
        bool interrupted = false;
        try {
            static_cast<void>(start({fault_workspace, data, fixture.plan, external_settings},
                [](const FaultContext& context) {
                    if (context.event == Event::after_ingest_commit &&
                        context.occurrence == 1) {
                        throw std::runtime_error("hotkey in-batch checkpoint fault");
                    }
                }));
        } catch (const std::runtime_error& error) {
            interrupted = std::string_view(error.what()) == "hotkey in-batch checkpoint fault";
        }
        require(interrupted, "in-batch checkpoint fault propagated");
        const Catalogue committed = read_catalogue(fault_workspace);
        require(committed.phase == Phase::ingest && committed.ingest_point.has_value(),
            "in-batch ingest checkpoint is committed");
        require(committed.ingest_point->rows_in_batch < 13,
            "checkpoint frontier lies inside the packed batch");
        require(!committed.runs.empty(), "checkpoint commits source runs with the frontier");

        const Catalogue resumed = resume(fault_workspace);
        require(resumed.phase == Phase::complete && resumed.final.has_value(),
            "resume from in-batch checkpoint completes");
        std::ostringstream fault_output;
        static_cast<void>(export_workspace(fault_workspace, fault_output));
        require(fault_output.str() == fixture.expected_tsv,
            "resume after in-batch checkpoint matches oracle TSV");
        require(resumed.final->digest == memory.final->digest,
            "resumed result digest matches the uninterrupted run");
        // The checkpoint is committed at a drain boundary: the fresh table in the
        // resumed process reproduces the same suffix generations, so the total
        // probe count across the interrupted + resumed runs equals the count of
        // the uninterrupted tiny-budget run on the same data.
        require(resumed.metrics.table_probes == external.metrics.table_probes,
            "checkpoint recovery reproduces the exact probe count");
        const Catalogue resumed_again = resume(fault_workspace);
        require(resumed_again.final == resumed.final, "repeat resume keeps the published result");
        std::ostringstream again_output;
        static_cast<void>(export_workspace(fault_workspace, again_output));
        require(again_output.str() == fixture.expected_tsv, "repeat resume export stays exact");
    }
}
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"hotkey", hotkey_suite}};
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
