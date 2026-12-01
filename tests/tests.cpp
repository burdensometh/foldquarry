#include "aggregate/table.hpp"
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

void variance_suite()
{
    TempDir temp;
    // Direct checks of the exact 256-bit arithmetic underneath the aggregate.
    U256 squared = U256::square_signed(static_cast<Wide>(hi));
    require(squared.decimal() ==
            "85070591730234615847396907784232501249", "square of int64 maximum");
    squared = U256::square_signed(static_cast<Wide>(lo));
    require(squared.decimal() ==
            "85070591730234615865843651857942052864", "square of int64 minimum");
    // A 101-bit value whose 201-bit square spans all four limbs; the same
    // general path is used when squaring a 128-bit group sum.
    const auto wide_input = static_cast<Wide>((static_cast<UWide>(1) << 100) + 9);
    require(U256::square_signed(wide_input).decimal() ==
            "1606938044258990275541962092363980313326311123009733492998225",
            "four-limb signed square");
    require(gcd_u256(U256::square_signed(wide_input), 25) == 25,
            "256-bit gcd against a 64-bit value");

    const Schema schema({{"g", Type::text}, {"v", Type::integer}});
    const std::array group_cols{std::string("g")};
    const std::array expressions{std::string("present=count:v"), std::string("s=sum:v"),
        std::string("m=avg:v"), std::string("vp=varpop:v"), std::string("v2=variance:v")};
    const auto plan = Plan::bind(schema, group_cols, expressions);
    require(plan.measures().size() == 1, "variance shares the numeric measure slot");
    require(plan.outputs()[3].operation == Operation::variance &&
            plan.outputs()[4].operation == Operation::variance, "varpop and variance names");
    require(Plan::decode(plan.descriptor()).descriptor() == plan.descriptor(), "variance plan roundtrip");
    rejects([&] {
        const std::array bad{std::string("x=varpop:g")};
        static_cast<void>(Plan::bind(schema, group_cols, bad));
    }, "numeric aggregate needs int column");

    // Two partials with different non-NULL sample counts for the same group,
    // as produced by two spill components that saw different NULL patterns.
    Batch left(schema);
    left.append(std::array<Cell, 2>{std::string("k"), std::int64_t(5)});
    left.append(std::array<Cell, 2>{std::string("k"), std::monostate{}});
    left.append(std::array<Cell, 2>{std::string("k"), std::int64_t(7)});
    Batch right(schema);
    right.append(std::array<Cell, 2>{std::string("k"), std::monostate{}});
    right.append(std::array<Cell, 2>{std::string("k"), std::int64_t(3)});
    Batch whole(schema);
    for (const auto value : {std::int64_t(5), std::int64_t(7), std::int64_t(3)}) {
        whole.append(std::array<Cell, 2>{std::string("k"), value});
    }
    Partial merged(plan);
    Partial direct(plan);
    const BatchMeasures left_values(plan, left);
    const BatchMeasures right_values(plan, right);
    const BatchMeasures whole_values(plan, whole);
    for (std::size_t row = 0; row < left.size(); ++row) {
        left_values.add(merged, row);
    }
    for (std::size_t row = 0; row < right.size(); ++row) {
        right_values.add(merged, row);
    }
    for (std::size_t row = 0; row < whole.size(); ++row) {
        whole_values.add(direct, row);
    }
    const auto& k_measure = merged.measures.front();
    require(k_measure.count == 3 && k_measure.sum == 15, "merged count and sum");
    require(variance_fraction(k_measure) == variance_fraction(direct.measures.front()),
            "merge of unequal sample counts equals whole-group variance");
    const auto finalized = finalize(plan, merged);
    require(value_text(finalized[3]) == "8/3" && value_text(finalized[4]) == "8/3",
            "exact reduced variance fraction");
    require(value_text(finalized[3]) == value_text(finalize(plan, direct)[3]),
            "partition independence of the reduced fraction");

    // All-NULL group returns NULL; a single valid sample returns exactly zero.
    Partial empty_partial(plan);
    Partial solo_partial(plan);
    Batch empty_batch(schema);
    empty_batch.append(std::array<Cell, 2>{std::string("empty"), std::monostate{}});
    Batch solo_batch(schema);
    solo_batch.append(std::array<Cell, 2>{std::string("solo"), std::int64_t(11)});
    const BatchMeasures empty_values(plan, empty_batch);
    const BatchMeasures solo_values(plan, solo_batch);
    empty_values.add(empty_partial, 0);
    solo_values.add(solo_partial, 0);
    const auto empty_final = finalize(plan, empty_partial);
    const auto solo_final = finalize(plan, solo_partial);
    require(value_text(empty_final[3]) == "\\N", "all-NULL group variance is NULL");
    require(value_text(solo_final[3]) == "0/1", "single-sample variance is zero");

    // Spill codec roundtrip carries the 256-bit accumulator.
    const auto spill_path = temp.path / "variance.fqspill";
    const auto key = plan.keys().encode(std::array<Cell, 1>{std::string("k")});
    RunWriter writer(spill_path, plan, RunDomain{partition_of(key, 4), 4});
    writer.append({key, merged});
    const auto info = writer.finish();
    RunReader reader(spill_path, &plan, info);
    const auto reread = reader.next();
    require(reread && reread->partial == merged, "spill preserves squares");

    // Extremes: adjacent int64 endpoints produce a 129-bit numerator, and a
    // unit gap next to an endpoint keeps a variance of 1/4 instead of collapsing.
    Batch extreme(schema);
    for (const auto value : {hi, lo}) {
        extreme.append(std::array<Cell, 2>{std::string("ends"), static_cast<std::int64_t>(value)});
    }
    extreme.append(std::array<Cell, 2>{std::string("high"), hi});
    extreme.append(std::array<Cell, 2>{std::string("high"), hi - 1});
    extreme.append(std::array<Cell, 2>{std::string("low"), lo});
    extreme.append(std::array<Cell, 2>{std::string("low"), lo + 1});
    const auto extreme_path = temp.path / "extreme.fqbatch";
    BatchWriter extreme_writer(extreme_path, schema);
    extreme_writer.append(extreme);
    static_cast<void>(extreme_writer.finish());
    U256 expected_difference; // (2^64 - 1)^2 = 2^128 - 2^65 + 1, built limb by limb
    expected_difference.limb[0] = 1;
    expected_difference.limb[1] = ~std::uint64_t{1};
    const std::array extreme_settings{
        Settings{1 << 20, 1, 16, 15}, Settings{512, 7, 2, 1},
        Settings{900, 31, 3, 64}, Settings{260, 2, 2, 1}
    };
    std::optional<FrameSummary> extreme_identity;
    for (std::size_t index = 0; index < extreme_settings.size(); ++index) {
        const auto workspace = temp.path / ("extreme" + std::to_string(index));
        const auto result = start({workspace, extreme_path, plan, extreme_settings[index]});
        const auto text = exported(workspace);
        require(text.find(value_text(BigFraction{expected_difference, 4})) != std::string::npos,
                "129-bit exact variance numerator survives reduction");
        require(text.find("1/4") != std::string::npos, "unit-gap variance stays visible");
        if (extreme_identity) {
            require(*extreme_identity == result.final, "spill layout and merge order do not change bytes");
        }
        extreme_identity = result.final;
    }

    // Independent small-value oracle across very different spill strategies.
    const auto oracle_path = temp.path / "oracle.fqbatch";
    struct Reference {
        std::uint64_t rows = 0;
        std::uint64_t valid = 0;
        std::int64_t sum = 0;
        std::uint64_t squares = 0;
    };
    std::map<std::string, Reference> references;
    Batch oracle_batch(schema);
    for (int index = 0; index < 47; ++index) {
        const auto name = std::string(1, static_cast<char>('a' + index % 4));
        const bool missing = index % 5 == 0 || name == "d";
        const auto value = static_cast<std::int64_t>((index * 13) % 29 - 14);
        auto& ref = references[name];
        ++ref.rows;
        if (!missing) {
            ++ref.valid;
            ref.sum += value;
            ref.squares += static_cast<std::uint64_t>(value * value);
        }
        oracle_batch.append(std::array<Cell, 2>{name,
            missing ? Cell{} : Cell{value}});
    }
    BatchWriter oracle_writer(oracle_path, schema);
    oracle_writer.append(oracle_batch);
    static_cast<void>(oracle_writer.finish());
    std::ostringstream expected;
    expected << "g\tpresent\ts\tm\tvp\tv2\n";
    for (const auto& [name, ref] : references) {
        expected << name << '\t' << ref.valid << '\t';
        if (ref.valid == 0) {
            expected << "\\N\t\\N\t\\N\t\\N\n";
            continue;
        }
        const auto numerator = ref.valid * ref.squares -
            static_cast<std::uint64_t>(ref.sum * ref.sum);
        const auto denominator = ref.valid * ref.valid;
        const auto divisor = std::gcd(numerator, denominator);
        const auto mean_remainder = static_cast<std::uint64_t>(
            std::llabs(static_cast<long long>(ref.sum % static_cast<std::int64_t>(ref.valid))));
        const auto mean_divisor = std::gcd(mean_remainder, ref.valid);
        expected << ref.sum << '\t' << ref.sum / static_cast<std::int64_t>(mean_divisor) << '/'
                 << ref.valid / mean_divisor << '\t' << numerator / divisor << '/'
                 << denominator / divisor << '\t' << numerator / divisor << '/'
                 << denominator / divisor << '\n';
    }
    const std::array oracle_settings{
        Settings{1 << 20, 1, 16, 15}, Settings{480, 5, 2, 1},
        Settings{760, 13, 4, 64}, Settings{300, 2, 2, 1}
    };
    std::optional<FrameSummary> oracle_identity;
    for (std::size_t index = 0; index < oracle_settings.size(); ++index) {
        const auto workspace = temp.path / ("oracle" + std::to_string(index));
        const auto result = start({workspace, oracle_path, plan, oracle_settings[index]});
        require(expected.str() == exported(workspace), "independent variance oracle");
        if (oracle_identity) {
            require(*oracle_identity == result.final, "identical result bytes across strategies");
        }
        oracle_identity = result.final;
    }
    const auto reconcile_workspace = temp.path / "oracle0";
    const auto report = reconcile(reconcile_workspace, ReconcileLimits{});
    require(report.groups == references.size(), "reconciliation covers every variance group");

    // Global aggregation: empty relation yields NULL variance.
    const auto empty_path = temp.path / "empty.fqbatch";
    std::istringstream header_only("g:text\tv:int\n");
    static_cast<void>(pack_tsv(header_only, empty_path, 2));
    const std::array global_expr{std::string("vp=varpop:v")};
    const auto global_plan = Plan::bind(schema, {}, global_expr);
    const auto global_workspace = temp.path / "global-empty";
    static_cast<void>(start({global_workspace, empty_path, global_plan, {1, 1, 2, 2}}));
    require(exported(global_workspace) == "vp\n\\N\n", "global empty variance is NULL");

    // Malformed result files: fractions must be canonical and single-sample variance zero.
    const auto bad_result = temp.path / "bad.fqresult";
    FrameWriter bad_frame(bad_result, result_magic, plan.descriptor());
    Encoder bad_record;
    bad_record.text(key.bytes);
    bad_record.u64(1);
    bad_record.u8(1);
    bad_record.wide(11);
    bad_record.u8(1);
    bad_record.wide(11);
    bad_record.u64(1);
    bad_record.u8(1);
    bad_record.u256(U256::from_u128(2));
    bad_record.u64(4);
    bad_record.u8(1);
    bad_record.u256(U256::from_u128(2));
    bad_record.u64(4);
    bad_frame.append(bad_record.bytes());
    static_cast<void>(bad_frame.publish());
    rejects([&] {
        ResultReader bad_reader(bad_result);
        static_cast<void>(bad_reader.next());
    }, "noncanonical result fraction");

    const auto zero_denominator = temp.path / "zero-den.fqresult";
    FrameWriter zero_frame(zero_denominator, result_magic, plan.descriptor());
    Encoder zero_record;
    zero_record.text(key.bytes);
    zero_record.u64(1);
    zero_record.u8(1);
    zero_record.wide(11);
    zero_record.u8(1);
    zero_record.wide(11);
    zero_record.u64(1);
    zero_record.u8(1);
    zero_record.u256(U256{});
    zero_record.u64(0);
    zero_record.u8(1);
    zero_record.u256(U256{});
    zero_record.u64(0);
    zero_frame.append(zero_record.bytes());
    static_cast<void>(zero_frame.publish());
    rejects([&] {
        ResultReader zero_reader(zero_denominator);
        static_cast<void>(zero_reader.next());
    }, "noncanonical result fraction");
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
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"variance", variance_suite}};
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
