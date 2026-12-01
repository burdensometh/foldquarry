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
}

void tier_suite()
{
    const auto schema = fixture_schema();
    const auto plan = fixture_plan(schema);
    constexpr auto hi = std::numeric_limits<std::int64_t>::max();
    constexpr auto lo = std::numeric_limits<std::int64_t>::min();

    // The three distinguishable partial-state tiers.
    require(tier_for_measure(Measure{0, 0}) == SumTier::none, "all-NULL is the none tier");
    require(tier_for_measure(Measure{1, 0}) == SumTier::narrow, "valid zero is the narrow tier");
    require(tier_for_measure(Measure{3, 12}) == SumTier::narrow, "small sum is narrow");
    require(tier_for_measure(Measure{1, static_cast<Wide>(hi)}) == SumTier::narrow,
            "int64 maximum stays narrow");
    require(tier_for_measure(Measure{1, static_cast<Wide>(lo)}) == SumTier::narrow,
            "int64 minimum stays narrow");
    require(tier_for_measure(Measure{2, 2 * static_cast<Wide>(hi)}) == SumTier::wide,
            "positive int64 overflow is wide");
    require(tier_for_measure(Measure{2, 2 * static_cast<Wide>(lo)}) == SumTier::wide,
            "negative int64 overflow is wide");
    require(!fits_int64(2 * static_cast<Wide>(hi)), "fits_int64 agrees with overflow");

    // Single-measure wire tags and exact payload widths.
    {
        Encoder enc;
        put_measure_tiered(enc, Measure{0, 0});
        require(enc.bytes().size() == 9, "none measure wire width is count + tag");
        Decoder dec(enc.bytes());
        const auto measure = get_measure_tiered(dec);
        dec.end();
        require(measure.count == 0 && measure.sum == 0, "none measure roundtrip");
    }
    {
        Encoder enc;
        put_measure_tiered(enc, Measure{1, 0});
        require(enc.bytes().size() == 17 && static_cast<std::uint8_t>(enc.bytes()[8]) == 1,
                "narrow zero carries tag 1 and an 8-byte payload");
        Decoder dec(enc.bytes());
        const auto measure = get_measure_tiered(dec);
        dec.end();
        require(measure.count == 1 && measure.sum == 0, "valid zero roundtrip");
    }
    {
        Encoder enc;
        put_measure_tiered(enc, Measure{1, static_cast<Wide>(lo)});
        require(enc.bytes().size() == 17 && static_cast<std::uint8_t>(enc.bytes()[8]) == 1,
                "narrow minimum width");
        Decoder dec(enc.bytes());
        require(get_measure_tiered(dec).sum == static_cast<Wide>(lo), "narrow minimum exact");
    }
    {
        const Measure wide{2, 2 * static_cast<Wide>(hi)};
        Encoder enc;
        put_measure_tiered(enc, wide);
        require(enc.bytes().size() == 25 && static_cast<std::uint8_t>(enc.bytes()[8]) == 2,
                "wide carries tag 2 and a 16-byte payload");
        Decoder dec(enc.bytes());
        const auto measure = get_measure_tiered(dec);
        dec.end();
        require(measure == wide, "wide 128-bit roundtrip is exact");
    }

    // Full partial roundtrip and the write-volume reduction for common values.
    Partial small(plan);
    small.rows = 4;
    small.measures.front() = {3, 12};
    Encoder tiered;
    put_partial_tiered(tiered, small);
    Encoder legacy;
    put_partial(legacy, small);
    require(tiered.bytes().size() < legacy.bytes().size(), "narrow encoding writes fewer bytes");
    {
        Decoder dec(tiered.bytes());
        require(get_partial_tiered(dec, plan) == small, "tiered partial roundtrip");
    }
    Partial all_null(plan);
    all_null.rows = 2;
    Encoder null_tier;
    put_partial_tiered(null_tier, all_null);
    require(null_tier.bytes().size() < legacy.bytes().size(), "none tier writes the least");
    {
        Decoder dec(null_tier.bytes());
        require(get_partial_tiered(dec, plan) == all_null, "all-NULL partial roundtrip");
    }

    // All-NULL and a valid sum of zero stay distinct through finalization.
    {
        const auto values = finalize(plan, Partial(plan));
        require(std::holds_alternative<std::monostate>(values[2]) &&
                    std::holds_alternative<std::monostate>(values[3]),
                "all-NULL sum and average are absent");
        require(value_text(values[2]) == "\\N" && value_text(values[3]) == "\\N",
                "all-NULL renders as NULL");
    }
    {
        Partial zero(plan);
        zero.rows = 1;
        zero.measures.front() = {1, 0};
        const auto values = finalize(plan, zero);
        require(std::get<std::uint64_t>(values[1]) == 1, "valid-zero non-NULL count");
        require(std::get<Wide>(values[2]) == 0, "valid-zero sum is a present zero");
        require(std::get<Fraction>(values[3]) == Fraction{0, 1}, "valid-zero average is 0/1");
        require(value_text(values[2]) == "0" && value_text(values[3]) == "0/1",
                "valid zero renders as zero rather than NULL");
    }

    // Merging two narrow states past int64 preserves the exact 128-bit result
    // and the merged state is re-encoded in the wide tier.
    {
        Partial a(plan), b(plan);
        a.rows = b.rows = 1;
        a.measures.front() = {1, static_cast<Wide>(hi)};
        b.measures.front() = {1, static_cast<Wide>(hi)};
        Encoder encoded_a, encoded_b;
        put_partial_tiered(encoded_a, a);
        put_partial_tiered(encoded_b, b);
        Decoder decoder_a(encoded_a.bytes());
        Decoder decoder_b(encoded_b.bytes());
        Partial decoded_a = get_partial_tiered(decoder_a, plan);
        Partial decoded_b = get_partial_tiered(decoder_b, plan);
        require(tier_for_measure(decoded_a.measures[0]) == SumTier::narrow &&
                    tier_for_measure(decoded_b.measures[0]) == SumTier::narrow,
                "operands decode as narrow");
        merge_partial(decoded_a, decoded_b, plan);
        const auto& merged = decoded_a.measures.front();
        require(merged.count == 2 && wide_text(merged.sum) == "18446744073709551614",
                "narrow merge beyond int64 keeps the exact 128-bit sum");
        require(tier_for_measure(merged) == SumTier::wide, "overflowed merge promotes to wide");
        Encoder out;
        put_partial_tiered(out, decoded_a);
        Decoder dec(out.bytes());
        require(get_partial_tiered(dec, plan) == decoded_a, "promoted wide merge roundtrips");
    }

    // A genuine v1 component and a genuine v2 component merge in one query.
    TempDir temp;
    const auto key = plan.keys().encode(std::array<Cell, 2>{std::string("abc"), std::int64_t(-1)});
    const auto domain = RunDomain{partition_of(key, 4), 4};
    const auto old_path = temp.path / "old.fqspill";
    const auto new_path = temp.path / "new.fqspill";
    Partial old_state(plan);
    old_state.rows = 1;
    old_state.measures.front() = {1, 100};
    Partial new_state(plan);
    new_state.rows = 1;
    new_state.measures.front() = {1, static_cast<Wide>(hi)};
    RunWriter old_writer(old_path, plan, domain, RunEncoding::v1);
    old_writer.append({key, old_state});
    const auto old_info = old_writer.finish();
    RunWriter new_writer(new_path, plan, domain, RunEncoding::v2);
    new_writer.append({key, new_state});
    const auto new_info = new_writer.finish();
    {
        RunReader old_reader(old_path);
        RunReader new_reader(new_path);
        require(old_reader.encoding() == RunEncoding::v1 &&
                    new_reader.encoding() == RunEncoding::v2,
                "reader auto-detects v1 and v2 runs");
        require(old_reader.next()->partial.measures[0].sum == 100, "real v1 run decodes");
        require(new_reader.next()->partial.measures[0].sum == static_cast<Wide>(hi),
                "v2 run decodes");
    }
    const std::array refs{RunRef{"old.fqspill", old_info}, RunRef{"new.fqspill", new_info}};
    std::vector<PartialRow> merged_rows;
    const auto work = merge_runs(temp.path, plan, refs,
                                 [&](const PartialRow& row) { merged_rows.push_back(row); });
    require(work.read_groups == 2 && work.combined_groups == 1 && merged_rows.size() == 1,
            "mixed old/new merge accounting");
    require(merged_rows[0].partial.rows == 2 &&
                wide_text(merged_rows[0].partial.measures.front().sum) ==
                    wide_text(static_cast<Wide>(hi) + 100),
            "mixed old/new merge is exact");
    require(tier_for_measure(merged_rows[0].partial.measures.front()) == SumTier::wide,
            "mixed merge result carries the wide tier");

    // A truncated v2 frame is rejected the same way a truncated v1 frame is.
    fs::resize_file(new_path, fs::file_size(new_path) - 7);
    rejects([&] {
        RunReader reader(new_path, &plan, new_info);
        while (reader.next()) {
        }
    }, "unexpected EOF");
}

struct SeededWorkspace {
    fs::path work;
    fs::path input;
    Plan plan;
    std::vector<RunRef> refs;
    std::string expected_export;
};

// Build a valid phase=reduce workspace whose registered source runs are real
// FQSPILL1 files, using the library's own aggregation and catalogue contracts.
SeededWorkspace seed_v1_workspace(const TempDir& temp, std::string_view tag,
                                  const std::string& tsv_body)
{
    const fs::path work = temp.path / ("seed-" + std::string(tag));
    SeededWorkspace seed{work, work / input_name, fixture_plan(fixture_schema()), {}, {}};
    fs::create_directories(seed.work);
    const Settings settings{300, 3, 2, 1};

    std::istringstream source(tsv_body);
    const auto packed = pack_tsv(source, seed.input, 2);

    GroupTable table(seed.plan, 1ULL << 30);
    std::uint64_t rows_total = 0;
    {
        BatchReader reader(seed.input);
        while (const auto batch = reader.next()) {
            KeyProjection keys(seed.plan.keys(), *batch);
            BatchMeasures measures(seed.plan, *batch);
            auto encoded = keys.encode(0, batch->size());
            for (std::size_t row = 0; row < batch->size(); ++row) {
                if (table.add(encoded[row], measures, row) == Admission::full) {
                    throw std::runtime_error("seed group table rejected input");
                }
            }
            rows_total = add_count(rows_total, batch->size());
        }
    }
    std::vector<PartialRow> groups = table.drain_sorted();

    FramePosition end_position{};
    {
        BatchReader reader(seed.input);
        while (const auto batch = reader.next()) {
            end_position = reader.cursor();
        }
    }

    Catalogue catalogue(seed.plan, settings, file_identity(seed.input));
    catalogue.phase = Phase::reduce;
    catalogue.metrics.input_rows = rows_total;
    catalogue.metrics.input_batches = packed.batches;
    catalogue.metrics.routing_peak = 4096;
    catalogue.ingest_point = IngestPoint{end_position, rows_total, 0};

    constexpr std::uint64_t flush_count = 3;
    std::uint64_t largest_records = 0;
    std::uint64_t source_bytes = 0;
    for (std::uint64_t flush = 1; flush <= flush_count; ++flush) {
        for (std::uint32_t partition = 0; partition < settings.partitions; ++partition) {
            std::vector<const PartialRow*> routed;
            for (std::size_t index = 0; index < groups.size(); ++index) {
                if ((index % flush_count) + 1 != flush) {
                    continue;
                }
                if (partition_of(groups[index].key, settings.partitions) != partition) {
                    continue;
                }
                routed.push_back(&groups[index]);
            }
            if (routed.empty()) {
                continue;
            }
            const auto name = source_run_name(flush, partition);
            RunWriter writer(seed.work / name, seed.plan, {partition, settings.partitions},
                             RunEncoding::v1);
            for (const auto* row : routed) {
                writer.append(*row);
            }
            const auto info = writer.finish();
            largest_records = std::max(largest_records, info.frames.records);
            source_bytes = add_count(source_bytes, info.frames.bytes);
            catalogue.runs.push_back(RunRef{name, info});
            seed.refs.push_back(catalogue.runs.back());
        }
    }
    catalogue.metrics.flushes = flush_count;
    catalogue.metrics.source_bytes = source_bytes;
    catalogue.metrics.largest_source_groups = largest_records;
    write_catalogue(seed.work, catalogue);

    const auto reference_work = temp.path / ("reference-" + std::string(tag));
    const auto reference = start({reference_work, seed.input, seed.plan,
                                  Settings{1 << 20, settings.partitions, settings.fan_in, 64}});
    require(reference.metrics.flushes == 0, "seed reference takes the in-memory path");
    std::ostringstream expected;
    static_cast<void>(export_workspace(reference_work, expected));
    seed.expected_export = expected.str();
    return seed;
}

void convert_suite()
{
    TempDir temp;
    const std::string tsv =
        "k:text\tbucket:int\tv:int\n"
        "a\t1\t5\n"
        "a\t1\t0\n"
        "a\t1\t9223372036854775807\n"
        "a\t2\t-9223372036854775808\n"
        "b\t1\t3\n"
        "b\t1\t\\N\n"
        "b\t2\t100\n"
        "\\N\t0\t\\N\n"
        "c\t3\t7\n"
        "c\t3\t7\n";

    // Successful atomic migration of a registered real-v1 workspace.
    SeededWorkspace ok = seed_v1_workspace(temp, "ok", tsv);
    require(ok.refs.size() >= 3, "seed registers several source runs");
    for (const auto& ref : ok.refs) {
        require(sniff_run_encoding(ok.work / ref.file) == RunEncoding::v1,
                "seed components are genuine v1");
    }
    const ConvertReport report = convert_workspace(ok.work);
    require(report.runs_seen == ok.refs.size() && report.runs_converted == ok.refs.size() &&
                report.runs_already_v2 == 0 && report.committed,
            "convert migrates every registered v1 run in one commit");
    const Catalogue converted = read_catalogue(ok.work);
    require(converted.runs.size() == ok.refs.size(), "conversion preserves registration count");
    for (const auto& ref : converted.runs) {
        require(ref.file.starts_with("conv-"), "committed conversion uses conv- names");
        RunReader reader(ok.work / ref.file, &ok.plan, ref.info);
        require(reader.encoding() == RunEncoding::v2, "registered conversion is FQSPILL2");
        while (reader.next()) {
        }
    }
    const Catalogue resumed = resume(ok.work);
    require(resumed.phase == Phase::complete && resumed.final.has_value(),
            "converted workspace resumes to completion");
    std::ostringstream exported_ok;
    static_cast<void>(export_workspace(ok.work, exported_ok));
    require(exported_ok.str() == ok.expected_export,
            "converted and resumed result matches the independent oracle");

    // Re-running conversion is a no-op with no catalogue revision change.
    const ConvertReport again = convert_workspace(ok.work);
    require(again.runs_converted == 0 && again.runs_already_v2 == ok.refs.size() &&
                !again.committed && again.revision == resumed.revision,
            "conversion is idempotent");

    // The migrate alias exposes the same atomic path.
    SeededWorkspace alias = seed_v1_workspace(temp, "alias", tsv);
    const ConvertReport alias_report = migrate_workspace(alias.work);
    require(alias_report.committed && alias_report.runs_converted == alias.refs.size(),
            "migrate_workspace alias converts the registered runs");

    // Abort during conversion: the original registration is still reopened.
    SeededWorkspace aborted = seed_v1_workspace(temp, "abort", tsv);
    rejects([&] {
        static_cast<void>(convert_workspace(aborted.work, [](const FaultContext& context) {
            if (context.event == Event::after_convert_write && context.occurrence == 1) {
                throw std::runtime_error("test: conversion aborted");
            }
        }));
    }, "conversion aborted");
    const Catalogue still_original = read_catalogue(aborted.work);
    require(still_original.revision == 1 && still_original.runs.size() == aborted.refs.size(),
            "abort keeps the original manifest revision and run set");
    for (const auto& ref : still_original.runs) {
        require(!ref.file.starts_with("conv-"), "manifest still names the original components");
        require(sniff_run_encoding(aborted.work / ref.file) == RunEncoding::v1,
                "original registered parts remain v1 and byte-untouched");
    }
    const Audit audit_report = audit(aborted.work);
    std::uint64_t original_bytes = 0;
    for (const auto& ref : aborted.refs) {
        original_bytes = add_count(original_bytes, ref.info.frames.bytes);
    }
    require(audit_report.registered_runs == aborted.refs.size() &&
                audit_report.registered_bytes == original_bytes,
            "audit accounts for the original registered components");
    bool has_unregistered_conversion = false;
    for (const auto& name : audit_report.unregistered) {
        if (name.starts_with("conv-")) {
            has_unregistered_conversion = true;
        }
    }
    require(has_unregistered_conversion,
            "completed-but-unregistered conversion artifacts are reported, never used");

    const Catalogue recovered = resume(aborted.work);
    require(recovered.phase == Phase::complete,
            "aborted conversion workspace reopens through the original registration");
    std::ostringstream recovered_export;
    static_cast<void>(export_workspace(aborted.work, recovered_export));
    require(recovered_export.str() == aborted.expected_export,
            "reopened original v1 parts produce the exact oracle result");

    // A record-level cancellation leaves the registration intact; a retry
    // converts everything and the resumed query matches.
    SeededWorkspace retry_seed = seed_v1_workspace(temp, "retry", tsv);
    rejects([&] {
        static_cast<void>(convert_workspace(retry_seed.work, [](const FaultContext& context) {
            if (context.event == Event::after_convert_record && context.occurrence == 2) {
                throw std::runtime_error("test: record conversion cancelled");
            }
        }));
    }, "cancelled");
    const Catalogue retry_manifest = read_catalogue(retry_seed.work);
    require(retry_manifest.runs.front().file == retry_seed.refs.front().file,
            "record-level abort leaves the original registration");
    const ConvertReport retry_report = convert_workspace(retry_seed.work);
    require(retry_report.committed && retry_report.runs_converted == retry_seed.refs.size(),
            "retry conversion completes the whole registered set");
    static_cast<void>(resume(retry_seed.work));
    std::ostringstream retry_export;
    static_cast<void>(export_workspace(retry_seed.work, retry_export));
    require(retry_export.str() == retry_seed.expected_export,
            "retried conversion followed by resume yields the exact result");
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"tier", tier_suite}, {"convert", convert_suite}};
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
