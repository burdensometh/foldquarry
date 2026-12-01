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

std::string row_bytes(const Plan& plan, const Key& key, const Partial& stats)
{
    Encoder row;
    row.text(key.bytes);
    put_partial(row, stats);
    return row.bytes();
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

    // Compact spill representation round-trips every cell through canonical v1 keys.
    std::vector<Key> compacted;
    for (const auto& row : rows) {
        const std::array<Cell, 2> cells{row[0], row[1]};
        const auto canonical = layout.encode(cells);
        const auto compact = layout.encode_file(KeyEncoding::compact, canonical);
        require(compact.bytes.size() <= canonical.bytes.size(), "compact never enlarges a key");
        layout.validate_file(KeyEncoding::compact, compact);
        const auto restored = layout.decode_file(KeyEncoding::compact, compact);
        require(restored == canonical && layout.decode(restored) == layout.decode(canonical),
                "compact roundtrip preserves group identity");
        require(partition_of(restored, 13) == partition_of(canonical, 13),
                "compact roundtrip preserves partition");
        compacted.push_back(restored);
    }
    require(std::is_sorted(compacted.begin(), compacted.end()), "compact keys keep canonical order");

    // Long runs of NUL bytes must cost fewer key bytes than the v1 escape.
    const auto zero_run = layout.encode(std::array<Cell, 2>{std::string(40, '\0'), std::int64_t(0)});
    const auto zero_compact = layout.encode_file(KeyEncoding::compact, zero_run);
    require(zero_compact.bytes.size() < zero_run.bytes.size(), "long NUL run compacts");
    require(zero_compact.bytes.front() == '\2', "compact text uses its own marker");
    rejects([&] { layout.validate(zero_compact); }, "invalid key");
    const auto single_nul = layout.encode(std::array<Cell, 2>{std::string("a\0", 2), lo});
    require(layout.encode_file(KeyEncoding::compact, single_nul).bytes.size() ==
            single_nul.bytes.size(), "single NUL stays the same width");

    // Literal 0xFE bytes, NUL/FE adjacency and empty text survive the compact escape.
    for (const auto& text : std::vector<std::string>{
             std::string(), std::string(1, static_cast<char>(254)),
             std::string("\0\0", 2), std::string("\0\0", 2).append(2, static_cast<char>(254)),
             std::string("\376\0\376", 3), std::string(255, static_cast<char>(255))}) {
        const auto canonical = layout.encode(std::array<Cell, 2>{text, lo});
        const auto compact = layout.encode_file(KeyEncoding::compact, canonical);
        layout.validate_file(KeyEncoding::compact, compact);
        require(layout.decode_file(KeyEncoding::compact, compact) == canonical, "FE/NUL escape roundtrip");
    }
    rejects([&] {
        layout.validate_file(KeyEncoding::compact, Key{std::string(2, '\2')});
    }, "truncated compact key");
    rejects([&] {
        layout.validate_file(KeyEncoding::compact,
                             Key{std::string("\2\xfe\x00", 3)});
    }, "invalid compact NUL run");
    rejects([&] { static_cast<void>(layout.encode_file(KeyEncoding{9}, zero_run)); },
            "unknown key encoding");
    rejects([&] { static_cast<void>(layout.decode_file(KeyEncoding{9}, zero_run)); },
            "unknown spill key encoding");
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

    // A compact-encoded part holds the same canonical key and merges with v1 parts.
    const auto path3 = temp.path / "compact.fqspill";
    RunWriter compact(path3, plan, domain, KeyEncoding::compact);
    compact.append({key, stats});
    const auto compact_info = compact.finish();
    const auto left_info = left.finish();
    const auto right_info = right.finish();
    const std::array mixed_refs{RunRef{"left.fqspill", left_info},
                                RunRef{"right.fqspill", right_info},
                                RunRef{"compact.fqspill", compact_info}};
    {
        RunReader reader(path3);
        require(reader.key_encoding() == KeyEncoding::compact, "compact part advertises its encoding");
        const auto head = reader.next();
        require(head && head->key == key, "compact reader returns canonical key");
        require(!reader.next(), "compact part exhausted");
    }
    std::vector<PartialRow> mixed_rows;
    const auto mixed_work = merge_runs(temp.path, plan, mixed_refs, [&](const PartialRow& row) {
        mixed_rows.push_back(row);
    });
    require(mixed_work.read_groups == 3 && mixed_work.combined_groups == 2 &&
        mixed_work.written_groups == 1, "mixed v1/compact merge work");
    require(mixed_rows.size() == 1 && mixed_rows[0].key == key &&
        mixed_rows[0].partial.rows == 6, "mixed-format merge keeps one logical group");

    const std::array refs{RunRef{"left.fqspill", left_info}, RunRef{"right.fqspill", right_info}};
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

    // An unknown key-encoding tag rejects the part before any record is consumed.
    const auto unknown_encoding = temp.path / "unknown-encoding.fqspill";
    Encoder unknown_header;
    unknown_header.u32(domain.partition);
    unknown_header.u32(domain.partitions);
    unknown_header.u64(plan.keys().fingerprint());
    unknown_header.text(plan.descriptor());
    unknown_header.u8(9);
    FrameWriter unknown_writer(unknown_encoding, run_magic, unknown_header.bytes());
    unknown_writer.append(row_bytes(plan, key, stats));
    static_cast<void>(unknown_writer.publish());
    rejects([&] { RunReader reader(unknown_encoding); }, "unsupported spill key encoding");

    // A part whose query layout differs is rejected at open time, before merging.
    const auto other_schema = Schema({{"other", Type::text}, {"bucket", Type::integer},
                                      {"v", Type::integer}});
    const std::array other_groups{std::string("other")};
    const std::array other_exprs{std::string("rows=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    const auto other_plan = Plan::bind(other_schema, other_groups, other_exprs);
    const auto foreign = temp.path / "foreign.fqspill";
    Encoder foreign_header;
    foreign_header.u32(domain.partition);
    foreign_header.u32(domain.partitions);
    foreign_header.u64(other_plan.keys().fingerprint());
    foreign_header.text(other_plan.descriptor());
    foreign_header.u8(static_cast<std::uint8_t>(KeyEncoding::compact));
    FrameWriter foreign_writer(foreign, run_magic, foreign_header.bytes());
    foreign_writer.append(row_bytes(other_plan, key, stats));
    static_cast<void>(foreign_writer.publish());
    rejects([&] {
        RunReader reader(foreign, &plan);
    }, "run query layout mismatch");
    rejects([&] {
        const std::array bad_refs{RunRef{"foreign.fqspill", RunInfo{domain, {}, 1, 1}}};
        static_cast<void>(merge_runs(temp.path, plan, bad_refs, [](const PartialRow&) {}));
    }, "run query layout mismatch");

    // A compact body with a zero-length NUL run is structurally invalid.
    const auto malformed = temp.path / "malformed-compact.fqspill";
    Encoder malformed_header;
    malformed_header.u32(domain.partition);
    malformed_header.u32(domain.partitions);
    malformed_header.u64(plan.keys().fingerprint());
    malformed_header.text(plan.descriptor());
    malformed_header.u8(static_cast<std::uint8_t>(KeyEncoding::compact));
    Encoder malformed_row;
    malformed_row.text(std::string("\2\xfe\x00\x00\x00", 5));
    put_partial(malformed_row, stats);
    FrameWriter malformed_writer(malformed, run_magic, malformed_header.bytes());
    malformed_writer.append(malformed_row.bytes());
    static_cast<void>(malformed_writer.publish());
    rejects([&] {
        RunReader reader(malformed);
        static_cast<void>(reader.next());
    }, "invalid compact NUL run");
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

void compact_suite()
{
    TempDir temp;
    const auto data = temp.path / "zeros.fqbatch";
    const Schema schema({{"k", Type::text}, {"v", Type::integer}});
    std::string tsv;
    tsv += "k:text\tv:int\n";
    // Keys dominated by long NUL runs, repeated so the small table flushes to disk.
    for (int round = 0; round < 3; ++round) {
        for (int group = 0; group < 6; ++group) {
            tsv += "g" + std::to_string(group) + std::string(64, '\0') + "\t" +
                std::to_string(group + round) + "\n";
        }
    }
    std::istringstream source(tsv);
    static_cast<void>(pack_tsv(source, data, 4));
    const std::array groups{std::string("k")};
    const std::array expressions{std::string("rows=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    const auto query = Plan::bind(schema, groups, expressions);
    const Settings tight{420, 3, 2, 8, false};
    Settings compact_settings = tight;
    compact_settings.compact_keys = true;
    const auto v1_work = temp.path / "v1";
    const auto compact_work = temp.path / "compact";
    const auto v1 = start({v1_work, data, query, tight});
    const auto compact = start({compact_work, data, query, compact_settings});
    require(v1.metrics.flushes > 0 && compact.metrics.flushes > 0, "both take the external path");
    require(exported(v1_work) == exported(compact_work), "compact workspace yields identical output");
    require(compact.final == v1.final, "published final frames are byte-identical");
    require(compact.metrics.source_bytes < v1.metrics.source_bytes,
            "compact source runs occupy fewer bytes");

    const auto catalogue = read_catalogue(compact_work);
    require(catalogue.settings.compact_keys, "compact setting persists in the manifest");
    bool saw_compact = false;
    for (const auto& ref : catalogue.runs) {
        RunReader reader(compact_work / ref.file, &query, ref.info);
        if (reader.key_encoding() == KeyEncoding::compact) {
            saw_compact = true;
        }
        while (const auto row = reader.next()) {
            query.keys().validate(row->key);
        }
    }
    require(saw_compact, "at least one registered part uses the compact encoding");
    static_cast<void>(audit(compact_work));
    static_cast<void>(reconcile(compact_work));
}
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"compact", compact_suite}};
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
