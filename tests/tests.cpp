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

void dictionary_suite()
{
    TempDir temp;
    const Schema schema({{"k", Type::text}, {"v", Type::integer}});
    const std::array groups{std::string("k")};
    const std::array expressions{std::string("n=count"), std::string("valid=count:v"),
        std::string("s=sum:v"), std::string("a=avg:v")};
    const auto plan = Plan::bind(schema, groups, expressions);

    // One file mixes dictionary and plain batches; the dictionaries reuse code 0
    // for different texts and use different codes for the same text.
    const auto mixed = temp.path / "mixed.fqbatch";
    {
        BatchWriter writer(mixed, schema);
        writer.append(Batch::from_columns(schema, {
            Column::from_dictionary({"apple", "cherry"}, {0, 1, 0, 0}, {1, 1, 1, 0}),
            Column::from_integers({1, 2, 3, 4}, {1, 1, 1, 1})}));
        writer.append(Batch::from_columns(schema, {
            Column::from_texts({"apple", "ignored", "", "banana"}, {1, 0, 1, 1}),
            Column::from_integers({5, 6, 7, 8}, {1, 1, 1, 1})}));
        writer.append(Batch::from_columns(schema, {
            Column::from_dictionary({"banana", "apple"}, {0, 1, 0}, {1, 1, 0}),
            Column::from_integers({9, 10, 0}, {1, 1, 0})}));
        static_cast<void>(writer.finish());
    }

    BatchReader reader(mixed);
    const auto first = reader.next();
    const auto second = reader.next();
    const auto third = reader.next();
    require(first && second && third && !reader.next(), "mixed batch count");
    require(first->column(0).dictionary_encoded() && third->column(0).dictionary_encoded(),
            "dictionary batches keep their encoding");
    require(!second->column(0).dictionary_encoded(), "plain batch stays plain");
    require(std::ranges::equal(first->column(0).dictionary(),
                               std::vector<std::string>{"apple", "cherry"}),
            "dictionary entries roundtrip");
    require(std::ranges::equal(first->column(0).codes(), std::vector<std::uint32_t>{0, 1, 0, 0}),
            "dictionary codes roundtrip");
    require(std::get<std::string>(third->column(0).at(1)) == "apple", "code decodes by value");
    require(std::holds_alternative<std::monostate>(third->column(0).at(2)) &&
            std::holds_alternative<std::monostate>(third->column(1).at(2)), "null cells decode");

    // The vectorized dictionary lane must produce the keys of a row-by-row decode.
    const auto decoded = Batch::from_columns(schema, {
        Column::from_texts({"apple", "cherry", "apple", ""}, {1, 1, 1, 0}),
        Column::from_integers({1, 2, 3, 4}, {1, 1, 1, 1})});
    const KeyLayout row_layout(schema, {0});
    const auto dict_keys = KeyProjection(row_layout, *first).encode(0, first->size());
    const auto plain_keys = KeyProjection(row_layout, decoded).encode(0, decoded.size());
    require(dict_keys == plain_keys, "dictionary projection matches row-by-row decode");
    const KeyLayout pair_layout(schema, {0, 1});
    require(KeyProjection(pair_layout, *first).encode(0, first->size()) ==
            KeyProjection(pair_layout, decoded).encode(0, decoded.size()),
            "composite dictionary projection matches decode");

    const std::string expected =
        "k\tn\tvalid\ts\ta\n"
        "\\N\t3\t2\t10\t5/1\n"
        "\t1\t1\t7\t7/1\n"
        "apple\t4\t4\t19\t19/4\n"
        "banana\t2\t2\t17\t17/2\n"
        "cherry\t1\t1\t2\t2/1\n";
    const auto high = start({temp.path / "dict-high", mixed, plan, {8192, 4, 2, 3}});
    require(high.metrics.flushes == 0 && high.final->records == 5, "dictionary in-memory path");
    const auto low = start({temp.path / "dict-low", mixed, plan, {200, 3, 2, 3}});
    require(low.metrics.flushes > 2, "dictionary external path");
    require(high.final == low.final, "budgets agree on dictionary groups");
    require(exported(temp.path / "dict-high") == expected, "dictionary group contents");
    require(exported(temp.path / "dict-low") == expected, "spilled dictionary group contents");

    // Interrupt the external path, then reopen: the result must still match.
    const auto stalled = temp.path / "dict-stalled";
    rejects([&] {
        static_cast<void>(start({stalled, mixed, plan, {200, 3, 2, 3}},
            [](const FaultContext& context) {
                if (context.event == Event::after_ingest_commit && context.occurrence == 1) {
                    throw std::runtime_error("stalled dictionary ingest");
                }
            }));
    }, "stalled dictionary ingest");
    require(resume(stalled).final == low.final && exported(stalled) == expected,
            "resumed dictionary run matches");
    const auto report = reconcile(stalled);
    require(report.rows == 11 && report.batches == 3 && report.groups == 5,
            "row-by-row decode reference agrees");

    // Empty dictionary batches and all-NULL dictionary columns.
    const auto edges = temp.path / "edges.fqbatch";
    {
        BatchWriter writer(edges, schema);
        writer.append(Batch::from_columns(schema, {
            Column::from_dictionary({"unused"}, {}, {}),
            Column::from_integers({}, {})}));
        writer.append(Batch::from_columns(schema, {
            Column::from_dictionary({}, {0, 0}, {0, 0}),
            Column::from_integers({0, 0}, {0, 0})}));
        static_cast<void>(writer.finish());
    }
    BatchReader edge_reader(edges);
    const auto empty = edge_reader.next();
    const auto nulls = edge_reader.next();
    require(empty && empty->size() == 0 && empty->column(0).dictionary_encoded() &&
            empty->column(0).dictionary().size() == 1, "empty dictionary batch");
    require(nulls && nulls->size() == 2 && !edge_reader.next(), "all-null dictionary batch");
    require(std::holds_alternative<std::monostate>(nulls->column(0).at(0)) &&
            std::holds_alternative<std::monostate>(nulls->column(1).at(1)),
            "null dictionary cells");
    static_cast<void>(start({temp.path / "dict-nulls", edges, plan, {8192, 2, 2, 2}}));
    require(exported(temp.path / "dict-nulls") ==
            "k\tn\tvalid\ts\ta\n\\N\t2\t0\t\\N\t\\N\n", "null dictionary group contents");

    // Appending to a dictionary column interns new values once.
    auto growing = Column::from_dictionary({"x"}, {}, {});
    growing.append(Cell(std::string("x")));
    growing.append(Cell(std::string("y")));
    growing.append(Cell{});
    growing.append(Cell(std::string("x")));
    require(std::ranges::equal(growing.codes(), std::vector<std::uint32_t>{0, 1, 0, 0}),
            "append interns values");
    require(std::ranges::equal(growing.dictionary(), std::vector<std::string>{"x", "y"}),
            "dictionary grows once");
    require(std::get<std::string>(growing.at(1)) == "y" &&
            std::holds_alternative<std::monostate>(growing.at(2)), "appended cells decode");
    auto keyed = Batch::from_columns(schema, {
        Column::from_dictionary({}, {}, {}),
        Column::from_integers({}, {})});
    const std::array<Cell, 2> bad_row{std::string("zz"), std::string("not-an-int")};
    rejects([&] { keyed.append(bad_row); }, "wrong type");
    require(keyed.size() == 0 && keyed.column(0).codes().empty(), "dictionary append rolls back");

    // pack with dictionary encoding produces dictionary batches for one query.
    const std::string body = "k:text\tv:int\napple\t1\n\\N\t2\n\t3\nbanana\t4\napple\t5\n";
    const auto dict_packed = temp.path / "dict-packed.fqbatch";
    std::istringstream dict_source(body);
    const auto dict_stats = pack_tsv(dict_source, dict_packed, 2, TextEncoding::dictionary);
    require(dict_stats.batches == 3 && dict_stats.rows == 5, "dictionary pack counters");
    BatchReader packed_reader(dict_packed);
    while (const auto batch = packed_reader.next()) {
        require(batch->column(0).dictionary_encoded(), "packed text column is dictionary encoded");
    }
    std::ostringstream unpacked;
    static_cast<void>(unpack_tsv(dict_packed, unpacked));
    require(unpacked.str() == body, "dictionary pack text roundtrip");
    const auto plain_packed = temp.path / "plain-packed.fqbatch";
    std::istringstream plain_source(body);
    static_cast<void>(pack_tsv(plain_source, plain_packed, 2));
    const auto from_dict = start({temp.path / "packed-dict", dict_packed, plan, {8192, 4, 2, 3}});
    const auto from_plain = start({temp.path / "packed-plain", plain_packed, plan, {8192, 4, 2, 3}});
    require(from_dict.final == from_plain.final, "packed encodings agree on one query");

    // Format and API misuse are rejected.
    rejects([&] { static_cast<void>(Column::from_dictionary({"a"}, {3}, {1})); }, "out of range");
    rejects([&] {
        static_cast<void>(Column::from_dictionary(
            std::vector<std::string>(max_batch_rows + 1), {}, {}));
    }, "dictionary exceeds");
    rejects([&] {
        static_cast<void>(dictionary_encode(Column::from_integers({1}, {1})));
    }, "applies to text columns");

    Encoder header;
    put_schema(header, schema);
    const auto write_record = [&](const fs::path& path, std::string_view record) {
        FrameWriter writer(path, batch_magic, header.bytes());
        writer.append(record);
        static_cast<void>(writer.publish());
    };
    const auto bogus = temp.path / "bogus-encoding.fqbatch";
    Encoder bad_tag;
    bad_tag.u32(1);
    bad_tag.u8(9);
    bad_tag.u8(0);
    write_record(bogus, bad_tag.bytes());
    rejects([&] {
        BatchReader corrupt(bogus);
        static_cast<void>(corrupt.next());
    }, "invalid v1 text encoding");

    const auto huge = temp.path / "huge-dict.fqbatch";
    Encoder big_dict;
    big_dict.u32(1);
    big_dict.u8(static_cast<std::uint8_t>(TextEncoding::dictionary));
    big_dict.u32(static_cast<std::uint32_t>(max_batch_rows + 1));
    write_record(huge, big_dict.bytes());
    rejects([&] {
        BatchReader corrupt(huge);
        static_cast<void>(corrupt.next());
    }, "invalid v1 dictionary size");

    const auto stray = temp.path / "stray-code.fqbatch";
    Encoder bad_code;
    bad_code.u32(1);
    bad_code.u8(static_cast<std::uint8_t>(TextEncoding::dictionary));
    bad_code.u32(1);
    bad_code.text("only");
    bad_code.u8(1);
    bad_code.u32(5);
    write_record(stray, bad_code.bytes());
    rejects([&] {
        BatchReader corrupt(stray);
        static_cast<void>(corrupt.next());
    }, "invalid v1 dictionary code");
}
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"dictionary", dictionary_suite}};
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
