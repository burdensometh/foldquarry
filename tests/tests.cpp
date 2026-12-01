#include "aggregate/table.hpp"
#include "column/archive.hpp"
#include "column/text.hpp"
#include "keys/project.hpp"
#include "schedule/engine.hpp"
#include "spill/partition.hpp"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <set>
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
    const auto domain = RunDomain{partition_of(key, 4), 4, {}};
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
    header.u8(domain_flat);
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
    }, "outside its partition domain");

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
        Settings{262144, 1, 16, 15, 0}, Settings{660, 7, 2, 31, 0},
        Settings{900, 31, 3, 64, 0}, Settings{230, 2, 4, 1, 0}
    };
    for (std::size_t index = 0; index < settings.size(); ++index) {
        const auto workspace = temp.path / ("ref" + std::to_string(index));
        const auto result = start({workspace, path, plan, settings[index]});
        require(result.metrics.input_rows == 341 && result.metrics.input_batches == 12, "oracle input counters");
        require(expected.str() == exported(workspace), "independent ordered oracle");
    }
}
}

struct SkewFixture {
    fs::path path;
    Schema schema;
    Plan plan;
    std::uint64_t distinct = 0;
    std::uint64_t rows = 0;
};

SkewFixture write_skew_fixture(const fs::path& dir, std::string_view tag,
                               std::uint64_t distinct, std::uint64_t copies)
{
    const Schema schema({{"k", Type::text}, {"v", Type::integer}});
    const std::array group{std::string("k")};
    const std::array expressions{std::string("n=count"), std::string("s=sum:v")};
    const auto plan = Plan::bind(schema, group, expressions);
    const auto path = dir / (std::string("skew-") + std::string(tag) + ".fqbatch");
    BatchWriter writer(path, schema);
    Batch batch(schema);
    std::uint64_t rows = 0;
    for (std::uint64_t group_index = 0; group_index < distinct; ++group_index) {
        const auto key = "g" + std::to_string(group_index);
        // One key carries a dominant share of the rows: the super-wide partition case.
        const auto repeats = group_index == 0 ? copies : 1;
        for (std::uint64_t copy = 0; copy < repeats; ++copy) {
            batch.append(std::array<Cell, 2>{key, static_cast<std::int64_t>(group_index + 1)});
            ++rows;
            if (batch.size() == 97) {
                writer.append(batch);
                batch = Batch(schema);
            }
        }
    }
    if (batch.size() != 0) {
        writer.append(batch);
    }
    static_cast<void>(writer.finish());
    return {path, schema, plan, distinct, rows};
}

void subdivide_suite()
{
    TempDir temp;

    // Salted routing is deterministic per salt and the root salt keeps its contract.
    const auto schema = fixture_schema();
    const auto plan = fixture_plan(schema);
    const auto a = plan.keys().encode(std::array<Cell, 2>{std::string("alpha"), std::int64_t(1)});
    const auto b = plan.keys().encode(std::array<Cell, 2>{std::string("beta"), std::int64_t(2)});
    for (std::uint32_t fanout = 2; fanout <= 32; ++fanout) {
        for (std::uint32_t salt = 0; salt < 4; ++salt) {
            require(subpartition_of(a, fanout, salt) < fanout &&
                    subpartition_of(b, fanout, salt) < fanout, "salted routing stays in range");
            require(subpartition_of(a, fanout, salt) == subpartition_of(a, fanout, salt),
                    "salted routing is deterministic");
        }
        require(subpartition_of(a, fanout, 0) == partition_of(a, fanout),
                "root salt reproduces ingest routing");
    }
    require(subpartition_of(a, 7, 1) != subpartition_of(a, 7, 2) ||
            subpartition_of(a, 7, 1) != subpartition_of(a, 7, 3),
            "alternate salts change routing");

    // Tree domain membership: root, hash levels and range levels compose conjunctively.
    const auto root_partition = partition_of(a, 4);
    RunDomain root{root_partition, 4, {}};
    require(domain_contains(root, a), "root domain contains its key");
    {
        const auto other = root_partition == 0 ? RunDomain{1, 4, {}} : RunDomain{0, 4, {}};
        require(!domain_contains(other, a), "sibling root domain excludes the key");
    }
    TreeLevel hash_level{subpartition_of(a, 3, 2), 3, 2, level_hash, {}, {}};
    const auto hashed = child_domain(root, hash_level);
    require(domain_contains(hashed, a) && hashed.tree.size() == 1, "hash child contains its key");
    TreeLevel wrong_hash{hash_level.partition == 0 ? 1u : hash_level.partition - 1,
                         3, 2, level_hash, {}, {}};
    require(!domain_contains(child_domain(root, wrong_hash), a), "hash child rejects foreign key");
    // Range levels order keys inside their parent; use a fresh root so only the
    // range level decides membership. Select three ordered keys in one root slot.
    std::vector<Key> ordered;
    std::uint32_t anchor = no_partition;
    for (std::uint32_t suffix = 0; anchor == no_partition ||
         (ordered.size() < 3 && suffix < 100000); ++suffix) {
        auto candidate = plan.keys().encode(std::array<Cell, 2>{
            "r" + std::to_string(suffix), std::int64_t(0)});
        const auto slot = partition_of(candidate, 8);
        if (anchor == no_partition) {
            anchor = slot;
        }
        if (slot == anchor) {
            ordered.push_back(std::move(candidate));
        }
    }
    std::ranges::sort(ordered, {}, &Key::bytes);
    require(ordered.size() == 3 && ordered[0] < ordered[1] && ordered[1] < ordered[2],
            "found three ordered keys sharing one root partition");
    require(ordered.size() == 3, "found three ordered keys sharing one root partition");
    const auto range_parent = RunDomain{partition_of(ordered.front(), 8), 8, {}};
    const auto& below = ordered[0];
    const auto& bound = ordered[1];
    const auto& above = ordered[2];
    require(domain_contains(range_parent, below) && domain_contains(range_parent, bound) &&
            domain_contains(range_parent, above), "range fixtures share one root partition");
    TreeLevel upper_piece{1, 2, 0, level_range, bound.bytes, {}};
    const auto upper = child_domain(range_parent, upper_piece);
    require(!domain_contains(upper, below) && domain_contains(upper, bound) &&
            domain_contains(upper, above), "range lower bound is inclusive and order-based");
    TreeLevel lower_piece{0, 2, 0, level_range, {}, bound.bytes};
    const auto lower = child_domain(range_parent, lower_piece);
    require(domain_contains(lower, below) && !domain_contains(lower, bound) &&
            !domain_contains(lower, above), "range piece zero owns keys below the first bound");
    rejects([&] { static_cast<void>(child_domain(RunDomain{no_partition, 4, {}}, hash_level)); },
            "subdivide a global");

    // Range split arithmetic covers every piece, stays monotonic and never empties a piece.
    for (std::uint64_t groups : {std::uint64_t(2), std::uint64_t(3), std::uint64_t(7),
                                 std::uint64_t(100), std::uint64_t(257)}) {
        const std::uint32_t pieces = groups > 8 ? 8u : static_cast<std::uint32_t>(groups);
        std::vector<std::uint64_t> counts(pieces, 0);
        std::uint32_t previous = 0;
        for (std::uint64_t index = 0; index < groups; ++index) {
            const auto piece = range_piece(index, groups, pieces);
            require(piece >= previous && piece < pieces, "range pieces are monotonic and in range");
            previous = piece;
            ++counts[piece];
        }
        for (std::uint32_t piece = 0; piece < pieces; ++piece) {
            require(counts[piece] > 0, "every range piece receives a group");
        }
    }
    rejects([&] { static_cast<void>(range_piece(0, 1, 2)); }, "range split request");

    // A range-level tree domain round-trips through the real spill writer/reader,
    // including rejection of a key that falls outside its interval.
    {
        const auto lower_domain = child_domain(range_parent, lower_piece);
        const auto range_path = temp.path / "range-leaf.fqspill";
        Partial stats(plan);
        stats.rows = 2;
        stats.measures.front() = {2, 9};
        RunWriter writer(range_path, plan, lower_domain);
        writer.append({below, stats});
        const auto range_info = writer.finish();
        require(range_info.domain.tree.size() == 1 &&
                range_info.domain.tree.front().kind == level_range, "range domain is registered");
        RunReader reader(range_path, &plan, range_info);
        require(reader.next()->key == below && !reader.next(), "range leaf reads its one group");
        RunWriter foreign(range_path.string() + ".bad", plan, lower_domain);
        rejects([&] { foreign.append({above, stats}); }, "outside its partition domain");
    }

    // End-to-end skewed external reduction with an enforced per-leaf group cap.
    constexpr std::uint64_t distinct = 60;
    auto skew = write_skew_fixture(temp.path, "wide", distinct, 400);
    const Settings limited{4096, 4, 2, 8, 5};
    const auto tree_result = start({temp.path / "tree", skew.path, skew.plan, limited});
    require(tree_result.metrics.split_tasks > 0 && tree_result.metrics.tree_depth > 0 &&
            tree_result.metrics.leaf_domains > 1, "skewed partition was subdivided");
    const Settings plain{4096, 4, 2, 8, 0};
    const auto flat_result = start({temp.path / "flat", skew.path, skew.plan, plain});
    require(flat_result.metrics.split_tasks == 0, "group-limit zero keeps flat reduction");
    require(tree_result.final == flat_result.final &&
            exported(temp.path / "tree") == exported(temp.path / "flat"),
            "partition tree preserves the global ordered result");

    // Every terminal leaf obeys the cap except a single-group leaf, and the leaf
    // key sets reconstruct the whole key space without overlap.
    const auto catalogue = read_catalogue(temp.path / "tree");
    std::set<std::string> covered;
    std::uint64_t leaf_rows = 0;
    for (const auto& run : catalogue.runs) {
        RunReader reader((temp.path / "tree") / run.file, &catalogue.plan, run.info);
        std::optional<Key> previous;
        std::uint64_t groups = 0;
        while (const auto row = reader.next()) {
            require(!previous || previous.value() < row->key, "leaf groups stay sorted and unique");
            previous = row->key;
            require(domain_contains(run.info.domain, row->key), "leaf group matches its domain");
            require(covered.insert(row->key.bytes).second, "leaf domains are mutually exclusive");
            leaf_rows = add_count(leaf_rows, row->partial.rows);
            ++groups;
        }
        require(groups == run.info.frames.records, "reader group count matches registration");
        require(groups <= limited.group_limit || groups == 1, "leaf group cap with single-group exception");
    }
    require(covered.size() == distinct && leaf_rows == skew.rows,
            "leaf domains are complete over every logical group's partial state");

    // A lone super-wide key always finishes: the table admits one oversize group
    // for forward progress, and the reduce-side single-group guard (exercised by
    // the one-group leaves below) never attempts an empty split.
    auto alone = write_skew_fixture(temp.path, "alone", 1, 500);
    const auto hot = start({temp.path / "hot", alone.path, alone.plan, {200, 2, 2, 4, 1}});
    require(hot.final->records == 1 && hot.metrics.split_tasks == 0,
            "a single wide key terminates without an infinite split");

    // Three groups with two partitions force a shared root; a one-group cap must
    // subdivide it until every leaf holds a single group.
    auto triple = write_skew_fixture(temp.path, "triple", 3, 60);
    const auto split_triple = start({temp.path / "triple", triple.path, triple.plan, {200, 2, 2, 4, 1}});
    require(split_triple.metrics.flushes > 0 && split_triple.metrics.split_tasks > 0 &&
            split_triple.metrics.leaf_domains >= 3 && split_triple.final->records == 3,
            "distinct groups separate down to the one-group cap");

    // Resume after an interrupted tree reduction still yields the same publication.
    const auto interrupted_dir = temp.path / ("interrupted-" + std::to_string(distinct));
    rejects([&] {
        static_cast<void>(start({interrupted_dir, skew.path, skew.plan, limited},
            [](const FaultContext& context) {
                if (context.event == Event::after_merge_write && context.occurrence == 1) {
                    throw std::runtime_error("cancelled reduction write");
                }
            }));
    }, "cancelled reduction write");
    const auto recovered = resume(interrupted_dir);
    require(recovered.final == tree_result.final &&
            exported(interrupted_dir) == exported(temp.path / "tree"),
            "resume rebuilds the same partition-tree result");

    rejects([&] {
        static_cast<void>(start({temp.path / "bad", skew.path, skew.plan, {1024, 1, 2, 4, 3}}));
    }, "at least two partitions");
}

int main(int argc, char** argv)
{
    try {
        const std::map<std::string_view, void (*)()> suites{
            {"column", column_suite}, {"keys", keys_suite}, {"aggregate", aggregate_suite},
            {"spill", spill_suite}, {"lifecycle", lifecycle_suite}, {"oracle", oracle_suite},
            {"subdivide", subdivide_suite}};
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
