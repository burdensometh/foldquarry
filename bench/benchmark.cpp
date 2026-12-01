#include "column/archive.hpp"
#include "schedule/engine.hpp"

#include <array>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <stdexcept>

int main(int argc, char** argv)
{
    using namespace fq;
    try {
        if (argc != 3) {
            throw std::invalid_argument("usage: fq-benchmark NEW_DIRECTORY ROWS");
        }
        const fs::path work = argv[1];
        const auto rows = parse_unsigned(argv[2]);
        if (rows < 512 || rows > 1000000 || !fs::create_directory(work)) {
            throw std::invalid_argument("expected new benchmark directory and 512..1000000 rows");
        }
        const auto data = work / "input.fqbatch";
        const Schema schema({{"k", Type::text}, {"v", Type::integer}});
        const std::array group{std::string("k")};
        const std::array aggregates{std::string("n=count"), std::string("s=sum:v"),
           std::string("a=avg:v"), std::string("n_valid=count:v")};
        const auto plan = Plan::bind(schema, group, aggregates);

        BatchWriter writer(data, schema);
        Batch batch(schema);
        for (std::uint64_t index = 0; index < rows; ++index) {
            Cell key = std::string("hot");
            if (index % 181 == 0) {
                key = std::string("wide-") + std::string(1024, 'w') + std::to_string(index % 13);
            } else if (index % 41 == 0) {
                key = std::monostate{};
            } else if (index % 5 == 0) {
                key = std::string("cold-") + std::to_string(index % 251);
            }
            const auto measure = index % 17 ? Cell(static_cast<std::int64_t>(index % 97) - 48) : Cell{};
            batch.append(std::array<Cell, 2>{std::move(key), measure});
            if (batch.size() == 512) {
                writer.append(batch);
                batch = Batch(schema);
            }
        }
        if (batch.size() != 0) {
            writer.append(batch);
        }
        const auto input = writer.finish();
        std::optional<FrameSummary> previous;
        std::cout << "rows=" << rows << " batches=" << input.records << " workload=skew-null-wide\n";
        for (const auto& [label, bytes] : std::array{
                std::pair{"memory", std::uint64_t(2 << 20)}, std::pair{"external", std::uint64_t(8192)}}) {
            const auto before = std::chrono::steady_clock::now();
            const auto result = start({work / label, data, plan, {bytes, 8, 4, 64}});
            const std::chrono::duration<double, std::milli> elapsed = std::chrono::steady_clock::now() - before;
            if (previous && previous != result.final) {
                throw std::runtime_error("high and low budgets produced different results");
            }
            if ((label == std::string_view("memory")) != result.runs.empty()) {
                throw std::runtime_error("workload did not take the intended path");
            }
            previous = result.final;
            std::cout << label << " ms=" << std::fixed << std::setprecision(2) << elapsed.count()
                << " rows_per_second=" << rows * 1000.0 / elapsed.count()
                << " table_peak=" << result.metrics.table_peak
                << " table_probes=" << result.metrics.table_probes
                << " runs=" << result.runs.size()
                << " passes=" << result.metrics.passes
                << " runs_read=" << result.metrics.merge.input_bytes
                << " groups=" << result.final->records
                << " digest=" << hex_digest(result.final->digest) << '\n';
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
