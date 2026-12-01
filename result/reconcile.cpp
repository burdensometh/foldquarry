#include "result/reconcile.hpp"

#include "column/archive.hpp"
#include "column/text.hpp"

#include <algorithm>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
struct RefRow {
    std::vector<Cell> cells;
};

int compare_text(std::string_view left, std::string_view right)
{
    const auto compare_unsigned = [](char a, char b) {
        return static_cast<unsigned char>(a) <=> static_cast<unsigned char>(b);
    };
    const auto order = std::lexicographical_compare_three_way(
        left.begin(), left.end(), right.begin(), right.end(), compare_unsigned);
    if (order < 0) {
        return -1;
    }
    return order > 0 ? 1 : 0;
}

int compare_cells(const Cell& left, const Cell& right)
{
    if (left.index() != right.index()) {
        return left.index() < right.index() ? -1 : 1;
    }
    if (const auto* a = std::get_if<std::int64_t>(&left)) {
        const auto b = std::get<std::int64_t>(right);
        if (*a < b) {
            return -1;
        }
        return *a > b ? 1 : 0;
    }
    if (const auto* a = std::get_if<std::string>(&left)) {
        return compare_text(*a, std::get<std::string>(right));
    }
    return 0;
}

class Projection {
public:
    explicit Projection(const Plan& plan) : fields_(plan.keys().fields()),
        key_width_(fields_.size())
    {
        for (const auto& expression : plan.expressions()) {
            if (!expression.field) {
                slots_.push_back(std::nullopt);
                continue;
            }
            const auto found = std::ranges::find(fields_, *expression.field);
            if (found == fields_.end()) {
                slots_.push_back(fields_.size());
                fields_.push_back(*expression.field);
            } else {
                slots_.push_back(static_cast<std::size_t>(found - fields_.begin()));
            }
        }
    }

    [[nodiscard]] RefRow row(const Batch& source, std::size_t index) const
    {
        RefRow result;
        result.cells.reserve(fields_.size());
        for (const auto field : fields_) {
            result.cells.push_back(source.column(field).at(index));
        }
        return result;
    }

    [[nodiscard]] std::span<const Cell> key(const RefRow& row) const
    {
        return std::span<const Cell>(row.cells).first(key_width_);
    }

    [[nodiscard]] const Cell& value(const RefRow& row, std::size_t output) const
    {
        return row.cells.at(slots_.at(output).value());
    }

    [[nodiscard]] int compare(const RefRow& left, const RefRow& right) const
    {
        for (std::size_t field = 0; field < key_width_; ++field) {
            const auto ordering = compare_cells(left.cells[field], right.cells[field]);
            if (ordering != 0) {
                return ordering;
            }
        }
        return 0;
    }

private:
    std::vector<std::size_t> fields_;
    std::size_t key_width_;
    std::vector<std::optional<std::size_t>> slots_;
};

struct RefTotal {
    std::uint64_t count = 0;
    Wide sum = 0;
};

class RefAggregate {
public:
    RefAggregate(const Plan& plan, const Projection& projection)
        : plan_(plan), projection_(projection), totals_(plan.expressions().size())
    {
    }

    void add(const RefRow& row)
    {
        ++rows_;
        for (std::size_t index = 0; index < totals_.size(); ++index) {
            const auto& expression = plan_.expressions()[index];
            if (expression.operation == Operation::count_all) {
                continue;
            }
            const auto& value = projection_.value(row, index);
            if (std::holds_alternative<std::monostate>(value)) {
                continue;
            }
            auto& total = totals_[index];
            ++total.count;
            if (expression.operation != Operation::count) {
                total.sum += static_cast<Wide>(std::get<std::int64_t>(value));
            }
        }
    }

    [[nodiscard]] Value value(std::size_t index) const
    {
        const auto& total = totals_.at(index);
        const auto operation = plan_.expressions().at(index).operation;
        if (operation == Operation::count_all) {
            return rows_;
        }
        if (operation == Operation::count) {
            return total.count;
        }
        if (total.count == 0) {
            return std::monostate{};
        }
        if (operation == Operation::sum) {
            return total.sum;
        }
        const auto residual = total.sum % static_cast<Wide>(total.count);
        const auto remainder = static_cast<std::uint64_t>(residual < 0 ? -residual : residual);
        const auto divisor = std::gcd(total.count, remainder);
        return Fraction{total.sum / static_cast<Wide>(divisor), total.count / divisor};
    }

private:
    const Plan& plan_;
    const Projection& projection_;
    std::vector<RefTotal> totals_;
    std::uint64_t rows_ = 0;
};

std::uint64_t projected_charge(const RefRow& row)
{
    auto total = static_cast<std::uint64_t>(row.cells.capacity()) * sizeof(Cell);
    for (const auto& cell : row.cells) {
        if (const auto* value = std::get_if<std::string>(&cell)) {
            total = add_count(total, value->capacity() + 1);
        }
    }
    return total;
}

struct Reference {
    std::uint64_t batches = 0;
    std::uint64_t projected = 0;
    std::vector<RefRow> rows;
};

Reference read_reference(const fs::path& path, const Catalogue& catalogue,
                         const Projection& projection, const ReconcileLimits& limits)
{
    if (catalogue.metrics.input_rows > limits.rows ||
        catalogue.metrics.input_rows * sizeof(RefRow) > limits.projected_bytes) {
        throw std::length_error("reconciliation exceeds declared row or projection limit");
    }
    BatchReader reader(path);
    if (reader.fingerprint() != catalogue.input) {
        throw std::runtime_error("sealed input changed before reconciliation");
    }
    if (reader.schema() != catalogue.plan.schema()) {
        throw std::runtime_error("reference input schema does not match published plan");
    }
    Reference result;
    result.rows.reserve(checked_size(catalogue.metrics.input_rows));
    result.projected = result.rows.capacity() * sizeof(RefRow);
    while (const auto batch = reader.next()) {
        result.batches = add_count(result.batches, 1);
        if (batch->size() > catalogue.metrics.input_rows - result.rows.size()) {
            throw std::runtime_error("sealed input exceeds registered row count");
        }
        for (std::size_t row = 0; row < batch->size(); ++row) {
            auto projected = projection.row(*batch, row);
            result.projected = add_count(result.projected, projected_charge(projected));
            if (result.projected > limits.projected_bytes) {
                throw std::length_error("reconciliation exceeds projection byte limit");
            }
            result.rows.push_back(std::move(projected));
        }
    }
    if (result.rows.size() != catalogue.metrics.input_rows ||
        result.batches != catalogue.metrics.input_batches) {
        throw std::runtime_error("reference input does not match registered counts");
    }
    std::ranges::sort(result.rows, [&projection](const RefRow& a, const RefRow& b) {
        return projection.compare(a, b) < 0;
    });
    return result;
}

std::string key_context(std::span<const Cell> key)
{
    std::string message = "[";
    for (std::size_t index = 0; index < key.size(); ++index) {
        if (index != 0) {
            message += ", ";
        }
        auto cell = cell_text(key[index]);
        if (cell.size() > 48) {
            cell.resize(48);
            cell += "...";
        }
        message += cell;
    }
    return message + "]";
}

void compare_group(ResultReader& result, std::size_t level, std::span<const Cell> key,
                   const RefAggregate& reference)
{
    const auto observed = result.next();
    if (!observed) {
        throw std::runtime_error("published result is missing expected key " + key_context(key));
    }
    if (observed->level != level) {
        throw std::runtime_error("published rollup level " + std::to_string(observed->level) +
                                 " differs from expected level " + std::to_string(level));
    }
    const auto decoded = result.plan().keys().decode_level(observed->key, level);
    if (!std::ranges::equal(key, decoded)) {
        throw std::runtime_error("published key " + key_context(decoded) +
                                 " differs from reference " + key_context(key));
    }
    for (std::size_t index = 0; index < observed->values.size(); ++index) {
        const auto expected = reference.value(index);
        if (expected != observed->values[index]) {
            throw std::runtime_error("aggregate " + result.plan().outputs()[index].name +
                " differs for key " + key_context(key) + " (expected " + value_text(expected) +
                ", observed " + value_text(observed->values[index]) + ")");
        }
    }
}

// Builds the expected rows for one rollup level from the sorted reference rows. Each level
// is an independent grouping over its prefix, so subtotals are computed from raw rows only.
std::uint64_t compare_level(const Reference& reference, const Plan& plan,
                            const Projection& projection, ResultReader& observed, std::size_t level)
{
    std::uint64_t groups = 0;
    for (std::size_t first = 0; first < reference.rows.size();) {
        RefAggregate aggregate(plan, projection);
        std::size_t next = first;
        auto same_prefix = [&](const RefRow& candidate) {
            for (std::size_t field = 0; field < level; ++field) {
                if (compare_cells(reference.rows[first].cells[field], candidate.cells[field]) != 0) {
                    return false;
                }
            }
            return true;
        };
        while (next < reference.rows.size() && same_prefix(reference.rows[next])) {
            aggregate.add(reference.rows[next]);
            ++next;
        }
        const auto key = std::span<const Cell>(reference.rows[first].cells).first(level);
        compare_group(observed, level, key, aggregate);
        ++groups;
        first = next;
    }
    return groups;
}

std::uint64_t compare_all(const Reference& reference, const Plan& plan,
                          const Projection& projection, ResultReader& observed)
{
    if (plan.rollup()) {
        const auto width = plan.keys().fields().size();
        std::uint64_t groups = 0;
        if (reference.rows.empty()) {
            compare_group(observed, 0, {}, RefAggregate(plan, projection));
            return 1;
        }
        for (std::size_t level = 0; level <= width; ++level) {
            groups = add_count(groups, compare_level(reference, plan, projection, observed, level));
        }
        return groups;
    }
    if (reference.rows.empty() && plan.keys().fields().empty()) {
        compare_group(observed, 0, {}, RefAggregate(plan, projection));
        return 1;
    }
    std::uint64_t groups = 0;
    for (std::size_t first = 0; first < reference.rows.size();) {
        const auto& pivot = reference.rows[first];
        RefAggregate aggregate(plan, projection);
        std::size_t next = first;
        do {
            aggregate.add(reference.rows[next]);
            ++next;
        } while (next < reference.rows.size() && projection.compare(pivot, reference.rows[next]) == 0);
        compare_group(observed, plan.keys().fields().size(), projection.key(pivot), aggregate);
        ++groups;
        first = next;
    }
    return groups;
}
}

void ReconcileLimits::validate() const
{
    constexpr std::uint64_t max_rows = 1000000;
    constexpr std::uint64_t max_bytes = 2ULL * 1024U * 1024U * 1024U;
    if (rows == 0 || rows > max_rows || projected_bytes == 0 || projected_bytes > max_bytes) {
        throw std::invalid_argument("reconciliation limits must be positive and at most 1000000 rows / 2 GiB");
    }
}

Reconciliation reconcile(const fs::path& workspace, const ReconcileLimits& limits)
{
    limits.validate();
    const auto catalogue = read_catalogue(workspace);
    if (!catalogue.final) {
        throw std::runtime_error("reconciliation requires a published result");
    }
    const auto& plan = catalogue.plan;
    const Projection projection(plan);
    const auto expected = read_reference(workspace / input_name, catalogue, projection, limits);
    ResultReader observed(workspace / result_name);
    if (observed.plan().descriptor() != plan.descriptor()) {
        throw std::runtime_error("published result layout does not match reference plan");
    }
    const auto groups = compare_all(expected, plan, projection, observed);
    if (const auto extra = observed.next()) {
        throw std::runtime_error("unexpected published group " +
            key_context(plan.keys().decode(extra->key)));
    }
    const auto frame = observed.summary();
    if (frame != *catalogue.final) {
        throw std::runtime_error("published result identity changed");
    }
    return {expected.rows.size(), expected.batches, groups, expected.projected, frame};
}
}
