#pragma once

#include "column/batch.hpp"
#include "spill/framing.hpp"

#include <iosfwd>

namespace fq {
constexpr std::string_view batch_magic = "FQBATCH1";

class BatchWriter {
public:
    BatchWriter(const fs::path& path, Schema schema);
    void append(const Batch& batch);
    [[nodiscard]] FrameSummary finish();
private:
    Schema schema_;
    FrameWriter writer_;
};

class BatchReader {
public:
    explicit BatchReader(const fs::path& path);
    [[nodiscard]] const Schema& schema() const noexcept;
    [[nodiscard]] std::optional<Batch> next();
    [[nodiscard]] FrameSummary summary() const;
    [[nodiscard]] FramePosition cursor() const;
    [[nodiscard]] FileIdentity fingerprint() const;
    void seek_verified(FramePosition position);
private:
    FrameReader reader_;
    Schema schema_;
};

struct InputStats {
    std::uint64_t batches = 0;
    std::uint64_t rows = 0;
    FrameSummary frame;
};

// On-disk encoding of a text column within one batch record.
enum class TextEncoding : std::uint8_t { plain = 0, dictionary = 1 };

[[nodiscard]] InputStats pack_tsv(std::istream& input, const fs::path& output, std::size_t batch_rows,
                                  TextEncoding encoding = TextEncoding::plain);
[[nodiscard]] InputStats unpack_tsv(const fs::path& input, std::ostream& output);
}
