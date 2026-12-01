#pragma once

#include "spill/file.hpp"

namespace fq {
struct FrameSummary {
    std::uint64_t records{};
    std::uint64_t digest{};
    std::uint64_t bytes{};
    friend bool operator==(const FrameSummary&, const FrameSummary&) = default;
};

struct FramePosition {
    std::uint64_t offset;
    std::uint64_t records;
    std::uint64_t prefix;
    friend bool operator==(const FramePosition&, const FramePosition&) = default;
};

class FrameWriter {
public:
    FrameWriter(fs::path path, std::string_view magic, std::string_view header,
                std::uint32_t version = 1);
    void append(std::string_view record);
    [[nodiscard]] FrameSummary seal();
    [[nodiscard]] FrameSummary publish();
private:
    StagedFile file_;
    Digest digest_;
    std::uint64_t records_ = 0;
    bool sealed_ = false;
};

class FrameReader {
public:
    // Strict single-kind reader: the magic must match and the frame version
    // must be the v1 contract version (1).
    FrameReader(const fs::path& path, std::string_view magic);
    // Auto-detecting reader: the leading eight-byte kind must be one of the
    // accepted magics; the matched kind and frame version are exposed.
    FrameReader(const fs::path& path, std::span<const std::string_view> magics);
    [[nodiscard]] const std::string& header() const noexcept;
    [[nodiscard]] std::optional<std::string> next();
    [[nodiscard]] const fs::path& path() const noexcept;
    [[nodiscard]] FrameSummary summary() const;
    [[nodiscard]] FramePosition cursor() const;
    [[nodiscard]] FileIdentity fingerprint() const;
    [[nodiscard]] std::string_view magic() const noexcept;
    [[nodiscard]] std::uint32_t version() const noexcept;
    // The caller must first verify the original file identity.
    void seek_verified(FramePosition position);
private:
    FileReader file_;
    std::string magic_;
    std::uint32_t version_ = 1;
    std::string header_;
    Digest digest_;
    std::uint64_t records_ = 0;
    std::uint64_t begin_ = 0;
    bool ended_ = false;
};
}
