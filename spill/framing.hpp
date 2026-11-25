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
    FrameWriter(fs::path path, std::string_view magic, std::string_view header);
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
    FrameReader(const fs::path& path, std::string_view magic);
    [[nodiscard]] const std::string& header() const noexcept;
    [[nodiscard]] std::optional<std::string> next();
    [[nodiscard]] const fs::path& path() const noexcept;
    [[nodiscard]] FrameSummary summary() const;
    [[nodiscard]] FramePosition cursor() const;
    [[nodiscard]] FileIdentity fingerprint() const;
    // The caller must first verify the original file identity.
    void seek_verified(FramePosition position);
private:
    FileReader file_;
    std::string header_;
    Digest digest_;
    std::uint64_t records_ = 0;
    std::uint64_t begin_ = 0;
    bool ended_ = false;
};
}
