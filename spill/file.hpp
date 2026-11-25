#pragma once

#include "spill/bytes.hpp"

#include <filesystem>
#include <optional>

namespace fq {
namespace fs = std::filesystem;

struct FileIdentity {
    std::uint64_t bytes{};
    std::uint64_t digest{};
    friend bool operator==(const FileIdentity&, const FileIdentity&) = default;
};

class FileReader {
public:
    explicit FileReader(const fs::path& path);
    ~FileReader();
    FileReader(const FileReader&) = delete;
    FileReader& operator=(const FileReader&) = delete;
    [[nodiscard]] std::size_t some(std::span<char> buffer);
    [[nodiscard]] std::string exact(std::size_t count);
    void seek(std::uint64_t position);
    [[nodiscard]] std::uint64_t position() const noexcept;
    [[nodiscard]] const fs::path& path() const noexcept;
    [[nodiscard]] FileIdentity fingerprint() const;
private:
    fs::path path_;
    int fd_;
    std::uint64_t position_ = 0;
};

class StagedFile {
public:
    explicit StagedFile(fs::path target);
    ~StagedFile();
    StagedFile(const StagedFile&) = delete;
    StagedFile& operator=(const StagedFile&) = delete;
    void write(std::string_view data);
    void seal();
    void publish();
    [[nodiscard]] std::uint64_t bytes() const noexcept;
private:
    fs::path target_;
    fs::path pending_;
    int fd_ = -1;
    std::uint64_t bytes_ = 0;
    bool sealed_ = false;
    bool renamed_ = false;
};

class WorkspaceLock {
public:
    explicit WorkspaceLock(const fs::path& root);
    ~WorkspaceLock();
    WorkspaceLock(const WorkspaceLock&) = delete;
    WorkspaceLock& operator=(const WorkspaceLock&) = delete;
private:
    int fd_;
};

void sync_directory(const fs::path& dir);
[[nodiscard]] FileIdentity copy_sealed(const fs::path& input, const fs::path& output);
[[nodiscard]] FileIdentity file_identity(const fs::path& input);
}
