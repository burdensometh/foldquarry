#include "spill/file.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace fq {
namespace {
[[noreturn]] void fail(std::string_view operation, const fs::path& path, int code = errno)
{
    throw std::system_error(code, std::generic_category(), std::string(operation) + " " + path.string());
}

int open_read(const fs::path& path)
{
    const auto fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) {
        fail("open", path);
    }
    struct stat status {};
    if (::fstat(fd, &status) < 0) {
        const auto code = errno;
        ::close(fd);
        fail("fstat", path, code);
    }
    if (!S_ISREG(status.st_mode)) {
        ::close(fd);
        throw std::runtime_error("expected regular file: " + path.string());
    }
    return fd;
}

struct FileStamp {
    std::uint64_t bytes;
    timespec modified;
    timespec changed;
};

FileStamp read_stamp(int fd, const fs::path& path)
{
    struct stat status {};
    if (::fstat(fd, &status) < 0) {
        fail("fstat", path);
    }
    if (status.st_size < 0) {
        throw std::runtime_error("file size is negative: " + path.string());
    }
    return {static_cast<std::uint64_t>(status.st_size), status.st_mtim, status.st_ctim};
}

bool same_time(timespec left, timespec right) noexcept
{
    return left.tv_sec == right.tv_sec && left.tv_nsec == right.tv_nsec;
}

std::size_t read_at(int fd, const fs::path& path, std::span<char> buffer, off_t offset)
{
    for (;;) {
        const auto got = ::pread(fd, buffer.data(), buffer.size(), offset);
        if (got >= 0) {
            return static_cast<std::size_t>(got);
        }
        if (errno != EINTR) {
            fail("pread", path);
        }
    }
}

FileIdentity identify(int fd, const fs::path& path)
{
    const auto before = read_stamp(fd, path);
    std::array<char, 64 * 1024> scratch{};
    Digest checksum;
    std::uint64_t position = 0;
    while (position < before.bytes) {
        const auto limit = std::min<std::uint64_t>(scratch.size(), before.bytes - position);
        const auto got = read_at(fd, path, std::span<char>(scratch).first(checked_size(limit)),
                                 static_cast<off_t>(position));
        if (got == 0) {
            throw std::runtime_error("short read while measuring file identity: " + path.string());
        }
        checksum.add(std::string_view(scratch.data(), got));
        position = add_count(position, got);
    }
    const auto after = read_stamp(fd, path);
    if (before.bytes != after.bytes || !same_time(before.modified, after.modified) ||
        !same_time(before.changed, after.changed)) {
        throw std::runtime_error("file changed while measuring identity: " + path.string());
    }
    return {position, checksum.value()};
}

void sync_fd(int fd, const fs::path& path)
{
    while (::fsync(fd) < 0) {
        if (errno != EINTR) {
            fail("fsync", path);
        }
    }
}

FileIdentity transfer(const fs::path& input, StagedFile& output)
{
    FileReader reader(input);
    std::array<char, 64 * 1024> buffer{};
    Digest checksum;
    for (;;) {
        const auto count = reader.some(buffer);
        if (count == 0) {
            const FileIdentity copied{reader.position(), checksum.value()};
            if (reader.fingerprint() != copied) {
                throw std::runtime_error("source changed while sealing input: " + input.string());
            }
            return copied;
        }
        const std::string_view data(buffer.data(), count);
        checksum.add(data);
        output.write(data);
    }
}
}

FileReader::FileReader(const fs::path& path) : path_(path), fd_(open_read(path))
{
}

FileReader::~FileReader()
{
    ::close(fd_);
}

std::size_t FileReader::some(std::span<char> buffer)
{
    for (;;) {
        const auto count = ::read(fd_, buffer.data(), buffer.size());
        if (count >= 0) {
            const auto bytes = static_cast<std::size_t>(count);
            position_ = add_count(position_, bytes);
            return bytes;
        }
        if (errno != EINTR) {
            fail("read", path_);
        }
    }
}

std::string FileReader::exact(std::size_t count)
{
    std::string data(count, '\0');
    std::span<char> remaining(data);
    while (!remaining.empty()) {
        const auto got = some(remaining);
        if (got == 0) {
            throw std::runtime_error("unexpected EOF: " + path_.string());
        }
        remaining = remaining.subspan(got);
    }
    return data;
}

std::uint64_t FileReader::position() const noexcept
{
    return position_;
}

void FileReader::seek(std::uint64_t position)
{
    if (position > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
        throw std::overflow_error("file offset out of range");
    }
    for (;;) {
        if (::lseek(fd_, static_cast<off_t>(position), SEEK_SET) >= 0) {
            position_ = position;
            return;
        }
        if (errno != EINTR) {
            fail("seek", path_);
        }
    }
}

const fs::path& FileReader::path() const noexcept
{
    return path_;
}

FileIdentity FileReader::fingerprint() const
{
    return identify(fd_, path_);
}

StagedFile::StagedFile(fs::path target) : target_(std::move(target))
{
    auto pattern = target_.string() + ".pending.XXXXXX";
    fd_ = ::mkostemp(pattern.data(), O_CLOEXEC);
    if (fd_ < 0) {
        fail("create candidate for", target_);
    }
    pending_ = pattern;
}

StagedFile::~StagedFile()
{
    if (fd_ >= 0) {
        ::close(fd_);
    }
    if (!renamed_) {
        ::unlink(pending_.c_str());
    }
}

void StagedFile::write(std::string_view data)
{
    if (sealed_) {
        throw std::logic_error("cannot write sealed file");
    }
    while (!data.empty()) {
        const auto count = ::write(fd_, data.data(), data.size());
        if (count > 0) {
            const auto bytes = static_cast<std::size_t>(count);
            bytes_ = add_count(bytes_, bytes);
            data.remove_prefix(bytes);
        } else if (count == 0) {
            fail("zero-byte write", pending_, EIO);
        } else if (errno != EINTR) {
            fail("write", pending_);
        }
    }
}

void StagedFile::seal()
{
    if (sealed_) {
        return;
    }
    sync_fd(fd_, pending_);
    const auto fd = std::exchange(fd_, -1);
    if (::close(fd) < 0) {
        fail("close", pending_);
    }
    sealed_ = true;
}

void StagedFile::publish()
{
    if (renamed_) {
        throw std::logic_error("candidate already published");
    }
    seal();
    if (::rename(pending_.c_str(), target_.c_str()) < 0) {
        fail("rename", target_);
    }
    renamed_ = true;
    sync_directory(target_.has_parent_path() ? target_.parent_path() : fs::path("."));
}

std::uint64_t StagedFile::bytes() const noexcept
{
    return bytes_;
}

WorkspaceLock::WorkspaceLock(const fs::path& root)
{
    const auto path = root / ".lock";
    fd_ = ::open(path.c_str(), O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_RDWR, 0600);
    if (fd_ < 0) {
        fail("open workspace lock", path);
    }
    struct stat status {};
    if (::fstat(fd_, &status) < 0 || !S_ISREG(status.st_mode)) {
        ::close(fd_);
        throw std::runtime_error("workspace lock is not a regular file: " + path.string());
    }
    if (::flock(fd_, LOCK_EX | LOCK_NB) < 0) {
        const auto code = errno;
        ::close(fd_);
        fail("acquire workspace lock", path, code);
    }
}

WorkspaceLock::~WorkspaceLock()
{
    ::close(fd_);
}

void sync_directory(const fs::path& dir)
{
    const auto fd = ::open(dir.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY);
    if (fd < 0) {
        fail("open directory", dir);
    }
    try {
        sync_fd(fd, dir);
    } catch (...) {
        ::close(fd);
        throw;
    }
    ::close(fd);
}

FileIdentity copy_sealed(const fs::path& input, const fs::path& output)
{
    StagedFile file(output);
    const auto identity = transfer(input, file);
    file.publish();
    return identity;
}

FileIdentity file_identity(const fs::path& input)
{
    return FileReader(input).fingerprint();
}
}
