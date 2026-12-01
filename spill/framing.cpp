#include "spill/framing.hpp"

#include <array>
#include <stdexcept>
#include <utility>

namespace fq {
namespace {
constexpr std::uint32_t kFrameVersionV1 = 1;
constexpr std::size_t magic_width = 8;

std::string read_checked(FileReader& file, std::uint32_t count)
{
    if (count > max_record_bytes) {
        throw std::runtime_error("invalid frame length: " + file.path().string());
    }
    auto payload = file.exact(count);
    auto tag = file.exact(8);
    if (Decoder(tag).u64() != digest(payload)) {
        throw std::runtime_error("frame digest mismatch: " + file.path().string());
    }
    return payload;
}

std::string frame_prefix(std::size_t length)
{
    if (length > max_record_bytes) {
        throw std::length_error("frame exceeds v1 limit");
    }
    Encoder fields;
    fields.u32(static_cast<std::uint32_t>(length));
    return fields.bytes();
}
}

FrameWriter::FrameWriter(fs::path path, std::string_view magic, std::string_view header,
                         std::uint32_t version)
    : file_(std::move(path))
{
    if (magic.size() != magic_width) {
        throw std::logic_error("frame magic requires eight bytes");
    }
    Encoder fields;
    fields.raw(magic);
    fields.u32(version);
    fields.raw(frame_prefix(header.size()));
    file_.write(fields.bytes());
    file_.write(header);
    Encoder checksum;
    checksum.u64(fq::digest(header));
    file_.write(checksum.bytes());
    digest_.add(header);
}

void FrameWriter::append(std::string_view record)
{
    if (sealed_ || record.empty()) {
        throw std::logic_error("invalid frame append");
    }
    auto prefix = frame_prefix(record.size());
    Encoder check;
    check.u64(fq::digest(record));
    file_.write(prefix);
    file_.write(record);
    file_.write(check.bytes());
    digest_.add(prefix);
    digest_.add(record);
    records_ = add_count(records_, 1);
}

FrameSummary FrameWriter::seal()
{
    if (!sealed_) {
        Encoder trailer;
        trailer.u32(0);
        trailer.u64(records_);
        trailer.u64(digest_.value());
        file_.write(trailer.bytes());
        file_.seal();
        sealed_ = true;
    }
    return {records_, digest_.value(), file_.bytes()};
}

FrameSummary FrameWriter::publish()
{
    const auto summary = seal();
    file_.publish();
    return summary;
}

FrameReader::FrameReader(const fs::path& path, std::string_view magic) : file_(path)
{
    if (magic.size() != magic_width || file_.exact(magic_width) != magic) {
        throw std::runtime_error("unexpected v1 magic: " + path.string());
    }
    magic_ = std::string(magic);
    const auto fields = file_.exact(8);
    Decoder decoder(fields);
    version_ = decoder.u32();
    if (version_ != kFrameVersionV1) {
        throw std::runtime_error("unsupported format version: " + path.string());
    }
    header_ = read_checked(file_, decoder.u32());
    digest_.add(header_);
    begin_ = file_.position();
}

FrameReader::FrameReader(const fs::path& path, std::span<const std::string_view> magics)
    : file_(path)
{
    if (magics.empty()) {
        throw std::logic_error("FrameReader requires at least one accepted magic");
    }
    const auto observed = file_.exact(magic_width);
    bool matched = false;
    for (const auto candidate : magics) {
        if (candidate.size() == magic_width && observed == candidate) {
            magic_ = std::string(candidate);
            matched = true;
            break;
        }
    }
    if (!matched) {
        throw std::runtime_error("unexpected frame magic: " + path.string());
    }
    const auto fields = file_.exact(8);
    Decoder decoder(fields);
    version_ = decoder.u32();
    const auto header_length = decoder.u32();
    header_ = read_checked(file_, header_length);
    digest_.add(header_);
    begin_ = file_.position();
}

std::string_view FrameReader::magic() const noexcept
{
    return magic_;
}

std::uint32_t FrameReader::version() const noexcept
{
    return version_;
}

const std::string& FrameReader::header() const noexcept
{
    return header_;
}

std::optional<std::string> FrameReader::next()
{
    if (ended_) {
        return std::nullopt;
    }
    const auto prefix = file_.exact(4);
    const auto length = Decoder(prefix).u32();
    if (length != 0) {
        auto record = read_checked(file_, length);
        digest_.add(prefix);
        digest_.add(record);
        records_ = add_count(records_, 1);
        return record;
    }
    const auto trailer = file_.exact(16);
    Decoder decoded(trailer);
    if (decoded.u64() != records_ || decoded.u64() != digest_.value()) {
        throw std::runtime_error("frame trailer mismatch: " + file_.path().string());
    }
    std::array<char, 1> trailing{};
    if (file_.some(trailing) != 0) {
        throw std::runtime_error("bytes after v1 trailer: " + file_.path().string());
    }
    ended_ = true;
    return std::nullopt;
}

FrameSummary FrameReader::summary() const
{
    if (!ended_) {
        throw std::logic_error("frame has not reached a verified trailer");
    }
    return {records_, digest_.value(), file_.position()};
}

const fs::path& FrameReader::path() const noexcept
{
    return file_.path();
}

FramePosition FrameReader::cursor() const
{
    if (ended_) {
        throw std::logic_error("cannot checkpoint after v1 trailer");
    }
    return {file_.position(), records_, digest_.value()};
}

FileIdentity FrameReader::fingerprint() const
{
    return file_.fingerprint();
}

void FrameReader::seek_verified(FramePosition position)
{
    if (position.offset < begin_ || (position.offset == begin_) != (position.records == 0) ||
        (position.records == 0 && position.prefix != digest(header_)) ||
        position.records > (position.offset - begin_) / 13) {
        throw std::runtime_error("invalid v1 frame checkpoint");
    }
    file_.seek(position.offset);
    records_ = position.records;
    digest_ = Digest(position.prefix);
    ended_ = false;
}

}
