/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/nimble/nimble_tablet_reader.h"

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/fs/file_system.h"

namespace paimon::nimble {

namespace {

/// Bytes first read from the end of the file at open, like Parquet's default footer read size:
/// enough for the postscript, the footer and the metadata sections of most files. Later reads take
/// what the tail covers from it, so a file no larger is read once, while a selective read of a
/// larger file does not pay for data it skips.
constexpr uint64_t kSpeculativeTailSize = 64 * 1024;
/// The tail grows, one read each, to the footer and then to the metadata sections that end the
/// file, adjacent to each other, while it stays within this size. Sections further away are read
/// when they are needed.
constexpr uint64_t kMaxTailSize = 8 * 1024 * 1024;
/// Streams of a stripe separated by at most this many bytes are fetched with one read. Matches
/// the default maximum coalesce distance of the reference reader.
constexpr uint64_t kCoalesceGap = 512 * 1024;
/// Coalesced reads stop growing at this size, Parquet's default range size limit, so one read
/// does not buffer a stripe's projected streams whole however close they lie. A larger stream is
/// still read in one piece.
constexpr uint64_t kMaxCoalescedReadSize = 32 * 1024 * 1024;

/// `result`, or its error with the name of the metadata section it failed on. The status code is
/// kept, so an I/O error still reads as one.
template <typename T>
Result<T> InSection(Result<T> result, std::string_view section) {
    if (result.ok()) {
        return result;
    }
    return result.status().WithMessage("Nimble section '", section,
                                       "': ", result.status().message());
}

}  // namespace

Result<std::unique_ptr<TabletReader>> TabletReader::Open(
    const std::shared_ptr<InputStream>& input) {
    if (input == nullptr) {
        return Status::Invalid("Nimble reader input stream is nullptr");
    }
    std::unique_ptr<TabletReader> reader(new TabletReader(input));
    Status status = reader->Init();
    if (!status.ok()) {
        return status.WithMessage("Nimble file ", reader->FileUri(), ": ", status.message());
    }
    return reader;
}

Result<std::string> TabletReader::ReadRange(uint64_t file_offset, uint64_t size) const {
    if (file_offset > file_size_ || size > file_size_ - file_offset) {
        return Status::Invalid("corrupt Nimble file: range [", file_offset, ", ",
                               file_offset + size, ") exceeds the file size ", file_size_);
    }
    // Bytes the tail read when the file was opened already holds are taken from it rather than
    // read again, so a small file is read once.
    const uint64_t end = file_offset + size;
    const uint64_t read_end =
        !tail_.empty() && end > tail_offset_ ? std::max(file_offset, tail_offset_) : end;
    std::string buffer(static_cast<size_t>(read_end - file_offset), '\0');
    uint64_t done = 0;
    while (done < buffer.size()) {
        PAIMON_ASSIGN_OR_RAISE(
            int64_t read,
            input_->Read(buffer.data() + done, static_cast<int64_t>(buffer.size() - done),
                         static_cast<int64_t>(file_offset + done)));
        if (read <= 0) {
            return Status::IOError("unexpected end of Nimble file at offset ", file_offset + done);
        }
        // Counted as each read returns, so bytes read before a short read ends in an error, and
        // read again on a retry, are counted too, like every byte the input returns.
        input_stream_bytes_.fetch_add(static_cast<uint64_t>(read), std::memory_order_relaxed);
        done += static_cast<uint64_t>(read);
    }
    if (read_end < end) {
        buffer.append(tail_, static_cast<size_t>(read_end - tail_offset_),
                      static_cast<size_t>(end - read_end));
    }
    return buffer;
}

Result<std::string> TabletReader::ReadSection(const MetadataSection& section) const {
    if (section.offset > file_size_ || section.size > file_size_ - section.offset) {
        return Status::Invalid("corrupt Nimble file: metadata section exceeds the file");
    }
    PAIMON_ASSIGN_OR_RAISE(std::string bytes, ReadRange(section.offset, section.size));
    if (section.compression == CompressionType::kUncompressed) {
        return bytes;
    }
    return Decompress(section.compression, bytes);
}

Result<std::optional<std::string>> TabletReader::ReadOptionalSection(std::string_view name) const {
    auto it = footer_.optional_sections.find(std::string(name));
    if (it == footer_.optional_sections.end()) {
        return std::optional<std::string>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::string content, InSection(ReadSection(it->second), name));
    return std::optional<std::string>(std::move(content));
}

std::string TabletReader::FileUri() const {
    Result<std::string> uri = input_->GetUri();
    return uri.ok() ? uri.value() : "<unknown>";
}

Status TabletReader::Init() {
    PAIMON_ASSIGN_OR_RAISE(int64_t length, input_->Length());
    if (length < static_cast<int64_t>(kPostscriptSize)) {
        return Status::Invalid("not a Nimble file: ", length, " bytes is too small");
    }
    file_size_ = static_cast<uint64_t>(length);
    const uint64_t tail_size = std::min(file_size_, kSpeculativeTailSize);
    tail_offset_ = file_size_ - tail_size;
    PAIMON_ASSIGN_OR_RAISE(tail_, ReadRange(tail_offset_, tail_size));
    PAIMON_ASSIGN_OR_RAISE(postscript_, InSection(ParsePostscript(tail_), "postscript"));
    if (postscript_.checksum_type != ChecksumType::kXxh3_64) {
        return Status::NotImplemented("unsupported Nimble checksum type ",
                                      static_cast<int32_t>(postscript_.checksum_type));
    }
    if (static_cast<uint64_t>(postscript_.footer_size) + kPostscriptSize > file_size_) {
        return Status::Invalid("corrupt Nimble file: footer size exceeds the file size");
    }
    MetadataSection footer_section;
    footer_section.offset = file_size_ - kPostscriptSize - postscript_.footer_size;
    footer_section.size = postscript_.footer_size;
    footer_section.compression = postscript_.footer_compression;
    if (file_size_ - footer_section.offset <= kMaxTailSize) {
        PAIMON_RETURN_NOT_OK(ExtendTail(footer_section.offset));
    }
    PAIMON_ASSIGN_OR_RAISE(std::string footer_bytes,
                           InSection(ReadSection(footer_section), "footer"));
    PAIMON_ASSIGN_OR_RAISE(footer_, InSection(ParseFooter(footer_bytes), "footer"));
    const uint64_t metadata_begin = MetadataSuffixBegin(footer_section.offset);
    if (file_size_ - metadata_begin <= kMaxTailSize) {
        PAIMON_RETURN_NOT_OK(ExtendTail(metadata_begin));
    }

    if (footer_.stripes) {
        PAIMON_ASSIGN_OR_RAISE(std::string stripes_bytes,
                               InSection(ReadSection(*footer_.stripes), "stripes"));
        PAIMON_ASSIGN_OR_RAISE(stripes_, InSection(ParseStripes(stripes_bytes), "stripes"));
    }
    uint64_t total_rows = 0;
    const auto group_count = static_cast<uint32_t>(footer_.stripe_groups.size());
    group_first_stripe_.assign(group_count, 0);
    group_stripe_count_.assign(group_count, 0);
    for (uint32_t stripe = 0; stripe < StripeCount(); ++stripe) {
        const uint32_t group = stripes_.group_indices[stripe];
        if (group >= group_count || (stripe > 0 && group < stripes_.group_indices[stripe - 1])) {
            return Status::Invalid("corrupt Nimble file: invalid stripe group index ", group);
        }
        if (group_stripe_count_[group] == 0) {
            group_first_stripe_[group] = stripe;
        }
        ++group_stripe_count_[group];
        if (stripes_.offsets[stripe] > file_size_ ||
            stripes_.sizes[stripe] > file_size_ - stripes_.offsets[stripe]) {
            return Status::Invalid("corrupt Nimble file: stripe ", stripe, " exceeds the file");
        }
        total_rows += stripes_.row_counts[stripe];
    }
    if (total_rows != footer_.row_count) {
        return Status::Invalid("corrupt Nimble file: stripes hold ", total_rows,
                               " rows but the footer records ", footer_.row_count);
    }

    const auto& sections = footer_.optional_sections;
    if (sections.count(std::string(kChunkStatsV2Section)) > 0) {
        chunk_stats_version_ = 2;
    } else if (sections.count(std::string(kChunkStatsSection)) > 0) {
        chunk_stats_version_ = 1;
    }

    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> properties,
                           ReadOptionalSection(kPropertiesSection));
    if (properties) {
        PAIMON_ASSIGN_OR_RAISE(properties_,
                               InSection(ParseFileProperties(*properties), kPropertiesSection));
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> schema, ReadOptionalSection(kSchemaSection));
    if (!schema) {
        return Status::Invalid("corrupt Nimble file: the schema section is missing");
    }
    PAIMON_ASSIGN_OR_RAISE(schema_nodes_, InSection(ParseSchema(*schema), kSchemaSection));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> metadata,
                           ReadOptionalSection(kMetadataSection));
    if (metadata) {
        PAIMON_ASSIGN_OR_RAISE(metadata_, InSection(ParseMetadata(*metadata), kMetadataSection));
    }
    return Status::OK();
}

Status TabletReader::ExtendTail(uint64_t offset) {
    if (offset >= tail_offset_) {
        return Status::OK();
    }
    // The bytes before the tail are read alone, so no byte of the file is read twice.
    PAIMON_ASSIGN_OR_RAISE(std::string head, ReadRange(offset, tail_offset_ - offset));
    head.append(tail_);
    tail_ = std::move(head);
    tail_offset_ = offset;
    return Status::OK();
}

uint64_t TabletReader::MetadataSuffixBegin(uint64_t footer_offset) const {
    std::vector<const MetadataSection*> sections;
    if (footer_.stripes) {
        sections.push_back(&*footer_.stripes);
    }
    for (const MetadataSection& section : footer_.stripe_groups) {
        sections.push_back(&section);
    }
    for (const auto& entry : footer_.optional_sections) {
        sections.push_back(&entry.second);
    }
    // A section that exceeds the file is left out here and reported once it is read.
    sections.erase(std::remove_if(sections.begin(), sections.end(),
                                  [this](const MetadataSection* section) {
                                      return section->offset > file_size_ ||
                                             section->size > file_size_ - section->offset;
                                  }),
                   sections.end());
    std::sort(sections.begin(), sections.end(),
              [](const MetadataSection* a, const MetadataSection* b) {
                  return a->offset + a->size > b->offset + b->size;
              });
    // Writers put the metadata sections after the stripes they describe, so the sections that
    // end the file, adjacent to each other, are taken from the last one on. A stripe group
    // flushed between stripes is not adjacent and is read when its stripes are.
    uint64_t begin = footer_offset;
    for (const MetadataSection* section : sections) {
        if (section->offset + section->size < begin) {
            break;
        }
        begin = std::min(begin, section->offset);
    }
    return begin;
}

Result<const StripeGroupLayout*> TabletReader::LoadGroup(uint32_t group) {
    auto it = groups_.find(group);
    if (it != groups_.end()) {
        return &it->second;
    }
    const std::string section = "stripe group " + std::to_string(group);
    PAIMON_ASSIGN_OR_RAISE(std::string data,
                           InSection(ReadSection(footer_.stripe_groups[group]), section));
    PAIMON_ASSIGN_OR_RAISE(StripeGroupLayout layout,
                           InSection(ParseStripeGroup(data, group_stripe_count_[group]), section));
    auto inserted = groups_.emplace(group, std::move(layout));
    return &inserted.first->second;
}

Result<std::vector<TabletReader::CoalescedRead>> TabletReader::PlanStreamReads(
    uint32_t stripe, const std::vector<uint32_t>& stream_ids) {
    if (stripe >= StripeCount()) {
        return Status::Invalid("Nimble stripe ", stripe, " does not exist");
    }
    const uint32_t group = stripes_.group_indices[stripe];
    PAIMON_ASSIGN_OR_RAISE(const StripeGroupLayout* layout, LoadGroup(group));
    const uint32_t local = stripe - group_first_stripe_[group];
    const uint64_t stripe_begin = stripes_.offsets[stripe];
    const uint64_t stripe_size = stripes_.sizes[stripe];

    std::vector<StreamLocation> locations;
    for (uint32_t stream_id : stream_ids) {
        if (stream_id >= layout->stream_count) {
            continue;
        }
        const size_t cell = static_cast<size_t>(local) * layout->stream_count + stream_id;
        const uint64_t size = layout->sizes[cell];
        if (size == 0) {
            continue;
        }
        const uint64_t relative = layout->offsets[cell];
        if (relative > stripe_size || size > stripe_size - relative) {
            return Status::Invalid("corrupt Nimble file: stream ", stream_id, " exceeds stripe ",
                                   stripe);
        }
        locations.push_back({stripe_begin + relative, size, stream_id});
    }
    std::sort(locations.begin(), locations.end(),
              [](const StreamLocation& a, const StreamLocation& b) { return a.begin < b.begin; });
    std::vector<CoalescedRead> reads;
    for (const StreamLocation& location : locations) {
        if (reads.empty() || location.begin > reads.back().end + kCoalesceGap ||
            location.begin + location.size - reads.back().begin > kMaxCoalescedReadSize) {
            reads.push_back({location.begin, location.begin, {}});
        }
        CoalescedRead& read = reads.back();
        read.end = std::max(read.end, location.begin + location.size);
        read.streams.push_back(location);
    }
    return reads;
}

Status TabletReader::ReadStreams(uint32_t stripe, const std::vector<uint32_t>& stream_ids,
                                 StripeStreams* streams) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<CoalescedRead> reads, PlanStreamReads(stripe, stream_ids));
    for (const CoalescedRead& read : reads) {
        PAIMON_ASSIGN_OR_RAISE(std::string buffer, ReadRange(read.begin, read.end - read.begin));
        for (const StreamLocation& location : read.streams) {
            streams->Set(location.stream_id,
                         buffer.substr(static_cast<size_t>(location.begin - read.begin),
                                       static_cast<size_t>(location.size)));
        }
    }
    return Status::OK();
}

Result<ByteRanges> TabletReader::StreamReadRanges(uint32_t stripe,
                                                  const std::vector<uint32_t>& stream_ids) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<CoalescedRead> reads, PlanStreamReads(stripe, stream_ids));
    ByteRanges ranges;
    ranges.reserve(reads.size());
    for (const CoalescedRead& read : reads) {
        // Like ReadRange(), bytes the tail read already holds are not fetched again.
        const uint64_t end =
            read.end > tail_offset_ ? std::max(read.begin, tail_offset_) : read.end;
        if (end > read.begin) {
            ranges.emplace_back(read.begin, end - read.begin);
        }
    }
    return ranges;
}

Status TabletReader::InChunkStats(const Status& status) const {
    // The status code is kept, so an I/O error still reads as one.
    return status.WithMessage("Nimble file ", FileUri(), ", chunk statistics v",
                              chunk_stats_version_, ": ", status.message());
}

Result<std::vector<StripeStats>> TabletReader::ReadAllStripeStats() {
    Result<std::vector<StripeStats>> result = ReadStripeStatsSections();
    if (result.ok()) {
        return result;
    }
    return InChunkStats(result.status());
}

Result<const StripeStats*> TabletReader::ReadStripeStats(uint32_t stripe) {
    if (stripe >= StripeCount()) {
        return Status::Invalid("Nimble stripe ", stripe, " does not exist");
    }
    const uint32_t group = stripes_.group_indices[stripe];
    auto it = stats_groups_.find(group);
    if (it == stats_groups_.end()) {
        Result<std::vector<StripeStats>> stats = ParseStatsGroup(group);
        if (!stats.ok()) {
            return InChunkStats(stats.status());
        }
        it = stats_groups_.emplace(group, std::move(stats).value()).first;
    }
    return &it->second[stripe - group_first_stripe_[group]];
}

Result<bool> TabletReader::HasChunkStats() {
    Result<const std::vector<MetadataSection>*> groups = ChunkStatsGroups();
    if (!groups.ok()) {
        return InChunkStats(groups.status());
    }
    for (size_t group = 0; group < groups.value()->size(); ++group) {
        if ((*groups.value())[group].size > 0 && group_stripe_count_[group] > 0) {
            return true;
        }
    }
    return false;
}

Result<std::optional<std::string>> TabletReader::ReadVectorizedStats() const {
    Result<std::optional<std::string>> result = ReadOptionalSection(kVectorizedStatsSection);
    if (result.ok()) {
        return result;
    }
    // The status code is kept, so an I/O error still reads as one.
    return result.status().WithMessage("Nimble file ", FileUri(), ": ", result.status().message());
}

Result<std::vector<StripeStats>> TabletReader::ReadStripeStatsSections() {
    std::vector<StripeStats> result(StripeCount());
    for (uint32_t group = 0; group < group_stripe_count_.size(); ++group) {
        if (group_stripe_count_[group] == 0) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(std::vector<StripeStats> stats, ParseStatsGroup(group));
        std::move(stats.begin(), stats.end(), result.begin() + group_first_stripe_[group]);
    }
    return result;
}

Result<const std::vector<MetadataSection>*> TabletReader::ChunkStatsGroups() {
    if (!chunk_stats_groups_) {
        std::vector<MetadataSection> groups;
        if (chunk_stats_version_ != 0) {
            const std::string_view root_section =
                chunk_stats_version_ == 2 ? kChunkStatsV2Section : kChunkStatsSection;
            PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> root,
                                   ReadOptionalSection(root_section));
            if (root) {
                PAIMON_ASSIGN_OR_RAISE(groups, InSection(ParseChunkStatsRoot(*root), root_section));
            }
        }
        // Groups past the stripe groups of the file have no stripes to describe.
        if (groups.size() > group_stripe_count_.size()) {
            groups.resize(group_stripe_count_.size());
        }
        chunk_stats_groups_ = std::move(groups);
    }
    return &*chunk_stats_groups_;
}

Result<std::vector<StripeStats>> TabletReader::ParseStatsGroup(uint32_t group) {
    const uint32_t stripe_count = group_stripe_count_[group];
    const uint32_t first_stripe = group_first_stripe_[group];
    std::vector<StripeStats> result(stripe_count);
    for (uint32_t local = 0; local < stripe_count; ++local) {
        result[local].rows = stripes_.row_counts[first_stripe + local];
    }
    PAIMON_ASSIGN_OR_RAISE(const std::vector<MetadataSection>* groups, ChunkStatsGroups());
    if (group >= groups->size() || (*groups)[group].size == 0 || stripe_count == 0) {
        return result;
    }
    const bool v2 = chunk_stats_version_ == 2;
    const std::string section = std::string(v2 ? kChunkStatsV2Section : kChunkStatsSection) +
                                " group " + std::to_string(group);
    PAIMON_ASSIGN_OR_RAISE(std::string data, InSection(ReadSection((*groups)[group]), section));
    // Chunk statistics arrays always use a fixed-width row count.
    DecodeArena arena;
    Decoder decoder(/*varint_row_count=*/false, &arena);
    using GroupStats = std::vector<std::vector<StreamStripeStats>>;
    PAIMON_ASSIGN_OR_RAISE(
        GroupStats stats,
        InSection(ParseChunkStatsGroup(data, v2, stripe_count, decoder), section));
    for (uint32_t local = 0; local < stripe_count; ++local) {
        result[local].available = true;
        result[local].streams = std::move(stats[local]);
    }
    return result;
}

}  // namespace paimon::nimble
