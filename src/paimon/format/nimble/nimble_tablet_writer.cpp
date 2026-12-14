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

#include "paimon/format/nimble/nimble_tablet_writer.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <numeric>
#include <utility>

#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/fs/file_system.h"

namespace paimon::nimble {

TabletWriter::TabletWriter(const std::shared_ptr<OutputStream>& output, const Encoder* encoder)
    : output_(output), encoder_(encoder) {}

std::string TabletWriter::MakeChunk(std::string_view encoded) {
    std::string chunk;
    chunk.reserve(kChunkHeaderSize + encoded.size());
    AppendValue<uint32_t>(&chunk, static_cast<uint32_t>(encoded.size()));
    chunk.push_back(static_cast<char>(CompressionType::kUncompressed));
    chunk.append(encoded.data(), encoded.size());
    return chunk;
}

Status TabletWriter::Write(std::string_view data, bool checksummed) {
    if (data.empty()) {
        return Status::OK();
    }
    PAIMON_ASSIGN_OR_RAISE(int64_t written,
                           output_->Write(data.data(), static_cast<int64_t>(data.size())));
    if (written != static_cast<int64_t>(data.size())) {
        return Status::IOError("Nimble writer wrote ", written, " of ", data.size(), " bytes");
    }
    if (checksummed) {
        checksum_.Update(data);
    }
    size_ += data.size();
    return Status::OK();
}

Result<MetadataSection> TabletWriter::WriteMetadata(std::string_view content) {
    if (content.size() > std::numeric_limits<uint32_t>::max()) {
        return Status::Invalid("Nimble metadata section of ", content.size(),
                               " bytes exceeds 4 GiB");
    }
    MetadataSection section;
    section.offset = size_;
    section.uncompressed_size = static_cast<uint32_t>(content.size());
    std::optional<std::string> compressed;
    if (content.size() > kMetadataCompressionThreshold) {
        CompressionOptions options;
        options.type = CompressionType::kZstd;
        options.accept_ratio = 1.0;
        PAIMON_ASSIGN_OR_RAISE(compressed, TryCompress(options, content));
    }
    if (compressed) {
        section.compression = CompressionType::kZstd;
        section.size = static_cast<uint32_t>(compressed->size());
        PAIMON_RETURN_NOT_OK(Write(*compressed));
    } else {
        section.compression = CompressionType::kUncompressed;
        section.size = static_cast<uint32_t>(content.size());
        PAIMON_RETURN_NOT_OK(Write(content));
    }
    return section;
}

Status TabletWriter::WriteStripe(uint32_t rows, const std::vector<EncodedStream>& streams) {
    if (closed_) {
        return Status::Invalid("Nimble tablet writer is closed");
    }
    if (rows == 0) {
        return Status::OK();
    }
    uint32_t stream_count = 0;
    for (const EncodedStream& stream : streams) {
        if (!stream.chunks.empty()) {
            stream_count = std::max(stream_count, stream.offset + 1);
        }
    }
    std::vector<const EncodedStream*> ordered;
    for (const EncodedStream& stream : streams) {
        if (!stream.chunks.empty()) {
            ordered.push_back(&stream);
        }
    }
    std::sort(ordered.begin(), ordered.end(),
              [](const EncodedStream* a, const EncodedStream* b) { return a->offset < b->offset; });

    const uint64_t stripe_offset = size_;
    std::vector<uint32_t> offsets(stream_count, 0);
    std::vector<uint32_t> sizes(stream_count, 0);
    std::vector<std::vector<ChunkInfo>> chunk_infos(stream_count);
    for (const EncodedStream* stream : ordered) {
        if (sizes[stream->offset] != 0) {
            return Status::Invalid("Nimble stream ", stream->offset,
                                   " is written twice in a stripe");
        }
        const uint64_t stream_start = size_ - stripe_offset;
        for (const EncodedChunk& chunk : stream->chunks) {
            PAIMON_RETURN_NOT_OK(Write(chunk.data));
            ChunkInfo info = chunk.info;
            info.size = static_cast<uint32_t>(chunk.data.size());
            chunk_infos[stream->offset].push_back(std::move(info));
        }
        const uint64_t stream_size = size_ - stripe_offset - stream_start;
        if (stream_start > std::numeric_limits<uint32_t>::max() ||
            stream_size > std::numeric_limits<uint32_t>::max()) {
            return Status::Invalid("Nimble stripe exceeds 4 GiB; reduce the stripe size");
        }
        offsets[stream->offset] = static_cast<uint32_t>(stream_start);
        sizes[stream->offset] = static_cast<uint32_t>(stream_size);
    }
    const uint64_t stripe_size = size_ - stripe_offset;
    if (stripe_size > std::numeric_limits<uint32_t>::max()) {
        return Status::Invalid("Nimble stripe exceeds 4 GiB; reduce the stripe size");
    }
    stripes_.row_counts.push_back(rows);
    stripes_.offsets.push_back(stripe_offset);
    stripes_.sizes.push_back(static_cast<uint32_t>(stripe_size));
    stripes_.group_indices.push_back(static_cast<uint32_t>(stripe_groups_.size()));
    group_offsets_.push_back(std::move(offsets));
    group_sizes_.push_back(std::move(sizes));
    group_chunks_.push_back(std::move(chunk_infos));
    group_entries_ += stream_count;
    if (group_entries_ * kStripeGroupBytesPerEntry >= kMetadataFlushThreshold) {
        PAIMON_RETURN_NOT_OK(FlushStripeGroup());
    }
    return Status::OK();
}

Status TabletWriter::FlushStripeGroup() {
    const auto stripe_count = static_cast<uint32_t>(group_offsets_.size());
    if (stripe_count == 0) {
        return Status::OK();
    }
    uint32_t stream_count = 0;
    for (const auto& offsets : group_offsets_) {
        stream_count = std::max(stream_count, static_cast<uint32_t>(offsets.size()));
    }
    std::vector<uint32_t> offsets(static_cast<size_t>(stripe_count) * stream_count, 0);
    std::vector<uint32_t> sizes(static_cast<size_t>(stripe_count) * stream_count, 0);
    for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
        std::copy(group_offsets_[stripe].begin(), group_offsets_[stripe].end(),
                  offsets.begin() + static_cast<size_t>(stripe) * stream_count);
        std::copy(group_sizes_[stripe].begin(), group_sizes_[stripe].end(),
                  sizes.begin() + static_cast<size_t>(stripe) * stream_count);
    }
    PAIMON_ASSIGN_OR_RAISE(MetadataSection group_section,
                           WriteMetadata(SerializeRawStripeGroup(stripe_count, offsets, sizes)));
    stripe_groups_.push_back(group_section);

    // Chunk statistics are written even for a group whose stripes write no stream, such as ones
    // in which every column is null. Its stripes then have statistics without streams, which read
    // as every row null, while a group without statistics reads as unknown, as in a file written
    // without them.
    if (write_chunk_stats_) {
        PAIMON_ASSIGN_OR_RAISE(std::string chunk_stats,
                               SerializeChunkStatsGroup(group_chunks_, stream_count, *encoder_));
        PAIMON_ASSIGN_OR_RAISE(MetadataSection chunk_stats_section, WriteMetadata(chunk_stats));
        chunk_stats_groups_.push_back(chunk_stats_section);
    }
    group_offsets_.clear();
    group_sizes_.clear();
    group_chunks_.clear();
    group_entries_ = 0;
    return Status::OK();
}

Status TabletWriter::WriteOptionalSection(const std::string& name, std::string_view content) {
    if (closed_) {
        return Status::Invalid("Nimble tablet writer is closed");
    }
    if (name.empty() || optional_sections_.count(name) > 0) {
        return Status::Invalid("invalid or duplicate Nimble optional section '", name, "'");
    }
    PAIMON_ASSIGN_OR_RAISE(MetadataSection section, WriteMetadata(content));
    optional_sections_.emplace(name, section);
    return Status::OK();
}

Status TabletWriter::Close() {
    if (closed_) {
        return Status::OK();
    }
    PAIMON_RETURN_NOT_OK(FlushStripeGroup());
    const bool has_chunk_stats =
        std::any_of(chunk_stats_groups_.begin(), chunk_stats_groups_.end(),
                    [](const MetadataSection& section) { return section.size > 0; });
    if (has_chunk_stats) {
        PAIMON_RETURN_NOT_OK(WriteOptionalSection(std::string(kChunkStatsV2Section),
                                                  SerializeChunkStatsRoot(chunk_stats_groups_)));
    }
    Footer footer;
    footer.row_count = std::accumulate(stripes_.row_counts.begin(), stripes_.row_counts.end(),
                                       static_cast<uint64_t>(0));
    if (!stripes_.row_counts.empty()) {
        PAIMON_ASSIGN_OR_RAISE(MetadataSection stripes_section,
                               WriteMetadata(SerializeStripes(stripes_)));
        footer.stripes = stripes_section;
    }
    footer.stripe_groups = stripe_groups_;
    footer.optional_sections = optional_sections_;

    PAIMON_ASSIGN_OR_RAISE(MetadataSection footer_section, WriteMetadata(SerializeFooter(footer)));
    Postscript postscript;
    postscript.footer_size = footer_section.size;
    postscript.footer_compression = footer_section.compression;
    postscript.checksum_type = ChecksumType::kXxh3_64;
    std::string serialized = SerializePostscript(postscript);
    // The footer size and compression type are covered by the checksum, the rest is not.
    PAIMON_RETURN_NOT_OK(
        Write(std::string_view(serialized.data(), kChecksummedPostscriptPrefixSize)));
    const uint64_t checksum = checksum_.Digest();
    std::memcpy(serialized.data() + kChecksummedPostscriptPrefixSize + 1, &checksum,
                sizeof(checksum));
    PAIMON_RETURN_NOT_OK(
        Write(std::string_view(serialized.data() + kChecksummedPostscriptPrefixSize,
                               kPostscriptSize - kChecksummedPostscriptPrefixSize),
              /*checksummed=*/false));
    closed_ = true;
    return Status::OK();
}

}  // namespace paimon::nimble
