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

#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_column_reader.h"
#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/result.h"

namespace paimon {
class InputStream;
}  // namespace paimon

namespace paimon::nimble {

/// File byte ranges as (file offset, length) pairs.
using ByteRanges = std::vector<std::pair<uint64_t, uint64_t>>;

/// Reads the physical layout of a Nimble file: postscript, footer, stripes, stripe groups (raw
/// and stream-major layouts), optional sections and chunk statistics, and the bytes of streams.
class TabletReader {
 public:
    /// Errors name the file URI and the metadata section that failed, keeping the status code.
    static Result<std::unique_ptr<TabletReader>> Open(const std::shared_ptr<InputStream>& input);

    uint64_t RowCount() const {
        return footer_.row_count;
    }

    uint32_t StripeCount() const {
        return static_cast<uint32_t>(stripes_.row_counts.size());
    }

    uint32_t StripeRows(uint32_t stripe) const {
        return stripes_.row_counts[stripe];
    }

    const std::vector<SchemaNodeInfo>& schema_nodes() const {
        return schema_nodes_;
    }

    const MetadataEntries& metadata() const {
        return metadata_;
    }

    const FileProperties& properties() const {
        return properties_;
    }

    /// Reads the streams `stream_ids` of `stripe` into `streams`. A stream id is a stream's index
    /// in the schema (the `offset` of a SchemaNode), not a byte position. Streams absent from the
    /// stripe are left unset.
    Status ReadStreams(uint32_t stripe, const std::vector<uint32_t>& stream_ids,
                       StripeStreams* streams);

    /// The file byte ranges, as (file offset, length) pairs, that ReadStreams() reads for the same
    /// streams.
    Result<ByteRanges> StreamReadRanges(uint32_t stripe, const std::vector<uint32_t>& stream_ids);

    /// Chunk statistics of every stripe, indexed by stream id. Errors name the file URI, the
    /// statistics version read and the section that failed.
    Result<std::vector<StripeStats>> ReadAllStripeStats();

    /// Chunk statistics of `stripe`, indexed by stream id, with `available` false when the file
    /// records none for it. Only the statistics group of the stripe is read, and parsed once for
    /// all its stripes, so a reader that prunes a few stripes does not load the statistics of the
    /// whole file. Errors are named like ReadAllStripeStats() ones.
    Result<const StripeStats*> ReadStripeStats(uint32_t stripe);

    /// Whether some stripe has chunk statistics, read from the root statistics section alone.
    /// Errors are named like ReadAllStripeStats() ones.
    Result<bool> HasChunkStats();

    /// The chunk statistics version of the file, known once it is open: 1 or 2, or 0 when the
    /// file has none.
    uint32_t ChunkStatsVersion() const {
        return chunk_stats_version_;
    }

    /// The content of the `columnar.vectorized_stats` section, the file statistics the reference
    /// writer records by default, or nullopt when the file has none. Errors name the file URI and
    /// the section.
    Result<std::optional<std::string>> ReadVectorizedStats() const;

    /// Bytes requested from the input so far, metadata included, whether storage or a prefetch
    /// cache serves them. Like the Parquet counter it is atomic, so metrics can be collected while
    /// a prefetch thread reads.
    uint64_t InputStreamBytes() const {
        return input_stream_bytes_.load(std::memory_order_relaxed);
    }

    /// The URI of the file for messages, "<unknown>" when the input cannot tell it.
    std::string FileUri() const;

 private:
    /// The location of a stream in the file.
    struct StreamLocation {
        /// File offset of the stream's first byte.
        uint64_t begin;
        uint64_t size;
        uint32_t stream_id;
    };

    /// Streams fetched with one read of the file range [begin, end).
    struct CoalescedRead {
        uint64_t begin;
        uint64_t end;
        std::vector<StreamLocation> streams;
    };

    explicit TabletReader(const std::shared_ptr<InputStream>& input) : input_(input) {}

    /// Plans the reads of the streams `stream_ids` of `stripe`: streams absent from the stripe are
    /// skipped and streams at most kCoalesceGap bytes apart are fetched with one read of at most
    /// kMaxCoalescedReadSize bytes.
    Result<std::vector<CoalescedRead>> PlanStreamReads(uint32_t stripe,
                                                       const std::vector<uint32_t>& stream_ids);

    Status Init();
    /// Reads the bytes from `offset` to the tail read so far and prepends them to it.
    Status ExtendTail(uint64_t offset);
    /// The offset of the first of the metadata sections that end the file, up to the footer at
    /// `footer_offset`, each adjacent to the next.
    uint64_t MetadataSuffixBegin(uint64_t footer_offset) const;
    /// ReadAllStripeStats() of the chunk statistics section of `chunk_stats_version_`.
    Result<std::vector<StripeStats>> ReadStripeStatsSections();
    /// The chunk statistics group sections the root section lists, one per stripe group at most,
    /// read once; empty when the file has none.
    Result<const std::vector<MetadataSection>*> ChunkStatsGroups();
    /// The chunk statistics of the stripes of stripe group `group`, read from its section.
    Result<std::vector<StripeStats>> ParseStatsGroup(uint32_t group);
    /// Adds the file URI and the chunk statistics version to an error.
    Status InChunkStats(const Status& status) const;
    Result<std::string> ReadRange(uint64_t file_offset, uint64_t size) const;
    Result<std::string> ReadSection(const MetadataSection& section) const;
    Result<std::optional<std::string>> ReadOptionalSection(std::string_view name) const;
    Result<const StripeGroupLayout*> LoadGroup(uint32_t group);

    std::shared_ptr<InputStream> input_;
    uint64_t file_size_ = 0;
    mutable std::atomic<uint64_t> input_stream_bytes_{0};
    uint32_t chunk_stats_version_ = 0;
    std::string tail_;
    uint64_t tail_offset_ = 0;
    Postscript postscript_;
    Footer footer_;
    StripesInfo stripes_;
    std::vector<uint32_t> group_first_stripe_;
    std::vector<uint32_t> group_stripe_count_;
    std::map<uint32_t, StripeGroupLayout> groups_;
    std::optional<std::vector<MetadataSection>> chunk_stats_groups_;
    /// ParseStatsGroup() of the stripe groups ReadStripeStats(stripe) has loaded.
    std::map<uint32_t, std::vector<StripeStats>> stats_groups_;
    std::vector<SchemaNodeInfo> schema_nodes_;
    MetadataEntries metadata_;
    FileProperties properties_;
};

}  // namespace paimon::nimble
