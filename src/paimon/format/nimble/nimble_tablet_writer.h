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

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/status.h"

namespace paimon {
class OutputStream;
}  // namespace paimon

namespace paimon::nimble {

class Encoder;

/// One encoded chunk of a stream: its bytes (header included) and statistics.
struct EncodedChunk {
    std::string data;
    ChunkInfo info;
};

/// The chunks of one stream in a stripe.
struct EncodedStream {
    uint32_t offset = 0;
    std::vector<EncodedChunk> chunks;
};

/// Writes the physical layout of a Nimble file: stripes of streams, stripe groups, chunk
/// statistics, metadata sections, the footer and the postscript. Stripe groups use the raw
/// layout, the one every Nimble reader understands. The file must start at position 0 of
/// `output`.
class TabletWriter {
 public:
    TabletWriter(const std::shared_ptr<OutputStream>& output, const Encoder* encoder);

    /// Writes a stripe of `rows` rows. Streams without chunks are omitted.
    Status WriteStripe(uint32_t rows, const std::vector<EncodedStream>& streams);

    /// Whether to write chunk statistics, true by default. False mirrors the reference writer,
    /// which writes none unless asked to.
    void SetWriteChunkStats(bool write_chunk_stats) {
        write_chunk_stats_ = write_chunk_stats;
    }

    /// Writes a named optional metadata section, compressing it when it is large.
    Status WriteOptionalSection(const std::string& name, std::string_view content);

    /// Writes the remaining metadata, the footer and the postscript. Does not close `output`.
    Status Close();

    /// Number of bytes written so far.
    uint64_t Size() const {
        return size_;
    }

    /// Wraps an encoded array into a chunk: the 5-byte chunk header followed by the array.
    static std::string MakeChunk(std::string_view encoded);

 private:
    Status Write(std::string_view data, bool checksummed = true);
    Result<MetadataSection> WriteMetadata(std::string_view content);
    Status FlushStripeGroup();

    std::shared_ptr<OutputStream> output_;
    const Encoder* encoder_;
    uint64_t size_ = 0;
    Xxh3Checksum checksum_;
    StripesInfo stripes_;
    std::vector<MetadataSection> stripe_groups_;
    std::vector<MetadataSection> chunk_stats_groups_;
    std::map<std::string, MetadataSection> optional_sections_;
    // The open stripe group.
    std::vector<std::vector<uint32_t>> group_offsets_;
    std::vector<std::vector<uint32_t>> group_sizes_;
    std::vector<std::vector<std::vector<ChunkInfo>>> group_chunks_;
    uint64_t group_entries_ = 0;
    bool write_chunk_stats_ = true;
    bool closed_ = false;
};

}  // namespace paimon::nimble
