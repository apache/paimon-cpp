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
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_types.h"
#include "paimon/result.h"

// Serialization of the Nimble metadata tables defined in the format's Footer.fbs, Schema.fbs,
// Metadata.fbs, Stats.fbs and FileProperties.fbs.

namespace paimon::nimble {

/// Location of a metadata blob in the file.
struct MetadataSection {
    uint64_t offset = 0;
    uint32_t size = 0;
    CompressionType compression = CompressionType::kUncompressed;
    uint32_t uncompressed_size = 0;
};

struct Postscript {
    uint32_t footer_size = 0;
    CompressionType footer_compression = CompressionType::kUncompressed;
    ChecksumType checksum_type = ChecksumType::kXxh3_64;
    uint64_t checksum = 0;
    uint16_t major_version = kVersionMajor;
    uint16_t minor_version = kVersionMinor;
};

Result<Postscript> ParsePostscript(std::string_view data);
/// Serializes the postscript into its 20 bytes.
std::string SerializePostscript(const Postscript& postscript);

struct Footer {
    uint64_t row_count = 0;
    std::optional<MetadataSection> stripes;
    std::vector<MetadataSection> stripe_groups;
    std::map<std::string, MetadataSection> optional_sections;
};

Result<Footer> ParseFooter(std::string_view data);
std::string SerializeFooter(const Footer& footer);

struct StripesInfo {
    std::vector<uint32_t> row_counts;
    std::vector<uint64_t> offsets;
    std::vector<uint32_t> sizes;
    std::vector<uint32_t> group_indices;
};

Result<StripesInfo> ParseStripes(std::string_view data);
std::string SerializeStripes(const StripesInfo& stripes);

/// Serializes a stripe group with the raw layout: stripe-major arrays of stream offsets
/// (relative to the stripe) and sizes, with short stripes padded with zeros.
std::string SerializeRawStripeGroup(uint32_t stripe_count,
                                    const std::vector<uint32_t>& stream_offsets,
                                    const std::vector<uint32_t>& stream_sizes);

/// Serializes the ChunkStats root table: the chunk statistics section of each stripe group,
/// parallel to the footer's stripe groups.
std::string SerializeChunkStatsRoot(const std::vector<MetadataSection>& groups);
Result<std::vector<MetadataSection>> ParseChunkStatsRoot(std::string_view data);

/// The stream locations of the stripes of a stripe group.
struct StripeGroupLayout {
    uint32_t stripe_count = 0;
    uint32_t stream_count = 0;
    /// Stripe-major offsets (relative to the stripe) and sizes; size 0 means absent.
    std::vector<uint32_t> offsets;
    std::vector<uint32_t> sizes;
};

/// Parses a stripe group of `expected_stripes` stripes in the raw layout or in the stream-major
/// layout (file identifier "SGL1"), whose per-stream arrays are Nimble encoded and may cover only
/// the stripes where the stream has data.
Result<StripeGroupLayout> ParseStripeGroup(std::string_view data, uint32_t expected_stripes);

/// One node of the flattened, pre-order schema.
struct SchemaNodeInfo {
    Kind kind = Kind::kInt8;
    uint32_t children = 0;
    std::optional<std::string> name;
    uint32_t offset = 0;
    std::vector<std::pair<std::string, std::string>> attributes;
};

Result<std::vector<SchemaNodeInfo>> ParseSchema(std::string_view data);
std::string SerializeSchema(const std::vector<SchemaNodeInfo>& nodes);

using MetadataEntries = std::vector<std::pair<std::string, std::string>>;

Result<MetadataEntries> ParseMetadata(std::string_view data);
std::string SerializeMetadata(const MetadataEntries& entries);

/// The `columnar.stats` section: the raw (logical) size of the data in bytes.
std::string SerializeStats(uint64_t raw_size);

struct FileProperties {
    bool compact_row_count = false;
    bool has_top_level_nulls = false;
};

/// Parses `columnar.properties`, rejecting files that require features this reader lacks.
Result<FileProperties> ParseFileProperties(std::string_view data);

}  // namespace paimon::nimble
