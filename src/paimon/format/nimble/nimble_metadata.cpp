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

#include "paimon/format/nimble/nimble_metadata.h"

#include <cstring>

#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_flatbuffers.h"
#include "paimon/status.h"

namespace paimon::nimble {

namespace {

// Field indices, in declaration order, of the FlatBuffers tables.
namespace section_fields {
constexpr int32_t kOffset = 0;
constexpr int32_t kSize = 1;
constexpr int32_t kCompressionType = 2;
constexpr int32_t kUncompressedSize = 3;
}  // namespace section_fields

namespace footer_fields {
constexpr int32_t kRowCount = 0;
constexpr int32_t kStripes = 1;
constexpr int32_t kStripeGroups = 2;
constexpr int32_t kOptionalSections = 3;
}  // namespace footer_fields

namespace optional_section_fields {
constexpr int32_t kNames = 0;
constexpr int32_t kOffsets = 1;
constexpr int32_t kSizes = 2;
constexpr int32_t kCompressionTypes = 3;
constexpr int32_t kUncompressedSizes = 4;
}  // namespace optional_section_fields

namespace stripes_fields {
constexpr int32_t kRowCounts = 0;
constexpr int32_t kOffsets = 1;
constexpr int32_t kSizes = 2;
constexpr int32_t kGroupIndices = 3;
}  // namespace stripes_fields

namespace stripe_group_fields {
constexpr int32_t kStripeCount = 0;
constexpr int32_t kStreamOffsets = 1;
constexpr int32_t kStreamSizes = 2;
}  // namespace stripe_group_fields

namespace stats_fields {
constexpr int32_t kRawSize = 0;
}  // namespace stats_fields

namespace chunk_stats_fields {
constexpr int32_t kStripeIndexes = 0;
}  // namespace chunk_stats_fields

namespace stream_major_fields {
constexpr int32_t kStripeCount = 0;
constexpr int32_t kStreamCount = 1;
constexpr int32_t kStreamOffsets = 2;
constexpr int32_t kStreamSizes = 3;
constexpr int32_t kStreamStripes = 5;
}  // namespace stream_major_fields

namespace encoded_stream_fields {
constexpr int32_t kData = 0;
}  // namespace encoded_stream_fields

namespace schema_fields {
constexpr int32_t kNodes = 0;
constexpr int32_t kKind = 0;
constexpr int32_t kChildren = 1;
constexpr int32_t kName = 2;
constexpr int32_t kOffset = 3;
constexpr int32_t kAttributes = 4;
constexpr int32_t kPairKey = 0;
constexpr int32_t kPairValue = 1;
}  // namespace schema_fields

namespace metadata_fields {
constexpr int32_t kEntries = 0;
constexpr int32_t kKey = 0;
constexpr int32_t kValue = 1;
}  // namespace metadata_fields

namespace properties_fields {
constexpr int32_t kClusterIndexKeyColumnStorageOmitted = 0;
constexpr int32_t kCompactEncoding = 2;
constexpr int32_t kHasTopLevelNulls = 5;
constexpr int32_t kRequiredFeatures = 6;
constexpr int32_t kCompactRowCount = 0;
}  // namespace properties_fields

Result<MetadataSection> ParseSection(const FlatTable& table) {
    MetadataSection section;
    PAIMON_ASSIGN_OR_RAISE(section.offset, table.GetScalar<uint64_t>(section_fields::kOffset, 0));
    PAIMON_ASSIGN_OR_RAISE(section.size, table.GetScalar<uint32_t>(section_fields::kSize, 0));
    PAIMON_ASSIGN_OR_RAISE(uint8_t compression,
                           table.GetScalar<uint8_t>(section_fields::kCompressionType, 0));
    section.compression = static_cast<CompressionType>(compression);
    PAIMON_ASSIGN_OR_RAISE(section.uncompressed_size,
                           table.GetScalar<uint32_t>(section_fields::kUncompressedSize, 0));
    return section;
}

FlatBuilder::Offset CreateSection(FlatBuilder* builder, const MetadataSection& section) {
    builder->StartTable();
    builder->AddScalar<uint64_t>(section_fields::kOffset, section.offset, 0);
    builder->AddScalar<uint32_t>(section_fields::kUncompressedSize, section.uncompressed_size, 0);
    builder->AddScalar<uint32_t>(section_fields::kSize, section.size, 0);
    builder->AddScalar<uint8_t>(section_fields::kCompressionType,
                                static_cast<uint8_t>(section.compression), 0);
    return builder->EndTable();
}

/// The encoded array of an EncodedStream entry, or an empty view for an entry without data.
Result<std::string_view> EncodedStreamData(const FlatTable& entry) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> data,
                           entry.GetBytes(encoded_stream_fields::kData));
    return data.value_or(std::string_view());
}

/// A vector of scalars, empty when the field is absent.
template <typename T>
Result<std::vector<T>> GetScalarVectorOrEmpty(const FlatTable& table, int32_t field) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<T>> values, table.GetScalarVector<T>(field));
    if (!values) {
        return std::vector<T>();
    }
    return std::move(*values);
}

Result<std::vector<std::string_view>> GetStringVectorOrEmpty(const FlatTable& table,
                                                             int32_t field) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<std::string_view>> values,
                           table.GetStringVector(field));
    if (!values) {
        return std::vector<std::string_view>();
    }
    return std::move(*values);
}

}  // namespace

Result<Postscript> ParsePostscript(std::string_view data) {
    if (data.size() < kPostscriptSize) {
        return Status::Invalid("not a Nimble file: ", data.size(), " bytes is too small");
    }
    const char* pos = data.data() + data.size() - kPostscriptSize;
    uint16_t magic = 0;
    std::memcpy(&magic, pos + 18, sizeof(magic));
    if (magic != kMagicNumber) {
        return Status::Invalid("not a Nimble file: magic number mismatch");
    }
    Postscript postscript;
    std::memcpy(&postscript.footer_size, pos, sizeof(postscript.footer_size));
    postscript.footer_compression = static_cast<CompressionType>(pos[4]);
    postscript.checksum_type = static_cast<ChecksumType>(pos[5]);
    std::memcpy(&postscript.checksum, pos + 6, sizeof(postscript.checksum));
    std::memcpy(&postscript.major_version, pos + 14, sizeof(postscript.major_version));
    std::memcpy(&postscript.minor_version, pos + 16, sizeof(postscript.minor_version));
    if (postscript.major_version > kVersionMajor) {
        return Status::NotImplemented("unsupported Nimble file version ", postscript.major_version,
                                      ".", postscript.minor_version);
    }
    return postscript;
}

std::string SerializePostscript(const Postscript& postscript) {
    std::string buffer(kPostscriptSize, '\0');
    char* pos = buffer.data();
    std::memcpy(pos, &postscript.footer_size, sizeof(postscript.footer_size));
    pos[4] = static_cast<char>(postscript.footer_compression);
    pos[5] = static_cast<char>(postscript.checksum_type);
    std::memcpy(pos + 6, &postscript.checksum, sizeof(postscript.checksum));
    std::memcpy(pos + 14, &postscript.major_version, sizeof(postscript.major_version));
    std::memcpy(pos + 16, &postscript.minor_version, sizeof(postscript.minor_version));
    std::memcpy(pos + 18, &kMagicNumber, sizeof(kMagicNumber));
    return buffer;
}

Result<Footer> ParseFooter(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    Footer footer;
    PAIMON_ASSIGN_OR_RAISE(footer.row_count, root.GetScalar<uint64_t>(footer_fields::kRowCount, 0));
    PAIMON_ASSIGN_OR_RAISE(std::optional<FlatTable> stripes,
                           root.GetTable(footer_fields::kStripes));
    if (stripes) {
        PAIMON_ASSIGN_OR_RAISE(MetadataSection section, ParseSection(*stripes));
        footer.stripes = section;
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> groups,
                           root.GetTableVector(footer_fields::kStripeGroups));
    if (groups) {
        for (const FlatTable& group : *groups) {
            PAIMON_ASSIGN_OR_RAISE(MetadataSection section, ParseSection(group));
            footer.stripe_groups.push_back(section);
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<FlatTable> optional,
                           root.GetTable(footer_fields::kOptionalSections));
    if (optional) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string_view> names,
                               GetStringVectorOrEmpty(*optional, optional_section_fields::kNames));
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<uint64_t> offsets,
            GetScalarVectorOrEmpty<uint64_t>(*optional, optional_section_fields::kOffsets));
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<uint32_t> sizes,
            GetScalarVectorOrEmpty<uint32_t>(*optional, optional_section_fields::kSizes));
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<uint8_t> compressions,
            GetScalarVectorOrEmpty<uint8_t>(*optional, optional_section_fields::kCompressionTypes));
        PAIMON_ASSIGN_OR_RAISE(std::vector<uint32_t> uncompressed_sizes,
                               GetScalarVectorOrEmpty<uint32_t>(
                                   *optional, optional_section_fields::kUncompressedSizes));
        const size_t count = names.size();
        if (offsets.size() != count || sizes.size() != count || compressions.size() != count) {
            return Status::Invalid("corrupt Nimble footer: optional section arrays differ in size");
        }
        for (size_t i = 0; i < count; ++i) {
            MetadataSection section;
            section.offset = offsets[i];
            section.size = sizes[i];
            section.compression = static_cast<CompressionType>(compressions[i]);
            section.uncompressed_size =
                i < uncompressed_sizes.size() ? uncompressed_sizes[i] : sizes[i];
            footer.optional_sections[std::string(names[i])] = section;
        }
    }
    return footer;
}

std::string SerializeFooter(const Footer& footer) {
    FlatBuilder builder;
    FlatBuilder::Offset stripes = 0;
    if (footer.stripes) {
        stripes = CreateSection(&builder, *footer.stripes);
    }
    FlatBuilder::Offset groups = 0;
    if (!footer.stripe_groups.empty()) {
        std::vector<FlatBuilder::Offset> group_offsets;
        group_offsets.reserve(footer.stripe_groups.size());
        for (const MetadataSection& group : footer.stripe_groups) {
            group_offsets.push_back(CreateSection(&builder, group));
        }
        groups = builder.CreateOffsetVector(group_offsets);
    }
    FlatBuilder::Offset optional = 0;
    if (!footer.optional_sections.empty()) {
        std::vector<std::string> names;
        std::vector<uint64_t> offsets;
        std::vector<uint32_t> sizes;
        std::vector<uint8_t> compressions;
        std::vector<uint32_t> uncompressed_sizes;
        for (const auto& [name, section] : footer.optional_sections) {
            names.push_back(name);
            offsets.push_back(section.offset);
            sizes.push_back(section.size);
            compressions.push_back(static_cast<uint8_t>(section.compression));
            uncompressed_sizes.push_back(section.uncompressed_size);
        }
        const FlatBuilder::Offset names_offset = builder.CreateStringVector(names);
        const FlatBuilder::Offset offsets_offset = builder.CreateVector(offsets);
        const FlatBuilder::Offset sizes_offset = builder.CreateVector(sizes);
        const FlatBuilder::Offset compressions_offset = builder.CreateVector(compressions);
        const FlatBuilder::Offset uncompressed_offset = builder.CreateVector(uncompressed_sizes);
        builder.StartTable();
        builder.AddOffset(optional_section_fields::kNames, names_offset);
        builder.AddOffset(optional_section_fields::kOffsets, offsets_offset);
        builder.AddOffset(optional_section_fields::kSizes, sizes_offset);
        builder.AddOffset(optional_section_fields::kCompressionTypes, compressions_offset);
        builder.AddOffset(optional_section_fields::kUncompressedSizes, uncompressed_offset);
        optional = builder.EndTable();
    }
    builder.StartTable();
    builder.AddScalar<uint64_t>(footer_fields::kRowCount, footer.row_count, 0);
    builder.AddOffset(footer_fields::kStripes, stripes);
    builder.AddOffset(footer_fields::kStripeGroups, groups);
    builder.AddOffset(footer_fields::kOptionalSections, optional);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

Result<StripesInfo> ParseStripes(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    StripesInfo stripes;
    PAIMON_ASSIGN_OR_RAISE(stripes.row_counts,
                           GetScalarVectorOrEmpty<uint32_t>(root, stripes_fields::kRowCounts));
    PAIMON_ASSIGN_OR_RAISE(stripes.offsets,
                           GetScalarVectorOrEmpty<uint64_t>(root, stripes_fields::kOffsets));
    PAIMON_ASSIGN_OR_RAISE(stripes.sizes,
                           GetScalarVectorOrEmpty<uint32_t>(root, stripes_fields::kSizes));
    PAIMON_ASSIGN_OR_RAISE(stripes.group_indices,
                           GetScalarVectorOrEmpty<uint32_t>(root, stripes_fields::kGroupIndices));
    const size_t count = stripes.row_counts.size();
    if (stripes.offsets.size() != count || stripes.sizes.size() != count ||
        stripes.group_indices.size() != count) {
        return Status::Invalid("corrupt Nimble stripes: arrays differ in size");
    }
    return stripes;
}

std::string SerializeStripes(const StripesInfo& stripes) {
    FlatBuilder builder;
    const FlatBuilder::Offset row_counts = builder.CreateVector(stripes.row_counts);
    const FlatBuilder::Offset offsets = builder.CreateVector(stripes.offsets);
    const FlatBuilder::Offset sizes = builder.CreateVector(stripes.sizes);
    const FlatBuilder::Offset group_indices = builder.CreateVector(stripes.group_indices);
    builder.StartTable();
    builder.AddOffset(stripes_fields::kRowCounts, row_counts);
    builder.AddOffset(stripes_fields::kOffsets, offsets);
    builder.AddOffset(stripes_fields::kSizes, sizes);
    builder.AddOffset(stripes_fields::kGroupIndices, group_indices);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

std::string SerializeRawStripeGroup(uint32_t stripe_count,
                                    const std::vector<uint32_t>& stream_offsets,
                                    const std::vector<uint32_t>& stream_sizes) {
    FlatBuilder builder;
    const FlatBuilder::Offset offsets = builder.CreateVector(stream_offsets);
    const FlatBuilder::Offset sizes = builder.CreateVector(stream_sizes);
    builder.StartTable();
    builder.AddScalar<uint32_t>(stripe_group_fields::kStripeCount, stripe_count, 0);
    builder.AddOffset(stripe_group_fields::kStreamOffsets, offsets);
    builder.AddOffset(stripe_group_fields::kStreamSizes, sizes);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

std::string SerializeChunkStatsRoot(const std::vector<MetadataSection>& groups) {
    FlatBuilder builder;
    std::vector<FlatBuilder::Offset> sections;
    sections.reserve(groups.size());
    for (const MetadataSection& group : groups) {
        sections.push_back(CreateSection(&builder, group));
    }
    const FlatBuilder::Offset sections_offset = builder.CreateOffsetVector(sections);
    builder.StartTable();
    builder.AddOffset(chunk_stats_fields::kStripeIndexes, sections_offset);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

Result<std::vector<MetadataSection>> ParseChunkStatsRoot(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> tables,
                           root.GetTableVector(chunk_stats_fields::kStripeIndexes));
    std::vector<MetadataSection> sections;
    if (!tables) {
        return sections;
    }
    sections.reserve(tables->size());
    for (const FlatTable& table : *tables) {
        PAIMON_ASSIGN_OR_RAISE(MetadataSection section, ParseSection(table));
        sections.push_back(section);
    }
    return sections;
}

Result<StripeGroupLayout> ParseStripeGroup(std::string_view data, uint32_t expected_stripes) {
    StripeGroupLayout layout;
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    if (!FlatTable::HasIdentifier(data, kStreamMajorLayoutIdentifier)) {
        PAIMON_ASSIGN_OR_RAISE(layout.stripe_count,
                               root.GetScalar<uint32_t>(stripe_group_fields::kStripeCount, 0));
        PAIMON_ASSIGN_OR_RAISE(layout.offsets, GetScalarVectorOrEmpty<uint32_t>(
                                                   root, stripe_group_fields::kStreamOffsets));
        PAIMON_ASSIGN_OR_RAISE(layout.sizes, GetScalarVectorOrEmpty<uint32_t>(
                                                 root, stripe_group_fields::kStreamSizes));
        if (layout.stripe_count != expected_stripes ||
            layout.offsets.size() != layout.sizes.size() ||
            (layout.stripe_count > 0 && layout.offsets.size() % layout.stripe_count != 0) ||
            (layout.stripe_count == 0 && !layout.offsets.empty())) {
            return Status::Invalid("corrupt Nimble stripe group: invalid raw layout");
        }
        layout.stream_count =
            layout.stripe_count == 0
                ? 0
                : static_cast<uint32_t>(layout.offsets.size() / layout.stripe_count);
        return layout;
    }

    // Stream-major layout: one Nimble-encoded uint32 array of offsets and of sizes per stream,
    // optionally with the list of stripes where the stream has data (the sparse layout).
    PAIMON_ASSIGN_OR_RAISE(layout.stripe_count,
                           root.GetScalar<uint32_t>(stream_major_fields::kStripeCount, 0));
    PAIMON_ASSIGN_OR_RAISE(layout.stream_count,
                           root.GetScalar<uint32_t>(stream_major_fields::kStreamCount, 0));
    if (layout.stripe_count != expected_stripes) {
        return Status::Invalid("corrupt Nimble stripe group: stripe count mismatch");
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> offset_entries,
                           root.GetTableVector(stream_major_fields::kStreamOffsets));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> size_entries,
                           root.GetTableVector(stream_major_fields::kStreamSizes));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> stripe_entries,
                           root.GetTableVector(stream_major_fields::kStreamStripes));
    if (!offset_entries || !size_entries || offset_entries->size() != layout.stream_count ||
        size_entries->size() != layout.stream_count ||
        (stripe_entries && stripe_entries->size() != layout.stream_count)) {
        return Status::Invalid("corrupt Nimble stripe group: invalid stream-major layout");
    }
    const size_t cells = static_cast<size_t>(layout.stripe_count) * layout.stream_count;
    layout.offsets.assign(cells, 0);
    layout.sizes.assign(cells, 0);
    // Stripe-group arrays always use a fixed-width row count.
    DecodeArena arena;
    Decoder decoder(/*varint_row_count=*/false, &arena);
    for (uint32_t stream = 0; stream < layout.stream_count; ++stream) {
        PAIMON_ASSIGN_OR_RAISE(std::string_view offsets_data,
                               EncodedStreamData((*offset_entries)[stream]));
        PAIMON_ASSIGN_OR_RAISE(std::string_view sizes_data,
                               EncodedStreamData((*size_entries)[stream]));
        if (offsets_data.empty() || sizes_data.empty()) {
            continue;  // No data in any stripe.
        }
        std::vector<uint32_t> stripe_list;
        bool all_stripes = true;
        if (stripe_entries) {
            PAIMON_ASSIGN_OR_RAISE(std::string_view stripes_data,
                                   EncodedStreamData((*stripe_entries)[stream]));
            if (!stripes_data.empty()) {
                all_stripes = false;
                // The list may use an encoding the reader lacks, such as EliasFano.
                Status status = decoder.DecodeIntegers<uint32_t>(stripes_data, layout.stripe_count,
                                                                 &stripe_list);
                if (!status.ok()) {
                    return status.WithMessage(
                        "stripe list of stream ", stream,
                        " in the stream-major stripe group layout: ", status.message());
                }
            }
        }
        if (all_stripes) {
            stripe_list.resize(layout.stripe_count);
            for (uint32_t i = 0; i < layout.stripe_count; ++i) {
                stripe_list[i] = i;
            }
        }
        const auto count = static_cast<uint32_t>(stripe_list.size());
        std::vector<uint32_t> offsets;
        std::vector<uint32_t> sizes;
        PAIMON_RETURN_NOT_OK(decoder.DecodeIntegers<uint32_t>(offsets_data, count, &offsets));
        PAIMON_RETURN_NOT_OK(decoder.DecodeIntegers<uint32_t>(sizes_data, count, &sizes));
        if (offsets.size() != count || sizes.size() != count) {
            return Status::Invalid("corrupt Nimble stripe group: stream array size mismatch");
        }
        for (uint32_t i = 0; i < count; ++i) {
            if (stripe_list[i] >= layout.stripe_count) {
                return Status::Invalid("corrupt Nimble stripe group: stream stripe out of range");
            }
            const size_t cell = static_cast<size_t>(stripe_list[i]) * layout.stream_count + stream;
            layout.offsets[cell] = offsets[i];
            layout.sizes[cell] = sizes[i];
        }
    }
    return layout;
}

Result<std::vector<SchemaNodeInfo>> ParseSchema(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> nodes,
                           root.GetTableVector(schema_fields::kNodes));
    std::vector<SchemaNodeInfo> result;
    if (!nodes) {
        return result;
    }
    result.reserve(nodes->size());
    for (const FlatTable& node : *nodes) {
        SchemaNodeInfo info;
        PAIMON_ASSIGN_OR_RAISE(uint8_t kind, node.GetScalar<uint8_t>(schema_fields::kKind, 0));
        info.kind = static_cast<Kind>(kind);
        PAIMON_ASSIGN_OR_RAISE(info.children,
                               node.GetScalar<uint32_t>(schema_fields::kChildren, 0));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> name,
                               node.GetString(schema_fields::kName));
        if (name) {
            info.name = std::string(*name);
        }
        PAIMON_ASSIGN_OR_RAISE(info.offset, node.GetScalar<uint32_t>(schema_fields::kOffset, 0));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> attributes,
                               node.GetTableVector(schema_fields::kAttributes));
        if (attributes) {
            for (const FlatTable& attribute : *attributes) {
                PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> key,
                                       attribute.GetString(schema_fields::kPairKey));
                PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> value,
                                       attribute.GetString(schema_fields::kPairValue));
                info.attributes.emplace_back(std::string(key.value_or("")),
                                             std::string(value.value_or("")));
            }
        }
        result.push_back(std::move(info));
    }
    return result;
}

std::string SerializeSchema(const std::vector<SchemaNodeInfo>& nodes) {
    FlatBuilder builder;
    std::vector<FlatBuilder::Offset> node_offsets;
    node_offsets.reserve(nodes.size());
    for (const SchemaNodeInfo& node : nodes) {
        FlatBuilder::Offset name = 0;
        if (node.name) {
            name = builder.CreateString(*node.name);
        }
        FlatBuilder::Offset attributes = 0;
        if (!node.attributes.empty()) {
            std::vector<FlatBuilder::Offset> pairs;
            for (const auto& [key, value] : node.attributes) {
                const FlatBuilder::Offset key_offset = builder.CreateString(key);
                const FlatBuilder::Offset value_offset = builder.CreateString(value);
                builder.StartTable();
                builder.AddOffset(schema_fields::kPairKey, key_offset);
                builder.AddOffset(schema_fields::kPairValue, value_offset);
                pairs.push_back(builder.EndTable());
            }
            attributes = builder.CreateOffsetVector(pairs);
        }
        builder.StartTable();
        builder.AddScalar<uint32_t>(schema_fields::kChildren, node.children, 0);
        builder.AddOffset(schema_fields::kName, name);
        builder.AddScalar<uint32_t>(schema_fields::kOffset, node.offset, 0);
        builder.AddOffset(schema_fields::kAttributes, attributes);
        builder.AddScalar<uint8_t>(schema_fields::kKind, static_cast<uint8_t>(node.kind), 0);
        node_offsets.push_back(builder.EndTable());
    }
    const FlatBuilder::Offset nodes_offset = builder.CreateOffsetVector(node_offsets);
    builder.StartTable();
    builder.AddOffset(schema_fields::kNodes, nodes_offset);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

Result<MetadataEntries> ParseMetadata(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> entries,
                           root.GetTableVector(metadata_fields::kEntries));
    MetadataEntries result;
    if (!entries) {
        return result;
    }
    for (const FlatTable& entry : *entries) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> key,
                               entry.GetString(metadata_fields::kKey));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> value,
                               entry.GetString(metadata_fields::kValue));
        result.emplace_back(std::string(key.value_or("")), std::string(value.value_or("")));
    }
    return result;
}

std::string SerializeMetadata(const MetadataEntries& entries) {
    FlatBuilder builder;
    std::vector<FlatBuilder::Offset> entry_offsets;
    entry_offsets.reserve(entries.size());
    for (const auto& [key, value] : entries) {
        const FlatBuilder::Offset key_offset = builder.CreateString(key);
        const FlatBuilder::Offset value_offset = builder.CreateString(value);
        builder.StartTable();
        builder.AddOffset(metadata_fields::kKey, key_offset);
        builder.AddOffset(metadata_fields::kValue, value_offset);
        entry_offsets.push_back(builder.EndTable());
    }
    const FlatBuilder::Offset entries_offset = builder.CreateOffsetVector(entry_offsets);
    builder.StartTable();
    builder.AddOffset(metadata_fields::kEntries, entries_offset);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

std::string SerializeStats(uint64_t raw_size) {
    FlatBuilder builder;
    builder.StartTable();
    builder.AddScalar<uint64_t>(stats_fields::kRawSize, raw_size, 0);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

Result<FileProperties> ParseFileProperties(std::string_view data) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> required_features,
                           root.GetBytes(properties_fields::kRequiredFeatures));
    if (required_features) {
        for (char byte : *required_features) {
            if (byte != 0) {
                return Status::NotImplemented(
                    "Nimble file requires format features this reader does not support");
            }
        }
    }
    PAIMON_ASSIGN_OR_RAISE(
        uint8_t storage_omitted,
        root.GetScalar<uint8_t>(properties_fields::kClusterIndexKeyColumnStorageOmitted, 0));
    if (storage_omitted != 0) {
        return Status::NotImplemented(
            "Nimble files that store cluster index key columns only in the index are not "
            "supported");
    }
    FileProperties properties;
    PAIMON_ASSIGN_OR_RAISE(std::optional<FlatTable> compact,
                           root.GetTable(properties_fields::kCompactEncoding));
    if (compact) {
        PAIMON_ASSIGN_OR_RAISE(uint8_t row_count,
                               compact->GetScalar<uint8_t>(properties_fields::kCompactRowCount, 0));
        properties.compact_row_count = row_count != 0;
    }
    PAIMON_ASSIGN_OR_RAISE(uint8_t top_level_nulls,
                           root.GetScalar<uint8_t>(properties_fields::kHasTopLevelNulls, 0));
    properties.has_top_level_nulls = top_level_nulls != 0;
    return properties;
}

}  // namespace paimon::nimble
