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
#include <string_view>

// On-disk enumerations and constants of the Nimble file format. The values match the reference
// implementation and must never change: they are written to files.

namespace paimon::nimble {

/// Encoding identifier stored in the first byte of every encoded array.
enum class EncodingType : uint8_t {
    kTrivial = 0,
    kRle = 1,
    kDictionary = 2,
    kFixedBitWidth = 3,
    kSentinel = 4,
    kNullable = 5,
    kSparseBool = 6,
    kVarint = 7,
    kDelta = 8,
    kConstant = 9,
    kMainlyConstant = 10,
    kPrefix = 11,
    kAlp = 12,
};

/// The name of the encoding identifier `encoding` for messages, including the encodings this
/// reader does not decode; "unknown" for identifiers the format does not define.
constexpr std::string_view EncodingTypeName(uint8_t encoding) {
    constexpr std::string_view kNames[] = {
        "Trivial",
        "RLE",
        "Dictionary",
        "FixedBitWidth",
        "Sentinel",
        "Nullable",
        "SparseBool",
        "Varint",
        "Delta",
        "Constant",
        "MainlyConstant",
        "Prefix",
        "ALP",
        "PFOR",
        "SimdForBitpack",
        "BlockBitPacking",
        "SubIntSplit",
        "FrequencyPartition",
        "FOR",
        "Fsst",
        "Huffman",
        "DeltaBlock",
        "SharedDictionary",
        "Slice",
        "EliasFano",
        "unknown",
        "ALPRD",
        "PartitionedEliasFano",
        "BlockBitPackingV2",
        "Sequence",
        "Reversed",
        "MainlyInteger",
    };
    return encoding < sizeof(kNames) / sizeof(kNames[0]) ? kNames[encoding] : "unknown";
}

/// Element type stored in the second byte of every encoded array.
enum class DataType : uint8_t {
    kUndefined = 0,
    kInt8 = 1,
    kUint8 = 2,
    kInt16 = 3,
    kUint16 = 4,
    kInt32 = 5,
    kUint32 = 6,
    kInt64 = 7,
    kUint64 = 8,
    kFloat = 9,
    kDouble = 10,
    kBool = 11,
    kString = 12,
};

/// Compression of chunks, encoding payloads and metadata sections.
enum class CompressionType : uint8_t {
    kUncompressed = 0,
    kZstd = 1,
    kMetaInternal = 2,
    kLz4 = 3,
    kOpenZl = 4,
};

/// Whole-file checksum algorithm recorded in the postscript.
enum class ChecksumType : uint8_t {
    kXxh3_64 = 0,
};

/// Schema node kind (serialization::Kind in Schema.fbs).
enum class Kind : uint8_t {
    kInt8 = 0,
    kUint8 = 1,
    kInt16 = 2,
    kUint16 = 3,
    kInt32 = 4,
    kUint32 = 5,
    kInt64 = 6,
    kUint64 = 7,
    kFloat = 8,
    kDouble = 9,
    kBool = 10,
    kString = 11,
    kBinary = 12,
    kTimestampMicroNano = 13,
    kRow = 50,
    kArray = 51,
    kMap = 52,
    kArrayWithOffsets = 53,
    kSlidingWindowMap = 54,
    kSlidingWindowArray = 55,
    kFlatMapFirst = 100,
    kFlatMapLast = 112,
    kHybridFlatMapFirst = 150,
    kHybridFlatMapLast = 162,
};

/// Magic number in the last two bytes of a Nimble file.
constexpr uint16_t kMagicNumber = 0xA1FA;
/// Format version this implementation writes. Readers accept every minor version of major 0.
constexpr uint16_t kVersionMajor = 0;
constexpr uint16_t kVersionMinor = 1;

/// Postscript: footer size (4), footer compression (1), checksum type (1), checksum (8),
/// major version (2), minor version (2), magic (2).
constexpr uint32_t kPostscriptSize = 20;
/// Leading postscript bytes covered by the file checksum (footer size and compression type).
constexpr uint32_t kChecksummedPostscriptPrefixSize = 5;

/// Chunk header: 4 bytes compressed length and 1 byte compression type.
constexpr uint32_t kChunkHeaderSize = 5;

/// Metadata sections larger than this are zstd compressed by the writer.
constexpr uint32_t kMetadataCompressionThreshold = 64 * 1024;
/// A stripe group is closed once its estimated metadata reaches this size (13 bytes per entry).
constexpr uint64_t kMetadataFlushThreshold = 8 * 1024 * 1024;
constexpr uint64_t kStripeGroupBytesPerEntry = 13;

/// Maximum length of a string retained in chunk statistics bounds.
constexpr uint32_t kMaxChunkStringStatSize = 64;

/// FlatBuffers file identifier of a stream-major stripe group ("SGL" + layout '1').
constexpr std::string_view kStreamMajorLayoutIdentifier = "SGL1";

constexpr std::string_view kSchemaSection = "columnar.schema";
constexpr std::string_view kMetadataSection = "columnar.metadata";
constexpr std::string_view kStatsSection = "columnar.stats";
/// File-level column statistics, which the reference writer records by default in place of
/// `kStatsSection`.
constexpr std::string_view kVectorizedStatsSection = "columnar.vectorized_stats";
constexpr std::string_view kChunkStatsSection = "columnar.chunk.stats";
constexpr std::string_view kChunkStatsV2Section = "columnar.chunk.stats.v2";
constexpr std::string_view kPropertiesSection = "columnar.properties";

/// Byte width of one value of `type`; 1 for bool and 0 for strings and undefined.
inline constexpr uint32_t DataTypeWidth(DataType type) {
    switch (type) {
        case DataType::kInt8:
        case DataType::kUint8:
        case DataType::kBool:
            return 1;
        case DataType::kInt16:
        case DataType::kUint16:
            return 2;
        case DataType::kInt32:
        case DataType::kUint32:
        case DataType::kFloat:
            return 4;
        case DataType::kInt64:
        case DataType::kUint64:
        case DataType::kDouble:
            return 8;
        default:
            return 0;
    }
}

inline constexpr bool IsIntegerDataType(DataType type) {
    return type >= DataType::kInt8 && type <= DataType::kUint64;
}

inline constexpr bool IsSignedDataType(DataType type) {
    return type == DataType::kInt8 || type == DataType::kInt16 || type == DataType::kInt32 ||
           type == DataType::kInt64;
}

inline constexpr bool IsFloatingDataType(DataType type) {
    return type == DataType::kFloat || type == DataType::kDouble;
}

/// The unsigned data type of the same width, which the format uses for nested integer arrays (for
/// example RLE run values or dictionary alphabets). Other types are returned unchanged.
inline constexpr DataType PhysicalDataType(DataType type) {
    switch (type) {
        case DataType::kInt8:
            return DataType::kUint8;
        case DataType::kInt16:
            return DataType::kUint16;
        case DataType::kInt32:
            return DataType::kUint32;
        case DataType::kInt64:
            return DataType::kUint64;
        default:
            return type;
    }
}

inline constexpr bool IsScalarKind(Kind kind) {
    return static_cast<uint8_t>(kind) <= static_cast<uint8_t>(Kind::kBinary);
}

inline constexpr bool IsFlatMapKind(Kind kind) {
    return kind >= Kind::kFlatMapFirst && kind <= Kind::kFlatMapLast;
}

inline constexpr bool IsHybridFlatMapKind(Kind kind) {
    return kind >= Kind::kHybridFlatMapFirst && kind <= Kind::kHybridFlatMapLast;
}

}  // namespace paimon::nimble
