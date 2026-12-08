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

#include "paimon/format/nimble/nimble_stats.h"

#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <map>
#include <type_traits>
#include <unordered_map>
#include <utility>

#include "arrow/api.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/format/column_stats.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/format/nimble/nimble_flatbuffers.h"

namespace paimon::nimble {

namespace {

namespace v1_fields {
constexpr int32_t kStreamCount = 0;
constexpr int32_t kChunkCounts = 1;
constexpr int32_t kChunkRows = 2;
constexpr int32_t kChunkNullCounts = 4;
}  // namespace v1_fields

namespace v2_fields {
constexpr int32_t kStreamCount = 0;
constexpr int32_t kChunkCounts = 1;
constexpr int32_t kChunkRows = 2;
constexpr int32_t kChunkOffsets = 3;
constexpr int32_t kChunkNullCounts = 4;
constexpr int32_t kMinValues = 5;
constexpr int32_t kMaxValues = 6;
constexpr int32_t kMinMaxPresent = 7;
}  // namespace v2_fields

constexpr int32_t kEncodedStreamData = 0;

bool SameType(const ChunkBound& a, const ChunkBound& b) {
    return a.index() == b.index();
}

/// a < b for bounds of the same type, ordering floating point like Paimon: -0.0 < +0.0.
bool BoundLess(const ChunkBound& a, const ChunkBound& b) {
    return std::visit(
        [&b](const auto& lhs) {
            using T = std::decay_t<decltype(lhs)>;
            if constexpr (std::is_floating_point_v<T>) {
                return FieldsComparator::CompareFloatingPoint(lhs, std::get<T>(b)) < 0;
            } else {
                return lhs < std::get<T>(b);
            }
        },
        a);
}

FlatBuilder::Offset CreateEncodedStream(FlatBuilder* builder, std::string_view encoded) {
    const FlatBuilder::Offset data = builder->CreateBytes(encoded);
    builder->StartTable();
    builder->AddOffset(kEncodedStreamData, data);
    return builder->EndTable();
}

FlatBuilder::Offset CreateEmptyEncodedStream(FlatBuilder* builder) {
    builder->StartTable();
    return builder->EndTable();
}

template <typename V, typename P>
Result<std::string> EncodeBoundArray(const Encoder& encoder, DataType data_type,
                                     const std::vector<std::optional<ChunkBound>>& bounds) {
    std::vector<P> bits(bounds.size(), 0);
    for (size_t i = 0; i < bounds.size(); ++i) {
        if (bounds[i]) {
            const V value = std::get<V>(*bounds[i]);
            std::memcpy(&bits[i], &value, sizeof(P));
        }
    }
    return encoder.EncodeNumeric<P>(data_type, bits.data(), static_cast<uint32_t>(bits.size()));
}

Result<std::string> EncodeBounds(const Encoder& encoder, size_t type_index,
                                 const std::vector<std::optional<ChunkBound>>& bounds) {
    switch (type_index) {
        case 0:
            return EncodeBoundArray<int8_t, uint8_t>(encoder, DataType::kInt8, bounds);
        case 1:
            return EncodeBoundArray<uint8_t, uint8_t>(encoder, DataType::kUint8, bounds);
        case 2:
            return EncodeBoundArray<int16_t, uint16_t>(encoder, DataType::kInt16, bounds);
        case 3:
            return EncodeBoundArray<uint16_t, uint16_t>(encoder, DataType::kUint16, bounds);
        case 4:
            return EncodeBoundArray<int32_t, uint32_t>(encoder, DataType::kInt32, bounds);
        case 5:
            return EncodeBoundArray<uint32_t, uint32_t>(encoder, DataType::kUint32, bounds);
        case 6:
            return EncodeBoundArray<int64_t, uint64_t>(encoder, DataType::kInt64, bounds);
        case 7:
            return EncodeBoundArray<uint64_t, uint64_t>(encoder, DataType::kUint64, bounds);
        case 8:
            return EncodeBoundArray<float, uint32_t>(encoder, DataType::kFloat, bounds);
        case 9:
            return EncodeBoundArray<double, uint64_t>(encoder, DataType::kDouble, bounds);
        case 10: {
            std::vector<uint8_t> values(bounds.size(), 0);
            for (size_t i = 0; i < bounds.size(); ++i) {
                if (bounds[i]) {
                    values[i] = std::get<bool>(*bounds[i]) ? 1 : 0;
                }
            }
            return encoder.EncodeBool(values.data(), static_cast<uint32_t>(values.size()));
        }
        case 11: {
            std::vector<std::string_view> values(bounds.size());
            for (size_t i = 0; i < bounds.size(); ++i) {
                if (bounds[i]) {
                    values[i] = std::get<std::string>(*bounds[i]);
                }
            }
            return encoder.EncodeString(values.data(), static_cast<uint32_t>(values.size()));
        }
        default:
            return Status::Invalid("unknown Nimble chunk bound type");
    }
}

template <typename V, typename P>
Status DecodeBoundArray(const Decoder& decoder, std::string_view data, uint32_t count,
                        std::vector<ChunkBound>* bounds) {
    std::vector<P> bits;
    PAIMON_RETURN_NOT_OK(decoder.DecodeNumeric<P>(data, count, &bits, nullptr));
    for (P bit_value : bits) {
        V value;
        std::memcpy(&value, &bit_value, sizeof(V));
        bounds->emplace_back(value);
    }
    return Status::OK();
}

Status DecodeBounds(const Decoder& decoder, std::string_view data, uint32_t count,
                    std::vector<ChunkBound>* bounds) {
    PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder.ReadPrefix(data));
    switch (prefix.data_type) {
        case DataType::kInt8:
            return DecodeBoundArray<int8_t, uint8_t>(decoder, data, count, bounds);
        case DataType::kUint8:
            return DecodeBoundArray<uint8_t, uint8_t>(decoder, data, count, bounds);
        case DataType::kInt16:
            return DecodeBoundArray<int16_t, uint16_t>(decoder, data, count, bounds);
        case DataType::kUint16:
            return DecodeBoundArray<uint16_t, uint16_t>(decoder, data, count, bounds);
        case DataType::kInt32:
            return DecodeBoundArray<int32_t, uint32_t>(decoder, data, count, bounds);
        case DataType::kUint32:
            return DecodeBoundArray<uint32_t, uint32_t>(decoder, data, count, bounds);
        case DataType::kInt64:
            return DecodeBoundArray<int64_t, uint64_t>(decoder, data, count, bounds);
        case DataType::kUint64:
            return DecodeBoundArray<uint64_t, uint64_t>(decoder, data, count, bounds);
        case DataType::kFloat:
            return DecodeBoundArray<float, uint32_t>(decoder, data, count, bounds);
        case DataType::kDouble:
            return DecodeBoundArray<double, uint64_t>(decoder, data, count, bounds);
        case DataType::kBool: {
            std::vector<uint8_t> values;
            PAIMON_RETURN_NOT_OK(decoder.DecodeBool(data, count, &values, nullptr));
            for (uint8_t value : values) {
                bounds->emplace_back(value != 0);
            }
            return Status::OK();
        }
        case DataType::kString: {
            std::vector<std::string_view> values;
            PAIMON_RETURN_NOT_OK(decoder.DecodeString(data, count, &values, nullptr));
            for (std::string_view value : values) {
                bounds->emplace_back(std::string(value));
            }
            return Status::OK();
        }
        default:
            return Status::Invalid("corrupt Nimble chunk statistics: unknown bound type");
    }
}

Result<std::string_view> GetEncodedStream(const FlatTable& table, int32_t field) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<FlatTable> stream, table.GetTable(field));
    if (!stream) {
        return std::string_view();
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> data,
                           stream->GetBytes(kEncodedStreamData));
    return data.value_or(std::string_view());
}

Result<std::vector<FlatTable>> GetTableVectorOrEmpty(const FlatTable& table, int32_t field) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<FlatTable>> tables,
                           table.GetTableVector(field));
    if (!tables) {
        return std::vector<FlatTable>();
    }
    return std::move(*tables);
}

Result<std::vector<uint32_t>> DecodeEncodedUint32s(const Decoder& decoder, std::string_view data,
                                                   uint32_t count) {
    std::vector<uint32_t> values;
    if (data.empty()) {
        return values;
    }
    PAIMON_RETURN_NOT_OK(decoder.DecodeIntegers<uint32_t>(data, count, &values));
    return values;
}

/// Merges `bound` into a running minimum or maximum, returning false on a type mismatch.
bool MergeBound(const ChunkBound& bound, bool is_min, std::optional<ChunkBound>* target) {
    if (!*target) {
        *target = bound;
        return true;
    }
    if (!SameType(**target, bound)) {
        return false;
    }
    if (is_min ? BoundLess(bound, **target) : BoundLess(**target, bound)) {
        *target = bound;
    }
    return true;
}

template <typename T>
std::optional<T> BoundAs(const std::optional<ChunkBound>& bound) {
    if (!bound || !std::holds_alternative<T>(*bound)) {
        return std::nullopt;
    }
    return std::get<T>(*bound);
}

/// Floating-point bounds as Paimon statistics. Other writers may record either zero as the bound
/// of a chunk holding both, so a zero bound is widened to cover -0.0 and +0.0, which Paimon
/// orders apart. NaN bounds, which the reference writer never writes, leave the bounds unknown.
template <typename T>
std::pair<std::optional<T>, std::optional<T>> FloatingPointBounds(
    const std::optional<ChunkBound>& min, const std::optional<ChunkBound>& max) {
    std::optional<T> lower = BoundAs<T>(min);
    std::optional<T> upper = BoundAs<T>(max);
    if (!lower || !upper || std::isnan(*lower) || std::isnan(*upper)) {
        return {std::nullopt, std::nullopt};
    }
    if (*lower == 0) {
        lower = -static_cast<T>(0);
    }
    if (*upper == 0) {
        upper = static_cast<T>(0);
    }
    return {lower, upper};
}

/// The sum of two counts, unknown when either is.
std::optional<uint64_t> AddCounts(const std::optional<uint64_t>& a,
                                  const std::optional<uint64_t>& b) {
    if (!a || !b) {
        return std::nullopt;
    }
    return *a + *b;
}

/// Whether the merged chunk statistics `stats` of a stream cover the `rows` rows it holds and
/// count no more nulls than that, else why not in `reason`. The data of the stream is not read:
/// statistics that claim fewer or more rows than the stream holds describe other values.
bool CoversRows(const StreamStripeStats& stats, uint64_t rows, std::string* reason) {
    if (stats.rows != rows) {
        *reason = "its chunk statistics cover " + std::to_string(stats.rows) + " rows of " +
                  std::to_string(rows);
        return false;
    }
    if (stats.null_count && *stats.null_count > stats.rows) {
        *reason = "its chunk statistics count " + std::to_string(*stats.null_count) +
                  " nulls among " + std::to_string(stats.rows) + " rows";
        return false;
    }
    return true;
}

/// The rows of a stripe a ROW node's nulls stream marks null, from its statistics `stats`, which
/// are null when the stream is absent from the stripe. The stream stores the validity flags as
/// plain bools and is written only for a stripe holding a null, so absent means no row is null.
/// Paimon and the reference writer with chunking count the false flags as the chunk's nulls, but
/// the reference writer without chunking counts the nulls of the bool data, always none. A present
/// stream recording no null is therefore of unknown scope, and its nulls are unknown.
std::optional<uint64_t> NullsStreamNullCount(const StreamStripeStats* stats) {
    if (stats == nullptr) {
        return 0;
    }
    if (stats->null_count && *stats->null_count == 0) {
        return std::nullopt;
    }
    return stats->null_count;
}

Timestamp MicrosToTimestamp(int64_t micros, int32_t extra_nanos) {
    int64_t millis = micros / 1000;
    int64_t remainder = micros % 1000;
    if (remainder < 0) {
        remainder += 1000;
        --millis;
    }
    return Timestamp(millis, static_cast<int32_t>(remainder * 1000) + extra_nanos);
}

/// `timestamp` floored to `unit`, as the reader floors a value it decodes in a coarser unit than
/// the one it was written in.
Timestamp FloorToUnit(const Timestamp& timestamp, arrow::TimeUnit::type unit) {
    switch (unit) {
        case arrow::TimeUnit::SECOND: {
            const int64_t millis = timestamp.GetMillisecond();
            int64_t remainder = millis % 1000;
            if (remainder < 0) {
                remainder += 1000;
            }
            return Timestamp(millis - remainder, 0);
        }
        case arrow::TimeUnit::MILLI:
            return Timestamp(timestamp.GetMillisecond(), 0);
        default:
            return timestamp;
    }
}

struct ColumnAccumulator {
    std::optional<int64_t> null_count = 0;
    bool bounds_known = true;
    std::optional<ChunkBound> min;
    std::optional<ChunkBound> max;
};

bool HasBounds(Kind kind) {
    return IsScalarKind(kind) || kind == Kind::kTimestampMicroNano;
}

Result<std::unique_ptr<ColumnStats>> MakeColumnStats(const std::shared_ptr<arrow::DataType>& type,
                                                     const ColumnAccumulator& acc) {
    const std::optional<int64_t> nulls = acc.null_count;
    const std::optional<ChunkBound> min = acc.bounds_known ? acc.min : std::nullopt;
    const std::optional<ChunkBound> max = acc.bounds_known ? acc.max : std::nullopt;
    switch (type->id()) {
        case arrow::Type::BOOL:
            return ColumnStats::CreateBooleanColumnStats(BoundAs<bool>(min), BoundAs<bool>(max),
                                                         nulls);
        case arrow::Type::INT8:
            return ColumnStats::CreateTinyIntColumnStats(BoundAs<int8_t>(min), BoundAs<int8_t>(max),
                                                         nulls);
        case arrow::Type::INT16:
            return ColumnStats::CreateSmallIntColumnStats(BoundAs<int16_t>(min),
                                                          BoundAs<int16_t>(max), nulls);
        case arrow::Type::INT32:
        case arrow::Type::TIME32:
            return ColumnStats::CreateIntColumnStats(BoundAs<int32_t>(min), BoundAs<int32_t>(max),
                                                     nulls);
        case arrow::Type::DATE32:
            return ColumnStats::CreateDateColumnStats(BoundAs<int32_t>(min), BoundAs<int32_t>(max),
                                                      nulls);
        case arrow::Type::INT64:
        case arrow::Type::TIME64:
            return ColumnStats::CreateBigIntColumnStats(BoundAs<int64_t>(min),
                                                        BoundAs<int64_t>(max), nulls);
        case arrow::Type::FLOAT: {
            const auto [lower, upper] = FloatingPointBounds<float>(min, max);
            return ColumnStats::CreateFloatColumnStats(lower, upper, nulls);
        }
        case arrow::Type::DOUBLE: {
            const auto [lower, upper] = FloatingPointBounds<double>(min, max);
            return ColumnStats::CreateDoubleColumnStats(lower, upper, nulls);
        }
        case arrow::Type::STRING:
            return ColumnStats::CreateStringColumnStats(BoundAs<std::string>(min),
                                                        BoundAs<std::string>(max), nulls);
        case arrow::Type::BINARY:
            return ColumnStats::CreateStringColumnStats(std::nullopt, std::nullopt, nulls);
        case arrow::Type::TIMESTAMP: {
            auto timestamp_type = checked_pointer_cast<arrow::TimestampType>(type);
            const std::optional<int64_t> min_micros = BoundAs<int64_t>(min);
            const std::optional<int64_t> max_micros = BoundAs<int64_t>(max);
            std::optional<Timestamp> min_ts;
            std::optional<Timestamp> max_ts;
            if (min_micros && max_micros) {
                // Microsecond bounds drop the sub-microsecond part, so a nanosecond maximum is
                // rounded up to the end of its microsecond. Coarser units floor both bounds like
                // the values read in them, which the floored bounds then still bound.
                const arrow::TimeUnit::type unit = timestamp_type->unit();
                const int32_t max_extra = unit == arrow::TimeUnit::NANO ? 999 : 0;
                min_ts = FloorToUnit(MicrosToTimestamp(*min_micros, 0), unit);
                max_ts = FloorToUnit(MicrosToTimestamp(*max_micros, max_extra), unit);
            }
            return ColumnStats::CreateTimestampColumnStats(
                min_ts, max_ts, nulls, DateTimeUtils::GetPrecisionFromType(timestamp_type));
        }
        case arrow::Type::DECIMAL128: {
            const auto& decimal_type = checked_cast<const arrow::Decimal128Type&>(*type);
            const std::optional<int64_t> min_value = BoundAs<int64_t>(min);
            const std::optional<int64_t> max_value = BoundAs<int64_t>(max);
            std::optional<Decimal> min_decimal;
            std::optional<Decimal> max_decimal;
            if (min_value && max_value) {
                min_decimal = Decimal::FromUnscaledLong(*min_value, decimal_type.precision(),
                                                        decimal_type.scale());
                max_decimal = Decimal::FromUnscaledLong(*max_value, decimal_type.precision(),
                                                        decimal_type.scale());
            }
            return ColumnStats::CreateDecimalColumnStats(
                min_decimal, max_decimal, nulls, decimal_type.precision(), decimal_type.scale());
        }
        case arrow::Type::LIST:
            return ColumnStats::CreateNestedColumnStats(FieldType::ARRAY, nulls);
        case arrow::Type::MAP:
            return ColumnStats::CreateNestedColumnStats(FieldType::MAP, nulls);
        case arrow::Type::STRUCT:
            return ColumnStats::CreateNestedColumnStats(FieldType::STRUCT, nulls);
        default:
            return Status::NotImplemented("cannot build Nimble statistics for type ",
                                          type->ToString());
    }
}

}  // namespace

bool TruncateStringBounds(std::string* min, std::string* max) {
    if (min->size() > kMaxChunkStringStatSize) {
        min->resize(kMaxChunkStringStatSize);
    }
    if (max->size() <= kMaxChunkStringStatSize) {
        return true;
    }
    max->resize(kMaxChunkStringStatSize);
    for (size_t i = max->size(); i > 0; --i) {
        auto byte = static_cast<uint8_t>((*max)[i - 1]);
        if (byte != 0xff) {
            (*max)[i - 1] = static_cast<char>(byte + 1);
            max->resize(i);
            return true;
        }
    }
    return false;
}

StreamStripeStats MergeChunks(const std::vector<ChunkInfo>& chunks) {
    StreamStripeStats stats;
    if (chunks.empty()) {
        return stats;
    }
    stats.present = true;
    for (const ChunkInfo& chunk : chunks) {
        stats.rows += chunk.rows;
        if (stats.null_count && chunk.null_count) {
            *stats.null_count += *chunk.null_count;
        } else {
            stats.null_count.reset();
        }
        if (chunk.null_count && chunk.rows <= *chunk.null_count) {
            continue;
        }
        if (!chunk.min || !chunk.max) {
            stats.bounds_complete = false;
            continue;
        }
        if (!MergeBound(*chunk.min, /*is_min=*/true, &stats.min) ||
            !MergeBound(*chunk.max, /*is_min=*/false, &stats.max)) {
            stats.bounds_complete = false;
        }
    }
    return stats;
}

Result<std::string> SerializeChunkStatsGroup(
    const std::vector<std::vector<std::vector<ChunkInfo>>>& group, uint32_t stream_count,
    const Encoder& encoder) {
    const auto stripe_count = static_cast<uint32_t>(group.size());
    auto stream_chunks = [&](uint32_t stripe, uint32_t stream) -> const std::vector<ChunkInfo>* {
        if (stream < group[stripe].size()) {
            return &group[stripe][stream];
        }
        return nullptr;
    };

    std::vector<uint32_t> chunk_counts(static_cast<size_t>(stream_count) * stripe_count, 0);
    std::vector<uint32_t> rows;
    std::vector<uint32_t> offsets;
    std::vector<uint32_t> null_counts;
    std::vector<uint8_t> present;
    bool has_bounds = false;
    for (uint32_t stream = 0; stream < stream_count; ++stream) {
        uint32_t accumulated_chunks = 0;
        for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
            const std::vector<ChunkInfo>* chunks = stream_chunks(stripe, stream);
            if (chunks != nullptr) {
                uint32_t accumulated_rows = 0;
                uint32_t accumulated_offset = 0;
                for (const ChunkInfo& chunk : *chunks) {
                    if (!chunk.null_count) {
                        return Status::Invalid("Nimble chunk statistics need every null count");
                    }
                    accumulated_rows += chunk.rows;
                    rows.push_back(accumulated_rows);
                    offsets.push_back(accumulated_offset);
                    null_counts.push_back(*chunk.null_count);
                    accumulated_offset += chunk.size;
                    has_bounds = has_bounds || chunk.min.has_value();
                    ++accumulated_chunks;
                }
            }
            chunk_counts[static_cast<size_t>(stream) * stripe_count + stripe] = accumulated_chunks;
        }
    }

    FlatBuilder builder;
    // A group whose stripes write no stream, such as ones in which every column is null, has no
    // chunk: its arrays are empty streams, which read back as no values.
    auto create_uint32_stream =
        [&](const std::vector<uint32_t>& values) -> Result<FlatBuilder::Offset> {
        if (values.empty()) {
            return CreateEmptyEncodedStream(&builder);
        }
        PAIMON_ASSIGN_OR_RAISE(std::string encoded, encoder.EncodeNumeric<uint32_t>(
                                                        DataType::kUint32, values.data(),
                                                        static_cast<uint32_t>(values.size())));
        return CreateEncodedStream(&builder, encoded);
    };
    const FlatBuilder::Offset counts_offset = builder.CreateVector(chunk_counts);
    PAIMON_ASSIGN_OR_RAISE(FlatBuilder::Offset rows_offset, create_uint32_stream(rows));
    PAIMON_ASSIGN_OR_RAISE(FlatBuilder::Offset offsets_offset, create_uint32_stream(offsets));
    PAIMON_ASSIGN_OR_RAISE(FlatBuilder::Offset null_counts_offset,
                           create_uint32_stream(null_counts));

    FlatBuilder::Offset mins_offset = 0;
    FlatBuilder::Offset maxs_offset = 0;
    FlatBuilder::Offset present_offset = 0;
    if (has_bounds) {
        std::vector<FlatBuilder::Offset> mins;
        std::vector<FlatBuilder::Offset> maxs;
        for (uint32_t stream = 0; stream < stream_count; ++stream) {
            std::vector<std::optional<ChunkBound>> stream_mins;
            std::vector<std::optional<ChunkBound>> stream_maxs;
            std::optional<size_t> type_index;
            for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
                const std::vector<ChunkInfo>* chunks = stream_chunks(stripe, stream);
                if (chunks == nullptr) {
                    continue;
                }
                for (const ChunkInfo& chunk : *chunks) {
                    const bool chunk_present = chunk.min.has_value() && chunk.max.has_value() &&
                                               SameType(*chunk.min, *chunk.max) &&
                                               (!type_index || chunk.min->index() == *type_index);
                    present.push_back(chunk_present ? 1 : 0);
                    if (chunk_present) {
                        type_index = chunk.min->index();
                        stream_mins.push_back(chunk.min);
                        stream_maxs.push_back(chunk.max);
                    } else {
                        stream_mins.emplace_back();
                        stream_maxs.emplace_back();
                    }
                }
            }
            if (!type_index) {
                mins.push_back(CreateEmptyEncodedStream(&builder));
                maxs.push_back(CreateEmptyEncodedStream(&builder));
                continue;
            }
            PAIMON_ASSIGN_OR_RAISE(std::string encoded_mins,
                                   EncodeBounds(encoder, *type_index, stream_mins));
            PAIMON_ASSIGN_OR_RAISE(std::string encoded_maxs,
                                   EncodeBounds(encoder, *type_index, stream_maxs));
            mins.push_back(CreateEncodedStream(&builder, encoded_mins));
            maxs.push_back(CreateEncodedStream(&builder, encoded_maxs));
        }
        mins_offset = builder.CreateOffsetVector(mins);
        maxs_offset = builder.CreateOffsetVector(maxs);
        PAIMON_ASSIGN_OR_RAISE(
            std::string encoded_present,
            encoder.EncodeBool(present.data(), static_cast<uint32_t>(present.size())));
        present_offset = CreateEncodedStream(&builder, encoded_present);
    }

    builder.StartTable();
    builder.AddScalar<uint32_t>(v2_fields::kStreamCount, stream_count, 0);
    builder.AddOffset(v2_fields::kChunkCounts, counts_offset);
    builder.AddOffset(v2_fields::kChunkRows, rows_offset);
    builder.AddOffset(v2_fields::kChunkOffsets, offsets_offset);
    builder.AddOffset(v2_fields::kChunkNullCounts, null_counts_offset);
    builder.AddOffset(v2_fields::kMinValues, mins_offset);
    builder.AddOffset(v2_fields::kMaxValues, maxs_offset);
    builder.AddOffset(v2_fields::kMinMaxPresent, present_offset);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

Result<std::vector<std::vector<StreamStripeStats>>> ParseChunkStatsGroup(std::string_view data,
                                                                         bool v2,
                                                                         uint32_t stripe_count,
                                                                         const Decoder& decoder) {
    PAIMON_ASSIGN_OR_RAISE(FlatTable root, FlatTable::GetRoot(data));
    std::vector<std::vector<StreamStripeStats>> result(stripe_count);
    if (!v2) {
        PAIMON_ASSIGN_OR_RAISE(uint32_t stream_count,
                               root.GetScalar<uint32_t>(v1_fields::kStreamCount, 0));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<uint32_t>> counts,
                               root.GetScalarVector<uint32_t>(v1_fields::kChunkCounts));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<uint32_t>> rows,
                               root.GetScalarVector<uint32_t>(v1_fields::kChunkRows));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<uint32_t>> nulls,
                               root.GetScalarVector<uint32_t>(v1_fields::kChunkNullCounts));
        const std::vector<uint32_t> empty;
        const std::vector<uint32_t>& chunk_counts = counts ? *counts : empty;
        const std::vector<uint32_t>& chunk_rows = rows ? *rows : empty;
        if (chunk_counts.size() != static_cast<size_t>(stripe_count) * stream_count) {
            return Status::Invalid("corrupt Nimble chunk statistics: chunk count size mismatch");
        }
        for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
            result[stripe].resize(stream_count);
            for (uint32_t stream = 0; stream < stream_count; ++stream) {
                const size_t index = static_cast<size_t>(stripe) * stream_count + stream;
                const uint32_t begin = index > 0 ? chunk_counts[index - 1] : 0;
                const uint32_t end = chunk_counts[index];
                if (end < begin || end > chunk_rows.size()) {
                    return Status::Invalid("corrupt Nimble chunk statistics: invalid chunk range");
                }
                StreamStripeStats& stats = result[stripe][stream];
                stats.bounds_complete = false;
                if (end == begin) {
                    continue;
                }
                stats.present = true;
                stats.rows = chunk_rows[end - 1];
                if (nulls && nulls->size() >= end) {
                    for (uint32_t chunk = begin; chunk < end; ++chunk) {
                        *stats.null_count += (*nulls)[chunk];
                    }
                } else {
                    // Files written before per-chunk null counts were added leave them unknown,
                    // which is not the same as every row being null.
                    stats.null_count.reset();
                }
            }
        }
        return result;
    }

    PAIMON_ASSIGN_OR_RAISE(uint32_t stream_count,
                           root.GetScalar<uint32_t>(v2_fields::kStreamCount, 0));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<uint32_t>> counts,
                           root.GetScalarVector<uint32_t>(v2_fields::kChunkCounts));
    std::vector<uint32_t> chunk_counts;
    if (counts) {
        chunk_counts = std::move(*counts);
    }
    if (chunk_counts.size() != static_cast<size_t>(stripe_count) * stream_count) {
        return Status::Invalid("corrupt Nimble chunk statistics: chunk count size mismatch");
    }
    uint64_t total_chunks = 0;
    for (uint32_t stream = 0; stream < stream_count && stripe_count > 0; ++stream) {
        total_chunks += chunk_counts[static_cast<size_t>(stream) * stripe_count + stripe_count - 1];
    }
    if (total_chunks > UINT32_MAX) {
        return Status::Invalid("corrupt Nimble chunk statistics: too many chunks");
    }
    const auto chunks = static_cast<uint32_t>(total_chunks);
    PAIMON_ASSIGN_OR_RAISE(std::string_view rows_data,
                           GetEncodedStream(root, v2_fields::kChunkRows));
    PAIMON_ASSIGN_OR_RAISE(std::string_view nulls_data,
                           GetEncodedStream(root, v2_fields::kChunkNullCounts));
    PAIMON_ASSIGN_OR_RAISE(std::vector<uint32_t> rows,
                           DecodeEncodedUint32s(decoder, rows_data, chunks));
    PAIMON_ASSIGN_OR_RAISE(std::vector<uint32_t> nulls,
                           DecodeEncodedUint32s(decoder, nulls_data, chunks));
    if (rows.size() != chunks) {
        return Status::Invalid("corrupt Nimble chunk statistics: chunk row count mismatch");
    }
    const bool has_nulls = nulls.size() == chunks;

    PAIMON_ASSIGN_OR_RAISE(std::vector<FlatTable> min_tables,
                           GetTableVectorOrEmpty(root, v2_fields::kMinValues));
    PAIMON_ASSIGN_OR_RAISE(std::vector<FlatTable> max_tables,
                           GetTableVectorOrEmpty(root, v2_fields::kMaxValues));
    std::vector<uint8_t> present;
    const bool has_bounds =
        stream_count > 0 && min_tables.size() == stream_count && max_tables.size() == stream_count;
    if (has_bounds) {
        PAIMON_ASSIGN_OR_RAISE(std::string_view present_data,
                               GetEncodedStream(root, v2_fields::kMinMaxPresent));
        if (present_data.empty()) {
            return Status::Invalid("corrupt Nimble chunk statistics: missing bound presence");
        }
        PAIMON_RETURN_NOT_OK(decoder.DecodeBool(present_data, chunks, &present, nullptr));
        if (present.size() != chunks) {
            return Status::Invalid("corrupt Nimble chunk statistics: bound presence mismatch");
        }
    }

    for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
        result[stripe].resize(stream_count);
    }
    uint32_t stream_base = 0;
    for (uint32_t stream = 0; stream < stream_count; ++stream) {
        const size_t count_base = static_cast<size_t>(stream) * stripe_count;
        const uint32_t stream_chunks =
            stripe_count > 0 ? chunk_counts[count_base + stripe_count - 1] : 0;
        std::vector<ChunkBound> mins;
        std::vector<ChunkBound> maxs;
        if (has_bounds && stream_chunks > 0) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> min_data,
                                   min_tables[stream].GetBytes(kEncodedStreamData));
            PAIMON_ASSIGN_OR_RAISE(std::optional<std::string_view> max_data,
                                   max_tables[stream].GetBytes(kEncodedStreamData));
            if (min_data && max_data && !min_data->empty() && !max_data->empty()) {
                // Name the stream, so a bound in an encoding the reader lacks says which column's.
                Status status = DecodeBounds(decoder, *min_data, stream_chunks, &mins);
                if (status.ok()) {
                    status = DecodeBounds(decoder, *max_data, stream_chunks, &maxs);
                }
                if (!status.ok()) {
                    return status.WithMessage("bounds of stream ", stream, ": ", status.message());
                }
                if (mins.size() != stream_chunks || maxs.size() != stream_chunks) {
                    return Status::Invalid("corrupt Nimble chunk statistics: bound count mismatch");
                }
            }
        }
        for (uint32_t stripe = 0; stripe < stripe_count; ++stripe) {
            const uint32_t begin = stripe > 0 ? chunk_counts[count_base + stripe - 1] : 0;
            const uint32_t end = chunk_counts[count_base + stripe];
            if (end < begin || end > stream_chunks) {
                return Status::Invalid("corrupt Nimble chunk statistics: invalid chunk range");
            }
            if (end == begin) {
                continue;
            }
            std::vector<ChunkInfo> stripe_chunks;
            for (uint32_t local = begin; local < end; ++local) {
                const uint32_t global = stream_base + local;
                if (global >= chunks) {
                    return Status::Invalid("corrupt Nimble chunk statistics: chunk out of range");
                }
                ChunkInfo info;
                const uint32_t previous_rows = local > begin ? rows[global - 1] : 0;
                if (rows[global] < previous_rows) {
                    return Status::Invalid("corrupt Nimble chunk statistics: decreasing rows");
                }
                info.rows = rows[global] - previous_rows;
                if (has_nulls) {
                    info.null_count = nulls[global];
                } else {
                    info.null_count.reset();
                }
                if (!mins.empty() && present[global]) {
                    info.min = mins[local];
                    info.max = maxs[local];
                }
                stripe_chunks.push_back(std::move(info));
            }
            result[stripe][stream] = MergeChunks(stripe_chunks);
        }
        stream_base += stream_chunks;
    }
    return result;
}

Result<std::vector<const SchemaNode*>> MatchTopLevelFields(const arrow::Schema& schema,
                                                           const SchemaNode& root) {
    std::map<std::string, const SchemaNode*> by_name;
    for (const auto& child : root.children) {
        by_name.emplace(child->name, child.get());
    }
    std::vector<const SchemaNode*> nodes;
    nodes.reserve(schema.num_fields());
    for (const auto& field : schema.fields()) {
        auto it = by_name.find(field->name());
        if (it == by_name.end()) {
            return Status::Invalid("field '", field->name(), "' does not exist in the Nimble file");
        }
        nodes.push_back(it->second);
    }
    return nodes;
}

Result<ColumnStatsVector> BuildColumnStats(const arrow::Schema& schema, const SchemaNode& root,
                                           const std::vector<StripeStats>& stripes,
                                           ChunkStatsGaps* gaps) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<const SchemaNode*> nodes, MatchTopLevelFields(schema, root));
    if (gaps != nullptr) {
        gaps->incomplete.assign(nodes.size(), false);
        gaps->inconsistent.clear();
    }
    auto record = [gaps](size_t stripe, uint32_t stream, std::string reason) {
        if (gaps != nullptr) {
            gaps->inconsistent.push_back({stripe, stream, std::move(reason)});
        }
    };
    ColumnStatsVector result;
    result.reserve(nodes.size());
    for (size_t i = 0; i < nodes.size(); ++i) {
        const SchemaNode& node = *nodes[i];
        ColumnAccumulator acc;
        for (size_t stripe_index = 0; stripe_index < stripes.size(); ++stripe_index) {
            const StripeStats& stripe = stripes[stripe_index];
            auto unusable = [&acc, gaps, i] {
                acc.null_count.reset();
                acc.bounds_known = false;
                if (gaps != nullptr) {
                    gaps->incomplete[i] = true;
                }
            };
            if (!stripe.available) {
                unusable();
                continue;
            }
            auto stream_stats = [&stripe](uint32_t stream_id) -> const StreamStripeStats* {
                if (stream_id < stripe.streams.size() && stripe.streams[stream_id].present) {
                    return &stripe.streams[stream_id];
                }
                return nullptr;
            };
            const StreamStripeStats* root_stats = stream_stats(root.offset);
            std::string reason;
            if (root_stats != nullptr && !CoversRows(*root_stats, stripe.rows, &reason)) {
                // Recorded once, with the first column.
                if (i == 0) {
                    record(stripe_index, root.offset, std::move(reason));
                }
                unusable();
                continue;
            }
            const std::optional<uint64_t> root_null_count = NullsStreamNullCount(root_stats);
            if (!root_null_count) {
                // The rows the column's streams hold are unknown, so their statistics cannot be
                // checked against them.
                unusable();
                continue;
            }
            // Every row of the stripe the root nulls stream does not mark null.
            const uint64_t column_rows = stripe.rows - *root_null_count;
            const StreamStripeStats* stats = stream_stats(node.offset);
            if (stats != nullptr && !CoversRows(*stats, column_rows, &reason)) {
                record(stripe_index, node.offset, std::move(reason));
                unusable();
                continue;
            }
            std::optional<uint64_t> column_nulls;
            if (node.kind == Kind::kRow) {
                column_nulls = AddCounts(root_null_count, NullsStreamNullCount(stats));
            } else if (stats != nullptr) {
                column_nulls = AddCounts(stats->null_count, root_null_count);
            } else {
                // A value stream absent from a stripe means every row is null.
                column_nulls = stripe.rows;
            }
            if (acc.null_count && column_nulls) {
                *acc.null_count += static_cast<int64_t>(*column_nulls);
            } else {
                acc.null_count.reset();
            }
            if (!HasBounds(node.kind) || stats == nullptr ||
                (stats->null_count && stats->rows <= *stats->null_count)) {
                continue;
            }
            if (!stats->bounds_complete || !stats->min || !stats->max ||
                !MergeBound(*stats->min, /*is_min=*/true, &acc.min) ||
                !MergeBound(*stats->max, /*is_min=*/false, &acc.max)) {
                acc.bounds_known = false;
            }
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ColumnStats> stats,
                               MakeColumnStats(schema.field(static_cast<int32_t>(i))->type(), acc));
        result.push_back(std::move(stats));
    }
    return result;
}

namespace {

// The `columnar.vectorized_stats` section of the reference writer:
//   version: uint16, 0
//   stream count: uint8
//   stream type width in bits: uint8
//   stream types: packed LSB first, ceil(count * width / 8) bytes plus 7 bytes of slop
//   stream lengths encoded: uint8, 0 for plain uint64 lengths
//   stream lengths: uint64 each
//   streams: one Nimble encoded array each, indexed by node or by node of a statistics kind
constexpr uint16_t kVectorizedStatsVersion = 0;
constexpr uint64_t kVectorizedStatsTypeSlop = 7;

/// The stream types of the section (StatStreamType in VectorizedStatistics.h). The logical size,
/// physical size and deduplication streams are not read.
enum class StatStreamType : uint8_t {
    kValueCount = 0,
    kNullCount = 1,
    kIntegralMin = 4,
    kIntegralMax = 5,
    kFloatingPointMin = 6,
    kFloatingPointMax = 7,
    kStringMin = 8,
    kStringMax = 9,
};
/// The number of StatStreamType values, the deduplication streams included.
constexpr size_t kStatStreamTypeCount = 12;

/// The statistics kinds of the reference implementation (StatType) that decide which bound
/// streams hold an entry for a node.
enum class VectorizedStatKind : uint8_t {
    kDefault = 0,
    kIntegral = 1,
    kFloatingPoint = 2,
    kString = 3,
};
constexpr size_t kVectorizedStatKindCount = 4;

/// A node of the engine type, the type the reference reader reads the schema as, and its index
/// among the nodes of its kind, which indexes the bound streams of the kind.
struct VectorizedNode {
    Kind kind = Kind::kRow;
    VectorizedStatKind stat_kind = VectorizedStatKind::kDefault;
    uint32_t typed_index = 0;
};

using TypedNodeCounts = std::array<uint32_t, kVectorizedStatKindCount>;

/// Appends the node of a scalar of `kind`, of the statistics kind of the engine type the
/// reference reader reads it as.
Status AppendVectorizedScalar(Kind kind, TypedNodeCounts* typed_counts,
                              std::vector<VectorizedNode>* nodes) {
    VectorizedStatKind stat_kind = VectorizedStatKind::kDefault;
    switch (kind) {
        case Kind::kInt8:
        case Kind::kInt16:
        case Kind::kInt32:
        case Kind::kInt64:
            stat_kind = VectorizedStatKind::kIntegral;
            break;
        case Kind::kFloat:
        case Kind::kDouble:
            stat_kind = VectorizedStatKind::kFloatingPoint;
            break;
        case Kind::kString:
        case Kind::kBinary:
            stat_kind = VectorizedStatKind::kString;
            break;
        case Kind::kBool:
        case Kind::kTimestampMicroNano:
            break;
        default:
            // The reference reader reads no unsigned integers.
            return Status::NotImplemented("no vectorized statistics layout for Nimble kind ",
                                          static_cast<int32_t>(kind));
    }
    uint32_t typed_index = 0;
    if (stat_kind != VectorizedStatKind::kDefault) {
        typed_index = (*typed_counts)[static_cast<size_t>(stat_kind)]++;
    }
    nodes->push_back({kind, stat_kind, typed_index});
    return Status::OK();
}

/// Appends the nodes of the engine type of `node` in pre-order, the order of the statistics
/// entries.
Status AppendVectorizedNodes(const SchemaNode& node, TypedNodeCounts* typed_counts,
                             std::vector<VectorizedNode>* nodes) {
    if (IsScalarKind(node.kind) || node.kind == Kind::kTimestampMicroNano) {
        return AppendVectorizedScalar(node.kind, typed_counts, nodes);
    }
    if (IsFlatMapKind(node.kind)) {
        // The reference reader reads a flat map as a MAP of its key kind and the type of its
        // first value. The reference writer gives an empty flat map a dummy key, so only other
        // writers leave it without one, whose engine type is unknown.
        if (node.children.empty()) {
            return Status::NotImplemented(
                "flat map '", node.name,
                "' has no value, so its vectorized statistics layout is unknown");
        }
        nodes->push_back({node.kind, VectorizedStatKind::kDefault, 0});
        const auto key_kind = static_cast<Kind>(static_cast<uint8_t>(node.kind) -
                                                static_cast<uint8_t>(Kind::kFlatMapFirst));
        PAIMON_RETURN_NOT_OK(AppendVectorizedScalar(key_kind, typed_counts, nodes));
        return AppendVectorizedNodes(*node.children[0], typed_counts, nodes);
    }
    switch (node.kind) {
        case Kind::kRow:
        case Kind::kArray:
        case Kind::kArrayWithOffsets:
        case Kind::kSlidingWindowArray:
        case Kind::kMap:
        case Kind::kSlidingWindowMap:
            break;
        default:
            // A hybrid flat map reads as a MAP of a value type the schema tree does not keep.
            return Status::NotImplemented("Nimble kind ", static_cast<int32_t>(node.kind),
                                          " of field '", node.name,
                                          "' has no known vectorized statistics layout");
    }
    nodes->push_back({node.kind, VectorizedStatKind::kDefault, 0});
    for (const auto& child : node.children) {
        PAIMON_RETURN_NOT_OK(AppendVectorizedNodes(*child, typed_counts, nodes));
    }
    return Status::OK();
}

/// The streams of the section by stream type, keeping the first stream of a type.
using VectorizedStatStreams = std::array<std::optional<std::string_view>, kStatStreamTypeCount>;

Result<VectorizedStatStreams> ParseVectorizedStatStreams(std::string_view data) {
    ByteReader reader(data);
    PAIMON_ASSIGN_OR_RAISE(uint16_t version, reader.Read<uint16_t>());
    if (version != kVectorizedStatsVersion) {
        return Status::NotImplemented("unsupported Nimble vectorized statistics version ", version);
    }
    PAIMON_ASSIGN_OR_RAISE(uint8_t count, reader.Read<uint8_t>());
    PAIMON_ASSIGN_OR_RAISE(uint8_t bit_width, reader.Read<uint8_t>());
    if (bit_width == 0 || bit_width > 8) {
        return Status::Invalid("corrupt Nimble vectorized statistics: stream type width ",
                               static_cast<int32_t>(bit_width));
    }
    const uint64_t types_size =
        (static_cast<uint64_t>(count) * bit_width + 7) / 8 + kVectorizedStatsTypeSlop;
    PAIMON_ASSIGN_OR_RAISE(std::string_view types, reader.ReadBytes(types_size));
    PAIMON_ASSIGN_OR_RAISE(uint8_t lengths_encoded, reader.Read<uint8_t>());
    if (lengths_encoded != 0) {
        return Status::NotImplemented(
            "encoded Nimble vectorized statistics stream lengths are not supported");
    }
    std::vector<uint64_t> lengths(count);
    for (uint64_t& length : lengths) {
        PAIMON_ASSIGN_OR_RAISE(length, reader.Read<uint64_t>());
    }
    VectorizedStatStreams streams;
    for (uint32_t i = 0; i < count; ++i) {
        PAIMON_ASSIGN_OR_RAISE(std::string_view stream, reader.ReadBytes(lengths[i]));
        // A type spans at most two bytes, both inside the slop-padded types.
        const uint64_t bit = static_cast<uint64_t>(i) * bit_width;
        const uint32_t word =
            static_cast<uint8_t>(types[bit / 8]) |
            (static_cast<uint32_t>(static_cast<uint8_t>(types[bit / 8 + 1])) << 8);
        const uint32_t type = (word >> (bit % 8)) & ((1u << bit_width) - 1);
        // Skip stream types this reader does not know.
        if (type < kStatStreamTypeCount && !streams[type]) {
            streams[type] = stream;
        }
    }
    return streams;
}

/// One decoded statistics stream: the raw bits of each entry and whether it is present.
template <typename T>
struct StatEntries {
    std::vector<T> values;
    std::vector<uint8_t> non_nulls;

    std::optional<T> At(uint32_t index) const {
        if (index >= values.size() || non_nulls[index] == 0) {
            return std::nullopt;
        }
        return values[index];
    }
};

/// Decodes `stream` if it holds `count` entries of `data_type`; returns nullopt when it is absent
/// or holds a different number or type of entries, whose meaning is then unknown.
template <typename T>
Result<std::optional<StatEntries<T>>> DecodeStatStream(
    const Decoder& decoder, const std::optional<std::string_view>& stream, DataType data_type,
    uint32_t count) {
    if (!stream) {
        return std::optional<StatEntries<T>>();
    }
    PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder.ReadPrefix(*stream));
    if (prefix.data_type != data_type || prefix.row_count != count) {
        return std::optional<StatEntries<T>>();
    }
    StatEntries<T> entries;
    if constexpr (std::is_same_v<T, std::string_view>) {
        PAIMON_RETURN_NOT_OK(
            decoder.DecodeString(*stream, count, &entries.values, &entries.non_nulls));
    } else {
        PAIMON_RETURN_NOT_OK(
            decoder.DecodeNumeric<T>(*stream, count, &entries.values, &entries.non_nulls));
    }
    if (entries.values.size() != count || entries.non_nulls.size() != count) {
        return Status::Invalid("corrupt Nimble vectorized statistics: a stream decodes ",
                               entries.values.size(), " entries instead of ", count);
    }
    return std::optional<StatEntries<T>>(std::move(entries));
}

template <typename T>
std::optional<ChunkBound> NarrowIntegralBound(int64_t value) {
    if (value < static_cast<int64_t>(std::numeric_limits<T>::min()) ||
        value > static_cast<int64_t>(std::numeric_limits<T>::max())) {
        return std::nullopt;
    }
    return ChunkBound(std::in_place_type<T>, static_cast<T>(value));
}

/// `value`, an integral bound the writer widened to int64, typed like the bounds of a column of
/// `kind`; nullopt when it does not fit, which only a corrupt file records.
std::optional<ChunkBound> IntegralBound(Kind kind, int64_t value) {
    switch (kind) {
        case Kind::kInt8:
            return NarrowIntegralBound<int8_t>(value);
        case Kind::kInt16:
            return NarrowIntegralBound<int16_t>(value);
        case Kind::kInt32:
            return NarrowIntegralBound<int32_t>(value);
        case Kind::kInt64:
            return ChunkBound(std::in_place_type<int64_t>, value);
        default:
            return std::nullopt;
    }
}

/// `value`, a floating-point bound the writer widened to double, typed like the bounds of a
/// column of `kind`. A float bound that does not survive the round trip, which only a corrupt file
/// records, is nullopt.
std::optional<ChunkBound> FloatingPointBound(Kind kind, double value) {
    if (kind == Kind::kDouble) {
        return ChunkBound(std::in_place_type<double>, value);
    }
    if (kind == Kind::kFloat && !std::isnan(value) &&
        static_cast<double>(static_cast<float>(value)) == value) {
        return ChunkBound(std::in_place_type<float>, static_cast<float>(value));
    }
    return std::nullopt;
}

template <typename T>
T FromBits(uint64_t bits) {
    static_assert(sizeof(T) == sizeof(uint64_t));
    T value;
    std::memcpy(&value, &bits, sizeof(T));
    return value;
}

}  // namespace

Result<ColumnStatsVector> BuildColumnStatsFromVectorizedStats(const arrow::Schema& schema,
                                                              const SchemaNode& root,
                                                              uint64_t row_count,
                                                              std::string_view data,
                                                              const Decoder& decoder) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<const SchemaNode*> fields,
                           MatchTopLevelFields(schema, root));
    std::vector<VectorizedNode> nodes;
    TypedNodeCounts typed_counts{};
    std::unordered_map<const SchemaNode*, uint32_t> node_ids;
    nodes.push_back({root.kind, VectorizedStatKind::kDefault, 0});
    for (const auto& child : root.children) {
        node_ids.emplace(child.get(), static_cast<uint32_t>(nodes.size()));
        PAIMON_RETURN_NOT_OK(AppendVectorizedNodes(*child, &typed_counts, &nodes));
    }
    if (nodes.size() > std::numeric_limits<uint32_t>::max()) {
        return Status::Invalid("Nimble schema has too many nodes");
    }
    const auto node_count = static_cast<uint32_t>(nodes.size());

    PAIMON_ASSIGN_OR_RAISE(VectorizedStatStreams streams, ParseVectorizedStatStreams(data));
    auto stream = [&streams](StatStreamType type) -> const std::optional<std::string_view>& {
        return streams[static_cast<size_t>(type)];
    };
    using Numbers = std::optional<StatEntries<uint64_t>>;
    using Strings = std::optional<StatEntries<std::string_view>>;
    PAIMON_ASSIGN_OR_RAISE(Numbers value_counts,
                           DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kValueCount),
                                                      DataType::kUint64, node_count));
    PAIMON_ASSIGN_OR_RAISE(Numbers null_counts,
                           DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kNullCount),
                                                      DataType::kUint64, node_count));
    // Every node has counts, so counts for another number of nodes mean the schema maps to a
    // engine type other than the one assumed here, and no entry can be trusted.
    if (!value_counts || !null_counts) {
        return Status::Invalid(
            "Nimble vectorized statistics hold no value and null counts for the ", node_count,
            " nodes of the schema");
    }

    // Bound streams index the nodes of their kind. An entry count other than the schema's, as
    // when the writer collected another kind of statistics for a column, leaves them unknown.
    const auto typed_count = [&typed_counts](VectorizedStatKind kind) {
        return typed_counts[static_cast<size_t>(kind)];
    };
    const uint32_t integral_count = typed_count(VectorizedStatKind::kIntegral);
    const uint32_t floating_count = typed_count(VectorizedStatKind::kFloatingPoint);
    const uint32_t string_count = typed_count(VectorizedStatKind::kString);
    PAIMON_ASSIGN_OR_RAISE(Numbers integral_mins,
                           DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kIntegralMin),
                                                      DataType::kInt64, integral_count));
    PAIMON_ASSIGN_OR_RAISE(Numbers integral_maxs,
                           DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kIntegralMax),
                                                      DataType::kInt64, integral_count));
    PAIMON_ASSIGN_OR_RAISE(
        Numbers floating_mins,
        DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kFloatingPointMin),
                                   DataType::kDouble, floating_count));
    PAIMON_ASSIGN_OR_RAISE(
        Numbers floating_maxs,
        DecodeStatStream<uint64_t>(decoder, stream(StatStreamType::kFloatingPointMax),
                                   DataType::kDouble, floating_count));
    PAIMON_ASSIGN_OR_RAISE(Strings string_mins, DecodeStatStream<std::string_view>(
                                                    decoder, stream(StatStreamType::kStringMin),
                                                    DataType::kString, string_count));
    PAIMON_ASSIGN_OR_RAISE(Strings string_maxs, DecodeStatStream<std::string_view>(
                                                    decoder, stream(StatStreamType::kStringMax),
                                                    DataType::kString, string_count));

    // The reference writer counts the non-null values and the nulls of each node, and a child
    // only over the rows where its parent is not null, so a top-level column is null where it or
    // the root is.
    const std::optional<uint64_t> root_values = value_counts->At(0);
    const std::optional<uint64_t> root_nulls = null_counts->At(0);
    const bool root_counts_known = root_values && root_nulls && *root_values <= row_count &&
                                   *root_nulls == row_count - *root_values;

    ColumnStatsVector result;
    result.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
        const uint32_t id = node_ids.at(fields[i]);
        const VectorizedNode& node = nodes[id];
        ColumnAccumulator acc;
        acc.null_count.reset();
        const std::optional<uint64_t> values = value_counts->At(id);
        const std::optional<uint64_t> nulls = null_counts->At(id);
        if (root_counts_known && values && nulls && *values <= *root_values &&
            *nulls == *root_values - *values) {
            acc.null_count = static_cast<int64_t>(*nulls + *root_nulls);
        }
        acc.bounds_known = false;
        const auto set_bounds = [&acc](std::optional<ChunkBound> min,
                                       std::optional<ChunkBound> max) {
            if (min && max) {
                acc.min = std::move(min);
                acc.max = std::move(max);
                acc.bounds_known = true;
            }
        };
        switch (node.stat_kind) {
            case VectorizedStatKind::kIntegral:
                if (integral_mins && integral_maxs) {
                    const std::optional<uint64_t> min = integral_mins->At(node.typed_index);
                    const std::optional<uint64_t> max = integral_maxs->At(node.typed_index);
                    if (min && max) {
                        set_bounds(IntegralBound(node.kind, FromBits<int64_t>(*min)),
                                   IntegralBound(node.kind, FromBits<int64_t>(*max)));
                    }
                }
                break;
            case VectorizedStatKind::kFloatingPoint:
                // The reference writer drops the bounds of a column holding NaN.
                if (floating_mins && floating_maxs) {
                    const std::optional<uint64_t> min = floating_mins->At(node.typed_index);
                    const std::optional<uint64_t> max = floating_maxs->At(node.typed_index);
                    if (min && max) {
                        set_bounds(FloatingPointBound(node.kind, FromBits<double>(*min)),
                                   FloatingPointBound(node.kind, FromBits<double>(*max)));
                    }
                }
                break;
            case VectorizedStatKind::kString:
                // The reference writer drops a bound longer than its length limit rather than
                // truncating it.
                if (string_mins && string_maxs) {
                    const std::optional<std::string_view> min = string_mins->At(node.typed_index);
                    const std::optional<std::string_view> max = string_maxs->At(node.typed_index);
                    if (min && max) {
                        set_bounds(ChunkBound(std::in_place_type<std::string>, *min),
                                   ChunkBound(std::in_place_type<std::string>, *max));
                    }
                }
                break;
            case VectorizedStatKind::kDefault:
                break;
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ColumnStats> stats,
                               MakeColumnStats(schema.field(static_cast<int32_t>(i))->type(), acc));
        result.push_back(std::move(stats));
    }
    return result;
}

}  // namespace paimon::nimble
