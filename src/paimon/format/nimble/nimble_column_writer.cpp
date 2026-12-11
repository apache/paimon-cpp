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

#include "paimon/format/nimble/nimble_column_writer.h"

#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>

#include "arrow/api.h"
#include "arrow/util/bit_run_reader.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bitmap_ops.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/format/nimble/nimble_pool_allocator.h"

namespace paimon::nimble {

namespace {

using Bounds = std::pair<std::optional<ChunkBound>, std::optional<ChunkBound>>;

/// Raw sizes follow the reference writer: a null counts one byte and a timestamp 12 bytes (8 bytes
/// of seconds and 4 bytes of nanoseconds, like DWRF).
constexpr uint64_t kNullRawSize = 1;
constexpr uint64_t kTimestampRawSize = 12;

/// A growable bitmap, least significant bit first, in memory from the writer's pool. Bits past
/// size() are zero.
class BitmapBuffer {
 public:
    explicit BitmapBuffer(MemoryPool* pool) : bytes_(PoolAllocator<uint8_t>(pool)) {}

    uint64_t size() const {
        return bits_;
    }

    const uint8_t* data() const {
        return bytes_.data();
    }

    void AppendConstant(bool value, uint64_t count) {
        if (count == 0) {
            return;
        }
        Grow(count);
        arrow::bit_util::SetBitsTo(bytes_.data(), static_cast<int64_t>(bits_),
                                   static_cast<int64_t>(count), value);
        bits_ += count;
    }

    /// Appends `count` bits of `bitmap` starting at bit `offset`.
    void AppendBits(const uint8_t* bitmap, int64_t offset, uint64_t count) {
        if (count == 0) {
            return;
        }
        Grow(count);
        arrow::internal::CopyBitmap(bitmap, offset, static_cast<int64_t>(count), bytes_.data(),
                                    static_cast<int64_t>(bits_));
        bits_ += count;
    }

    void Clear() {
        bits_ = 0;
        bytes_.clear();
    }

 private:
    void Grow(uint64_t count) {
        bytes_.resize(static_cast<size_t>((bits_ + count + 7) / 8), 0);
    }

    PoolVector<uint8_t> bytes_;
    uint64_t bits_ = 0;
};

/// Validity of the rows buffered for a stream, taken from Arrow validity bitmaps a range at a
/// time. The bitmap is only materialized once valid and null rows mix, so a stream without nulls
/// or with nothing but nulls costs nothing per row.
class NullTracker {
 public:
    explicit NullTracker(MemoryPool* pool) : non_nulls_(pool) {}

    void AddValid(uint64_t count) {
        if (count == 0) {
            return;
        }
        if (!materialized_ && null_count_ > 0) {
            Materialize();
        }
        if (materialized_) {
            non_nulls_.AppendConstant(true, count);
        }
        rows_ += count;
    }

    void AddNulls(uint64_t count) {
        if (count == 0) {
            return;
        }
        if (!materialized_ && null_count_ < rows_) {
            Materialize();
        }
        if (materialized_) {
            non_nulls_.AppendConstant(false, count);
        }
        rows_ += count;
        null_count_ += count;
    }

    /// Adds `length` rows whose validity is `validity` from bit `offset` on, nullptr meaning
    /// every row is valid, and returns how many of them are null.
    uint64_t AddValidity(const uint8_t* validity, int64_t offset, int64_t length) {
        if (length <= 0) {
            return 0;
        }
        const auto rows = static_cast<uint64_t>(length);
        if (validity == nullptr) {
            AddValid(rows);
            return 0;
        }
        const uint64_t nulls =
            rows - static_cast<uint64_t>(arrow::internal::CountSetBits(validity, offset, length));
        if (nulls == 0) {
            AddValid(rows);
        } else if (nulls == rows) {
            AddNulls(rows);
        } else {
            if (!materialized_) {
                Materialize();
            }
            non_nulls_.AppendBits(validity, offset, rows);
            rows_ += rows;
            null_count_ += nulls;
        }
        return nulls;
    }

    uint64_t rows() const {
        return rows_;
    }

    uint64_t null_count() const {
        return null_count_;
    }

    bool has_nulls() const {
        return null_count_ > 0;
    }

    /// The validity of the rows() rows as a bitmap, a set bit being a non-null row.
    const uint8_t* non_null_bitmap() {
        if (!materialized_) {
            Materialize();
        }
        return non_nulls_.data();
    }

    /// One byte per row once a row is null, as the reference writer counts its buffered flags.
    uint64_t BufferedBytes() const {
        return null_count_ > 0 ? rows_ : 0;
    }

    void Clear() {
        rows_ = 0;
        null_count_ = 0;
        materialized_ = false;
        non_nulls_.Clear();
    }

 private:
    /// Writes out the flags of the rows so far, which are either all valid or all null.
    void Materialize() {
        non_nulls_.AppendConstant(null_count_ == 0, rows_);
        materialized_ = true;
    }

    uint64_t rows_ = 0;
    uint64_t null_count_ = 0;
    /// Whether `non_nulls_` holds the flags of all rows. Until then the rows are all valid or all
    /// null and it is empty.
    bool materialized_ = false;
    BitmapBuffer non_nulls_;
};

/// The validity bitmap of `array`, nullptr when it has no nulls.
Result<const uint8_t*> ValidityBitmap(const arrow::Array& array) {
    if (array.null_count() == 0) {
        return static_cast<const uint8_t*>(nullptr);
    }
    const auto& buffers = array.data()->buffers;
    if (buffers.empty() || buffers[0] == nullptr) {
        return Status::Invalid("Nimble writer got an array with nulls but no validity bitmap");
    }
    return buffers[0]->data();
}

/// Calls `visit(position, length)` for each run of set bits among the `length` bits of
/// `validity` from bit `offset` on, positions counting from `offset`.
template <typename Visit>
void VisitValidRuns(const uint8_t* validity, int64_t offset, int64_t length, Visit&& visit) {
    arrow::internal::SetBitRunReader reader(validity, offset, length);
    for (arrow::internal::SetBitRun run = reader.NextRun(); !run.AtEnd(); run = reader.NextRun()) {
        visit(run.position, run.length);
    }
}

Status CheckRowCount(uint64_t rows) {
    if (rows > std::numeric_limits<uint32_t>::max()) {
        return Status::Invalid("Nimble stream of ", rows,
                               " values exceeds the per-stripe limit; reduce the stripe size");
    }
    return Status::OK();
}

/// Builds the chunk of a value stream from its encoded non-null values, wrapping them in a
/// Nullable encoding when some rows are null.
Result<EncodedStream> MakeValueStream(const Encoder& encoder, uint32_t offset, DataType data_type,
                                      std::string encoded, NullTracker* nulls, Bounds bounds) {
    PAIMON_RETURN_NOT_OK(CheckRowCount(nulls->rows()));
    const auto rows = static_cast<uint32_t>(nulls->rows());
    if (nulls->has_nulls()) {
        PAIMON_ASSIGN_OR_RAISE(encoded, encoder.EncodeNullableBitmap(
                                            data_type, encoded, nulls->non_null_bitmap(), rows));
    }
    EncodedStream stream;
    stream.offset = offset;
    EncodedChunk chunk;
    chunk.data = TabletWriter::MakeChunk(encoded);
    chunk.info.rows = rows;
    chunk.info.null_count = static_cast<uint32_t>(nulls->null_count());
    chunk.info.min = std::move(bounds.first);
    chunk.info.max = std::move(bounds.second);
    stream.chunks.push_back(std::move(chunk));
    return stream;
}

/// a < b, ordering floating point like Paimon: -0.0 < +0.0.
template <typename V>
bool BoundValueLess(V a, V b) {
    if constexpr (std::is_floating_point_v<V>) {
        return FieldsComparator::CompareFloatingPoint(a, b) < 0;
    } else {
        return a < b;
    }
}

template <typename V, typename T>
Bounds MinMax(const PoolVector<T>& values) {
    static_assert(sizeof(V) == sizeof(T));
    const size_t count = values.size();
    if (count == 0) {
        return Bounds();
    }
    const T* data = values.data();
    // Plain locals and comparisons, which make no calls in unoptimized builds. Integers convert
    // between signedness keeping their bits (C++20).
    V min;
    if constexpr (std::is_floating_point_v<V>) {
        min = std::bit_cast<V>(data[0]);
    } else {
        min = static_cast<V>(data[0]);
    }
    V max = min;
    for (size_t i = 0; i < count; ++i) {
        if constexpr (std::is_floating_point_v<V>) {
            const auto value = std::bit_cast<V>(data[i]);
            // A chunk holding NaN records no bounds: the reference implementation rejects NaN
            // bounds, and bounds without the NaN would rule out rows that match `x > max`.
            if (value != value) {
                return Bounds();
            }
            // The comparator only decides between equal values, -0.0 and +0.0.
            if (value < min || (value == min && BoundValueLess(value, min))) {
                min = value;
            } else if (max < value || (value == max && BoundValueLess(max, value))) {
                max = value;
            }
        } else {
            const auto value = static_cast<V>(data[i]);
            if (value < min) {
                min = value;
            } else if (max < value) {
                max = value;
            }
        }
    }
    return Bounds(ChunkBound(min), ChunkBound(max));
}

template <typename T>
Bounds ComputeBounds(DataType data_type, const PoolVector<T>& values) {
    if constexpr (sizeof(T) == 1) {
        return data_type == DataType::kInt8 ? MinMax<int8_t>(values) : MinMax<uint8_t>(values);
    } else if constexpr (sizeof(T) == 2) {
        return data_type == DataType::kInt16 ? MinMax<int16_t>(values) : MinMax<uint16_t>(values);
    } else if constexpr (sizeof(T) == 4) {
        if (data_type == DataType::kFloat) {
            return MinMax<float>(values);
        }
        return data_type == DataType::kInt32 ? MinMax<int32_t>(values) : MinMax<uint32_t>(values);
    } else {
        if (data_type == DataType::kDouble) {
            return MinMax<double>(values);
        }
        return data_type == DataType::kInt64 ? MinMax<int64_t>(values) : MinMax<uint64_t>(values);
    }
}

/// Appends `length` rows of `array` starting at `offset`, merging with the previous range.
void AddRange(RowRanges* ranges, int64_t offset, int64_t length) {
    if (length <= 0) {
        return;
    }
    if (!ranges->empty() && ranges->back().first + ranges->back().second == offset) {
        ranges->back().second += length;
    } else {
        ranges->emplace_back(offset, length);
    }
}

/// Fixed-width values copied from an Arrow buffer: integers, floating point, dates, times and
/// (for decimals) the low 64 bits of each 128-bit unscaled value.
template <typename T>
class PrimitiveWriter : public FieldWriter {
 public:
    PrimitiveWriter(uint32_t offset, DataType data_type, bool decimal, MemoryPool* pool)
        : offset_(offset),
          data_type_(data_type),
          decimal_(decimal),
          values_(PoolAllocator<T>(pool)),
          nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& data = *array.data();
        if (data.buffers.size() < 2 || data.buffers[1] == nullptr) {
            return Status::Invalid("Nimble writer got an array without a value buffer");
        }
        const uint8_t* raw = data.buffers[1]->data();
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const int64_t start = base + offset;
            const uint64_t nulls = nulls_.AddValidity(validity, start, length);
            raw_bytes_ +=
                nulls * kNullRawSize + (static_cast<uint64_t>(length) - nulls) * sizeof(T);
            if (nulls == 0) {
                AppendValues(raw, start, length);
            } else if (nulls < static_cast<uint64_t>(length)) {
                // The non-null values come in runs, each copied at once.
                VisitValidRuns(validity, start, length, [&](int64_t position, int64_t run_length) {
                    AppendValues(raw, start + position, run_length);
                });
            }
        }
        return Status::OK();
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        if (!values_.empty()) {
            PAIMON_RETURN_NOT_OK(CheckRowCount(values_.size()));
            PAIMON_ASSIGN_OR_RAISE(std::string encoded,
                                   encoder.EncodeNumeric<T>(data_type_, values_.data(),
                                                            static_cast<uint32_t>(values_.size())));
            PAIMON_ASSIGN_OR_RAISE(EncodedStream stream,
                                   MakeValueStream(encoder, offset_, data_type_, std::move(encoded),
                                                   &nulls_, ComputeBounds(data_type_, values_)));
            streams->push_back(std::move(stream));
        }
        values_.clear();
        nulls_.Clear();
        return Status::OK();
    }

    uint64_t BufferedBytes() const override {
        return values_.size() * sizeof(T) + nulls_.BufferedBytes();
    }

    uint64_t RawBytes() const override {
        return raw_bytes_;
    }

 private:
    /// Appends the `count` values at index `start` of the value buffer `raw`: a copy, or for
    /// decimals the low 64 bits of each 128-bit value.
    void AppendValues(const uint8_t* raw, int64_t start, int64_t count) {
        const size_t old_size = values_.size();
        values_.resize(old_size + static_cast<size_t>(count));
        T* out = values_.data() + old_size;
        if (!decimal_) {
            std::memcpy(out, raw + start * static_cast<int64_t>(sizeof(T)),
                        static_cast<size_t>(count) * sizeof(T));
            return;
        }
        constexpr int64_t kDecimalWidth = 16;
        const uint8_t* in = raw + start * kDecimalWidth;
        for (int64_t i = 0; i < count; ++i) {
            std::memcpy(out + i, in + i * kDecimalWidth, sizeof(T));
        }
    }

    const uint32_t offset_;
    const DataType data_type_;
    const bool decimal_;
    PoolVector<T> values_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

class BoolWriter : public FieldWriter {
 public:
    BoolWriter(uint32_t offset, MemoryPool* pool) : offset_(offset), values_(pool), nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& data = *array.data();
        if (data.buffers.size() < 2 || data.buffers[1] == nullptr) {
            return Status::Invalid("Nimble writer got an array without a value buffer");
        }
        // The values stay a bitmap: copied a range or a run of non-null rows at a time.
        const uint8_t* bitmap = data.buffers[1]->data();
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const int64_t start = base + offset;
            const uint64_t nulls = nulls_.AddValidity(validity, start, length);
            // A bool and a null both count one byte.
            raw_bytes_ += static_cast<uint64_t>(length);
            if (nulls == 0) {
                values_.AppendBits(bitmap, start, static_cast<uint64_t>(length));
            } else if (nulls < static_cast<uint64_t>(length)) {
                VisitValidRuns(validity, start, length, [&](int64_t position, int64_t run_length) {
                    values_.AppendBits(bitmap, start + position, static_cast<uint64_t>(run_length));
                });
            }
        }
        return Status::OK();
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        if (values_.size() > 0) {
            PAIMON_RETURN_NOT_OK(CheckRowCount(values_.size()));
            const auto count = static_cast<uint32_t>(values_.size());
            const auto trues =
                static_cast<uint32_t>(arrow::internal::CountSetBits(values_.data(), 0, count));
            PAIMON_ASSIGN_OR_RAISE(std::string encoded,
                                   encoder.EncodeBoolBitmap(values_.data(), count));
            PAIMON_ASSIGN_OR_RAISE(
                EncodedStream stream,
                MakeValueStream(encoder, offset_, DataType::kBool, std::move(encoded), &nulls_,
                                Bounds(ChunkBound(trues == count), ChunkBound(trues > 0))));
            streams->push_back(std::move(stream));
        }
        values_.Clear();
        nulls_.Clear();
        return Status::OK();
    }

    /// One byte per value, as the reference writer counts its buffered bools.
    uint64_t BufferedBytes() const override {
        return values_.size() + nulls_.BufferedBytes();
    }

    uint64_t RawBytes() const override {
        return raw_bytes_;
    }

 private:
    const uint32_t offset_;
    /// The non-null values.
    BitmapBuffer values_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

class StringWriter : public FieldWriter {
 public:
    StringWriter(uint32_t offset, MemoryPool* pool)
        : offset_(offset),
          data_(PoolAllocator<char>(pool)),
          lengths_(PoolAllocator<uint32_t>(pool)),
          nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& binary = checked_cast<const arrow::BinaryArray&>(array);
        // The offsets already apply the offset of the array, the validity bitmap does not.
        const int32_t* value_offsets = binary.raw_value_offsets();
        const auto* value_data = reinterpret_cast<const char*>(binary.raw_data());
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const int64_t start = offset;
            const uint64_t nulls = nulls_.AddValidity(validity, base + start, length);
            raw_bytes_ += nulls * kNullRawSize;
            if (nulls == 0) {
                AppendValues(value_offsets, value_data, start, length);
            } else if (nulls < static_cast<uint64_t>(length)) {
                // The non-null values of a run are contiguous in the value data.
                VisitValidRuns(
                    validity, base + start, length, [&](int64_t position, int64_t run_length) {
                        AppendValues(value_offsets, value_data, start + position, run_length);
                    });
            }
        }
        return Status::OK();
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        if (!lengths_.empty()) {
            PAIMON_RETURN_NOT_OK(CheckRowCount(lengths_.size()));
            const auto count = static_cast<uint32_t>(lengths_.size());
            // The encoder finds the bounds in the pass that chooses the encoding.
            StringBounds value_bounds;
            PAIMON_ASSIGN_OR_RAISE(
                std::string encoded,
                encoder.EncodeStringBlob(std::string_view(data_.data(), data_.size()),
                                         lengths_.data(), count, &value_bounds));
            Bounds bounds;
            std::string min_bound(value_bounds.min);
            std::string max_bound(value_bounds.max);
            if (TruncateStringBounds(&min_bound, &max_bound)) {
                bounds = Bounds(ChunkBound(std::move(min_bound)), ChunkBound(std::move(max_bound)));
            }
            PAIMON_ASSIGN_OR_RAISE(EncodedStream stream,
                                   MakeValueStream(encoder, offset_, DataType::kString,
                                                   std::move(encoded), &nulls_, std::move(bounds)));
            streams->push_back(std::move(stream));
        }
        data_.clear();
        lengths_.clear();
        nulls_.Clear();
        return Status::OK();
    }

    uint64_t BufferedBytes() const override {
        return data_.size() + lengths_.size() * sizeof(uint32_t) + nulls_.BufferedBytes();
    }

    uint64_t RawBytes() const override {
        return raw_bytes_;
    }

 private:
    /// Appends the `length` values at index `start`, which are contiguous in `value_data`.
    void AppendValues(const int32_t* value_offsets, const char* value_data, int64_t start,
                      int64_t length) {
        const int32_t begin = value_offsets[start];
        const int32_t end = value_offsets[start + length];
        if (end > begin) {
            data_.append(value_data + begin, static_cast<size_t>(end - begin));
        }
        const size_t old_size = lengths_.size();
        lengths_.resize(old_size + static_cast<size_t>(length));
        uint32_t* lengths = lengths_.data() + old_size;
        const int32_t* offsets = value_offsets + start;
        for (int64_t i = 0; i < length; ++i) {
            lengths[i] = static_cast<uint32_t>(offsets[i + 1] - offsets[i]);
        }
        raw_bytes_ += static_cast<uint64_t>(end - begin);
    }

    const uint32_t offset_;
    /// The non-null values back to back; `lengths_` splits them.
    PoolString data_;
    PoolVector<uint32_t> lengths_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

/// Timestamps are stored as whole microseconds since the epoch in an int64 stream and
/// the nanoseconds within the microsecond (0 to 999) in a uint16 stream of the non-null rows.
class TimestampWriter : public FieldWriter {
 public:
    TimestampWriter(uint32_t micros_offset, uint32_t nanos_offset, arrow::TimeUnit::type unit,
                    MemoryPool* pool)
        : micros_offset_(micros_offset),
          nanos_offset_(nanos_offset),
          unit_(unit),
          micros_(PoolAllocator<uint64_t>(pool)),
          nanos_(PoolAllocator<uint16_t>(pool)),
          nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& timestamps = checked_cast<const arrow::TimestampArray&>(array);
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const uint64_t nulls = nulls_.AddValidity(validity, base + offset, length);
            raw_bytes_ += nulls * kNullRawSize;
            if (nulls == static_cast<uint64_t>(length)) {
                continue;
            }
            for (int64_t i = offset; i < offset + length; ++i) {
                if (nulls > 0 && !arrow::bit_util::GetBit(validity, base + i)) {
                    continue;
                }
                const int64_t value = timestamps.Value(i);
                int64_t micros = 0;
                uint16_t nanos = 0;
                switch (unit_) {
                    case arrow::TimeUnit::SECOND:
                        if (__builtin_mul_overflow(value, static_cast<int64_t>(1000000), &micros)) {
                            return Status::Invalid("timestamp ", value,
                                                   "s cannot be stored in microseconds");
                        }
                        break;
                    case arrow::TimeUnit::MILLI:
                        if (__builtin_mul_overflow(value, static_cast<int64_t>(1000), &micros)) {
                            return Status::Invalid("timestamp ", value,
                                                   "ms cannot be stored in microseconds");
                        }
                        break;
                    case arrow::TimeUnit::MICRO:
                        micros = value;
                        break;
                    case arrow::TimeUnit::NANO: {
                        micros = value / 1000;
                        int64_t remainder = value % 1000;
                        if (remainder < 0) {
                            remainder += 1000;
                            --micros;
                        }
                        nanos = static_cast<uint16_t>(remainder);
                        break;
                    }
                }
                micros_.push_back(static_cast<uint64_t>(micros));
                nanos_.push_back(nanos);
                raw_bytes_ += kTimestampRawSize;
            }
        }
        return Status::OK();
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        if (!micros_.empty()) {
            PAIMON_RETURN_NOT_OK(CheckRowCount(micros_.size()));
            const auto count = static_cast<uint32_t>(micros_.size());
            PAIMON_ASSIGN_OR_RAISE(
                std::string encoded_micros,
                encoder.EncodeNumeric<uint64_t>(DataType::kInt64, micros_.data(), count));
            PAIMON_ASSIGN_OR_RAISE(EncodedStream micros_stream,
                                   MakeValueStream(encoder, micros_offset_, DataType::kInt64,
                                                   std::move(encoded_micros), &nulls_,
                                                   ComputeBounds(DataType::kInt64, micros_)));
            streams->push_back(std::move(micros_stream));

            PAIMON_ASSIGN_OR_RAISE(
                std::string encoded_nanos,
                encoder.EncodeNumeric<uint16_t>(DataType::kUint16, nanos_.data(), count));
            EncodedStream nanos_stream;
            nanos_stream.offset = nanos_offset_;
            EncodedChunk chunk;
            chunk.data = TabletWriter::MakeChunk(encoded_nanos);
            chunk.info.rows = count;
            nanos_stream.chunks.push_back(std::move(chunk));
            streams->push_back(std::move(nanos_stream));
        }
        micros_.clear();
        nanos_.clear();
        nulls_.Clear();
        return Status::OK();
    }

    uint64_t BufferedBytes() const override {
        return micros_.size() * sizeof(uint64_t) + nanos_.size() * sizeof(uint16_t) +
               nulls_.BufferedBytes();
    }

    uint64_t RawBytes() const override {
        return raw_bytes_;
    }

 private:
    const uint32_t micros_offset_;
    const uint32_t nanos_offset_;
    const arrow::TimeUnit::type unit_;
    PoolVector<uint64_t> micros_;
    PoolVector<uint16_t> nanos_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

/// Encodes a nulls stream: the validity flags as plain bools, omitted when nothing is null.
Status FlushNullsStream(const Encoder& encoder, uint32_t offset, NullTracker* nulls,
                        std::vector<EncodedStream>* streams) {
    if (!nulls->has_nulls()) {
        return Status::OK();
    }
    PAIMON_RETURN_NOT_OK(CheckRowCount(nulls->rows()));
    const auto rows = static_cast<uint32_t>(nulls->rows());
    PAIMON_ASSIGN_OR_RAISE(std::string encoded,
                           encoder.EncodeBoolBitmap(nulls->non_null_bitmap(), rows));
    EncodedStream stream;
    stream.offset = offset;
    EncodedChunk chunk;
    chunk.data = TabletWriter::MakeChunk(encoded);
    chunk.info.rows = rows;
    chunk.info.null_count = static_cast<uint32_t>(nulls->null_count());
    stream.chunks.push_back(std::move(chunk));
    streams->push_back(std::move(stream));
    return Status::OK();
}

class StructWriter : public FieldWriter {
 public:
    StructWriter(uint32_t offset, std::vector<std::unique_ptr<FieldWriter>> children,
                 MemoryPool* pool)
        : offset_(offset), children_(std::move(children)), nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& struct_array = checked_cast<const arrow::StructArray&>(array);
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        RowRanges child_ranges;
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const int64_t start = offset;
            const uint64_t nulls = nulls_.AddValidity(validity, base + start, length);
            raw_bytes_ += nulls * kNullRawSize;
            if (nulls == 0) {
                AddRange(&child_ranges, start, length);
            } else if (nulls < static_cast<uint64_t>(length)) {
                VisitValidRuns(validity, base + start, length,
                               [&](int64_t position, int64_t run_length) {
                                   AddRange(&child_ranges, start + position, run_length);
                               });
            }
        }
        if (child_ranges.empty()) {
            return Status::OK();
        }
        for (size_t i = 0; i < children_.size(); ++i) {
            const std::shared_ptr<arrow::Array> child = struct_array.field(static_cast<int32_t>(i));
            PAIMON_RETURN_NOT_OK(children_[i]->Write(*child, child_ranges));
        }
        return Status::OK();
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        PAIMON_RETURN_NOT_OK(FlushNullsStream(encoder, offset_, &nulls_, streams));
        nulls_.Clear();
        for (const auto& child : children_) {
            PAIMON_RETURN_NOT_OK(child->Flush(encoder, streams));
        }
        return Status::OK();
    }

    uint64_t BufferedBytes() const override {
        uint64_t bytes = nulls_.BufferedBytes();
        for (const auto& child : children_) {
            bytes += child->BufferedBytes();
        }
        return bytes;
    }

    uint64_t RawBytes() const override {
        uint64_t bytes = raw_bytes_;
        for (const auto& child : children_) {
            bytes += child->RawBytes();
        }
        return bytes;
    }

 private:
    const uint32_t offset_;
    std::vector<std::unique_ptr<FieldWriter>> children_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

/// Arrays and maps: a uint32 lengths stream for the non-null rows, then the entries.
class ListMapWriter : public FieldWriter {
 public:
    ListMapWriter(uint32_t offset, std::vector<std::unique_ptr<FieldWriter>> children,
                  MemoryPool* pool)
        : offset_(offset),
          children_(std::move(children)),
          lengths_(PoolAllocator<uint32_t>(pool)),
          nulls_(pool) {}

    Status Write(const arrow::Array& array, const RowRanges& ranges) override {
        const auto& list = checked_cast<const arrow::BaseListArray<arrow::ListType>&>(array);
        const int64_t base = array.offset();
        PAIMON_ASSIGN_OR_RAISE(const uint8_t* validity, ValidityBitmap(array));
        RowRanges child_ranges;
        for (const auto& [offset, length] : ranges) {
            if (length <= 0) {
                continue;
            }
            const uint64_t nulls = nulls_.AddValidity(validity, base + offset, length);
            raw_bytes_ += nulls * kNullRawSize;
            if (nulls == static_cast<uint64_t>(length)) {
                continue;
            }
            for (int64_t i = offset; i < offset + length; ++i) {
                if (nulls > 0 && !arrow::bit_util::GetBit(validity, base + i)) {
                    continue;
                }
                const int32_t entry_length = list.value_length(i);
                lengths_.push_back(static_cast<uint32_t>(entry_length));
                AddRange(&child_ranges, list.value_offset(i), entry_length);
            }
        }
        if (child_ranges.empty()) {
            return Status::OK();
        }
        if (array.type_id() == arrow::Type::MAP) {
            const auto& map = checked_cast<const arrow::MapArray&>(array);
            PAIMON_RETURN_NOT_OK(children_[0]->Write(*map.keys(), child_ranges));
            return children_[1]->Write(*map.items(), child_ranges);
        }
        return children_[0]->Write(*list.values(), child_ranges);
    }

    Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) override {
        if (!lengths_.empty()) {
            PAIMON_RETURN_NOT_OK(CheckRowCount(lengths_.size()));
            PAIMON_ASSIGN_OR_RAISE(
                std::string encoded,
                encoder.EncodeNumeric<uint32_t>(DataType::kUint32, lengths_.data(),
                                                static_cast<uint32_t>(lengths_.size())));
            PAIMON_ASSIGN_OR_RAISE(EncodedStream stream,
                                   MakeValueStream(encoder, offset_, DataType::kUint32,
                                                   std::move(encoded), &nulls_, Bounds()));
            streams->push_back(std::move(stream));
        }
        lengths_.clear();
        nulls_.Clear();
        for (const auto& child : children_) {
            PAIMON_RETURN_NOT_OK(child->Flush(encoder, streams));
        }
        return Status::OK();
    }

    uint64_t BufferedBytes() const override {
        uint64_t bytes = lengths_.size() * sizeof(uint32_t) + nulls_.BufferedBytes();
        for (const auto& child : children_) {
            bytes += child->BufferedBytes();
        }
        return bytes;
    }

    uint64_t RawBytes() const override {
        uint64_t bytes = raw_bytes_;
        for (const auto& child : children_) {
            bytes += child->RawBytes();
        }
        return bytes;
    }

 private:
    const uint32_t offset_;
    std::vector<std::unique_ptr<FieldWriter>> children_;
    PoolVector<uint32_t> lengths_;
    NullTracker nulls_;
    uint64_t raw_bytes_ = 0;
};

}  // namespace

Result<std::unique_ptr<FieldWriter>> FieldWriter::Create(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type, MemoryPool* pool) {
    if (pool == nullptr) {
        return Status::Invalid("Nimble field writer memory pool is nullptr");
    }
    switch (type->id()) {
        case arrow::Type::BOOL:
            return std::make_unique<BoolWriter>(node.offset, pool);
        case arrow::Type::INT8:
            return std::make_unique<PrimitiveWriter<uint8_t>>(node.offset, DataType::kInt8, false,
                                                              pool);
        case arrow::Type::INT16:
            return std::make_unique<PrimitiveWriter<uint16_t>>(node.offset, DataType::kInt16, false,
                                                               pool);
        case arrow::Type::INT32:
        case arrow::Type::DATE32:
        case arrow::Type::TIME32:
            return std::make_unique<PrimitiveWriter<uint32_t>>(node.offset, DataType::kInt32, false,
                                                               pool);
        case arrow::Type::INT64:
        case arrow::Type::TIME64:
            return std::make_unique<PrimitiveWriter<uint64_t>>(node.offset, DataType::kInt64, false,
                                                               pool);
        case arrow::Type::FLOAT:
            return std::make_unique<PrimitiveWriter<uint32_t>>(node.offset, DataType::kFloat, false,
                                                               pool);
        case arrow::Type::DOUBLE:
            return std::make_unique<PrimitiveWriter<uint64_t>>(node.offset, DataType::kDouble,
                                                               false, pool);
        case arrow::Type::DECIMAL128:
            return std::make_unique<PrimitiveWriter<uint64_t>>(node.offset, DataType::kInt64, true,
                                                               pool);
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
            return std::make_unique<StringWriter>(node.offset, pool);
        case arrow::Type::TIMESTAMP: {
            const auto& timestamp_type = checked_cast<const arrow::TimestampType&>(*type);
            return std::make_unique<TimestampWriter>(node.offset, node.nanos_offset,
                                                     timestamp_type.unit(), pool);
        }
        case arrow::Type::STRUCT: {
            std::vector<std::unique_ptr<FieldWriter>> children;
            for (int32_t i = 0; i < type->num_fields(); ++i) {
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldWriter> child,
                                       Create(*node.children[i], type->field(i)->type(), pool));
                children.push_back(std::move(child));
            }
            return std::make_unique<StructWriter>(node.offset, std::move(children), pool);
        }
        case arrow::Type::LIST: {
            std::vector<std::unique_ptr<FieldWriter>> children;
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldWriter> element,
                                   Create(*node.children[0], type->field(0)->type(), pool));
            children.push_back(std::move(element));
            return std::make_unique<ListMapWriter>(node.offset, std::move(children), pool);
        }
        case arrow::Type::MAP: {
            const auto& map_type = checked_cast<const arrow::MapType&>(*type);
            std::vector<std::unique_ptr<FieldWriter>> children;
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldWriter> key,
                                   Create(*node.children[0], map_type.key_type(), pool));
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldWriter> value,
                                   Create(*node.children[1], map_type.item_type(), pool));
            children.push_back(std::move(key));
            children.push_back(std::move(value));
            return std::make_unique<ListMapWriter>(node.offset, std::move(children), pool);
        }
        default:
            return Status::NotImplemented("Nimble file format does not support type ",
                                          type->ToString());
    }
}

}  // namespace paimon::nimble
