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

#include "paimon/format/nimble/nimble_column_reader.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#include "arrow/api.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bitmap_ops.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_compression.h"

namespace paimon::nimble {

namespace {

constexpr int64_t kMaxArrowOffset = std::numeric_limits<int32_t>::max();

uint64_t CountPresent(const std::vector<uint8_t>* present, uint64_t rows) {
    if (present == nullptr) {
        return rows;
    }
    uint64_t count = 0;
    for (uint8_t flag : *present) {
        count += flag != 0 ? 1 : 0;
    }
    return count;
}

/// Accumulates the validity bitmap of an output array.
class ValidityBuilder {
 public:
    Status Init(uint64_t rows, arrow::MemoryPool* pool) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            bitmap_, arrow::AllocateEmptyBitmap(static_cast<int64_t>(rows), pool));
        rows_ = rows;
        return Status::OK();
    }

    void SetValid(uint64_t row) {
        arrow::bit_util::SetBit(bitmap_->mutable_data(), static_cast<int64_t>(row));
        ++valid_;
    }

    int64_t null_count() const {
        return static_cast<int64_t>(rows_ - valid_);
    }

    /// The bitmap, or null when every row is valid.
    std::shared_ptr<arrow::Buffer> Finish() const {
        return null_count() == 0 ? nullptr : bitmap_;
    }

 private:
    std::shared_ptr<arrow::Buffer> bitmap_;
    uint64_t rows_ = 0;
    uint64_t valid_ = 0;
};

Result<std::shared_ptr<arrow::Buffer>> AllocateZeroed(uint64_t size, arrow::MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Buffer> buffer,
                                      arrow::AllocateBuffer(static_cast<int64_t>(size), pool));
    if (size > 0) {
        std::memset(buffer->mutable_data(), 0, static_cast<size_t>(size));
    }
    return buffer;
}

/// The validity bitmap of `rows` rows flagged valid by a non-zero byte of `flags`, or null when
/// every row is valid. `null_count` receives the number of null rows.
Result<std::shared_ptr<arrow::Buffer>> FlagsToValidity(const uint8_t* flags, uint64_t rows,
                                                       arrow::MemoryPool* pool,
                                                       int64_t* null_count) {
    *null_count = 0;
    // memchr() finds a null row, if any, far faster than a loop over the flags.
    if (rows == 0 || std::memchr(flags, 0, static_cast<size_t>(rows)) == nullptr) {
        return std::shared_ptr<arrow::Buffer>();
    }
    const auto length = static_cast<int64_t>(rows);
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Buffer> bitmap,
                                      arrow::AllocateEmptyBitmap(length, pool));
    PackBools(flags, rows, bitmap->mutable_data());
    *null_count = length - arrow::internal::CountSetBits(bitmap->data(), 0, length);
    return bitmap;
}

/// Checks that a stream decoded one value and one flag for each of `rows` rows.
Status CheckDecodedRows(size_t values, size_t flags, uint64_t rows) {
    if (values != rows || flags != rows) {
        return Status::Invalid("corrupt Nimble file: decoded ", values, " values and ", flags,
                               " flags for ", rows, " rows");
    }
    return Status::OK();
}

Status CheckRows(uint64_t rows) {
    if (rows > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return Status::Invalid("corrupt Nimble file: too many rows");
    }
    return Status::OK();
}

/// Iterates the output rows, pairing each stored row with its index in the decoded streams:
/// `fn(row, stored_index)` is called for every row a null parent does not hide.
template <typename StoredFn>
void ForEachStoredRow(const std::vector<uint8_t>* present, uint64_t rows, StoredFn&& fn) {
    uint64_t stored = 0;
    for (uint64_t row = 0; row < rows; ++row) {
        if (present != nullptr && (*present)[row] == 0) {
            continue;
        }
        fn(row, stored++);
    }
}

/// `result` of decoding the nested field `name` from stream `stream` on, its error prefixed with
/// them, so a decoding error names every field down to the one that failed.
Result<std::shared_ptr<arrow::Array>> InNestedField(Result<std::shared_ptr<arrow::Array>> result,
                                                    const std::string& name, uint32_t stream) {
    if (result.ok()) {
        return result;
    }
    return result.status().WithMessage("field '", name, "' (stream ", stream,
                                       "): ", result.status().message());
}

std::shared_ptr<arrow::Array> MakeArray(const std::shared_ptr<arrow::DataType>& type, uint64_t rows,
                                        std::vector<std::shared_ptr<arrow::Buffer>> buffers,
                                        int64_t null_count) {
    return arrow::MakeArray(
        arrow::ArrayData::Make(type, static_cast<int64_t>(rows), std::move(buffers), null_count));
}

}  // namespace

template <typename Fn>
Status ColumnReader::ForEachChunk(const std::string& stream, uint64_t rows, Fn&& decode) const {
    ByteReader reader(stream);
    uint64_t decoded = 0;
    while (reader.Remaining() > 0) {
        PAIMON_ASSIGN_OR_RAISE(uint32_t length, reader.Read<uint32_t>());
        PAIMON_ASSIGN_OR_RAISE(uint8_t compression_byte, reader.Read<uint8_t>());
        PAIMON_ASSIGN_OR_RAISE(std::string_view payload, reader.ReadBytes(length));
        std::string_view encoded = payload;
        const auto compression = static_cast<CompressionType>(compression_byte);
        if (compression != CompressionType::kUncompressed) {
            PAIMON_ASSIGN_OR_RAISE(std::string decompressed, Decompress(compression, payload));
            encoded = decoder_->arena()->Add(std::move(decompressed));
        }
        const uint64_t remaining = rows - decoded;
        const auto max_rows = static_cast<uint32_t>(
            std::min<uint64_t>(remaining, std::numeric_limits<uint32_t>::max()));
        PAIMON_ASSIGN_OR_RAISE(uint64_t chunk_rows, decode(encoded, max_rows));
        decoded += chunk_rows;
    }
    if (decoded != rows) {
        return Status::Invalid("corrupt Nimble file: stream holds ", decoded, " rows, expected ",
                               rows);
    }
    return Status::OK();
}

template <typename V, typename Fn>
Status ColumnReader::DecodeSelectedChunks(const std::string& stream, uint64_t rows,
                                          const std::vector<uint32_t>& selected,
                                          std::vector<V>* values, Fn&& decode) const {
    values->reserve(selected.size());
    uint64_t chunk_first = 0;
    size_t next = 0;
    std::vector<uint32_t> chunk_selected;
    PAIMON_RETURN_NOT_OK(ForEachChunk(
        stream, rows, [&](std::string_view encoded, uint32_t max_rows) -> Result<uint64_t> {
            PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder_->ReadPrefix(encoded));
            if (prefix.row_count > max_rows) {
                return Status::Invalid("corrupt Nimble encoding: ", prefix.row_count,
                                       " rows exceed the expected maximum of ", max_rows);
            }
            const uint64_t chunk_end = chunk_first + prefix.row_count;
            chunk_selected.clear();
            while (next < selected.size() && selected[next] < chunk_end) {
                chunk_selected.push_back(static_cast<uint32_t>(selected[next] - chunk_first));
                ++next;
            }
            // A chunk without selected rows is skipped once its row count is known.
            if (!chunk_selected.empty()) {
                const size_t before = values->size();
                PAIMON_RETURN_NOT_OK(decode(
                    encoded, max_rows, RowSelection{chunk_selected.data(), chunk_selected.size()}));
                if (values->size() - before != chunk_selected.size()) {
                    return Status::Invalid("corrupt Nimble encoding: decoded ",
                                           values->size() - before, " values, expected ",
                                           chunk_selected.size());
                }
            }
            chunk_first = chunk_end;
            return static_cast<uint64_t>(prefix.row_count);
        }));
    if (next != selected.size()) {
        return Status::Invalid("selected row ", selected[next], " is beyond the ", rows,
                               " rows of the Nimble stream");
    }
    return Status::OK();
}

namespace {

/// Values of `count` rows of a stream absent from a stripe, which means every row is null.
template <typename V>
void AssignAbsentStream(uint64_t count, std::vector<V>* values, std::vector<uint8_t>* non_nulls) {
    values->assign(count, V{});
    if (non_nulls != nullptr) {
        non_nulls->assign(count, 0);
    }
}

}  // namespace

template <typename T>
Status ColumnReader::DecodeNumericStream(const std::string* stream, uint64_t rows,
                                         const std::vector<uint32_t>* selected,
                                         std::vector<T>* values,
                                         std::vector<uint8_t>* non_nulls) const {
    if (stream == nullptr) {
        AssignAbsentStream(selected != nullptr ? selected->size() : rows, values, non_nulls);
        return Status::OK();
    }
    if (selected != nullptr) {
        return DecodeSelectedChunks(
            *stream, rows, *selected, values,
            [&](std::string_view encoded, uint32_t max_rows, RowSelection selection) {
                return decoder_->DecodeNumericSelected<T>(encoded, max_rows, selection, values,
                                                          non_nulls);
            });
    }
    values->reserve(rows);
    return ForEachChunk(
        *stream, rows, [&](std::string_view encoded, uint32_t max_rows) -> Result<uint64_t> {
            const size_t before = values->size();
            PAIMON_RETURN_NOT_OK(decoder_->DecodeNumeric<T>(encoded, max_rows, values, non_nulls));
            return static_cast<uint64_t>(values->size() - before);
        });
}

Status ColumnReader::DecodeBoolStream(const std::string* stream, uint64_t rows,
                                      const std::vector<uint32_t>* selected,
                                      std::vector<uint8_t>* values,
                                      std::vector<uint8_t>* non_nulls) const {
    if (stream == nullptr) {
        AssignAbsentStream(selected != nullptr ? selected->size() : rows, values, non_nulls);
        return Status::OK();
    }
    if (selected != nullptr) {
        return DecodeSelectedChunks(
            *stream, rows, *selected, values,
            [&](std::string_view encoded, uint32_t max_rows, RowSelection selection) {
                return decoder_->DecodeBoolSelected(encoded, max_rows, selection, values,
                                                    non_nulls);
            });
    }
    values->reserve(rows);
    return ForEachChunk(
        *stream, rows, [&](std::string_view encoded, uint32_t max_rows) -> Result<uint64_t> {
            const size_t before = values->size();
            PAIMON_RETURN_NOT_OK(decoder_->DecodeBool(encoded, max_rows, values, non_nulls));
            return static_cast<uint64_t>(values->size() - before);
        });
}

Status ColumnReader::DecodeStringStream(const std::string* stream, uint64_t rows,
                                        const std::vector<uint32_t>* selected,
                                        std::vector<std::string_view>* values,
                                        std::vector<uint8_t>* non_nulls) const {
    if (stream == nullptr) {
        AssignAbsentStream(selected != nullptr ? selected->size() : rows, values, non_nulls);
        return Status::OK();
    }
    if (selected != nullptr) {
        return DecodeSelectedChunks(
            *stream, rows, *selected, values,
            [&](std::string_view encoded, uint32_t max_rows, RowSelection selection) {
                return decoder_->DecodeStringSelected(encoded, max_rows, selection, values,
                                                      non_nulls);
            });
    }
    values->reserve(rows);
    return ForEachChunk(
        *stream, rows, [&](std::string_view encoded, uint32_t max_rows) -> Result<uint64_t> {
            const size_t before = values->size();
            PAIMON_RETURN_NOT_OK(decoder_->DecodeString(encoded, max_rows, values, non_nulls));
            return static_cast<uint64_t>(values->size() - before);
        });
}

Status ColumnReader::ReadNullsStream(const std::string& stream, uint64_t rows,
                                     std::vector<uint8_t>* non_nulls) const {
    return DecodeBoolStream(&stream, rows, /*selected=*/nullptr, non_nulls, /*non_nulls=*/nullptr);
}

bool ColumnReader::CanReadSelected(const arrow::DataType& type) {
    switch (type.id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::UINT8:
        case arrow::Type::INT16:
        case arrow::Type::UINT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT32:
        case arrow::Type::DATE32:
        case arrow::Type::TIME32:
        case arrow::Type::INT64:
        case arrow::Type::UINT64:
        case arrow::Type::TIME64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DECIMAL128:
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
            return true;
        default:
            return false;
    }
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadSelected(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint32_t>& selected) const {
    PAIMON_RETURN_NOT_OK(CheckRows(rows));
    if (!node.supported) {
        return Status::NotImplemented("reading Nimble schema node kind ",
                                      static_cast<int32_t>(node.kind), " of field '", node.name,
                                      "' is not supported");
    }
    switch (type->id()) {
        case arrow::Type::BOOL:
            return ReadBool(node, streams, rows, /*present=*/nullptr, &selected);
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
            return ReadString(node, type, streams, rows, /*present=*/nullptr, &selected);
        default:
            if (!CanReadSelected(*type)) {
                return Status::NotImplemented("reading selected Nimble rows as ", type->ToString(),
                                              " is not supported");
            }
            return ReadFixedWidth(node, type, streams, rows, /*present=*/nullptr, &selected);
    }
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::Read(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present) const {
    PAIMON_RETURN_NOT_OK(CheckRows(rows));
    if (!node.supported) {
        return Status::NotImplemented("reading Nimble schema node kind ",
                                      static_cast<int32_t>(node.kind), " of field '", node.name,
                                      "' is not supported");
    }
    switch (type->id()) {
        case arrow::Type::BOOL:
            return ReadBool(node, streams, rows, present, /*selected=*/nullptr);
        case arrow::Type::INT8:
        case arrow::Type::UINT8:
        case arrow::Type::INT16:
        case arrow::Type::UINT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT32:
        case arrow::Type::DATE32:
        case arrow::Type::TIME32:
        case arrow::Type::INT64:
        case arrow::Type::UINT64:
        case arrow::Type::TIME64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DECIMAL128:
            return ReadFixedWidth(node, type, streams, rows, present, /*selected=*/nullptr);
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
            return ReadString(node, type, streams, rows, present, /*selected=*/nullptr);
        case arrow::Type::TIMESTAMP:
            return ReadTimestamp(node, type, streams, rows, present);
        case arrow::Type::STRUCT:
            return ReadStruct(node, type, streams, rows, present);
        case arrow::Type::LIST:
        case arrow::Type::MAP:
            return ReadList(node, type, streams, rows, present);
        default:
            return Status::NotImplemented("reading Nimble data as ", type->ToString(),
                                          " is not supported");
    }
}

namespace {

template <typename T>
struct FixedWidthOutput {
    static Result<std::shared_ptr<arrow::Array>> Build(const std::shared_ptr<arrow::DataType>& type,
                                                       bool decimal, const std::vector<T>& values,
                                                       const std::vector<uint8_t>& valid,
                                                       const std::vector<uint8_t>* present,
                                                       uint64_t rows, arrow::MemoryPool* pool) {
        if (present == nullptr) {
            return BuildDense(type, decimal, values, valid, rows, pool);
        }
        const size_t out_width = decimal ? 16 : sizeof(T);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> data,
                               AllocateZeroed(rows * out_width, pool));
        ValidityBuilder validity;
        PAIMON_RETURN_NOT_OK(validity.Init(rows, pool));
        uint8_t* out = data->mutable_data();
        ForEachStoredRow(present, rows, [&](uint64_t row, uint64_t stored) {
            if (valid[stored] == 0) {
                return;
            }
            validity.SetValid(row);
            if (decimal) {
                // Short decimals hold the unscaled value in an int64, sign-extended to 128 bits.
                int64_t low;
                std::memcpy(&low, &values[stored], sizeof(low));
                const int64_t high = low < 0 ? -1 : 0;
                std::memcpy(out + row * 16, &low, sizeof(low));
                std::memcpy(out + row * 16 + 8, &high, sizeof(high));
            } else {
                std::memcpy(out + row * sizeof(T), &values[stored], sizeof(T));
            }
        });
        return MakeArray(type, rows, {validity.Finish(), data}, validity.null_count());
    }

    /// Build() of rows that all have a value and a flag, without a null parent. The decoders give
    /// null rows the value 0, so the values are copied whole.
    static Result<std::shared_ptr<arrow::Array>> BuildDense(
        const std::shared_ptr<arrow::DataType>& type, bool decimal, const std::vector<T>& values,
        const std::vector<uint8_t>& valid, uint64_t rows, arrow::MemoryPool* pool) {
        PAIMON_RETURN_NOT_OK(CheckDecodedRows(values.size(), valid.size(), rows));
        int64_t null_count = 0;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> validity,
                               FlagsToValidity(valid.data(), rows, pool, &null_count));
        const size_t out_width = decimal ? 16 : sizeof(T);
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Buffer> data,
            arrow::AllocateBuffer(static_cast<int64_t>(rows * out_width), pool));
        uint8_t* out = data->mutable_data();
        if (!decimal) {
            if (rows > 0) {
                std::memcpy(out, values.data(), static_cast<size_t>(rows) * sizeof(T));
            }
        } else {
            const T* raw = values.data();
            for (uint64_t row = 0; row < rows; ++row) {
                // Short decimals hold the unscaled value in an int64, sign-extended to 128 bits.
                int64_t low;
                std::memcpy(&low, raw + row, sizeof(low));
                const int64_t high = low < 0 ? -1 : 0;
                std::memcpy(out + row * 16, &low, sizeof(low));
                std::memcpy(out + row * 16 + 8, &high, sizeof(high));
            }
        }
        return MakeArray(type, rows, {std::move(validity), std::move(data)}, null_count);
    }
};

}  // namespace

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadFixedWidth(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present,
    const std::vector<uint32_t>* selected) const {
    const bool decimal = type->id() == arrow::Type::DECIMAL128;
    const int32_t physical_width =
        decimal ? 8 : checked_cast<const arrow::FixedWidthType&>(*type).bit_width() / 8;
    const uint64_t stored = CountPresent(present, rows);
    const uint64_t out_rows = selected != nullptr ? selected->size() : rows;
    const std::string* stream = streams.Get(node.offset);
    std::vector<uint8_t> valid;
    switch (physical_width) {
        case 1: {
            std::vector<uint8_t> values;
            PAIMON_RETURN_NOT_OK(
                DecodeNumericStream<uint8_t>(stream, stored, selected, &values, &valid));
            return FixedWidthOutput<uint8_t>::Build(type, decimal, values, valid, present, out_rows,
                                                    pool_);
        }
        case 2: {
            std::vector<uint16_t> values;
            PAIMON_RETURN_NOT_OK(
                DecodeNumericStream<uint16_t>(stream, stored, selected, &values, &valid));
            return FixedWidthOutput<uint16_t>::Build(type, decimal, values, valid, present,
                                                     out_rows, pool_);
        }
        case 4: {
            std::vector<uint32_t> values;
            PAIMON_RETURN_NOT_OK(
                DecodeNumericStream<uint32_t>(stream, stored, selected, &values, &valid));
            return FixedWidthOutput<uint32_t>::Build(type, decimal, values, valid, present,
                                                     out_rows, pool_);
        }
        case 8: {
            std::vector<uint64_t> values;
            PAIMON_RETURN_NOT_OK(
                DecodeNumericStream<uint64_t>(stream, stored, selected, &values, &valid));
            return FixedWidthOutput<uint64_t>::Build(type, decimal, values, valid, present,
                                                     out_rows, pool_);
        }
        default:
            return Status::NotImplemented("unsupported Nimble value width for ", type->ToString());
    }
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadBool(
    const SchemaNode& node, const StripeStreams& streams, uint64_t rows,
    const std::vector<uint8_t>* present, const std::vector<uint32_t>* selected) const {
    const uint64_t stored = CountPresent(present, rows);
    const uint64_t out_rows = selected != nullptr ? selected->size() : rows;
    std::vector<uint8_t> values;
    std::vector<uint8_t> valid;
    PAIMON_RETURN_NOT_OK(
        DecodeBoolStream(streams.Get(node.offset), stored, selected, &values, &valid));
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
        std::shared_ptr<arrow::Buffer> data,
        arrow::AllocateEmptyBitmap(static_cast<int64_t>(out_rows), pool_));
    if (present == nullptr) {
        // Every row has a value and a flag; the decoders give null rows the value false.
        PAIMON_RETURN_NOT_OK(CheckDecodedRows(values.size(), valid.size(), out_rows));
        int64_t null_count = 0;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> validity,
                               FlagsToValidity(valid.data(), out_rows, pool_, &null_count));
        PackBools(values.data(), out_rows, data->mutable_data());
        return MakeArray(arrow::boolean(), out_rows, {std::move(validity), std::move(data)},
                         null_count);
    }
    ValidityBuilder validity;
    PAIMON_RETURN_NOT_OK(validity.Init(out_rows, pool_));
    ForEachStoredRow(present, out_rows, [&](uint64_t row, uint64_t index) {
        if (valid[index] == 0) {
            return;
        }
        validity.SetValid(row);
        if (values[index] != 0) {
            arrow::bit_util::SetBit(data->mutable_data(), static_cast<int64_t>(row));
        }
    });
    return MakeArray(arrow::boolean(), out_rows, {validity.Finish(), data}, validity.null_count());
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadString(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present,
    const std::vector<uint32_t>* selected) const {
    const uint64_t stored = CountPresent(present, rows);
    const uint64_t out_rows = selected != nullptr ? selected->size() : rows;
    std::vector<std::string_view> values;
    std::vector<uint8_t> valid;
    PAIMON_RETURN_NOT_OK(
        DecodeStringStream(streams.Get(node.offset), stored, selected, &values, &valid));
    uint64_t total = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        if (valid[i] != 0) {
            total += values[i].size();
        }
    }
    if (total > static_cast<uint64_t>(kMaxArrowOffset)) {
        return Status::Invalid("Nimble stripe holds ", total, " bytes of field '", node.name,
                               "', more than an Arrow string array can hold");
    }
    if (present == nullptr) {
        // Every row has a value and a flag, so the validity comes from the flags at once, and the
        // offsets and values, written whole, need no zeroing.
        PAIMON_RETURN_NOT_OK(CheckDecodedRows(values.size(), valid.size(), out_rows));
        int64_t null_count = 0;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> validity,
                               FlagsToValidity(valid.data(), out_rows, pool_, &null_count));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Buffer> offsets,
            arrow::AllocateBuffer(static_cast<int64_t>((out_rows + 1) * sizeof(int32_t)), pool_));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Buffer> data,
            arrow::AllocateBuffer(static_cast<int64_t>(total), pool_));
        auto* dense_offsets = reinterpret_cast<int32_t*>(offsets->mutable_data());
        uint8_t* dense_data = data->mutable_data();
        const std::string_view* raw_values = values.data();
        const uint8_t* flags = valid.data();
        int32_t dense_position = 0;
        for (uint64_t row = 0; row < out_rows; ++row) {
            dense_offsets[row] = dense_position;
            const std::string_view value = raw_values[row];
            if (flags[row] != 0 && !value.empty()) {
                std::memcpy(dense_data + dense_position, value.data(), value.size());
                dense_position += static_cast<int32_t>(value.size());
            }
        }
        dense_offsets[out_rows] = dense_position;
        return MakeArray(type, out_rows, {std::move(validity), std::move(offsets), std::move(data)},
                         null_count);
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> offsets,
                           AllocateZeroed((out_rows + 1) * sizeof(int32_t), pool_));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> data, AllocateZeroed(total, pool_));
    ValidityBuilder validity;
    PAIMON_RETURN_NOT_OK(validity.Init(out_rows, pool_));
    auto* raw_offsets = reinterpret_cast<int32_t*>(offsets->mutable_data());
    uint8_t* raw_data = data->mutable_data();
    int32_t position = 0;
    uint64_t stored_index = 0;
    for (uint64_t row = 0; row < out_rows; ++row) {
        raw_offsets[row] = position;
        if (present != nullptr && (*present)[row] == 0) {
            continue;
        }
        const uint64_t index = stored_index++;
        if (valid[index] == 0) {
            continue;
        }
        validity.SetValid(row);
        const std::string_view value = values[index];
        if (!value.empty()) {
            std::memcpy(raw_data + position, value.data(), value.size());
        }
        position += static_cast<int32_t>(value.size());
    }
    raw_offsets[out_rows] = position;
    return MakeArray(type, out_rows, {validity.Finish(), offsets, data}, validity.null_count());
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadTimestamp(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present) const {
    const auto unit = checked_cast<const arrow::TimestampType&>(*type).unit();
    const uint64_t stored = CountPresent(present, rows);
    std::vector<uint64_t> micros;
    std::vector<uint8_t> valid;
    PAIMON_RETURN_NOT_OK(DecodeNumericStream<uint64_t>(streams.Get(node.offset), stored,
                                                       /*selected=*/nullptr, &micros, &valid));
    uint64_t non_null = 0;
    for (uint8_t flag : valid) {
        non_null += flag != 0 ? 1 : 0;
    }
    std::vector<uint16_t> nanos;
    const std::string* nanos_stream = streams.Get(node.nanos_offset);
    if (nanos_stream != nullptr && non_null > 0) {
        PAIMON_RETURN_NOT_OK(DecodeNumericStream<uint16_t>(nanos_stream, non_null,
                                                           /*selected=*/nullptr, &nanos,
                                                           /*non_nulls=*/nullptr));
    } else {
        nanos.assign(non_null, 0);
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> data,
                           AllocateZeroed(rows * sizeof(int64_t), pool_));
    ValidityBuilder validity;
    PAIMON_RETURN_NOT_OK(validity.Init(rows, pool_));
    auto* out = reinterpret_cast<int64_t*>(data->mutable_data());
    uint64_t next_nanos = 0;
    Status status = Status::OK();
    ForEachStoredRow(present, rows, [&](uint64_t row, uint64_t index) {
        if (valid[index] == 0 || !status.ok()) {
            return;
        }
        validity.SetValid(row);
        const auto value = static_cast<int64_t>(micros[index]);
        const uint16_t sub_micro_nanos = nanos[next_nanos++];
        int64_t result = 0;
        switch (unit) {
            case arrow::TimeUnit::NANO: {
                if (sub_micro_nanos > 999) {
                    status = Status::Invalid("corrupt Nimble timestamp: ", sub_micro_nanos,
                                             " nanoseconds within a microsecond");
                    break;
                }
                // Borrow a microsecond from a negative timestamp before scaling: INT64_MIN
                // nanoseconds store microseconds whose product with 1000 overflows, although the
                // timestamp fits.
                int64_t whole_micros = value;
                int64_t extra_nanos = sub_micro_nanos;
                if (value < 0 && sub_micro_nanos > 0) {
                    whole_micros = value + 1;
                    extra_nanos -= 1000;
                }
                if (__builtin_mul_overflow(whole_micros, static_cast<int64_t>(1000), &result) ||
                    __builtin_add_overflow(result, extra_nanos, &result)) {
                    status = Status::Invalid("Nimble timestamp of ", value,
                                             " microseconds does not fit in nanoseconds");
                }
                break;
            }
            case arrow::TimeUnit::MICRO:
                result = value;
                break;
            case arrow::TimeUnit::MILLI:
                result = value / 1000 - ((value % 1000) < 0 ? 1 : 0);
                break;
            case arrow::TimeUnit::SECOND:
                result = value / 1000000 - ((value % 1000000) < 0 ? 1 : 0);
                break;
        }
        out[row] = result;
    });
    PAIMON_RETURN_NOT_OK(status);
    return MakeArray(type, rows, {validity.Finish(), data}, validity.null_count());
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadStruct(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present) const {
    const uint64_t stored = CountPresent(present, rows);
    std::vector<uint8_t> valid;
    const std::string* nulls_stream = streams.Get(node.offset);
    if (nulls_stream != nullptr && stored > 0) {
        PAIMON_RETURN_NOT_OK(ReadNullsStream(*nulls_stream, stored, &valid));
    } else {
        // A nulls stream absent from a stripe means no row is null.
        valid.assign(stored, 1);
    }
    std::vector<uint8_t> child_present(rows, 0);
    ValidityBuilder validity;
    PAIMON_RETURN_NOT_OK(validity.Init(rows, pool_));
    ForEachStoredRow(present, rows, [&](uint64_t row, uint64_t index) {
        if (valid[index] != 0) {
            child_present[row] = 1;
            validity.SetValid(row);
        }
    });
    std::vector<std::shared_ptr<arrow::ArrayData>> children;
    for (int32_t i = 0; i < type->num_fields(); ++i) {
        const SchemaNode& child_node = *node.children[i];
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Array> child,
            InNestedField(Read(child_node, type->field(i)->type(), streams, rows, &child_present),
                          type->field(i)->name(), child_node.offset));
        children.push_back(child->data());
    }
    return arrow::MakeArray(arrow::ArrayData::Make(type, static_cast<int64_t>(rows),
                                                   {validity.Finish()}, std::move(children),
                                                   validity.null_count()));
}

Result<std::shared_ptr<arrow::Array>> ColumnReader::ReadList(
    const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
    const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present) const {
    const uint64_t stored = CountPresent(present, rows);
    std::vector<uint32_t> lengths;
    std::vector<uint8_t> valid;
    PAIMON_RETURN_NOT_OK(DecodeNumericStream<uint32_t>(streams.Get(node.offset), stored,
                                                       /*selected=*/nullptr, &lengths, &valid));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> offsets,
                           AllocateZeroed((rows + 1) * sizeof(int32_t), pool_));
    ValidityBuilder validity;
    PAIMON_RETURN_NOT_OK(validity.Init(rows, pool_));
    auto* raw_offsets = reinterpret_cast<int32_t*>(offsets->mutable_data());
    int64_t total = 0;
    uint64_t stored_index = 0;
    for (uint64_t row = 0; row < rows; ++row) {
        raw_offsets[row] = static_cast<int32_t>(total);
        if (present != nullptr && (*present)[row] == 0) {
            continue;
        }
        const uint64_t index = stored_index++;
        if (valid[index] == 0) {
            continue;
        }
        validity.SetValid(row);
        total += lengths[index];
        if (total > kMaxArrowOffset) {
            return Status::Invalid("Nimble stripe holds more entries of field '", node.name,
                                   "' than an Arrow list can hold");
        }
    }
    raw_offsets[rows] = static_cast<int32_t>(total);
    const auto entries = static_cast<uint64_t>(total);

    std::shared_ptr<arrow::ArrayData> child_data;
    if (type->id() == arrow::Type::MAP) {
        const auto& map_type = checked_cast<const arrow::MapType&>(*type);
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Array> keys,
            InNestedField(Read(*node.children[0], map_type.key_type(), streams, entries, nullptr),
                          map_type.key_field()->name(), node.children[0]->offset));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Array> items,
            InNestedField(Read(*node.children[1], map_type.item_type(), streams, entries, nullptr),
                          map_type.item_field()->name(), node.children[1]->offset));
        child_data = arrow::ArrayData::Make(map_type.value_type(), total, {nullptr},
                                            {keys->data(), items->data()}, 0);
    } else {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> elements,
                               InNestedField(Read(*node.children[0], type->field(0)->type(),
                                                  streams, entries, nullptr),
                                             type->field(0)->name(), node.children[0]->offset));
        child_data = elements->data();
    }
    return arrow::MakeArray(arrow::ArrayData::Make(type, static_cast<int64_t>(rows),
                                                   {validity.Finish(), offsets}, {child_data},
                                                   validity.null_count()));
}

}  // namespace paimon::nimble
