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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/format/blob/blob_format_writer.h"

#include <algorithm>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/util/utf8.h"
#include "paimon/common/data/blob_defs.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/io/offset_input_stream.h"
#include "paimon/common/memory/memory_segment_utils.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/delta_varint_compressor.h"
#include "paimon/common/utils/math.h"
#include "paimon/data/blob_consumer.h"
#include "paimon/data/blob_descriptor.h"
#include "paimon/data/decimal.h"
#include "paimon/fs/file_system.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/logging.h"

namespace paimon::blob {
namespace {

template <typename T>
void AppendLittleEndian(T value, std::string* out) {
    const T little_endian = ToLittleEndian(value);
    out->append(reinterpret_cast<const char*>(&little_endian), sizeof(T));
}

/// Serialize the key at `index` of `keys` and append its bytes to `out`, as Java's
/// MapBlobElementSerializer serializes a MAP<..., BLOB> key: fixed-width little-endian integers,
/// one byte 0 or 1 for a boolean, the unscaled long of a compact decimal or the big-endian
/// two's-complement unscaled bytes of any other decimal, and the raw bytes of a string or binary.
Status SerializeMapBlobKey(const arrow::Array& keys, int64_t index, std::string* out) {
    switch (keys.type_id()) {
        case arrow::Type::BOOL:
            out->push_back(checked_cast<const arrow::BooleanArray&>(keys).Value(index) ? 1 : 0);
            return Status::OK();
        case arrow::Type::INT8:
            out->push_back(
                static_cast<char>(checked_cast<const arrow::Int8Array&>(keys).Value(index)));
            return Status::OK();
        case arrow::Type::INT16:
            AppendLittleEndian(checked_cast<const arrow::Int16Array&>(keys).Value(index), out);
            return Status::OK();
        case arrow::Type::INT32:
            AppendLittleEndian(checked_cast<const arrow::Int32Array&>(keys).Value(index), out);
            return Status::OK();
        case arrow::Type::INT64:
            AppendLittleEndian(checked_cast<const arrow::Int64Array&>(keys).Value(index), out);
            return Status::OK();
        case arrow::Type::DATE32:
            AppendLittleEndian(checked_cast<const arrow::Date32Array&>(keys).Value(index), out);
            return Status::OK();
        case arrow::Type::DECIMAL128: {
            const auto& decimal_type = checked_cast<const arrow::Decimal128Type&>(*keys.type());
            const arrow::Decimal128 value(
                checked_cast<const arrow::Decimal128Array&>(keys).GetValue(index));
            // Keep the key within its declared precision so the C++ reader can read it back.
            if (!value.FitsInPrecision(decimal_type.precision())) {
                return Status::Invalid("MAP<..., BLOB> decimal key exceeds declared precision");
            }
            const Decimal decimal(
                decimal_type.precision(), decimal_type.scale(),
                static_cast<Decimal::int128_t>(
                    static_cast<Decimal::uint128_t>(static_cast<uint64_t>(value.high_bits()))
                        << 64 |
                    value.low_bits()));
            if (decimal.IsCompact()) {
                AppendLittleEndian(decimal.ToUnscaledLong(), out);
                return Status::OK();
            }
            const std::vector<char> bytes = decimal.ToUnscaledBytes();
            out->append(bytes.data(), bytes.size());
            return Status::OK();
        }
        case arrow::Type::STRING: {
            const std::string_view key =
                checked_cast<const arrow::StringArray&>(keys).GetView(index);
            // Write only valid UTF-8 so the C++ reader can read the string key back.
            if (!arrow::util::ValidateUTF8(key)) {
                return Status::Invalid("invalid UTF-8 in MAP<STRING, BLOB> key");
            }
            out->append(key.data(), key.size());
            return Status::OK();
        }
        case arrow::Type::BINARY: {
            const std::string_view key =
                checked_cast<const arrow::BinaryArray&>(keys).GetView(index);
            out->append(key.data(), key.size());
            return Status::OK();
        }
        default:
            return Status::Invalid(
                fmt::format("unsupported MAP<..., BLOB> key type: {}", keys.type()->ToString()));
    }
}

}  // namespace

BlobFormatWriter::BlobFormatWriter(const std::shared_ptr<OutputStream>& out, const std::string& uri,
                                   const std::shared_ptr<arrow::DataType>& data_type,
                                   bool write_null_on_missing_file,
                                   bool write_null_on_fetch_failure,
                                   const std::shared_ptr<FileSystem>& fs,
                                   const std::shared_ptr<MemoryPool>& pool,
                                   const std::shared_ptr<BlobConsumer>& blob_consumer)
    : out_(out),
      uri_(uri),
      blob_consumer_(blob_consumer),
      data_type_(data_type),
      fs_(fs),
      pool_(pool),
      write_null_on_missing_file_(write_null_on_missing_file),
      write_null_on_fetch_failure_(write_null_on_fetch_failure) {
    // Create() has already checked that data_type has exactly one BLOB, ARRAY<BLOB> or
    // MAP<..., BLOB> field.
    blob_field_name_ = data_type_->field(0)->name();
    is_map_blob_field_ = BlobUtils::IsMapBlobField(data_type_->field(0));
    metrics_ = std::make_shared<MetricsImpl>();
    tmp_buffer_ = Bytes::AllocateBytes(kTmpBufferSize, pool_.get());
    magic_number_bytes_ = IntegerToLittleEndian<int32_t>(BlobDefs::kMagicNumber, pool_);
    array_magic_number_bytes_ =
        IntegerToLittleEndian<int32_t>(BlobDefs::kArrayBlobMagicNumber, pool_);
    map_magic_number_bytes_ = IntegerToLittleEndian<int32_t>(BlobDefs::kMapBlobMagicNumber, pool_);
    logger_ = Logger::GetLogger("BlobFormatWriter");
}

Result<std::unique_ptr<BlobFormatWriter>> BlobFormatWriter::Create(
    const std::shared_ptr<OutputStream>& out, const std::shared_ptr<arrow::DataType>& data_type,
    bool write_null_on_missing_file, bool write_null_on_fetch_failure,
    const std::shared_ptr<FileSystem>& fs, const std::shared_ptr<MemoryPool>& pool) {
    return Create(out, data_type, write_null_on_missing_file, write_null_on_fetch_failure, fs, pool,
                  nullptr);
}

Result<std::unique_ptr<BlobFormatWriter>> BlobFormatWriter::Create(
    const std::shared_ptr<OutputStream>& out, const std::shared_ptr<arrow::DataType>& data_type,
    bool write_null_on_missing_file, bool write_null_on_fetch_failure,
    const std::shared_ptr<FileSystem>& fs, const std::shared_ptr<MemoryPool>& pool,
    const std::shared_ptr<BlobConsumer>& blob_consumer) {
    if (out == nullptr) {
        return Status::Invalid("blob format writer create failed. out is nullptr");
    }
    if (data_type == nullptr) {
        return Status::Invalid("blob format writer create failed. data_type is nullptr");
    }
    if (pool == nullptr) {
        return Status::Invalid("blob format writer create failed. pool is nullptr");
    }
    if (fs == nullptr) {
        return Status::Invalid("blob format writer create failed. fs is nullptr");
    }
    if (data_type->num_fields() != 1) {
        return Status::Invalid(
            fmt::format("blob data type field number {} is not 1", data_type->num_fields()));
    }
    const std::shared_ptr<arrow::Field>& field = data_type->field(0);
    if (!BlobUtils::IsAnyBlobField(field)) {
        return Status::Invalid(
            fmt::format("field {} is not BLOB, ARRAY<BLOB> or MAP<..., BLOB>", field->ToString()));
    }
    if (blob_consumer != nullptr && !BlobUtils::IsBlobField(field)) {
        return Status::NotImplemented("blob consumers support BLOB fields only");
    }
    if (BlobUtils::IsMapBlobField(field)) {
        const auto& map_type = checked_cast<const arrow::MapType&>(*field->type());
        if (!BlobUtils::IsSupportedMapBlobKeyType(*map_type.key_type())) {
            return Status::Invalid(fmt::format("unsupported MAP<..., BLOB> key type: {}",
                                               map_type.key_type()->ToString()));
        }
        if (map_type.key_type()->id() == arrow::Type::STRING) {
            arrow::util::InitializeUTF8();
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::string uri, out->GetUri());
    return std::unique_ptr<BlobFormatWriter>(
        new BlobFormatWriter(out, uri, data_type, write_null_on_missing_file,
                             write_null_on_fetch_failure, fs, pool, blob_consumer));
}

Status BlobFormatWriter::AddBatch(ArrowArray* batch) {
    if (batch == nullptr) {
        return Status::Invalid("blob format writer add batch failed. batch is nullptr");
    }
    if (batch->length != 1) {
        return Status::Invalid("BlobFormatWriter only supports batch with a row count of 1");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> arrow_array,
                                      arrow::ImportArray(batch, data_type_));

    assert(arrow_array->num_fields() == 1);
    auto struct_array = checked_pointer_cast<arrow::StructArray>(arrow_array);
    auto child_array = struct_array->field(0);

    // Struct-level null is not supported (caller should not pass null struct rows)
    if (struct_array->IsNull(0)) {
        return Status::Invalid("BlobFormatWriter does not support struct-level null.");
    }
    // Child-level null: record kNullBinLength, skip data writing (aligned with Java)
    if (child_array->IsNull(0)) {
        if (blob_consumer_ != nullptr) {
            return Status::Invalid("BlobFormatWriter only supports non-null BLOB with a consumer");
        }
        bin_lengths_.push_back(BlobDefs::kNullBinLength);
        return Status::OK();
    }

    if (child_array->type_id() == arrow::Type::type::LIST) {
        const auto& list_array = checked_cast<const arrow::ListArray&>(*child_array);
        if (BlobUtils::IsArrayBlobPlaceholder(list_array, 0)) {
            bin_lengths_.push_back(BlobDefs::kPlaceholderBinLength);
            return Status::OK();
        }
        PAIMON_RETURN_NOT_OK(WriteArrayBlob(list_array));
        // Unlike a BLOB row, an ARRAY<BLOB> row is left to Flush() and Finish(), as in Java.
        UpdateMetrics();
        return Status::OK();
    }
    if (child_array->type_id() == arrow::Type::type::MAP) {
        const auto& map_array = checked_cast<const arrow::MapArray&>(*child_array);
        if (BlobUtils::IsMapBlobPlaceholder(map_array, 0)) {
            bin_lengths_.push_back(BlobDefs::kPlaceholderBinLength);
            return Status::OK();
        }
        PAIMON_RETURN_NOT_OK(WriteMapBlob(map_array));
        UpdateMetrics();
        return Status::OK();
    }
    if (child_array->type_id() != arrow::Type::type::LARGE_BINARY) {
        return Status::Invalid("BlobFormatWriter only support large binary type.");
    }

    const auto& blob_array = checked_cast<const arrow::LargeBinaryArray&>(*child_array);
    assert(blob_array.length() == 1);
    std::string_view blob_data = blob_array.GetView(0);
    // The sentinel marks a row a data-evolution partial update did not touch, whatever else the
    // write carries. See BlobDefs::kPlaceholderSentinel for the accepted collision with a
    // sentinel-equal user value.
    if (BlobDefs::IsPlaceholderSentinel(blob_data.data(), blob_data.size())) {
        bin_lengths_.push_back(BlobDefs::kPlaceholderBinLength);
        return Status::OK();
    }
    return WriteBlob(blob_data);
}

void BlobFormatWriter::UpdateMetrics() {
    metrics_->SetCounter(BlobMetrics::WRITE_NULL_ON_MISSING_FILE_COUNT,
                         null_on_missing_file_count_);
    metrics_->SetCounter(BlobMetrics::WRITE_NULL_ON_FETCH_FAILURE_COUNT,
                         null_on_fetch_failure_count_);
}

Status BlobFormatWriter::Flush() {
    UpdateMetrics();
    Status status = out_->Flush();
    if (!status.ok()) {
        return status.WithMessage("failed to flush blob file ", uri_, ": ", status.message());
    }
    return Status::OK();
}

Status BlobFormatWriter::Finish() {
    PAIMON_RETURN_NOT_OK(CloseSource());
    // index
    const auto& index_bytes = DeltaVarintCompressor::Compress(bin_lengths_);
    PAIMON_ASSIGN_OR_RAISE(int32_t index_length, ToIndexLength(index_bytes.size()));
    PAIMON_RETURN_NOT_OK(WriteBytes(index_bytes.data(), index_bytes.size()));
    // header
    PAIMON_UNIQUE_PTR<Bytes> index_length_bytes =
        IntegerToLittleEndian<int32_t>(index_length, pool_);
    PAIMON_RETURN_NOT_OK(WriteBytes(index_length_bytes->data(), index_length_bytes->size()));
    PAIMON_RETURN_NOT_OK(WriteBytes(reinterpret_cast<const char*>(&BlobDefs::kFileVersion),
                                    sizeof(BlobDefs::kFileVersion)));

    PAIMON_RETURN_NOT_OK(Flush());

    tmp_buffer_.reset();
    return Status::OK();
}

Status BlobFormatWriter::WriteBlob(std::string_view blob_data) {
    // Open the blob input stream before writing any bytes, so that a failed fetch can be
    // converted to a NULL element without leaving partial data in the output stream.
    PAIMON_ASSIGN_OR_RAISE(BlobCopySource source,
                           OpenBlobInputStream(blob_data, /*element_index=*/std::nullopt));
    // A null stream means a write-null option already converted the failure.
    if (source.stream == nullptr) {
        bin_lengths_.push_back(BlobDefs::kNullBinLength);
        return Status::OK();
    }
    PAIMON_ASSIGN_OR_RAISE(int64_t entry_pos, BeginEntry());
    PAIMON_ASSIGN_OR_RAISE(int64_t blob_position, out_->GetPos());
    PAIMON_ASSIGN_OR_RAISE(int64_t blob_length,
                           WriteBlobData(source, /*element_index=*/std::nullopt));
    PAIMON_RETURN_NOT_OK(FinishEntry(entry_pos));
    if (blob_consumer_ == nullptr) {
        return Status::OK();
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BlobDescriptor> descriptor,
                           BlobDescriptor::Create(uri_, blob_position, blob_length));
    PAIMON_ASSIGN_OR_RAISE(bool flush, blob_consumer_->Accept(*descriptor));
    return flush ? Flush() : Status::OK();
}

Status BlobFormatWriter::WriteArrayBlob(const arrow::ListArray& list_array) {
    const std::shared_ptr<arrow::Array>& values = list_array.values();
    if (values->type_id() != arrow::Type::type::LARGE_BINARY) {
        return Status::Invalid("BlobFormatWriter only support large binary ARRAY<BLOB> elements.");
    }
    const auto& blob_values = checked_cast<const arrow::LargeBinaryArray&>(*values);
    const int64_t element_offset = list_array.value_offset(0);
    const int32_t element_count = list_array.value_length(0);

    PAIMON_ASSIGN_OR_RAISE(int64_t entry_pos, BeginEntry());
    PAIMON_RETURN_NOT_OK(
        WriteWithCrc32(array_magic_number_bytes_->data(), array_magic_number_bytes_->size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(reinterpret_cast<const char*>(&BlobDefs::kArrayBlobVersion),
                                        sizeof(BlobDefs::kArrayBlobVersion)));
    PAIMON_UNIQUE_PTR<Bytes> element_count_bytes =
        IntegerToLittleEndian<int32_t>(element_count, pool_);
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(element_count_bytes->data(), element_count_bytes->size()));

    PAIMON_ASSIGN_OR_RAISE(std::vector<int64_t> element_lengths,
                           WriteBlobElements(blob_values, element_offset, element_count));

    const std::vector<char> index_bytes = DeltaVarintCompressor::Compress(element_lengths);
    PAIMON_ASSIGN_OR_RAISE(int32_t index_length, ToIndexLength(index_bytes.size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(index_bytes.data(), index_bytes.size()));
    PAIMON_UNIQUE_PTR<Bytes> index_length_bytes =
        IntegerToLittleEndian<int32_t>(index_length, pool_);
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(index_length_bytes->data(), index_length_bytes->size()));
    return FinishEntry(entry_pos);
}

Status BlobFormatWriter::WriteMapBlob(const arrow::MapArray& map_array) {
    const std::shared_ptr<arrow::Array>& items = map_array.items();
    if (items->type_id() != arrow::Type::type::LARGE_BINARY) {
        return Status::Invalid("BlobFormatWriter only support large binary MAP<..., BLOB> values.");
    }
    const auto& blob_values = checked_cast<const arrow::LargeBinaryArray&>(*items);
    const arrow::Array& keys = *map_array.keys();
    const int64_t entry_offset = map_array.value_offset(0);
    const int32_t entry_count = map_array.value_length(0);

    // As in Java, the keys are serialized and validated before the entry is begun, so an invalid
    // key fails the write without leaving partial data.
    std::string key_data;
    std::vector<int64_t> key_lengths(entry_count);
    std::unordered_set<std::string> serialized_keys;
    serialized_keys.reserve(entry_count);
    for (int32_t i = 0; i < entry_count; ++i) {
        const int64_t key_index = entry_offset + i;
        if (keys.IsNull(key_index)) {
            return Status::Invalid(
                fmt::format("invalid {}: MAP<..., BLOB> keys cannot be null", DescribeMapKey(i)));
        }
        std::string key;
        Status status = SerializeMapBlobKey(keys, key_index, &key);
        if (!status.ok()) {
            return status.WithMessage("invalid ", DescribeMapKey(i), ": ", status.message());
        }
        key_data.append(key);
        key_lengths[i] = static_cast<int64_t>(key.size());
        if (!serialized_keys.insert(std::move(key)).second) {
            return Status::Invalid(
                fmt::format("invalid {}: MAP<..., BLOB> keys must be unique", DescribeMapKey(i)));
        }
    }

    PAIMON_ASSIGN_OR_RAISE(int64_t entry_pos, BeginEntry());
    PAIMON_RETURN_NOT_OK(
        WriteWithCrc32(map_magic_number_bytes_->data(), map_magic_number_bytes_->size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(reinterpret_cast<const char*>(&BlobDefs::kMapBlobVersion),
                                        sizeof(BlobDefs::kMapBlobVersion)));
    PAIMON_UNIQUE_PTR<Bytes> entry_count_bytes = IntegerToLittleEndian<int32_t>(entry_count, pool_);
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(entry_count_bytes->data(), entry_count_bytes->size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(key_data.data(), key_data.size()));

    PAIMON_ASSIGN_OR_RAISE(std::vector<int64_t> value_lengths,
                           WriteBlobElements(blob_values, entry_offset, entry_count));

    const std::vector<char> key_index_bytes = DeltaVarintCompressor::Compress(key_lengths);
    const std::vector<char> value_index_bytes = DeltaVarintCompressor::Compress(value_lengths);
    PAIMON_ASSIGN_OR_RAISE(int32_t key_index_length, ToIndexLength(key_index_bytes.size()));
    PAIMON_ASSIGN_OR_RAISE(int32_t value_index_length, ToIndexLength(value_index_bytes.size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(key_index_bytes.data(), key_index_bytes.size()));
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(value_index_bytes.data(), value_index_bytes.size()));
    PAIMON_UNIQUE_PTR<Bytes> key_index_length_bytes =
        IntegerToLittleEndian<int32_t>(key_index_length, pool_);
    PAIMON_RETURN_NOT_OK(
        WriteWithCrc32(key_index_length_bytes->data(), key_index_length_bytes->size()));
    PAIMON_UNIQUE_PTR<Bytes> value_index_length_bytes =
        IntegerToLittleEndian<int32_t>(value_index_length, pool_);
    PAIMON_RETURN_NOT_OK(
        WriteWithCrc32(value_index_length_bytes->data(), value_index_length_bytes->size()));
    return FinishEntry(entry_pos);
}

Result<std::vector<int64_t>> BlobFormatWriter::WriteBlobElements(
    const arrow::LargeBinaryArray& values, int64_t offset, int32_t count) {
    std::vector<int64_t> lengths(count, BlobDefs::kNullBinLength);
    for (int32_t i = 0; i < count; ++i) {
        const int64_t value_index = offset + i;
        if (values.IsNull(value_index)) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(BlobCopySource source,
                               OpenBlobInputStream(values.GetView(value_index), i));
        if (source.stream == nullptr) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(lengths[i], WriteBlobData(source, i));
    }
    return lengths;
}

Result<BlobFormatWriter::BlobCopySource> BlobFormatWriter::OpenBlobInputStream(
    std::string_view blob_data, std::optional<int32_t> element_index) {
    // Whether blob_data is a serialized BlobDescriptor is detected by its magic header rather
    // than taken from a blob_as_descriptor option, so each value may hold either form.
    PAIMON_ASSIGN_OR_RAISE(bool is_descriptor,
                           BlobDescriptor::IsBlobDescriptor(blob_data.data(), blob_data.size()));
    if (is_descriptor) {
        return OpenDescriptorInputStream(blob_data, element_index);
    }
    auto stream = std::make_unique<ByteArrayInputStream>(blob_data.data(), blob_data.size());
    InputStream* close_target = stream.get();
    return BlobCopySource{std::move(stream), close_target};
}

Result<int64_t> BlobFormatWriter::WriteBlobData(const BlobCopySource& source,
                                                std::optional<int32_t> element_index) {
    Result<int64_t> copied = CopyBlobData(source.stream.get());
    if (!copied.ok()) {
        // As in Java, a kept source whose copy failed is released rather than reused.
        if (source.close_target == nullptr) {
            DiscardSource();
        }
        return AddFailureContext(copied.status(), "failed to copy", element_index);
    }
    if (source.close_target != nullptr) {
        Status status = source.close_target->Close();
        if (!status.ok()) {
            return AddFailureContext(status, "failed to close blob source file for", element_index);
        }
    }
    return copied;
}

Result<int64_t> BlobFormatWriter::CopyBlobData(InputStream* in) {
    PAIMON_ASSIGN_OR_RAISE(int64_t length, in->Length());
    int64_t copied = 0;
    while (copied < length) {
        const int64_t read_len =
            std::min(length - copied, static_cast<int64_t>(tmp_buffer_->size()));
        PAIMON_ASSIGN_OR_RAISE(int64_t actual_read_len, in->Read(tmp_buffer_->data(), read_len));
        if (actual_read_len != read_len) {
            return Status::Invalid(
                fmt::format("actual read length {}, not match with expect length {}",
                            actual_read_len, read_len));
        }
        PAIMON_RETURN_NOT_OK(WriteWithCrc32(tmp_buffer_->data(), actual_read_len));
        copied += actual_read_len;
    }
    return copied;
}

Result<int64_t> BlobFormatWriter::BeginEntry() {
    crc32_ = 0;
    PAIMON_ASSIGN_OR_RAISE(int64_t entry_pos, out_->GetPos());
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(magic_number_bytes_->data(), magic_number_bytes_->size()));
    return entry_pos;
}

Status BlobFormatWriter::FinishEntry(int64_t entry_pos) {
    PAIMON_ASSIGN_OR_RAISE(int64_t current_pos, out_->GetPos());
    /// magic number(4) + blob content(bin length - 16) + bin length(8) + crc32(4)
    /// ↑                                             ↑
    /// entry_pos                                  current_pos
    int64_t bin_length = current_pos - entry_pos + 8 + 4;
    bin_lengths_.push_back(bin_length);
    PAIMON_UNIQUE_PTR<Bytes> bin_length_bytes = IntegerToLittleEndian<int64_t>(bin_length, pool_);
    PAIMON_RETURN_NOT_OK(WriteWithCrc32(bin_length_bytes->data(), bin_length_bytes->size()));

    PAIMON_UNIQUE_PTR<Bytes> crc32_bytes = IntegerToLittleEndian<int32_t>(crc32_, pool_);
    return WriteBytes(crc32_bytes->data(), crc32_bytes->size());
}

Result<BlobFormatWriter::BlobCopySource> BlobFormatWriter::OpenDescriptorInputStream(
    std::string_view blob_data, std::optional<int32_t> element_index) {
    // A descriptor that cannot be deserialized is a fetch failure: the referenced data cannot be
    // reached. Its URI is inside the unreadable bytes, hence the placeholder; the underlying
    // status comes from the byte reader and never mentions blobs, hence the added context.
    Result<std::unique_ptr<BlobDescriptor>> descriptor_result =
        BlobDescriptor::Deserialize(blob_data.data(), blob_data.size());
    if (!descriptor_result.ok()) {
        const Status& status = descriptor_result.status();
        return HandleFetchFailure(
            "<unknown>", element_index,
            status.WithMessage("invalid blob descriptor: ", status.message()));
    }
    std::unique_ptr<BlobDescriptor> descriptor = std::move(descriptor_result).value();
    const std::string& uri = descriptor->Uri();

    // As in Java, only a descriptor with a known length reuses the kept source. A dynamic length
    // (-1) reads to the end of the file as of the open, so it opens a stream of its own.
    const bool dynamic_length = descriptor->Length() == -1;
    if (!dynamic_length) {
        if (source_ != nullptr && source_uri_ == uri) {
            Result<std::unique_ptr<InputStream>> view = OpenSourceView(*descriptor);
            if (view.ok()) {
                return BlobCopySource{std::move(view).value(), /*close_target=*/nullptr};
            }
        }
        // Release a kept source of another file, or one that cannot serve this range. As in Java,
        // a failure to close it fails the write instead of being converted to NULL.
        PAIMON_RETURN_NOT_OK(CloseSource());
    }

    // A missing file is identified by FileSystem::Exists rather than by the status of a failed
    // open, since file system implementations disagree on which status a missing file maps to.
    // The check runs only when `write_null_on_missing_file_` needs the classification; otherwise
    // a missing file gets the same treatment as any other failed open.
    if (write_null_on_missing_file_) {
        Result<bool> exists = fs_->Exists(uri);
        if (exists.ok()) {
            if (!exists.value()) {
                return HandleMissingFile(uri, element_index);
            }
        } else if (!write_null_on_fetch_failure_) {
            // The check cannot answer whether the file is there; with no fetch-failure handling
            // to defer to, fail rather than assume either answer.
            return AddFailureContext(
                exists.status(),
                fmt::format("failed to check existence of blob file '{}' for", uri), element_index);
        }
        // A failed check is otherwise deferred to the open below, which can still succeed.
    }

    Result<BlobCopySource> opened =
        dynamic_length ? OpenToEnd(*descriptor) : OpenSource(*descriptor);
    if (!opened.ok()) {
        // The file can be deleted between the check above and this open. Classifying that from
        // `opened.status()` would reintroduce the plugin-specific status codes this writer avoids,
        // so ask FileSystem::Exists once more. This narrows the window rather than closing it; a
        // check that cannot answer falls through to the open failure.
        if (write_null_on_missing_file_) {
            Result<bool> exists = fs_->Exists(uri);
            if (exists.ok() && !exists.value()) {
                return HandleMissingFile(uri, element_index);
            }
        }
        return HandleFetchFailure(uri, element_index, opened.status());
    }
    return opened;
}

Result<BlobFormatWriter::BlobCopySource> BlobFormatWriter::OpenSource(
    const BlobDescriptor& descriptor) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<InputStream> file, fs_->Open(descriptor.Uri()));
    source_ = std::move(file);
    source_uri_ = descriptor.Uri();
    Result<std::unique_ptr<InputStream>> view = OpenSourceView(descriptor);
    if (!view.ok()) {
        DiscardSource();
        return view.status();
    }
    return BlobCopySource{std::move(view).value(), /*close_target=*/nullptr};
}

Result<std::unique_ptr<InputStream>> BlobFormatWriter::OpenSourceView(
    const BlobDescriptor& descriptor) const {
    const int64_t offset = descriptor.Offset();
    const int64_t length = descriptor.Length();
    if (length > std::numeric_limits<int64_t>::max() - offset) {
        return Status::Invalid(fmt::format("offset {} + length {} overflows", offset, length));
    }
    // As in Java, the view is bounded by the descriptor rather than by the file: a range past the
    // end of the file fails its copy, and with it the write, instead of the open.
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<OffsetInputStream> view,
                           OffsetInputStream::Create(source_, length, offset, offset + length));
    return std::unique_ptr<InputStream>(std::move(view));
}

Result<BlobFormatWriter::BlobCopySource> BlobFormatWriter::OpenToEnd(
    const BlobDescriptor& descriptor) const {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> file, fs_->Open(descriptor.Uri()));
    PAIMON_ASSIGN_OR_RAISE(int64_t file_length, file->Length());
    const int64_t offset = descriptor.Offset();
    if (offset > file_length) {
        return Status::Invalid(
            fmt::format("offset {} exceed total length {}", offset, file_length));
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<OffsetInputStream> stream,
        OffsetInputStream::Create(file, file_length - offset, offset, file_length));
    return BlobCopySource{std::move(stream), /*close_target=*/file.get()};
}

Status BlobFormatWriter::CloseSource() {
    std::shared_ptr<InputStream> source = std::move(source_);
    std::string uri = std::move(source_uri_);
    source_uri_.clear();
    if (source == nullptr) {
        return Status::OK();
    }
    Status status = source->Close();
    if (!status.ok()) {
        return status.WithMessage("failed to close blob source file ", uri, ": ", status.message());
    }
    return Status::OK();
}

void BlobFormatWriter::DiscardSource() {
    [[maybe_unused]] Status status = CloseSource();
}

BlobFormatWriter::BlobCopySource BlobFormatWriter::HandleMissingFile(
    const std::string& blob_uri, std::optional<int32_t> element_index) {
    PAIMON_LOG_WARN(logger_, "Blob file %s does not exist, writing NULL for %s", blob_uri.c_str(),
                    DescribeValue(element_index).c_str());
    ++null_on_missing_file_count_;
    return BlobCopySource{/*stream=*/nullptr, /*close_target=*/nullptr};
}

Result<BlobFormatWriter::BlobCopySource> BlobFormatWriter::HandleFetchFailure(
    const std::string& blob_uri, std::optional<int32_t> element_index, const Status& status) {
    if (!write_null_on_fetch_failure_) {
        return AddFailureContext(status, fmt::format("failed to fetch blob {} for", blob_uri),
                                 element_index);
    }
    PAIMON_LOG_WARN(logger_, "Failed to fetch blob %s, writing NULL for %s: %s", blob_uri.c_str(),
                    DescribeValue(element_index).c_str(), status.ToString().c_str());
    ++null_on_fetch_failure_count_;
    return BlobCopySource{/*stream=*/nullptr, /*close_target=*/nullptr};
}

Status BlobFormatWriter::AddFailureContext(const Status& status, const std::string& action,
                                           std::optional<int32_t> element_index) const {
    return status.WithMessage(action, " ", DescribeValue(element_index), ": ", status.message());
}

std::string BlobFormatWriter::DescribeValue(std::optional<int32_t> element_index) const {
    // The entry of the row being written is appended to bin_lengths_ once the row is done.
    const size_t row = bin_lengths_.size();
    if (!element_index) {
        return fmt::format("BLOB field {} in row {} of blob file {}", blob_field_name_, row, uri_);
    }
    if (is_map_blob_field_) {
        return fmt::format("value of entry {} of MAP<..., BLOB> field {} in row {} of blob file {}",
                           *element_index, blob_field_name_, row, uri_);
    }
    return fmt::format("element {} of ARRAY<BLOB> field {} in row {} of blob file {}",
                       *element_index, blob_field_name_, row, uri_);
}

std::string BlobFormatWriter::DescribeMapKey(int32_t entry_index) const {
    return fmt::format("key of entry {} of MAP<..., BLOB> field {} in row {} of blob file {}",
                       entry_index, blob_field_name_, bin_lengths_.size(), uri_);
}

Result<int32_t> BlobFormatWriter::ToIndexLength(size_t index_size) const {
    if (index_size > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        return Status::Invalid(
            fmt::format("compressed index too large: {} bytes in blob file {}", index_size, uri_));
    }
    return static_cast<int32_t>(index_size);
}

Status BlobFormatWriter::WriteBytes(const char* data, int64_t length) {
    Result<int64_t> actual = out_->Write(data, length);
    if (!actual.ok()) {
        const Status& status = actual.status();
        return status.WithMessage("failed to write blob file ", uri_, ": ", status.message());
    }
    if (actual.value() != length) {
        return Status::Invalid(
            fmt::format("failed to write blob file {}: unexpected actual length {} not match with "
                        "expect {}",
                        uri_, actual.value(), length));
    }
    return Status::OK();
}

Status BlobFormatWriter::WriteWithCrc32(const char* data, int64_t length) {
    crc32_ = arrow::internal::crc32(crc32_, data, length);
    return WriteBytes(data, length);
}

Result<bool> BlobFormatWriter::ReachTargetSize(bool suggested_check, int64_t target_size) const {
    PAIMON_ASSIGN_OR_RAISE(int64_t current_pos, out_->GetPos());
    return current_pos >= target_size;
}

Status BlobFormatWriter::AddMetadata(const std::map<std::string, std::string>& /*metadata*/) {
    return Status::NotImplemented("AddMetadata is not supported by blob format writer.");
}

template <typename T>
PAIMON_UNIQUE_PTR<Bytes> BlobFormatWriter::IntegerToLittleEndian(
    T value, const std::shared_ptr<MemoryPool>& pool) {
    static_assert(std::is_integral_v<T>, "IntegerToLittleEndian() only supports integral types.");
    MemorySegmentOutputStream out(MemorySegmentOutputStream::DEFAULT_SEGMENT_SIZE, pool);
    out.SetOrder(ByteOrder::PAIMON_LITTLE_ENDIAN);
    out.WriteValue<T>(value);
    return MemorySegmentUtils::CopyToBytes(out.Segments(), 0, out.CurrentSize(), pool.get());
}

}  // namespace paimon::blob
