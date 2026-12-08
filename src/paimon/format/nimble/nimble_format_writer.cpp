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

#include "paimon/format/nimble/nimble_format_writer.h"

#include <algorithm>
#include <new>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/ipc/api.h"
#include "arrow/util/base64.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"

namespace paimon::nimble {

NimbleFormatWriter::NimbleFormatWriter(const std::shared_ptr<OutputStream>& output,
                                       const std::shared_ptr<arrow::Schema>& schema,
                                       const NimbleWriterOptions& options,
                                       const std::shared_ptr<MemoryPool>& pool,
                                       std::unique_ptr<SchemaNode> root,
                                       std::vector<std::unique_ptr<FieldWriter>> writers)
    : output_(output),
      schema_(schema),
      options_(options),
      pool_(pool),
      root_(std::move(root)),
      writers_(std::move(writers)),
      encoder_(options.compression),
      tablet_(output, &encoder_),
      stream_count_(StreamCount(*root_)),
      metrics_(std::make_shared<MetricsImpl>()) {}

Result<std::unique_ptr<NimbleFormatWriter>> NimbleFormatWriter::Create(
    const std::shared_ptr<OutputStream>& output, const std::shared_ptr<arrow::Schema>& schema,
    const NimbleWriterOptions& options, const std::shared_ptr<MemoryPool>& pool) {
    if (output == nullptr || schema == nullptr || pool == nullptr) {
        return Status::Invalid("Nimble writer requires non-null output, schema and memory pool");
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    std::vector<std::unique_ptr<FieldWriter>> writers;
    writers.reserve(schema->num_fields());
    for (int32_t i = 0; i < schema->num_fields(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FieldWriter> writer,
            FieldWriter::Create(*root->children[i], schema->field(i)->type(), pool.get()));
        writers.push_back(std::move(writer));
    }
    return std::unique_ptr<NimbleFormatWriter>(
        new NimbleFormatWriter(output, schema, options, pool, std::move(root), std::move(writers)));
}

uint64_t NimbleFormatWriter::BufferedBytes() const {
    uint64_t bytes = 0;
    for (const auto& writer : writers_) {
        bytes += writer->BufferedBytes();
    }
    return bytes;
}

Status NimbleFormatWriter::AddBatch(::ArrowArray* batch) {
    if (batch == nullptr) {
        return Status::Invalid("Nimble writer batch is nullptr");
    }
    if (finished_ || failed_) {
        ArrowArrayRelease(batch);
        return Status::Invalid("cannot add a batch to a finished or failed Nimble writer");
    }
    // Imported as a struct array rather than a record batch, which must start at offset 0, so a
    // slice of a larger batch can be written as it is.
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                      arrow::ImportArray(batch, arrow::struct_(schema_->fields())));
    if (array->null_count() != 0) {
        return Status::Invalid("Nimble writer batch has ", array->null_count(), " null rows");
    }
    const auto& struct_array = checked_cast<const arrow::StructArray&>(*array);
    const int64_t rows = struct_array.length();
    if (rows == 0) {
        return Status::OK();
    }
    // A failed write leaves the buffers inconsistent across columns, so the writer is unusable.
    failed_ = true;
    try {
        PAIMON_RETURN_NOT_OK(WriteRows(struct_array));
    } catch (const std::bad_alloc& e) {
        return OutOfMemoryError("writing a batch", e);
    }
    total_records_written_ += static_cast<uint64_t>(rows);
    failed_ = false;
    return Status::OK();
}

Status NimbleFormatWriter::WriteRows(const arrow::StructArray& struct_array) {
    const int64_t rows = struct_array.length();
    int64_t offset = 0;
    while (offset < rows) {
        const uint64_t room = options_.stripe_max_rows - buffered_rows_;
        const int64_t length = std::min<int64_t>(rows - offset, static_cast<int64_t>(room));
        const RowRanges ranges = {{offset, length}};
        for (int32_t i = 0; i < struct_array.num_fields(); ++i) {
            // field() applies the offset of the batch to its column.
            PAIMON_RETURN_NOT_OK(writers_[i]->Write(*struct_array.field(i), ranges));
        }
        buffered_rows_ += static_cast<uint64_t>(length);
        offset += length;
        if (buffered_rows_ >= options_.stripe_max_rows || BufferedBytes() >= options_.stripe_size) {
            PAIMON_RETURN_NOT_OK(FlushStripe());
        }
    }
    return Status::OK();
}

Status NimbleFormatWriter::OutOfMemoryError(const char* operation,
                                            const std::bad_alloc& error) const {
    Result<std::string> uri = output_->GetUri();
    return Status::OutOfMemory("Nimble writer ran out of memory ", operation, " for file ",
                               uri.ok() ? uri.value() : std::string("<unknown>"), ": ",
                               error.what());
}

Status NimbleFormatWriter::FlushStripe() {
    if (buffered_rows_ == 0) {
        return Status::OK();
    }
    std::vector<EncodedStream> streams;
    for (const auto& writer : writers_) {
        PAIMON_RETURN_NOT_OK(writer->Flush(encoder_, &streams));
    }
    PAIMON_RETURN_NOT_OK(tablet_.WriteStripe(static_cast<uint32_t>(buffered_rows_), streams));
    // Keep the statistics the file records for the stripe, to serve ExtractWrittenFileStats().
    StripeStats stats;
    stats.rows = buffered_rows_;
    stats.available = true;
    stats.streams.resize(stream_count_);
    for (const EncodedStream& stream : streams) {
        if (stream.offset >= stream_count_ || stream.chunks.empty()) {
            continue;
        }
        std::vector<ChunkInfo> chunks;
        chunks.reserve(stream.chunks.size());
        for (const EncodedChunk& chunk : stream.chunks) {
            chunks.push_back(chunk.info);
        }
        stats.streams[stream.offset] = MergeChunks(chunks);
    }
    stripe_stats_.push_back(std::move(stats));
    buffered_rows_ = 0;
    return Status::OK();
}

Status NimbleFormatWriter::WriteMetadataSections() {
    PAIMON_RETURN_NOT_OK(tablet_.WriteOptionalSection(std::string(kSchemaSection),
                                                      SerializeSchema(FlattenSchemaTree(*root_))));

    // The Arrow schema keeps the logical types (dates, decimals, timestamp units and zones),
    // nullability and field metadata that the Nimble schema cannot express. Values are base64
    // encoded like the ORC and Parquet writers do.
    std::map<std::string, std::string> metadata = user_metadata_;
    if (metadata.count(ArrowUtils::kArrowSchemaMetadataKey) == 0) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Buffer> serialized,
                                          arrow::ipc::SerializeSchema(*schema_));
        metadata.emplace(ArrowUtils::kArrowSchemaMetadataKey,
                         std::string(reinterpret_cast<const char*>(serialized->data()),
                                     static_cast<size_t>(serialized->size())));
    }
    MetadataEntries entries;
    for (const auto& [key, value] : metadata) {
        entries.emplace_back(key, arrow::util::base64_encode(std::string_view(value)));
    }
    PAIMON_RETURN_NOT_OK(
        tablet_.WriteOptionalSection(std::string(kMetadataSection), SerializeMetadata(entries)));

    uint64_t raw_size = 0;
    for (const auto& writer : writers_) {
        raw_size += writer->RawBytes();
    }
    return tablet_.WriteOptionalSection(std::string(kStatsSection), SerializeStats(raw_size));
}

Status NimbleFormatWriter::Flush() {
    metrics_->SetCounter(NimbleMetrics::WRITE_RECORD_COUNT, total_records_written_);
    if (finished_) {
        return Status::OK();
    }
    return output_->Flush();
}

Status NimbleFormatWriter::Finish() {
    if (finished_) {
        return Status::OK();
    }
    if (failed_) {
        return Status::Invalid("cannot finish a failed Nimble writer");
    }
    failed_ = true;
    try {
        PAIMON_RETURN_NOT_OK(FlushStripe());
        PAIMON_RETURN_NOT_OK(WriteMetadataSections());
        PAIMON_RETURN_NOT_OK(tablet_.Close());
    } catch (const std::bad_alloc& e) {
        return OutOfMemoryError("finishing the file", e);
    }
    PAIMON_RETURN_NOT_OK(Flush());
    failed_ = false;
    finished_ = true;
    return Status::OK();
}

Result<bool> NimbleFormatWriter::ReachTargetSize(bool suggested_check, int64_t target_size) const {
    if (!suggested_check) {
        return false;
    }
    const uint64_t estimated = tablet_.Size() + BufferedBytes();
    return estimated >= static_cast<uint64_t>(std::max<int64_t>(target_size, 0));
}

std::shared_ptr<Metrics> NimbleFormatWriter::GetWriterMetrics() const {
    return metrics_;
}

Status NimbleFormatWriter::AddMetadata(const std::map<std::string, std::string>& metadata) {
    if (finished_) {
        return Status::Invalid("cannot add metadata to a finished Nimble writer");
    }
    for (const auto& [key, value] : metadata) {
        user_metadata_[key] = value;
    }
    return Status::OK();
}

Result<ColumnStatsVector> NimbleFormatWriter::ExtractWrittenFileStats(
    const std::shared_ptr<MemoryPool>& /*pool*/) const {
    if (!finished_) {
        return Status::Invalid("Nimble writer has not finished the file");
    }
    return BuildColumnStats(*schema_, *root_, stripe_stats_);
}

}  // namespace paimon::nimble
