/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/blob/video_file_batch_reader.h"

#include <algorithm>
#include <array>
#include <limits>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "paimon/common/data/blob_defs.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/video_frame_descriptor.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/reader/blob_read_context.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/delta_varint_compressor.h"
#include "paimon/fs/file_system.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/io/data_input_stream.h"
#include "paimon/io/file_offset_input_stream.h"
#include "paimon/memory/bytes.h"

namespace paimon::blob {
namespace {

// Six little-endian index lengths, magic and version.
constexpr int64_t kFooterSize = 7 * sizeof(int32_t) + sizeof(int8_t);
constexpr int32_t kMagic = 0x4F454449;
constexpr int8_t kVersion = 1;
constexpr uint64_t kMaxIndexMemoryBytes = 64 * 1024 * 1024;
constexpr int64_t kNullReference = -1;
constexpr int64_t kPlaceholderReference = -2;

using IndexLengths = std::array<int32_t, 6>;

Status ReadAtFully(InputStream* input, int64_t offset, char* data, int64_t size) {
    for (int64_t read = 0; read < size;) {
        const Result<int64_t> n = input->Read(data + read, size - read, offset + read);
        if (!n.ok()) {
            return n.status().IsInvalid()
                       ? Status::IOError("failed to read video file. ", n.status().ToString())
                       : n.status();
        }
        if (n.value() <= 0) {
            return Status::IOError("truncated video file");
        }
        read += n.value();
    }
    return Status::OK();
}

Result<int64_t> ComputeIndexStart(const IndexLengths& lengths, int64_t footer_start,
                                  uint64_t video_entry_size, uint64_t run_entry_size) {
    int64_t start = footer_start;
    uint64_t decoded_bytes = 0;
    uint64_t peak = 0;
    for (int32_t length : lengths) {
        if (length < 0 || length > start) {
            return Status::Invalid("video indexes exceed the file size");
        }
        start -= length;
        // A varint can be one byte. The decoder holds both deltas and decoded values.
        const uint64_t index_bytes = static_cast<uint64_t>(length) * sizeof(int64_t);
        peak = std::max(peak, decoded_bytes + 2 * index_bytes);
        decoded_bytes += index_bytes;
    }
    // Each materialized group has equal entry counts, bounded by its shortest index.
    const uint64_t videos = std::min({lengths[0], lengths[1], lengths[2]});
    const uint64_t runs = std::min({lengths[3], lengths[4], lengths[5]});
    peak = std::max(peak, decoded_bytes + videos * video_entry_size + runs * run_entry_size);
    if (peak + (footer_start - start) > kMaxIndexMemoryBytes) {
        return Status::CapacityError("video indexes exceed the memory budget of ",
                                     kMaxIndexMemoryBytes, " bytes");
    }
    return start;
}

bool IsValidFrameRun(int64_t length, int64_t reference, int64_t first, size_t video_count,
                     int64_t rows) {
    return length > 0 && length <= std::numeric_limits<int32_t>::max() - rows &&
           (reference == kNullReference || reference == kPlaceholderReference ||
            (reference >= 0 && static_cast<uint64_t>(reference) < video_count && first >= 0));
}

}  // namespace

VideoFileBatchReader::VideoFileBatchReader(std::string uri, int32_t batch_size,
                                           std::shared_ptr<MemoryPool> pool,
                                           bool emit_placeholder_sentinel,
                                           const std::shared_ptr<BlobReadContext>& blob_context)
    : uri_(std::move(uri)),
      batch_size_(batch_size),
      pool_(std::move(pool)),
      arrow_pool_(GetArrowPool(pool_)),
      metrics_(std::make_shared<MetricsImpl>()),
      emit_placeholder_sentinel_(emit_placeholder_sentinel),
      blob_context_(blob_context) {}

Result<std::unique_ptr<VideoFileBatchReader>> VideoFileBatchReader::Create(
    const std::shared_ptr<InputStream>& input, int32_t batch_size,
    const std::shared_ptr<MemoryPool>& pool, bool emit_placeholder_sentinel,
    const std::shared_ptr<BlobReadContext>& blob_context) try {
    if (!input || !pool || batch_size <= 0) {
        return Status::Invalid("invalid video reader input, pool, or batch size");
    }
    PAIMON_ASSIGN_OR_RAISE(std::string uri, input->GetUri());
    auto reader = std::unique_ptr<VideoFileBatchReader>(new VideoFileBatchReader(
        std::move(uri), batch_size, pool, emit_placeholder_sentinel, blob_context));
    const Status status = reader->ReadVideoIndexes(input.get());
    if (!status.ok()) {
        return reader->uri_.empty() ? status
                                    : status.WithMessage(status.message(), " (", reader->uri_, ")");
    }
    PAIMON_ASSIGN_OR_RAISE(int64_t base, FileOffsetInputStream::GetFileOffset(*input));
    if (base != 0) {
        for (auto& video : reader->videos_) {
            if (base > std::numeric_limits<int64_t>::max() - video.offset - video.length) {
                return Status::Invalid("video payload range overflows the backing file offset");
            }
            video.offset += base;
        }
    }
    return reader;
} catch (const std::bad_alloc&) {
    return Status::OutOfMemory("allocating video indexes");
}

Status VideoFileBatchReader::ReadVideoIndexes(InputStream* input) {
    PAIMON_ASSIGN_OR_RAISE(int64_t size, input->Length());
    if (size < kFooterSize) {
        return Status::Invalid("video file is smaller than its footer");
    }
    const int64_t footer_start = size - kFooterSize;
    char footer[kFooterSize];
    PAIMON_RETURN_NOT_OK(ReadAtFully(input, footer_start, footer, kFooterSize));
    DataInputStream footer_input(std::make_shared<ByteArrayInputStream>(footer, sizeof(footer)));
    footer_input.SetOrder(ByteOrder::PAIMON_LITTLE_ENDIAN);
    IndexLengths index_lengths;
    for (int32_t& index_length : index_lengths) {
        PAIMON_ASSIGN_OR_RAISE(index_length, footer_input.ReadValue<int32_t>());
    }
    PAIMON_ASSIGN_OR_RAISE(int32_t magic, footer_input.ReadValue<int32_t>());
    PAIMON_ASSIGN_OR_RAISE(int8_t version, footer_input.ReadValue<int8_t>());
    if (magic != kMagic || version != kVersion) {
        return Status::Invalid("corrupt or unsupported .video footer");
    }

    PAIMON_ASSIGN_OR_RAISE(
        int64_t index_start,
        ComputeIndexStart(index_lengths, footer_start, sizeof(VideoRange), sizeof(FrameRun)));
    Bytes buffer(footer_start - index_start, pool_.get());
    PAIMON_RETURN_NOT_OK(ReadAtFully(input, index_start, buffer.data(), buffer.size()));
    return DecodeVideoIndexes(std::string_view(buffer.data(), buffer.size()), index_lengths,
                              index_start);
}

Status VideoFileBatchReader::DecodeVideoIndexes(std::string_view data,
                                                const IndexLengths& index_lengths,
                                                int64_t index_start) {
    std::array<std::vector<int64_t>, 6> indexes;
    for (size_t i = 0; i < indexes.size(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(indexes[i],
                               DeltaVarintCompressor::Decompress(data.data(), index_lengths[i]));
        data.remove_prefix(index_lengths[i]);
    }

    const auto& video_lengths = indexes[0];
    const auto& moov_offsets = indexes[1];
    const auto& moov_lengths = indexes[2];
    const auto& run_lengths = indexes[3];
    const auto& references = indexes[4];
    const auto& first_frames = indexes[5];
    if (video_lengths.size() != moov_offsets.size() ||
        video_lengths.size() != moov_lengths.size() || run_lengths.size() != references.size() ||
        run_lengths.size() != first_frames.size()) {
        return Status::Invalid("video indexes have inconsistent entry counts");
    }

    int64_t payload_offset = 0;
    videos_.reserve(video_lengths.size());
    for (size_t i = 0; i < video_lengths.size(); ++i) {
        const int64_t length = video_lengths[i];
        if (length <= 0 || length > index_start - payload_offset) {
            return Status::Invalid("invalid video payload length");
        }
        const int64_t moov_offset = moov_offsets[i];
        const int64_t moov_length = moov_lengths[i];
        if (moov_offset < 0 || moov_length < 0 || moov_offset > length ||
            moov_length > length - moov_offset || (moov_length == 0 && moov_offset != 0)) {
            return Status::Invalid("invalid moov range in video payload");
        }
        videos_.push_back({payload_offset, length, moov_offset, moov_length});
        payload_offset += length;
    }
    if (payload_offset != index_start) {
        return Status::Invalid("video payload length does not match its index");
    }

    int64_t rows = 0;
    runs_.reserve(run_lengths.size());
    for (size_t i = 0; i < run_lengths.size(); ++i) {
        const int64_t length = run_lengths[i];
        const int64_t ref = references[i];
        const int64_t first = first_frames[i];
        if (!IsValidFrameRun(length, ref, first, video_lengths.size(), rows) ||
            (ref >= 0 && first > std::numeric_limits<int64_t>::max() - (length - 1))) {
            return Status::Invalid("invalid video frame run");
        }
        rows += length;
        runs_.push_back({static_cast<uint64_t>(rows), ref, first});
    }
    row_count_ = rows;
    return Status::OK();
}

Result<std::unique_ptr<::ArrowSchema>> VideoFileBatchReader::GetFileSchema() const {
    return Status::NotImplemented("video files have no self-describing schema");
}

Status VideoFileBatchReader::SetReadSchema(::ArrowSchema* schema, const std::shared_ptr<Predicate>&,
                                           const std::optional<RoaringBitmap32>& selection) {
    if (closed_) {
        return Status::Invalid("video reader is closed");
    }
    if (!schema) {
        return Status::Invalid("video read schema is null");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> arrow_schema,
                                      arrow::ImportSchema(schema));
    if (arrow_schema->num_fields() > 1 ||
        (arrow_schema->num_fields() == 1 && !BlobUtils::IsBlobField(arrow_schema->field(0)))) {
        return Status::Invalid(
            "video reader supports only an empty projection or one scalar BLOB field");
    }
    // Create() bounds row_count_ by INT32_MAX. Seek once to check the entire upper range,
    // including bitmap entries above INT32_MAX, which appear negative when dereferenced.
    if (selection &&
        selection->EqualOrLarger(static_cast<int32_t>(row_count_)) != selection->End()) {
        return Status::Invalid("video selection row exceeds row count");
    }

    selection_ = selection;
    read_row_count_ = selection ? selection->Cardinality() : row_count_;
    previous_selected_rows_.clear();
    read_type_ = arrow::struct_(arrow_schema->fields());
    current_ = 0;
    previous_batch_size_ = 0;
    return Status::OK();
}

Result<uint64_t> VideoFileBatchReader::GetPreviousBatchFileRowId(uint64_t batch_row_id) const {
    if (batch_row_id >= previous_batch_size_) {
        return Status::Invalid("video batch row ID is out of range");
    }
    return selection_ ? previous_selected_rows_[batch_row_id]
                      : current_ - previous_batch_size_ + batch_row_id;
}

Result<uint64_t> VideoFileBatchReader::GetNumberOfRows() const {
    return row_count_;
}

std::shared_ptr<Metrics> VideoFileBatchReader::GetReaderMetrics() const {
    return metrics_;
}

void VideoFileBatchReader::Close() {
    closed_ = true;
    std::vector<VideoRange>().swap(videos_);
    std::vector<FrameRun>().swap(runs_);
    std::vector<int32_t>().swap(previous_selected_rows_);
    selection_.reset();
    previous_batch_size_ = 0;
    read_type_.reset();
    blob_context_.reset();
}

Result<BatchReader::ReadBatch> VideoFileBatchReader::NextBatch() try {
    if (!read_type_) {
        return Status::Invalid("video reader is closed or read schema is unset");
    }
    if (current_ >= read_row_count_) {
        previous_batch_size_ = 0;
        return BatchReader::MakeEofBatch();
    }
    const BlobBatchRequest* request =
        blob_context_ && blob_context_->request ? &blob_context_->request.value() : nullptr;
    if (request && request->max_rows <= 0) {
        return Status::Invalid("video read batch row limit must be positive");
    }
    const uint64_t batch_limit = request ? std::min(batch_size_, request->max_rows) : batch_size_;
    const uint64_t count = std::min(batch_limit, read_row_count_ - current_);
    std::vector<int32_t> selected_rows;
    if (selection_) {
        const int32_t start =
            previous_selected_rows_.empty() ? 0 : previous_selected_rows_.back() + 1;
        auto selected = selection_->EqualOrLarger(start);
        selected_rows.reserve(count);
        for (uint64_t i = 0; i < count; ++i, ++selected) {
            selected_rows.push_back(*selected);
        }
    }
    arrow::ArrayVector columns;
    if (read_type_->num_fields() != 0) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> frames,
                               ReadFrames(count, selected_rows, !request || request->read_payload));
        columns.push_back(std::move(frames));
    }
    arrow::StructArray array(read_type_, count, columns);
    auto c_array = std::make_unique<::ArrowArray>();
    auto c_schema = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(array, c_array.get(), c_schema.get()));
    PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(c_array.get(), c_schema.get(), arrow_pool_));
    current_ += count;
    previous_batch_size_ = count;
    previous_selected_rows_ = std::move(selected_rows);
    return std::make_pair(std::move(c_array), std::move(c_schema));
} catch (const std::bad_alloc&) {
    return Status::OutOfMemory("allocating video frame batch");
}

Result<std::shared_ptr<arrow::Array>> VideoFileBatchReader::ReadFrames(
    uint64_t count, const std::vector<int32_t>& selected_rows, bool read_payload) {
    arrow::LargeBinaryBuilder builder(arrow_pool_.get());
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(count));
    for (uint64_t i = 0; i < count; ++i) {
        if (!read_payload) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.AppendNull());
            continue;
        }
        const uint64_t row = selection_ ? selected_rows[i] : current_ + i;
        const auto run =
            std::upper_bound(runs_.begin(), runs_.end(), row,
                             [](uint64_t row, const FrameRun& run) { return row < run.end; });
        if (run->reference == kNullReference) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.AppendNull());
        } else if (run->reference == kPlaceholderReference) {
            if (!emit_placeholder_sentinel_) {
                return Status::Invalid("video placeholder requires the blob fallback read path");
            }
            PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append(BlobDefs::PlaceholderSentinelView()));
        } else {
            if (blob_context_ && blob_context_->placeholder_only) {
                PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.AppendNull());
                continue;
            }
            if (uri_.empty()) {
                return Status::Invalid("video frame descriptors require a reopenable file URI");
            }
            const auto& video = videos_[run->reference];
            const uint64_t run_start = run == runs_.begin() ? 0 : (run - 1)->end;
            const int64_t frame = run->first_frame + static_cast<int64_t>(row - run_start);
            PAIMON_ASSIGN_OR_RAISE(
                std::unique_ptr<VideoFrameDescriptor> descriptor,
                VideoFrameDescriptor::Create(uri_, video.offset, video.length, frame,
                                             video.moov_offset, video.moov_length));
            auto bytes = descriptor->Serialize(pool_);
            PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append(bytes->data(), bytes->size()));
        }
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> frames, builder.Finish());
    return frames;
}

}  // namespace paimon::blob
