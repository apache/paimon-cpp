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

#pragma once
#include <cassert>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "paimon/common/reader/reader_utils.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon {
class Metrics;

class ApplyBitmapIndexBatchReader : public FileBatchReader {
 public:
    ApplyBitmapIndexBatchReader(std::unique_ptr<FileBatchReader>&& reader, RoaringBitmap32&& bitmap)
        : reader_(std::move(reader)), bitmap_(std::move(bitmap)) {
        assert(reader_);
    }

    Result<ReadBatch> NextBatch() override {
        return Status::Invalid(
            "paimon inner reader ApplyBitmapIndexBatchReader should use NextBatchWithBitmap");
    }

    Result<ReadBatchWithBitmap> NextBatchWithBitmap() override {
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(ReadBatchWithBitmap batch_with_bitmap,
                                   reader_->NextBatchWithBitmap());
            if (BatchReader::IsEofBatch(batch_with_bitmap)) {
                return batch_with_bitmap;
            }
            auto& [batch, bitmap] = batch_with_bitmap;
            PAIMON_ASSIGN_OR_RAISE(RoaringBitmap32 valid_bitmap, Filter(batch.first->length));
            bitmap &= valid_bitmap;
            if (bitmap.IsEmpty()) {
                ReaderUtils::ReleaseReadBatch(std::move(batch));
                continue;
            }
            return batch_with_bitmap;
        }
    }

    void Close() override {
        return reader_->Close();
    }

    std::shared_ptr<Metrics> GetReaderMetrics() const override {
        return reader_->GetReaderMetrics();
    }

    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const override {
        return reader_->GetFileSchema();
    }

    Status SetReadSchema(::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
                         const std::optional<RoaringBitmap32>& selection_bitmap) override {
        if (!selection_bitmap) {
            return Status::Invalid("ApplyBitmapIndexBatchReader requires a selection bitmap");
        }
        PAIMON_RETURN_NOT_OK(reader_->SetReadSchema(read_schema, predicate, selection_bitmap));
        bitmap_ = selection_bitmap.value();
        return Status::OK();
    }

    Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const override {
        return reader_->GetPreviousBatchFileRowId(batch_row_id);
    }

    Result<uint64_t> GetNumberOfRows() const override {
        return reader_->GetNumberOfRows();
    }

    bool SupportPreciseBitmapSelection() const override {
        return reader_->SupportPreciseBitmapSelection();
    }

    void Warmup() override {
        reader_->Warmup();
    }

 private:
    Result<RoaringBitmap32> Filter(int32_t batch_size) const {
        RoaringBitmap32 result;
        if (batch_size == 0) {
            return result;
        }

        PAIMON_ASSIGN_OR_RAISE(uint64_t first_file_row_id,
                               reader_->GetPreviousBatchFileRowId(/*batch_row_id=*/0));
        if (first_file_row_id > static_cast<uint64_t>(RoaringBitmap32::MAX_VALUE)) {
            return result;
        }
        // Physical row IDs increase within a batch but may have gaps after page filtering.
        // Check the shortest possible span first so sparse selections need no extra row lookup.
        const uint64_t contiguous_end = first_file_row_id + static_cast<uint64_t>(batch_size);
        if (batch_size > 1 && bitmap_.ContainsRange(first_file_row_id, contiguous_end)) {
            PAIMON_ASSIGN_OR_RAISE(uint64_t last_file_row_id,
                                   reader_->GetPreviousBatchFileRowId(batch_size - 1));
            if (last_file_row_id <= static_cast<uint64_t>(RoaringBitmap32::MAX_VALUE) &&
                bitmap_.ContainsRange(contiguous_end, last_file_row_id + 1)) {
                result.AddRange(0, batch_size);
                return result;
            }
        }

        // Avoid rescanning bitmap entries before this batch while retaining a single linear
        // iterator for all rows in the batch.
        auto bitmap_iter = bitmap_.EqualOrLarger(static_cast<int32_t>(first_file_row_id));
        auto bitmap_end = bitmap_.End();

        for (int32_t i = 0; i < batch_size; ++i) {
            uint64_t file_row_id = first_file_row_id;
            if (i > 0) {
                PAIMON_ASSIGN_OR_RAISE(file_row_id, reader_->GetPreviousBatchFileRowId(i));
            }
            while (bitmap_iter != bitmap_end && static_cast<uint64_t>(*bitmap_iter) < file_row_id) {
                ++bitmap_iter;
            }
            if (bitmap_iter == bitmap_end) {
                break;
            }
            if (static_cast<uint64_t>(*bitmap_iter) == file_row_id) {
                result.Add(i);
            }
        }
        return result;
    }

 private:
    std::unique_ptr<FileBatchReader> reader_;
    RoaringBitmap32 bitmap_;
};
}  // namespace paimon
